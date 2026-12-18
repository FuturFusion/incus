//go:build linux

package qmp

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"os"
	"path/filepath"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// nbdHandshakeTimeout bounds every wait of the fake QMP server and of the calls under test.
const nbdHandshakeTimeout = 10 * time.Second

// nbdHandshakeOtherError is a refusal of the NBD server start that doesn't name the handshake limit.
const nbdHandshakeOtherError = "NBD start refused by the test server"

// nbdHandshakeCommand is a QMP command as the fake server reads it.
type nbdHandshakeCommand struct {
	Execute   string          `json:"execute"`
	Arguments json.RawMessage `json:"arguments"`
	ID        json.RawMessage `json:"id"`
}

// nbdHandshakeServer is a fake QMP server recording the arguments of each nbd-server-start.
type nbdHandshakeServer struct {
	mu       sync.Mutex
	mode     string // current, legacy (refuses the handshake limit) or other-error (refuses every start).
	listener *net.UnixListener
	conn     *net.UnixConn
	closed   bool
	starts   []map[string]any
	ringbuf  chan struct{}
	readOnce sync.Once
}

// nbdHandshakeReader reads QMP requests and closes the file descriptors passed along with them.
type nbdHandshakeReader struct {
	conn *net.UnixConn
}

// Read reads request data, closing any received file descriptor.
func (r *nbdHandshakeReader) Read(data []byte) (int, error) {
	control := make([]byte, syscall.CmsgSpace(16*4))
	n, controlN, flags, _, readErr := r.conn.ReadMsgUnix(data, control)

	// Unlike Read, ReadMsgUnix reports -1 bytes on errors, which the JSON decoder can't take.
	if n < 0 {
		n = 0
	}

	if controlN > 0 {
		messages, err := syscall.ParseSocketControlMessage(control[:controlN])
		if err != nil {
			return n, err
		}

		for _, message := range messages {
			if message.Header.Level != syscall.SOL_SOCKET || message.Header.Type != syscall.SCM_RIGHTS {
				continue
			}

			fds, err := syscall.ParseUnixRights(&message)
			if err != nil {
				return n, err
			}

			for _, fd := range fds {
				_ = syscall.Close(fd)
			}
		}
	}

	if flags&syscall.MSG_CTRUNC != 0 {
		return n, errors.New("Truncated QMP descriptor message")
	}

	return n, readErr
}

// stop closes both the listening socket and an accepted monitor connection.
func (s *nbdHandshakeServer) stop() {
	s.mu.Lock()
	s.closed = true
	conn := s.conn
	s.mu.Unlock()

	_ = s.listener.Close()
	if conn != nil {
		_ = conn.Close()
	}
}

// requests returns the recorded start arguments.
func (s *nbdHandshakeServer) requests() []map[string]any {
	s.mu.Lock()
	defer s.mu.Unlock()

	result := make([]map[string]any, len(s.starts))
	for i, args := range s.starts {
		result[i] = maps.Clone(args)
	}

	return result
}

// reply answers the commands needed to start the monitor and its NBD server.
func (s *nbdHandshakeServer) reply(command nbdHandshakeCommand) (any, map[string]string) {
	switch command.Execute {
	case "qmp_capabilities", "getfd":
		return map[string]any{}, nil
	case "ringbuf-read":
		return "", nil
	case "query-status":
		return map[string]any{"status": "running", "running": true, "singlestep": false}, nil
	case "nbd-server-start":
		var args map[string]any
		err := json.Unmarshal(command.Arguments, &args)
		if err != nil {
			return nil, map[string]string{"class": "GenericError", "desc": err.Error()}
		}

		s.mu.Lock()
		s.starts = append(s.starts, args)
		s.mu.Unlock()

		switch s.mode {
		case "legacy":
			_, present := args["handshake-max-seconds"]
			if present {
				return nil, map[string]string{"class": "GenericError", "desc": "Parameter 'handshake-max-seconds' is unexpected"}
			}

		case "other-error":
			return nil, map[string]string{"class": "GenericError", "desc": nbdHandshakeOtherError}
		}

		return map[string]any{}, nil
	default:
		return nil, map[string]string{"class": "GenericError", "desc": fmt.Sprintf("Unexpected QMP command %q", command.Execute)}
	}
}

// serve answers the commands of one monitor connection until it closes.
func (s *nbdHandshakeServer) serve(conn *net.UnixConn) error {
	defer func() { _ = conn.Close() }()

	err := conn.SetDeadline(time.Now().Add(nbdHandshakeTimeout))
	if err != nil {
		return err
	}

	encoder := json.NewEncoder(conn)
	err = encoder.Encode(json.RawMessage(`{"QMP":{"version":{"qemu":{"major":11,"minor":1,"micro":3},"package":""},"capabilities":["oob"]}}`))
	if err != nil {
		return err
	}

	decoder := json.NewDecoder(&nbdHandshakeReader{conn: conn})
	for {
		var command nbdHandshakeCommand
		err = decoder.Decode(&command)
		if err != nil {
			return err
		}

		result, qmpErr := s.reply(command)
		response := map[string]any{"id": command.ID}
		if qmpErr != nil {
			response["error"] = qmpErr
		} else {
			response["return"] = result
		}

		err = encoder.Encode(response)
		if err != nil {
			return err
		}

		if command.Execute == "ringbuf-read" {
			s.readOnce.Do(func() { close(s.ringbuf) })
		}
	}
}

// nbdHandshakeConnect returns a connected monitor, its fake server, an NBD socket path and an abort function.
func nbdHandshakeConnect(t *testing.T, mode string) (*Monitor, *nbdHandshakeServer, string, func()) {
	t.Helper()

	// A short directory of its own keeps the socket paths within the unix socket limit.
	dir, err := os.MkdirTemp("", "nbd-hs-")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(dir) })

	socketPath := filepath.Join(dir, "qmp.sock")
	listener, err := net.ListenUnix("unix", &net.UnixAddr{Name: socketPath, Net: "unix"})
	require.NoError(t, err)

	server := &nbdHandshakeServer{
		mode:     mode,
		listener: listener,
		ringbuf:  make(chan struct{}),
	}

	serverDone := make(chan error, 1)
	t.Cleanup(func() {
		server.stop()

		select {
		case serveErr := <-serverDone:
			if serveErr != nil && !errors.Is(serveErr, io.EOF) && !errors.Is(serveErr, io.ErrUnexpectedEOF) && !errors.Is(serveErr, net.ErrClosed) && !errors.Is(serveErr, syscall.EPIPE) && !errors.Is(serveErr, syscall.ECONNRESET) {
				t.Errorf("QMP server failed: %v", serveErr)
			}

		case <-time.After(nbdHandshakeTimeout):
			t.Error("QMP server did not stop")
		}
	})

	go func() {
		deadlineErr := listener.SetDeadline(time.Now().Add(nbdHandshakeTimeout))
		if deadlineErr != nil {
			serverDone <- deadlineErr
			return
		}

		conn, acceptErr := listener.AcceptUnix()
		if acceptErr != nil {
			serverDone <- acceptErr
			return
		}

		server.mu.Lock()
		closed := server.closed
		if !closed {
			server.conn = conn
		}

		server.mu.Unlock()

		if closed {
			_ = conn.Close()
			serverDone <- nil
			return
		}

		serverDone <- server.serve(conn)
	}()

	monitor, err := Connect(socketPath, "", nil, "", nil)
	require.NoError(t, err)

	var disconnectOnce sync.Once
	disconnect := func() {
		disconnectOnce.Do(monitor.Disconnect)
	}

	t.Cleanup(disconnect)

	abort := func() {
		server.stop()
		disconnect()
	}

	select {
	case <-server.ringbuf:
	case <-time.After(nbdHandshakeTimeout):
		t.Fatal("Timed out waiting for the initial ring buffer read")
	}

	// Commands run one at a time, so this one completes after the monitor's initial ring buffer read.
	err = nbdHandshakeCall(t, abort, func() error {
		_, statusErr := monitor.Status()
		return statusErr
	})
	require.NoError(t, err)

	return monitor, server, filepath.Join(dir, "nbd.sock"), abort
}

// nbdHandshakeCall runs fn, aborting the fake and failing the test if it doesn't return in time.
func nbdHandshakeCall(t *testing.T, abort func(), fn func() error) error {
	t.Helper()

	done := make(chan error, 1)
	go func() {
		done <- fn()
	}()

	select {
	case err := <-done:
		return err
	case <-time.After(nbdHandshakeTimeout):
		abort()

		select {
		case abortedErr := <-done:
			t.Logf("NBD command returned after abort: %v", abortedErr)
		case <-time.After(nbdHandshakeTimeout):
			t.Error("NBD command worker did not stop after abort")
		}

		t.Fatal("Timed out waiting for the NBD command")
		return nil
	}
}

// TestNBDServerStartHandshakeLimit checks start arguments, legacy fallback and unrelated errors.
func TestNBDServerStartHandshakeLimit(t *testing.T) {
	starts := []struct {
		name           string
		unix           bool
		maxConnections int
	}{
		{name: "server-one", maxConnections: 1},
		{name: "server-zero", maxConnections: 0},
		{name: "unix", unix: true, maxConnections: 1},
	}

	for _, mode := range []string{"current", "legacy", "other-error"} {
		t.Run(mode, func(t *testing.T) {
			for _, start := range starts {
				t.Run(start.name, func(t *testing.T) {
					monitor, server, path, abort := nbdHandshakeConnect(t, mode)

					// The unix socket server gets its listening socket from the caller, as ExportQcow2Block does.
					if start.unix {
						listener, err := net.ListenUnix("unix", &net.UnixAddr{Name: path, Net: "unix"})
						require.NoError(t, err)
						t.Cleanup(func() { _ = listener.Close() })
						listener.SetUnlinkOnClose(false)

						file, err := listener.File()
						require.NoError(t, err)
						t.Cleanup(func() { _ = file.Close() })

						err = listener.Close()
						require.NoError(t, err)

						err = nbdHandshakeCall(t, abort, func() error {
							return monitor.SendFile(path, file)
						})
						require.NoError(t, err)
					}

					err := nbdHandshakeCall(t, abort, func() error {
						if start.unix {
							return monitor.NBDUnixServerStart(path)
						}

						conn, startErr := monitor.NBDServerStart(path, start.maxConnections)
						if conn != nil {
							_ = conn.Close()
						}

						return startErr
					})

					requests := server.requests()
					base := map[string]any{
						"addr": map[string]any{
							"type": "fd",
							"data": map[string]any{"str": path},
						},
						"max-connections": float64(start.maxConnections),
					}

					current := maps.Clone(base)
					current["handshake-max-seconds"] = float64(0)

					switch mode {
					case "current":
						require.NoError(t, err)
						require.Len(t, requests, 1)
						require.Equal(t, current, requests[0])
					case "legacy":
						require.NoError(t, err)
						require.Len(t, requests, 2)
						require.Equal(t, current, requests[0])
						require.Equal(t, base, requests[1])
					case "other-error":
						require.ErrorContains(t, err, nbdHandshakeOtherError)
						require.Len(t, requests, 1)

						// This guard accepts both the old and the new first request.
						args := maps.Clone(requests[0])
						delete(args, "handshake-max-seconds")
						require.Equal(t, base, args)
					}
				})
			}
		})
	}
}
