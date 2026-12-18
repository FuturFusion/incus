//go:build linux

package qmp

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"path/filepath"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// issue332Timeout bounds every wait of the fake QMP server and of the resize.
const issue332Timeout = 10 * time.Second

// issue332Resize is the arguments of a recorded block_resize.
type issue332Resize struct {
	NodeName string `json:"node-name"`
	Size     int64  `json:"size"`
}

// issue332Command is a QMP command as the fake server reads it.
type issue332Command struct {
	Execute   string          `json:"execute"`
	Arguments json.RawMessage `json:"arguments"`
	ID        json.RawMessage `json:"id"`
}

// issue332Node is a block node that query-named-block-nodes lists.
type issue332Node struct {
	name   string
	driver string
	size   int64
}

// issue332Server is a fake QMP server that lists block nodes and records each block_resize.
type issue332Server struct {
	mu         sync.Mutex
	nodes      []issue332Node
	queryError bool
	resizes    []issue332Resize
	ringbuf    bool
}

// serve answers the commands of one monitor connection until it closes.
func (s *issue332Server) serve(conn net.Conn) error {
	defer func() { _ = conn.Close() }()

	err := conn.SetDeadline(time.Now().Add(issue332Timeout))
	if err != nil {
		return err
	}

	encoder := json.NewEncoder(conn)
	err = encoder.Encode(json.RawMessage(`{"QMP":{"version":{"qemu":{"major":10,"minor":0,"micro":13},"package":""},"capabilities":["oob"]}}`))
	if err != nil {
		return err
	}

	decoder := json.NewDecoder(conn)
	for {
		var command issue332Command
		err = decoder.Decode(&command)
		if err != nil {
			return err
		}

		reply := map[string]any{"id": command.ID, "return": map[string]any{}}
		switch command.Execute {
		case "qmp_capabilities":
		case "ringbuf-read":
			s.mu.Lock()
			s.ringbuf = true
			s.mu.Unlock()

			reply["return"] = ""

		case "query-named-block-nodes":
			if s.queryError {
				delete(reply, "return")
				reply["error"] = map[string]string{"class": "GenericError", "desc": "issue332 query failure"}
			} else {
				nodes := make([]map[string]any, 0, len(s.nodes))
				for _, node := range s.nodes {
					nodes = append(nodes, map[string]any{
						"node-name": node.name,
						"drv":       node.driver,
						"image":     map[string]any{"virtual-size": node.size},
					})
				}

				reply["return"] = nodes
			}

		case "block_resize":
			var resize issue332Resize
			err = json.Unmarshal(command.Arguments, &resize)
			if err != nil {
				return err
			}

			s.mu.Lock()
			s.resizes = append(s.resizes, resize)
			s.mu.Unlock()

		default:
			delete(reply, "return")
			reply["error"] = map[string]string{"class": "GenericError", "desc": fmt.Sprintf("Unexpected QMP command %q", command.Execute)}
		}

		err = encoder.Encode(reply)
		if err != nil {
			return err
		}
	}
}

// sawRingbufRead reports whether the monitor's own initial ring buffer read reached the server.
func (s *issue332Server) sawRingbufRead() bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.ringbuf
}

// TestIssue332UpdateBlockSize checks that a block node is grown over QMP but never shrunk.
func TestIssue332UpdateBlockSize(t *testing.T) {
	tests := []struct {
		name       string
		driver     string
		nodeName   string
		nodeSize   int64
		size       int64
		queryError bool
		wantResize bool
		wantSize   int64
		wantErr    string
	}{
		{name: "qcow2_smaller", driver: "qcow2", nodeName: "incus_data", size: 63 << 20, wantErr: "Qcow2 volume cannot be shrunk"},
		{name: "file_smaller", driver: "file", nodeName: "incus_data", size: 63 << 20},
		{name: "host_device_smaller", driver: "host_device", nodeName: "incus_data", size: 63 << 20},
		{name: "rbd_smaller", driver: "rbd", nodeName: "incus_data", size: 63 << 20},
		{name: "qcow2_equal", driver: "qcow2", nodeName: "incus_data", size: 64 << 20, wantResize: true},
		{name: "qcow2_larger", driver: "qcow2", nodeName: "incus_data", size: 65 << 20, wantResize: true},
		{name: "host_device_cached_size", driver: "host_device", nodeName: "incus_data", size: 66 << 20, wantResize: true},
		{name: "node_absent", driver: "qcow2", nodeName: "missing", size: 65 << 20, wantErr: `Block node "missing" not found`},
		{name: "query_error", driver: "qcow2", nodeName: "incus_data", size: 65 << 20, queryError: true, wantErr: "issue332 query failure"},
		{name: "qcow2_unaligned_grow", driver: "qcow2", nodeName: "incus_data", size: 700000000, wantResize: true, wantSize: 700000256},
		{name: "qcow2_unaligned_grow_remainder_1", driver: "qcow2", nodeName: "incus_data", size: 699999745, wantResize: true, wantSize: 700000256},
		{name: "qcow2_unaligned_rounded_equal", driver: "qcow2", nodeName: "incus_data", nodeSize: 700000256, size: 700000000, wantResize: true, wantSize: 700000256},
		{name: "qcow2_unaligned_shrink", driver: "qcow2", nodeName: "incus_data", size: 64<<20 - 1000, wantErr: "Qcow2 volume cannot be shrunk"},
		{name: "file_unaligned_grow", driver: "file", nodeName: "incus_data", size: 700000000, wantResize: true},
		{name: "host_device_unaligned_grow", driver: "host_device", nodeName: "incus_data", size: 700000000, wantResize: true},
		{name: "rbd_unaligned_grow", driver: "rbd", nodeName: "incus_data", size: 700000000, wantResize: true},
		{name: "host_device_equal", driver: "host_device", nodeName: "incus_data", size: 64 << 20, wantResize: true},
	}

	socketDir := t.TempDir()
	for index, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if tc.nodeSize == 0 {
				tc.nodeSize = 64 << 20
			}

			if tc.wantSize == 0 {
				tc.wantSize = tc.size
			}

			socketPath := filepath.Join(socketDir, fmt.Sprintf("%d.sock", index))
			listener, err := net.ListenUnix("unix", &net.UnixAddr{Name: socketPath, Net: "unix"})
			require.NoError(t, err)
			t.Cleanup(func() { _ = listener.Close() })

			err = listener.SetDeadline(time.Now().Add(issue332Timeout))
			require.NoError(t, err)

			server := &issue332Server{
				nodes: []issue332Node{
					{name: "unrelated", driver: "file", size: 32 << 20},
					{name: "incus_data", driver: tc.driver, size: tc.nodeSize},
				},
				queryError: tc.queryError,
			}

			serverDone := make(chan error, 1)
			go func() {
				conn, acceptErr := listener.Accept()
				if acceptErr != nil {
					serverDone <- acceptErr
					return
				}

				serverDone <- server.serve(conn)
			}()

			t.Cleanup(func() {
				_ = listener.Close()
				select {
				case serveErr := <-serverDone:
					if serveErr != nil && !errors.Is(serveErr, io.EOF) && !errors.Is(serveErr, io.ErrUnexpectedEOF) && !errors.Is(serveErr, net.ErrClosed) && !errors.Is(serveErr, syscall.EPIPE) && !errors.Is(serveErr, syscall.ECONNRESET) {
						t.Errorf("QMP server failed: %v", serveErr)
					}

				case timeoutAt := <-time.After(2 * issue332Timeout):
					t.Errorf("QMP server did not stop by %s", timeoutAt)
				}
			})

			result := make(chan error, 1)
			go func() {
				monitor, connectErr := Connect(socketPath, "", nil, "", nil)
				if connectErr != nil {
					result <- connectErr
					return
				}

				// Let the monitor's own initial ring buffer read go first, a disconnect racing it trips the race detector.
				deadline := time.Now().Add(issue332Timeout)
				for !server.sawRingbufRead() && time.Now().Before(deadline) {
					time.Sleep(time.Millisecond)
				}

				resizeErr := monitor.UpdateBlockSize(tc.nodeName, tc.size)
				monitor.Disconnect()
				result <- resizeErr
			}()

			var resizeErr error
			select {
			case resizeErr = <-result:
			case timeoutAt := <-time.After(2 * issue332Timeout):
				t.Fatalf("Resize did not finish by %s", timeoutAt)
			}

			if tc.wantErr == "" {
				require.NoError(t, resizeErr)
			} else if tc.queryError {
				require.Error(t, resizeErr)
				require.Contains(t, resizeErr.Error(), tc.wantErr)
			} else {
				require.EqualError(t, resizeErr, tc.wantErr)
			}

			server.mu.Lock()
			resizes := append([]issue332Resize(nil), server.resizes...)
			server.mu.Unlock()

			if tc.wantResize {
				require.Equal(t, []issue332Resize{{NodeName: tc.nodeName, Size: tc.wantSize}}, resizes)
			} else {
				require.Empty(t, resizes)
			}
		})
	}
}
