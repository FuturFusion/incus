//go:build linux

package qmp

import (
	"encoding/json"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/shared/logger"
)

// issue606Logger records the warnings about QMP logs.
type issue606Logger struct {
	logger.Logger

	mu       sync.Mutex
	warnings map[string]int
}

// issue606Log is the daemon log of all tests of this package, as monitors of other tests may still use it.
var issue606Log = &issue606Logger{warnings: map[string]int{}}

func init() {
	issue606Log.Logger = logger.Log
	logger.Log = issue606Log
}

// Warn records the message for the log file it's about.
func (l *issue606Logger) Warn(msg string, args ...logger.Ctx) {
	l.mu.Lock()
	defer l.mu.Unlock()

	for _, ctx := range args {
		l.warnings[fmt.Sprintf("%s: %v", msg, ctx["path"])]++
	}

	l.Logger.Warn(msg, args...)
}

// count returns how often the message was logged for the log file.
func (l *issue606Logger) count(msg string, path string) int {
	l.mu.Lock()
	defer l.mu.Unlock()

	return l.warnings[fmt.Sprintf("%s: %v", msg, path)]
}

// TestIssue606LogFailure checks that a log that can't be written fails no command, is reported once, and goes on once there's room again.
func TestIssue606LogFailure(t *testing.T) {
	// Only the transport is needed, without the commands a monitor sends by itself.
	addr := &net.UnixAddr{Name: filepath.Join(t.TempDir(), "qmp.sock"), Net: "unix"}
	listener, err := net.ListenUnix("unix", addr)
	require.NoError(t, err)
	t.Cleanup(func() { _ = listener.Close() })

	client, err := net.DialUnix("unix", nil, addr)
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close() })

	server, err := listener.AcceptUnix()
	require.NoError(t, err)
	t.Cleanup(func() { _ = server.Close() })

	received := make(chan string, 100)
	go func() {
		decoder, encoder := json.NewDecoder(server), json.NewEncoder(server)
		for {
			var command issue40Command
			err := decoder.Decode(&command)
			if err != nil {
				return
			}

			received <- command.Execute
			_ = encoder.Encode(map[string]any{"event": "RTC_CHANGE", "data": map[string]any{}})
			_ = encoder.Encode(map[string]any{"id": command.ID, "return": map[string]any{"status": "running"}})
		}
	}()

	path := filepath.Join(t.TempDir(), "qemu.qmp.log")
	log, err := newQmpLog(path)
	require.NoError(t, err)
	roomy := log.log
	full, err := os.OpenFile("/dev/full", os.O_WRONLY, 0)
	require.NoError(t, err)
	t.Cleanup(func() {
		_ = roomy.Close()
		_ = full.Close()
	})

	protocol := &qemuMachineProtocol{uc: client, commandLock: make(chan struct{}, 1), log: log}
	go protocol.listen(client, make(chan qmpEvent, 100), &protocol.replies)
	monitor := &Monitor{qmp: protocol}

	// The file is swapped under the lock of the log, as a file system that fills up or gets cleaned does it.
	swap := func(file *os.File) {
		log.mu.Lock()
		defer log.mu.Unlock()

		log.log = file
	}

	status := func(times int) {
		for range times {
			status, err := monitor.Status()
			require.NoError(t, err)
			require.Equal(t, "running", status, "The result of the command must come back")
			require.Equal(t, "query-status", <-received)
		}
	}

	status(1)
	require.Equal(t, 0, issue606Log.count("Failed writing QMP log", path))

	for period := 1; period <= 2; period++ {
		swap(full)
		status(10)
		require.NoError(t, monitor.Pause(), "A command without a result must not fail either")
		require.Equal(t, "stop", <-received)
		require.Equal(t, period, issue606Log.count("Failed writing QMP log", path), "A full log is reported once, not for every line")

		before, err := os.ReadFile(path)
		require.NoError(t, err)

		swap(roomy)
		status(1)
		after, err := os.ReadFile(path)
		require.NoError(t, err)
		added := string(after[len(before):])
		require.Contains(t, added, "QUERY: ")
		require.Contains(t, added, "REPLY: ")
		require.Contains(t, added, "Event: ")
		require.Equal(t, period, issue606Log.count("Failed writing QMP log", path))
	}
}

// TestIssue606LogUnopenable checks that a VM is managed without its log when that can't be opened, as after a restart of the daemon on a read-only file system.
func TestIssue606LogUnopenable(t *testing.T) {
	path := filepath.Join(t.TempDir(), "qmp.sock")
	listener, err := net.Listen("unix", path)
	require.NoError(t, err)
	t.Cleanup(func() { _ = listener.Close() })

	firstRead := make(chan struct{}, 100)
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			return
		}

		decoder, encoder := json.NewDecoder(conn), json.NewEncoder(conn)
		_ = encoder.Encode(map[string]any{"QMP": map[string]any{"version": map[string]any{}, "capabilities": []string{}}})
		for {
			var command issue40Command
			err := decoder.Decode(&command)
			if err != nil {
				return
			}

			var result any = map[string]any{"status": "running"}
			if command.Execute == "ringbuf-read" {
				result = ""
				firstRead <- struct{}{}
			}

			_ = encoder.Encode(map[string]any{"id": command.ID, "return": result})
		}
	}()

	// A directory can't be opened for writing, whoever runs the test.
	unopenable := t.TempDir()
	monitor, err := Connect(path, "", nil, unopenable, nil)
	require.NoError(t, err)
	t.Cleanup(monitor.Disconnect)

	// The monitor reads once by itself, which must not race the disconnect. Commands run one at a time.
	<-firstRead

	status, err := monitor.Status()
	require.NoError(t, err)
	require.Equal(t, "running", status)
	require.Equal(t, 1, issue606Log.count("Failed opening QMP log", unopenable))
}
