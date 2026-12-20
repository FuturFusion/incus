//go:build linux

package qmp

import (
	"encoding/json"
	"net"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// TestIssue596SlowStorageCommands checks that commands waiting for the storage aren't given up after the limit of a query.
func TestIssue596SlowStorageCommands(t *testing.T) {
	for _, command := range []string{"blockdev-reopen", "dump-guest-memory", "query-fdsets", "remove-fd"} {
		require.Equal(t, operationCommandTimeout, commandTimeouts[command].limit, command)
	}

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
	require.NoError(t, server.SetDeadline(time.Now().Add(issue40Timeout)))

	protocol := &qemuMachineProtocol{uc: client, commandLock: make(chan struct{}, 1)}
	go protocol.listen(client, make(chan qmpEvent), &protocol.replies)

	serverErr := make(chan error, 1)
	go func() {
		var command issue40Command
		err := json.NewDecoder(server).Decode(&command)
		if err == nil {
			// QEMU flushes the image before it answers.
			time.Sleep(defaultCommandTimeout + 500*time.Millisecond)
			err = json.NewEncoder(server).Encode(map[string]any{"id": command.ID, "return": map[string]any{}})
		}

		serverErr <- err
	}()

	monitor := &Monitor{qmp: protocol}
	_, err = issue40Run(t, func() error { return monitor.BlockDevReopen([]map[string]any{{"node-name": "snap"}}) })
	require.NoError(t, err)
	require.NoError(t, <-serverErr)
}
