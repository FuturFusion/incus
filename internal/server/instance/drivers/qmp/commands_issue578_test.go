//go:build linux

package qmp

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// issue578Run runs a command and returns its output.
func issue578Run(t *testing.T, name string, args ...string) []byte {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	out, err := exec.CommandContext(ctx, name, args...).CombinedOutput()
	require.NoError(t, err, string(out))

	return out
}

// issue578Daemon starts a QEMU storage daemon holding a chain of qcow2 layers and returns its monitor and the images.
// The images record other names than the ones they are opened by, as with the fd sets of a running instance.
func issue578Daemon(t *testing.T, layers int) (*Monitor, []string) {
	t.Helper()

	for _, name := range []string{"qemu-storage-daemon", "qemu-img"} {
		_, err := exec.LookPath(name)
		if err != nil {
			t.Skipf("%s not available", name)
		}
	}

	// Keep the socket path within its 108 characters, whatever the test's name or TMPDIR.
	dir, err := os.MkdirTemp("/tmp", "i578")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(dir) })

	// Killing the daemon ends a wait for a job that never does.
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	socketPath := filepath.Join(dir, "qmp.sock")
	daemon := exec.CommandContext(ctx, "qemu-storage-daemon", "--chardev", "socket,id=qmp,server=on,wait=off,path="+socketPath, "--monitor", "chardev=qmp")
	stderr := &bytes.Buffer{}
	daemon.Stderr = stderr
	require.NoError(t, daemon.Start())

	t.Cleanup(func() {
		cancel()
		_ = daemon.Wait()
		if t.Failed() {
			t.Logf("Storage daemon: %s %s", daemon.ProcessState, stderr)
		}
	})

	var monitor *Monitor
	require.Eventually(t, func() bool {
		monitor, err = Connect(socketPath, "", nil, "", nil)
		return err == nil
	}, 10*time.Second, 10*time.Millisecond)
	t.Cleanup(monitor.Disconnect)

	images := make([]string, layers)
	for i := range layers {
		images[i] = filepath.Join(dir, fmt.Sprintf("layer%d.qcow2", i))
		node := map[string]any{
			"driver":    "qcow2",
			"node-name": fmt.Sprintf("layer%d", i),
			"file":      map[string]any{"driver": "file", "filename": images[i]},
		}

		issue578Run(t, "qemu-img", "create", "-q", "-f", "qcow2", images[i], "1M")
		if i > 0 {
			issue578Run(t, "qemu-img", "rebase", "-u", "-f", "qcow2", "-F", "qcow2", "-b", fmt.Sprintf("/dev/vg/snap%d", i-1), images[i])
			node["backing"] = fmt.Sprintf("layer%d", i-1)
		}

		require.NoError(t, monitor.Run("blockdev-add", node, nil))
	}

	return monitor, images
}

// TestIssue578BlockCommitDeepChain checks against a real QEMU block layer that merging a layer survives any number of older layers.
func TestIssue578BlockCommitDeepChain(t *testing.T) {
	const layers = 14
	head := layers - 1

	// backingFile returns the backing file an image records.
	backingFile := func(t *testing.T, image string) string {
		t.Helper()

		var info struct {
			BackingFile string `json:"backing-filename"`
		}

		err := json.Unmarshal(issue578Run(t, "qemu-img", "info", "-U", "--output=json", image), &info)
		require.NoError(t, err)

		return info.BackingFile
	}

	t.Run("intermediate", func(t *testing.T) {
		monitor, images := issue578Daemon(t, layers)

		err := monitor.BlockCommit("layer13", "layer12", "layer11", "/dev/vg/merged")
		require.NoError(t, err)
		require.NoError(t, monitor.ping())
		require.Equal(t, "/dev/vg/merged", backingFile(t, images[head]))
	})

	t.Run("active", func(t *testing.T) {
		monitor, images := issue578Daemon(t, layers)

		err := monitor.BlockCommit("layer13", "", "layer12", "")
		require.NoError(t, err)
		require.NoError(t, monitor.ping())
		require.Equal(t, "/dev/vg/snap11", backingFile(t, images[head-1]))
	})
}
