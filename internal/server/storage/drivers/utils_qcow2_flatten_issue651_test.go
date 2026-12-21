package drivers

import (
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// issue651QemuIO runs qemu-io on an image and returns its output.
func issue651QemuIO(t *testing.T, args ...string) string {
	t.Helper()

	out, err := exec.Command("qemu-io", args...).CombinedOutput()
	require.NoError(t, err, string(out))

	return string(out)
}

// TestIssue651FlattenWhileChainRuns checks that a copied layer is flattened while a running VM holds its backing chain writable.
func TestIssue651FlattenWhileChainRuns(t *testing.T) {
	for _, tool := range []string{"qemu-img", "qemu-io", "qemu-storage-daemon"} {
		_, err := exec.LookPath(tool)
		if err != nil {
			t.Skipf("%s not available", tool)
		}
	}

	// A comma in the path checks that the image path is passed as one option value.
	dir := filepath.Join(t.TempDir(), "pool,a")
	require.NoError(t, os.Mkdir(dir, 0o700))
	path := func(name string) string { return filepath.Join(dir, name) }

	// Three snapshot layers, each with its own data, and the running head on top.
	qemuImg(t, "create", "-f", "qcow2", path("s1"), "64M")
	issue651QemuIO(t, "-f", "qcow2", "-c", "write -P 1 0 1M", path("s1"))
	qemuImg(t, "create", "-f", "qcow2", "-b", path("s1"), "-F", "qcow2", path("s2"))
	issue651QemuIO(t, "-f", "qcow2", "-c", "write -P 2 1M 1M", path("s2"))
	qemuImg(t, "create", "-f", "qcow2", "-b", path("s2"), "-F", "qcow2", path("s3"))
	issue651QemuIO(t, "-f", "qcow2", "-c", "write -P 3 2M 1M", path("s3"))
	qemuImg(t, "create", "-f", "qcow2", "-b", path("s3"), "-F", "qcow2", path("head"))

	// The running VM opens every layer writable, as the qemu driver does.
	blockdev := func(node string, name string, backing string) string {
		dev := map[string]any{"driver": "qcow2", "node-name": node, "read-only": false, "file": map[string]any{"driver": "file", "filename": path(name)}}
		if backing != "" {
			dev["backing"] = backing
		}

		out, err := json.Marshal(dev)
		require.NoError(t, err)

		return string(out)
	}

	pidPath := filepath.Join(t.TempDir(), "qsd.pid")
	ctx, cancel := context.WithCancel(context.Background())
	daemon := exec.CommandContext(ctx, "qemu-storage-daemon", "--pidfile", pidPath,
		"--blockdev", blockdev("q1", "s1", ""),
		"--blockdev", blockdev("q2", "s2", "q1"),
		"--blockdev", blockdev("q3", "s3", "q2"),
		"--blockdev", blockdev("qh", "head", "q3"))
	require.NoError(t, daemon.Start())
	ended := make(chan struct{})
	go func() {
		_ = daemon.Wait()
		close(ended)
	}()

	t.Cleanup(func() {
		cancel()
		<-ended
	})

	// The daemon writes its PID file once it has opened everything. Asking qemu-img before that could take a lock it needs.
	for deadline := time.Now().Add(time.Minute); ; {
		_, err := os.Stat(pidPath)
		if err == nil {
			break
		}

		require.True(t, time.Now().Before(deadline), "The daemon didn't open its layers")

		select {
		case <-ended:
			require.Fail(t, "The daemon ended before it held its layers")
		case <-time.After(20 * time.Millisecond):
		}
	}

	out, err := exec.Command("qemu-img", "info", path("s1")).CombinedOutput()
	require.Error(t, err, "The running chain doesn't hold its layers")
	require.Contains(t, string(out), "lock")

	// A copy of a snapshot starts as a copy of its layer, still backed by the older layers of the source.
	for _, snapshot := range []string{"s2", "s3"} {
		t.Run(snapshot, func(t *testing.T) {
			content, err := os.ReadFile(path(snapshot))
			require.NoError(t, err)
			copyPath := path("copy-" + snapshot)
			require.NoError(t, os.WriteFile(copyPath, content, 0o600))

			err = Qcow2Flatten(copyPath)
			require.NoError(t, err)

			info, err := Qcow2Info(copyPath)
			require.NoError(t, err)
			require.Empty(t, info.BackingFilename)

			// The copy holds the data of its snapshot and of every older layer, and nothing newer.
			reads := []string{"read -P 1 0 1M", "read -P 2 1M 1M", "read -P 0 2M 1M"}
			if snapshot == "s3" {
				reads[2] = "read -P 3 2M 1M"
			}

			for _, read := range reads {
				out := issue651QemuIO(t, "-r", "-f", "qcow2", "-c", read, copyPath)
				require.NotContains(t, out, "Pattern verification failed", read)
			}
		})
	}

	// The running chain is left as it was.
	select {
	case <-ended:
		t.Fatal("The running chain ended")
	default:
	}

	for _, name := range []string{"s1", "s2", "s3"} {
		qemuImg(t, "check", "-U", "-q", path(name))
	}
}
