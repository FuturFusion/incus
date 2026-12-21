//go:build linux && cgo && !agent

package device

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

// issue707RemovedFile returns a path that fails with ENODEV, as a sysfs file does when its device was just removed.
func issue707RemovedFile(t *testing.T) string {
	t.Helper()

	// The files of a removed cgroup behave the same and need no device.
	dir, err := os.MkdirTemp("/sys/fs/cgroup", "incus-issue707-")
	if err != nil {
		t.Skipf("Cannot create a cgroup: %v", err)
	}

	file, err := os.Open(filepath.Join(dir, "cgroup.procs"))
	require.NoError(t, os.Remove(dir))
	if err != nil {
		t.Skipf("Cannot open a cgroup file: %v", err)
	}

	t.Cleanup(func() { _ = file.Close() })

	path := fmt.Sprintf("/proc/self/fd/%d", file.Fd())
	_, err = os.ReadFile(path)
	require.ErrorIs(t, err, unix.ENODEV)

	return path
}

// TestIssue707VanishedBlockDevice checks that only the removal of an unrelated block device is ignored when calculating limits.
func TestIssue707VanishedBlockDevice(t *testing.T) {
	tests := []struct {
		name      string
		disk      string // What the identifier of an unrelated disk links to.
		partition string // What the identifier of an unrelated partition links to.
		root      string // What the identifier of the root partition links to.
		wantErr   string
	}{
		{name: "nothing_vanished"},
		{name: "disk_missing", disk: "missing"},
		{name: "disk_removed", disk: "removed"},
		{name: "partition_missing", partition: "missing"},
		{name: "partition_removed", partition: "removed"},
		{name: "disk_unreadable", disk: ".", wantErr: "is a directory"},
		{name: "partition_unreadable", partition: ".", wantErr: "is a directory"},
		{name: "root_missing", root: "missing", wantErr: "Block device doesn't support quotas"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			inst, _ := issue456Fixture(t)
			inst.devices["root"]["limits.read"] = "10MB"

			dev := issue456NewDisk(inst, "root", inst.devices["root"], &issue448Logger{})
			rootBlocks, err := dev.getParentBlocks(inst.rootfsPath)
			require.NoError(t, err)

			sysClassBlockOrig := sysClassBlock
			t.Cleanup(func() { sysClassBlock = sysClassBlockOrig })
			sysClassBlock = t.TempDir()

			// add lists a disk or partition with an identifier, or with a link in its place.
			add := func(name string, identifier string, link string) {
				path := filepath.Join(sysClassBlock, name)
				require.NoError(t, os.MkdirAll(path, 0o700))
				if filepath.Dir(name) != "." {
					require.NoError(t, os.WriteFile(filepath.Join(path, "partition"), []byte("1\n"), 0o600))
				}

				if link == "removed" {
					link = issue707RemovedFile(t)
				}

				if link != "" {
					require.NoError(t, os.Symlink(link, filepath.Join(path, "dev")))
					return
				}

				require.NoError(t, os.WriteFile(filepath.Join(path, "dev"), []byte(identifier+"\n"), 0o600))
			}

			// What vanishes is listed first, and the made-up number of the root disk rules out guessing it.
			add("a", "999:0", tt.disk)
			add("b", "998:7", "")
			add("b/b1", "998:8", tt.partition)
			add("b/b2", rootBlocks[0], tt.root)

			got, err := dev.getDiskLimits()
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
				return
			}

			require.NoError(t, err)
			require.Equal(t, map[string]diskBlockLimit{"998:7": {readBps: 10000000}}, got)
		})
	}
}
