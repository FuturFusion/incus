//go:build linux

package resources

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

// issue722RemovedFile returns a path that fails with ENODEV, as a sysfs file does when its device was just removed.
func issue722RemovedFile(t *testing.T) string {
	t.Helper()

	// The files of a removed cgroup behave the same and need no device.
	dir, err := os.MkdirTemp("/sys/fs/cgroup", "incus-issue722-")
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

// TestIssue722VanishedDisk checks that a disk that goes away while GetStorage reads it is left out and the other disks are returned,
// while any other failure to read a disk still fails (issue 722).
func TestIssue722VanishedDisk(t *testing.T) {
	tests := []struct {
		name    string
		file    string // The file of the second disk that is changed.
		content string // Its content; "missing" removes it, "removed" links it to a file of a removed device.
		wantErr string
	}{
		{name: "nothing_vanished"},
		{name: "file_missing", file: "ro", content: "missing"},
		{name: "file_removed", file: "size", content: "removed"},
		{name: "partition_removed", file: "zz722ab1/size", content: "removed"},
		{name: "file_unreadable", file: "size", content: "big", wantErr: `invalid syntax`},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			saved := []string{sysClassBlock, devDiskByPath, devDiskByID, runUdevData}
			t.Cleanup(func() {
				sysClassBlock, devDiskByPath, devDiskByID, runUdevData = saved[0], saved[1], saved[2], saved[3]
			})

			dir := t.TempDir()
			sysClassBlock, devDiskByPath, devDiskByID, runUdevData = filepath.Join(dir, "block"), filepath.Join(dir, "by-path"), filepath.Join(dir, "by-id"), filepath.Join(dir, "udev")

			// Two disks of 1 MiB, the second with a partition, which is in its disk's directory and linked from the list as in sysfs.
			for _, name := range []string{"zz722a", "zz722ab", "zz722ab1"} {
				path := filepath.Join(sysClassBlock, name)
				if name == "zz722ab1" {
					path = filepath.Join(sysClassBlock, "zz722ab", name)
					require.NoError(t, os.MkdirAll(path, 0o700))
					require.NoError(t, os.Symlink(path, filepath.Join(sysClassBlock, name)))
					require.NoError(t, os.WriteFile(filepath.Join(path, "partition"), []byte("1\n"), 0o600))
				} else {
					require.NoError(t, os.MkdirAll(filepath.Join(path, "device"), 0o700))
					require.NoError(t, os.WriteFile(filepath.Join(path, "removable"), []byte("0\n"), 0o600))
				}

				for file, content := range map[string]string{"dev": "250:0", "ro": "0", "size": "2048"} {
					require.NoError(t, os.WriteFile(filepath.Join(path, file), []byte(content+"\n"), 0o600))
				}
			}

			if tt.file != "" {
				path := filepath.Join(sysClassBlock, "zz722ab", tt.file)
				if filepath.Dir(tt.file) != "." {
					path = filepath.Join(sysClassBlock, tt.file)
				}

				require.NoError(t, os.Remove(path))
				switch tt.content {
				case "missing":
				case "removed":
					require.NoError(t, os.Symlink(issue722RemovedFile(t), path))
				default:
					require.NoError(t, os.WriteFile(path, []byte(tt.content+"\n"), 0o600))
				}
			}

			storage, err := GetStorage()
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
				return
			}

			require.NoError(t, err)

			ids := []string{}
			for _, disk := range storage.Disks {
				ids = append(ids, disk.ID)
			}

			if tt.file == "" {
				require.Equal(t, []string{"zz722a", "zz722ab"}, ids)
				require.EqualValues(t, 3, storage.Total)
				// zz722ab1 isn't a partition of zz722a although its name starts with it.
				require.Empty(t, storage.Disks[0].Partitions)
				require.Len(t, storage.Disks[1].Partitions, 1)
			} else {
				require.Equal(t, []string{"zz722a"}, ids)
				require.EqualValues(t, 1, storage.Total)
				require.EqualValues(t, 1024*1024, storage.Disks[0].Size)
			}
		})
	}
}
