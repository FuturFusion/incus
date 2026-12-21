//go:build linux && cgo && !agent

package drivers

import (
	"bytes"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	"github.com/lxc/incus/v7/internal/linux"
)

// TestIssue661DamagedLog checks that UUID regeneration refuses a copy with an unreplayable log.
func TestIssue661DamagedLog(t *testing.T) {
	if os.Geteuid() != 0 {
		t.Skip("Mounting needs root")
	}

	tools := map[string][]string{
		"xfs":   {"mkfs.xfs", "xfs_admin", "xfs_db", "xfs_logprint"},
		"btrfs": {"mkfs.btrfs", "btrfstune", "btrfs"},
	}

	for _, fsType := range []string{"xfs", "btrfs"} {
		t.Run(fsType, func(t *testing.T) {
			for _, tool := range append([]string{"cmp", "cp", "losetup"}, tools[fsType]...) {
				_, err := exec.LookPath(tool)
				if err != nil {
					t.Skipf("No %s", tool)
				}
			}

			// The private mount namespace goes away with the subtest's thread.
			runtime.LockOSThread()
			err := unix.Unshare(unix.CLONE_NEWNS)
			if errors.Is(err, unix.EPERM) {
				t.Skip("Mounting needs CAP_SYS_ADMIN")
			}

			require.NoError(t, err)
			require.NoError(t, unix.Mount("", "/", "", unix.MS_REC|unix.MS_PRIVATE, ""))

			dir := t.TempDir()
			originPath := t.TempDir()
			tmpDir := t.TempDir()
			t.Setenv("TMPDIR", tmpDir)
			t.Setenv("LC_ALL", "C")

			attach := func(image string) string {
				t.Helper()

				var output []byte
				var err error

				// Another process may take the free loop device first.
				for range 10 {
					output, err = exec.Command("losetup", "--find", "--show", image).Output()
					if err == nil {
						break
					}

					time.Sleep(50 * time.Millisecond)
				}

				require.NoError(t, err)
				device := strings.TrimSpace(string(output))
				t.Cleanup(func() {
					assert.NoError(t, exec.Command("losetup", "--detach", device).Run())
				})

				return device
			}

			originImage := filepath.Join(dir, "origin.img")
			copyImage := filepath.Join(dir, "copy.img")
			damagedImage := filepath.Join(dir, "damaged.img")
			require.NoError(t, os.WriteFile(originImage, nil, 0o600))
			require.NoError(t, os.Truncate(originImage, 320<<20))
			issue661Run(t, "mkfs."+fsType, "-q", originImage)

			originDevice := attach(originImage)
			require.NoError(t, TryMount(originDevice, originPath, fsType, 0, ""))
			t.Cleanup(func() { assert.NoError(t, unix.Unmount(originPath, unix.MNT_DETACH)) })

			// Sync each file before renaming it, then sync the directory.
			write := func(name string) {
				t.Helper()

				for i := range 50 {
					path := filepath.Join(originPath, fmt.Sprintf("%s%d", name, i))
					file, err := os.Create(path + ".tmp")
					require.NoError(t, err)
					_, err = file.WriteString(strings.Repeat(fmt.Sprintf("%s%d\n", name, i), 400))
					require.NoError(t, err)
					require.NoError(t, file.Sync())
					require.NoError(t, file.Close())
					require.NoError(t, os.Rename(path+".tmp", path))
				}

				root, err := os.Open(originPath)
				require.NoError(t, err)
				require.NoError(t, root.Sync())
				require.NoError(t, root.Close())
			}

			// Write another batch after the filesystem sync to leave changes for log replay.
			write("old")
			require.NoError(t, linux.SyncFS(originPath))
			write("new")

			// Copy the mounted image again if it changed during the copy.
			consistent := false
			for range 10 {
				issue661Run(t, "cp", "--sparse=always", originImage, copyImage)
				consistent = exec.Command("cmp", "--silent", originImage, copyImage).Run() == nil
				if consistent {
					break
				}
			}

			require.True(t, consistent)
			issue661DamageLog(t, fsType, copyImage)
			issue661Run(t, "cp", "--sparse=always", copyImage, damagedImage)

			copyDevice := attach(copyImage)
			err = regenerateFilesystemUUID(fsType, copyDevice)
			require.ErrorContains(t, err, fmt.Sprintf("Failed to mount the %s filesystem on %q to replay its log", fsType, copyDevice))

			var errno syscall.Errno
			require.ErrorAs(t, err, &errno)

			issue661Run(t, "cmp", "--silent", damagedImage, copyImage)
			left, err := os.ReadDir(tmpDir)
			require.NoError(t, err)
			require.Empty(t, left)
		})
	}
}

// issue661Run runs a filesystem test command and returns its output.
func issue661Run(t *testing.T, name string, args ...string) string {
	t.Helper()

	output, err := exec.Command(name, args...).CombinedOutput()
	require.NoErrorf(t, err, "%s %v: %s", name, args, output)

	return string(output)
}

// issue661DamageLog corrupts the active log of an unmounted filesystem image.
func issue661DamageLog(t *testing.T, fsType string, image string) {
	t.Helper()

	file, err := os.OpenFile(image, os.O_RDWR, 0)
	require.NoError(t, err)
	defer func() { assert.NoError(t, file.Close()) }()

	overwrite := func(offset int64, size int) {
		t.Helper()

		buf := make([]byte, size)
		_, err := rand.Read(buf)
		require.NoError(t, err)
		_, err = file.WriteAt(buf, offset)
		require.NoError(t, err)
	}

	switch fsType {
	case "xfs":
		output := issue661Run(t, "xfs_db", "-r", "-c", "sb 0", "-c", "p logstart", "-c", "p blocksize", "-c", "p agblocks", "-c", "p agblklog", image)
		values := map[string]int64{}
		for _, line := range strings.Split(output, "\n") {
			key, value, found := strings.Cut(line, " = ")
			if found {
				values[key], err = strconv.ParseInt(value, 10, 64)
				require.NoError(t, err)
			}
		}

		for _, key := range []string{"logstart", "blocksize", "agblocks", "agblklog"} {
			require.Positive(t, values[key], "Invalid %s in %s", key, output)
		}

		// Convert the allocation group number and block number into a byte offset.
		agno := values["logstart"] >> values["agblklog"]
		agbno := values["logstart"] & (1<<values["agblklog"] - 1)
		start := (agno*values["agblocks"] + agbno) * values["blocksize"]

		// xfs_logprint reports the log tail and head in 512-byte blocks.
		logOutput, _ := exec.Command("xfs_logprint", "-t", image).CombinedOutput()
		_, after, found := strings.Cut(string(logOutput), "log tail: ")
		require.True(t, found, "Missing log tail in %s", logOutput)

		var tail, head int64
		_, err = fmt.Sscanf(after, "%d head: %d", &tail, &head)
		require.NoError(t, err)
		require.Greater(t, head, tail+2, "Invalid log range in %s", logOutput)

		for block := tail + 2; block < head; block += 16 {
			overwrite(start+block*512, 512)
		}

	case "btrfs":
		output := issue661Run(t, "btrfs", "inspect-internal", "dump-super", image)
		var logRoot uint64
		for _, line := range strings.Split(output, "\n") {
			fields := strings.Fields(line)
			if len(fields) == 2 && fields[0] == "log_root" {
				logRoot, err = strconv.ParseUint(fields[1], 10, 64)
				require.NoError(t, err)
			}
		}

		require.NotZero(t, logRoot, "No log tree in the copy")

		fsid := make([]byte, 16)
		_, err = file.ReadAt(fsid, 65536+32)
		require.NoError(t, err)

		// Match every copy of the log root by the filesystem UUID and logical address in its header.
		found := false
		chunk := make([]byte, 1<<20)
		for offset := int64(0); ; offset += int64(len(chunk)) {
			n, err := file.ReadAt(chunk, offset)
			for pos := 0; pos+56 <= n; pos += 4096 {
				if bytes.Equal(chunk[pos+32:pos+48], fsid) && binary.LittleEndian.Uint64(chunk[pos+48:pos+56]) == logRoot {
					overwrite(offset+int64(pos)+32, 4096-32)
					found = true
				}
			}

			if errors.Is(err, io.EOF) {
				break
			}

			require.NoError(t, err)
		}

		require.True(t, found, "Log tree root block not found")
	}
}
