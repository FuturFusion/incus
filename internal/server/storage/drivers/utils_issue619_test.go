//go:build linux && cgo && !agent

package drivers

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	"github.com/lxc/incus/v7/internal/linux"
)

// TestIssue619RegenerateUUIDTools checks which tools run on a filesystem that can't be mounted to replay its log.
func TestIssue619RegenerateUUIDTools(t *testing.T) {
	const success = `printf 'Clearing log and setting UUID\nwriting all SBs\nnew UUID = 27f9a382-f469-45b4-af75-a49b4a52615e\n'`
	const dirty = `printf 'ERROR: The filesystem has valuable metadata changes in a log which needs to\nbe replayed.\n'`
	const failure = `echo 'issue619 failure' >&2; exit 1`

	rows := []struct {
		name     string
		fs       string
		xfsAdmin string
		discard  string
		noTmpDir bool
		want     []string
		wantErr  string
	}{
		{name: "xfs-clean", fs: "xfs", xfsAdmin: success, want: []string{"xfs_admin -U generate"}},
		{name: "xfs-log", fs: "xfs", xfsAdmin: dirty, want: []string{"xfs_admin -U generate", "xfs_repair -o force_geometry -L", "xfs_admin -U generate"}},
		{name: "xfs-log-discard-fails", fs: "xfs", xfsAdmin: dirty, discard: failure, want: []string{"xfs_admin -U generate", "xfs_repair -o force_geometry -L"}, wantErr: "issue619 failure"},
		{name: "xfs-log-no-tmpdir", fs: "xfs", xfsAdmin: dirty, noTmpDir: true, want: []string{"xfs_admin -U generate"}, wantErr: "no such file"},
		{name: "xfs-admin-fails", fs: "xfs", xfsAdmin: failure, want: []string{"xfs_admin -U generate"}, wantErr: "issue619 failure"},
		{name: "btrfs", fs: "btrfs", want: []string{"btrfs rescue zero-log", "btrfstune -f -u"}},
		{name: "btrfs-discard-fails", fs: "btrfs", discard: failure, want: []string{"btrfs rescue zero-log"}, wantErr: "issue619 failure"},
		{name: "btrfs-no-tmpdir", fs: "btrfs", noTmpDir: true, wantErr: "no such file"},
	}

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			dir := t.TempDir()
			tmpDir := filepath.Join(dir, "tmp")
			if !row.noTmpDir {
				require.NoError(t, os.Mkdir(tmpDir, 0o700))
			}

			for tool, result := range map[string]string{"xfs_admin": row.xfsAdmin, "xfs_repair": row.discard, "btrfs": row.discard, "btrfstune": ""} {
				script := fmt.Sprintf("#!/bin/sh\necho \"%s $*\" >> %q\n%s\n", tool, filepath.Join(dir, "calls"), result)
				require.NoError(t, os.WriteFile(filepath.Join(dir, tool), []byte(script), 0o700))
			}

			t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
			t.Setenv("TMPDIR", tmpDir)

			device := filepath.Join(dir, "device")
			require.NoError(t, os.WriteFile(device, nil, 0o600))

			err := regenerateFilesystemUUID(row.fs, device)
			if row.wantErr == "" {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, row.wantErr)
			}

			calls, err := os.ReadFile(filepath.Join(dir, "calls"))
			if row.want == nil {
				require.ErrorIs(t, err, fs.ErrNotExist)
			} else {
				require.NoError(t, err)
				require.Equal(t, strings.Join(row.want, " "+device+"\n")+" "+device+"\n", string(calls))
			}

			if !row.noTmpDir {
				left, err := os.ReadDir(tmpDir)
				require.NoError(t, err)
				require.Empty(t, left)
			}
		})
	}
}

// TestIssue619ReplayKernel checks that a copied filesystem keeps its content when it gets a new UUID, with the real tools.
func TestIssue619ReplayKernel(t *testing.T) {
	if os.Geteuid() != 0 {
		t.Skip("Mounting needs root")
	}

	uuidOffsets := map[string]int64{"xfs": 32, "btrfs": 65536 + 32}
	uuidTools := map[string]string{"xfs": "xfs_admin", "btrfs": "btrfstune"}
	discardTools := map[string]string{"xfs": "xfs_repair", "btrfs": "btrfs"}

	for _, fsType := range []string{"xfs", "btrfs"} {
		for _, crashed := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s-crashed=%t", fsType, crashed), func(t *testing.T) {
				for _, tool := range []string{"cmp", "cp", "losetup", "mkfs." + fsType, uuidTools[fsType], discardTools[fsType]} {
					_, err := exec.LookPath(tool)
					if err != nil {
						t.Skipf("No %s", tool)
					}
				}

				run := func(name string, args ...string) {
					output, err := exec.Command(name, args...).CombinedOutput()
					require.NoError(t, err, string(output))
				}

				// Use a private mount namespace, it goes away with the thread of the subtest.
				runtime.LockOSThread()
				err := unix.Unshare(unix.CLONE_NEWNS)
				if errors.Is(err, unix.EPERM) {
					t.Skip("Mounting needs CAP_SYS_ADMIN")
				}

				require.NoError(t, err)
				require.NoError(t, unix.Mount("", "/", "", unix.MS_REC|unix.MS_PRIVATE, ""))

				dir := t.TempDir()
				originPath, copyPath, tmpDir := filepath.Join(dir, "origin"), filepath.Join(dir, "copy"), filepath.Join(dir, "tmp")
				for _, path := range []string{originPath, copyPath, tmpDir} {
					require.NoError(t, os.Mkdir(path, 0o700))
				}

				// Record any use of the tool that throws the log away.
				discarded := filepath.Join(dir, "discarded")
				discardTool, err := exec.LookPath(discardTools[fsType])
				require.NoError(t, err)
				script := fmt.Sprintf("#!/bin/sh\n: > %q\nexec %q \"$@\"\n", discarded, discardTool)
				require.NoError(t, os.WriteFile(filepath.Join(dir, discardTools[fsType]), []byte(script), 0o700))
				t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
				t.Setenv("TMPDIR", tmpDir)

				// attach returns a loop device for an image.
				attach := func(image string) string {
					var output []byte
					var err error

					// Something else on the host may take the free device first.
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
						_ = unix.Unmount(copyPath, unix.MNT_DETACH)
						_ = unix.Unmount(originPath, unix.MNT_DETACH)
						assert.NoError(t, exec.Command("losetup", "--detach", device).Run())
					})

					return device
				}

				// replace writes files as applications do, each with its own content.
				replace := func(name string, round int) {
					for i := range 50 {
						path := filepath.Join(originPath, fmt.Sprintf("%s%d", name, i))
						file, err := os.Create(path + ".tmp")
						require.NoError(t, err)
						_, err = file.WriteString(strings.Repeat(fmt.Sprintf("%s%d round %d\n", name, i, round), 400))
						require.NoError(t, err)
						require.NoError(t, file.Sync())
						require.NoError(t, file.Close())
						require.NoError(t, os.Rename(path+".tmp", path))
					}

					// Renames are only safe once the directory is synced too.
					root, err := os.Open(originPath)
					require.NoError(t, err)
					require.NoError(t, root.Sync())
					require.NoError(t, root.Close())
				}

				// content returns the first line of each file, or how long the file is if its lines differ.
				content := func(root string) map[string]string {
					files := map[string]string{}
					require.NoError(t, filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
						if err != nil || entry.IsDir() {
							return err
						}

						data, err := os.ReadFile(path)
						line, _, _ := strings.Cut(string(data), "\n")
						if string(data) != strings.Repeat(line+"\n", 400) {
							line = fmt.Sprintf("mixed content, %d bytes", len(data))
						}

						files[strings.TrimPrefix(path, root)] = line

						return err
					}))

					return files
				}

				uuid := func(image string) string {
					file, err := os.Open(image)
					require.NoError(t, err)
					defer func() { _ = file.Close() }()

					buf := make([]byte, 16)
					_, err = file.ReadAt(buf, uuidOffsets[fsType])
					require.NoError(t, err)

					return fmt.Sprintf("%x", buf)
				}

				originImage, copyImage := filepath.Join(dir, "origin.img"), filepath.Join(dir, "copy.img")
				require.NoError(t, os.WriteFile(originImage, nil, 0o600))
				require.NoError(t, os.Truncate(originImage, 320<<20))
				run("mkfs."+fsType, "-q", originImage)
				originDevice := attach(originImage)
				require.NoError(t, TryMount(originDevice, originPath, fsType, 0, ""))

				replace("app", 1)
				replace("gone", 1)
				require.NoError(t, linux.SyncFS(originPath))

				// These changes are only in the log at first.
				replace("app", 2)
				for i := range 50 {
					require.NoError(t, os.Remove(filepath.Join(originPath, fmt.Sprintf("gone%d", i))))
				}

				replace("new", 2)
				want := content(originPath)
				require.Len(t, want, 100)

				// The copy of the image of a mounted filesystem is what a crash leaves behind.
				if !crashed {
					require.NoError(t, TryUnmount(originPath, 0))
				}

				// Copy again if something was written in the meantime, so that the image is consistent.
				consistent := false
				for range 10 {
					run("cp", "--sparse=always", originImage, copyImage)
					consistent = exec.Command("cmp", "--silent", originImage, copyImage).Run() == nil
					if consistent {
						break
					}
				}

				require.True(t, consistent)
				if !crashed {
					require.NoError(t, TryMount(originDevice, originPath, fsType, 0, ""))
				}

				copyDevice := attach(copyImage)
				require.Equal(t, uuid(originImage), uuid(copyImage))
				oldUUID := uuid(originImage)

				// The original is mounted, as with the copy of a running instance.
				require.NoError(t, regenerateFilesystemUUID(fsType, copyDevice))
				require.NoError(t, TryMount(copyDevice, copyPath, fsType, 0, ""))
				require.Equal(t, want, content(copyPath))
				require.NotEqual(t, oldUUID, uuid(copyImage))

				require.NoFileExists(t, discarded)
				left, err := os.ReadDir(tmpDir)
				require.NoError(t, err)
				require.Empty(t, left)

				replace("later", 3)
				require.Equal(t, want, content(copyPath))
				require.Equal(t, oldUUID, uuid(originImage))
				require.Len(t, content(originPath), 150)
			})
		}
	}
}
