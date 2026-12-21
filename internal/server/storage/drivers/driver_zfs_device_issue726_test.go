//go:build linux && cgo && !agent

package drivers

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/state"
	"github.com/lxc/incus/v7/shared/logger"
)

// TestIssue726CreateHidden checks that a volume that needs a filesystem is created without a visible device, as ZFS would replace that
// device while it is being formatted.
func TestIssue726CreateHidden(t *testing.T) {
	f := issue533Setup(t, "zvol")
	zfsPath, err := exec.LookPath("zfs")
	require.NoError(t, err)
	script, err := os.ReadFile(zfsPath)
	require.NoError(t, err)
	create := "case \"$verb\" in\ncreate)\n\twhile [ $# -gt 1 ]; do shift; done\n\techo NEW > \"$(file \"$1\")\"\n\t;;\n"
	require.Equal(t, 1, strings.Count(string(script), "case \"$verb\" in\n"))
	require.NoError(t, os.WriteFile(zfsPath, []byte(strings.Replace(string(script), "case \"$verb\" in\n", create, 1)), 0o700))

	// The new volume has to be activated before it is formatted, which fails here.
	ds := f.d.dataset(f.vol, false)
	f.fail("get-volmode", ds)
	f.vol.SetConfigSize("64MiB")
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	f.d.state = &state.State{ShutdownCtx: ctx}
	err = f.d.CreateVolume(f.vol, nil, nil)
	calls := f.read(filepath.Join(f.state, "log"))
	require.ErrorContains(t, err, "issue531 get-volmode failure", "calls:\n%s", calls)
	creates := issue637Lines(calls, "zfs create ")
	require.Len(t, creates, 1)
	require.Contains(t, creates[0], "-o volmode=none ")
	require.NotContains(t, calls, "volmode=dev")
	require.NoFileExists(t, f.file(ds))
}

// issue726Pool returns the driver on a real pool in a file, or skips the test where ZFS isn't available.
func issue726Pool(t *testing.T) *zfs {
	t.Helper()
	_, err := os.Stat("/sys/module/zfs")
	if err != nil || os.Geteuid() != 0 {
		t.Skip("needs root and the zfs kernel module")
	}

	for _, tool := range []string{"zpool", "zfs"} {
		_, err := exec.LookPath(tool)
		if err != nil {
			t.Skipf("%s not available", tool)
		}
	}

	t.Setenv("INCUS_DIR", t.TempDir())
	file := filepath.Join(t.TempDir(), "pool.img")
	require.NoError(t, os.WriteFile(file, nil, 0o600))
	require.NoError(t, os.Truncate(file, 2<<30))
	pool := fmt.Sprintf("issue726p%d", os.Getpid())
	out, err := exec.Command("zpool", "create", "-o", "cachefile=none", "-m", "none", pool, file).CombinedOutput()
	require.NoError(t, err, string(out))
	t.Cleanup(func() { _ = exec.Command("zpool", "destroy", "-f", pool).Run() })

	d := &zfs{}
	d.init(&state.State{ShutdownCtx: context.Background()}, "pool", map[string]string{"zfs.pool_name": pool}, logger.Log, nil, nil)
	require.NoError(t, d.load())
	require.NoError(t, d.ensureInitialDatasets(false))
	require.NoError(t, os.MkdirAll(filepath.Join(GetPoolMountPath("pool"), "custom"), 0o711))
	return d
}

// TestIssue726DeviceStays checks with real ZFS that the device of a volume is not replaced once the driver has returned its path, with many
// volumes received or created and activated at the same time.
func TestIssue726DeviceStays(t *testing.T) {
	d := issue726Pool(t)
	source := NewVolume(d, "pool", VolumeTypeCustom, ContentTypeBlock, "default_source", map[string]string{}, d.config)
	source.SetConfigSize("16MiB")
	require.NoError(t, d.CreateVolume(source, nil, nil))
	out, err := exec.Command("zfs", "snapshot", d.dataset(source, false)+"@send").CombinedOutput()
	require.NoError(t, err, string(out))
	stream, err := exec.Command("zfs", "send", d.dataset(source, false)+"@send").Output()
	require.NoError(t, err)

	// inode identifies the device node: a replaced device has a new one, also under its old number.
	inode := func(path string) uint64 {
		info, err := os.Stat(path)
		if err != nil {
			return 0
		}

		stat, ok := info.Sys().(*syscall.Stat_t)
		if !ok {
			return 0
		}

		return stat.Ino
	}

	var wg sync.WaitGroup
	errs := make([]error, 24)
	for i := range errs {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs[i] = func() error {
				vol := NewVolume(d, "pool", VolumeTypeCustom, ContentTypeBlock, fmt.Sprintf("default_v%d", i), map[string]string{}, d.config)
				var err error
				if i%2 == 0 {
					err = d.receiveDataset(vol, bytes.NewReader(stream), nil)
				} else {
					vol.SetConfigSize("16MiB")
					err = d.createVolume(d.dataset(vol, false), 16<<20, "volmode=none")
				}

				if err != nil {
					return err
				}

				err = d.MountVolume(vol, nil)
				if err != nil {
					return err
				}

				path, err := d.GetVolumeDiskPath(vol)
				if err != nil {
					return err
				}

				before := inode(path)
				time.Sleep(1500 * time.Millisecond)
				now, err := d.GetVolumeDiskPath(vol)
				if err != nil {
					return err
				}

				if before == 0 || now != path || inode(path) != before {
					return fmt.Errorf("the device %q of volume %q was replaced, now %q", path, vol.name, now)
				}

				_, err = d.UnmountVolume(vol, false, nil)
				return err
			}()
		}()
	}

	wg.Wait()
	for _, err := range errs {
		require.NoError(t, err)
	}
}
