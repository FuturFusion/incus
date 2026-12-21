//go:build linux

package drivers

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	"github.com/lxc/incus/v7/internal/linux"
)

// issue705Device returns the number and the path of a block device without a mounted filesystem, to stand for a logical volume.
func issue705Device(t *testing.T) (string, string) {
	t.Helper()

	devices, _ := os.ReadDir("/sys/dev/block")
	for _, device := range devices {
		target, err := os.Readlink(filepath.Join("/sys/dev/block", device.Name()))
		require.NoError(t, err)

		devPath := filepath.Join("/dev", filepath.Base(target))
		mounted, err := deviceMounted(devPath)
		require.NoError(t, err)
		if !mounted {
			return device.Name(), devPath
		}
	}

	t.Skip("No block device to stand for the logical volumes")

	return "", ""
}

// TestIssue705ConfigVolumeOfMountedSnapshot checks that the config volume of a VM isn't deactivated, which would fail for two minutes, before the last of the mounts of its snapshots' configs is gone.
func TestIssue705ConfigVolumeOfMountedSnapshot(t *testing.T) {
	devNum, devPath := issue705Device(t)
	d, f, vol := issue597Volume(t, devNum)
	f.setFlag(t, "active")

	config := vol.NewVMBlockFilesystemVolume()
	err := d.MountVolume(config, nil)
	require.NoError(t, err)

	// A failed creation of the snapshot still has its config mounted from the same volume.
	snapVol, err := config.NewSnapshot("snap0")
	require.NoError(t, err)
	err = os.MkdirAll(snapVol.MountPath(), 0o700)
	require.NoError(t, err)
	err = unix.Mount(devPath, snapVol.MountPath(), "tmpfs", 0, "size=64k")
	require.NoError(t, err)
	t.Cleanup(func() { _ = unix.Unmount(snapVol.MountPath(), unix.MNT_DETACH) })
	snapVol.MountRefCountIncrement()

	unmounted, err := d.UnmountVolume(config, false, nil)
	require.NoError(t, err)
	require.True(t, unmounted)
	require.False(t, linux.IsMountPoint(config.MountPath()))
	require.Empty(t, f.requests(t))

	_, err = d.UnmountVolumeSnapshot(snapVol, nil)
	require.NoError(t, err)
	require.False(t, linux.IsMountPoint(snapVol.MountPath()))
	require.Equal(t, lvmRequests("vg/virtual-machines_issue597", "n"), f.requests(t))
}
