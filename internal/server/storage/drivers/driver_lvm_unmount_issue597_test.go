package drivers

import (
	"errors"
	"fmt"
	"os"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	"github.com/lxc/incus/v7/internal/linux"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/shared/logger"
)

// issue597LVM mounts an empty filesystem instead of a logical volume, unmounts and reference counts stay those of LVM.
type issue597LVM struct {
	*lvm
	t *testing.T
}

// MountVolume mounts a tmpfs at the path of the volume and takes a reference.
func (d *issue597LVM) MountVolume(vol Volume, op *operations.Operation) error {
	if !linux.IsMountPoint(vol.MountPath()) {
		err := os.MkdirAll(vol.MountPath(), 0o700)
		if err != nil {
			return err
		}

		err = unix.Mount("tmpfs", vol.MountPath(), "tmpfs", 0, "size=64k")
		if err != nil {
			return err
		}

		d.t.Cleanup(func() { _ = unix.Unmount(vol.MountPath(), unix.MNT_DETACH) })
	}

	vol.MountRefCountIncrement()

	return nil
}

// issue597Volume returns the disk of a VM on a pool whose logical volumes have the device number.
func issue597Volume(t *testing.T, devNum string) (*issue597LVM, *fakeLVM, Volume) {
	t.Helper()

	if os.Geteuid() != 0 {
		t.Skip("Mounting needs root")
	}

	t.Setenv("INCUS_DIR", t.TempDir())
	f := newFakeLVM(t, devNum)
	d := &issue597LVM{lvm: newTestLVM(true, map[string]string{}, logger.Log), t: t}
	vol := NewVolume(d, "pool", VolumeTypeVM, ContentTypeBlock, "issue597", map[string]string{"block.type": BlockVolumeTypeQcow2}, nil)

	t.Cleanup(func() {
		for _, v := range []Volume{vol, vol.NewVMBlockFilesystemVolume()} {
			for v.MountInUse() {
				v.MountRefCountDecrement()
			}
		}
	})

	return d, f, vol
}

// TestIssue597ConfigTaskNextToOtherUser checks that a task on the config snapshots and another user of the config volume leave nothing mounted, whoever leaves last and also when the task fails.
func TestIssue597ConfigTaskNextToOtherUser(t *testing.T) {
	for _, taskErr := range []error{nil, errors.New("No space left on device")} {
		for _, taskLast := range []bool{false, true} {
			t.Run(fmt.Sprintf("error=%v/taskLast=%v", taskErr, taskLast), func(t *testing.T) {
				d, _, vol := issue597Volume(t, "-1:-1")
				config := vol.NewVMBlockFilesystemVolume()
				taskPath := ""

				err := Qcow2MountConfigTask(config, nil, func(mountPath string) error {
					taskPath = mountPath
					err := d.MountVolume(config, nil)
					require.NoError(t, err)

					if taskLast {
						_, err = d.UnmountVolume(config, false, nil)
						require.ErrorIs(t, err, ErrInUse)
					}

					return taskErr
				})
				require.Equal(t, taskErr, err)
				require.NotEqual(t, config.MountPath(), taskPath)
				require.False(t, linux.IsMountPoint(taskPath), "The temporary path is still mounted")

				if !taskLast {
					require.True(t, linux.IsMountPoint(config.MountPath()))
					_, err = d.UnmountVolume(config, false, nil)
					require.NoError(t, err)
				}

				require.False(t, linux.IsMountPoint(config.MountPath()), "A mounted volume can't be deactivated")
				require.False(t, config.MountInUse())
			})
		}
	}
}

// TestIssue597BlockVolumeOfLastUser checks that the last user of a VM's disk deactivates the block volume also while the config volume has another user, and nobody else does.
func TestIssue597BlockVolumeOfLastUser(t *testing.T) {
	// Any block device can stand for the logical volumes, only its path is looked up.
	devices, err := os.ReadDir("/sys/dev/block")
	if err != nil || len(devices) == 0 {
		t.Skip("No block device to stand for the logical volumes")
	}

	d, f, vol := issue597Volume(t, devices[0].Name())
	f.setFlag(t, "active")
	config := vol.NewVMBlockFilesystemVolume()

	// The backup file is written to the config volume while two requests have the disk mounted.
	err = d.MountVolume(config, nil)
	require.NoError(t, err)
	for range 2 {
		config.MountRefCountIncrement()
		vol.MountRefCountIncrement()
	}

	_, err = d.UnmountVolume(vol, false, nil)
	require.ErrorIs(t, err, ErrInUse)
	require.Empty(t, f.requests(t))

	_, err = d.UnmountVolume(vol, false, nil)
	require.ErrorIs(t, err, ErrInUse)
	require.Equal(t, lvmRequests("vg/virtual-machines_issue597.block", "n"), f.requests(t))
	require.True(t, linux.IsMountPoint(config.MountPath()))

	_, err = d.UnmountVolume(config, false, nil)
	require.NoError(t, err)
	require.False(t, linux.IsMountPoint(config.MountPath()))
	require.Equal(t, []string{"n vg/virtual-machines_issue597.block", "n vg/virtual-machines_issue597"}, f.requests(t))
}
