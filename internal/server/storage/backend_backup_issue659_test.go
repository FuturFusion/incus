//go:build linux && cgo && !agent

package storage

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	"github.com/lxc/incus/v7/internal/linux"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/storage/drivers"
)

// issue659TmpfsDriver mounts a small filesystem at the path of the instance and unmounts it at once or not at all.
type issue659TmpfsDriver struct {
	drivers.Driver
	path       string
	full       bool
	unmounts   int
	unmountErr error
	written    string // The backup file as it was at the unmount.
}

// MountVolume mounts the filesystem, without any room left if it's to be full.
func (d *issue659TmpfsDriver) MountVolume(vol drivers.Volume, op *operations.Operation) error {
	err := unix.Mount("tmpfs", d.path, "tmpfs", 0, "size=64k")
	if err != nil || !d.full {
		return err
	}

	err = os.WriteFile(filepath.Join(d.path, "fill"), make([]byte, 64*1024), 0o600)
	if err != nil {
		return err
	}

	return nil
}

// UnmountVolume fails while a file of the filesystem is open.
func (d *issue659TmpfsDriver) UnmountVolume(vol drivers.Volume, keepBlockDev bool, op *operations.Operation) (bool, error) {
	data, _ := os.ReadFile(filepath.Join(d.path, "backup.yaml"))
	d.written = string(data)
	d.unmounts++
	d.unmountErr = unix.Unmount(d.path, 0)

	return d.unmountErr == nil, d.unmountErr
}

// TestIssue659BackupFileOfFullVolume checks that a backup file that doesn't fit on its volume leaves the volume free to be unmounted.
func TestIssue659BackupFileOfFullVolume(t *testing.T) {
	if os.Geteuid() != 0 {
		t.Skip("Mounting needs root")
	}

	probe := t.TempDir()
	err := unix.Mount("tmpfs", probe, "tmpfs", 0, "size=64k")
	if err != nil {
		t.Skipf("Cannot mount a tmpfs: %v", err)
	}

	_ = unix.Unmount(probe, 0)

	for _, instType := range []instancetype.Type{instancetype.Container, instancetype.VM} {
		for _, full := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/full=%v", instType, full), func(t *testing.T) {
				b, recording, inst := issue597RecordedBackend(t, instType, drivers.BlockVolumeTypeRaw)
				d := &issue659TmpfsDriver{Driver: recording.Driver, path: inst.Path(), full: full}
				b.driver = d
				t.Cleanup(func() { _ = unix.Unmount(d.path, unix.MNT_DETACH) })

				err := b.UpdateInstanceBackupFile(inst, false, nil)
				if full {
					require.ErrorIs(t, err, unix.ENOSPC)
				} else {
					require.NoError(t, err)
					require.Contains(t, d.written, "name: vol")
				}

				require.Equal(t, 1, d.unmounts)
				require.NoError(t, d.unmountErr, "The volume is still busy")
				require.False(t, linux.IsMountPoint(d.path))
			})
		}
	}
}
