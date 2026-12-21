//go:build linux && cgo && !agent

package storage

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/migration"
	"github.com/lxc/incus/v7/internal/rsync"
	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/internal/server/instance"
	localMigration "github.com/lxc/incus/v7/internal/server/migration"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/state"
	"github.com/lxc/incus/v7/internal/server/storage/drivers"
	"github.com/lxc/incus/v7/internal/server/storage/memorypipe"
	"github.com/lxc/incus/v7/shared/api"
)

// issue710Driver is a driver whose head moves to another device once the filesystem volume is received, as a snapshot of the volume does.
type issue710Driver struct {
	drivers.Driver

	dir     string
	foreign bool // The head's device belongs to another volume.
}

// device returns the path of the head's device.
func (d *issue710Driver) device() string {
	_, err := os.Stat(filepath.Join(d.dir, "received"))
	if err == nil {
		return filepath.Join(d.dir, "dm-new")
	}

	return filepath.Join(d.dir, "dm-old")
}

// GetVolumeDiskPath returns the path of the head's device.
func (d *issue710Driver) GetVolumeDiskPath(_ drivers.Volume) (string, error) {
	return d.device(), nil
}

// GetQcow2BackingFilePath returns the path of the volume.
func (d *issue710Driver) GetQcow2BackingFilePath(_ drivers.Volume) (string, error) {
	if d.foreign {
		return "/dev/vg/virtual-machines_vol.block", nil
	}

	return d.device(), nil
}

// VolumeSnapshots returns no snapshots.
func (d *issue710Driver) VolumeSnapshots(_ drivers.Volume, _ *operations.Operation) ([]string, error) {
	return nil, nil
}

// CreateVolumeSnapshot does nothing.
func (d *issue710Driver) CreateVolumeSnapshot(_ drivers.Volume, _ *operations.Operation) error {
	return nil
}

// TestIssue710ReceiveOpensCurrentHead checks that a received refresh gives qemu-nbd the device that the head has when its data comes, not the one from before the filesystem volume.
func TestIssue710ReceiveOpensCurrentHead(t *testing.T) {
	if os.Geteuid() != 0 {
		t.Skip("The receive of a filesystem volume needs root")
	}

	for _, name := range []string{"head", "snapshot", "foreign"} {
		t.Run(name, func(t *testing.T) {
			b, _ := newMigrationDispatchTestBackend(t, migrationDispatchCases[1], db.StoragePoolVolumeTypeVM)
			d := &issue710Driver{Driver: b.driver, dir: t.TempDir(), foreign: name == "foreign"}
			b.driver = d

			previousLoad := instance.Load
			instance.Load = func(_ *state.State, _ db.InstanceArgs, _ api.Project) (instance.Instance, error) {
				return nil, ErrVolumeNotAttachedToRunningInstance
			}

			t.Cleanup(func() { instance.Load = previousLoad })
			previousWrapper := rsync.RunWrapper
			rsync.RunWrapper = nil
			t.Cleanup(func() { rsync.RunWrapper = previousWrapper })

			for _, device := range []string{"dm-old", "dm-new"} {
				require.NoError(t, os.WriteFile(filepath.Join(d.dir, device), nil, 0o600))
			}

			for command, script := range map[string]string{
				"rsync":    fmt.Sprintf("touch %q", filepath.Join(d.dir, "received")),
				"qemu-nbd": fmt.Sprintf("for last; do :; done; echo \"$last\" >> %q; exit 1", filepath.Join(d.dir, "opened")),
				"modprobe": "exit 0",
			} {
				require.NoError(t, os.WriteFile(filepath.Join(d.dir, command), []byte("#!/bin/sh\n"+script+"\n"), 0o755))
			}

			t.Setenv("PATH", d.dir+":"+os.Getenv("PATH"))

			vol := b.GetVolume(drivers.VolumeTypeVM, drivers.ContentTypeBlock, "vol", map[string]string{"block.type": drivers.BlockVolumeTypeQcow2})
			require.NoError(t, os.MkdirAll(vol.MountPath(), 0o711))
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			sender, receiver := memorypipe.NewPipePair(ctx)
			require.NoError(t, sender.Close())

			args := localMigration.VolumeTargetArgs{Refresh: true, MigrationType: localMigration.Type{FSType: migration.MigrationFSType_BLOCK_AND_RSYNC}}
			if name == "snapshot" {
				snapshotName := "s0"
				args.Snapshots = []*migration.Snapshot{{Name: &snapshotName}}
			}

			err := b.qcow2CreateVolumeFromMigration(vol, api.ProjectDefaultName, receiver, args, nil, nil)
			if d.foreign {
				// QEMU must not get a device that isn't the volume's.
				require.ErrorContains(t, err, "isn't a block device")
				require.NoFileExists(t, filepath.Join(d.dir, "opened"))

				return
			}

			require.ErrorContains(t, err, "qemu-nbd")
			opened, err := os.ReadFile(filepath.Join(d.dir, "opened"))
			require.NoError(t, err)
			require.Equal(t, filepath.Join(d.dir, "dm-new"), strings.TrimSpace(string(opened)))
		})
	}
}
