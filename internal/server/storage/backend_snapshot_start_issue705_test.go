//go:build linux && cgo && !agent

package storage

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/internal/server/locking"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/storage/drivers"
	"github.com/lxc/incus/v7/shared/api"
)

// TestIssue705RestoreWaitsForStart checks that the restore of a volume that waited for the start of a VM using it leaves the disk of the running VM alone.
func TestIssue705RestoreWaitsForStart(t *testing.T) {
	f := issue597NewFixture(t, false)
	err := f.stop()
	require.NoError(t, err)
	before := f.volumes(t)

	// The start holds the volume, and the VM doesn't count as running before it's over.
	unlock, err := f.b.lockVolumeSnapshots(f.vol.Type(), f.vol.Name())
	require.NoError(t, err)

	restore := issue585Go(t, "RestoreCustomVolume", func() error { return f.restore("snap1") })
	waited := restore.waits(t, nil)
	f.stopped = false
	unlock()
	err = restore.wait(t)
	require.True(t, waited)
	require.ErrorContains(t, err, "used by running instances")
	require.Equal(t, before, f.volumes(t))
	require.Empty(t, f.active)
}

// issue705Driver runs a hook when the size of a volume is set.
type issue705Driver struct {
	drivers.Driver
	onQuota func()
}

// SetVolumeQuota runs the hook only.
func (d *issue705Driver) SetVolumeQuota(vol drivers.Volume, size string, allowUnsafeResize bool, op *operations.Operation) error {
	d.onQuota()
	return errors.New("Not supported")
}

// TestIssue705RestoreIsCompleteBeforeStart checks that a start is kept out until the last step of a volume's restore, which sets its size.
func TestIssue705RestoreIsCompleteBeforeStart(t *testing.T) {
	f := issue585NewFixture(t, false)
	f.stopped = true
	err := f.setNodes(nil)
	require.NoError(t, err)
	err = os.WriteFile(filepath.Join(f.d.dir, "backing-head"), []byte("/dev/vg/"+f.lvName(t, "snap1")+"\n"), 0o600)
	require.NoError(t, err)
	err = f.b.state.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		return tx.UpdateStoragePoolVolume(ctx, api.ProjectDefaultName, "vol", db.StoragePoolVolumeTypeCustom, f.b.ID(), "", map[string]string{"block.type": drivers.BlockVolumeTypeQcow2, "size": "1GiB"})
	})
	require.NoError(t, err)

	resized := false
	f.b.driver = &issue705Driver{Driver: f.b.driver, onQuota: func() {
		resized = true
		unlock, _ := locking.TryLock(drivers.OperationLockName("VolumeSnapshots", f.b.name, f.vol.Type(), "", f.vol.Name()))
		require.Nil(t, unlock, "A start gets a volume whose size isn't set yet")
	}}

	err = f.b.RestoreCustomVolume(api.ProjectDefaultName, "vol", "snap1", true, nil)
	require.NoError(t, err)
	require.True(t, resized)
}

// TestIssue705StopDuringDeletion checks that a live deletion that fails as its VM stops keeps no reference for the VM, which a later deletion would find in use.
func TestIssue705StopDuringDeletion(t *testing.T) {
	for _, snapName := range []string{"snap0", "snap1"} {
		t.Run(snapName, func(t *testing.T) {
			f := issue597NewFixture(t, true)
			f.onCommit = func() { require.NoError(t, f.stop()) }
			err := f.remove(snapName)
			require.Error(t, err)
			require.Equal(t, []string{"snap0", "snap1"}, f.records(t))
			f.requireStopped(t)
		})
	}
}

// TestIssue705StopDuringBatch checks that a disk of a batch is left as it was when its VM stops, as only the running VM can switch to the new layer.
func TestIssue705StopDuringBatch(t *testing.T) {
	for _, kind := range []issue597Kind{{name: "root", vm: true}, {name: "dependent", batched: true}} {
		for _, renamed := range []bool{false, true} {
			// Without a running VM the snapshot of a root disk doesn't start as a batch.
			if kind.vm && !renamed {
				continue
			}

			t.Run(fmt.Sprintf("%s/renamed=%v", kind.name, renamed), func(t *testing.T) {
				f := kind.fixture(t)
				before := f.volumes(t)
				if renamed {
					f.onSwap = func() { require.NoError(t, f.stop()) }
				} else {
					err := f.stop()
					require.NoError(t, err)
				}

				// The switch needs the monitor of the VM.
				f.onSwitch = func() error { return errors.New("Monitor is disconnected") }
				err := f.create("snap2")
				require.Error(t, err)
				require.Equal(t, []string{"snap0", "snap1"}, f.records(t))
				require.Equal(t, before, f.volumes(t))
				f.requireStopped(t)

				// The name is free for the next snapshot, now of a stopped VM.
				f.batched = false
				err = f.create("snap2")
				require.NoError(t, err)
				require.Equal(t, []string{"snap0", "snap1", "snap2"}, f.records(t))
				f.requireStopped(t)
			})
		}
	}
}

// TestIssue705MountNames checks that a mount returns the volume that each device must be, from the disk down.
func TestIssue705MountNames(t *testing.T) {
	for _, vm := range []bool{true, false} {
		t.Run(map[bool]string{true: "root", false: "custom"}[vm], func(t *testing.T) {
			f := issue597NewFixture(t, vm)
			err := f.stop()
			require.NoError(t, err)

			var mountInfo *MountInfo
			if vm {
				mountInfo, err = f.b.MountInstance(f.instance(""), nil)
			} else {
				mountInfo, err = f.b.MountCustomVolume(api.ProjectDefaultName, "vol", nil)
			}

			require.NoError(t, err)
			require.Len(t, mountInfo.BackingPath, 2)
			names := []string{}
			for _, vol := range []drivers.Volume{f.vol, f.snapshot("snap1"), f.snapshot("snap0")} {
				name, err := f.b.driver.GetQcow2BackingFilePath(vol)
				require.NoError(t, err)
				names = append(names, name)
			}

			require.Equal(t, names, mountInfo.VolumePaths)
		})
	}
}

// TestIssue705StartRepairsAttachedVolume checks that a start, which holds the lock on the snapshots of an attached volume, still puts back a layer that an interrupted deletion left under its temporary name, and that a mount next to another holder doesn't.
func TestIssue705StartRepairsAttachedVolume(t *testing.T) {
	for _, starting := range []bool{true, false} {
		t.Run(fmt.Sprintf("starting=%v", starting), func(t *testing.T) {
			issue693Disks(t, func(t *testing.T, f *issue693Fixture) {
				if f.issue597Fixture.vm {
					t.Skip("The start holds another lock for the root disk")
				}

				f.interrupt(t, "snap0", "snap1", false, false)
				err := f.stop()
				require.NoError(t, err)

				var unlock locking.UnlockFunc
				if starting {
					unlock, err = f.b.lockAttachedVolume(context.Background(), f.vm, f.vol.Name())
				} else {
					unlock, err = f.b.lockVolumeSnapshots(drivers.VolumeTypeCustom, f.vol.Name())
				}

				require.NoError(t, err)

				err = f.mount()
				if starting {
					require.NoError(t, err)
					f.requireLayers(t, map[string]string{"snap0": "snap0", "snap1": "snap1", "": "head", "tmp snap1": ""})
					f.requireRefs(t, 1, map[string]int{"snap0": 1, "snap1": 1})
				} else {
					require.Error(t, err)
					f.requireRefs(t, 0, map[string]int{"snap0": 0, "snap1": 0})
				}

				// The lock is free again, and a second release leaves the next start's lock alone.
				unlock()
				next, err := f.b.lockAttachedVolume(context.Background(), f.vm, f.vol.Name())
				require.NoError(t, err)
				unlock()
				lockName := drivers.OperationLockName("VolumeSnapshots", f.b.name, drivers.VolumeTypeCustom, "", f.vol.Name())
				_, registered := attachedVolumeLocks.Load(lockName)
				require.True(t, registered)
				next()
				_, registered = attachedVolumeLocks.Load(lockName)
				require.False(t, registered)
			})
		})
	}
}
