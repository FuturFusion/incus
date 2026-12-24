//go:build linux

package drivers

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/db"
	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/operationlock"
	"github.com/lxc/incus/v7/internal/server/locking"
	"github.com/lxc/incus/v7/internal/server/operations"
	storagePools "github.com/lxc/incus/v7/internal/server/storage"
	storageDrivers "github.com/lxc/incus/v7/internal/server/storage/drivers"
	"github.com/lxc/incus/v7/shared/api"
)

// errIssue705Mount ends a start at the mount of its root disk.
var errIssue705Mount = errors.New("The disk can't be mounted")

// issue705Pool runs hooks at the mount and the unmount of the VM's root disk.
type issue705Pool struct {
	storagePools.Pool
	onMount   func() error
	onUnmount func()
}

// MountInstance runs the hook first.
func (p *issue705Pool) MountInstance(inst instance.Instance, op *operations.Operation) (*storagePools.MountInfo, error) {
	err := p.onMount()
	if err != nil {
		return nil, err
	}

	return p.Pool.MountInstance(inst, op)
}

// UnmountInstance runs the hook first.
func (p *issue705Pool) UnmountInstance(inst instance.Instance, op *operations.Operation) error {
	if p.onUnmount != nil {
		p.onUnmount()
	}

	return p.Pool.UnmountInstance(inst, op)
}

// issue705Fixture returns a stopped VM with the qcow2 volumes "b" and "a", the raw volume "raw" and the missing volume "gone" attached, and the locks that keep snapshot changes of its qcow2 disks out.
func issue705Fixture(t *testing.T) (*qemu, *issue705Pool, []string) {
	t.Helper()

	if os.Geteuid() != 0 {
		t.Skip("Mounting requires root")
	}

	_, err := os.Stat("/dev/vhost-vsock")
	if err != nil {
		t.Skip("Starting a VM requires /dev/vhost-vsock")
	}

	d, s := issue323QemuFixture(t, false)
	err = s.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		poolID, err := tx.GetStoragePoolID(ctx, "pool1")
		if err != nil {
			return err
		}

		for name, format := range map[string]string{"a": storageDrivers.BlockVolumeTypeQcow2, "b": storageDrivers.BlockVolumeTypeQcow2, "raw": storageDrivers.BlockVolumeTypeRaw} {
			_, err = tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, name, "", db.StoragePoolVolumeTypeCustom, poolID, map[string]string{"block.type": format}, db.StoragePoolVolumeContentTypeBlock, time.Now())
			if err != nil {
				return err
			}
		}

		return nil
	})
	require.NoError(t, err)

	// The device names have another order than the volumes, one volume is attached twice and one no longer exists.
	for devName, volName := range map[string]string{"disk1": "b", "disk2": "a", "disk3": "raw", "disk4": "gone", "disk5": "a"} {
		d.expandedDevices[devName] = deviceConfig.Device{"type": "disk", "pool": "pool1", "source": volName}
	}

	// Only the raw volume can be mounted here, as the pool has no qcow2 layers.
	for _, devName := range []string{"disk1", "disk2", "disk4", "disk5"} {
		d.expandedDevices[devName]["required"] = "false"
	}

	err = os.MkdirAll(filepath.Dir(storageDrivers.GetVolumeMountPath("pool1", storageDrivers.VolumeTypeCustom, "default_raw")), 0o700)
	require.NoError(t, err)
	d.expandedConfig["migration.stateful"] = "false" // A local pool can't be used with it.

	pool := &issue705Pool{Pool: d.storagePool}
	d.storagePool = pool

	return d, pool, []string{
		"instance_snapshots_vm1",
		storageDrivers.OperationLockName("VolumeSnapshots", "pool1", storageDrivers.VolumeTypeCustom, "", "default_a"),
		storageDrivers.OperationLockName("VolumeSnapshots", "pool1", storageDrivers.VolumeTypeCustom, "", "default_b"),
	}
}

// issue705Held returns whether somebody holds the lock.
func issue705Held(lockName string) bool {
	unlock, _ := locking.TryLock(lockName)
	if unlock != nil {
		unlock()
	}

	return unlock == nil
}

// TestIssue705StartKeepsSnapshotChangesOut checks that a start holds the locks of its qcow2 disks from before their mount until its cleanup is over, and takes its own snapshot before.
func TestIssue705StartKeepsSnapshotChangesOut(t *testing.T) {
	for _, atMount := range []bool{true, false} {
		t.Run(map[bool]string{true: "fails_at_the_mount", false: "fails_later"}[atMount], func(t *testing.T) {
			d, pool, lockNames := issue705Fixture(t)
			mounts, unmounts := 0, 0
			held := func(when string) {
				for _, lockName := range lockNames {
					require.True(t, issue705Held(lockName), "%s: %s", when, lockName)
				}
			}

			pool.onMount = func() error {
				mounts++
				if mounts == 1 {
					// This one is for the @startup snapshot, which locks the volumes itself.
					require.True(t, issue705Held(lockNames[0]))
					records, volumes := issue323SnapshotCounts(t, d.state)
					require.Equal(t, []int{0, 0}, []int{records, volumes}, "Only a mount repairs a disk whose snapshot deletion was interrupted")
					return nil
				}

				held("Mount")
				raw := storageDrivers.NewVolume(nil, "pool1", storageDrivers.VolumeTypeCustom, storageDrivers.ContentTypeBlock, "default_raw", nil, nil)
				require.False(t, raw.MountInUse(), "The mount for the @startup snapshot wasn't undone")
				for _, volName := range []string{"raw", "gone"} {
					require.False(t, issue705Held(storageDrivers.OperationLockName("VolumeSnapshots", "pool1", storageDrivers.VolumeTypeCustom, "", "default_"+volName)), "Nobody has to wait for the volume %q", volName)
				}

				records, volumes := issue323SnapshotCounts(t, d.state)
				require.Equal(t, []int{1, 1}, []int{records, volumes}, "The @startup snapshot is taken before the disks are looked up")
				if atMount {
					return errIssue705Mount
				}

				return nil
			}

			pool.onUnmount = func() {
				unmounts++
				if mounts > 1 {
					held("Unmount")
				}
			}

			err := d.start(false, nil, nil)
			require.Error(t, err)
			require.Equal(t, atMount, errors.Is(err, errIssue705Mount))
			require.Equal(t, 2, mounts)
			require.Equal(t, atMount, unmounts == 1)
			records, _ := issue323SnapshotCounts(t, d.state)
			require.Equal(t, 1, records, "Only one @startup snapshot")
			for _, lockName := range lockNames {
				require.False(t, issue705Held(lockName), "The start still holds %s", lockName)
			}
		})
	}
}

// TestIssue705StartupSnapshotChecksFirst checks that a start that can't succeed takes no @startup snapshot, which includes a disk that can't be mounted.
func TestIssue705StartupSnapshotChecksFirst(t *testing.T) {
	for _, tt := range []struct {
		name    string
		device  string
		mounts  int
		wantErr string
	}{
		{name: "missing_volume", device: "disk4", wantErr: "Failed loading custom volume"},
		{name: "broken_volume", device: "disk2", mounts: 1, wantErr: `Failed mounting volume of disk "disk2"`},
	} {
		t.Run(tt.name, func(t *testing.T) {
			d, pool, _ := issue705Fixture(t)
			mounts, unmounts := 0, 0
			pool.onMount = func() error {
				mounts++
				return nil
			}

			pool.onUnmount = func() { unmounts++ }
			d.expandedDevices[tt.device]["required"] = "true"
			err := d.start(false, nil, nil)
			require.ErrorContains(t, err, tt.wantErr)
			require.Equal(t, []int{tt.mounts, tt.mounts}, []int{mounts, unmounts})
			records, volumes := issue323SnapshotCounts(t, d.state)
			require.Equal(t, []int{0, 0}, []int{records, volumes})
		})
	}
}

// TestIssue705StartWaitsForSnapshotChange checks that a start doesn't look up a disk before a change of its snapshots is over.
func TestIssue705StartWaitsForSnapshotChange(t *testing.T) {
	for index, name := range []string{"instance", "volume_a", "volume_b", "startup_snapshot"} {
		t.Run(name, func(t *testing.T) {
			d, pool, lockNames := issue705Fixture(t)
			changing := true
			mounted := false
			mountable := index == 3
			if mountable {
				index = 1 // The mount for the @startup snapshot waits for the volumes as well.
			} else {
				d.expandedConfig["snapshots.schedule"] = ""
			}

			pool.onMount = func() error {
				if mountable {
					mountable = false
					return nil
				}

				mounted = true
				require.False(t, changing, "The start looks up a disk whose volumes are being replaced")
				return errIssue705Mount
			}

			unlock, _ := locking.TryLock(lockNames[index])
			require.NotNil(t, unlock)

			start := issue585Go(t, func() error { return d.start(false, nil, nil) })
			select {
			case <-start.done:
				unlock()
				require.Fail(t, "The start didn't wait")
			case <-time.After(500 * time.Millisecond):
			}

			require.False(t, mounted)
			records, _ := issue323SnapshotCounts(t, d.state)
			require.Zero(t, records)
			if index == 1 {
				require.False(t, issue705Held(lockNames[2]), "Volumes are locked in the order of their names, not of the devices")
			}

			changing = false
			unlock()
			require.ErrorIs(t, start.wait(t), errIssue705Mount)
			require.True(t, mounted)
		})
	}
}

// TestIssue705StartDuringRestore checks that nobody but the restore itself starts a VM whose disk is being restored.
func TestIssue705StartDuringRestore(t *testing.T) {
	d, pool, _ := issue705Fixture(t)
	mounts := 0
	pool.onMount = func() error {
		mounts++
		return errIssue705Mount
	}

	restore, err := operationlock.Create(api.ProjectDefaultName, "vm1", nil, operationlock.ActionRestore, false, false)
	require.NoError(t, err)
	t.Cleanup(func() { restore.Done(nil) })

	err = d.Start(false)
	require.ErrorContains(t, err, `Instance is busy running a "restore" operation`)
	require.Zero(t, mounts)
	records, _ := issue323SnapshotCounts(t, d.state)
	require.Zero(t, records)
}

// TestIssue705RestoreStartsVM checks that the restore of a running VM starts it again, under the operation and the lock of a start.
func TestIssue705RestoreStartsVM(t *testing.T) {
	config := issue363RuntimeConfig("old", "g-old")
	delete(config, "security.protection.start")
	inst, c, model := issue363Instance(t, "qemu", "issue705-restore", true, false, config)
	mounts := 0
	c.storagePool = &issue705Pool{Pool: c.storagePool, onMount: func() error {
		mounts++
		op := operationlock.Get(c.project.Name, c.name)
		require.NotNil(t, op, "Nothing refuses another start or restore")
		require.Equal(t, operationlock.ActionStart, op.Action())
		require.True(t, issue705Held("instance_snapshots_issue705-restore"))

		return errIssue705Mount
	}}

	source := issue363Source(t, inst, c, config, false)
	err := issue363Restore(t, inst, model, source, false, false)
	require.ErrorIs(t, err, errIssue705Mount)
	require.Equal(t, 1, mounts)
	require.False(t, issue705Held("instance_snapshots_issue705-restore"))
}

// TestIssue705DeletionLetsStartGoFirst checks that a deletion doesn't begin to merge while the VM waits to be started, also when it has waited for the same lock.
func TestIssue705DeletionLetsStartGoFirst(t *testing.T) {
	for _, action := range []operationlock.Action{operationlock.ActionStart, operationlock.ActionRestart} {
		t.Run(string(action), func(t *testing.T) {
			inst, c, _ := issue585Instance(t, "qemu", "issue705-"+string(action), false, map[string]string{})
			err := inst.Snapshot("snap0", time.Time{}, false)
			require.NoError(t, err)

			loaded, err := instance.LoadByProjectAndName(c.state, c.project.Name, c.name+"/snap0")
			require.NoError(t, err)
			snapshot, ok := loaded.(*qemu)
			require.True(t, ok)

			deleted := make(chan struct{})
			snapshot.storagePool = &issue585Pool{Pool: c.storagePool, onDelete: func(string) { close(deleted) }}

			// A creation is under way when the deletion comes, and the VM crashes and restarts during it.
			unlock, _, err := c.lockSnapshots()
			require.NoError(t, err)
			deletion := issue585Go(t, func() error { return snapshot.Delete(false, true) })
			require.True(t, deletion.waits(t))
			start, err := operationlock.Create(c.project.Name, c.name, nil, action, false, false)
			require.NoError(t, err)
			t.Cleanup(func() { start.Done(nil) })
			unlock()

			// The start gets the lock.
			startUnlock, _, err := c.lockSnapshots()
			require.NoError(t, err)
			startUnlock()
			select {
			case <-deleted:
				require.Fail(t, "The deletion overtook the start")
			case <-time.After(300 * time.Millisecond):
			}

			start.Done(nil)
			err = deletion.wait(t)
			require.NoError(t, err)
			<-deleted
			require.Empty(t, issue585Snapshots(t, c))
		})
	}
}

// TestIssue705WaitEndsWithDaemon checks that a start that waits for a snapshot change gives up when the daemon shuts down, and leaves the locks to their holders.
func TestIssue705WaitEndsWithDaemon(t *testing.T) {
	for _, index := range []int{0, 2} {
		t.Run([]string{"instance", "volume_a", "volume_b"}[index], func(t *testing.T) {
			d, pool, lockNames := issue705Fixture(t)
			d.expandedConfig["snapshots.schedule"] = ""
			pool.onMount = func() error { return errIssue705Mount }
			ctx, cancel := context.WithCancel(context.Background())
			d.state.ShutdownCtx = ctx

			unlock, _ := locking.TryLock(lockNames[index])
			require.NotNil(t, unlock)
			defer unlock()

			start := issue585Go(t, func() error { return d.start(false, nil, nil) })
			select {
			case <-start.done:
				require.Fail(t, "The start didn't wait")
			case <-time.After(300 * time.Millisecond):
			}

			cancel()
			require.ErrorIs(t, start.wait(t), context.Canceled)
			for i, lockName := range lockNames {
				require.Equal(t, i == index, issue705Held(lockName), lockName)
			}

			require.Nil(t, operationlock.Get(api.ProjectDefaultName, "vm1"))
		})
	}
}

// TestIssue705DeletionDuringShutdown checks that a deletion doesn't wait for a restart whose guest is still shutting down.
func TestIssue705DeletionDuringShutdown(t *testing.T) {
	inst, c, _ := issue585Instance(t, "qemu", "issue705-shutdown", true, map[string]string{"limits.memory": "64MiB"})
	require.True(t, inst.IsRunning())
	restart, err := operationlock.Create(c.project.Name, c.name, nil, operationlock.ActionRestart, false, false)
	require.NoError(t, err)
	t.Cleanup(func() { restart.Done(nil) })

	snapshot, ok := inst.(*qemu)
	require.True(t, ok)

	unlock, err := snapshot.lockSnapshotsAfterStart()
	require.NoError(t, err)
	require.True(t, issue705Held("instance_snapshots_issue705-shutdown"))
	unlock()
}

// TestIssue705DevicesOfOtherVolumes checks that a VM doesn't get a device that isn't the volume meant any more, for its disk and for each layer below.
func TestIssue705DevicesOfOtherVolumes(t *testing.T) {
	bug107FakeQemuImg(t)
	head, layer1, layer0 := filepath.Join(t.TempDir(), "head"), filepath.Join(t.TempDir(), "layer1"), filepath.Join(t.TempDir(), "layer0")
	for _, path := range []string{head, layer1, layer0} {
		err := os.WriteFile(path, nil, 0o600)
		require.NoError(t, err)
	}

	// A path outside of /dev names an image file, which has no number that could be reused.
	for _, tt := range []struct {
		name       string
		volumes    []string
		wantErr    string
		wantDevice string
	}{
		{name: "unnamed"},
		{name: "right", volumes: []string{head, layer1, layer0}},
		{name: "disk", volumes: []string{"/dev/vg/head", layer1, layer0}, wantErr: `volume "vg/head" isn't a block device`},
		{name: "layer", volumes: []string{head, "/dev/vg/layer1", layer0}, wantErr: `volume "vg/layer1" isn't a block device`, wantDevice: layer1},
		{name: "lowest_layer", volumes: []string{head, layer1, "/dev/vg/layer0"}, wantErr: `volume "vg/layer0" isn't a block device`, wantDevice: layer0},
		{name: "incomplete", volumes: []string{head, layer1}, wantErr: "Unexpected number of volumes"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			d, model := newBug107Fixture(t)
			hook, err := d.addDriveConfig(nil, nil, deviceConfig.MountEntryItem{DevName: "root", DevPath: head, BackingPath: []string{layer1, layer0}, VolumePaths: tt.volumes, Qcow2: true, TargetPath: "/"})
			require.NoError(t, err)
			monitor, err := d.qmpConnect()
			require.NoError(t, err)

			err = hook(monitor)
			added := len(bug107Commands(issue63Commands(model), "blockdev-add"))
			if tt.wantErr == "" {
				require.NoError(t, err)
				require.Equal(t, 3, added)
			} else {
				require.ErrorContains(t, err, tt.wantErr)
				require.ErrorContains(t, err, tt.wantDevice)
				require.Zero(t, added)
			}
		})
	}

	// The root disk comes with the names of its mount.
	d, _ := issue323QemuFixture(t, false)
	hook, err := d.addRootDriveConfig(nil, &storagePools.MountInfo{DiskPath: head, VolumePaths: []string{"/dev/vg/head"}, Qcow2: true}, nil, deviceConfig.MountEntryItem{DevName: "root", TargetPath: "/"})
	require.NoError(t, err)
	err = hook(nil)
	require.ErrorContains(t, err, `volume "vg/head" isn't a block device`)
}
