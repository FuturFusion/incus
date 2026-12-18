package device

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/internal/server/db/cluster"
	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/state"
	storagePools "github.com/lxc/incus/v7/internal/server/storage"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/util"
)

// backfillTestInstance is the instance the dependent disk is attached to.
type backfillTestInstance struct {
	instance.Instance
}

// Name returns the instance name.
func (i *backfillTestInstance) Name() string {
	return "c1"
}

// Project returns the default project.
func (i *backfillTestInstance) Project() api.Project {
	return api.Project{Name: api.ProjectDefaultName}
}

// backfillTestPool records whether the volume was flagged dependent when each of its snapshots was created.
type backfillTestPool struct {
	storagePools.Pool

	cluster *db.Cluster
	id      int64
	flagged map[string]bool
	calls   int
}

// ID returns the pool ID.
func (p *backfillTestPool) ID() int64 {
	return p.id
}

// CreateCustomVolumeSnapshot records the volume's dependent flag as stored at the time of the call.
func (p *backfillTestPool) CreateCustomVolumeSnapshot(projectName string, volName string, newSnapshotName string, _ time.Time, _ bool, _ *operations.Operation) error {
	dependent, err := volumeDependent(p.cluster, p.id, projectName, volName)
	if err != nil {
		return err
	}

	p.calls++
	p.flagged[newSnapshotName] = dependent

	return nil
}

// volumeDependent returns whether the stored custom volume is flagged dependent.
func volumeDependent(c *db.Cluster, poolID int64, projectName string, volName string) (bool, error) {
	var dbVolume *db.StorageVolume
	err := c.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		var err error
		dbVolume, err = tx.GetStoragePoolVolume(ctx, poolID, projectName, db.StoragePoolVolumeTypeCustom, volName, true)

		return err
	})
	if err != nil {
		return false, err
	}

	return util.IsTrue(dbVolume.Config["dependent"]), nil
}

// TestDiskUpdateDependentConfigBackfillsBeforeFlagging checks that attaching a dependent disk backfills the volume snapshots before flagging the volume.
func TestDiskUpdateDependentConfigBackfillsBeforeFlagging(t *testing.T) {
	c, cleanup := db.NewTestCluster(t)
	t.Cleanup(cleanup)

	previousRemoteDrivers := db.StorageRemoteDriverNames
	db.StorageRemoteDriverNames = func() []string { return nil }
	t.Cleanup(func() { db.StorageRemoteDriverNames = previousRemoteDrivers })

	var poolID int64
	created := time.Unix(1700000000, 0).UTC()
	err := c.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		var err error
		poolID, err = tx.CreateStoragePool(ctx, "pool1", "", "dir", nil)
		if err != nil {
			return err
		}

		_, err = tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, "data", "", db.StoragePoolVolumeTypeCustom, poolID, map[string]string{}, db.StoragePoolVolumeContentTypeBlock, created)
		if err != nil {
			return err
		}

		_, err = cluster.CreateInstance(ctx, tx.Tx(), cluster.Instance{
			Project: api.ProjectDefaultName, Name: "c1", Node: "none", Type: instancetype.VM, Architecture: 1,
		})
		if err != nil {
			return err
		}

		for _, name := range []string{"s0", "s1"} {
			_, err = cluster.CreateInstanceSnapshot(ctx, tx.Tx(), cluster.InstanceSnapshot{
				Project: api.ProjectDefaultName, Instance: "c1", Name: name, CreationDate: created,
			})
			if err != nil {
				return err
			}
		}

		return nil
	})
	require.NoError(t, err)

	pool := &backfillTestPool{cluster: c, id: poolID, flagged: map[string]bool{}}
	d := &disk{
		deviceCommon: deviceCommon{
			inst:   &backfillTestInstance{},
			name:   "data",
			config: deviceConfig.Device{"type": "disk", "pool": "pool1", "source": "data", "path": "/mnt", "dependent": "true"},
			state:  &state.State{DB: &db.DB{Cluster: c}},
		},
		pool: pool,
	}

	_, err = d.updateDependentConfig()
	require.NoError(t, err)

	// Every instance snapshot was backfilled once while the volume wasn't flagged yet.
	require.Equal(t, 2, pool.calls)
	require.Equal(t, map[string]bool{"s0": false, "s1": false}, pool.flagged)

	dependent, err := volumeDependent(c, poolID, api.ProjectDefaultName, "data")
	require.NoError(t, err)
	require.True(t, dependent)
}

// rollbackTestInstance is a running VM whose device event handler can fail.
type rollbackTestInstance struct {
	backfillTestInstance

	eventErr error
	events   int
}

// ExpandedDevices returns no devices.
func (i *rollbackTestInstance) ExpandedDevices() deviceConfig.Devices {
	return deviceConfig.Devices{}
}

// Type returns the VM type.
func (i *rollbackTestInstance) Type() instancetype.Type {
	return instancetype.VM
}

// DeviceEventHandler counts the calls and returns the configured error.
func (i *rollbackTestInstance) DeviceEventHandler(_ *deviceConfig.RunConfig) error {
	i.events++

	return i.eventErr
}

// rollbackTestPool keeps volume snapshot records in the test DB, fails a chosen creation and records the calls.
type rollbackTestPool struct {
	backfillTestPool

	failCreate int
	creates    int
	created    []string
	deleted    []string
}

// CreateCustomVolumeSnapshot creates a snapshot record with the parent's config, unless this is the call to fail.
func (p *rollbackTestPool) CreateCustomVolumeSnapshot(projectName string, volName string, newSnapshotName string, newExpiryDate time.Time, _ bool, _ *operations.Operation) error {
	p.creates++
	if p.creates == p.failCreate {
		return errors.New("Disk full")
	}

	fullName := volName + "/" + newSnapshotName
	err := p.cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		parent, err := tx.GetStoragePoolVolume(ctx, p.id, projectName, db.StoragePoolVolumeTypeCustom, volName, true)
		if err != nil {
			return err
		}

		_, err = tx.CreateStorageVolumeSnapshot(ctx, projectName, fullName, parent.Description, db.StoragePoolVolumeTypeCustom, p.id, parent.Config, time.Now().UTC(), newExpiryDate)

		return err
	})
	if err != nil {
		return err
	}

	p.created = append(p.created, fullName)

	return nil
}

// DeleteCustomVolumeSnapshot records the deletion attempt and deletes the snapshot record.
func (p *rollbackTestPool) DeleteCustomVolumeSnapshot(projectName string, volName string, _ *operations.Operation) error {
	p.deleted = append(p.deleted, volName)

	err := p.cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		return tx.RemoveStoragePoolVolume(ctx, projectName, volName, db.StoragePoolVolumeTypeCustom, p.id)
	})
	if err != nil {
		return err
	}

	return nil
}

// rollbackTestFixture is a test DB with the custom volume "data" on "pool1" and the instance "c1".
type rollbackTestFixture struct {
	cluster  *db.Cluster
	poolID   int64
	volumeID int64
	pool     *rollbackTestPool
	inst     *rollbackTestInstance
}

// newRollbackTestFixture creates the volume with its config and snapshots, and the instance with its snapshots.
func newRollbackTestFixture(t *testing.T, volConfig map[string]string, volSnapshots []string, instSnapshots []string) *rollbackTestFixture {
	t.Helper()

	c, cleanup := db.NewTestCluster(t)
	t.Cleanup(cleanup)

	previousRemoteDrivers := db.StorageRemoteDriverNames
	db.StorageRemoteDriverNames = func() []string { return nil }
	t.Cleanup(func() { db.StorageRemoteDriverNames = previousRemoteDrivers })

	f := &rollbackTestFixture{cluster: c}
	created := time.Unix(1700000000, 0).UTC()
	err := c.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		var err error
		f.poolID, err = tx.CreateStoragePool(ctx, "pool1", "", "dir", nil)
		if err != nil {
			return err
		}

		f.volumeID, err = tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, "data", "Data volume", db.StoragePoolVolumeTypeCustom, f.poolID, volConfig, db.StoragePoolVolumeContentTypeBlock, created)
		if err != nil {
			return err
		}

		for _, name := range volSnapshots {
			_, err = tx.CreateStorageVolumeSnapshot(ctx, api.ProjectDefaultName, "data/"+name, "Data volume", db.StoragePoolVolumeTypeCustom, f.poolID, volConfig, created, time.Time{})
			if err != nil {
				return err
			}
		}

		_, err = cluster.CreateInstance(ctx, tx.Tx(), cluster.Instance{
			Project: api.ProjectDefaultName, Name: "c1", Node: "none", Type: instancetype.VM, Architecture: 1,
		})
		if err != nil {
			return err
		}

		for _, name := range instSnapshots {
			_, err = cluster.CreateInstanceSnapshot(ctx, tx.Tx(), cluster.InstanceSnapshot{
				Project: api.ProjectDefaultName, Instance: "c1", Name: name, CreationDate: created,
			})
			if err != nil {
				return err
			}
		}

		return nil
	})
	require.NoError(t, err)

	f.pool = &rollbackTestPool{backfillTestPool: backfillTestPool{cluster: c, id: f.poolID, flagged: map[string]bool{}}}
	f.inst = &rollbackTestInstance{}

	return f
}

// newDisk returns a new device object for the volume, with its own config.
func (f *rollbackTestFixture) newDisk(dependent string) *disk {
	return &disk{
		deviceCommon: deviceCommon{
			inst:   f.inst,
			name:   "data",
			config: rollbackTestDevice(dependent),
			state:  &state.State{DB: &db.DB{Cluster: f.cluster}},
		},
		pool: f.pool,
	}
}

// volume returns the stored config and description of the volume, and its sorted snapshot names.
func (f *rollbackTestFixture) volume(t *testing.T) (map[string]string, string, []string) {
	t.Helper()

	var dbVolume *db.StorageVolume
	var snapshots []db.StorageVolumeArgs
	err := f.cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		var err error
		dbVolume, err = tx.GetStoragePoolVolume(ctx, f.poolID, api.ProjectDefaultName, db.StoragePoolVolumeTypeCustom, "data", true)
		if err != nil {
			return err
		}

		snapshots, err = tx.GetLocalStoragePoolVolumeSnapshotsWithType(ctx, api.ProjectDefaultName, "data", db.StoragePoolVolumeTypeCustom, f.poolID)

		return err
	})
	require.NoError(t, err)

	names := []string{}
	for _, snapshot := range snapshots {
		names = append(names, snapshot.Name)
	}

	slices.Sort(names)

	return dbVolume.Config, dbVolume.Description, names
}

// exec runs a statement on the test DB.
func (f *rollbackTestFixture) exec(t *testing.T, stmt string) {
	t.Helper()

	err := f.cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		_, err := tx.Tx().ExecContext(ctx, stmt)

		return err
	})
	require.NoError(t, err)
}

// rollbackTestConfig returns a volume config with the given dependent value.
func rollbackTestConfig(dependent string) map[string]string {
	config := map[string]string{"user.key": "value"}
	if dependent != "" {
		config["dependent"] = dependent
	}

	return config
}

// rollbackTestDevice returns a disk device config for the volume with the given dependent value.
func rollbackTestDevice(dependent string) deviceConfig.Device {
	config := deviceConfig.Device{"type": "disk", "pool": "pool1", "source": "data", "path": "/mnt"}
	if dependent != "" {
		config["dependent"] = dependent
	}

	return config
}

// rollbackTestReversed returns a reversed copy of the names.
func rollbackTestReversed(names []string) []string {
	reversed := slices.Clone(names)
	slices.Reverse(reversed)

	return reversed
}

// TestDiskUpdateRestoresDependentFlag checks that a failed update of a custom volume disk keeps the stored dependent value.
func TestDiskUpdateRestoresDependentFlag(t *testing.T) {
	eventErr := errors.New("Device event failed")

	for _, tc := range []struct {
		name      string
		stored    string
		dependent string
	}{
		{name: "absent", stored: "", dependent: ""},
		{name: "false", stored: "false", dependent: ""},
		{name: "true", stored: "true", dependent: "true"},
	} {
		for _, failed := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s-failed-%v", tc.name, failed), func(t *testing.T) {
				volConfig := rollbackTestConfig(tc.stored)
				f := newRollbackTestFixture(t, volConfig, []string{"keep"}, nil)
				if failed {
					f.inst.eventErr = eventErr
				}

				err := f.newDisk(tc.dependent).Update(deviceConfig.Devices{"data": rollbackTestDevice(tc.dependent)}, true)

				want := rollbackTestConfig(tc.dependent)
				if failed {
					require.ErrorIs(t, err, eventErr)
					want = volConfig
				} else {
					require.NoError(t, err)
				}

				config, description, snapshots := f.volume(t)
				require.Equal(t, want, config)
				require.Equal(t, "Data volume", description)
				require.Equal(t, []string{"data/keep"}, snapshots)
				require.Equal(t, 1, f.inst.events)
				require.Empty(t, f.pool.created)
				require.Empty(t, f.pool.deleted)
			})
		}
	}
}

// TestDiskAddRollsBackPartialBackfill checks that a dependent attach failing part-way removes its backfilled snapshots, so that a retry succeeds.
func TestDiskAddRollsBackPartialBackfill(t *testing.T) {
	for _, tc := range []struct {
		name       string
		failCreate int
		failFlag   bool
		created    int
		err        string
	}{
		{name: "second-snapshot-fails", failCreate: 2, created: 1, err: "Disk full"},
		{name: "flag-write-fails", failFlag: true, created: 2, err: "Flag write failed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			volConfig := rollbackTestConfig("")
			f := newRollbackTestFixture(t, volConfig, nil, []string{"s0", "s1"})
			f.pool.failCreate = tc.failCreate
			if tc.failFlag {
				f.exec(t, fmt.Sprintf("CREATE TRIGGER fail_flag BEFORE INSERT ON storage_volumes_config WHEN NEW.key = 'dependent' AND NEW.storage_volume_id = %d BEGIN SELECT RAISE(ABORT, 'Flag write failed'); END", f.volumeID))
			}

			err := f.newDisk("true").Add()
			require.ErrorContains(t, err, tc.err)

			config, _, snapshots := f.volume(t)
			require.Equal(t, volConfig, config)
			require.Empty(t, snapshots)
			require.Len(t, f.pool.created, tc.created)
			require.Equal(t, rollbackTestReversed(f.pool.created), f.pool.deleted)

			// A retry after the cause is fixed succeeds.
			f.pool.failCreate = 0
			if tc.failFlag {
				f.exec(t, "DROP TRIGGER fail_flag")
			}

			require.NoError(t, f.newDisk("true").Add())

			config, _, snapshots = f.volume(t)
			require.Equal(t, rollbackTestConfig("true"), config)
			require.Equal(t, []string{"data/s0", "data/s1"}, snapshots)
		})
	}

	t.Run("existing-snapshot-refused", func(t *testing.T) {
		volConfig := rollbackTestConfig("")
		f := newRollbackTestFixture(t, volConfig, []string{"keep"}, []string{"s0"})

		err := f.newDisk("true").Add()
		require.ErrorContains(t, err, "Cannot attach volume with snapshots as dependent")

		config, _, snapshots := f.volume(t)
		require.Equal(t, volConfig, config)
		require.Equal(t, []string{"data/keep"}, snapshots)
		require.Empty(t, f.pool.created)
		require.Empty(t, f.pool.deleted)
	})
}

// TestDiskUpdateRollsBackBackfill checks that an update failing after a complete backfill removes the snapshots and keeps the stored flag.
func TestDiskUpdateRollsBackBackfill(t *testing.T) {
	volConfig := rollbackTestConfig("")
	f := newRollbackTestFixture(t, volConfig, nil, []string{"s0", "s1"})
	oldDevices := deviceConfig.Devices{"data": rollbackTestDevice("")}

	// The access mode switch fails with the fake pool, after the backfill.
	err := f.newDisk("true").Update(oldDevices, true)
	require.ErrorContains(t, err, "Pool is not a backend")

	config, _, snapshots := f.volume(t)
	require.Equal(t, volConfig, config)
	require.Empty(t, snapshots)
	require.Len(t, f.pool.created, 2)
	require.Equal(t, rollbackTestReversed(f.pool.created), f.pool.deleted)
	require.Zero(t, f.inst.events)

	// A retry after the cause is fixed succeeds.
	require.NoError(t, f.newDisk("true").Update(oldDevices, false))

	config, _, snapshots = f.volume(t)
	require.Equal(t, rollbackTestConfig("true"), config)
	require.Equal(t, []string{"data/s0", "data/s1"}, snapshots)
}

// TestDiskRemoveRevertsFailedAttach checks that removing a disk on the device object that attached it reverts the attach, while a detach keeps the snapshots.
func TestDiskRemoveRevertsFailedAttach(t *testing.T) {
	t.Run("same-device-unflagged", func(t *testing.T) {
		volConfig := rollbackTestConfig("")
		f := newRollbackTestFixture(t, volConfig, nil, []string{"s0", "s1"})

		d := f.newDisk("true")
		require.NoError(t, d.Add())
		require.Len(t, f.pool.created, 2)
		require.NoError(t, d.Remove(true))

		config, _, snapshots := f.volume(t)
		require.Equal(t, volConfig, config)
		require.Empty(t, snapshots)
		require.Equal(t, rollbackTestReversed(f.pool.created), f.pool.deleted)

		// The attach can be retried.
		require.NoError(t, f.newDisk("true").Add())

		config, _, snapshots = f.volume(t)
		require.Equal(t, rollbackTestConfig("true"), config)
		require.Equal(t, []string{"data/s0", "data/s1"}, snapshots)
	})

	t.Run("same-device-flagged", func(t *testing.T) {
		volConfig := rollbackTestConfig("true")
		f := newRollbackTestFixture(t, volConfig, []string{"keep"}, []string{"s0"})

		d := f.newDisk("true")
		require.NoError(t, d.Add())
		require.NoError(t, d.Remove(true))

		config, _, snapshots := f.volume(t)
		require.Equal(t, volConfig, config)
		require.Equal(t, []string{"data/keep"}, snapshots)
		require.Empty(t, f.pool.created)
		require.Empty(t, f.pool.deleted)
	})

	t.Run("fresh-device-detach", func(t *testing.T) {
		f := newRollbackTestFixture(t, rollbackTestConfig(""), nil, []string{"s0", "s1"})

		require.NoError(t, f.newDisk("true").Add())
		require.NoError(t, f.newDisk("true").Remove(true))

		config, _, snapshots := f.volume(t)
		require.Equal(t, rollbackTestConfig(""), config)
		require.Equal(t, []string{"data/s0", "data/s1"}, snapshots)
		require.Empty(t, f.pool.deleted)
	})

	// Keys written later in the same request, as by an idmap shift on start, survive the revert.
	for _, tc := range []struct {
		name      string
		dependent string
	}{
		{name: "same-device-later-key-ordinary", dependent: ""},
		{name: "same-device-later-key-dependent", dependent: "true"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newRollbackTestFixture(t, rollbackTestConfig(""), nil, []string{"s0", "s1"})

			d := f.newDisk(tc.dependent)
			require.NoError(t, d.Add())

			// Change the volume after the attach, as an idmap shift on start does.
			err := f.cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
				volume, err := tx.GetStoragePoolVolume(ctx, f.poolID, api.ProjectDefaultName, db.StoragePoolVolumeTypeCustom, "data", true)
				if err != nil {
					return err
				}

				volume.Config["volatile.idmap.last"] = "shifted"

				return tx.UpdateStoragePoolVolume(ctx, api.ProjectDefaultName, "data", db.StoragePoolVolumeTypeCustom, f.poolID, "Shifted volume", volume.Config)
			})
			require.NoError(t, err)
			require.NoError(t, d.Remove(true))

			want := rollbackTestConfig("")
			want["volatile.idmap.last"] = "shifted"

			config, description, snapshots := f.volume(t)
			require.Equal(t, want, config)
			require.Equal(t, "Shifted volume", description)
			require.Empty(t, snapshots)
			require.Equal(t, rollbackTestReversed(f.pool.created), f.pool.deleted)
		})
	}

	t.Run("same-device-no-cleanup", func(t *testing.T) {
		f := newRollbackTestFixture(t, rollbackTestConfig(""), nil, []string{"s0", "s1"})

		d := f.newDisk("true")
		require.NoError(t, d.Add())
		require.NoError(t, d.Remove(false))

		config, _, snapshots := f.volume(t)
		require.Equal(t, rollbackTestConfig("true"), config)
		require.Equal(t, []string{"data/s0", "data/s1"}, snapshots)
		require.Empty(t, f.pool.deleted)
	})
}
