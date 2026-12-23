//go:build linux

package drivers

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/auth"
	"github.com/lxc/incus/v7/internal/server/db"
	dbCluster "github.com/lxc/incus/v7/internal/server/db/cluster"
	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/internal/server/events"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/project"
	"github.com/lxc/incus/v7/internal/server/state"
	storagePools "github.com/lxc/incus/v7/internal/server/storage"
	storageDrivers "github.com/lxc/incus/v7/internal/server/storage/drivers"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/logger"
	"github.com/lxc/incus/v7/shared/osarch"
)

// issue780TestDB gives a fixture an empty database, as RegisterDevices looks up the instance's snapshots.
func issue780TestDB(t *testing.T) *db.DB {
	t.Helper()

	cluster, cleanup := db.NewTestCluster(t)
	t.Cleanup(cleanup)

	return &db.DB{Cluster: cluster}
}

// issue780Row is one state that a cut-off creation or deletion of snapshot "snap0" of VM "vm1" leaves.
type issue780Row struct {
	name      string
	dependent bool     // The VM has a dependent disk on custom volume "vol1".
	snapshots []string // Instance snapshot records.
	volRecs   []string // Root volume snapshot records.
	depRecs   []string // Snapshot records of "vol1".
	volumes   []string // Root snapshot volumes on storage.
	depVols   []string // Snapshot volumes of "vol1" on storage.
	kept      []string // Instance snapshot records afterwards.
	wantErr   string   // Part of the error, empty for none.
}

// issue780Setup creates the records of the row on a dir pool and returns the VM.
func issue780Setup(t *testing.T, row issue780Row) (*qemu, *state.State) {
	t.Helper()
	t.Setenv("INCUS_DIR", t.TempDir())

	s, cleanup := state.NewTestState(t)
	t.Cleanup(cleanup)
	s.Events = events.NewServer(false, false, nil)
	s.OS.Architectures = []int{osarch.ARCH_64BIT_INTEL_X86}
	authorizer, err := auth.LoadAuthorizer(context.Background(), auth.DriverAllow, logger.Log, nil)
	require.NoError(t, err)
	s.Authorizer = authorizer

	previousRemoteDrivers := db.StorageRemoteDriverNames
	db.StorageRemoteDriverNames = func() []string { return nil }
	t.Cleanup(func() { db.StorageRemoteDriverNames = previousRemoteDrivers })

	devices := deviceConfig.Devices{"root": {"type": "disk", "path": "/", "pool": "pool1"}}
	if row.dependent {
		devices["disk1"] = deviceConfig.Device{"type": "disk", "path": "/mnt/data", "pool": "pool1", "source": "vol1", "dependent": "true"}
	}

	var id int64
	err = s.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		poolID, err := tx.CreateStoragePool(ctx, "pool1", "", "dir", nil)
		if err != nil {
			return err
		}

		err = tx.StoragePoolCreated("pool1")
		if err != nil {
			return err
		}

		_, err = tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, "vm1", "", db.StoragePoolVolumeTypeVM, poolID, nil, db.StoragePoolVolumeContentTypeBlock, time.Now())
		if err != nil {
			return err
		}

		for _, name := range row.volRecs {
			_, err = tx.CreateStorageVolumeSnapshot(ctx, api.ProjectDefaultName, "vm1/"+name, "", db.StoragePoolVolumeTypeVM, poolID, nil, time.Now(), time.Time{})
			if err != nil {
				return err
			}
		}

		if row.dependent {
			_, err = tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, "vol1", "", db.StoragePoolVolumeTypeCustom, poolID, map[string]string{"dependent": "true"}, db.StoragePoolVolumeContentTypeFS, time.Now())
			if err != nil {
				return err
			}
		}

		for _, name := range row.depRecs {
			_, err = tx.CreateStorageVolumeSnapshot(ctx, api.ProjectDefaultName, "vol1/"+name, "", db.StoragePoolVolumeTypeCustom, poolID, nil, time.Now(), time.Time{})
			if err != nil {
				return err
			}
		}

		dbDevices, err := dbCluster.APIToDevices(devices.CloneNative())
		if err != nil {
			return err
		}

		id, err = dbCluster.CreateInstance(ctx, tx.Tx(), dbCluster.Instance{Project: api.ProjectDefaultName, Name: "vm1", Node: "none", Type: instancetype.VM, Architecture: osarch.ARCH_64BIT_INTEL_X86, CreationDate: time.Now()})
		if err != nil {
			return err
		}

		err = dbCluster.CreateInstanceDevices(ctx, tx.Tx(), id, dbDevices)
		if err != nil {
			return err
		}

		for _, name := range row.snapshots {
			snapID, err := dbCluster.CreateInstanceSnapshot(ctx, tx.Tx(), dbCluster.InstanceSnapshot{Project: api.ProjectDefaultName, Instance: "vm1", Name: name, CreationDate: time.Now()})
			if err != nil {
				return err
			}

			err = dbCluster.CreateInstanceSnapshotDevices(ctx, tx.Tx(), snapID, dbDevices)
			if err != nil {
				return err
			}
		}

		return nil
	})
	require.NoError(t, err)

	for _, name := range row.volumes {
		require.NoError(t, os.MkdirAll(storageDrivers.GetVolumeMountPath("pool1", storageDrivers.VolumeTypeVM, project.Instance(api.ProjectDefaultName, "vm1/"+name)), 0o700))
	}

	for _, name := range row.depVols {
		require.NoError(t, os.MkdirAll(storageDrivers.GetVolumeMountPath("pool1", storageDrivers.VolumeTypeCustom, project.StorageVolume(api.ProjectDefaultName, "vol1/"+name)), 0o700))
	}

	s.OS.MockMode = false
	pool, err := storagePools.LoadByName(s, "pool1")
	require.NoError(t, err)

	c := common{
		state:           s,
		id:              int(id),
		name:            "vm1",
		project:         api.Project{Name: api.ProjectDefaultName},
		dbType:          instancetype.VM,
		architecture:    osarch.ARCH_64BIT_INTEL_X86,
		localConfig:     map[string]string{},
		expandedConfig:  map[string]string{},
		localDevices:    devices,
		expandedDevices: devices.Clone(),
		logger:          logger.AddContext(logger.Ctx{"instance": "vm1"}),
		storagePool:     pool,
	}

	return &qemu{common: c}, s
}

// issue780Names returns the instance snapshot records of vm1 and the snapshot records of its volumes.
func issue780Names(t *testing.T, s *state.State) (snapshots []string, volRecs []string, depRecs []string) {
	t.Helper()

	err := s.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		names, err := tx.GetInstanceSnapshotsNames(ctx, api.ProjectDefaultName, "vm1")
		if err != nil {
			return err
		}

		snapshots = names
		poolID, err := tx.GetStoragePoolID(ctx, "pool1")
		if err != nil {
			return err
		}

		for volType, out := range map[int]*[]string{db.StoragePoolVolumeTypeVM: &volRecs, db.StoragePoolVolumeTypeCustom: &depRecs} {
			name := "vm1"
			if volType == db.StoragePoolVolumeTypeCustom {
				name = "vol1"
			}

			snaps, err := tx.GetLocalStoragePoolVolumeSnapshotsWithType(ctx, api.ProjectDefaultName, name, volType, poolID)
			if err != nil {
				return err
			}

			for _, snap := range snaps {
				*out = append(*out, snap.Name)
			}
		}

		return nil
	})
	require.NoError(t, err)

	return snapshots, volRecs, depRecs
}

// TestIssue780RemoveUnfinishedSnapshots checks that only a snapshot record whose disks have neither a volume nor a volume record of it is removed.
func TestIssue780RemoveUnfinishedSnapshots(t *testing.T) {
	rows := []issue780Row{
		{name: "record_only", snapshots: []string{"snap0"}, kept: nil},
		{name: "record_only_beside_a_complete_one", snapshots: []string{"snap0", "snap1"}, volRecs: []string{"snap0"}, volumes: []string{"snap0"}, kept: []string{"vm1/snap0"}},
		{name: "complete", snapshots: []string{"snap0"}, volRecs: []string{"snap0"}, volumes: []string{"snap0"}, kept: []string{"vm1/snap0"}},
		{name: "both_records_without_volume", snapshots: []string{"snap0"}, volRecs: []string{"snap0"}, kept: []string{"vm1/snap0"}},
		{name: "root_volume_without_its_record", snapshots: []string{"snap0"}, volumes: []string{"snap0"}, kept: []string{"vm1/snap0"}, wantErr: `Snapshot "vm1/snap0" has no volume record and is kept`},
		{name: "dependent_disk_not_reached", dependent: true, snapshots: []string{"snap0"}, kept: nil},
		{name: "dependent_snapshot_left_by_a_deletion", dependent: true, snapshots: []string{"snap0"}, depRecs: []string{"snap0"}, kept: []string{"vm1/snap0"}, wantErr: `Dependent volume "vol1" has a snapshot of that name`},
		{name: "dependent_volume_without_its_record", dependent: true, snapshots: []string{"snap0"}, depVols: []string{"snap0"}, kept: []string{"vm1/snap0"}, wantErr: `Dependent volume "vol1" has a volume of that snapshot`},
		{name: "no_snapshots"},
	}

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			d, s := issue780Setup(t, row)
			_, volBefore, depBefore := issue780Names(t, s)

			err := d.removeUnfinishedSnapshots()
			if row.wantErr != "" {
				require.ErrorContains(t, err, row.wantErr)
			} else {
				require.NoError(t, err)
			}

			snapshots, volRecs, depRecs := issue780Names(t, s)
			require.ElementsMatch(t, row.kept, snapshots)
			require.Equal(t, volBefore, volRecs, "a volume record changed")
			require.Equal(t, depBefore, depRecs, "a dependent volume record changed")
			for _, name := range row.volumes {
				require.DirExists(t, storageDrivers.GetVolumeMountPath("pool1", storageDrivers.VolumeTypeVM, project.Instance(api.ProjectDefaultName, "vm1/"+name)))
			}

			// Nothing is left to remove.
			require.Equal(t, err == nil, d.removeUnfinishedSnapshots() == nil)
		})
	}
}

// TestIssue780DeleteSnapshotWithoutDependentSnapshot checks that a snapshot whose creation ended before its dependent disk can be deleted, and keeps its root volume record until then.
func TestIssue780DeleteSnapshotWithoutDependentSnapshot(t *testing.T) {
	for _, withDep := range []bool{false, true} {
		row := issue780Row{dependent: true, snapshots: []string{"snap0"}, volRecs: []string{"snap0"}, volumes: []string{"snap0"}}
		if withDep {
			row.depRecs = []string{"snap0"}
		}

		d, s := issue780Setup(t, row)
		snap, err := instance.LoadByProjectAndName(s, api.ProjectDefaultName, "vm1/snap0")
		require.NoError(t, err)

		err = d.storagePool.DeleteInstanceSnapshot(snap, true, nil)
		require.NoError(t, err)
		snapshots, volRecs, depRecs := issue780Names(t, s)
		require.Equal(t, []string{"vm1/snap0"}, snapshots, "the pool doesn't remove the instance record")
		if withDep {
			// The dependent snapshot's own deletion runs as before.
			require.Empty(t, depRecs)
			continue
		}

		require.Empty(t, volRecs)
		require.Empty(t, depRecs)
	}
}
