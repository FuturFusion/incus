package main

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/suite"

	"github.com/lxc/incus/v7/internal/server/db"
	dbCluster "github.com/lxc/incus/v7/internal/server/db/cluster"
	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/shared/api"
)

type instanceDependentRecreationTestSuite struct {
	daemonTestSuite
}

func TestInstanceDependentRecreationTestSuite(t *testing.T) {
	suite.Run(t, &instanceDependentRecreationTestSuite{})
}

// setupDependentDisk creates container c1 with the dependent disk "data", the instance snapshot s1 and its volume snapshot data/s1.
func (s *instanceDependentRecreationTestSuite) setupDependentDisk() instance.Instance {
	st := s.d.State()
	pool := daemonTestSuiteDefaultStoragePool
	now := time.Now().UTC()

	var poolID int64
	err := st.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		var err error

		poolID, err = tx.GetStoragePoolID(ctx, pool)
		if err != nil {
			return err
		}

		_, err = tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, "data", "", db.StoragePoolVolumeTypeCustom, poolID, map[string]string{"dependent": "true"}, db.StoragePoolVolumeContentTypeFS, now)
		if err != nil {
			return err
		}

		_, err = tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, "other", "", db.StoragePoolVolumeTypeCustom, poolID, map[string]string{}, db.StoragePoolVolumeContentTypeFS, now)
		if err != nil {
			return err
		}

		_, err = tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, "c1", "", db.StoragePoolVolumeTypeContainer, poolID, nil, db.StoragePoolVolumeContentTypeFS, now)

		return err
	})
	s.Req.NoError(err)

	// The mock pool reports ID 1, which the disk device uses to look up its volume.
	s.Req.Equal(int64(1), poolID)

	root := deviceConfig.Device{"type": "disk", "path": "/", "pool": pool}
	inst, op, _, err := instance.CreateInternal(st, db.InstanceArgs{Type: instancetype.Container, Name: "c1", Devices: deviceConfig.Devices{"root": root}}, nil, true, true, false)
	s.Req.NoError(err)
	op.Done(nil)

	// The mock pool cannot validate a custom volume at creation, so the dependent disk is written directly.
	data := deviceConfig.Device{"type": "disk", "path": "/mnt", "pool": pool, "source": "data", "dependent": "true"}
	err = st.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		devices, err := dbCluster.APIToDevices(map[string]map[string]string{"root": root, "data": data})
		if err != nil {
			return err
		}

		err = dbCluster.UpdateInstanceDevices(ctx, tx.Tx(), int64(inst.ID()), devices)
		if err != nil {
			return err
		}

		_, err = dbCluster.CreateInstanceSnapshot(ctx, tx.Tx(), dbCluster.InstanceSnapshot{Project: api.ProjectDefaultName, Instance: "c1", Name: "s1", CreationDate: now})
		if err != nil {
			return err
		}

		_, err = tx.CreateStorageVolumeSnapshot(ctx, api.ProjectDefaultName, "data/s1", "", db.StoragePoolVolumeTypeCustom, poolID, map[string]string{"dependent": "true"}, now, time.Time{})

		return err
	})
	s.Req.NoError(err)

	inst, err = s.loadInstance()
	s.Req.NoError(err)

	return inst
}

// addOwnVolume creates the unflagged volume "own" with its own snapshot own/s0.
func (s *instanceDependentRecreationTestSuite) addOwnVolume() {
	now := time.Now().UTC()

	err := s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		poolID, err := tx.GetStoragePoolID(ctx, daemonTestSuiteDefaultStoragePool)
		if err != nil {
			return err
		}

		_, err = tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, "own", "", db.StoragePoolVolumeTypeCustom, poolID, map[string]string{}, db.StoragePoolVolumeContentTypeFS, now)
		if err != nil {
			return err
		}

		_, err = tx.CreateStorageVolumeSnapshot(ctx, api.ProjectDefaultName, "own/s0", "", db.StoragePoolVolumeTypeCustom, poolID, map[string]string{}, now, time.Time{})

		return err
	})
	s.Req.NoError(err)
}

// ownDependentDisk returns a dependent disk on the volume "own", which its own snapshot makes the add refuse.
func (s *instanceDependentRecreationTestSuite) ownDependentDisk() deviceConfig.Device {
	return deviceConfig.Device{"type": "disk", "path": "/zz", "pool": daemonTestSuiteDefaultStoragePool, "source": "own", "dependent": "true"}
}

// loadInstance reloads c1 from the database.
func (s *instanceDependentRecreationTestSuite) loadInstance() (instance.Instance, error) {
	return instance.LoadByProjectAndName(s.d.State(), api.ProjectDefaultName, "c1")
}

// storedDevices returns the local devices of c1 as stored in the database.
func (s *instanceDependentRecreationTestSuite) storedDevices() deviceConfig.Devices {
	inst, err := s.loadInstance()
	s.NoError(err)
	if err != nil {
		return nil
	}

	return inst.LocalDevices()
}

// updateDevices applies a new set of local devices to c1.
func (s *instanceDependentRecreationTestSuite) updateDevices(inst instance.Instance, devices deviceConfig.Devices, userRequested bool) error {
	return inst.Update(db.InstanceArgs{
		Type:         instancetype.Container,
		Architecture: inst.Architecture(),
		Profiles:     inst.Profiles(),
		Config:       inst.LocalConfig(),
		Devices:      devices,
		Name:         "c1",
		Project:      api.ProjectDefaultName,
	}, userRequested)
}

// execSQL runs a statement on the test database, such as a trigger that injects a failure.
func (s *instanceDependentRecreationTestSuite) execSQL(stmt string) {
	_, err := s.d.State().DB.Cluster.ExecContext(context.Background(), stmt)
	s.Req.NoError(err)
}

// volumeState returns the dependent flag and the snapshot names of a custom volume.
func (s *instanceDependentRecreationTestSuite) volumeState(name string) (string, []string) {
	var flag string
	var snapshots []string

	err := s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		poolID, err := tx.GetStoragePoolID(ctx, daemonTestSuiteDefaultStoragePool)
		if err != nil {
			return err
		}

		vol, err := tx.GetStoragePoolVolume(ctx, poolID, api.ProjectDefaultName, db.StoragePoolVolumeTypeCustom, name, true)
		if err != nil {
			return err
		}

		volSnapshots, err := tx.GetLocalStoragePoolVolumeSnapshotsWithType(ctx, api.ProjectDefaultName, name, db.StoragePoolVolumeTypeCustom, poolID)
		if err != nil {
			return err
		}

		flag = vol.Config["dependent"]
		snapshots = nil
		for _, snap := range volSnapshots {
			snapshots = append(snapshots, snap.Name)
		}

		return nil
	})
	s.NoError(err)

	return flag, snapshots
}

// assertVolume checks the dependent flag and the snapshots of a custom volume.
func (s *instanceDependentRecreationTestSuite) assertVolume(name string, flag string, snapshots ...string) {
	gotFlag, gotSnapshots := s.volumeState(name)
	s.Equal(flag, gotFlag, "dependent flag of volume %q", name)
	s.Equal(snapshots, gotSnapshots, "snapshots of volume %q", name)
}

// TestReplaceKeepsDependentVolume checks that recreating a dependent disk for a non-updatable key keeps its volume flagged, twice.
func (s *instanceDependentRecreationTestSuite) TestReplaceKeepsDependentVolume() {
	inst := s.setupDependentDisk()

	devices := inst.LocalDevices().Clone()
	devices["data"]["readonly"] = "true"
	s.NoError(s.updateDevices(inst, devices, true))
	s.assertVolume("data", "true", "data/s1")
	s.Equal("true", s.storedDevices()["data"]["readonly"])

	inst, err := s.loadInstance()
	s.NoError(err)
	if err != nil {
		return
	}

	devices = inst.LocalDevices().Clone()
	delete(devices["data"], "readonly")
	s.NoError(s.updateDevices(inst, devices, true))
	s.assertVolume("data", "true", "data/s1")
	s.NotContains(s.storedDevices()["data"], "readonly")
}

// TestRestoreReplaceKeepsDependentVolume checks the same recreation through a non-user-requested update, as a snapshot restore does.
func (s *instanceDependentRecreationTestSuite) TestRestoreReplaceKeepsDependentVolume() {
	inst := s.setupDependentDisk()

	devices := inst.LocalDevices().Clone()
	devices["data"]["readonly"] = "true"
	s.NoError(s.updateDevices(inst, devices, false))
	s.assertVolume("data", "true", "data/s1")
	s.Equal("true", s.storedDevices()["data"]["readonly"])
}

// TestSubpathReplaceKeepsDependentVolume checks that a new subpath of the same volume keeps the volume flagged.
func (s *instanceDependentRecreationTestSuite) TestSubpathReplaceKeepsDependentVolume() {
	inst := s.setupDependentDisk()

	devices := inst.LocalDevices().Clone()
	devices["data"]["source"] = "data/sub"
	s.NoError(s.updateDevices(inst, devices, true))
	s.assertVolume("data", "true", "data/s1")
	s.Equal("data/sub", s.storedDevices()["data"]["source"])
}

// TestRenameKeepsDependentVolume checks that renaming a dependent disk in one request keeps its volume flagged.
func (s *instanceDependentRecreationTestSuite) TestRenameKeepsDependentVolume() {
	inst := s.setupDependentDisk()

	devices := inst.LocalDevices().Clone()
	devices["data2"] = devices["data"]
	delete(devices, "data")
	s.NoError(s.updateDevices(inst, devices, true))
	s.assertVolume("data", "true", "data/s1")

	stored := s.storedDevices()
	s.NotContains(stored, "data")
	s.Equal("data", stored["data2"]["source"])
}

// TestReplaceAddFailureKeepsDependentVolume checks that a replacement whose flag write fails leaves the volume flagged.
func (s *instanceDependentRecreationTestSuite) TestReplaceAddFailureKeepsDependentVolume() {
	inst := s.setupDependentDisk()
	s.execSQL("CREATE TRIGGER fail_dependent_write BEFORE INSERT ON storage_volumes_config WHEN NEW.key = 'dependent' AND NEW.value = 'true' BEGIN SELECT RAISE(ABORT, 'marker-add'); END")

	original := inst.LocalDevices().Clone()
	devices := inst.LocalDevices().Clone()
	devices["data"]["readonly"] = "true"
	s.ErrorContains(s.updateDevices(inst, devices, true), "marker-add")
	s.assertVolume("data", "true", "data/s1")
	s.Equal(original, s.storedDevices())
}

// TestReplaceLaterDeviceFailureKeepsDependentVolume checks that a later device failing after the replacement leaves both volumes as they were.
func (s *instanceDependentRecreationTestSuite) TestReplaceLaterDeviceFailureKeepsDependentVolume() {
	inst := s.setupDependentDisk()
	s.addOwnVolume()

	original := inst.LocalDevices().Clone()
	devices := inst.LocalDevices().Clone()
	devices["data"]["readonly"] = "true"
	devices["zz"] = s.ownDependentDisk()
	err := s.updateDevices(inst, devices, true)
	s.ErrorContains(err, `"zz"`)
	s.ErrorContains(err, "Cannot attach volume with snapshots as dependent")
	s.assertVolume("data", "true", "data/s1")
	s.assertVolume("own", "", "own/s0")
	s.Equal(original, s.storedDevices())
}

// TestDependentOffLaterDeviceFailureRestoresFlag checks that a later device failing restores the flag that the replacement cleared.
func (s *instanceDependentRecreationTestSuite) TestDependentOffLaterDeviceFailureRestoresFlag() {
	inst := s.setupDependentDisk()
	s.addOwnVolume()

	original := inst.LocalDevices().Clone()
	devices := inst.LocalDevices().Clone()
	delete(devices["data"], "dependent")
	devices["data"]["readonly"] = "true"
	devices["zz"] = s.ownDependentDisk()
	s.ErrorContains(s.updateDevices(inst, devices, true), `"zz"`)
	s.assertVolume("data", "true", "data/s1")
	s.Equal(original, s.storedDevices())
}

// TestReplaceInstanceWriteFailureKeepsDependentVolume checks that a failed instance write after the replacement leaves the volume flagged.
func (s *instanceDependentRecreationTestSuite) TestReplaceInstanceWriteFailureKeepsDependentVolume() {
	inst := s.setupDependentDisk()
	s.execSQL("CREATE TRIGGER fail_readonly_write BEFORE INSERT ON instances_devices_config WHEN NEW.key = 'readonly' BEGIN SELECT RAISE(ABORT, 'marker-write'); END")

	original := inst.LocalDevices().Clone()
	devices := inst.LocalDevices().Clone()
	devices["data"]["readonly"] = "true"
	s.ErrorContains(s.updateDevices(inst, devices, true), "marker-write")
	s.assertVolume("data", "true", "data/s1")
	s.Equal(original, s.storedDevices())
}

// TestDetachReleasesDependentVolume checks that removing a dependent disk still releases its volume and keeps its snapshots.
func (s *instanceDependentRecreationTestSuite) TestDetachReleasesDependentVolume() {
	inst := s.setupDependentDisk()

	devices := inst.LocalDevices().Clone()
	delete(devices, "data")
	s.NoError(s.updateDevices(inst, devices, true))
	s.assertVolume("data", "", "data/s1")
	s.NotContains(s.storedDevices(), "data")
}

// TestSourceChangeReleasesOldVolume checks that moving a dependent disk to another volume releases the old one.
func (s *instanceDependentRecreationTestSuite) TestSourceChangeReleasesOldVolume() {
	inst := s.setupDependentDisk()

	devices := inst.LocalDevices().Clone()
	devices["data"]["source"] = "other"
	s.NoError(s.updateDevices(inst, devices, true))
	s.assertVolume("data", "", "data/s1")
	s.assertVolume("other", "true")
}

// TestDependentOffReplaceReleasesVolume checks that turning dependent off in a recreation releases the volume.
func (s *instanceDependentRecreationTestSuite) TestDependentOffReplaceReleasesVolume() {
	inst := s.setupDependentDisk()

	devices := inst.LocalDevices().Clone()
	delete(devices["data"], "dependent")
	devices["data"]["readonly"] = "true"
	s.NoError(s.updateDevices(inst, devices, true))
	s.assertVolume("data", "", "data/s1")
}

// TestInPlaceUpdateKeepsDependentVolume checks that an updatable key changes the disk in place and keeps the volume flagged.
func (s *instanceDependentRecreationTestSuite) TestInPlaceUpdateKeepsDependentVolume() {
	inst := s.setupDependentDisk()

	devices := inst.LocalDevices().Clone()
	devices["data"]["limits.read"] = "10MB"
	s.NoError(s.updateDevices(inst, devices, true))
	s.assertVolume("data", "true", "data/s1")
}
