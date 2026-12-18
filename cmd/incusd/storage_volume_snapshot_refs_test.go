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

type storageVolumeSnapshotRefsTestSuite struct {
	daemonTestSuite
}

func TestStorageVolumeSnapshotRefsTestSuite(t *testing.T) {
	suite.Run(t, &storageVolumeSnapshotRefsTestSuite{})
}

// svsrDisk returns a custom volume disk on the given pool and source.
func svsrDisk(pool string, source string, path string, dependent bool) map[string]string {
	dev := map[string]string{"type": "disk", "path": path, "pool": pool, "source": source}
	if dependent {
		dev["dependent"] = "true"
	}

	return dev
}

// svsrRoot returns a root disk on the default test pool.
func svsrRoot() map[string]string {
	return map[string]string{"type": "disk", "path": "/", "pool": daemonTestSuiteDefaultStoragePool}
}

// poolID returns the ID of a storage pool.
func (s *storageVolumeSnapshotRefsTestSuite) poolID(name string) int64 {
	var poolID int64
	err := s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		var err error
		poolID, err = tx.GetStoragePoolID(ctx, name)

		return err
	})
	s.Req.NoError(err)

	return poolID
}

// addVolume creates a custom filesystem volume record.
func (s *storageVolumeSnapshotRefsTestSuite) addVolume(pool string, name string, config map[string]string) {
	poolID := s.poolID(pool)
	err := s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		_, err := tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, name, "", db.StoragePoolVolumeTypeCustom, poolID, config, db.StoragePoolVolumeContentTypeFS, time.Now().UTC())

		return err
	})
	s.Req.NoError(err)
}

// renameVolume renames a custom volume record, as the backend rename does before the users are updated.
func (s *storageVolumeSnapshotRefsTestSuite) renameVolume(pool string, name string, newName string) {
	poolID := s.poolID(pool)
	err := s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		return tx.RenameStoragePoolVolume(ctx, api.ProjectDefaultName, name, newName, db.StoragePoolVolumeTypeCustom, poolID)
	})
	s.Req.NoError(err)
}

// addInstance creates a container with the given local devices, profiles and snapshots with their own local devices.
func (s *storageVolumeSnapshotRefsTestSuite) addInstance(name string, devices map[string]map[string]string, profiles []string, snapshots map[string]map[string]map[string]string) {
	st := s.d.State()
	poolID := s.poolID(daemonTestSuiteDefaultStoragePool)

	err := st.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		_, err := tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, name, "", db.StoragePoolVolumeTypeContainer, poolID, nil, db.StoragePoolVolumeContentTypeFS, time.Now().UTC())

		return err
	})
	s.Req.NoError(err)

	inst, op, _, err := instance.CreateInternal(st, db.InstanceArgs{Type: instancetype.Container, Name: name, Devices: deviceConfig.Devices{"root": svsrRoot()}}, nil, true, true, false)
	s.Req.NoError(err)
	op.Done(nil)

	// The disks are written directly, the mock pool doesn't take part in their validation.
	err = st.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		dbDevices, err := dbCluster.APIToDevices(devices)
		if err != nil {
			return err
		}

		err = dbCluster.UpdateInstanceDevices(ctx, tx.Tx(), int64(inst.ID()), dbDevices)
		if err != nil {
			return err
		}

		if profiles != nil {
			err = dbCluster.UpdateInstanceProfiles(ctx, tx.Tx(), inst.ID(), api.ProjectDefaultName, profiles)
			if err != nil {
				return err
			}
		}

		for snapName, snapDevices := range snapshots {
			snapID, err := dbCluster.CreateInstanceSnapshot(ctx, tx.Tx(), dbCluster.InstanceSnapshot{Project: api.ProjectDefaultName, Instance: name, Name: snapName, CreationDate: time.Now().UTC()})
			if err != nil {
				return err
			}

			dbSnapDevices, err := dbCluster.APIToDevices(snapDevices)
			if err != nil {
				return err
			}

			err = dbCluster.CreateInstanceSnapshotDevices(ctx, tx.Tx(), snapID, dbSnapDevices)
			if err != nil {
				return err
			}

			err = dbCluster.CreateInstanceSnapshotConfig(ctx, tx.Tx(), snapID, map[string]string{"user.svsr": "1"})
			if err != nil {
				return err
			}
		}

		return nil
	})
	s.Req.NoError(err)
}

// addProfile creates a profile with the given devices.
func (s *storageVolumeSnapshotRefsTestSuite) addProfile(name string, devices map[string]map[string]string) {
	err := s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		profileID, err := dbCluster.CreateProfile(ctx, tx.Tx(), dbCluster.Profile{Project: api.ProjectDefaultName, Name: name})
		if err != nil {
			return err
		}

		dbDevices, err := dbCluster.APIToDevices(devices)
		if err != nil {
			return err
		}

		return dbCluster.CreateProfileDevices(ctx, tx.Tx(), profileID, dbDevices)
	})
	s.Req.NoError(err)
}

// devices returns the stored local devices of an instance or snapshot.
func (s *storageVolumeSnapshotRefsTestSuite) devices(name string) deviceConfig.Devices {
	inst, err := instance.LoadByProjectAndName(s.d.State(), api.ProjectDefaultName, name)
	s.Req.NoError(err)

	return inst.LocalDevices()
}

// updateUsers runs the user update of a volume rename or move.
func (s *storageVolumeSnapshotRefsTestSuite) updateUsers(oldPool string, oldName string, newPool string, newName string) error {
	return storagePoolVolumeUpdateUsers(context.Background(), s.d.State(), api.ProjectDefaultName, oldPool, &api.StorageVolume{Name: oldName, Type: db.StoragePoolVolumeTypeNameCustom}, newPool, &api.StorageVolume{Name: newName, Type: db.StoragePoolVolumeTypeNameCustom})
}

// setupRename creates a second pool, the volumes and c1 using "data", with snapshot s1 referring to it in several ways.
func (s *storageVolumeSnapshotRefsTestSuite) setupRename() {
	_, err := dbStoragePoolCreateAndUpdateCache(context.Background(), s.d.State(), "svsrPool2", "", "mock", map[string]string{})
	s.Req.NoError(err)

	pool := daemonTestSuiteDefaultStoragePool
	s.addVolume(pool, "data", map[string]string{"dependent": "true"})
	s.addVolume(pool, "other", nil)
	s.addVolume("svsrPool2", "data", nil)

	s.addInstance("c1", map[string]map[string]string{"root": svsrRoot(), "data": svsrDisk(pool, "data", "/mnt", true)}, nil, map[string]map[string]map[string]string{
		"s1": {
			"root":      svsrRoot(),
			"data":      svsrDisk(pool, "data", "/mnt", true),
			"sub":       svsrDisk(pool, "data/sub", "/sub", false),
			"trailing":  svsrDisk(pool, "data/", "/trailing", false),
			"other":     svsrDisk(pool, "other", "/other", false),
			"elsewhere": svsrDisk("svsrPool2", "data", "/elsewhere", false),
		},
	})
}

// TestRenameMovesSnapshotDevices checks that a rename points the snapshot disks on the volume at the new name, and only those.
func (s *storageVolumeSnapshotRefsTestSuite) TestRenameMovesSnapshotDevices() {
	s.setupRename()
	pool := daemonTestSuiteDefaultStoragePool

	s.renameVolume(pool, "data", "data2")
	s.Req.NoError(s.updateUsers(pool, "data", pool, "data2"))

	s.Equal("data2", s.devices("c1")["data"]["source"])

	snap := s.devices("c1/s1")
	s.Equal(deviceConfig.Device(svsrDisk(pool, "data2", "/mnt", true)), snap["data"])
	s.Equal(deviceConfig.Device(svsrDisk(pool, "data2/sub", "/sub", false)), snap["sub"])
	s.Equal(deviceConfig.Device(svsrDisk(pool, "data2/", "/trailing", false)), snap["trailing"])
	s.Equal(deviceConfig.Device(svsrDisk(pool, "other", "/other", false)), snap["other"])
	s.Equal(deviceConfig.Device(svsrDisk("svsrPool2", "data", "/elsewhere", false)), snap["elsewhere"])
	s.Equal(deviceConfig.Device(svsrRoot()), snap["root"])
}

// TestPoolMoveMovesSnapshotDevices checks that a move to another pool points the snapshot disks at the new pool.
func (s *storageVolumeSnapshotRefsTestSuite) TestPoolMoveMovesSnapshotDevices() {
	s.setupRename()
	pool := daemonTestSuiteDefaultStoragePool

	// The moved volume exists on the new pool before the users are updated, here under the same name.
	s.Req.NoError(s.updateUsers(pool, "data", "svsrPool2", "data"))

	s.Equal("svsrPool2", s.devices("c1")["data"]["pool"])

	snap := s.devices("c1/s1")
	s.Equal(deviceConfig.Device(svsrDisk("svsrPool2", "data", "/mnt", true)), snap["data"])
	s.Equal(deviceConfig.Device(svsrDisk("svsrPool2", "data/sub", "/sub", false)), snap["sub"])
	s.Equal(deviceConfig.Device(svsrDisk(pool, "other", "/other", false)), snap["other"])
}

// TestReverseRestoresSnapshotDevices checks that the reverse update of a failed rename brings the snapshot disks back.
func (s *storageVolumeSnapshotRefsTestSuite) TestReverseRestoresSnapshotDevices() {
	s.setupRename()
	pool := daemonTestSuiteDefaultStoragePool

	s.renameVolume(pool, "data", "data2")
	s.Req.NoError(s.updateUsers(pool, "data", pool, "data2"))

	s.renameVolume(pool, "data2", "data")
	s.Req.NoError(s.updateUsers(pool, "data2", pool, "data"))

	s.Equal("data", s.devices("c1")["data"]["source"])
	s.Equal("data", s.devices("c1/s1")["data"]["source"])
	s.Equal("data/sub", s.devices("c1/s1")["sub"]["source"])
}

// TestFailedUpdateRestoresSnapshotDevices checks that a failing instance update writes the snapshot disks back.
func (s *storageVolumeSnapshotRefsTestSuite) TestFailedUpdateRestoresSnapshotDevices() {
	s.setupRename()
	pool := daemonTestSuiteDefaultStoragePool

	_, err := s.d.State().DB.Cluster.ExecContext(context.Background(), "CREATE TRIGGER svsr_fail BEFORE INSERT ON instances_devices_config WHEN NEW.value = 'data2' BEGIN SELECT RAISE(ABORT, 'svsr-marker'); END")
	s.Req.NoError(err)

	s.renameVolume(pool, "data", "data2")
	s.ErrorContains(s.updateUsers(pool, "data", pool, "data2"), "svsr-marker")

	s.Equal("data", s.devices("c1")["data"]["source"])
	s.Equal("data", s.devices("c1/s1")["data"]["source"])
	s.Equal("data/sub", s.devices("c1/s1")["sub"]["source"])
}

// TestProfileUserSnapshotDevices checks the snapshot disks of an instance that uses the volume only through a profile.
func (s *storageVolumeSnapshotRefsTestSuite) TestProfileUserSnapshotDevices() {
	pool := daemonTestSuiteDefaultStoragePool
	s.addVolume(pool, "shared", nil)
	s.addProfile("svsrProfile", map[string]map[string]string{"shared": svsrDisk(pool, "shared", "/shared", false)})
	s.addInstance("c2", map[string]map[string]string{"root": svsrRoot()}, []string{"svsrProfile"}, map[string]map[string]map[string]string{
		"s1": {"root": svsrRoot(), "shared": svsrDisk(pool, "shared", "/shared", false)},
	})

	s.renameVolume(pool, "shared", "shared2")
	s.Req.NoError(s.updateUsers(pool, "shared", pool, "shared2"))

	s.NotContains(s.devices("c2"), "shared")
	s.Equal("shared2", s.devices("c2/s1")["shared"]["source"])
}
