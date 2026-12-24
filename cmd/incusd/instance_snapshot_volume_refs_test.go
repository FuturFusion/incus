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
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/shared/api"
)

type instanceSnapshotVolumeRefsTestSuite struct {
	daemonTestSuite
}

func TestInstanceSnapshotVolumeRefs(t *testing.T) {
	suite.Run(t, &instanceSnapshotVolumeRefsTestSuite{})
}

func isvrRoot() deviceConfig.Device {
	return deviceConfig.Device{"type": "disk", "path": "/", "pool": daemonTestSuiteDefaultStoragePool}
}

func isvrDisk(source string, path string, dependent bool) deviceConfig.Device {
	dev := deviceConfig.Device{"type": "disk", "path": path, "pool": daemonTestSuiteDefaultStoragePool, "source": source}
	if dependent {
		dev["dependent"] = "true"
	}

	return dev
}

func (s *instanceSnapshotVolumeRefsTestSuite) isvrPoolID() int64 {
	var id int64
	err := s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		var err error
		id, err = tx.GetStoragePoolID(ctx, daemonTestSuiteDefaultStoragePool)

		return err
	})
	s.Req.NoError(err)

	return id
}

func (s *instanceSnapshotVolumeRefsTestSuite) isvrVolume(name string, dependent bool, snapshots ...string) {
	poolID := s.isvrPoolID()
	config := map[string]string{}
	if dependent {
		config["dependent"] = "true"
	}

	err := s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		_, err := tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, name, "", db.StoragePoolVolumeTypeCustom, poolID, config, db.StoragePoolVolumeContentTypeFS, time.Now().UTC())
		if err != nil {
			return err
		}

		for _, snapshot := range snapshots {
			_, err = tx.CreateStorageVolumeSnapshot(ctx, api.ProjectDefaultName, name+"/"+snapshot, "", db.StoragePoolVolumeTypeCustom, poolID, config, time.Now().UTC(), time.Time{})
			if err != nil {
				return err
			}
		}

		return nil
	})
	s.Req.NoError(err)
}

func (s *instanceSnapshotVolumeRefsTestSuite) isvrInstance(name string, devices deviceConfig.Devices, snapshot deviceConfig.Devices) {
	st := s.d.State()
	poolID := s.isvrPoolID()
	err := st.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		_, err := tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, name, "", db.StoragePoolVolumeTypeContainer, poolID, nil, db.StoragePoolVolumeContentTypeFS, time.Now().UTC())

		return err
	})
	s.Req.NoError(err)

	inst, op, _, err := instance.CreateInternal(st, db.InstanceArgs{
		Type:    instancetype.Container,
		Name:    name,
		Project: api.ProjectDefaultName,
		Devices: deviceConfig.Devices{"root": isvrRoot()},
	}, nil, true, true, false)
	s.Req.NoError(err)
	op.Done(nil)

	devices = devices.Clone()
	devices["root"] = isvrRoot()
	err = st.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		dbDevices, err := dbCluster.APIToDevices(devices.CloneNative())
		if err != nil {
			return err
		}

		err = dbCluster.UpdateInstanceDevices(ctx, tx.Tx(), int64(inst.ID()), dbDevices)
		if err != nil {
			return err
		}

		if snapshot == nil {
			return nil
		}

		snapshotDevices := snapshot.Clone()
		snapshotDevices["root"] = isvrRoot()
		snapID, err := dbCluster.CreateInstanceSnapshot(ctx, tx.Tx(), dbCluster.InstanceSnapshot{
			Project:      api.ProjectDefaultName,
			Instance:     name,
			Name:         "s1",
			CreationDate: time.Now().UTC(),
		})
		if err != nil {
			return err
		}

		dbDevices, err = dbCluster.APIToDevices(snapshotDevices.CloneNative())
		if err != nil {
			return err
		}

		err = dbCluster.CreateInstanceSnapshotDevices(ctx, tx.Tx(), snapID, dbDevices)
		if err != nil {
			return err
		}

		return dbCluster.CreateInstanceSnapshotConfig(ctx, tx.Tx(), snapID, map[string]string{"user.isvr": "1"})
	})
	s.Req.NoError(err)
}

func (s *instanceSnapshotVolumeRefsTestSuite) isvrLoad(name string) instance.Instance {
	inst, err := instance.LoadByProjectAndName(s.d.State(), api.ProjectDefaultName, name)
	s.Req.NoError(err)

	return inst
}

// isvrRestore restores the snapshot "s1" of "c1". The steps of a restore only share its lock through its API operation.
func (s *instanceSnapshotVolumeRefsTestSuite) isvrRestore(diskOnly bool) error {
	inst := s.isvrLoad("c1")
	inst.SetOperation(&operations.Operation{})

	return inst.Restore(s.isvrLoad("c1/s1"), false, diskOnly)
}

func (s *instanceSnapshotVolumeRefsTestSuite) isvrUpdate(inst instance.Instance, devices deviceConfig.Devices) {
	err := inst.Update(db.InstanceArgs{
		Name:         inst.Name(),
		Project:      inst.Project().Name,
		Type:         inst.Type(),
		Architecture: inst.Architecture(),
		Profiles:     inst.Profiles(),
		Config:       inst.LocalConfig(),
		Devices:      devices,
	}, true)
	s.Req.NoError(err)
}

func (s *instanceSnapshotVolumeRefsTestSuite) isvrVolumeState(name string) (string, []string) {
	poolID := s.isvrPoolID()
	var flag string
	var snapshots []string
	err := s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		vol, err := tx.GetStoragePoolVolume(ctx, poolID, api.ProjectDefaultName, db.StoragePoolVolumeTypeCustom, name, true)
		if err != nil {
			return err
		}

		flag = vol.Config["dependent"]
		rows, err := tx.GetLocalStoragePoolVolumeSnapshotsWithType(ctx, api.ProjectDefaultName, name, db.StoragePoolVolumeTypeCustom, poolID)
		if err != nil {
			return err
		}

		for _, row := range rows {
			snapshots = append(snapshots, row.Name)
		}

		return nil
	})
	s.Req.NoError(err)

	return flag, snapshots
}

func (s *instanceSnapshotVolumeRefsTestSuite) isvrRestoreFixture() {
	s.isvrVolume("data", true, "s1")
	devices := deviceConfig.Devices{"data": isvrDisk("data", "/mnt", true)}
	s.isvrInstance("c1", devices, devices)
}

func (s *instanceSnapshotVolumeRefsTestSuite) isvrRestorePlain() {
	err := s.isvrRestore(false)
	s.Req.NoError(err)
	dev := s.isvrLoad("c1").LocalDevices()["data"]
	s.Equal("data", dev["source"])
	s.NotContains(dev, "dependent")
	s.Equal("true", s.isvrLoad("c1/s1").LocalDevices()["data"]["dependent"])
}

// TestRestoreAfterDetach keeps the retained volume snapshots without reacquiring their dependency.
func (s *instanceSnapshotVolumeRefsTestSuite) TestRestoreAfterDetach() {
	s.isvrRestoreFixture()
	inst := s.isvrLoad("c1")
	devices := inst.LocalDevices().Clone()
	delete(devices, "data")
	s.isvrUpdate(inst, devices)

	s.isvrRestorePlain()
	flag, snapshots := s.isvrVolumeState("data")
	s.Equal("", flag)
	s.Equal([]string{"data/s1"}, snapshots)
}

// TestRestoreAfterDependentOff leaves an attached disk plain.
func (s *instanceSnapshotVolumeRefsTestSuite) TestRestoreAfterDependentOff() {
	s.isvrRestoreFixture()
	inst := s.isvrLoad("c1")
	devices := inst.LocalDevices().Clone()
	delete(devices["data"], "dependent")
	s.isvrUpdate(inst, devices)

	flag, snapshots := s.isvrVolumeState("data")
	s.Equal("", flag)
	s.Equal([]string{"data/s1"}, snapshots)
	s.isvrRestorePlain()
	flag, snapshots = s.isvrVolumeState("data")
	s.Equal("", flag)
	s.Equal([]string{"data/s1"}, snapshots)
}

// TestRestoreVolumeHeldElsewhere stores no dependent claim on another instance's volume.
func (s *instanceSnapshotVolumeRefsTestSuite) TestRestoreVolumeHeldElsewhere() {
	s.isvrVolume("data", true, "s1")
	devices := deviceConfig.Devices{"data": isvrDisk("data", "/mnt", true)}
	s.isvrInstance("c1", deviceConfig.Devices{}, devices)
	s.isvrInstance("c2", devices, nil)

	s.isvrRestorePlain()
	flag, snapshots := s.isvrVolumeState("data")
	s.Equal("true", flag)
	s.Equal([]string{"data/s1"}, snapshots)
	s.Equal("true", s.isvrLoad("c2").LocalDevices()["data"]["dependent"])
}

// TestRestoreMissingVolume retains the reference without claiming a missing dependent volume.
func (s *instanceSnapshotVolumeRefsTestSuite) TestRestoreMissingVolume() {
	devices := deviceConfig.Devices{"data": isvrDisk("data", "/mnt", true)}
	s.isvrInstance("c1", deviceConfig.Devices{}, devices)

	s.isvrRestorePlain()
}

// TestRestoreHeldDisk is a control for a dependency the instance still holds.
func (s *instanceSnapshotVolumeRefsTestSuite) TestRestoreHeldDisk() {
	s.isvrRestoreFixture()
	err := s.isvrRestore(false)
	s.Req.NoError(err)

	s.Equal("true", s.isvrLoad("c1").LocalDevices()["data"]["dependent"])
	flag, _ := s.isvrVolumeState("data")
	s.Equal("true", flag)
}

// TestDiskOnlyRestore is a control that keeps the current devices after a detach.
func (s *instanceSnapshotVolumeRefsTestSuite) TestDiskOnlyRestore() {
	s.isvrRestoreFixture()
	inst := s.isvrLoad("c1")
	devices := inst.LocalDevices().Clone()
	delete(devices, "data")
	s.isvrUpdate(inst, devices)

	err := s.isvrRestore(true)
	s.Req.NoError(err)
	s.Equal(devices, s.isvrLoad("c1").LocalDevices())
	flag, _ := s.isvrVolumeState("data")
	s.Equal("", flag)
}

func (s *instanceSnapshotVolumeRefsTestSuite) isvrCopy(source deviceConfig.Devices, snapshot deviceConfig.Devices, target deviceConfig.Devices) deviceConfig.Devices {
	s.isvrInstance("c1", source, snapshot)
	src := s.isvrLoad("c1")
	original := s.isvrLoad("c1/s1").LocalDevices().Clone()
	target = target.Clone()
	target["root"] = isvrRoot()
	_, err := instanceCreateAsCopy(s.d.State(), instanceCreateAsCopyOpts{
		sourceInstance: src,
		targetInstance: db.InstanceArgs{
			Type:         instancetype.Container,
			Name:         "c2",
			Project:      api.ProjectDefaultName,
			Architecture: src.Architecture(),
			Profiles:     src.Profiles(),
			Config:       map[string]string{},
			Devices:      target,
		},
	}, nil)
	s.Req.NoError(err)
	s.Equal(original, s.isvrLoad("c1/s1").LocalDevices())

	return s.isvrLoad("c2/s1").LocalDevices()
}

// TestCopyRenamedDevice maps the historical device name through its volume.
func (s *instanceSnapshotVolumeRefsTestSuite) TestCopyRenamedDevice() {
	s.isvrVolume("data", true)
	s.isvrVolume("data-copy", false)
	devices := s.isvrCopy(
		deviceConfig.Devices{"disk1": isvrDisk("data", "/mnt", true)},
		deviceConfig.Devices{"data": isvrDisk("data", "/mnt", true)},
		deviceConfig.Devices{"disk1": isvrDisk("data-copy", "/mnt", true)},
	)
	s.Equal(isvrDisk("data-copy", "/mnt", true), devices["data"])
}

// TestCopyReusedDeviceName follows the old volume even when another disk now uses its device name.
func (s *instanceSnapshotVolumeRefsTestSuite) TestCopyReusedDeviceName() {
	s.isvrVolume("a", true)
	s.isvrVolume("b", true)
	s.isvrVolume("a2", false)
	s.isvrVolume("b2", false)
	devices := s.isvrCopy(
		deviceConfig.Devices{"archive": isvrDisk("a", "/archive", true), "data": isvrDisk("b", "/mnt", true)},
		deviceConfig.Devices{"data": isvrDisk("a", "/mnt", true)},
		deviceConfig.Devices{"archive": isvrDisk("a2", "/archive", true), "data": isvrDisk("b2", "/mnt", true)},
	)
	s.Equal(isvrDisk("a2", "/mnt", true), devices["data"])
}

// TestCopyHistoricalOnly keeps a reference for which no volume was copied.
func (s *instanceSnapshotVolumeRefsTestSuite) TestCopyHistoricalOnly() {
	s.isvrVolume("old", false)
	s.isvrVolume("new", true)
	s.isvrVolume("new-copy", false)
	devices := s.isvrCopy(
		deviceConfig.Devices{"data": isvrDisk("new", "/mnt", true)},
		deviceConfig.Devices{"data": isvrDisk("old", "/mnt", true)},
		deviceConfig.Devices{"data": isvrDisk("new-copy", "/mnt", true)},
	)
	s.Equal(isvrDisk("old", "/mnt", true), devices["data"])
}

// TestCopyOrdinarySnapshotDisk translates a copied volume without changing its historical dependent flag.
func (s *instanceSnapshotVolumeRefsTestSuite) TestCopyOrdinarySnapshotDisk() {
	s.isvrVolume("vol", true)
	s.isvrVolume("vol-copy", false)
	devices := s.isvrCopy(
		deviceConfig.Devices{"data": isvrDisk("vol", "/mnt", true)},
		deviceConfig.Devices{"data": isvrDisk("vol", "/mnt", false)},
		deviceConfig.Devices{"data": isvrDisk("vol-copy", "/mnt", true)},
	)
	s.Equal(isvrDisk("vol-copy", "/mnt", false), devices["data"])
}

// TestCopyAmbiguousVolume keeps a reference when one source volume has different destinations, even if a later pair repeats one.
func (s *instanceSnapshotVolumeRefsTestSuite) TestCopyAmbiguousVolume() {
	s.isvrVolume("v", true)
	s.isvrVolume("v1", false)
	s.isvrVolume("v2", false)
	devices := s.isvrCopy(
		deviceConfig.Devices{"a": isvrDisk("v", "/a", true), "b": isvrDisk("v/sub", "/b", true), "c": isvrDisk("v/other", "/c", true)},
		deviceConfig.Devices{"a": isvrDisk("v", "/a", true)},
		deviceConfig.Devices{"a": isvrDisk("v1", "/a", true), "b": isvrDisk("v2/sub", "/b", true), "c": isvrDisk("v1/other", "/c", true)},
	)
	s.Equal(isvrDisk("v", "/a", true), devices["a"])
}

// TestCopySubpath keeps the snapshot's subpath rather than the current device's source suffix.
func (s *instanceSnapshotVolumeRefsTestSuite) TestCopySubpath() {
	s.isvrVolume("data", true)
	s.isvrVolume("data-copy", false)
	devices := s.isvrCopy(
		deviceConfig.Devices{"data": isvrDisk("data", "/mnt", true)},
		deviceConfig.Devices{"data": isvrDisk("data/sub", "/mnt", true)},
		deviceConfig.Devices{"data": isvrDisk("data-copy", "/mnt", true)},
	)
	s.Equal(isvrDisk("data-copy/sub", "/mnt", true), devices["data"])
}

// TestRestoreSameNameOtherPool strips a disk whose volume name is held, but on another pool.
func (s *instanceSnapshotVolumeRefsTestSuite) TestRestoreSameNameOtherPool() {
	_, err := dbStoragePoolCreateAndUpdateCache(context.Background(), s.d.State(), "isvrPool2", "", "mock", map[string]string{})
	s.Req.NoError(err)

	err = s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		poolID, err := tx.GetStoragePoolID(ctx, "isvrPool2")
		if err != nil {
			return err
		}

		_, err = tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, "data", "", db.StoragePoolVolumeTypeCustom, poolID, map[string]string{}, db.StoragePoolVolumeContentTypeFS, time.Now().UTC())

		return err
	})
	s.Req.NoError(err)

	s.isvrVolume("data", true, "s1")
	other := deviceConfig.Device{"type": "disk", "path": "/other", "pool": "isvrPool2", "source": "data", "dependent": "true"}
	s.isvrInstance("c1", deviceConfig.Devices{"data": isvrDisk("data", "/mnt", true)}, deviceConfig.Devices{"data": isvrDisk("data", "/mnt", true), "other": other})

	s.Req.NoError(s.isvrRestore(false))
	devices := s.isvrLoad("c1").LocalDevices()
	s.Equal("true", devices["data"]["dependent"])
	s.NotContains(devices["other"], "dependent")
}
