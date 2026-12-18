package main

import (
	"context"
	"encoding/json"
	"maps"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/suite"

	"github.com/lxc/incus/v7/internal/server/db"
	dbCluster "github.com/lxc/incus/v7/internal/server/db/cluster"
	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/drivers/qmp"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	internalUtil "github.com/lxc/incus/v7/internal/util"
	"github.com/lxc/incus/v7/shared/api"
)

type instanceUpdateDeviceRevertTestSuite struct {
	daemonTestSuite
}

// TestInstanceUpdateDeviceRevertTestSuite runs the tests of device changes reverted by a failed instance update.
func TestInstanceUpdateDeviceRevertTestSuite(t *testing.T) {
	suite.Run(t, &instanceUpdateDeviceRevertTestSuite{})
}

// createVolume creates a custom volume on the default pool with the given config and snapshots.
func (s *instanceUpdateDeviceRevertTestSuite) createVolume(name string, config map[string]string, snapshots ...string) {
	now := time.Now().UTC()
	err := s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		poolID, err := tx.GetStoragePoolID(ctx, daemonTestSuiteDefaultStoragePool)
		if err != nil {
			return err
		}

		_, err = tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, name, "", db.StoragePoolVolumeTypeCustom, poolID, config, db.StoragePoolVolumeContentTypeFS, now)
		if err != nil {
			return err
		}

		for _, snapshot := range snapshots {
			_, err = tx.CreateStorageVolumeSnapshot(ctx, api.ProjectDefaultName, name+"/"+snapshot, "", db.StoragePoolVolumeTypeCustom, poolID, map[string]string{}, now, time.Time{})
			if err != nil {
				return err
			}
		}

		return nil
	})
	s.Req.NoError(err)
}

// setup creates container c1 with the given config and devices, writing the devices directly as the mock pool cannot validate custom volumes at creation.
// It also creates the volumes "vol" (no snapshots) and "own" (snapshot "own/s0").
func (s *instanceUpdateDeviceRevertTestSuite) setup(config map[string]string, devices deviceConfig.Devices) instance.Instance {
	st := s.d.State()
	s.createVolume("vol", map[string]string{})
	s.createVolume("own", map[string]string{}, "s0")

	err := st.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		poolID, err := tx.GetStoragePoolID(ctx, daemonTestSuiteDefaultStoragePool)
		if err != nil {
			return err
		}

		_, err = tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, "c1", "", db.StoragePoolVolumeTypeContainer, poolID, nil, db.StoragePoolVolumeContentTypeFS, time.Now().UTC())

		return err
	})
	s.Req.NoError(err)

	root := deviceConfig.Device{"type": "disk", "path": "/", "pool": daemonTestSuiteDefaultStoragePool}
	inst, op, _, err := instance.CreateInternal(st, db.InstanceArgs{Type: instancetype.Container, Name: "c1", Config: config, Devices: deviceConfig.Devices{"root": root}}, nil, true, true, false)
	s.Req.NoError(err)
	op.Done(nil)

	devices = devices.Clone()
	devices["root"] = root
	err = st.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		dbDevices, err := dbCluster.APIToDevices(devices.CloneNative())
		if err != nil {
			return err
		}

		return dbCluster.UpdateInstanceDevices(ctx, tx.Tx(), int64(inst.ID()), dbDevices)
	})
	s.Req.NoError(err)

	return s.load("c1")
}

// load reloads an instance from the database.
func (s *instanceUpdateDeviceRevertTestSuite) load(name string) instance.Instance {
	inst, err := instance.LoadByProjectAndName(s.d.State(), api.ProjectDefaultName, name)
	s.Req.NoError(err)

	return inst
}

// update applies a new set of local devices and config to an instance.
func (s *instanceUpdateDeviceRevertTestSuite) update(inst instance.Instance, config map[string]string, devices deviceConfig.Devices, userRequested bool) error {
	return inst.Update(db.InstanceArgs{
		Type:         inst.Type(),
		Architecture: inst.Architecture(),
		Profiles:     inst.Profiles(),
		Config:       config,
		Devices:      devices,
		Name:         inst.Name(),
		Project:      api.ProjectDefaultName,
	}, userRequested)
}

// failInstanceWrite makes the instance's device write fail once the request writes a device key with the given value.
func (s *instanceUpdateDeviceRevertTestSuite) failInstanceWrite(key string, value string) {
	_, err := s.d.State().DB.Cluster.ExecContext(context.Background(), "CREATE TRIGGER fail_write BEFORE INSERT ON instances_devices_config WHEN NEW.key = '"+key+"' AND NEW.value = '"+value+"' BEGIN SELECT RAISE(ABORT, 'marker-write'); END")
	s.Req.NoError(err)
}

// volumeConfig returns the config of a custom volume.
func (s *instanceUpdateDeviceRevertTestSuite) volumeConfig(name string) map[string]string {
	var config map[string]string
	err := s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		poolID, err := tx.GetStoragePoolID(ctx, daemonTestSuiteDefaultStoragePool)
		if err != nil {
			return err
		}

		vol, err := tx.GetStoragePoolVolume(ctx, poolID, api.ProjectDefaultName, db.StoragePoolVolumeTypeCustom, name, true)
		if err != nil {
			return err
		}

		config = vol.Config

		return nil
	})
	s.Req.NoError(err)

	return config
}

// failingDisk returns a dependent disk on the volume "own", whose snapshot makes its add fail.
func failingDisk() deviceConfig.Device {
	return deviceConfig.Device{"type": "disk", "path": "/zz", "pool": daemonTestSuiteDefaultStoragePool, "source": "own", "dependent": "true"}
}

// TestAddRevertedOnWriteFailure checks that a disk added by a request whose instance write fails releases its volume again.
func (s *instanceUpdateDeviceRevertTestSuite) TestAddRevertedOnWriteFailure() {
	inst := s.setup(nil, nil)
	s.failInstanceWrite("source", "vol")

	devices := inst.LocalDevices().Clone()
	devices["data"] = deviceConfig.Device{"type": "disk", "path": "/mnt", "pool": daemonTestSuiteDefaultStoragePool, "source": "vol", "dependent": "true"}
	err := s.update(inst, inst.LocalConfig(), devices, true)
	s.ErrorContains(err, "marker-write")
	s.NotContains(err.Error(), "device changes kept")
	s.Empty(s.volumeConfig("vol")["dependent"], "the added disk must release its volume")
	s.NotContains(s.load("c1").LocalDevices(), "data")
}

// TestUpdateRevertedOnWriteFailure checks that an in-place disk update whose instance write fails is reverted.
func (s *instanceUpdateDeviceRevertTestSuite) TestUpdateRevertedOnWriteFailure() {
	inst := s.setup(nil, deviceConfig.Devices{"data": {"type": "disk", "path": "/mnt", "pool": daemonTestSuiteDefaultStoragePool, "source": "vol"}})
	s.failInstanceWrite("dependent", "true")

	devices := inst.LocalDevices().Clone()
	devices["data"]["dependent"] = "true"
	err := s.update(inst, inst.LocalConfig(), devices, true)
	s.ErrorContains(err, "marker-write")
	s.NotContains(err.Error(), "device changes kept")
	s.Empty(s.volumeConfig("vol")["dependent"], "the updated disk must release its volume")
	s.NotContains(s.load("c1").LocalDevices()["data"], "dependent")
}

// TestUpdateRevertedOnLaterUpdateFailure checks that a completed in-place disk update is reverted when a later device update fails.
func (s *instanceUpdateDeviceRevertTestSuite) TestUpdateRevertedOnLaterUpdateFailure() {
	inst := s.setup(nil, deviceConfig.Devices{
		"data": {"type": "disk", "path": "/mnt", "pool": daemonTestSuiteDefaultStoragePool, "source": "vol"},
		"zz":   {"type": "disk", "path": "/zz", "pool": daemonTestSuiteDefaultStoragePool, "source": "own"},
	})

	devices := inst.LocalDevices().Clone()
	devices["data"]["dependent"] = "true"
	devices["zz"]["dependent"] = "true"
	err := s.update(inst, inst.LocalConfig(), devices, true)
	s.ErrorContains(err, `Failed to update device "zz"`)
	s.NotContains(err.Error(), "device changes kept")
	s.Empty(s.volumeConfig("vol")["dependent"], "the first updated disk must release its volume")
	s.Empty(s.volumeConfig("own")["dependent"])
	s.NotContains(s.load("c1").LocalDevices()["data"], "dependent")
}

// TestRootResizeReportedOnWriteFailure checks that a root disk resize whose instance write fails is reported as kept.
func (s *instanceUpdateDeviceRevertTestSuite) TestRootResizeReportedOnWriteFailure() {
	inst := s.setup(nil, nil)
	s.failInstanceWrite("size", "20GiB")

	devices := inst.LocalDevices().Clone()
	devices["root"]["size"] = "20GiB"
	err := s.update(inst, inst.LocalConfig(), devices, true)
	s.ErrorContains(err, "marker-write")
	s.ErrorContains(err, `(device changes kept: updated "root")`)
	s.NotContains(s.load("c1").LocalDevices()["root"], "size")
}

// TestStoppedRootLimitsNotReportedOnWriteFailure checks that unapplied disk limits are not reported as kept.
func (s *instanceUpdateDeviceRevertTestSuite) TestStoppedRootLimitsNotReportedOnWriteFailure() {
	inst := s.setup(nil, nil)
	s.failInstanceWrite("limits.read", "10MiB")

	devices := inst.LocalDevices().Clone()
	devices["root"]["limits.read"] = "10MiB"
	err := s.update(inst, inst.LocalConfig(), devices, true)
	s.Req.ErrorContains(err, "marker-write")
	s.NotContains(err.Error(), "device changes kept")
	s.NotContains(s.load("c1").LocalDevices()["root"], "limits.read")
}

// TestRemovalRevertedOnLaterDeviceFailure checks that a device removed by a request whose later device fails keeps its volatile keys and is reported.
func (s *instanceUpdateDeviceRevertTestSuite) TestRemovalRevertedOnLaterDeviceFailure() {
	inst := s.setup(map[string]string{"volatile.n.hwaddr": "00:16:3e:00:00:01"}, deviceConfig.Devices{"n": {"type": "none"}})

	devices := inst.LocalDevices().Clone()
	delete(devices, "n")
	devices["zz"] = failingDisk()
	err := s.update(inst, inst.LocalConfig(), devices, true)
	s.ErrorContains(err, "Cannot attach volume with snapshots as dependent")
	s.ErrorContains(err, `(device changes kept: removed "n")`)

	stored := s.load("c1")
	s.Contains(stored.LocalDevices(), "n")
	s.Equal("00:16:3e:00:00:01", stored.LocalConfig()["volatile.n.hwaddr"], "the removed device must keep its volatile keys")
}

// TestRemovalRevertedOnWriteFailure checks that a device removed by a request whose instance write fails keeps its volatile keys and is reported.
func (s *instanceUpdateDeviceRevertTestSuite) TestRemovalRevertedOnWriteFailure() {
	inst := s.setup(map[string]string{"volatile.n.hwaddr": "00:16:3e:00:00:01"}, deviceConfig.Devices{"n": {"type": "none"}, "m": {"type": "none"}})
	s.failInstanceWrite("type", "none")

	devices := inst.LocalDevices().Clone()
	delete(devices, "n")
	err := s.update(inst, inst.LocalConfig(), devices, true)
	s.ErrorContains(err, "marker-write")
	s.ErrorContains(err, `(device changes kept: removed "n")`)

	stored := s.load("c1")
	s.Contains(stored.LocalDevices(), "n")
	s.Equal("00:16:3e:00:00:01", stored.LocalConfig()["volatile.n.hwaddr"], "the removed device must keep its volatile keys")
}

// TestDependentRemovalRevertedOnLaterDeviceFailure checks that a dependent disk removed by a request whose later device fails stays dependent.
func (s *instanceUpdateDeviceRevertTestSuite) TestDependentRemovalRevertedOnLaterDeviceFailure() {
	inst := s.setup(nil, deviceConfig.Devices{"data": {"type": "disk", "path": "/mnt", "pool": daemonTestSuiteDefaultStoragePool, "source": "vol", "dependent": "true"}})
	err := s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		return tx.UpdateStoragePoolVolume(ctx, api.ProjectDefaultName, "vol", db.StoragePoolVolumeTypeCustom, 1, "", map[string]string{"dependent": "true"})
	})
	s.Req.NoError(err)

	devices := inst.LocalDevices().Clone()
	delete(devices, "data")
	devices["zz"] = failingDisk()
	err = s.update(inst, inst.LocalConfig(), devices, true)
	s.ErrorContains(err, "Cannot attach volume with snapshots as dependent")
	s.ErrorContains(err, `(device changes kept: removed "data")`)
	s.Equal("true", s.volumeConfig("vol")["dependent"], "the removed dependent disk must keep its volume flagged")
	s.Equal("true", s.load("c1").LocalDevices()["data"]["dependent"])
}

// TestFailedNonUserAddNotRemoved checks that a failed add of a non-user-requested update isn't removed when a later device fails.
func (s *instanceUpdateDeviceRevertTestSuite) TestFailedNonUserAddNotRemoved() {
	s.createVolume("lit", map[string]string{"dependent": "false"}, "s0")
	inst := s.setup(nil, deviceConfig.Devices{"x": {"type": "disk", "path": "/x", "pool": daemonTestSuiteDefaultStoragePool, "source": "own"}})

	// The add of "new" fails on the snapshot of "lit" and is skipped, then the update of "x" fails on the snapshot of "own".
	devices := inst.LocalDevices().Clone()
	devices["new"] = deviceConfig.Device{"type": "disk", "path": "/new", "pool": daemonTestSuiteDefaultStoragePool, "source": "lit", "dependent": "true"}
	devices["x"]["dependent"] = "true"
	s.ErrorContains(s.update(inst, inst.LocalConfig(), devices, false), `Failed to update device "x"`)
	s.Equal("false", s.volumeConfig("lit")["dependent"], "a failed add must not be removed again")
}

// TestRunningVMRefusesKeysBeforeDevices checks that a running VM refuses a key it cannot change live before it changes any device.
func (s *instanceUpdateDeviceRevertTestSuite) TestRunningVMRefusesKeysBeforeDevices() {
	st := s.d.State()
	st.InstanceTypes = map[instancetype.Type]error{instancetype.Container: nil, instancetype.VM: nil}

	root := deviceConfig.Device{"type": "disk", "path": "/", "pool": daemonTestSuiteDefaultStoragePool}
	inst, op, _, err := instance.CreateInternal(st, db.InstanceArgs{Type: instancetype.VM, Name: "v1", Devices: deviceConfig.Devices{"root": root}}, nil, true, true, false)
	s.Req.NoError(err)
	op.Done(nil)

	// A fake QEMU monitor makes the VM report running.
	monitorPath := filepath.Join(inst.RunPath(), "qemu.monitor")
	s.Req.NoError(os.MkdirAll(inst.RunPath(), 0o700))
	listener, err := net.Listen("unix", monitorPath)
	s.Req.NoError(err)
	defer func() { _ = listener.Close() }()

	go serveRunningQMP(listener)
	defer func() {
		monitor, err := qmp.Connect(monitorPath, "", nil, "", nil)
		if err == nil {
			monitor.Disconnect()
		}
	}()

	inst = s.load("v1")
	s.Req.True(inst.IsRunning())

	// A root disk change that recreates the disk, and a key that a running VM cannot change.
	devices := inst.LocalDevices().Clone()
	devices["root"]["io.cache"] = "none"
	config := maps.Clone(inst.LocalConfig())
	config["security.sev"] = "false"
	err = s.update(inst, config, devices, true)
	s.ErrorContains(err, `Key "security.sev" cannot be updated when VM is running`)
	s.NotContains(err.Error(), "device changes kept")

	stored := s.load("v1")
	s.Empty(stored.LocalDevices()["root"]["io.cache"])
	s.Empty(stored.LocalConfig()["security.sev"])
}

// serveRunningQMP answers QMP connections as a running VM.
func serveRunningQMP(listener net.Listener) {
	for {
		conn, err := listener.Accept()
		if err != nil {
			return
		}

		go func() {
			defer func() { _ = conn.Close() }()

			enc := json.NewEncoder(conn)
			dec := json.NewDecoder(conn)
			err := enc.Encode(map[string]any{"QMP": map[string]any{"version": map[string]any{}, "capabilities": []string{"oob"}}})
			if err != nil {
				return
			}

			for {
				var req struct {
					Execute string `json:"execute"`
					ID      any    `json:"id"`
				}

				err := dec.Decode(&req)
				if err != nil {
					return
				}

				var ret any = map[string]any{}
				switch req.Execute {
				case "query-status":
					ret = map[string]any{"status": "running", "running": true}
				case "ringbuf-read":
					ret = ""
				}

				err = enc.Encode(map[string]any{"return": ret, "id": req.ID})
				if err != nil {
					return
				}
			}
		}()
	}
}

// TestPostCommitFailureKeepsDevices checks that a failure after the instance write keeps the device changes it recorded.
func (s *instanceUpdateDeviceRevertTestSuite) TestPostCommitFailureKeepsDevices() {
	poolPath := internalUtil.VarPath("storage-pools", "dpool")
	for _, dir := range []string{"containers", "containers-snapshots"} {
		s.Req.NoError(os.MkdirAll(filepath.Join(poolPath, dir), 0o711))
	}

	poolID, err := dbStoragePoolCreateAndUpdateCache(context.Background(), s.d.State(), "dpool", "", "dir", map[string]string{"source": poolPath})
	s.Req.NoError(err)

	root := deviceConfig.Device{"type": "disk", "path": "/", "pool": "dpool"}
	inst, op, _, err := instance.CreateInternal(s.d.State(), db.InstanceArgs{Type: instancetype.Container, Name: "c1", Config: map[string]string{"volatile.n.hwaddr": "00:16:3e:00:00:01"}, Devices: deviceConfig.Devices{"root": root, "n": {"type": "none"}}}, nil, true, true, false)
	s.Req.NoError(err)
	op.Done(nil)

	volPath := filepath.Join(poolPath, "containers", "c1")
	s.Req.NoError(os.MkdirAll(volPath, 0o711))
	s.Req.NoError(os.Symlink(volPath, internalUtil.VarPath("containers", "c1")))
	err = s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		_, err := tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, "c1", "", db.StoragePoolVolumeTypeContainer, poolID, map[string]string{}, db.StoragePoolVolumeContentTypeFS, time.Now())
		return err
	})
	s.Req.NoError(err)

	// A directory in place of backup.yaml makes the backup file write fail after the instance write.
	s.Req.NoError(os.MkdirAll(filepath.Join(volPath, "backup.yaml", "blocker"), 0o700))

	inst = s.load(inst.Name())
	devices := inst.LocalDevices().Clone()
	delete(devices, "n")
	s.d.os.MockMode = false
	err = s.update(inst, inst.LocalConfig(), devices, true)
	s.d.os.MockMode = true
	s.ErrorContains(err, "Failed to write backup file")
	s.NotContains(err.Error(), "device changes kept")

	stored := s.load("c1")
	s.NotContains(stored.LocalDevices(), "n")
	s.Empty(stored.LocalConfig()["volatile.n.hwaddr"], "the recorded removal must not get its volatile keys back")
}
