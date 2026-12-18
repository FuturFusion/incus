//go:build linux && cgo && !agent

package storage

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/db"
	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/internal/server/events"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/project"
	"github.com/lxc/incus/v7/internal/server/state"
	"github.com/lxc/incus/v7/internal/server/storage/drivers"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/util"
)

// dependentRestoreTestInstance is a stopped VM or VM snapshot with fixed devices, as the restore reads them.
type dependentRestoreTestInstance struct {
	instance.Instance

	name      string
	snapshot  bool
	devices   deviceConfig.Devices
	snapshots []instance.Instance
}

// Name returns the instance or snapshot name.
func (i *dependentRestoreTestInstance) Name() string {
	return i.name
}

// Project returns the default project.
func (i *dependentRestoreTestInstance) Project() api.Project {
	return api.Project{Name: api.ProjectDefaultName}
}

// Type returns the VM type.
func (i *dependentRestoreTestInstance) Type() instancetype.Type {
	return instancetype.VM
}

// ID selects the existing volume lookup path.
func (i *dependentRestoreTestInstance) ID() int {
	return 1
}

// IsSnapshot reports whether this instance represents a snapshot.
func (i *dependentRestoreTestInstance) IsSnapshot() bool {
	return i.snapshot
}

// IsRunning returns false.
func (i *dependentRestoreTestInstance) IsRunning() bool {
	return false
}

// Snapshots returns the instance snapshots.
func (i *dependentRestoreTestInstance) Snapshots() ([]instance.Instance, error) {
	return i.snapshots, nil
}

// ExpandedDevices returns the instance's devices.
func (i *dependentRestoreTestInstance) ExpandedDevices() deviceConfig.Devices {
	return i.devices
}

// HasDependentDisk uses the instance driver's dependent disk predicate.
func (i *dependentRestoreTestInstance) HasDependentDisk() bool {
	for _, dev := range i.ExpandedDevices().Sorted() {
		if dev.Config["type"] != "disk" || util.IsFalseOrEmpty(dev.Config["dependent"]) || dev.Config["path"] == "/" || dev.Config["pool"] == "" {
			continue
		}

		return true
	}

	return false
}

// ForEachDependentDiskType uses the instance driver's dependent disk predicate.
func (i *dependentRestoreTestInstance) ForEachDependentDiskType(diskAction func(dev deviceConfig.DeviceNamed) error) error {
	for _, dev := range i.ExpandedDevices().Sorted() {
		if dev.Config["type"] != "disk" || util.IsFalseOrEmpty(dev.Config["dependent"]) || dev.Config["path"] == "/" || dev.Config["pool"] == "" {
			continue
		}

		err := diskAction(dev)
		if err != nil {
			return err
		}
	}

	return nil
}

// TestRestoreInstanceSnapshotDependentVolumes checks which custom volumes are rolled back.
func TestRestoreInstanceSnapshotDependentVolumes(t *testing.T) {
	t.Setenv("INCUS_DIR", t.TempDir())

	s, cleanup := state.NewTestState(t)
	t.Cleanup(cleanup)
	s.Events = events.NewServer(false, false, nil)

	previousRemoteDrivers := db.StorageRemoteDriverNames
	db.StorageRemoteDriverNames = func() []string { return nil }
	t.Cleanup(func() { db.StorageRemoteDriverNames = previousRemoteDrivers })

	volumes := []struct {
		name         string
		currentByte  byte
		snapshotByte byte
		restore      bool
	}{
		{name: "both", currentByte: 1, snapshotByte: 2, restore: true}, // Dependent in the snapshot and now.
		{name: "later", currentByte: 3, snapshotByte: 4},               // Attached after the snapshot.
		{name: "enabled", currentByte: 5, snapshotByte: 6},             // Attached but not dependent in the snapshot.
		{name: "moved", currentByte: 7, snapshotByte: 8},               // Dependent in the snapshot on another pool.
		{name: "new", currentByte: 9, snapshotByte: 10},                // Replaced the snapshot's volume under the same device name.
		{name: "old", currentByte: 11, snapshotByte: 12},               // Only in the snapshot.
	}

	var rootPoolID int64
	var rootPoolInfo *api.StoragePool
	var rootPoolMembers map[int64]db.StoragePoolNode

	err := s.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		var err error

		rootPoolID, err = tx.CreateStoragePool(ctx, "rootpool", "", "dir", nil)
		if err != nil {
			return err
		}

		dataPoolID, err := tx.CreateStoragePool(ctx, "datapool", "", "dir", nil)
		if err != nil {
			return err
		}

		created := time.Unix(1700000000, 0).UTC()
		_, err = tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, "v1", "", db.StoragePoolVolumeTypeVM, rootPoolID, nil, db.StoragePoolVolumeContentTypeBlock, created)
		if err != nil {
			return err
		}

		_, err = tx.CreateStorageVolumeSnapshot(ctx, api.ProjectDefaultName, "v1/s0", "", db.StoragePoolVolumeTypeVM, rootPoolID, nil, created.Add(time.Hour), time.Time{})
		if err != nil {
			return err
		}

		for _, volume := range volumes {
			config := map[string]string{}
			if volume.name != "old" {
				config["dependent"] = "true"
			}

			_, err = tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, volume.name, "", db.StoragePoolVolumeTypeCustom, dataPoolID, config, db.StoragePoolVolumeContentTypeBlock, created)
			if err != nil {
				return err
			}

			_, err = tx.CreateStorageVolumeSnapshot(ctx, api.ProjectDefaultName, volume.name+"/s0", "", db.StoragePoolVolumeTypeCustom, dataPoolID, config, created.Add(time.Hour), time.Time{})
			if err != nil {
				return err
			}
		}

		rootPoolID, rootPoolInfo, rootPoolMembers, err = tx.GetStoragePoolInAnyState(ctx, "rootpool")
		return err
	})
	require.NoError(t, err)

	rootPool, err := LoadByRecord(s, rootPoolID, *rootPoolInfo, rootPoolMembers)
	require.NoError(t, err)

	// Keep the root driver mocked while dependent pools use real dir storage.
	s.OS.MockMode = false

	diskPath := func(name string) string {
		storageName := project.StorageVolume(api.ProjectDefaultName, name)
		return filepath.Join(drivers.GetVolumeMountPath("datapool", drivers.VolumeTypeCustom, storageName), "root.img")
	}

	for _, volume := range volumes {
		currentPath := diskPath(volume.name)
		snapshotPath := diskPath(volume.name + "/s0")
		for _, path := range []string{currentPath, snapshotPath} {
			err = os.MkdirAll(filepath.Dir(path), 0o700)
			require.NoError(t, err)
		}

		err = os.WriteFile(currentPath, bytes.Repeat([]byte{volume.currentByte}, 4096), 0o600)
		require.NoError(t, err)
		err = os.WriteFile(snapshotPath, bytes.Repeat([]byte{volume.snapshotByte}, 4096), 0o600)
		require.NoError(t, err)
	}

	// The deferred metadata check mounts the root volume and walks this directory.
	rootPath := drivers.GetVolumeMountPath("rootpool", drivers.VolumeTypeVM, project.Instance(api.ProjectDefaultName, "v1"))
	err = os.MkdirAll(rootPath, 0o700)
	require.NoError(t, err)

	snapshot := &dependentRestoreTestInstance{
		name:     "v1/s0",
		snapshot: true,
		devices: deviceConfig.Devices{
			"root":    {"type": "disk", "path": "/", "pool": "rootpool"},
			"ctl-s":   {"type": "disk", "pool": "datapool", "source": "both", "dependent": "true"},
			"enabled": {"type": "disk", "pool": "datapool", "source": "enabled"},
			"moved":   {"type": "disk", "pool": "oldpool", "source": "moved", "dependent": "true"},
			"data":    {"type": "disk", "pool": "datapool", "source": "old", "dependent": "true"},
		},
	}

	current := &dependentRestoreTestInstance{
		name:      "v1",
		snapshots: []instance.Instance{snapshot},
		devices: deviceConfig.Devices{
			"root":    {"type": "disk", "path": "/", "pool": "rootpool"},
			"ctl":     {"type": "disk", "pool": "datapool", "source": "both", "dependent": "true"},
			"later":   {"type": "disk", "pool": "datapool", "source": "later", "dependent": "true"},
			"enabled": {"type": "disk", "pool": "datapool", "source": "enabled", "dependent": "true"},
			"moved":   {"type": "disk", "pool": "datapool", "source": "moved", "dependent": "true"},
			"data":    {"type": "disk", "pool": "datapool", "source": "new", "dependent": "true"},
		},
	}

	err = rootPool.RestoreInstanceSnapshot(current, snapshot, nil)
	require.NoError(t, err)

	for _, volume := range volumes {
		t.Run(volume.name, func(t *testing.T) {
			snapshotData := bytes.Repeat([]byte{volume.snapshotByte}, 4096)
			got, err := os.ReadFile(diskPath(volume.name + "/s0"))
			require.NoError(t, err)
			require.Truef(t, bytes.Equal(snapshotData, got), "Snapshot data of volume %q changed", volume.name)

			want := bytes.Repeat([]byte{volume.currentByte}, 4096)
			if volume.restore {
				want = snapshotData
			}

			got, err = os.ReadFile(diskPath(volume.name))
			require.NoError(t, err)
			require.Truef(t, bytes.Equal(want, got), "Volume %q holds bytes %v..., want %v...", volume.name, got[:min(len(got), 4)], want[:4])
		})
	}
}
