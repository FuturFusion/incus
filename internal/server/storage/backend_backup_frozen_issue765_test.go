//go:build linux && cgo && !agent

package storage

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/db"
	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/operationlock"
	"github.com/lxc/incus/v7/internal/server/state"
	"github.com/lxc/incus/v7/internal/server/storage/drivers"
	"github.com/lxc/incus/v7/shared/api"
)

// issue765Instance is a running VM whose backup must only read the frozen view.
type issue765Instance struct {
	*issue274Instance
	opened int
	cause  error
}

// ExportQcow2Block is the live disk, which a backup of a running VM must not read.
func (i *issue765Instance) ExportQcow2Block(_ string, _ int) (func(), string, error) {
	return nil, "", errors.New("The backup read the live disk")
}

// OpenBackupNBD records the frozen reads, which stop before the NBD setup, and breaks the view if a cause is set.
func (i *issue765Instance) OpenBackupNBD(view *BackupNBD) (func(), error) {
	i.opened++
	view.Path = func(_ string, layer int, _ bool) (string, error) {
		if i.cause != nil {
			view.Failed <- i.cause
		}

		i.selections = append(i.selections, "frozen:"+i.nodes[layer])
		return "", errors.New("Read failed")
	}

	return func() {}, nil
}

// TestIssue765BackupReadsFrozenView checks that the backup of a volume in use by a running VM reads its frozen view, takes no lock of its own inside a VM's backup, and says why a view broke.
func TestIssue765BackupReadsFrozenView(t *testing.T) {
	for _, name := range []string{"alone", "in_vm_backup", "broken"} {
		t.Run(name, func(t *testing.T) {
			f := issue274NewFixture(t, false)
			issue765RealPools(t, f)
			inst := &issue765Instance{issue274Instance: f.inst}
			if name == "broken" {
				inst.cause = errors.New("Read-only NBD export broken: no room")
			}

			issue765Use(t, f, inst)
			dbVol, err := VolumeDBGet(f.b, api.ProjectDefaultName, "vol", drivers.VolumeTypeCustom)
			require.NoError(t, err)

			var view *BackupNBD
			if name == "in_vm_backup" {
				// The VM's backup holds the instance's NBD lock for its view.
				unlock, err := NBDOperationLock(api.ProjectDefaultName, "vm1", 0)
				require.NoError(t, err)
				t.Cleanup(unlock)
				view = &BackupNBD{Failed: make(chan error, 1)}
				_, err = inst.OpenBackupNBD(view)
				require.NoError(t, err)
			}

			err = f.b.qcow2BackupVolume(f.vol, dbVol, api.ProjectDefaultName, nil, "backup", nil, nil, view)
			require.ErrorContains(t, err, "Read failed")
			require.Equal(t, 1, inst.opened)
			require.Equal(t, []string{"frozen:head"}, inst.selections)
			if name == "broken" {
				require.ErrorContains(t, err, "Read-only NBD export broken: no room: ")
			}
		})
	}
}

// issue765RealPools loads the pools with their drivers instead of mocks.
func issue765RealPools(t *testing.T, f *issue274Fixture) {
	t.Helper()

	mockMode := f.b.state.OS.MockMode
	f.b.state.OS.MockMode = false
	t.Cleanup(func() { f.b.state.OS.MockMode = mockMode })
}

// issue765Use makes the fixture's running VM the given instance.
func issue765Use(t *testing.T, f *issue274Fixture, inst instance.Instance) {
	t.Helper()

	previous := instance.Load
	instance.Load = func(_ *state.State, _ db.InstanceArgs, _ api.Project) (instance.Instance, error) {
		return inst, nil
	}

	t.Cleanup(func() { instance.Load = previous })
}

// issue765Disks is a running VM whose devices are given.
type issue765Disks struct {
	*issue153Instance
	devices deviceConfig.Devices
}

// ExpandedDevices returns the given devices.
func (i *issue765Disks) ExpandedDevices() deviceConfig.Devices {
	return i.devices
}

// ForEachDependentDiskType visits the given dependent disks.
func (i *issue765Disks) ForEachDependentDiskType(visit func(deviceConfig.DeviceNamed) error) error {
	for _, dev := range i.devices.Sorted() {
		if dev.Config["type"] == "disk" && dev.Config["dependent"] == "true" {
			err := visit(dev)
			if err != nil {
				return err
			}
		}
	}

	return nil
}

// TestIssue765BackupFreezesQcow2Disks checks that a backup freezes exactly the qcow2 block disks it reads, whatever the root's format.
func TestIssue765BackupFreezesQcow2Disks(t *testing.T) {
	f := issue274NewFixture(t, true)
	issue765RealPools(t, f)
	qcow2 := map[string]string{"block.type": drivers.BlockVolumeTypeQcow2}
	err := f.b.state.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		for name, vol := range map[string]struct {
			config      map[string]string
			contentType int
		}{"q1": {qcow2, db.StoragePoolVolumeContentTypeBlock}, "q2": {qcow2, db.StoragePoolVolumeContentTypeBlock}, "raw": {nil, db.StoragePoolVolumeContentTypeBlock}, "fs": {qcow2, db.StoragePoolVolumeContentTypeFS}} {
			_, err := tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, name, "", db.StoragePoolVolumeTypeCustom, f.b.id, vol.config, vol.contentType, time.Now())
			if err != nil {
				return err
			}
		}

		return nil
	})
	require.NoError(t, err)

	devices := deviceConfig.Devices{"root": {"type": "disk", "path": "/", "pool": f.b.name}, "other": {"type": "disk", "pool": f.b.name, "source": "q2"}}
	for _, name := range []string{"q1", "q2", "raw", "fs"} {
		devices["d-"+name] = map[string]string{"type": "disk", "pool": f.b.name, "source": name, "dependent": "true"}
	}

	inst := &issue765Disks{issue153Instance: &issue153Instance{name: "vm1"}, devices: devices}
	for _, c := range []struct {
		root      map[string]string
		dependent bool
		want      []string
	}{
		{qcow2, true, []string{"root", "d-q1", "d-q2"}},
		{nil, true, []string{"d-q1", "d-q2"}},
		{qcow2, false, []string{"root"}},
		{nil, false, []string{}},
	} {
		rootVol := &db.StorageVolume{StorageVolume: api.StorageVolume{StorageVolumePut: api.StorageVolumePut{Config: c.root}}}
		got, err := f.b.qcow2BackupDevices(inst, rootVol, c.dependent)
		require.NoError(t, err)
		require.Equal(t, c.want, got)
	}
}

// issue765DependentInstance is a VM with a dependent disk on custom volume dq.
type issue765DependentInstance struct {
	*blockFormatTestInstance
}

// ForEachDependentDiskType visits the dependent disk.
func (i *issue765DependentInstance) ForEachDependentDiskType(visit func(deviceConfig.DeviceNamed) error) error {
	return visit(deviceConfig.DeviceNamed{Name: "d0", Config: deviceConfig.Device{"type": "disk", "pool": "dispatch", "source": "dq", "dependent": "true"}})
}

// TestIssue765SnapshotRefusedDuringFrozenView checks that a snapshot of a running VM with qcow2 disks, the root's or a dependent one's, is refused at once, before any work, while a backup or an NBD export holds its NBD lock, and goes ahead otherwise.
func TestIssue765SnapshotRefusedDuringFrozenView(t *testing.T) {
	for _, c := range []struct {
		name    string
		root    string
		dep     string
		running bool
		held    bool
		refused bool
	}{
		{"held", drivers.BlockVolumeTypeQcow2, "", true, true, true},
		{"free", drivers.BlockVolumeTypeQcow2, "", true, false, false},
		{"stopped", drivers.BlockVolumeTypeQcow2, "", false, true, false},
		{"raw_root_qcow2_dependent", drivers.BlockVolumeTypeRaw, drivers.BlockVolumeTypeQcow2, true, true, true},
		{"raw_root_raw_dependent", drivers.BlockVolumeTypeRaw, drivers.BlockVolumeTypeRaw, true, true, false},
		{"qcow2_root_dependent_lookup_fails", drivers.BlockVolumeTypeQcow2, "missing", true, true, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			b, d := newBlockFormatSourceTestBackend(t, db.StoragePoolVolumeTypeVM, map[string]string{"block.type": c.root})
			base := &blockFormatTestInstance{name: "vol", path: t.TempDir(), running: c.running}
			var src instance.Instance = base
			if c.dep != "" {
				if c.dep != "missing" {
					addBlockFormatTestVolume(t, b, "dq", db.StoragePoolVolumeTypeCustom, db.StoragePoolVolumeContentTypeBlock, map[string]string{"block.type": c.dep})
				}

				src = &issue765DependentInstance{blockFormatTestInstance: base}
				mockMode := b.state.OS.MockMode
				b.state.OS.MockMode = false
				t.Cleanup(func() { b.state.OS.MockMode = mockMode })
			}

			if c.held {
				unlock, err := NBDOperationLock(src.Project().Name, src.Name(), 0)
				require.NoError(t, err)
				t.Cleanup(unlock)
			}

			err := b.CreateInstanceSnapshot(&blockFormatTestInstance{name: "vol/snap0", path: t.TempDir()}, src, nil)
			if c.refused {
				require.ErrorIs(t, err, operationlock.ErrSnapshotsLocked)
				require.ErrorContains(t, err, "while a backup or an NBD export reads its disks")
				require.Empty(t, d.log)
				_, err = VolumeDBGet(b, api.ProjectDefaultName, "vol/snap0", drivers.VolumeTypeVM)
				require.Error(t, err)
				return
			}

			require.ErrorIs(t, err, errFormatSourceStop)
			require.NotEmpty(t, d.log)
		})
	}
}
