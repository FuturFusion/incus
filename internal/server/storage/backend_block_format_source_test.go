//go:build linux && cgo && !agent

package storage

import (
	"bytes"
	"context"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/instancewriter"
	"github.com/lxc/incus/v7/internal/migration"
	backupConfig "github.com/lxc/incus/v7/internal/server/backup/config"
	"github.com/lxc/incus/v7/internal/server/db"
	localMigration "github.com/lxc/incus/v7/internal/server/migration"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/storage/drivers"
	"github.com/lxc/incus/v7/shared/api"
)

var errFormatSourceStop = errors.New("Stopped after the format check")

// blockFormatSourceTestDriver logs the format check and the driver step that follows it, where it stops.
type blockFormatSourceTestDriver struct {
	*blockFormatTestDriver
	log    []string
	inUse  []bool
	remote bool
}

// Info reports the chosen remote flag.
func (d *blockFormatSourceTestDriver) Info() drivers.Info {
	info := d.blockFormatTestDriver.Info()
	info.Remote = d.remote
	return info
}

// RepairBlockFormat logs the call and whether the volume counts as in use.
func (d *blockFormatSourceTestDriver) RepairBlockFormat(vol drivers.Volume, convert func(srcPath string, dstPath string, toQcow2 bool) error, op *operations.Operation) error {
	name := blockFormatTestDBName(vol)
	if name == "dst" {
		// The target of a refresh is mounted afterwards to clean its metadata, only the check of the source matters here.
		return d.blockFormatTestDriver.RepairBlockFormat(vol, convert, op)
	}

	require.Equal(d.t, "vol", name)
	require.False(d.t, vol.IsSnapshot())
	d.log = append(d.log, "repair")
	d.inUse = append(d.inUse, vol.MountInUse())
	return d.blockFormatTestDriver.RepairBlockFormat(vol, convert, op)
}

// MigrateVolume logs the call and stops the send.
func (d *blockFormatSourceTestDriver) MigrateVolume(vol drivers.Volume, conn io.ReadWriteCloser, args *localMigration.VolumeSourceArgs, op *operations.Operation) error {
	d.log = append(d.log, "send")
	return errFormatSourceStop
}

// BackupVolume logs the call and stops the export.
func (d *blockFormatSourceTestDriver) BackupVolume(vol drivers.Volume, writer instancewriter.InstanceWriter, basePrefix string, optimized bool, snapshots []string, op *operations.Operation) error {
	d.log = append(d.log, "export")
	return errFormatSourceStop
}

// CreateVolumeSnapshot logs the snapshot record's pending check and stops the snapshot.
func (d *blockFormatSourceTestDriver) CreateVolumeSnapshot(snapVol drivers.Volume, op *operations.Operation) error {
	dbVol, err := VolumeDBGet(d.b, api.ProjectDefaultName, blockFormatTestDBName(snapVol), snapVol.Type())
	require.NoError(d.t, err)
	d.log = append(d.log, "snapshot marked="+dbVol.Config[testFormatCheckKey])
	return errFormatSourceStop
}

// blockFormatSourceConnection logs the migration index header and answers it.
type blockFormatSourceConnection struct {
	*bytes.Reader
	d *blockFormatSourceTestDriver
}

// Write logs the header.
func (c *blockFormatSourceConnection) Write(p []byte) (int, error) {
	c.d.log = append(c.d.log, "header")
	return len(p), nil
}

// Close does nothing.
func (c *blockFormatSourceConnection) Close() error {
	return nil
}

// newBlockFormatSourceTestBackend returns the block format test backend with the logging driver.
func newBlockFormatSourceTestBackend(t *testing.T, volType int, config map[string]string) (*backend, *blockFormatSourceTestDriver) {
	t.Helper()
	b, base := newBlockFormatTestBackend(t, volType, config)
	d := &blockFormatSourceTestDriver{blockFormatTestDriver: base}
	b.driver = d
	return b, d
}

// addBlockFormatSourceSnapshot adds the snapshot "vol/snap0" without block.type, so it has its parent's format.
func addBlockFormatSourceSnapshot(t *testing.T, b *backend, volType int) {
	t.Helper()
	err := b.state.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		_, err := tx.CreateStorageVolumeSnapshot(ctx, api.ProjectDefaultName, "vol/snap0", "", volType, b.ID(), map[string]string{}, time.Unix(1700000001, 0).UTC(), time.Time{})
		return err
	})
	require.NoError(t, err)
}

// requireBlockFormatMark checks the pending block format check of a volume record.
func requireBlockFormatMark(t *testing.T, b *backend, name string, volType drivers.VolumeType, marked bool) {
	t.Helper()
	vol, err := VolumeDBGet(b, api.ProjectDefaultName, name, volType)
	require.NoError(t, err)
	require.Equal(t, marked, vol.Config[testFormatCheckKey] == "true")
}

// TestBlockFormatCheckRunsBeforeSending checks that a migration runs a volume's pending block format check before sending anything, counting a running instance as a user, except when a cluster member move keeps the volume in place.
func TestBlockFormatCheckRunsBeforeSending(t *testing.T) {
	tests := []struct {
		name        string
		vm          bool
		unmarked    bool
		running     bool
		failed      bool
		memberMove  bool
		storageMove bool
		snapshot    bool
		checked     bool
	}{
		{name: "instance", vm: true, checked: true},
		{name: "instance_running", vm: true, running: true, checked: true},
		{name: "instance_error", vm: true, failed: true, checked: true},
		{name: "instance_running_error", vm: true, running: true, failed: true, checked: true},
		{name: "instance_storage_move", vm: true, memberMove: true, storageMove: true, checked: true},
		{name: "instance_member_move", vm: true, memberMove: true},
		{name: "instance_unmarked", vm: true, unmarked: true},
		{name: "custom", checked: true},
		{name: "custom_error", failed: true, checked: true},
		{name: "custom_snapshot", snapshot: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			volType := db.StoragePoolVolumeTypeCustom
			driverType := drivers.VolumeTypeCustom
			if tc.vm {
				volType = db.StoragePoolVolumeTypeVM
				driverType = drivers.VolumeTypeVM
			}

			config := map[string]string{"block.type": drivers.BlockVolumeTypeRaw}
			if !tc.unmarked {
				config[testFormatCheckKey] = "true"
			}

			b, d := newBlockFormatSourceTestBackend(t, volType, config)
			d.remote = tc.memberMove
			if tc.failed {
				d.repairError = errFormatRecorded
			}

			name := "vol"
			if tc.snapshot {
				name = "vol/snap0"
			}

			args := &localMigration.VolumeSourceArgs{
				Name:               name,
				ContentType:        string(drivers.ContentTypeBlock),
				IndexHeaderVersion: 1,
				MigrationType:      localMigration.Type{FSType: migration.MigrationFSType_RSYNC},
				ClusterMove:        tc.memberMove,
				StorageMove:        tc.storageMove,
				Info:               &localMigration.Info{Config: &backupConfig.Config{Volume: &api.StorageVolume{StorageVolumePut: api.StorageVolumePut{Config: config}}}},
			}

			conn := &blockFormatSourceConnection{Reader: bytes.NewReader([]byte(`{"StatusCode": 200}`)), d: d}
			var err error
			if tc.vm {
				inst := &blockFormatTestInstance{name: name, path: t.TempDir(), running: tc.running}
				err = b.MigrateInstance(inst, conn, args, nil)

				// A volume without a pending check costs no running state query.
				if !tc.checked {
					require.Zero(t, inst.runningCalls)
				}
			} else {
				err = b.MigrateCustomVolume(api.ProjectDefaultName, conn, args, nil)
			}

			switch {
			case tc.failed:
				require.ErrorIs(t, err, errFormatRecorded)
				require.Equal(t, []string{"repair"}, d.log)
			case tc.checked:
				require.ErrorIs(t, err, errFormatSourceStop)
				require.Equal(t, []string{"repair", "header", "send"}, d.log)
			default:
				require.ErrorIs(t, err, errFormatSourceStop)
				require.Equal(t, []string{"header", "send"}, d.log)
			}

			if tc.checked {
				require.Equal(t, []bool{tc.running}, d.inUse)
			} else {
				require.Empty(t, d.inUse)
			}

			// The reference held for a running instance is released again.
			require.False(t, b.GetVolume(driverType, drivers.ContentTypeBlock, "vol", nil).MountInUse())
			requireBlockFormatMark(t, b, "vol", driverType, !tc.unmarked && (tc.failed || !tc.checked))
		})
	}
}

// TestBlockFormatCheckRunsBeforeBackup checks that a backup runs a volume's pending block format check before exporting anything.
func TestBlockFormatCheckRunsBeforeBackup(t *testing.T) {
	for _, scenario := range []string{"instance", "instance_running", "instance_error", "custom", "custom_error", "custom_snapshot", "unmarked"} {
		t.Run(scenario, func(t *testing.T) {
			vm := scenario == "instance" || scenario == "instance_running" || scenario == "instance_error"
			volType := db.StoragePoolVolumeTypeCustom
			driverType := drivers.VolumeTypeCustom
			if vm {
				volType = db.StoragePoolVolumeTypeVM
				driverType = drivers.VolumeTypeVM
			}

			config := map[string]string{"block.type": drivers.BlockVolumeTypeRaw}
			if scenario != "unmarked" {
				config[testFormatCheckKey] = "true"
			}

			b, d := newBlockFormatSourceTestBackend(t, volType, config)
			failed := scenario == "instance_error" || scenario == "custom_error"
			if failed {
				d.repairError = errFormatRecorded
			}

			var err error
			if vm {
				inst := &blockFormatTestInstance{name: "vol", path: t.TempDir(), running: scenario == "instance_running"}
				err = b.BackupInstance(inst, nil, false, false, false, nil)
			} else {
				name := "vol"
				if scenario == "custom_snapshot" {
					name = "vol/snap0"
					addBlockFormatSourceSnapshot(t, b, volType)
				}

				err = b.BackupCustomVolume(api.ProjectDefaultName, name, nil, "backup", false, false, nil)
			}

			switch {
			case failed:
				require.ErrorIs(t, err, errFormatRecorded)
				require.Equal(t, []string{"repair"}, d.log)
			case scenario == "unmarked" || scenario == "custom_snapshot":
				require.ErrorIs(t, err, errFormatSourceStop)
				require.Equal(t, []string{"export"}, d.log)
			default:
				require.ErrorIs(t, err, errFormatSourceStop)
				require.Equal(t, []string{"repair", "export"}, d.log)
				require.Equal(t, []bool{scenario == "instance_running"}, d.inUse)
			}

			require.False(t, b.GetVolume(driverType, drivers.ContentTypeBlock, "vol", nil).MountInUse())
			requireBlockFormatMark(t, b, "vol", driverType, failed || scenario == "custom_snapshot")
		})
	}
}

// TestBlockFormatCheckRunsBeforeSnapshot checks that a qcow2 snapshot runs its parent's pending block format check first, and that the new snapshot record isn't marked once the check passed.
func TestBlockFormatCheckRunsBeforeSnapshot(t *testing.T) {
	for _, scenario := range []string{"instance", "instance_running", "instance_error", "custom", "custom_error", "raw_parent"} {
		t.Run(scenario, func(t *testing.T) {
			vm := scenario == "instance" || scenario == "instance_running" || scenario == "instance_error"
			volType := db.StoragePoolVolumeTypeCustom
			driverType := drivers.VolumeTypeCustom
			if vm {
				volType = db.StoragePoolVolumeTypeVM
				driverType = drivers.VolumeTypeVM
			}

			blockType := drivers.BlockVolumeTypeQcow2
			if scenario == "raw_parent" {
				blockType = drivers.BlockVolumeTypeRaw
			}

			b, d := newBlockFormatSourceTestBackend(t, volType, map[string]string{"block.type": blockType, testFormatCheckKey: "true"})
			failed := scenario == "instance_error" || scenario == "custom_error"
			if failed {
				d.repairError = errFormatRecorded
			}

			var err error
			if vm {
				src := &blockFormatTestInstance{name: "vol", path: t.TempDir(), running: scenario == "instance_running"}
				snap := &blockFormatTestInstance{name: "vol/snap0", path: t.TempDir()}
				err = b.CreateInstanceSnapshot(snap, src, nil)
			} else {
				err = b.CreateCustomVolumeSnapshot(api.ProjectDefaultName, "vol", "snap0", time.Time{}, false, nil)
			}

			switch {
			case failed:
				require.ErrorIs(t, err, errFormatRecorded)
				require.Equal(t, []string{"repair"}, d.log)
			case scenario == "raw_parent":
				require.ErrorIs(t, err, errFormatSourceStop)
				require.Equal(t, []string{"snapshot marked=true"}, d.log)
			default:
				require.ErrorIs(t, err, errFormatSourceStop)
				require.Equal(t, []string{"repair", "snapshot marked="}, d.log)
				require.Equal(t, []bool{scenario == "instance_running"}, d.inUse)
			}

			require.False(t, b.GetVolume(driverType, drivers.ContentTypeBlock, "vol", nil).MountInUse())
			requireBlockFormatMark(t, b, "vol", driverType, failed || scenario == "raw_parent")
		})
	}
}

// TestSnapshotDerivedHeadsAreMarkedForBlockFormatCheck checks that a same-pool copy or refresh from a snapshot into a qcow2 head marks the head for the block format check, while a copy from the volume itself doesn't.
func TestSnapshotDerivedHeadsAreMarkedForBlockFormatCheck(t *testing.T) {
	for _, mode := range []string{"custom_copy", "instance_copy", "custom_refresh", "instance_refresh", "custom_head_copy"} {
		t.Run(mode, func(t *testing.T) {
			vm := mode == "instance_copy" || mode == "instance_refresh"
			volType := db.StoragePoolVolumeTypeCustom
			driverType := drivers.VolumeTypeCustom
			if vm {
				volType = db.StoragePoolVolumeTypeVM
				driverType = drivers.VolumeTypeVM
			}

			b, d := newBlockFormatSourceTestBackend(t, volType, map[string]string{"block.type": drivers.BlockVolumeTypeQcow2})
			addBlockFormatSourceSnapshot(t, b, volType)

			refresh := mode == "custom_refresh" || mode == "instance_refresh"
			if refresh {
				addBlockFormatTestVolume(t, b, "dst", volType, db.StoragePoolVolumeContentTypeBlock, map[string]string{"block.type": drivers.BlockVolumeTypeQcow2})
			}

			source := "vol/snap0"
			if mode == "custom_head_copy" {
				source = "vol"
			}

			var err error
			switch {
			case vm && refresh:
				b.state.OS.MockMode = false
				err = b.RefreshInstance(&blockFormatTestInstance{name: "dst", path: t.TempDir()}, &blockFormatTestInstance{name: source, path: t.TempDir()}, nil, false, nil)
			case vm:
				b.state.OS.MockMode = false
				err = b.CreateInstanceFromCopy(&blockFormatTestInstance{name: "dst", path: t.TempDir()}, &blockFormatTestInstance{name: source, path: t.TempDir()}, false, false, nil)
			case refresh:
				err = b.RefreshCustomVolume(api.ProjectDefaultName, "", "dst", "", nil, b.Name(), source, false, false, nil)
			default:
				err = b.CreateCustomVolumeFromCopy(api.ProjectDefaultName, "", "dst", "", nil, b.Name(), source, false, nil)
			}

			marked := mode != "custom_head_copy"
			require.ErrorIs(t, err, errFormatRecorded)
			require.Len(t, d.recorded, 1)
			require.Equal(t, marked, d.recorded[0].Config()[testFormatCheckKey] == "true")
			require.Equal(t, marked, d.database[0][testFormatCheckKey] == "true")
			requireBlockFormatMark(t, b, "vol", driverType, false)
			requireBlockFormatMark(t, b, "vol/snap0", driverType, false)
		})
	}
}
