//go:build linux && cgo && !agent

package storage

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"maps"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/migration"
	"github.com/lxc/incus/v7/internal/server/auth"
	"github.com/lxc/incus/v7/internal/server/backup"
	backupConfig "github.com/lxc/incus/v7/internal/server/backup/config"
	"github.com/lxc/incus/v7/internal/server/db"
	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/internal/server/events"
	"github.com/lxc/incus/v7/internal/server/instance"
	localMigration "github.com/lxc/incus/v7/internal/server/migration"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/project"
	"github.com/lxc/incus/v7/internal/server/state"
	"github.com/lxc/incus/v7/internal/server/storage/drivers"
	internalUtil "github.com/lxc/incus/v7/internal/util"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/logger"
	"github.com/lxc/incus/v7/shared/revert"
)

const testFormatCheckKey = "volatile.block.format_check"

var errFormatRecorded = errors.New("Volume recorded")

// blockFormatTestDriver handles block.type like an lvmcluster pool and records the calls the tests look at.
type blockFormatTestDriver struct {
	drivers.Driver
	t             *testing.T
	b             *backend
	name          string
	recorded      []drivers.Volume
	database      []map[string]string
	deleted       int
	repaired      int
	mounted       int
	repairError   error
	backupSuccess bool
}

// Info returns the embedded driver's info under the chosen driver name.
func (d *blockFormatTestDriver) Info() drivers.Info {
	info := d.Driver.Info()
	info.Name = d.name
	info.TargetFormat = drivers.BlockVolumeTypeQcow2
	info.RunningCopyFreeze = false
	return info
}

// FillVolumeConfig defaults block volumes to qcow2 as lvmcluster does.
func (d *blockFormatTestDriver) FillVolumeConfig(vol drivers.Volume) error {
	if d.name == "lvmcluster" && vol.ContentType() == drivers.ContentTypeBlock && vol.Config()["block.type"] == "" {
		vol.Config()["block.type"] = drivers.BlockVolumeTypeQcow2
	}

	return nil
}

// HasVolume reports only the fixture's source volume as present on storage.
func (d *blockFormatTestDriver) HasVolume(vol drivers.Volume) (bool, error) {
	return blockFormatTestDBName(vol) == "vol", nil
}

// blockFormatTestDBName returns the database name of a volume of the default project.
func blockFormatTestDBName(vol drivers.Volume) string {
	if vol.Type() == drivers.VolumeTypeCustom {
		_, name := project.StorageVolumeParts(vol.Name())
		return name
	}

	return vol.Name()
}

// record keeps the volume and its database config as seen by the driver, then stops the operation.
func (d *blockFormatTestDriver) record(vol drivers.Volume) error {
	d.recorded = append(d.recorded, vol.Clone())
	dbVol, err := VolumeDBGet(d.b, api.ProjectDefaultName, blockFormatTestDBName(vol), vol.Type())
	require.NoError(d.t, err)
	d.database = append(d.database, maps.Clone(dbVol.Config))
	return errFormatRecorded
}

// CreateVolume records the volume.
func (d *blockFormatTestDriver) CreateVolume(vol drivers.Volume, filler *drivers.VolumeFiller, op *operations.Operation) error {
	return d.record(vol)
}

// CreateVolumeFromCopy records the volume.
func (d *blockFormatTestDriver) CreateVolumeFromCopy(vol drivers.Volume, src drivers.Volume, snapshots bool, inconsistent bool, op *operations.Operation) error {
	return d.record(vol)
}

// RefreshVolume records the volume.
func (d *blockFormatTestDriver) RefreshVolume(vol drivers.Volume, src drivers.Volume, snapshots []drivers.Volume, inconsistent bool, op *operations.Operation) error {
	return d.record(vol)
}

// DeleteVolumeSnapshot counts the call and stops the operation.
func (d *blockFormatTestDriver) DeleteVolumeSnapshot(vol drivers.Volume, op *operations.Operation) error {
	d.deleted++
	return errFormatRecorded
}

// CreateVolumeFromMigration records the volume.
func (d *blockFormatTestDriver) CreateVolumeFromMigration(vol drivers.Volume, conn io.ReadWriteCloser, args localMigration.VolumeTargetArgs, filler *drivers.VolumeFiller, op *operations.Operation) error {
	return d.record(vol)
}

// CreateVolumeFromBackup records the volume, and either stops the restore or lets it continue.
func (d *blockFormatTestDriver) CreateVolumeFromBackup(vol drivers.Volume, info backup.Info, data io.ReadSeeker, prefix string, op *operations.Operation) (drivers.VolumePostHook, revert.Hook, error) {
	if !d.backupSuccess {
		return nil, nil, d.record(vol)
	}

	d.recorded = append(d.recorded, vol.Clone())
	err := os.MkdirAll(filepath.Dir(vol.MountPath()), 0o711)
	if err != nil {
		return nil, nil, err
	}

	err = vol.EnsureMountPath(true)
	return nil, nil, err
}

// RepairBlockFormat counts the call and returns the chosen error.
func (d *blockFormatTestDriver) RepairBlockFormat(vol drivers.Volume, convert func(srcPath string, dstPath string, toQcow2 bool) error, op *operations.Operation) error {
	d.repaired++
	return d.repairError
}

// MountVolume counts the call.
func (d *blockFormatTestDriver) MountVolume(vol drivers.Volume, op *operations.Operation) error {
	d.mounted++
	return nil
}

// blockFormatTestInstance is a VM providing what the storage functions under test use.
type blockFormatTestInstance struct {
	migrationTestInstance
	name         string
	path         string
	running      bool
	runningCalls int
	onRender     func()
	renderErr    error
}

// Name returns the instance name.
func (i *blockFormatTestInstance) Name() string {
	return i.name
}

// IsSnapshot returns whether the name is a snapshot name.
func (i *blockFormatTestInstance) IsSnapshot() bool {
	_, _, isSnapshot := api.GetParentAndSnapshotName(i.name)
	return isSnapshot
}

// ID returns a valid instance ID.
func (i *blockFormatTestInstance) ID() int {
	return 1
}

// IsRunning returns the chosen running state.
func (i *blockFormatTestInstance) IsRunning() bool {
	i.runningCalls++
	return i.running
}

// CreationDate returns a fixed date.
func (i *blockFormatTestInstance) CreationDate() time.Time {
	return time.Unix(1700000000, 0).UTC()
}

// StoragePool returns the test pool.
func (i *blockFormatTestInstance) StoragePool() (string, error) {
	return "dispatch", nil
}

// RunPath returns a temporary path.
func (i *blockFormatTestInstance) RunPath() string {
	return filepath.Join(i.path, "run")
}

// Path returns a temporary path.
func (i *blockFormatTestInstance) Path() string {
	return i.path
}

// Profiles returns no profiles.
func (i *blockFormatTestInstance) Profiles() []api.Profile {
	return nil
}

// ForEachDependentDiskType finds no dependent disks.
func (i *blockFormatTestInstance) ForEachDependentDiskType(f func(deviceConfig.DeviceNamed) error) error {
	return nil
}

// Render returns the instance with its devices, calling onRender first.
func (i *blockFormatTestInstance) Render() (any, any, error) {
	if i.onRender != nil {
		i.onRender()
	}

	return &api.Instance{Name: i.name, ExpandedDevices: i.ExpandedDevices().CloneNative()}, nil, i.renderErr
}

// newBlockFormatTestBackend returns a backend whose driver handles block.type like lvmcluster, holding the block volume "vol".
func newBlockFormatTestBackend(t *testing.T, volType int, config map[string]string) (*backend, *blockFormatTestDriver) {
	t.Helper()
	t.Setenv("INCUS_DIR", t.TempDir())
	b, original := newMigrationDispatchTestBackend(t, migrationDispatchCase{volConfig: config}, volType)
	d := &blockFormatTestDriver{Driver: original.Driver, t: t, b: b, name: "lvmcluster"}
	b.driver = d
	b.state.Events = events.NewServer(false, false, nil)

	var err error
	b.state.Authorizer, err = auth.LoadAuthorizer(context.Background(), auth.DriverAllow, logger.Log, nil)
	require.NoError(t, err)
	return b, d
}

// addBlockFormatTestVolume adds a volume record to the test pool.
func addBlockFormatTestVolume(t *testing.T, b *backend, name string, volType int, contentType int, config map[string]string) {
	t.Helper()
	err := b.state.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		_, err := tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, name, "", volType, b.ID(), config, contentType, time.Unix(1700000000, 0).UTC())
		return err
	})
	require.NoError(t, err)
}

// addBlockFormatTestSnapshot adds a custom volume snapshot record to the test pool.
func addBlockFormatTestSnapshot(t *testing.T, b *backend, name string, config map[string]string) {
	t.Helper()
	err := b.state.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		_, err := tx.CreateStorageVolumeSnapshot(ctx, api.ProjectDefaultName, name, "", db.StoragePoolVolumeTypeCustom, b.ID(), config, time.Unix(1700000001, 0).UTC(), time.Time{})
		return err
	})
	require.NoError(t, err)
}

// TestCustomRefreshChecksStoredFormatBeforeDeletingSnapshots checks that a same-pool custom refresh compares the stored target format with the source and its snapshots before deleting any target snapshot.
func TestCustomRefreshChecksStoredFormatBeforeDeletingSnapshots(t *testing.T) {
	for _, snapshotMismatch := range []bool{false, true} {
		name := "volume"
		if snapshotMismatch {
			name = "snapshot"
		}

		t.Run(name, func(t *testing.T) {
			b, d := newBlockFormatTestBackend(t, db.StoragePoolVolumeTypeCustom, map[string]string{})
			targetFormat := drivers.BlockVolumeTypeQcow2
			if snapshotMismatch {
				targetFormat = drivers.BlockVolumeTypeRaw
				addBlockFormatTestSnapshot(t, b, "vol/new", map[string]string{"block.type": drivers.BlockVolumeTypeQcow2})
			}

			addBlockFormatTestVolume(t, b, "dst", db.StoragePoolVolumeTypeCustom, db.StoragePoolVolumeContentTypeBlock, map[string]string{"block.type": targetFormat})
			addBlockFormatTestSnapshot(t, b, "dst/stale", map[string]string{"block.type": targetFormat})
			err := b.RefreshCustomVolume(api.ProjectDefaultName, "", "dst", "", nil, b.Name(), "vol", true, false, nil)
			require.ErrorContains(t, err, "different block.type")
			require.Zero(t, d.deleted)
			require.Empty(t, d.recorded)
			snaps, err := VolumeDBSnapshotsGet(b, api.ProjectDefaultName, "dst", drivers.VolumeTypeCustom)
			require.NoError(t, err)
			require.Len(t, snaps, 1)
		})
	}
}

// TestCustomRefreshJudgesKeylessSnapshotsByParent checks that a same-pool custom refresh judges a snapshot record without block.type, as received from pools of other drivers, by its parent, in the snapshot list and as the source.
func TestCustomRefreshJudgesKeylessSnapshotsByParent(t *testing.T) {
	b, d := newBlockFormatTestBackend(t, db.StoragePoolVolumeTypeCustom, map[string]string{"block.type": drivers.BlockVolumeTypeQcow2})
	addBlockFormatTestVolume(t, b, "dst", db.StoragePoolVolumeTypeCustom, db.StoragePoolVolumeContentTypeBlock, map[string]string{"block.type": drivers.BlockVolumeTypeQcow2})
	addBlockFormatTestVolume(t, b, "raw", db.StoragePoolVolumeTypeCustom, db.StoragePoolVolumeContentTypeBlock, map[string]string{"block.type": drivers.BlockVolumeTypeRaw})
	addBlockFormatTestSnapshot(t, b, "vol/snap0", map[string]string{})

	err := b.RefreshCustomVolume(api.ProjectDefaultName, "", "dst", "", nil, b.Name(), "vol", true, false, nil)
	require.ErrorIs(t, err, errFormatRecorded)
	require.Len(t, d.recorded, 1)
	require.Equal(t, drivers.BlockVolumeTypeQcow2, d.recorded[0].Config()["block.type"])

	err = b.RefreshCustomVolume(api.ProjectDefaultName, "", "dst", "", nil, b.Name(), "vol/snap0", false, false, nil)
	require.ErrorIs(t, err, errFormatRecorded)
	require.Len(t, d.recorded, 2)

	err = b.RefreshCustomVolume(api.ProjectDefaultName, "", "raw", "", nil, b.Name(), "vol/snap0", false, false, nil)
	require.ErrorContains(t, err, "different block.type")
	require.Len(t, d.recorded, 2)
	require.Zero(t, d.deleted)
}

// TestSamePoolCopiesFromKeylessSnapshotKeepParentFormat checks that a same-pool copy from a snapshot whose record has no block.type, as received from pools of other drivers, gets its parent's format.
func TestSamePoolCopiesFromKeylessSnapshotKeepParentFormat(t *testing.T) {
	for _, vm := range []bool{false, true} {
		name := "custom"
		volType := db.StoragePoolVolumeTypeCustom
		if vm {
			name = "instance"
			volType = db.StoragePoolVolumeTypeVM
		}

		t.Run(name, func(t *testing.T) {
			b, d := newBlockFormatTestBackend(t, volType, map[string]string{"block.type": drivers.BlockVolumeTypeQcow2})
			err := b.state.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
				_, err := tx.CreateStorageVolumeSnapshot(ctx, api.ProjectDefaultName, "vol/snap0", "", volType, b.ID(), map[string]string{}, time.Unix(1700000001, 0).UTC(), time.Time{})
				return err
			})
			require.NoError(t, err)

			if vm {
				b.state.OS.MockMode = false
				src := &blockFormatTestInstance{name: "vol/snap0", path: t.TempDir()}
				dst := &blockFormatTestInstance{name: "dst", path: t.TempDir()}
				err = b.CreateInstanceFromCopy(dst, src, false, false, nil)
			} else {
				err = b.CreateCustomVolumeFromCopy(api.ProjectDefaultName, "", "dst", "", nil, b.Name(), "vol/snap0", false, nil)
			}

			require.ErrorIs(t, err, errFormatRecorded)
			require.Len(t, d.recorded, 1)
			require.Equal(t, drivers.BlockVolumeTypeQcow2, d.recorded[0].Config()["block.type"])
			require.Equal(t, drivers.BlockVolumeTypeQcow2, d.database[0]["block.type"])
		})
	}
}

// TestSamePoolCopiesPreserveKeylessRawFormat checks that a same-pool copy of a source without block.type stays raw, as its bytes are copied as they are.
func TestSamePoolCopiesPreserveKeylessRawFormat(t *testing.T) {
	for _, vm := range []bool{false, true} {
		name := "custom"
		volType := db.StoragePoolVolumeTypeCustom
		if vm {
			name = "instance"
			volType = db.StoragePoolVolumeTypeVM
		}

		t.Run(name, func(t *testing.T) {
			b, d := newBlockFormatTestBackend(t, volType, map[string]string{})
			var err error
			if vm {
				b.state.OS.MockMode = false
				src := &blockFormatTestInstance{name: "vol", path: t.TempDir()}
				dst := &blockFormatTestInstance{name: "dst", path: t.TempDir()}
				err = b.CreateInstanceFromCopy(dst, src, false, false, nil)
			} else {
				err = b.CreateCustomVolumeFromCopy(api.ProjectDefaultName, "", "dst", "", map[string]string{"user.test": "kept"}, b.Name(), "vol", false, nil)
			}

			require.ErrorIs(t, err, errFormatRecorded)
			require.Len(t, d.recorded, 1)
			require.Equal(t, "raw", d.recorded[0].Config()["block.type"])
			require.Equal(t, "raw", d.database[0]["block.type"])
			source, err := VolumeDBGet(b, api.ProjectDefaultName, "vol", d.recorded[0].Type())
			require.NoError(t, err)
			require.Empty(t, source.Config["block.type"])
		})
	}
}

// TestBackupImportsPreserveKeylessRawFormatAndMarkContent checks that a backup without block.type is restored as raw, and that the restored content is marked for the block format check, in the volume and its database record.
func TestBackupImportsPreserveKeylessRawFormatAndMarkContent(t *testing.T) {
	for _, vm := range []bool{false, true} {
		name := "custom"
		if vm {
			name = "instance"
		}

		t.Run(name, func(t *testing.T) {
			b, d := newBlockFormatTestBackend(t, db.StoragePoolVolumeTypeCustom, map[string]string{})
			optimized := false
			config := map[string]string{}
			info := backup.Info{
				Name:             "dst",
				Project:          api.ProjectDefaultName,
				Pool:             b.Name(),
				Type:             backup.TypeCustom,
				OptimizedStorage: &optimized,
				Config: &backupConfig.Config{Volume: &api.StorageVolume{
					Name:             "dst",
					ContentType:      "block",
					StorageVolumePut: api.StorageVolumePut{Config: config},
				}},
			}

			if vm {
				info.Type = backup.TypeVM
				info.Config.Container = &api.Instance{ExpandedDevices: (&migrationTestInstance{}).ExpandedDevices().CloneNative()}
				d.backupSuccess = true
				require.NoError(t, os.MkdirAll(internalUtil.VarPath("virtual-machines"), 0o755))
				postHook, cleanup, err := b.CreateInstanceFromBackup(info, bytes.NewReader(nil), nil)
				require.NoError(t, err)
				require.NotNil(t, postHook)
				if cleanup != nil {
					t.Cleanup(cleanup)
				}

				inst := &blockFormatTestInstance{name: "dst", path: t.TempDir(), renderErr: errFormatRecorded}
				inst.onRender = func() {
					vol, err := VolumeDBGet(b, api.ProjectDefaultName, "dst", drivers.VolumeTypeVM)
					require.NoError(t, err)
					d.database = append(d.database, maps.Clone(vol.Config))
				}

				err = postHook(inst)
				require.ErrorIs(t, err, errFormatRecorded)
			} else {
				err := b.CreateCustomVolumeFromBackup(info, bytes.NewReader(nil), backup.DefaultBackupPrefix, nil)
				require.ErrorIs(t, err, errFormatRecorded)
			}

			require.Len(t, d.recorded, 1)
			require.Equal(t, "raw", d.recorded[0].Config()["block.type"])
			require.Equal(t, "true", d.recorded[0].Config()[testFormatCheckKey])
			require.Len(t, d.database, 1)
			require.Equal(t, "raw", d.database[0]["block.type"])
			require.Equal(t, "true", d.database[0][testFormatCheckKey])
			require.Empty(t, config)
		})
	}
}

// TestKeylessVMBackupImportKeepsConfigFilesystem checks that a VM backup without block.type, as pools of other drivers make them, is recorded with the config filesystem its import created, which the import's post hook mounts.
func TestKeylessVMBackupImportKeepsConfigFilesystem(t *testing.T) {
	b, d := newBlockFormatTestBackend(t, db.StoragePoolVolumeTypeCustom, map[string]string{})
	optimized := false
	info := backup.Info{
		Name:             "dst",
		Project:          api.ProjectDefaultName,
		Pool:             b.Name(),
		Type:             backup.TypeVM,
		OptimizedStorage: &optimized,
		Config: &backupConfig.Config{
			Container: &api.Instance{ExpandedDevices: (&migrationTestInstance{}).ExpandedDevices().CloneNative()},
			Volume: &api.StorageVolume{
				Name:             "dst",
				ContentType:      "block",
				StorageVolumePut: api.StorageVolumePut{Config: map[string]string{}},
			},
		},
	}

	d.backupSuccess = true
	require.NoError(t, os.MkdirAll(internalUtil.VarPath("virtual-machines"), 0o755))
	postHook, cleanup, err := b.CreateInstanceFromBackup(info, bytes.NewReader(nil), nil)
	require.NoError(t, err)
	if cleanup != nil {
		t.Cleanup(cleanup)
	}

	// The record is read while the post hook runs, as its revert removes it once the hook stops.
	var recordConfig map[string]string
	inst := &blockFormatTestInstance{name: "dst", path: t.TempDir(), renderErr: errFormatRecorded}
	inst.onRender = func() {
		dbVol, err := VolumeDBGet(b, api.ProjectDefaultName, "dst", drivers.VolumeTypeVM)
		require.NoError(t, err)
		recordConfig = maps.Clone(dbVol.Config)
	}

	require.ErrorIs(t, postHook(inst), errFormatRecorded)

	// The import formats the config filesystem of the volume it unpacks into; the post hook mounts it as recorded.
	require.Len(t, d.recorded, 1)
	created := d.recorded[0].NewVMBlockFilesystemVolume().ConfigBlockFilesystem()
	recorded := b.GetVolume(drivers.VolumeTypeVM, drivers.ContentTypeBlock, d.recorded[0].Name(), recordConfig).NewVMBlockFilesystemVolume().ConfigBlockFilesystem()
	require.Equal(t, created, recorded)
}

// TestMigrationRefreshPreservesExistingKeylessRawReceiver checks that a migration refresh into an existing VM volume without block.type takes the raw receiver.
func TestMigrationRefreshPreservesExistingKeylessRawReceiver(t *testing.T) {
	previousLoad := instance.Load
	instance.Load = func(s *state.State, args db.InstanceArgs, project api.Project) (instance.Instance, error) {
		return nil, errQcow2Receiver
	}

	t.Cleanup(func() { instance.Load = previousLoad })
	b, d := newBlockFormatTestBackend(t, db.StoragePoolVolumeTypeVM, map[string]string{})
	err := b.CreateInstanceFromMigration(&migrationTestInstance{}, nil, localMigration.VolumeTargetArgs{
		AllowDependentVolumes: true,
		Refresh:               true,
		MigrationType:         localMigration.Type{FSType: migration.MigrationFSType_BLOCK_AND_RSYNC},
	}, nil)
	require.ErrorIs(t, err, errFormatRecorded)
	require.Len(t, d.recorded, 1)
	require.Equal(t, "raw", d.recorded[0].Config()["block.type"])
}

// TestMountChecksMarkedBlockVolumes checks that mounting a marked block volume runs the driver's check first and clears the mark, unless the instance runs or the check fails.
func TestMountChecksMarkedBlockVolumes(t *testing.T) {
	for _, vm := range []bool{false, true} {
		name := "custom"
		volType := db.StoragePoolVolumeTypeCustom
		if vm {
			name = "instance"
			volType = db.StoragePoolVolumeTypeVM
		}

		t.Run(name, func(t *testing.T) {
			for _, scenario := range []string{"marked", "unmarked", "driver_error", "running"} {
				if !vm && scenario == "running" {
					continue
				}

				t.Run(scenario, func(t *testing.T) {
					config := map[string]string{"block.type": "raw"}
					if scenario != "unmarked" {
						config[testFormatCheckKey] = "true"
					}

					b, d := newBlockFormatTestBackend(t, volType, config)
					if scenario == "driver_error" {
						d.repairError = errFormatRecorded
					}

					var err error
					if vm {
						inst := &blockFormatTestInstance{name: "vol", running: scenario == "running"}
						_, err = b.MountInstance(inst, nil)

						// An unmarked volume costs no running state query.
						if scenario == "unmarked" {
							require.Zero(t, inst.runningCalls)
						}
					} else {
						_, err = b.MountCustomVolume(api.ProjectDefaultName, "vol", nil)
					}

					if scenario == "driver_error" {
						require.ErrorIs(t, err, errFormatRecorded)
						require.Zero(t, d.mounted)
					} else {
						require.NoError(t, err)
						require.Equal(t, 1, d.mounted)
					}

					expectedCalls := 1
					if scenario == "unmarked" || scenario == "running" {
						expectedCalls = 0
					}

					require.Equal(t, expectedCalls, d.repaired)
					driverType := drivers.VolumeTypeCustom
					if vm {
						driverType = drivers.VolumeTypeVM
					}

					vol, err := VolumeDBGet(b, api.ProjectDefaultName, "vol", driverType)
					require.NoError(t, err)
					if scenario == "driver_error" || scenario == "running" {
						require.Equal(t, "true", vol.Config[testFormatCheckKey])
					} else {
						require.Empty(t, vol.Config[testFormatCheckKey])
					}
				})
			}
		})
	}
}

// TestCustomCopyOverrideInheritsFormatCheck checks that a custom copy with a config override keeps the source's pending block format check.
func TestCustomCopyOverrideInheritsFormatCheck(t *testing.T) {
	b, d := newBlockFormatTestBackend(t, db.StoragePoolVolumeTypeCustom, map[string]string{"block.type": "raw", testFormatCheckKey: "true"})
	override := map[string]string{"user.test": "kept"}
	err := b.CreateCustomVolumeFromCopy(api.ProjectDefaultName, "", "dst", "", override, b.Name(), "vol", false, nil)
	require.ErrorIs(t, err, errFormatRecorded)
	require.Len(t, d.recorded, 1)
	require.Equal(t, "raw", d.recorded[0].Config()["block.type"])
	require.Equal(t, "true", d.recorded[0].Config()[testFormatCheckKey])
	require.Equal(t, "true", d.database[0][testFormatCheckKey])
	require.Equal(t, map[string]string{"user.test": "kept"}, override)
}

// blockFormatIndexConnection serves a migration index header and accepts the reply.
type blockFormatIndexConnection struct {
	*bytes.Reader
}

// Write accepts the reply.
func (c *blockFormatIndexConnection) Write(p []byte) (int, error) {
	return len(p), nil
}

// Close does nothing.
func (c *blockFormatIndexConnection) Close() error {
	return nil
}

// TestRefreshInheritsFormatCheckBeforeWriting checks that a refresh from a marked source marks the target in the database before writing to it.
func TestRefreshInheritsFormatCheckBeforeWriting(t *testing.T) {
	for _, mode := range []string{"custom_copy", "instance_copy", "custom_migration", "instance_migration"} {
		t.Run(mode, func(t *testing.T) {
			vm := mode == "instance_copy" || mode == "instance_migration"
			volType := db.StoragePoolVolumeTypeCustom
			driverType := drivers.VolumeTypeCustom
			if vm {
				volType = db.StoragePoolVolumeTypeVM
				driverType = drivers.VolumeTypeVM
			}

			sourceConfig := map[string]string{"block.type": "raw", testFormatCheckKey: "true"}
			migrate := mode == "custom_migration" || mode == "instance_migration"
			initialConfig := sourceConfig
			if migrate {
				initialConfig = map[string]string{"block.type": "raw"}
			}

			b, d := newBlockFormatTestBackend(t, volType, initialConfig)
			targetName := "dst"
			var err error
			if migrate {
				targetName = "vol"
				header, marshalErr := json.Marshal(localMigration.Info{Config: &backupConfig.Config{Volume: &api.StorageVolume{StorageVolumePut: api.StorageVolumePut{Config: sourceConfig}}}})
				require.NoError(t, marshalErr)
				conn := &blockFormatIndexConnection{Reader: bytes.NewReader(header)}
				args := localMigration.VolumeTargetArgs{
					AllowDependentVolumes: true,
					Name:                  "vol",
					ContentType:           "block",
					Refresh:               true,
					IndexHeaderVersion:    1,
					MigrationType:         localMigration.Type{FSType: migration.MigrationFSType_BLOCK_AND_RSYNC},
				}

				if vm {
					err = b.CreateInstanceFromMigration(&migrationTestInstance{}, conn, args, nil)
				} else {
					err = b.CreateCustomVolumeFromMigration(api.ProjectDefaultName, conn, args, nil)
				}
			} else {
				addBlockFormatTestVolume(t, b, "dst", volType, db.StoragePoolVolumeContentTypeBlock, map[string]string{"block.type": "raw"})
				if vm {
					b.state.OS.MockMode = false
					err = b.RefreshInstance(&blockFormatTestInstance{name: "dst", path: t.TempDir()}, &blockFormatTestInstance{name: "vol", path: t.TempDir()}, nil, false, nil)
				} else {
					err = b.RefreshCustomVolume(api.ProjectDefaultName, "", "dst", "", nil, b.Name(), "vol", false, false, nil)
				}
			}

			require.ErrorIs(t, err, errFormatRecorded)
			require.Len(t, d.recorded, 1)
			require.Equal(t, "true", d.recorded[0].Config()[testFormatCheckKey])
			require.Equal(t, "true", d.database[0][testFormatCheckKey])
			vol, err := VolumeDBGet(b, api.ProjectDefaultName, targetName, driverType)
			require.NoError(t, err)
			if vm {
				// The clean-up of a failed instance refresh mounts the volume, which already runs the check.
				require.Equal(t, 1, d.repaired)
				require.Empty(t, vol.Config[testFormatCheckKey])
			} else {
				require.Zero(t, d.repaired)
				require.Equal(t, "true", vol.Config[testFormatCheckKey])
			}
		})
	}
}

// TestBlockFormatPatchMarksOnlyEligibleVolumes checks that the upgrade patch marks the VM and custom block volumes of an lvmcluster pool, and nothing else.
func TestBlockFormatPatchMarksOnlyEligibleVolumes(t *testing.T) {
	b, d := newBlockFormatTestBackend(t, db.StoragePoolVolumeTypeCustom, map[string]string{})
	addBlockFormatTestVolume(t, b, "vm", db.StoragePoolVolumeTypeVM, db.StoragePoolVolumeContentTypeBlock, map[string]string{"block.type": "qcow2"})
	addBlockFormatTestVolume(t, b, "filesystem", db.StoragePoolVolumeTypeCustom, db.StoragePoolVolumeContentTypeFS, map[string]string{})
	addBlockFormatTestVolume(t, b, "image", db.StoragePoolVolumeTypeImage, db.StoragePoolVolumeContentTypeBlock, map[string]string{})
	addBlockFormatTestSnapshot(t, b, "vol/snap", map[string]string{})
	for range 2 {
		require.NoError(t, b.ApplyPatch("fincus_storage_lvmcluster_block_format_check"))
	}

	for _, tc := range []struct {
		name   string
		kind   drivers.VolumeType
		marked bool
	}{
		{name: "vol", kind: drivers.VolumeTypeCustom, marked: true},
		{name: "vm", kind: drivers.VolumeTypeVM, marked: true},
		{name: "filesystem", kind: drivers.VolumeTypeCustom},
		{name: "image", kind: drivers.VolumeTypeImage},
		{name: "vol/snap", kind: drivers.VolumeTypeCustom},
	} {
		vol, err := VolumeDBGet(b, api.ProjectDefaultName, tc.name, tc.kind)
		require.NoError(t, err)
		require.Equal(t, tc.marked, vol.Config[testFormatCheckKey] == "true", tc.name)
	}

	require.Empty(t, d.recorded)
	require.Zero(t, d.repaired)
	require.Zero(t, d.mounted)
}

// TestCustomVolumeRejectsCallerFormatCheckMarker checks that a caller cannot set the server-owned block format
// check: a create refuses it, and a copy, whose request clients fill from the source's config, ignores it.
func TestCustomVolumeRejectsCallerFormatCheckMarker(t *testing.T) {
	for _, copyVolume := range []bool{false, true} {
		b, d := newBlockFormatTestBackend(t, db.StoragePoolVolumeTypeCustom, map[string]string{"block.type": "raw"})
		config := map[string]string{"block.type": "raw", testFormatCheckKey: "true"}

		if !copyVolume {
			err := b.CreateCustomVolume(api.ProjectDefaultName, "dst", "", config, drivers.ContentTypeBlock, nil)
			require.ErrorContains(t, err, "managed by the server")
			require.Empty(t, d.recorded)
			continue
		}

		err := b.CreateCustomVolumeFromCopy(api.ProjectDefaultName, "", "dst", "", config, b.Name(), "vol", false, nil)
		require.ErrorIs(t, err, errFormatRecorded)
		require.Len(t, d.recorded, 1)
		require.Empty(t, d.recorded[0].Config()[testFormatCheckKey])
		require.Empty(t, d.database[0][testFormatCheckKey])
		require.Equal(t, "true", config[testFormatCheckKey])
	}
}

// TestCustomRefreshKeepsStoredBlockType checks that a same-pool custom refresh with a caller-supplied config hands
// the driver the target's stored block.type.
func TestCustomRefreshKeepsStoredBlockType(t *testing.T) {
	b, d := newBlockFormatTestBackend(t, db.StoragePoolVolumeTypeCustom, map[string]string{"block.type": drivers.BlockVolumeTypeQcow2})
	addBlockFormatTestVolume(t, b, "dst", db.StoragePoolVolumeTypeCustom, db.StoragePoolVolumeContentTypeBlock, map[string]string{"block.type": drivers.BlockVolumeTypeQcow2})
	err := b.RefreshCustomVolume(api.ProjectDefaultName, "", "dst", "", map[string]string{"user.test": "kept"}, b.Name(), "vol", false, false, nil)
	require.ErrorIs(t, err, errFormatRecorded)
	require.Len(t, d.recorded, 1)
	require.Equal(t, drivers.BlockVolumeTypeQcow2, d.recorded[0].Config()["block.type"])
}

// TestCustomCopyKeepsSourceBlockType checks that a same-pool custom copy, which copies the bytes as they are, keeps
// the source's block.type when the caller's config doesn't set one.
func TestCustomCopyKeepsSourceBlockType(t *testing.T) {
	for _, format := range []string{drivers.BlockVolumeTypeRaw, drivers.BlockVolumeTypeQcow2} {
		t.Run(format, func(t *testing.T) {
			b, d := newBlockFormatTestBackend(t, db.StoragePoolVolumeTypeCustom, map[string]string{"block.type": format})
			err := b.CreateCustomVolumeFromCopy(api.ProjectDefaultName, "", "dst", "", map[string]string{"user.test": "kept"}, b.Name(), "vol", false, nil)
			require.ErrorIs(t, err, errFormatRecorded)
			require.Len(t, d.recorded, 1)
			require.Equal(t, format, d.recorded[0].Config()["block.type"])
			require.Equal(t, format, d.database[0]["block.type"])
		})
	}
}

// TestCustomRefreshRefusesQcow2OntoRaw checks that a same-pool custom refresh of qcow2 data onto a raw volume is
// refused before anything is copied.
func TestCustomRefreshRefusesQcow2OntoRaw(t *testing.T) {
	b, d := newBlockFormatTestBackend(t, db.StoragePoolVolumeTypeCustom, map[string]string{"block.type": drivers.BlockVolumeTypeQcow2})
	addBlockFormatTestVolume(t, b, "dst", db.StoragePoolVolumeTypeCustom, db.StoragePoolVolumeContentTypeBlock, map[string]string{"block.type": drivers.BlockVolumeTypeRaw})
	err := b.RefreshCustomVolume(api.ProjectDefaultName, "", "dst", "", nil, b.Name(), "vol", false, false, nil)
	require.ErrorContains(t, err, "different block.type")
	require.Empty(t, d.recorded)
}

// TestBlockFormatPatchSkipsOtherDrivers checks that the upgrade patch leaves the volumes of other drivers alone.
func TestBlockFormatPatchSkipsOtherDrivers(t *testing.T) {
	b, d := newBlockFormatTestBackend(t, db.StoragePoolVolumeTypeCustom, map[string]string{})
	d.name = "lvm"
	require.NoError(t, b.ApplyPatch("fincus_storage_lvmcluster_block_format_check"))
	vol, err := VolumeDBGet(b, api.ProjectDefaultName, "vol", drivers.VolumeTypeCustom)
	require.NoError(t, err)
	require.Empty(t, vol.Config[testFormatCheckKey])
}

// TestCustomMigrationTakesFormatCheckFromSource checks that a new custom volume received by migration gets the
// block format check from the source's own config, never from the request.
func TestCustomMigrationTakesFormatCheckFromSource(t *testing.T) {
	for _, sourceMarked := range []bool{false, true} {
		name := "unmarked_source"
		if sourceMarked {
			name = "marked_source"
		}

		t.Run(name, func(t *testing.T) {
			b, d := newBlockFormatTestBackend(t, db.StoragePoolVolumeTypeCustom, map[string]string{"block.type": "raw"})
			sourceConfig := map[string]string{"block.type": "raw"}
			if sourceMarked {
				sourceConfig[testFormatCheckKey] = "true"
			}

			header, err := json.Marshal(localMigration.Info{Config: &backupConfig.Config{Volume: &api.StorageVolume{StorageVolumePut: api.StorageVolumePut{Config: sourceConfig}}}})
			require.NoError(t, err)

			err = b.CreateCustomVolumeFromMigration(api.ProjectDefaultName, &blockFormatIndexConnection{Reader: bytes.NewReader(header)}, localMigration.VolumeTargetArgs{
				AllowDependentVolumes: true,
				Name:                  "new",
				Config:                map[string]string{"block.type": "raw", testFormatCheckKey: "true"},
				ContentType:           "block",
				IndexHeaderVersion:    1,
				MigrationType:         localMigration.Type{FSType: migration.MigrationFSType_BLOCK_AND_RSYNC},
			}, nil)
			require.ErrorIs(t, err, errFormatRecorded)
			require.Len(t, d.recorded, 1)
			require.Equal(t, sourceMarked, d.recorded[0].Config()[testFormatCheckKey] == "true")
			require.Equal(t, sourceMarked, d.database[0][testFormatCheckKey] == "true")
		})
	}
}
