//go:build linux && cgo && !agent

package storage

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/migration"
	backupConfig "github.com/lxc/incus/v7/internal/server/backup/config"
	"github.com/lxc/incus/v7/internal/server/db"
	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	localMigration "github.com/lxc/incus/v7/internal/server/migration"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/project"
	"github.com/lxc/incus/v7/internal/server/response"
	"github.com/lxc/incus/v7/internal/server/storage/drivers"
	"github.com/lxc/incus/v7/internal/server/storage/memorypipe"
	"github.com/lxc/incus/v7/shared/api"
)

var errMigrationCleanupRootReceive = errors.New("injected root receive failure")

// migrationCleanupRootDriver controls root receives while retaining real storage deletion.
type migrationCleanupRootDriver struct {
	drivers.Driver

	receiveErr   error
	data         []byte
	receiveCalls int
	deleteCalls  int
}

// CreateVolumeFromMigration records the receive and writes a root image unless an error is injected.
func (d *migrationCleanupRootDriver) CreateVolumeFromMigration(vol drivers.Volume, _ io.ReadWriteCloser, _ localMigration.VolumeTargetArgs, _ *drivers.VolumeFiller, _ *operations.Operation) error {
	d.receiveCalls++
	if d.receiveErr != nil {
		return d.receiveErr
	}

	err := os.MkdirAll(vol.MountPath(), 0o700)
	if err != nil {
		return err
	}

	path, err := d.GetVolumeDiskPath(vol)
	if err != nil {
		return err
	}

	return os.WriteFile(path, d.data, 0o600)
}

// DeleteVolume records root deletion and delegates it to the real driver.
func (d *migrationCleanupRootDriver) DeleteVolume(vol drivers.Volume, op *operations.Operation) error {
	d.deleteCalls++
	return d.Driver.DeleteVolume(vol, op)
}

// migrationCleanupInstance supplies the instance properties used by the migration backend.
type migrationCleanupInstance struct {
	instance.Instance
}

// Name returns the fixture's instance name.
func (i *migrationCleanupInstance) Name() string {
	return "v2"
}

// ID returns a valid instance ID.
func (i *migrationCleanupInstance) ID() int {
	return 1
}

// Project returns the default project.
func (i *migrationCleanupInstance) Project() api.Project {
	return api.Project{Name: api.ProjectDefaultName}
}

// Type returns the VM instance type.
func (i *migrationCleanupInstance) Type() instancetype.Type {
	return instancetype.VM
}

// IsRunning reports the VM as stopped.
func (i *migrationCleanupInstance) IsRunning() bool {
	return false
}

// IsSnapshot reports that the fixture is a parent instance.
func (i *migrationCleanupInstance) IsSnapshot() bool {
	return false
}

// ExpandedDevices returns the root device on the fixture's root pool.
func (i *migrationCleanupInstance) ExpandedDevices() deviceConfig.Devices {
	return deviceConfig.Devices{"root": {"type": "disk", "path": "/", "pool": "rootpool"}}
}

// LocalDevices returns the fixture's local root device.
func (i *migrationCleanupInstance) LocalDevices() deviceConfig.Devices {
	return i.ExpandedDevices()
}

// Snapshots returns no instance snapshots.
func (i *migrationCleanupInstance) Snapshots() ([]instance.Instance, error) {
	return nil, nil
}

// CreationDate returns a fixed timestamp for root volume creation.
func (i *migrationCleanupInstance) CreationDate() time.Time {
	return time.Unix(1700000000, 0).UTC()
}

// migrationCleanupFixture combines real pools with a controlled root receiver.
type migrationCleanupFixture struct {
	*importTestFixture

	source     *backend
	target     *backend
	root       *backend
	rootDriver *migrationCleanupRootDriver
	inst       *migrationCleanupInstance
}

// newMigrationCleanupFixture prepares either an existing or an absent root volume.
func newMigrationCleanupFixture(t *testing.T, refresh bool) *migrationCleanupFixture {
	t.Helper()

	base := newImportTestFixture(t)
	pools := make(map[string]*backend, 3)
	for _, name := range []string{"datapool", "otherpool", "rootpool"} {
		loaded, err := LoadByName(base.s, name)
		require.NoError(t, err)

		poolBackend, ok := loaded.(*backend)
		require.True(t, ok)
		pools[name] = poolBackend
	}

	rootPool := pools["rootpool"]
	rootDriver := &migrationCleanupRootDriver{Driver: rootPool.driver, data: importTestData('R')}
	f := &migrationCleanupFixture{
		importTestFixture: base,
		source:            pools["datapool"],
		target:            pools["otherpool"],
		root: &backend{
			driver: rootDriver,
			id:     rootPool.id,
			db:     rootPool.db,
			name:   rootPool.name,
			state:  rootPool.state,
			logger: rootPool.logger,
			nodes:  rootPool.nodes,
		},
		rootDriver: rootDriver,
		inst:       &migrationCleanupInstance{},
	}

	if refresh {
		err := f.s.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
			_, err := tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, f.inst.Name(), "", db.StoragePoolVolumeTypeVM, f.root.id, map[string]string{}, db.StoragePoolVolumeContentTypeBlock, f.inst.CreationDate())
			return err
		})
		require.NoError(t, err)

		err = os.WriteFile(filepath.Join(f.rootMountPath(), "root.img"), importTestData('O'), 0o600)
		require.NoError(t, err)
	} else {
		err := os.Remove(f.rootMountPath())
		require.NoError(t, err)
	}

	return f
}

// migrationCleanupRunPipe joins both transfer endpoints and cancels blocked I/O on failure.
func migrationCleanupRunPipe(t *testing.T, send func(io.ReadWriteCloser) error, receive func(io.ReadWriteCloser) error) (error, error) {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	aEnd, bEnd := memorypipe.NewPipePair(ctx)
	sendResult := make(chan error, 1)
	receiveResult := make(chan error, 1)

	go func() {
		err := send(aEnd)
		if err != nil {
			cancel()
		}

		sendResult <- err
	}()

	go func() {
		err := receive(bEnd)
		if err != nil {
			cancel()
		}

		receiveResult <- err
	}()

	sendErr := <-sendResult
	receiveErr := <-receiveResult
	require.False(t, errors.Is(ctx.Err(), context.DeadlineExceeded), "Migration pipe deadline expired")
	return sendErr, receiveErr
}

// TestMigrationRefreshDependentVolumeCleanup checks ownership under both migration cleanup routes.
func TestMigrationRefreshDependentVolumeCleanup(t *testing.T) {
	for _, route := range []string{"later_dependent_failure", "root_receive_failure"} {
		t.Run(route, func(t *testing.T) {
			f := newMigrationCleanupFixture(t, true)
			f.createVolume(t, "datapool", "source-keep", importTestData('S'))
			f.createVolume(t, "datapool", "source-new", importTestData('N'))
			f.createVolume(t, "otherpool", "keep", importTestData('O'))
			ownerTestStoppedInstances(t)
			ownerTestAttach(t, f.s, f.inst.Name(), "otherpool", "keep")

			snapshotConfig := map[string]string{"size": strconv.Itoa(drivers.MinBlockBoundary)}
			err := f.s.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
				_, err := tx.CreateStorageVolumeSnapshot(ctx, api.ProjectDefaultName, "keep/s0", "", db.StoragePoolVolumeTypeCustom, f.target.id, map[string]string{"dependent": "true"}, f.inst.CreationDate(), time.Time{})
				if err != nil {
					return err
				}

				_, err = tx.CreateStorageVolumeSnapshot(ctx, api.ProjectDefaultName, "source-keep/s1", "", db.StoragePoolVolumeTypeCustom, f.source.id, snapshotConfig, f.inst.CreationDate(), time.Time{})
				return err
			})
			require.NoError(t, err)

			snapshotPath := importTestDiskPath("otherpool", "keep/s0")
			err = os.MkdirAll(filepath.Dir(snapshotPath), 0o700)
			require.NoError(t, err)

			err = os.WriteFile(snapshotPath, importTestData('K'), 0o600)
			require.NoError(t, err)

			snapshotPath = importTestDiskPath("datapool", "source-keep/s1")
			err = os.MkdirAll(filepath.Dir(snapshotPath), 0o700)
			require.NoError(t, err)

			err = os.WriteFile(snapshotPath, importTestData('T'), 0o600)
			require.NoError(t, err)

			snapshot := localMigration.VolumeSnapshotToProtobuf(&api.StorageVolumeSnapshot{
				Name:      "s1",
				Config:    snapshotConfig,
				CreatedAt: f.inst.CreationDate(),
			})

			migrationType := localMigration.Type{FSType: migration.MigrationFSType_BLOCK_AND_RSYNC}
			sourceArgs := &localMigration.VolumeSourceArgs{Refresh: true, Snapshots: []string{"s1"}}
			targetArgs := localMigration.VolumeTargetArgs{
				AllowDependentVolumes: true,
				IndexHeaderVersion:    localMigration.IndexHeaderVersion,
				Name:                  f.inst.Name(),
				MigrationType:         migrationType,
				Refresh:               true,
				Snapshots:             []*migration.Snapshot{snapshot},
				VolumeSize:            int64(drivers.MinBlockBoundary),
			}

			info := &localMigration.Info{Config: &backupConfig.Config{}}

			for _, names := range []struct {
				source      string
				destination string
			}{
				{source: "source-keep", destination: "keep"},
				{source: "source-new", destination: "new"},
			} {
				sourceVol := localMigration.DependentVolumeArgs{
					Name:          names.source,
					Pool:          "datapool",
					ContentType:   string(drivers.ContentTypeBlock),
					MigrationType: migrationType,
					VolumeSize:    int64(drivers.MinBlockBoundary),
				}

				if names.source == "source-keep" {
					sourceVol.Snapshots = []*migration.Snapshot{snapshot}
				}

				sourceArgs.DependentVolumes = append(sourceArgs.DependentVolumes, sourceVol)

				targetVol := sourceVol
				targetVol.Name = names.destination
				targetVol.Pool = "otherpool"
				targetArgs.DependentVolumes = append(targetArgs.DependentVolumes, targetVol)

				volumeInfo, err := f.source.GenerateCustomVolumeBackupConfig(api.ProjectDefaultName, names.source, true, nil)
				require.NoError(t, err)
				info.Config.DependentVolumes = append(info.Config.DependentVolumes, volumeInfo)
			}

			rootFailure := route == "root_receive_failure"
			if rootFailure {
				f.rootDriver.receiveErr = errMigrationCleanupRootReceive
			} else {
				targetArgs.DependentVolumes = append(targetArgs.DependentVolumes, localMigration.DependentVolumeArgs{
					Name: "bad",
					Pool: "otherpool",
				})
				info.Config.DependentVolumes = append(info.Config.DependentVolumes, nil)
			}

			var cleanup func()
			sendErr, receiveErr := migrationCleanupRunPipe(t, func(conn io.ReadWriteCloser) error {
				if rootFailure {
					_, err := f.source.migrationIndexHeaderSend(f.source.logger, localMigration.IndexHeaderVersion, conn, info)
					if err != nil {
						return err
					}
				}

				return f.source.migrateDependentVolumes(f.inst, conn, sourceArgs, &operations.Operation{})
			}, func(conn io.ReadWriteCloser) error {
				if rootFailure {
					return f.root.CreateInstanceFromMigration(f.inst, conn, targetArgs, &operations.Operation{})
				}

				var err error
				cleanup, err = f.root.createDependentVolumesFromMigration(f.inst, conn, targetArgs, info, &operations.Operation{})
				return err
			})
			if sendErr != nil {
				require.ErrorIs(t, sendErr, context.Canceled)
			}

			if rootFailure {
				require.ErrorIs(t, receiveErr, errMigrationCleanupRootReceive)
				require.Equal(t, 1, f.rootDriver.receiveCalls)
			} else {
				require.EqualError(t, receiveErr, "Bad dependent volume definition found in index header")
				require.Nil(t, cleanup)
			}

			f.requireVolumeData(t, "otherpool", "keep", importTestData('S'))
			f.requireVolumeData(t, "otherpool", "keep/s0", importTestData('K'))
			f.requireNoVolume(t, "otherpool", "new")
			require.False(t, f.volumeExists(t, "otherpool", "keep/s1"))

			_, err = os.Stat(filepath.Dir(importTestDiskPath("otherpool", "keep/s1")))
			require.ErrorIs(t, err, os.ErrNotExist)

			f.requireVolumeData(t, "datapool", "source-keep", importTestData('S'))
			f.requireVolumeData(t, "datapool", "source-keep/s1", importTestData('T'))
			f.requireVolumeData(t, "datapool", "source-new", importTestData('N'))
		})
	}
}

// TestCreateInstanceFromMigrationRefreshPreservesRoot checks that only newly created roots are deleted.
func TestCreateInstanceFromMigrationRefreshPreservesRoot(t *testing.T) {
	for _, tc := range []struct {
		name        string
		refresh     bool
		deleteCalls int
	}{
		{name: "refresh", refresh: true, deleteCalls: 0},
		{name: "create", refresh: false, deleteCalls: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newMigrationCleanupFixture(t, tc.refresh)
			if !tc.refresh {
				_, err := VolumeDBGet(f.root, api.ProjectDefaultName, f.inst.Name(), drivers.VolumeTypeVM)
				require.True(t, response.IsNotFoundError(err))

				vol := f.root.GetVolume(drivers.VolumeTypeVM, drivers.ContentTypeBlock, project.Instance(api.ProjectDefaultName, f.inst.Name()), nil)
				exists, err := f.rootDriver.HasVolume(vol)
				require.NoError(t, err)
				require.False(t, exists)
			}

			linkPath := InstancePath(instancetype.VM, api.ProjectDefaultName, f.inst.Name(), false)
			err := os.MkdirAll(linkPath, 0o700)
			require.NoError(t, err)

			err = os.WriteFile(filepath.Join(linkPath, "obstruction"), []byte("keep"), 0o600)
			require.NoError(t, err)

			err = f.root.CreateInstanceFromMigration(f.inst, nil, localMigration.VolumeTargetArgs{
				AllowDependentVolumes: true,
				MigrationType:         localMigration.Type{FSType: migration.MigrationFSType_BLOCK_AND_RSYNC},
				Refresh:               tc.refresh,
				VolumeOnly:            true,
				VolumeSize:            int64(drivers.MinBlockBoundary),
			}, &operations.Operation{})
			require.ErrorContains(t, err, "Failed to remove symlink")
			require.Equal(t, 1, f.rootDriver.receiveCalls)
			require.Equal(t, tc.deleteCalls, f.rootDriver.deleteCalls)

			if tc.refresh {
				_, err = VolumeDBGet(f.root, api.ProjectDefaultName, f.inst.Name(), drivers.VolumeTypeVM)
				require.NoError(t, err)

				data, err := os.ReadFile(filepath.Join(f.rootMountPath(), "root.img"))
				require.NoError(t, err)
				require.Truef(t, bytes.Equal(f.rootDriver.data, data), "Root volume holds bytes %v..., want the received ones", data[:min(len(data), 4)])
			}
		})
	}
}
