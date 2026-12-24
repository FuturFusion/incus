//go:build linux && cgo && !agent

package storage

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/migration"
	backupConfig "github.com/lxc/incus/v7/internal/server/backup/config"
	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	localMigration "github.com/lxc/incus/v7/internal/server/migration"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/project"
	"github.com/lxc/incus/v7/internal/server/state"
	"github.com/lxc/incus/v7/internal/server/storage/drivers"
	"github.com/lxc/incus/v7/shared/api"
)

var (
	errIssue471ParentMount = errors.New("Parent volume mounted")
	errIssue471RawSend     = errors.New("Raw sender called")
)

// issue471BackingDriver is a real dir driver whose snapshots have qcow2 backing paths, as on lvmcluster.
type issue471BackingDriver struct {
	drivers.Driver
}

// GetVolumeDiskPath returns the disk file without symlinks, as MountWithSnapshotsTask compares it with the backing path.
func (d *issue471BackingDriver) GetVolumeDiskPath(vol drivers.Volume) (string, error) {
	path, err := d.Driver.GetVolumeDiskPath(vol)
	if err != nil {
		return "", err
	}

	return filepath.EvalSymlinks(path)
}

// GetQcow2BackingFilePath returns the volume's own disk file.
func (d *issue471BackingDriver) GetQcow2BackingFilePath(vol drivers.Volume) (string, error) {
	return d.GetVolumeDiskPath(vol)
}

// issue471SnapshotDriver serves one snapshot layer file and records the format each snapshot is mounted in.
type issue471SnapshotDriver struct {
	drivers.Driver

	path         string
	active       bool
	qcow2Mounted bool
	mounted      []string
	unmounted    []string
	rawSends     int
}

// GetVolumeDiskSize makes callers mount the snapshot, as on lvm.
func (d *issue471SnapshotDriver) GetVolumeDiskSize(vol drivers.Volume) (int64, error) {
	return -1, drivers.ErrNotSupported
}

// MountVolumeSnapshot records the snapshot's format, a qcow2 mount activates the layer itself.
func (d *issue471SnapshotDriver) MountVolumeSnapshot(vol drivers.Volume, op *operations.Operation) error {
	d.mounted = append(d.mounted, vol.Config()["block.type"])
	if drivers.IsQcow2Block(vol) {
		d.qcow2Mounted = true
	}

	return nil
}

// UnmountVolumeSnapshot records the snapshot's format.
func (d *issue471SnapshotDriver) UnmountVolumeSnapshot(vol drivers.Volume, op *operations.Operation) (bool, error) {
	d.unmounted = append(d.unmounted, vol.Config()["block.type"])
	return true, nil
}

// GetVolumeDiskPath returns the layer file once it is active, from the mount state as callers may pass no config.
func (d *issue471SnapshotDriver) GetVolumeDiskPath(vol drivers.Volume) (string, error) {
	if !d.active && !d.qcow2Mounted {
		return "", os.ErrNotExist
	}

	return d.path, nil
}

// MountVolume stops a qcow2 send where it mounts the parent with its snapshots.
func (d *issue471SnapshotDriver) MountVolume(vol drivers.Volume, op *operations.Operation) error {
	return errIssue471ParentMount
}

// MigrateVolume counts the raw sends.
func (d *issue471SnapshotDriver) MigrateVolume(vol drivers.Volume, conn io.ReadWriteCloser, args *localMigration.VolumeSourceArgs, op *operations.Operation) error {
	d.rawSends++
	return errIssue471RawSend
}

// issue471ContainerInstance supplies a container using the existing instance fixture.
type issue471ContainerInstance struct {
	*blockFormatTestInstance
}

// Type returns the container type.
func (i *issue471ContainerInstance) Type() instancetype.Type {
	return instancetype.Container
}

// issue471Image writes data as a qcow2 image at path, on top of backing when one is given.
func issue471Image(t *testing.T, path string, data []byte, backing string) {
	t.Helper()

	_, err := exec.LookPath("qemu-img")
	if err != nil {
		t.Skip("qemu-img is needed")
	}

	raw := filepath.Join(t.TempDir(), "data.raw")
	err = os.WriteFile(raw, data, 0o600)
	require.NoError(t, err)

	err = os.MkdirAll(filepath.Dir(path), 0o700)
	require.NoError(t, err)

	args := []string{"convert", "-f", "raw", "-O", "qcow2"}
	if backing != "" {
		args = append(args, "-B", backing, "-F", "qcow2")
	}

	out, err := exec.Command("qemu-img", append(args, raw, path)...).CombinedOutput()
	require.NoErrorf(t, err, "qemu-img failed: %s", out)
}

// issue471Pad grows the file at path past its qcow2 content, as a logical volume holding it is, and returns its size.
func issue471Pad(t *testing.T, path string) int64 {
	t.Helper()

	info, err := os.Stat(path)
	require.NoError(t, err)

	err = os.Truncate(path, info.Size()+1024*1024)
	require.NoError(t, err)

	return info.Size() + 1024*1024
}

// issue471AddSnapshot adds a volume snapshot record of the given type to the pool.
func issue471AddSnapshot(t *testing.T, poolID int64, s *state.State, name string, volType int, config map[string]string, created time.Time) {
	t.Helper()

	err := s.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		_, err := tx.CreateStorageVolumeSnapshot(ctx, api.ProjectDefaultName, name, "", volType, poolID, config, created, time.Time{})
		return err
	})
	require.NoError(t, err)
}

// TestIssue471CustomSnapshotMigrationGuestData checks that a custom snapshot recorded without block.type is sent as the guest data of its qcow2 chain.
func TestIssue471CustomSnapshotMigrationGuestData(t *testing.T) {
	if os.Geteuid() != 0 {
		t.Skip("Mounting snapshots and NBD need root")
	}

	const size = 4 * 1024 * 1024
	older := bytes.Repeat([]byte{'A'}, size)
	selected := slices.Clone(older)
	copy(selected[size/4:size/2], bytes.Repeat([]byte{'B'}, size/4))
	head := slices.Clone(older)
	copy(head[size/4:size/2], bytes.Repeat([]byte{'C'}, size/4))

	tests := []struct {
		name       string
		snapConfig map[string]string
		refresh    bool
	}{
		{name: "keyless", snapConfig: map[string]string{}},
		{name: "keyless_refresh", snapConfig: map[string]string{}, refresh: true},
		{name: "keyed", snapConfig: map[string]string{"block.type": drivers.BlockVolumeTypeQcow2}},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f := newImportTestFixture(t)

			loaded, err := LoadByName(f.s, "datapool")
			require.NoError(t, err)

			dataPool, ok := loaded.(*backend)
			require.True(t, ok)

			src := &backend{driver: &issue471BackingDriver{Driver: dataPool.driver}, id: dataPool.id, db: dataPool.db, name: dataPool.name, state: dataPool.state, logger: dataPool.logger, nodes: dataPool.nodes}

			loaded, err = LoadByName(f.s, "otherpool")
			require.NoError(t, err)

			dst, ok := loaded.(*backend)
			require.True(t, ok)

			// A qcow2 volume with a keyed older snapshot and the selected snapshot.
			created := time.Unix(1700000000, 0).UTC()
			err = f.s.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
				_, err := tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, "vol", "", db.StoragePoolVolumeTypeCustom, src.id, map[string]string{"block.type": drivers.BlockVolumeTypeQcow2}, db.StoragePoolVolumeContentTypeBlock, created)
				return err
			})
			require.NoError(t, err)

			issue471AddSnapshot(t, src.id, f.s, "vol/snap0", db.StoragePoolVolumeTypeCustom, map[string]string{"block.type": drivers.BlockVolumeTypeQcow2}, created.Add(time.Second))
			issue471AddSnapshot(t, src.id, f.s, "vol/snap1", db.StoragePoolVolumeTypeCustom, tc.snapConfig, created.Add(2*time.Second))

			olderPath := importTestDiskPath("datapool", "vol/snap0")
			selectedPath := importTestDiskPath("datapool", "vol/snap1")
			headPath := importTestDiskPath("datapool", "vol")
			issue471Image(t, olderPath, older, "")
			issue471Image(t, selectedPath, selected, olderPath)
			issue471Image(t, headPath, head, selectedPath)
			issue471Pad(t, selectedPath)

			sources := map[string][]byte{}
			for _, path := range []string{olderPath, selectedPath, headPath} {
				sources[path], err = os.ReadFile(path)
				require.NoError(t, err)
			}

			if tc.refresh {
				err = f.s.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
					_, err := tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, "copy", "", db.StoragePoolVolumeTypeCustom, dst.id, map[string]string{}, db.StoragePoolVolumeContentTypeBlock, created)
					return err
				})
				require.NoError(t, err)

				copyPath := importTestDiskPath("otherpool", "copy")
				err = os.MkdirAll(filepath.Dir(copyPath), 0o700)
				require.NoError(t, err)

				err = os.WriteFile(copyPath, bytes.Repeat([]byte{'O'}, size), 0o600)
				require.NoError(t, err)
			}

			// The sequence of a cross-pool copy of the snapshot.
			srcConfig, err := src.GenerateCustomVolumeBackupConfig(api.ProjectDefaultName, "vol/snap1", false, nil)
			require.NoError(t, err)

			srcVol := src.GetVolume(drivers.VolumeTypeCustom, drivers.ContentTypeBlock, project.StorageVolume(api.ProjectDefaultName, "vol/snap1"), srcConfig.Volume.Config)

			var volSize int64
			err = srcVol.MountTask(func(_ string, _ *operations.Operation) error {
				diskPath, err := src.driver.GetVolumeDiskPath(srcVol)
				if err != nil {
					return err
				}

				volSize, err = drivers.VolumeBlockSizeBytes(srcVol, diskPath)
				return err
			}, nil)
			require.NoError(t, err)

			migrationType := localMigration.Type{FSType: migration.MigrationFSType_BLOCK_AND_RSYNC}
			sendErr, receiveErr := migrationCleanupRunPipe(t, func(conn io.ReadWriteCloser) error {
				return src.MigrateCustomVolume(api.ProjectDefaultName, conn, &localMigration.VolumeSourceArgs{
					IndexHeaderVersion: localMigration.IndexHeaderVersion,
					Name:               "vol/snap1",
					MigrationType:      migrationType,
					TrackProgress:      true,
					ContentType:        string(drivers.ContentTypeBlock),
					Info:               &localMigration.Info{Config: srcConfig},
					VolumeOnly:         true,
					StorageMove:        true,
				}, &operations.Operation{})
			}, func(conn io.ReadWriteCloser) error {
				return dst.CreateCustomVolumeFromMigration(api.ProjectDefaultName, conn, localMigration.VolumeTargetArgs{
					AllowDependentVolumes: true,
					IndexHeaderVersion:    localMigration.IndexHeaderVersion,
					Name:                  "copy",
					Config:                srcConfig.Volume.Config,
					MigrationType:         migrationType,
					ContentType:           string(drivers.ContentTypeBlock),
					VolumeSize:            volSize,
					VolumeOnly:            true,
					Refresh:               tc.refresh,
					StoragePool:           src.Name(),
				}, &operations.Operation{})
			})
			require.NoError(t, sendErr)
			require.NoError(t, receiveErr)

			got, err := os.ReadFile(importTestDiskPath("otherpool", "copy"))
			require.NoError(t, err)
			require.Truef(t, bytes.Equal(selected, got), "Copy holds %d bytes starting %q, want the snapshot's %d bytes of guest data", len(got), got[:min(len(got), 8)], len(selected))
			require.Equal(t, int64(size), volSize)

			for path, data := range sources {
				current, err := os.ReadFile(path)
				require.NoError(t, err)
				require.Truef(t, bytes.Equal(data, current), "Source file %q changed", path)
			}

			dbVol, err := VolumeDBGet(src, api.ProjectDefaultName, "vol/snap1", drivers.VolumeTypeCustom)
			require.NoError(t, err)
			require.EqualValues(t, tc.snapConfig, dbVol.Config)
		})
	}
}

// TestGenerateCustomVolumeBackupConfigResolvesKeylessSnapshot checks that a block snapshot source recorded without block.type gets its parent's.
func TestGenerateCustomVolumeBackupConfigResolvesKeylessSnapshot(t *testing.T) {
	b, _ := newBlockFormatTestBackend(t, db.StoragePoolVolumeTypeCustom, map[string]string{"block.type": drivers.BlockVolumeTypeQcow2})
	addBlockFormatTestSnapshot(t, b, "vol/keyless", map[string]string{"user.note": "kept"})
	addBlockFormatTestSnapshot(t, b, "vol/raw", map[string]string{"block.type": drivers.BlockVolumeTypeRaw})
	addBlockFormatTestSnapshot(t, b, "vol/qcow2", map[string]string{"block.type": drivers.BlockVolumeTypeQcow2})
	addBlockFormatTestVolume(t, b, "plain", db.StoragePoolVolumeTypeCustom, db.StoragePoolVolumeContentTypeBlock, map[string]string{})
	addBlockFormatTestSnapshot(t, b, "plain/keyless", map[string]string{})
	addBlockFormatTestVolume(t, b, "fs", db.StoragePoolVolumeTypeCustom, db.StoragePoolVolumeContentTypeFS, map[string]string{"block.type": drivers.BlockVolumeTypeQcow2})
	addBlockFormatTestSnapshot(t, b, "fs/keyless", map[string]string{})

	tests := []struct {
		name string
		want map[string]string
	}{
		{name: "vol/keyless", want: map[string]string{"block.type": drivers.BlockVolumeTypeQcow2, "user.note": "kept"}},
		{name: "vol/raw", want: map[string]string{"block.type": drivers.BlockVolumeTypeRaw}},
		{name: "vol/qcow2", want: map[string]string{"block.type": drivers.BlockVolumeTypeQcow2}},
		{name: "vol", want: map[string]string{"block.type": drivers.BlockVolumeTypeQcow2}},
		{name: "plain/keyless", want: map[string]string{}},
		{name: "fs/keyless", want: map[string]string{}},
	}

	for _, tc := range tests {
		config, err := b.GenerateCustomVolumeBackupConfig(api.ProjectDefaultName, tc.name, false, nil)
		require.NoError(t, err)
		require.EqualValuesf(t, tc.want, config.Volume.Config, "Config of %q", tc.name)
	}

	// The snapshots of a volume and the stored record keep their own config.
	config, err := b.GenerateCustomVolumeBackupConfig(api.ProjectDefaultName, "vol", true, nil)
	require.NoError(t, err)
	require.Len(t, config.VolumeSnapshots, 3)
	found := false
	for _, snap := range config.VolumeSnapshots {
		if snap.Name == "keyless" {
			found = true
			require.EqualValues(t, map[string]string{"user.note": "kept"}, snap.Config)
		}
	}

	require.True(t, found)

	dbVol, err := VolumeDBGet(b, api.ProjectDefaultName, "vol/keyless", drivers.VolumeTypeCustom)
	require.NoError(t, err)
	require.EqualValues(t, map[string]string{"user.note": "kept"}, dbVol.Config)
}

// TestIssue471VMSourceReadsUseParentFormat checks that a VM snapshot recorded without block.type is described, mounted, sized and sent as qcow2.
func TestIssue471VMSourceReadsUseParentFormat(t *testing.T) {
	previousLoad := instance.Load
	instance.Load = func(s *state.State, args db.InstanceArgs, p api.Project) (instance.Instance, error) {
		return &blockFormatTestInstance{name: args.Name, path: t.TempDir()}, nil
	}

	t.Cleanup(func() { instance.Load = previousLoad })

	const size = 4 * 1024 * 1024

	tests := []struct {
		name       string
		parent     map[string]string
		snapConfig map[string]string
		qcow2      bool
	}{
		{name: "keyless", parent: map[string]string{"block.type": drivers.BlockVolumeTypeQcow2}, snapConfig: map[string]string{}, qcow2: true},
		{name: "keyed", parent: map[string]string{"block.type": drivers.BlockVolumeTypeQcow2}, snapConfig: map[string]string{"block.type": drivers.BlockVolumeTypeQcow2}, qcow2: true},
		{name: "keyless_raw_parent", parent: map[string]string{"block.type": drivers.BlockVolumeTypeRaw}, snapConfig: map[string]string{}},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			b, _ := newBlockFormatTestBackend(t, db.StoragePoolVolumeTypeVM, tc.parent)
			issue471AddSnapshot(t, b.id, b.state, "vol/snap0", db.StoragePoolVolumeTypeVM, tc.snapConfig, time.Unix(1700000001, 0).UTC())

			path := filepath.Join(t.TempDir(), "snap0.img")
			issue471Image(t, path, make([]byte, size), "")
			physical := issue471Pad(t, path)

			inst := &blockFormatTestInstance{name: "vol/snap0", path: t.TempDir()}
			base := b.driver
			newDriver := func(active bool) *issue471SnapshotDriver {
				d := &issue471SnapshotDriver{Driver: base, path: path, active: active}
				b.driver = d
				return d
			}

			config, err := b.GenerateInstanceBackupConfig(inst, false, false, nil)
			require.NoError(t, err)
			require.Equal(t, tc.qcow2, config.Volume.Config["block.type"] == drivers.BlockVolumeTypeQcow2)

			d := newDriver(false)
			_, err = b.MountInstanceSnapshot(inst, nil)
			if tc.qcow2 {
				require.NoError(t, err)
			}

			err = b.UnmountInstanceSnapshot(inst, nil)
			require.NoError(t, err)
			require.Len(t, d.mounted, 1)
			require.Equal(t, tc.qcow2, d.mounted[0] == drivers.BlockVolumeTypeQcow2)
			require.Equal(t, d.mounted, d.unmounted)

			newDriver(true)
			got, err := InstanceDiskBlockSize(b, inst, nil)
			require.NoError(t, err)
			if tc.qcow2 {
				require.Equal(t, int64(size), got)
			} else {
				require.Equal(t, physical, got)
			}

			d = newDriver(true)
			err = b.MigrateInstance(inst, nil, &localMigration.VolumeSourceArgs{
				MigrationType: localMigration.Type{FSType: migration.MigrationFSType_BLOCK_AND_RSYNC},
				VolumeOnly:    true,
				Info:          &localMigration.Info{Config: &backupConfig.Config{Volume: &api.StorageVolume{StorageVolumePut: api.StorageVolumePut{Config: map[string]string{}}}}},
			}, &operations.Operation{})
			if tc.qcow2 {
				require.ErrorIs(t, err, errIssue471ParentMount)
				require.Zero(t, d.rawSends)
			} else {
				require.ErrorIs(t, err, errIssue471RawSend)
			}
		})
	}

	controls := []struct {
		name        string
		head        bool
		container   bool
		clusterMove bool
	}{
		{name: "head", head: true},
		{name: "container", container: true},
		{name: "remote_cluster_move", clusterMove: true},
	}

	for _, tc := range controls {
		t.Run(tc.name, func(t *testing.T) {
			parent := map[string]string{"block.type": drivers.BlockVolumeTypeQcow2}
			b, _ := newBlockFormatTestBackend(t, db.StoragePoolVolumeTypeVM, parent)
			source := &blockFormatTestInstance{name: "vol/snap0", path: t.TempDir()}
			volType := db.StoragePoolVolumeTypeVM

			var inst instance.Instance = source

			if tc.head {
				source.name = "vol"
			}

			if tc.container {
				volType = db.StoragePoolVolumeTypeContainer
				addBlockFormatTestVolume(t, b, "vol", volType, db.StoragePoolVolumeContentTypeFS, parent)
				inst = &issue471ContainerInstance{blockFormatTestInstance: source}
			}

			if !tc.head {
				issue471AddSnapshot(t, b.id, b.state, source.name, volType, map[string]string{}, time.Unix(1700000001, 0).UTC())
			}

			if !tc.clusterMove {
				config, err := b.GenerateInstanceBackupConfig(inst, false, false, nil)
				require.NoError(t, err)

				if tc.head {
					require.EqualValues(t, parent, config.Volume.Config)
					return
				}

				require.Empty(t, config.Volume.Config)
			}

			d := &issue471SnapshotDriver{Driver: b.driver, active: true}
			if tc.clusterMove {
				d.Driver = &migrationDispatchDriver{Driver: b.driver, remote: true}
			}

			b.driver = d
			migrationType := localMigration.Type{FSType: migration.MigrationFSType_BLOCK_AND_RSYNC}

			if tc.container {
				_, err := b.MountInstanceSnapshot(inst, nil)
				require.NoError(t, err)

				err = b.UnmountInstanceSnapshot(inst, nil)
				require.NoError(t, err)
				require.Equal(t, []string{""}, d.mounted)
				require.Equal(t, d.mounted, d.unmounted)
				migrationType.FSType = migration.MigrationFSType_RSYNC
			}

			err := b.MigrateInstance(inst, nil, &localMigration.VolumeSourceArgs{
				MigrationType: migrationType,
				VolumeOnly:    true,
				ClusterMove:   tc.clusterMove,
				Info:          &localMigration.Info{Config: &backupConfig.Config{Volume: &api.StorageVolume{StorageVolumePut: api.StorageVolumePut{Config: map[string]string{}}}}},
			}, &operations.Operation{})
			require.ErrorIs(t, err, errIssue471RawSend)
			require.Equal(t, 1, d.rawSends)
		})
	}
}
