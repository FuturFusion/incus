//go:build linux && cgo && !agent

package storage

import (
	"context"
	"errors"
	"io"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"go.yaml.in/yaml/v4"

	"github.com/lxc/incus/v7/internal/server/auth"
	"github.com/lxc/incus/v7/internal/server/backup"
	backupConfig "github.com/lxc/incus/v7/internal/server/backup/config"
	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/internal/server/events"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/project"
	"github.com/lxc/incus/v7/internal/server/response"
	"github.com/lxc/incus/v7/internal/server/state"
	"github.com/lxc/incus/v7/internal/server/storage/drivers"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/logger"
	"github.com/lxc/incus/v7/shared/revert"
)

var (
	errIssue443Qcow2Kept = errors.New("Native importer got block.type=qcow2")
	errIssue443Validate  = errors.New("Validation sentinel")
	errIssue443Create    = errors.New("Create sentinel")
	errIssue443Import    = errors.New("Import sentinel")
)

// issue443Driver wraps the real dir driver to observe and steer what the backend asks of it.
type issue443Driver struct {
	drivers.Driver

	imported  []map[string]string
	created   []map[string]string
	validated []drivers.Volume
	validate  func(vol drivers.Volume, removeUnknownKeys bool) error
	fill      func(vol drivers.Volume) error
	create    error
	importErr error
}

// FillVolumeConfig runs the test's filler first, if any.
func (d *issue443Driver) FillVolumeConfig(vol drivers.Volume) error {
	if d.fill != nil {
		err := d.fill(vol)
		if err != nil {
			return err
		}
	}

	return d.Driver.FillVolumeConfig(vol)
}

// ValidateVolume uses the test's validator if set, else the real one.
func (d *issue443Driver) ValidateVolume(vol drivers.Volume, removeUnknownKeys bool) error {
	if d.validate != nil {
		d.validated = append(d.validated, vol)
		return d.validate(vol, removeUnknownKeys)
	}

	return d.Driver.ValidateVolume(vol, removeUnknownKeys)
}

// CreateVolume records the config and returns the test's sentinel if set.
func (d *issue443Driver) CreateVolume(vol drivers.Volume, filler *drivers.VolumeFiller, op *operations.Operation) error {
	d.created = append(d.created, maps.Clone(vol.Config()))
	if d.create != nil {
		return d.create
	}

	return d.Driver.CreateVolume(vol, filler, op)
}

// CreateVolumeFromBackup records the config and refuses a kept qcow2 format before the real dir importer runs.
func (d *issue443Driver) CreateVolumeFromBackup(vol drivers.Volume, srcBackup backup.Info, srcData io.ReadSeeker, basePrefix string, op *operations.Operation) (drivers.VolumePostHook, revert.Hook, error) {
	d.imported = append(d.imported, maps.Clone(vol.Config()))
	if d.importErr != nil {
		return nil, nil, d.importErr
	}

	if vol.Config()["block.type"] == drivers.BlockVolumeTypeQcow2 {
		return nil, nil, errIssue443Qcow2Kept
	}

	return d.Driver.CreateVolumeFromBackup(vol, srcBackup, srcData, basePrefix, op)
}

// issue443Fixture is a real dir pool "dirpool" with fake qemu-nbd, modprobe and rsync first on PATH.
type issue443Fixture struct {
	s      *state.State
	pool   Pool
	driver *issue443Driver
	nbdLog string
}

// issue443SetPath puts the fakes first on PATH: modprobe succeeds, qemu-nbd logs and fails, rsync copies.
func issue443SetPath(t *testing.T) string {
	t.Helper()

	bin := t.TempDir()
	nbdLog := filepath.Join(bin, "qemu-nbd.log")
	t.Setenv("ISSUE443_NBD_LOG", nbdLog)
	scripts := map[string]string{
		"modprobe": "#!/bin/sh\nexit 0\n",
		"qemu-nbd": "#!/bin/sh\necho \"$@\" >> \"$ISSUE443_NBD_LOG\"\necho 'Fake qemu-nbd refuses' >&2\nexit 1\n",
		"rsync":    "#!/bin/sh\nfor a; do src=\"$dst\"; dst=\"$a\"; done\nmkdir -p \"$dst\" && cp -a \"$src\". \"$dst\"/\n",
	}

	for name, script := range scripts {
		require.NoError(t, os.WriteFile(filepath.Join(bin, name), []byte(script), 0o755))
	}

	t.Setenv("PATH", bin+":"+os.Getenv("PATH"))

	return nbdLog
}

// newIssue443Fixture sets up the dir pool, loaded with its real driver wrapped by an issue443Driver.
func newIssue443Fixture(t *testing.T) *issue443Fixture {
	t.Helper()

	t.Setenv("INCUS_DIR", t.TempDir())
	nbdLog := issue443SetPath(t)

	s, cleanup := state.NewTestState(t)
	t.Cleanup(cleanup)
	s.Events = events.NewServer(false, false, nil)

	authorizer, err := auth.LoadAuthorizer(context.Background(), auth.DriverAllow, logger.Log, nil)
	require.NoError(t, err)
	s.Authorizer = authorizer

	previousRemoteDrivers := db.StorageRemoteDriverNames
	db.StorageRemoteDriverNames = func() []string { return nil }
	t.Cleanup(func() { db.StorageRemoteDriverNames = previousRemoteDrivers })

	err = s.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		_, err := tx.CreateStoragePool(ctx, "dirpool", "", "dir", nil)
		if err != nil {
			return err
		}

		return tx.StoragePoolCreated("dirpool")
	})
	require.NoError(t, err)

	s.OS.MockMode = false

	dirs := []string{filepath.Dir(InstancePath(instancetype.VM, api.ProjectDefaultName, "v1", false)), filepath.Dir(InstancePath(instancetype.VM, api.ProjectDefaultName, "v1", true))}
	for _, dir := range []string{"virtual-machines", "virtual-machines-snapshots", "custom", "custom-snapshots"} {
		dirs = append(dirs, filepath.Join(drivers.GetPoolMountPath("dirpool"), dir))
	}

	for _, dir := range dirs {
		require.NoError(t, os.MkdirAll(dir, 0o700))
	}

	pool, err := LoadByName(s, "dirpool")
	require.NoError(t, err)

	b, ok := pool.(*backend)
	require.True(t, ok)

	driver := &issue443Driver{Driver: b.driver}
	b.driver = driver

	return &issue443Fixture{s: s, pool: pool, driver: driver, nbdLog: nbdLog}
}

// nbdCalls returns what the fake qemu-nbd was called with.
func (f *issue443Fixture) nbdCalls(t *testing.T) string {
	t.Helper()

	data, err := os.ReadFile(f.nbdLog)
	if errors.Is(err, fs.ErrNotExist) {
		return ""
	}

	require.NoError(t, err)

	return string(data)
}

// issue443VMInfo returns the backup of VM v1 from an lvmcluster pool, with the given volume config and snapshots.
func issue443VMInfo(volConfig map[string]string, snapshots []string) backup.Info {
	optimized := false
	devices := map[string]map[string]string{"root": {"type": "disk", "path": "/", "pool": "dirpool"}}

	instSnapshots := make([]*api.InstanceSnapshot, 0, len(snapshots))
	for _, snap := range snapshots {
		instSnapshots = append(instSnapshots, &api.InstanceSnapshot{Name: snap, Devices: devices, ExpandedDevices: devices})
	}

	return backup.Info{
		Project:          api.ProjectDefaultName,
		Name:             "v1",
		Backend:          "lvmcluster",
		Pool:             "dirpool",
		Snapshots:        snapshots,
		OptimizedStorage: &optimized,
		OptimizedHeader:  &optimized,
		Type:             backup.TypeVM,
		Config: &backupConfig.Config{
			Container: &api.Instance{Name: "v1", Type: string(api.InstanceTypeVM), InstancePut: api.InstancePut{Devices: devices}, ExpandedDevices: devices},
			Snapshots: instSnapshots,
			Pool:      &api.StoragePool{Name: "sanpool", Driver: "lvmcluster"},
			Volume:    &api.StorageVolume{Name: "v1", Type: "virtual-machine", ContentType: "block", StorageVolumePut: api.StorageVolumePut{Config: volConfig}},
		},
	}
}

// issue443VMFiles returns the tarball files of a VM backup: config files per volume and the raw disks given.
func issue443VMFiles(t *testing.T, info backup.Info, disks map[string][]byte) map[string][]byte {
	t.Helper()

	yamlData, err := yaml.Dump(info.Config, yaml.WithV2Defaults())
	require.NoError(t, err)

	files := map[string][]byte{
		"backup/virtual-machine/backup.yaml": yamlData,
		"backup/virtual-machine/sentinel":    []byte("current"),
	}

	for _, snap := range info.Snapshots {
		files["backup/virtual-machine-snapshots/"+snap+"/sentinel"] = []byte(snap)
	}

	maps.Copy(files, disks)

	return files
}

// issue443QcowConfig returns the volume config of an lvmcluster qcow2 VM volume, with a user key.
func issue443QcowConfig() map[string]string {
	return map[string]string{"block.type": drivers.BlockVolumeTypeQcow2, "block.filesystem": "btrfs", "user.issue443": "kept"}
}

// issue443VMPath returns the volume path of VM v1 or of its snapshot.
func issue443VMPath(name string) string {
	return drivers.GetVolumeMountPath("dirpool", drivers.VolumeTypeVM, project.Instance(api.ProjectDefaultName, name))
}

// issue443CustomInfo returns the backup of custom block volume cv from an lvmcluster pool.
func issue443CustomInfo(volConfig map[string]string) backup.Info {
	optimized := false

	return backup.Info{
		Project:          api.ProjectDefaultName,
		Name:             "cv",
		Backend:          "lvmcluster",
		Pool:             "dirpool",
		OptimizedStorage: &optimized,
		OptimizedHeader:  &optimized,
		Type:             backup.TypeCustom,
		Config: &backupConfig.Config{
			Pool:   &api.StoragePool{Name: "sanpool", Driver: "lvmcluster"},
			Volume: &api.StorageVolume{Name: "cv", Type: "custom", ContentType: "block", StorageVolumePut: api.StorageVolumePut{Config: volConfig}},
		},
	}
}

// requireIssue443NoPath checks that nothing is left at the path.
func requireIssue443NoPath(t *testing.T, path string) {
	t.Helper()

	_, err := os.Lstat(path)
	require.Truef(t, errors.Is(err, fs.ErrNotExist), "%q was left behind (%v)", path, err)
}

// requireIssue443Data checks that the file holds data.
func requireIssue443Data(t *testing.T, path string, data []byte) {
	t.Helper()

	got, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Truef(t, string(got) == string(data), "%q holds %d bytes starting %v, want %d bytes of %v", path, len(got), got[:min(4, len(got))], len(data), data[:1])
}

// TestIssue443RestoreToDir checks that a qcow2 backup restores its raw content onto a dir pool.
func TestIssue443RestoreToDir(t *testing.T) {
	t.Run("instance_snapshot", func(t *testing.T) {
		f := newIssue443Fixture(t)
		info := issue443VMInfo(issue443QcowConfig(), []string{"s0"})
		files := issue443VMFiles(t, info, map[string][]byte{
			"backup/virtual-machine.img":              importTestData(1),
			"backup/virtual-machine-snapshots/s0.img": importTestData(2),
		})

		_, revertHook, err := f.pool.CreateInstanceFromBackup(info, importTestTarball(t, files), nil)
		require.NoError(t, err)
		require.Empty(t, f.nbdCalls(t))

		// The native importer got the backup's options without the qcow2 format.
		require.Len(t, f.driver.imported, 1)
		require.NotContains(t, f.driver.imported[0], "block.type")
		require.Equal(t, "btrfs", f.driver.imported[0]["block.filesystem"])
		require.Equal(t, "kept", f.driver.imported[0]["user.issue443"])

		requireIssue443Data(t, filepath.Join(issue443VMPath("v1"), "root.img"), importTestData(1))
		requireIssue443Data(t, filepath.Join(issue443VMPath("v1/s0"), "root.img"), importTestData(2))
		requireIssue443Data(t, filepath.Join(issue443VMPath("v1"), "sentinel"), []byte("current"))
		requireIssue443Data(t, filepath.Join(issue443VMPath("v1/s0"), "sentinel"), []byte("s0"))

		require.NotNil(t, revertHook)
		revertHook()

		requireIssue443NoPath(t, issue443VMPath("v1"))
		requireIssue443NoPath(t, issue443VMPath("v1/s0"))
		requireIssue443NoPath(t, InstancePath(instancetype.VM, api.ProjectDefaultName, "v1", false))
		requireIssue443NoPath(t, InstancePath(instancetype.VM, api.ProjectDefaultName, "v1", true))
	})

	t.Run("custom", func(t *testing.T) {
		f := newIssue443Fixture(t)
		info := issue443CustomInfo(map[string]string{"block.type": drivers.BlockVolumeTypeQcow2, "user.issue443": "kept"})

		err := f.pool.CreateCustomVolumeFromBackup(info, importTestTarball(t, map[string][]byte{"backup/volume.img": importTestData(3)}), "backup", nil)
		require.NoError(t, err)
		require.Empty(t, f.nbdCalls(t))

		requireIssue443Data(t, importTestDiskPath("dirpool", "cv"), importTestData(3))

		dbVol, err := VolumeDBGet(f.pool, api.ProjectDefaultName, "cv", drivers.VolumeTypeCustom)
		require.NoError(t, err)
		require.NotContains(t, dbVol.Config, "block.type")
		require.Equal(t, "kept", dbVol.Config["user.issue443"])
	})

	t.Run("dependent", func(t *testing.T) {
		f := newImportTestFixture(t)
		nbdLog := issue443SetPath(t)

		rootDisk := map[string]string{"type": "disk", "path": "/", "pool": "rootpool"}
		devices := map[string]map[string]string{
			"root": rootDisk,
			"data": {"type": "disk", "pool": "datapool", "source": "data", "dependent": "true"},
		}

		info := importTestInfo(devices, devices, []importTestVolume{{"data", "datapool", "data"}})
		info.Config.DependentVolumes[0].Volume.Config["block.type"] = drivers.BlockVolumeTypeQcow2

		// The extracted root volume holds the backup.yaml the import rewrites.
		yamlData, err := yaml.Dump(info.Config, yaml.WithV2Defaults())
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(f.rootMountPath(), "backup.yaml"), yamlData, 0o600))

		tarball := importTestTarball(t, map[string][]byte{
			"backup/data/volume.img":              importTestData(4),
			"backup/data/volume-snapshots/s0.img": importTestData(5),
		})

		_, revertHook, err := f.rootPool.CreateInstanceFromBackup(info, tarball, nil)
		require.NoError(t, err)

		_, err = os.Stat(nbdLog)
		require.Truef(t, errors.Is(err, fs.ErrNotExist), "qemu-nbd was called (%v)", err)

		f.requireVolumeData(t, "datapool", "data", importTestData(4))
		f.requireVolumeData(t, "datapool", "data/s0", importTestData(5))

		pool, err := LoadByName(f.s, "datapool")
		require.NoError(t, err)

		dbVol, err := VolumeDBGet(pool, api.ProjectDefaultName, "data", drivers.VolumeTypeCustom)
		require.NoError(t, err)
		require.NotContains(t, dbVol.Config, "block.type")

		require.NotNil(t, revertHook)
		revertHook()
		f.requireNoVolume(t, "datapool", "data")
	})
}

// TestIssue443FailedRestoreCanRetry checks that a failed qcow2 restore onto a dir pool leaves nothing that blocks a retry.
func TestIssue443FailedRestoreCanRetry(t *testing.T) {
	t.Run("instance", func(t *testing.T) {
		f := newIssue443Fixture(t)

		// The current disk is missing, so the restore fails after the snapshot was unpacked.
		info := issue443VMInfo(issue443QcowConfig(), []string{"s0"})
		files := issue443VMFiles(t, info, map[string][]byte{"backup/virtual-machine-snapshots/s0.img": importTestData(2)})

		_, _, err := f.pool.CreateInstanceFromBackup(info, importTestTarball(t, files), nil)
		require.ErrorContains(t, err, `Could not find "backup/virtual-machine.img"`)
		require.Empty(t, f.nbdCalls(t))

		requireIssue443NoPath(t, issue443VMPath("v1"))
		requireIssue443NoPath(t, issue443VMPath("v1/s0"))
		requireIssue443NoPath(t, InstancePath(instancetype.VM, api.ProjectDefaultName, "v1", false))

		info = issue443VMInfo(issue443QcowConfig(), []string{"s0"})
		files = issue443VMFiles(t, info, map[string][]byte{
			"backup/virtual-machine.img":              importTestData(1),
			"backup/virtual-machine-snapshots/s0.img": importTestData(2),
		})

		_, revertHook, err := f.pool.CreateInstanceFromBackup(info, importTestTarball(t, files), nil)
		require.NoError(t, err)
		requireIssue443Data(t, filepath.Join(issue443VMPath("v1"), "root.img"), importTestData(1))
		revertHook()
	})

	t.Run("custom", func(t *testing.T) {
		f := newIssue443Fixture(t)

		err := f.pool.CreateCustomVolumeFromBackup(issue443CustomInfo(map[string]string{"block.type": drivers.BlockVolumeTypeQcow2}), importTestTarball(t, map[string][]byte{"backup/other.img": importTestData(3)}), "backup", nil)
		require.ErrorContains(t, err, `Could not find "backup/volume.img"`)
		require.Empty(t, f.nbdCalls(t))

		_, err = VolumeDBGet(f.pool, api.ProjectDefaultName, "cv", drivers.VolumeTypeCustom)
		require.True(t, response.IsNotFoundError(err), "Volume record was left: %v", err)
		requireIssue443NoPath(t, filepath.Dir(importTestDiskPath("dirpool", "cv")))

		err = f.pool.CreateCustomVolumeFromBackup(issue443CustomInfo(map[string]string{"block.type": drivers.BlockVolumeTypeQcow2}), importTestTarball(t, map[string][]byte{"backup/volume.img": importTestData(3)}), "backup", nil)
		require.NoError(t, err)
		requireIssue443Data(t, importTestDiskPath("dirpool", "cv"), importTestData(3))
	})
}

// TestIssue443DispatchGuards checks how a restore decides between the qcow2 unpacker and the pool's own importer.
func TestIssue443DispatchGuards(t *testing.T) {
	t.Run("probe_error", func(t *testing.T) {
		f := newIssue443Fixture(t)
		f.driver.validate = func(vol drivers.Volume, removeUnknownKeys bool) error {
			require.True(t, removeUnknownKeys)
			return errIssue443Validate
		}

		info := issue443VMInfo(issue443QcowConfig(), nil)
		files := issue443VMFiles(t, info, map[string][]byte{"backup/virtual-machine.img": importTestData(1)})

		_, _, err := f.pool.CreateInstanceFromBackup(info, importTestTarball(t, files), nil)
		require.ErrorIs(t, err, errIssue443Validate)
		require.ErrorContains(t, err, `Failed validating backup volume format for storage pool "dirpool"`)

		// The probe is a volume of the instance's type holding only the format.
		require.Len(t, f.driver.validated, 1)
		probe := f.driver.validated[0]
		require.Equal(t, drivers.VolumeTypeVM, probe.Type())
		require.Equal(t, drivers.ContentTypeBlock, probe.ContentType())
		require.Equal(t, project.Instance(api.ProjectDefaultName, "v1"), probe.Name())
		require.Equal(t, map[string]string{"block.type": drivers.BlockVolumeTypeQcow2}, probe.Config())

		require.Empty(t, f.driver.created)
		require.Empty(t, f.driver.imported)
		requireIssue443NoPath(t, issue443VMPath("v1"))
	})

	t.Run("probe_keeps_qcow2", func(t *testing.T) {
		f := newIssue443Fixture(t)
		f.driver.validate = func(vol drivers.Volume, removeUnknownKeys bool) error { return nil }
		f.driver.create = errIssue443Create

		info := issue443VMInfo(issue443QcowConfig(), nil)
		files := issue443VMFiles(t, info, map[string][]byte{"backup/virtual-machine.img": importTestData(1)})

		_, _, err := f.pool.CreateInstanceFromBackup(info, importTestTarball(t, files), nil)
		require.ErrorIs(t, err, errIssue443Create)

		// A pool that keeps qcow2 gets the qcow2 unpacker, which creates the volume itself.
		require.Len(t, f.driver.created, 1)
		require.Equal(t, drivers.BlockVolumeTypeQcow2, f.driver.created[0]["block.type"])
		require.Empty(t, f.driver.imported)
	})

	t.Run("raw_custom_source", func(t *testing.T) {
		f := newIssue443Fixture(t)
		f.driver.fill = func(vol drivers.Volume) error {
			vol.Config()["block.type"] = drivers.BlockVolumeTypeQcow2
			return nil
		}

		f.driver.validate = func(vol drivers.Volume, removeUnknownKeys bool) error { return nil }
		f.driver.importErr = errIssue443Import

		err := f.pool.CreateCustomVolumeFromBackup(issue443CustomInfo(map[string]string{}), importTestTarball(t, map[string][]byte{"backup/volume.img": importTestData(3)}), "backup", nil)
		require.ErrorIs(t, err, errIssue443Import)

		// A raw backup keeps the pool's own importer, even where the pool's default is qcow2.
		require.Len(t, f.driver.imported, 1)
		require.Empty(t, f.driver.created)
		require.Empty(t, f.nbdCalls(t))

		_, err = VolumeDBGet(f.pool, api.ProjectDefaultName, "cv", drivers.VolumeTypeCustom)
		require.True(t, response.IsNotFoundError(err), "Volume record was left: %v", err)
	})
}
