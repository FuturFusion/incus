//go:build linux && cgo && !agent

package storage

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/migration"
	backupConfig "github.com/lxc/incus/v7/internal/server/backup/config"
	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/internal/server/db/cluster"
	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	localMigration "github.com/lxc/incus/v7/internal/server/migration"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/project"
	"github.com/lxc/incus/v7/internal/server/response"
	"github.com/lxc/incus/v7/internal/server/state"
	"github.com/lxc/incus/v7/internal/server/storage/drivers"
	"github.com/lxc/incus/v7/shared/api"
)

// ownerTestProject is a project whose custom volumes live in its own storage project.
const ownerTestProject = "p171"

// ownerTestInstance is the receiving instance v2 in a chosen project.
type ownerTestInstance struct {
	*migrationCleanupInstance

	project api.Project
}

// Project returns the receiving instance's project.
func (i *ownerTestInstance) Project() api.Project {
	return i.project
}

// ownerTestAttach records the instance in the default project, using the custom volumes as its dependent disks.
func ownerTestAttach(t *testing.T, s *state.State, instName string, poolName string, volNames ...string) {
	t.Helper()

	ownerTestAttachInProject(t, s, api.ProjectDefaultName, instName, poolName, volNames...)
}

// ownerTestAttachInProject records the instance in the project, using the custom volumes as its dependent disks.
func ownerTestAttachInProject(t *testing.T, s *state.State, projectName string, instName string, poolName string, volNames ...string) {
	t.Helper()

	err := s.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		member, err := tx.GetLocalNodeName(ctx)
		if err != nil {
			return err
		}

		disks := map[string]map[string]string{"root": {"type": "disk", "path": "/", "pool": "rootpool"}}
		for i, volName := range volNames {
			disks[fmt.Sprintf("data%d", i)] = map[string]string{"type": "disk", "pool": poolName, "source": volName, "dependent": "true"}
		}

		devices, err := cluster.APIToDevices(disks)
		if err != nil {
			return err
		}

		instID, err := cluster.CreateInstance(ctx, tx.Tx(), cluster.Instance{Project: projectName, Name: instName, Node: member, Type: instancetype.VM, Architecture: 1, CreationDate: time.Unix(1700000000, 0).UTC()})
		if err != nil {
			return err
		}

		return cluster.CreateInstanceDevices(ctx, tx.Tx(), instID, devices)
	})
	require.NoError(t, err)
}

// ownerTestCreateProject adds the project with its own storage volumes and returns it.
func ownerTestCreateProject(t *testing.T, s *state.State) api.Project {
	t.Helper()

	config := map[string]string{"features.storage.volumes": "true"}
	err := s.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		id, err := cluster.CreateProject(ctx, tx.Tx(), cluster.Project{Name: ownerTestProject})
		if err != nil {
			return err
		}

		return cluster.CreateProjectConfig(ctx, tx.Tx(), id, config)
	})
	require.NoError(t, err)

	return api.Project{Name: ownerTestProject, ProjectPut: api.ProjectPut{Config: config}}
}

// ownerTestVolume returns a dependent volume transfer of one block boundary on the given pool.
func ownerTestVolume(name string, poolName string) localMigration.DependentVolumeArgs {
	return localMigration.DependentVolumeArgs{
		Name:          name,
		Pool:          poolName,
		DeviceName:    "data",
		ContentType:   string(drivers.ContentTypeBlock),
		MigrationType: localMigration.Type{FSType: migration.MigrationFSType_BLOCK_AND_RSYNC},
		VolumeSize:    int64(drivers.MinBlockBoundary),
	}
}

// ownerTestRefresh sends a volume of datapool from instance v2 in the default project and receives it as a dependent volume refresh.
func ownerTestRefresh(t *testing.T, f *migrationCleanupFixture, receiver instance.Instance, source localMigration.DependentVolumeArgs, destination localMigration.DependentVolumeArgs, infoVolume string) (func(), error) {
	t.Helper()

	volumeInfo, err := f.source.GenerateCustomVolumeBackupConfig(api.ProjectDefaultName, infoVolume, false, nil)
	require.NoError(t, err)

	info := &localMigration.Info{Config: &backupConfig.Config{DependentVolumes: []*backupConfig.Config{volumeInfo}}}
	sourceArgs := &localMigration.VolumeSourceArgs{Refresh: true, VolumeOnly: true, DependentVolumes: []localMigration.DependentVolumeArgs{source}}
	targetArgs := localMigration.VolumeTargetArgs{
		AllowDependentVolumes: true,
		IndexHeaderVersion:    localMigration.IndexHeaderVersion,
		Name:                  receiver.Name(),
		MigrationType:         destination.MigrationType,
		Refresh:               true,
		VolumeOnly:            true,
		DependentVolumes:      []localMigration.DependentVolumeArgs{destination},
	}

	var cleanup func()
	sendErr, receiveErr := migrationCleanupRunPipe(t, func(conn io.ReadWriteCloser) error {
		return f.source.migrateDependentVolumes(f.inst, conn, sourceArgs, &operations.Operation{})
	}, func(conn io.ReadWriteCloser) error {
		var err error
		cleanup, err = f.root.createDependentVolumesFromMigration(receiver, conn, targetArgs, info, &operations.Operation{})
		return err
	})
	if sendErr != nil {
		require.ErrorIs(t, sendErr, context.Canceled)
	}

	return cleanup, receiveErr
}

// ownerTestRefusal returns the refusal of a refresh of v2 into a default-project volume that the owner uses.
func ownerTestRefusal(volName string, poolName string, owner string, ownerProject string) string {
	return fmt.Sprintf("Cannot refresh dependent volume %q in project %q on pool %q for instance %q because it is used by instance %q in project %q", volName, api.ProjectDefaultName, poolName, "v2", owner, ownerProject)
}

// ownerTestRequireRefusal checks that the receive was refused because the owner uses the destination.
func ownerTestRequireRefusal(t *testing.T, cleanup func(), err error, volName string, poolName string, owner string, ownerProject string) {
	t.Helper()

	require.Truef(t, api.StatusErrorCheck(err, http.StatusConflict), "Refusal %v is not a conflict", err)
	require.EqualError(t, err, ownerTestRefusal(volName, poolName, owner, ownerProject))
	require.Nil(t, cleanup)
}

func TestIssue786MigrationRootSize(t *testing.T) {
	inst := &dependentRestoreTestInstance{devices: deviceConfig.Devices{
		"root": {"type": "disk", "path": "/", "pool": "rootpool", "size": "8MiB"},
	}}

	const boundary = 12 << 20
	require.NoError(t, CheckInstanceRefreshReceive(nil, inst, boundary, false, nil, nil))
	err := CheckInstanceRefreshReceive(nil, inst, boundary+1, false, nil, nil)
	require.EqualError(t, err, "The configured target instance root disk size is smaller than the migration source")
	require.NoError(t, CheckInstanceRefreshReceive(nil, inst, boundary+1, true, nil, nil))
}

func TestIssue786MigrationGrowth(t *testing.T) {
	inst := &migrationCleanupInstance{}
	volumes := []localMigration.DependentVolumeArgs{
		{Pool: "datapool", Name: "first", VolumeSize: 2 << 20},
		{Pool: "datapool", Name: "second", VolumeSize: 2 << 20},
	}

	t.Run("project", func(t *testing.T) {
		f := newImportTestFixture(t)
		issue644Setup(t, f, "datapool", map[string]string{"first": "1MiB", "second": "1MiB"})
		issue733PoolLimit(t, f, "datapool", "3MiB")
		ownerTestAttach(t, f.s, inst.Name(), "datapool", "first", "second")

		offer := &migration.MigrationHeader{}
		overrides := api.DevicesMap{}
		for _, v := range volumes {
			header := localMigration.TypesToHeader(localMigration.Type{FSType: migration.MigrationFSType_BLOCK_AND_RSYNC})
			disk := localMigration.DependentVolumeFromHeader(header, "src-"+v.Name, "otherpool", string(drivers.ContentTypeBlock), v.VolumeSize, v.Name)
			offer.DependentVolumes = append(offer.DependentVolumes, disk)
			overrides[v.Name] = map[string]string{"pool": v.Pool, "source": v.Name}
		}

		matches, err := DependentVolumesMatchMigrationType(f.s, offer, true, overrides, false, false)
		require.NoError(t, err)
		require.Len(t, matches, len(volumes))
		targets := make([]localMigration.DependentVolumeArgs, len(matches))
		for i, match := range matches {
			targets[i] = localMigration.ProtobufToDependentVolume(match.Volume, match.VolumeTypes[0], overrides[match.Volume.GetDeviceName()])
			require.NoError(t, CheckInstanceRefreshReceive(f.s, inst, 0, false, targets[i:i+1], matches[i:i+1]))
		}

		err = CheckInstanceRefreshReceive(f.s, inst, 0, false, targets, matches)
		require.ErrorContains(t, err, `Reached maximum aggregate value "3MiB" for "limits.disk.pool.datapool"`)
	})
}

func TestDependentMigrationRefreshSize(t *testing.T) {
	for _, limit := range []string{"1MiB", "2MiB"} {
		t.Run(limit, func(t *testing.T) {
			f := newMigrationCleanupFixture(t, true)
			issue644Setup(t, f.importTestFixture, "datapool", map[string]string{"src": "2MiB"})
			issue644Setup(t, f.importTestFixture, "otherpool", map[string]string{"dst": "1MiB"})
			issue733PoolLimit(t, f.importTestFixture, "otherpool", limit)

			data := bytes.Repeat([]byte{'S'}, 2<<20)
			old := bytes.Repeat([]byte{'D'}, 1<<20)
			require.NoError(t, os.WriteFile(importTestDiskPath("datapool", "src"), data, 0o600))
			require.NoError(t, os.WriteFile(importTestDiskPath("otherpool", "dst"), old, 0o600))

			src := ownerTestVolume("src", "datapool")
			dst := ownerTestVolume("dst", "otherpool")
			src.VolumeSize = int64(len(data))
			dst.VolumeSize = src.VolumeSize
			ownerTestStoppedInstances(t)
			ownerTestAttach(t, f.s, f.inst.Name(), "otherpool", "dst")

			_, err := ownerTestRefresh(t, f, f.inst, src, dst, "src")
			if limit == "1MiB" {
				require.ErrorContains(t, err, `Reached maximum aggregate value "1MiB" for "limits.disk.pool.otherpool"`)
				f.requireVolumeData(t, "otherpool", "dst", old)
			} else {
				require.NoError(t, err)
				f.requireVolumeData(t, "otherpool", "dst", data)
			}

			recorded, _ := issue644Sizes(t, f.target, "dst")
			require.Equal(t, limit, recorded)
		})
	}
}

// TestDependentMigrationRefreshOwnership checks that a refresh only writes into dependent volumes of the receiving instance.
func TestDependentMigrationRefreshOwnership(t *testing.T) {
	t.Run("snapshot_into_source_parent", func(t *testing.T) {
		f := newMigrationCleanupFixture(t, true)
		ownerTestStoppedInstances(t)

		// The source instance src uses srcvol, whose snapshot s0 holds older data.
		f.createVolume(t, "datapool", "srcvol", importTestData('L'))
		err := f.s.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
			_, err := tx.CreateStorageVolumeSnapshot(ctx, api.ProjectDefaultName, "srcvol/s0", "", db.StoragePoolVolumeTypeCustom, f.source.id, map[string]string{"dependent": "true"}, f.inst.CreationDate(), time.Time{})
			return err
		})
		require.NoError(t, err)

		snapshotPath := importTestDiskPath("datapool", "srcvol/s0")
		err = os.MkdirAll(filepath.Dir(snapshotPath), 0o700)
		require.NoError(t, err)

		err = os.WriteFile(snapshotPath, importTestData('S'), 0o600)
		require.NoError(t, err)

		ownerTestAttach(t, f.s, "src", "datapool", "srcvol")

		// A refresh from the snapshot src/s0 into a target lacking the disk resolves both ends as RefreshInstance does.
		migrationType := localMigration.Type{FSType: migration.MigrationFSType_BLOCK_AND_RSYNC}
		offer := localMigration.DependentVolumeFromHeader(localMigration.TypesToHeader(migrationType), "srcvol", "datapool", string(drivers.ContentTypeBlock), int64(drivers.MinBlockBoundary), "data")
		source := localMigration.ProtobufToDependentVolume(offer, migrationType, nil)
		source.Name = "srcvol/s0"
		destination := localMigration.ProtobufToDependentVolume(offer, migrationType, nil)
		require.Equal(t, "srcvol", destination.Name)
		require.Equal(t, "datapool", destination.Pool)

		cleanup, err := ownerTestRefresh(t, f, f.inst, source, destination, "srcvol")

		f.requireVolumeData(t, "datapool", "srcvol", importTestData('L'))
		f.requireVolumeData(t, "datapool", "srcvol/s0", importTestData('S'))
		ownerTestRequireRefusal(t, cleanup, err, "srcvol", "datapool", "src", api.ProjectDefaultName)
	})

	t.Run("other_instance", func(t *testing.T) {
		f := newMigrationCleanupFixture(t, true)
		ownerTestStoppedInstances(t)

		f.createVolume(t, "datapool", "srcvol", importTestData('L'))
		f.createVolume(t, "otherpool", "theirs", importTestData('O'))
		ownerTestAttach(t, f.s, "other", "otherpool", "theirs")

		cleanup, err := ownerTestRefresh(t, f, f.inst, ownerTestVolume("srcvol", "datapool"), ownerTestVolume("theirs", "otherpool"), "srcvol")

		f.requireVolumeData(t, "otherpool", "theirs", importTestData('O'))
		f.requireVolumeData(t, "datapool", "srcvol", importTestData('L'))
		ownerTestRequireRefusal(t, cleanup, err, "theirs", "otherpool", "other", api.ProjectDefaultName)
	})

	t.Run("same_name_other_project", func(t *testing.T) {
		f := newMigrationCleanupFixture(t, true)
		ownerTestStoppedInstances(t)

		f.createVolume(t, "datapool", "srcvol", importTestData('L'))
		f.createVolume(t, "otherpool", "theirs", importTestData('O'))

		// Project p2 keeps its custom volumes in the default storage project, and its own v2 uses the destination.
		err := f.s.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
			_, err := cluster.CreateProject(ctx, tx.Tx(), cluster.Project{Name: "p2"})
			return err
		})
		require.NoError(t, err)

		ownerTestAttachInProject(t, f.s, "p2", f.inst.Name(), "otherpool", "theirs")

		cleanup, err := ownerTestRefresh(t, f, f.inst, ownerTestVolume("srcvol", "datapool"), ownerTestVolume("theirs", "otherpool"), "srcvol")

		f.requireVolumeData(t, "otherpool", "theirs", importTestData('O'))
		ownerTestRequireRefusal(t, cleanup, err, "theirs", "otherpool", f.inst.Name(), "p2")
	})

	t.Run("detached", func(t *testing.T) {
		f := newMigrationCleanupFixture(t, true)
		ownerTestStoppedInstances(t)

		f.createVolume(t, "datapool", "srcvol", importTestData('L'))
		f.createVolume(t, "otherpool", "kept", importTestData('O'))

		// A volume that no instance uses may hold data that somebody kept.
		cleanup, err := ownerTestRefresh(t, f, f.inst, ownerTestVolume("srcvol", "datapool"), ownerTestVolume("kept", "otherpool"), "srcvol")
		require.Truef(t, api.StatusErrorCheck(err, http.StatusConflict), "Refusal %v is not a conflict", err)
		require.ErrorContains(t, err, "isn't a dependent disk of instance")
		require.Nil(t, cleanup)
		f.requireVolumeData(t, "otherpool", "kept", importTestData('O'))
	})

	t.Run("target_owned", func(t *testing.T) {
		f := newMigrationCleanupFixture(t, true)
		ownerTestStoppedInstances(t)

		f.createVolume(t, "datapool", "srcvol", importTestData('L'))
		f.createVolume(t, "otherpool", "mine", importTestData('O'))
		ownerTestAttach(t, f.s, "src", "datapool", "srcvol")
		ownerTestAttach(t, f.s, f.inst.Name(), "otherpool", "mine")

		cleanup, err := ownerTestRefresh(t, f, f.inst, ownerTestVolume("srcvol", "datapool"), ownerTestVolume("mine", "otherpool"), "srcvol")
		require.NoError(t, err)
		require.NotNil(t, cleanup)

		f.requireVolumeData(t, "otherpool", "mine", importTestData('L'))
		f.requireVolumeData(t, "datapool", "srcvol", importTestData('L'))
	})

	t.Run("other_storage_project", func(t *testing.T) {
		f := newMigrationCleanupFixture(t, true)
		ownerTestStoppedInstances(t)

		f.createVolume(t, "datapool", "srcvol", importTestData('L'))
		ownerTestAttach(t, f.s, "src", "datapool", "srcvol")
		receiver := &ownerTestInstance{migrationCleanupInstance: f.inst, project: ownerTestCreateProject(t, f.s)}

		// The fallback destination keeps the source's pool and name, in the receiver's own storage project.
		pool, err := LoadByName(f.s, "datapool")
		require.NoError(t, err)

		_, err = VolumeDBGet(pool, ownerTestProject, "srcvol", drivers.VolumeTypeCustom)
		require.Truef(t, response.IsNotFoundError(err), "Copy in project %q exists before the first refresh: %v", ownerTestProject, err)

		requireCopy := func(data []byte) {
			_, err := VolumeDBGet(pool, ownerTestProject, "srcvol", drivers.VolumeTypeCustom)
			require.NoError(t, err)

			got, err := os.ReadFile(filepath.Join(drivers.GetVolumeMountPath("datapool", drivers.VolumeTypeCustom, project.StorageVolume(ownerTestProject, "srcvol")), "root.img"))
			require.NoError(t, err)
			require.Truef(t, bytes.Equal(data, got), "Copy in project %q holds bytes %v..., want %v...", ownerTestProject, got[:min(len(got), 4)], data[:4])
		}

		// The first refresh creates the newly added disk, the next one refreshes it.
		for _, data := range [][]byte{importTestData('L'), importTestData('M')} {
			err = os.WriteFile(importTestDiskPath("datapool", "srcvol"), data, 0o600)
			require.NoError(t, err)

			cleanup, refreshErr := ownerTestRefresh(t, f, receiver, ownerTestVolume("srcvol", "datapool"), ownerTestVolume("srcvol", "datapool"), "srcvol")
			require.NoError(t, refreshErr)
			require.NotNil(t, cleanup)

			requireCopy(data)
			f.requireVolumeData(t, "datapool", "srcvol", data)

			// The first refresh ends with the disk on record.
			if data[0] == 'L' {
				ownerTestAttachInProject(t, f.s, ownerTestProject, f.inst.Name(), "datapool", "srcvol")
			}
		}
	})
}

// ownerTestSnapshotSource is the container snapshot src/s0 with its root on datapool and the dependent disk srcvol.
type ownerTestSnapshotSource struct {
	instance.Instance
}

// Name returns the snapshot's full name.
func (i *ownerTestSnapshotSource) Name() string {
	return "src/s0"
}

// Project returns the default project.
func (i *ownerTestSnapshotSource) Project() api.Project {
	return api.Project{Name: api.ProjectDefaultName}
}

// Type returns the container instance type.
func (i *ownerTestSnapshotSource) Type() instancetype.Type {
	return instancetype.Container
}

// IsSnapshot reports that the source is an instance snapshot.
func (i *ownerTestSnapshotSource) IsSnapshot() bool {
	return true
}

// ExpandedDevices returns the root disk and the dependent disk.
func (i *ownerTestSnapshotSource) ExpandedDevices() deviceConfig.Devices {
	return deviceConfig.Devices{
		"root": {"type": "disk", "path": "/", "pool": "datapool"},
		"data": {"type": "disk", "path": "/mnt", "pool": "datapool", "source": "srcvol", "dependent": "true"},
	}
}

// LocalDevices returns the snapshot's devices.
func (i *ownerTestSnapshotSource) LocalDevices() deviceConfig.Devices {
	return i.ExpandedDevices()
}

// StoragePool returns the pool of the snapshot's root disk.
func (i *ownerTestSnapshotSource) StoragePool() (string, error) {
	return "datapool", nil
}

// ForEachDependentDiskType calls the action for the dependent disk.
func (i *ownerTestSnapshotSource) ForEachDependentDiskType(diskAction func(dev deviceConfig.DeviceNamed) error) error {
	for _, dev := range i.ExpandedDevices().Sorted() {
		if dev.Config["dependent"] != "true" {
			continue
		}

		err := diskAction(dev)
		if err != nil {
			return err
		}
	}

	return nil
}

// Render returns the snapshot's API representation.
func (i *ownerTestSnapshotSource) Render() (any, any, error) {
	return &api.InstanceSnapshot{Name: "s0"}, "", nil
}

// Profiles returns no profiles.
func (i *ownerTestSnapshotSource) Profiles() []api.Profile {
	return nil
}

// RunPath returns a run path without any mirrored state.
func (i *ownerTestSnapshotSource) RunPath() string {
	return filepath.Join(os.TempDir(), "incus-owner-test-run")
}

// ownerTestTarget is the existing container v2 with its root on rootpool and no dependent disk.
type ownerTestTarget struct {
	instance.Instance
}

// Name returns the target's name.
func (i *ownerTestTarget) Name() string {
	return "v2"
}

// Project returns the default project.
func (i *ownerTestTarget) Project() api.Project {
	return api.Project{Name: api.ProjectDefaultName}
}

// Type returns the container instance type.
func (i *ownerTestTarget) Type() instancetype.Type {
	return instancetype.Container
}

// IsSnapshot reports that the target is a parent instance.
func (i *ownerTestTarget) IsSnapshot() bool {
	return false
}

// ExpandedDevices returns only the root disk.
func (i *ownerTestTarget) ExpandedDevices() deviceConfig.Devices {
	return deviceConfig.Devices{"root": {"type": "disk", "path": "/", "pool": "rootpool"}}
}

// LocalDevices returns the target's devices.
func (i *ownerTestTarget) LocalDevices() deviceConfig.Devices {
	return i.ExpandedDevices()
}

// TestRefreshInstancePreservesSourceDependentVolume refreshes a target lacking the source's dependent disk from a snapshot.
func TestRefreshInstancePreservesSourceDependentVolume(t *testing.T) {
	f := newMigrationCleanupFixture(t, true)
	ownerTestStoppedInstances(t)
	f.rootDriver.receiveErr = errMigrationCleanupRootReceive

	// The live dependent volume of src holds newer data than its snapshot s0.
	f.createVolume(t, "datapool", "srcvol", importTestData('L'))

	created := time.Unix(1700000000, 0).UTC()
	err := f.s.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		_, err := tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, "v2", "", db.StoragePoolVolumeTypeContainer, f.root.id, map[string]string{}, db.StoragePoolVolumeContentTypeFS, created)
		if err != nil {
			return err
		}

		_, err = tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, "src", "", db.StoragePoolVolumeTypeContainer, f.source.id, map[string]string{}, db.StoragePoolVolumeContentTypeFS, created)
		if err != nil {
			return err
		}

		_, err = tx.CreateStorageVolumeSnapshot(ctx, api.ProjectDefaultName, "src/s0", "", db.StoragePoolVolumeTypeContainer, f.source.id, map[string]string{}, created, time.Time{})
		if err != nil {
			return err
		}

		_, err = tx.CreateStorageVolumeSnapshot(ctx, api.ProjectDefaultName, "srcvol/s0", "", db.StoragePoolVolumeTypeCustom, f.source.id, map[string]string{"dependent": "true"}, created, time.Time{})
		return err
	})
	require.NoError(t, err)

	snapshotPath := importTestDiskPath("datapool", "srcvol/s0")
	err = os.MkdirAll(filepath.Dir(snapshotPath), 0o700)
	require.NoError(t, err)

	err = os.WriteFile(snapshotPath, importTestData('S'), 0o600)
	require.NoError(t, err)

	ownerTestAttach(t, f.s, "src", "datapool", "srcvol")

	err = f.root.RefreshInstance(&ownerTestTarget{}, &ownerTestSnapshotSource{}, nil, false, &operations.Operation{})

	f.requireVolumeData(t, "datapool", "srcvol", importTestData('L'))
	f.requireVolumeData(t, "datapool", "srcvol/s0", importTestData('S'))
	require.Truef(t, api.StatusErrorCheck(err, http.StatusConflict), "Refusal %v is not a conflict", err)
	require.ErrorContains(t, err, ownerTestRefusal("srcvol", "datapool", "src", api.ProjectDefaultName))
	require.Equal(t, 0, f.rootDriver.receiveCalls)
}

// ownerTestStoppedInstances makes every instance the running-consumer check loads a stopped one.
func ownerTestStoppedInstances(t *testing.T) {
	t.Helper()

	previousLoad := instance.Load
	instance.Load = func(_ *state.State, _ db.InstanceArgs, _ api.Project) (instance.Instance, error) {
		return &customVolumeRefreshInstance{running: false}, nil
	}

	t.Cleanup(func() { instance.Load = previousLoad })
}
