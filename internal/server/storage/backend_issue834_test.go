//go:build linux && cgo && !agent

package storage

import (
	"bytes"
	"context"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/migration"
	backupConfig "github.com/lxc/incus/v7/internal/server/backup/config"
	"github.com/lxc/incus/v7/internal/server/db"
	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	localMigration "github.com/lxc/incus/v7/internal/server/migration"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/storage/drivers"
	"github.com/lxc/incus/v7/shared/api"
)

// issue834Source is an instance or instance snapshot of the given type with fixed devices.
type issue834Source struct {
	*dependentRestoreTestInstance
	kind    instancetype.Type
	project api.Project
}

// Type returns the instance type.
func (i *issue834Source) Type() instancetype.Type {
	return i.kind
}

// Project returns the instance's project.
func (i *issue834Source) Project() api.Project {
	return i.project
}

// Profiles returns no profiles.
func (i *issue834Source) Profiles() []api.Profile {
	return nil
}

// Render returns the instance or the snapshot.
func (i *issue834Source) Render() (any, any, error) {
	if i.IsSnapshot() {
		return &api.InstanceSnapshot{}, nil, nil
	}

	return &api.Instance{Name: i.name, ExpandedDevices: i.devices.CloneNative()}, nil, nil
}

// issue834Disk creates the custom volume with data and sets its config, its description is its name.
func issue834Disk(t *testing.T, f *migrationCleanupFixture, pool *backend, name string, config map[string]string, data []byte) {
	t.Helper()

	f.createVolume(t, pool.name, name, data)
	err := f.s.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		return tx.UpdateStoragePoolVolume(ctx, api.ProjectDefaultName, name, db.StoragePoolVolumeTypeCustom, pool.id, name, config)
	})
	require.NoError(t, err)
}

// issue834Transfer sends the offered dependent volume of inst (its volume snapshot for a snapshot) into the volume
// name on otherpool, and returns the target's record and data.
func issue834Transfer(t *testing.T, f *migrationCleanupFixture, inst *issue834Source, config *backupConfig.Config, offer *migration.DependentVolume, name string, refresh bool) (*db.StorageVolume, []byte) {
	t.Helper()

	migrationType := localMigration.Type{FSType: migration.MigrationFSType_BLOCK_AND_RSYNC}
	source := localMigration.ProtobufToDependentVolume(offer, migrationType, nil)
	target := localMigration.ProtobufToDependentVolume(offer, migrationType, map[string]string{"pool": "otherpool", "source": name})
	if inst.IsSnapshot() {
		_, snapName, _ := api.GetParentAndSnapshotName(inst.Name())
		source.Name = drivers.GetSnapshotVolumeName(source.Name, snapName)
	}

	sendErr, receiveErr := migrationCleanupRunPipe(t, func(conn io.ReadWriteCloser) error {
		return f.source.migrateDependentVolumes(inst, conn, &localMigration.VolumeSourceArgs{VolumeOnly: true, Refresh: refresh, DependentVolumes: []localMigration.DependentVolumeArgs{source}}, &operations.Operation{})
	}, func(conn io.ReadWriteCloser) error {
		_, err := f.root.createDependentVolumesFromMigration(f.inst, conn, localMigration.VolumeTargetArgs{
			AllowDependentVolumes: true,
			IndexHeaderVersion:    localMigration.IndexHeaderVersion,
			Name:                  f.inst.Name(),
			MigrationType:         migrationType,
			VolumeOnly:            true,
			Refresh:               refresh,
			DependentVolumes:      []localMigration.DependentVolumeArgs{target},
		}, &localMigration.Info{Config: config}, &operations.Operation{})
		return err
	})
	require.NoError(t, receiveErr)
	require.NoError(t, sendErr)
	vol, err := VolumeDBGet(f.target, api.ProjectDefaultName, name, drivers.VolumeTypeCustom)
	require.NoError(t, err)
	data, err := os.ReadFile(importTestDiskPath("otherpool", name))
	require.NoError(t, err)
	return vol, data
}

// TestIssue834SnapshotDependent checks that a copy of an instance snapshot describes, offers and creates each
// dependent volume as the volume snapshot it sends, not as the volume's live state, and that an existing target of a
// refresh keeps its own config and size.
func TestIssue834SnapshotDependent(t *testing.T) {
	if os.Geteuid() != 0 {
		t.Skip("Mounting requires root")
	}

	for _, format := range []string{"raw", "keyless-qcow2"} {
		t.Run(format, func(t *testing.T) {
			f := newMigrationCleanupFixture(t, true)
			created := f.inst.CreationDate().Add(time.Second)
			issue471AddSnapshot(t, f.root.id, f.s, "v2/snap0", db.StoragePoolVolumeTypeVM, map[string]string{}, created)

			// The live volume grew to 2MiB and got a new user key after the snapshot was taken at 1MiB; the snapshot
			// was backfilled on attach, so it lacks the dependent flag (and, keyless, its qcow2 parent's format).
			live := bytes.Repeat([]byte("L"), 2<<20)
			saved := bytes.Repeat([]byte("S"), 1<<20)
			parent := map[string]string{"size": "2MiB", "user.note": "new", "dependent": "true"}
			if format == "keyless-qcow2" {
				parent["block.type"] = drivers.BlockVolumeTypeQcow2
			}

			issue834Disk(t, f, f.source, "data", parent, live)
			snapConfig := map[string]string{"user.note": "old"}
			if format == "raw" {
				snapConfig["size"] = "1MiB"
			}

			issue471AddSnapshot(t, f.source.id, f.s, "data/snap0", db.StoragePoolVolumeTypeCustom, snapConfig, created)
			path := importTestDiskPath("datapool", "data/snap0")
			if format == "keyless-qcow2" {
				issue471Image(t, path, saved, "")
				issue471Pad(t, path)
				issue471Image(t, importTestDiskPath("datapool", "data"), live, "")
			} else {
				require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o700))
				require.NoError(t, os.WriteFile(path, saved, 0o600))
			}

			devices := deviceConfig.Devices{
				"root":  {"type": "disk", "path": "/", "pool": "rootpool"},
				"disk9": {"type": "disk", "pool": "datapool", "source": "data", "dependent": "true"},
			}

			// The instance itself is offered as it is.
			inst := &issue834Source{dependentRestoreTestInstance: &dependentRestoreTestInstance{name: "v2", devices: devices}, kind: instancetype.VM, project: f.inst.Project()}
			head, err := f.root.GenerateInstanceBackupConfig(inst, false, true, nil)
			require.NoError(t, err)
			current, err := GenerateMigrationVolumesOffer(f.s, inst, head, false, nil, nil, false, nil)
			require.NoError(t, err)
			require.Len(t, current, 1)
			require.Equal(t, int64(len(live)), current[0].GetVolumeSize())
			require.Equal(t, "new", head.DependentVolumes[0].Volume.Config["user.note"])

			// Its snapshot is offered as the volume snapshot.
			inst.name, inst.snapshot = "v2/snap0", true
			config, err := f.root.GenerateInstanceBackupConfig(inst, true, true, nil)
			require.NoError(t, err)
			require.Len(t, config.DependentVolumes, 1)
			dep := config.DependentVolumes[0]
			require.Equal(t, "data", dep.Volume.Name)
			require.Nil(t, dep.VolumeSnapshots, "A volume snapshot must not have its own snapshots loaded")
			require.Equal(t, snapConfig["size"], dep.Volume.Config["size"])
			require.Equal(t, "old", dep.Volume.Config["user.note"], "The snapshot's dependent volume has the live volume's config")
			require.Equal(t, "true", dep.Volume.Config["dependent"])
			offer, err := GenerateMigrationVolumesOffer(f.s, inst, config, false, nil, nil, false, nil)
			require.NoError(t, err)
			require.Len(t, config.DependentVolumes, 1)
			require.Len(t, offer, 1)
			require.Equal(t, "disk9", offer[0].GetDeviceName())
			require.Equal(t, "data", offer[0].GetName())
			require.Equal(t, int64(len(saved)), offer[0].GetVolumeSize(), "The snapshot's dependent volume is offered at the live volume's size")
			if format == "keyless-qcow2" {
				require.Equal(t, drivers.BlockVolumeTypeQcow2, dep.Volume.Config["block.type"])
				original, err := VolumeDBGet(f.source, api.ProjectDefaultName, "data/snap0", drivers.VolumeTypeCustom)
				require.NoError(t, err)
				require.Empty(t, original.Config["block.type"])
				require.Empty(t, original.Config["dependent"])
				return
			}

			// A new target gets the snapshot's config, size and data, and no description.
			copied, data := issue834Transfer(t, f, inst, config, offer[0], "data", false)
			require.Equal(t, "old", copied.Config["user.note"])
			require.Equal(t, "true", copied.Config["dependent"])
			require.Equal(t, "1048576", copied.Config["size"])
			require.Empty(t, copied.Description)
			require.Equal(t, saved, data)

			// An existing target of a refresh keeps its own config, description and size.
			ownerTestStoppedInstances(t)
			issue834Disk(t, f, f.target, "replica", map[string]string{"size": "1536KiB", "user.note": "target", "dependent": "true"}, make([]byte, 1536<<10))
			ownerTestAttach(t, f.s, f.inst.Name(), "otherpool", "replica")
			refreshed, data := issue834Transfer(t, f, inst, config, offer[0], "replica", true)
			require.Equal(t, "target", refreshed.Config["user.note"])
			require.Equal(t, "replica", refreshed.Description)
			require.Equal(t, "1536KiB", refreshed.Config["size"], "The refresh grew the existing target to the live volume's size")
			require.Len(t, data, 1536<<10)
			require.Equal(t, saved, data[:len(saved)])
		})
	}
}

// TestIssue837ContainerNoFollowingVolumes checks that a container's cluster move doesn't look for the volumes that
// follow a virtual machine: with no dependent volume, its offer needs no storage project lookup.
func TestIssue837ContainerNoFollowingVolumes(t *testing.T) {
	f := newMigrationCleanupFixture(t, false)
	src := &issue834Source{dependentRestoreTestInstance: &dependentRestoreTestInstance{}, kind: instancetype.Container, project: api.Project{Name: "absent"}}
	offer, err := GenerateMigrationVolumesOffer(f.s, src, &backupConfig.Config{}, false, nil, nil, true, nil)
	require.NoError(t, err)
	require.Empty(t, offer)
}
