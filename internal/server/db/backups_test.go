//go:build linux && cgo && !agent

package db_test

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/internal/server/db/cluster"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/shared/api"
)

// requireInstanceBackups checks the names of the backups of the instance.
func requireInstanceBackups(t *testing.T, tx *db.ClusterTx, instanceName string, names ...string) {
	t.Helper()

	backups, err := tx.GetInstanceBackups(context.Background(), "default", instanceName)
	require.NoError(t, err)
	require.ElementsMatch(t, names, backups)
}

// TestMoveInstanceBackups checks that backups change owner with their names and metadata, and that only the source's do.
func TestMoveInstanceBackups(t *testing.T) {
	tx, cleanup := db.NewTestClusterTx(t)
	defer cleanup()

	ctx := context.Background()

	addContainer(t, tx, 1, "c1")
	addContainer(t, tx, 1, "c2")
	addContainer(t, tx, 1, "c3")

	c1 := int(getContainerID(t, tx, "c1"))
	c2 := int(getContainerID(t, tx, "c2"))
	c3 := int(getContainerID(t, tx, "c3"))

	created := time.Date(2026, time.December, 4, 10, 0, 0, 0, time.UTC)
	for _, backup := range []db.InstanceBackup{
		{InstanceID: c1, Name: "c1/b1", CreationDate: created, ExpiryDate: created.Add(time.Hour), InstanceOnly: true, OptimizedStorage: true},
		{InstanceID: c1, Name: "c1/b2", CreationDate: created, RootOnly: true},
		{InstanceID: c3, Name: "c3/b1", CreationDate: created},
	} {
		require.NoError(t, tx.CreateInstanceBackup(ctx, backup))
	}

	before, err := tx.GetInstanceBackup(ctx, "default", "c1/b1")
	require.NoError(t, err)

	require.NoError(t, tx.MoveInstanceBackups(ctx, c1, c2))

	requireInstanceBackups(t, tx, "c1")
	requireInstanceBackups(t, tx, "c2", "c1/b1", "c1/b2")
	requireInstanceBackups(t, tx, "c3", "c3/b1")

	// Only the owner changed.
	after, err := tx.GetInstanceBackup(ctx, "default", "c1/b1")
	require.NoError(t, err)

	before.InstanceID = c2
	require.Equal(t, before, after)

	// Ownership can be restored to the surviving source.
	require.NoError(t, tx.MoveInstanceBackups(ctx, c2, c1))
	requireInstanceBackups(t, tx, "c1", "c1/b1", "c1/b2")
	requireInstanceBackups(t, tx, "c2")
	require.NoError(t, tx.MoveInstanceBackups(ctx, c1, c2))

	// Deleting the old owner leaves the moved backups alone.
	require.NoError(t, tx.DeleteInstance(ctx, "default", "c1"))
	requireInstanceBackups(t, tx, "c2", "c1/b1", "c1/b2")

	// An instance without backups moves none.
	require.NoError(t, tx.MoveInstanceBackups(ctx, c1, c3))
	requireInstanceBackups(t, tx, "c3", "c3/b1")

	// Backups can be moved on again.
	require.NoError(t, tx.MoveInstanceBackups(ctx, c2, c3))
	requireInstanceBackups(t, tx, "c2")
	requireInstanceBackups(t, tx, "c3", "c1/b1", "c1/b2", "c3/b1")
}

// TestMoveInstanceBackupsInvalidTarget checks that backups can't be moved to an instance that doesn't exist.
func TestMoveInstanceBackupsInvalidTarget(t *testing.T) {
	tx, cleanup := db.NewTestClusterTx(t)
	defer cleanup()

	ctx := context.Background()

	addContainer(t, tx, 1, "c1")
	c1 := int(getContainerID(t, tx, "c1"))

	require.NoError(t, tx.CreateInstanceBackup(ctx, db.InstanceBackup{InstanceID: c1, Name: "c1/b1", CreationDate: time.Now()}))

	require.Error(t, tx.MoveInstanceBackups(ctx, c1, c1+1000))
	requireInstanceBackups(t, tx, "c1", "c1/b1")
}

// TestInstanceBackupsSameNameInOtherProject checks that same-named instances of two projects can each have a backup of the same name.
func TestInstanceBackupsSameNameInOtherProject(t *testing.T) {
	tx, cleanup := db.NewTestClusterTx(t)
	defer cleanup()

	ctx := context.Background()

	_, err := cluster.CreateProject(ctx, tx.Tx(), cluster.Project{Name: "p2"})
	require.NoError(t, err)

	ids := map[string]int{}
	for _, projectName := range []string{api.ProjectDefaultName, "p2"} {
		id, err := cluster.CreateInstance(ctx, tx.Tx(), cluster.Instance{Project: projectName, Name: "c1", Node: "none", Type: instancetype.Container, Architecture: 1, CreationDate: time.Now()})
		require.NoError(t, err)

		ids[projectName] = int(id)
		require.NoError(t, tx.CreateInstanceBackup(ctx, db.InstanceBackup{InstanceID: int(id), Name: "c1/backup0", CreationDate: time.Now()}), projectName)
	}

	for projectName, id := range ids {
		backup, err := tx.GetInstanceBackup(ctx, projectName, "c1/backup0")
		require.NoError(t, err)
		require.Equal(t, id, backup.InstanceID, projectName)
	}

	// Backup names stay unique per instance.
	err = tx.CreateInstanceBackup(ctx, db.InstanceBackup{InstanceID: ids["p2"], Name: "c1/backup0", CreationDate: time.Now()})
	require.ErrorIs(t, err, db.ErrAlreadyDefined)
}

// TestStoragePoolVolumeBackupsScope checks that a custom volume backup belongs to its own volume's pool, project and member.
func TestStoragePoolVolumeBackupsScope(t *testing.T) {
	tx, cleanup := db.NewTestClusterTx(t)
	defer cleanup()

	ctx := context.Background()
	localID := tx.GetNodeID()

	_, err := cluster.CreateProject(ctx, tx.Tx(), cluster.Project{Name: "p2"})
	require.NoError(t, err)

	member2, err := tx.CreateNode("member2", "192.0.2.2:8443")
	require.NoError(t, err)

	poolIDs := map[string]int64{}
	for _, pool := range []struct{ name, driver string }{{"pool1", "dir"}, {"pool2", "dir"}, {"remote", "ceph"}} {
		poolIDs[pool.name], err = tx.CreateStoragePool(ctx, pool.name, "", pool.driver, nil)
		require.NoError(t, err)
	}

	// Custom volumes "v" that differ by pool, project or member, each with a backup "v/backup0".
	owners := []struct {
		name    string
		project string
		pool    string
		member  int64
	}{
		{name: "local", project: api.ProjectDefaultName, pool: "pool1", member: localID},
		{name: "member2", project: api.ProjectDefaultName, pool: "pool1", member: member2},
		{name: "pool2", project: api.ProjectDefaultName, pool: "pool2", member: localID},
		{name: "p2", project: "p2", pool: "pool1", member: localID},
		{name: "remote", project: api.ProjectDefaultName, pool: "remote", member: localID},
	}

	volumeIDs := map[string]int64{}
	for _, owner := range owners {
		tx.NodeID(owner.member)
		volumeIDs[owner.name], err = tx.CreateStoragePoolVolume(ctx, owner.project, "v", "", db.StoragePoolVolumeTypeCustom, poolIDs[owner.pool], nil, db.StoragePoolVolumeContentTypeFS, time.Now())
		require.NoError(t, err, owner.name)

		err = tx.CreateStoragePoolVolumeBackup(ctx, db.StoragePoolVolumeBackup{VolumeID: volumeIDs[owner.name], Name: "v/backup0", CreationDate: time.Now()})
		require.NoError(t, err, owner.name)
	}

	tx.NodeID(localID)

	// A same-named volume of another type isn't a custom volume, even with a backup record.
	containerID, err := tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, "v", "", db.StoragePoolVolumeTypeContainer, poolIDs["pool1"], nil, db.StoragePoolVolumeContentTypeFS, time.Now())
	require.NoError(t, err)
	require.NoError(t, tx.CreateStoragePoolVolumeBackup(ctx, db.StoragePoolVolumeBackup{VolumeID: containerID, Name: "v/container", CreationDate: time.Now()}))

	// Each member sees its own volumes and the remote pool's.
	views := []struct {
		member  int64
		project string
		pool    string
		owner   string
	}{
		{member: localID, project: api.ProjectDefaultName, pool: "pool1", owner: "local"},
		{member: localID, project: api.ProjectDefaultName, pool: "pool2", owner: "pool2"},
		{member: localID, project: "p2", pool: "pool1", owner: "p2"},
		{member: localID, project: api.ProjectDefaultName, pool: "remote", owner: "remote"},
		{member: member2, project: api.ProjectDefaultName, pool: "pool1", owner: "member2"},
		{member: member2, project: api.ProjectDefaultName, pool: "remote", owner: "remote"},
	}

	for _, view := range views {
		tx.NodeID(view.member)

		backup, err := tx.GetStoragePoolVolumeBackup(ctx, view.project, view.pool, "v/backup0")
		require.NoError(t, err, view.owner)
		require.Equal(t, volumeIDs[view.owner], backup.VolumeID, view.owner)

		backups, err := tx.GetStoragePoolVolumeBackups(ctx, view.project, "v", poolIDs[view.pool])
		require.NoError(t, err, view.owner)
		require.Len(t, backups, 1, view.owner)
		require.Equal(t, volumeIDs[view.owner], backups[0].VolumeID, view.owner)

		names, err := tx.GetStoragePoolVolumeBackupsNames(ctx, view.project, "v", poolIDs[view.pool])
		require.NoError(t, err, view.owner)
		require.Equal(t, []string{"v/backup0"}, names, view.owner)
	}

	tx.NodeID(localID)

	// Backups of another member's or another type's volume aren't found here.
	require.NoError(t, tx.CreateStoragePoolVolumeBackup(ctx, db.StoragePoolVolumeBackup{VolumeID: volumeIDs["member2"], Name: "v/backup1", CreationDate: time.Now()}))
	for _, name := range []string{"v/backup1", "v/container"} {
		_, err = tx.GetStoragePoolVolumeBackup(ctx, api.ProjectDefaultName, "pool1", name)
		require.True(t, api.StatusErrorCheck(err, http.StatusNotFound), "%s: %v", name, err)
	}

	// Backup names stay unique per volume.
	err = tx.CreateStoragePoolVolumeBackup(ctx, db.StoragePoolVolumeBackup{VolumeID: volumeIDs["local"], Name: "v/backup0", CreationDate: time.Now()})
	require.ErrorIs(t, err, db.ErrAlreadyDefined)
}
