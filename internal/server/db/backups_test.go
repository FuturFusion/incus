//go:build linux && cgo && !agent

package db_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/db"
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
