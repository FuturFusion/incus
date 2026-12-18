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
	"github.com/lxc/incus/v7/shared/api"
)

// newBucketBackupScopeTx returns a transaction with buckets "logs" that the schema allows side by side, keyed by owner, and the member IDs.
func newBucketBackupScopeTx(t *testing.T) (*db.ClusterTx, map[string]int64, map[string]int64) {
	tx, cleanup := db.NewTestClusterTx(t)
	t.Cleanup(cleanup)

	ctx := context.Background()
	members := map[string]int64{"local": tx.GetNodeID()}

	_, err := cluster.CreateProject(ctx, tx.Tx(), cluster.Project{Name: "p2"})
	require.NoError(t, err)

	for name, address := range map[string]string{"member2": "192.0.2.2:8443", "member3": "192.0.2.3:8443"} {
		members[name], err = tx.CreateNode(name, address)
		require.NoError(t, err)
	}

	poolIDs := map[string]int64{}
	for _, pool := range []string{"local", "remote1", "remote2"} {
		poolIDs[pool], err = tx.CreateStoragePool(ctx, pool, "", "dir", nil)
		require.NoError(t, err)
	}

	owners := []struct {
		name    string
		project string
		pool    string
		member  string
	}{
		{name: "local", project: api.ProjectDefaultName, pool: "local", member: "local"},
		{name: "member2", project: api.ProjectDefaultName, pool: "local", member: "member2"},
		{name: "remote1", project: api.ProjectDefaultName, pool: "remote1"},
		{name: "p2", project: "p2", pool: "remote2"},
	}

	buckets := map[string]int64{}
	for _, o := range owners {
		if o.member != "" {
			tx.NodeID(members[o.member])
		}

		buckets[o.name], err = tx.CreateStoragePoolBucket(ctx, poolIDs[o.pool], o.project, o.member != "", api.StorageBucketsPost{Name: "logs"})
		require.NoError(t, err, o.name)
	}

	tx.NodeID(members["local"])

	return tx, buckets, members
}

// TestStoragePoolBucketBackupsCreate checks that bucket backup names are unique per bucket.
func TestStoragePoolBucketBackupsCreate(t *testing.T) {
	tx, buckets, _ := newBucketBackupScopeTx(t)
	ctx := context.Background()

	for _, owner := range []string{"local", "member2", "remote1", "p2"} {
		err := tx.CreateStoragePoolBucketBackup(ctx, db.StoragePoolBucketBackup{BucketID: buckets[owner], Name: "logs/backup0", CreationDate: time.Now()})
		require.NoError(t, err, owner)
	}

	err := tx.CreateStoragePoolBucketBackup(ctx, db.StoragePoolBucketBackup{BucketID: buckets["p2"], Name: "logs/backup0", CreationDate: time.Now()})
	require.ErrorIs(t, err, db.ErrAlreadyDefined)
}

// TestStoragePoolBucketBackupsCreateLookupError checks that a failed name lookup isn't taken for a free name.
func TestStoragePoolBucketBackupsCreateLookupError(t *testing.T) {
	tx, buckets, _ := newBucketBackupScopeTx(t)

	canceled, cancel := context.WithCancel(context.Background())
	cancel()

	err := tx.CreateStoragePoolBucketBackup(canceled, db.StoragePoolBucketBackup{BucketID: buckets["local"], Name: "logs/canceled", CreationDate: time.Now()})
	require.ErrorIs(t, err, context.Canceled)

	var count int
	require.NoError(t, tx.Tx().QueryRowContext(context.Background(), "SELECT COUNT(*) FROM storage_buckets_backups WHERE name = 'logs/canceled'").Scan(&count))
	require.Equal(t, 0, count)
}

// TestStoragePoolBucketBackupsGet checks that a bucket backup is looked up within the bucket of the project and pool on this member or the pool.
func TestStoragePoolBucketBackupsGet(t *testing.T) {
	tx, buckets, members := newBucketBackupScopeTx(t)
	ctx := context.Background()

	// The schema allows a backup of the same name in each bucket.
	backupIDs := map[int64]int64{}
	for _, bucketID := range buckets {
		result, err := tx.Tx().ExecContext(ctx, "INSERT INTO storage_buckets_backups (storage_bucket_id, name, creation_date, expiry_date) VALUES (?, 'logs/backup0', ?, 0)", bucketID, time.Now().Unix())
		require.NoError(t, err)

		backupIDs[bucketID], err = result.LastInsertId()
		require.NoError(t, err)
	}

	views := []struct {
		member  string
		project string
		pool    string
		owner   string
	}{
		{member: "local", project: api.ProjectDefaultName, pool: "local", owner: "local"},
		{member: "member2", project: api.ProjectDefaultName, pool: "local", owner: "member2"},
		{member: "local", project: api.ProjectDefaultName, pool: "remote1", owner: "remote1"},
		{member: "member2", project: api.ProjectDefaultName, pool: "remote1", owner: "remote1"},
		{member: "local", project: "p2", pool: "remote2", owner: "p2"},
		{member: "member3", project: api.ProjectDefaultName, pool: "local"},
	}

	for _, view := range views {
		tx.NodeID(members[view.member])

		backup, err := tx.GetStoragePoolBucketBackup(ctx, view.project, view.pool, "logs/backup0")
		if view.owner == "" {
			require.True(t, api.StatusErrorCheck(err, http.StatusNotFound), "%s/%s on %s: %v", view.project, view.pool, view.member, err)
			continue
		}

		require.NoError(t, err)
		require.Equal(t, buckets[view.owner], backup.BucketID, "%s/%s on %s", view.project, view.pool, view.member)
		require.Equal(t, backupIDs[buckets[view.owner]], int64(backup.ID), "%s/%s on %s", view.project, view.pool, view.member)
	}
}
