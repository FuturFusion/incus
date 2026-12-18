//go:build linux && cgo && !agent

package storage

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/auth"
	"github.com/lxc/incus/v7/internal/server/backup"
	backupConfig "github.com/lxc/incus/v7/internal/server/backup/config"
	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/internal/server/events"
	"github.com/lxc/incus/v7/internal/server/state"
	"github.com/lxc/incus/v7/internal/server/storage/drivers"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/logger"
)

var errIssue446Authorizer = errors.New("Authorizer sentinel")

// issue446Recorder allows everything and records the buckets added to and deleted from it.
type issue446Recorder struct {
	auth.Authorizer

	mu        sync.Mutex
	calls     []string
	addErr    error
	deleteErr error
}

// AddStorageBucket records the added bucket.
func (r *issue446Recorder) AddStorageBucket(_ context.Context, projectName string, poolName string, bucketName string, location string) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.calls = append(r.calls, "add "+auth.ObjectStorageBucket(projectName, poolName, bucketName, location).String())

	return r.addErr
}

// DeleteStorageBucket records the deleted bucket.
func (r *issue446Recorder) DeleteStorageBucket(_ context.Context, projectName string, poolName string, bucketName string, location string) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.calls = append(r.calls, "delete "+auth.ObjectStorageBucket(projectName, poolName, bucketName, location).String())

	return r.deleteErr
}

// recorded returns a copy of the recorded calls.
func (r *issue446Recorder) recorded() []string {
	r.mu.Lock()
	defer r.mu.Unlock()

	return append([]string{}, r.calls...)
}

// newIssue446Pool returns the real dir pool "dirpool" of a state whose authorizer is a recorder.
func newIssue446Pool(t *testing.T, clustered bool) (*state.State, Pool, *issue446Recorder) {
	t.Helper()

	t.Setenv("INCUS_DIR", t.TempDir())

	s, cleanup := state.NewTestState(t)
	t.Cleanup(cleanup)
	s.Events = events.NewServer(false, false, nil)

	if clustered {
		s.ServerClustered = true
		s.ServerName = "node1"
	}

	allow, err := auth.LoadAuthorizer(context.Background(), auth.DriverAllow, logger.Log, nil)
	require.NoError(t, err)

	rec := &issue446Recorder{Authorizer: allow}
	s.Authorizer = rec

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
	require.NoError(t, os.MkdirAll(filepath.Join(drivers.GetPoolMountPath("dirpool"), "buckets"), 0o700))

	pool, err := LoadByName(s, "dirpool")
	require.NoError(t, err)

	return s, pool, rec
}

// issue446BucketExists reports whether bucket1 has a record in the default project.
func issue446BucketExists(t *testing.T, s *state.State, pool Pool) bool {
	t.Helper()

	var found bool
	err := s.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		_, err := tx.GetStoragePoolBucket(ctx, pool.ID(), api.ProjectDefaultName, true, "bucket1")
		if api.StatusErrorCheck(err, 404) {
			return nil
		}

		found = err == nil

		return err
	})
	require.NoError(t, err)

	return found
}

// issue446BucketPath returns the storage path of bucket1 in the default project.
func issue446BucketPath() string {
	return drivers.GetVolumeMountPath("dirpool", drivers.VolumeTypeBucket, "default_bucket1")
}

// TestIssue446BucketAuthorizer checks that a bucket is registered with the authorizer when created and removed when deleted.
func TestIssue446BucketAuthorizer(t *testing.T) {
	for _, clustered := range []bool{false, true} {
		name := "standalone"
		location := ""
		if clustered {
			name = "clustered_local"
			location = "node1"
		}

		t.Run(name, func(t *testing.T) {
			s, pool, rec := newIssue446Pool(t, clustered)
			object := auth.ObjectStorageBucket(api.ProjectDefaultName, "dirpool", "bucket1", location).String()

			err := pool.CreateBucket(api.ProjectDefaultName, api.StorageBucketsPost{Name: "bucket1"}, nil)
			require.NoError(t, err)
			require.Equal(t, []string{"add " + object}, rec.recorded())

			err = pool.DeleteBucket(api.ProjectDefaultName, "bucket1", nil)
			require.NoError(t, err)
			require.Equal(t, []string{"add " + object, "delete " + object}, rec.recorded())
			require.False(t, issue446BucketExists(t, s, pool))
		})
	}

	t.Run("restore_rollback", func(t *testing.T) {
		s, pool, rec := newIssue446Pool(t, false)
		object := auth.ObjectStorageBucket(api.ProjectDefaultName, "dirpool", "bucket1", "").String()

		optimized := false
		info := backup.Info{
			Project:          api.ProjectDefaultName,
			Name:             "bucket1",
			Pool:             "dirpool",
			Backend:          "dir",
			OptimizedStorage: &optimized,
			OptimizedHeader:  &optimized,
			Type:             backup.TypeBucket,
			Config: &backupConfig.Config{
				Bucket:     &api.StorageBucket{Name: "bucket1"},
				BucketKeys: []*api.StorageBucketKey{nil},
			},
		}

		// The restore fails right after creating the bucket, which its rollback deletes again.
		err := pool.CreateBucketFromBackup(info, bytes.NewReader(nil), nil)
		require.ErrorContains(t, err, "Bad bucket key found in index")
		require.Equal(t, []string{"add " + object, "delete " + object}, rec.recorded())
		require.False(t, issue446BucketExists(t, s, pool))
		requireIssue443NoPath(t, issue446BucketPath())
	})

	t.Run("add_error", func(t *testing.T) {
		s, pool, rec := newIssue446Pool(t, false)
		rec.addErr = errIssue446Authorizer

		err := pool.CreateBucket(api.ProjectDefaultName, api.StorageBucketsPost{Name: "bucket1"}, nil)
		require.NoError(t, err)
		require.Len(t, rec.recorded(), 1)
		require.True(t, issue446BucketExists(t, s, pool))
		require.DirExists(t, issue446BucketPath())
	})

	t.Run("delete_error", func(t *testing.T) {
		s, pool, rec := newIssue446Pool(t, false)
		rec.deleteErr = errIssue446Authorizer

		err := pool.CreateBucket(api.ProjectDefaultName, api.StorageBucketsPost{Name: "bucket1"}, nil)
		require.NoError(t, err)

		err = pool.DeleteBucket(api.ProjectDefaultName, "bucket1", nil)
		require.NoError(t, err)
		require.Len(t, rec.recorded(), 2)
		require.False(t, issue446BucketExists(t, s, pool))
		requireIssue443NoPath(t, issue446BucketPath())
	})

	t.Run("create_fails", func(t *testing.T) {
		s, pool, rec := newIssue446Pool(t, false)

		// A directory already in the way makes the storage creation fail.
		sentinel := filepath.Join(issue446BucketPath(), "sentinel")
		require.NoError(t, os.MkdirAll(issue446BucketPath(), 0o700))
		require.NoError(t, os.WriteFile(sentinel, []byte("kept"), 0o600))

		err := pool.CreateBucket(api.ProjectDefaultName, api.StorageBucketsPost{Name: "bucket1"}, nil)
		require.Error(t, err)
		require.Empty(t, rec.recorded())
		require.False(t, issue446BucketExists(t, s, pool))
		require.FileExists(t, sentinel)
	})
}
