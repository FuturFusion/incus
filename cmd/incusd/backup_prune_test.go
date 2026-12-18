package main

import (
	"context"
	"database/sql"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/suite"

	"github.com/lxc/incus/v7/internal/server/db"
	dbCluster "github.com/lxc/incus/v7/internal/server/db/cluster"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/project"
	"github.com/lxc/incus/v7/internal/server/state"
	internalUtil "github.com/lxc/incus/v7/internal/util"
	"github.com/lxc/incus/v7/shared/api"
)

type backupPruneTestSuite struct {
	daemonTestSuite
}

func TestBackupPrune(t *testing.T) {
	suite.Run(t, &backupPruneTestSuite{})
}

// backupPruneRow is a stored backup with its own parent, and whether the prune must keep it.
type backupPruneRow struct {
	name    string // Parent name; the backup is "<name>/b".
	member  string // Parent's member: "none" (this member), "member2", or "" for a pool-wide parent.
	file    bool   // Whether the backup file is on this member.
	future  bool   // Whether the backup expires in the future.
	sibling bool   // Whether the parent also has an unexpired backup "<name>/s" with a file.
	kept    bool   // Whether the prune must keep the record (and the file).
}

// backupPruneKind creates and observes the backups of one kind.
type backupPruneKind struct {
	createParent func(ctx context.Context, tx *db.ClusterTx, name string, member string) (int64, error)
	createBackup func(ctx context.Context, tx *db.ClusterTx, parentID int64, fullName string, created time.Time, expiry time.Time) error
	getParentID  func(ctx context.Context, tx *db.ClusterTx, fullName string) (int64, error)
	path         func(fullName string) string
	prune        func(ctx context.Context, s *state.State) error
}

// setNodeID moves a parent row to the given member with the update query, or makes it pool-wide for an empty member.
func setNodeID(ctx context.Context, tx *db.ClusterTx, update string, id int64, member string) error {
	if member == "none" {
		return nil
	}

	var nodeID any
	if member != "" {
		node, err := tx.GetNodeByName(ctx, member)
		if err != nil {
			return err
		}

		nodeID = node.ID
	}

	_, err := tx.Tx().ExecContext(ctx, update, nodeID, id)

	return err
}

var backupPruneInstances = backupPruneKind{
	createParent: func(ctx context.Context, tx *db.ClusterTx, name string, member string) (int64, error) {
		return dbCluster.CreateInstance(ctx, tx.Tx(), dbCluster.Instance{Project: api.ProjectDefaultName, Name: name, Node: member, Type: instancetype.Container, Architecture: 1, CreationDate: time.Now()})
	},
	createBackup: func(ctx context.Context, tx *db.ClusterTx, parentID int64, fullName string, created time.Time, expiry time.Time) error {
		return tx.CreateInstanceBackup(ctx, db.InstanceBackup{InstanceID: int(parentID), Name: fullName, CreationDate: created, ExpiryDate: expiry})
	},
	getParentID: func(ctx context.Context, tx *db.ClusterTx, fullName string) (int64, error) {
		b, err := tx.GetInstanceBackup(ctx, api.ProjectDefaultName, fullName)

		return int64(b.InstanceID), err
	},
	path: func(fullName string) string {
		return internalUtil.VarPath("backups", "instances", project.Instance(api.ProjectDefaultName, fullName))
	},
	prune: pruneExpiredInstanceBackups,
}

var backupPruneVolumes = backupPruneKind{
	createParent: func(ctx context.Context, tx *db.ClusterTx, name string, member string) (int64, error) {
		poolID, err := tx.GetStoragePoolID(ctx, daemonTestSuiteDefaultStoragePool)
		if err != nil {
			return -1, err
		}

		volID, err := tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, name, "", db.StoragePoolVolumeTypeCustom, poolID, map[string]string{}, db.StoragePoolVolumeContentTypeFS, time.Now())
		if err != nil {
			return -1, err
		}

		return volID, setNodeID(ctx, tx, "UPDATE storage_volumes SET node_id = ? WHERE id = ?", volID, member)
	},
	createBackup: func(ctx context.Context, tx *db.ClusterTx, parentID int64, fullName string, created time.Time, expiry time.Time) error {
		return tx.CreateStoragePoolVolumeBackup(ctx, db.StoragePoolVolumeBackup{VolumeID: parentID, Name: fullName, CreationDate: created, ExpiryDate: expiry})
	},
	getParentID: func(ctx context.Context, tx *db.ClusterTx, fullName string) (int64, error) {
		// Read the record on any member: GetStoragePoolVolumeBackup only sees this member's and pool-wide volumes.
		var volumeID int64
		err := tx.Tx().QueryRowContext(ctx, "SELECT storage_volume_id FROM storage_volumes_backups WHERE name=?", fullName).Scan(&volumeID)
		if errors.Is(err, sql.ErrNoRows) {
			return -1, api.StatusErrorf(http.StatusNotFound, "Storage volume backup not found")
		}

		return volumeID, err
	},
	path: func(fullName string) string {
		return internalUtil.VarPath("backups", "custom", daemonTestSuiteDefaultStoragePool, project.StorageVolume(api.ProjectDefaultName, fullName))
	},
	prune: pruneExpiredStorageVolumeBackups,
}

var backupPruneBuckets = backupPruneKind{
	createParent: func(ctx context.Context, tx *db.ClusterTx, name string, member string) (int64, error) {
		poolID, err := tx.GetStoragePoolID(ctx, daemonTestSuiteDefaultStoragePool)
		if err != nil {
			return -1, err
		}

		bucketID, err := tx.CreateStoragePoolBucket(ctx, poolID, api.ProjectDefaultName, true, api.StorageBucketsPost{Name: name})
		if err != nil {
			return -1, err
		}

		return bucketID, setNodeID(ctx, tx, "UPDATE storage_buckets SET node_id = ? WHERE id = ?", bucketID, member)
	},
	createBackup: func(ctx context.Context, tx *db.ClusterTx, parentID int64, fullName string, created time.Time, expiry time.Time) error {
		return tx.CreateStoragePoolBucketBackup(ctx, db.StoragePoolBucketBackup{BucketID: parentID, Name: fullName, CreationDate: created, ExpiryDate: expiry})
	},
	getParentID: func(ctx context.Context, tx *db.ClusterTx, fullName string) (int64, error) {
		// Read the record on any member: GetStoragePoolBucketBackup only sees this member's and pool-wide buckets.
		var bucketID int64
		err := tx.Tx().QueryRowContext(ctx, "SELECT storage_bucket_id FROM storage_buckets_backups WHERE name=?", fullName).Scan(&bucketID)
		if errors.Is(err, sql.ErrNoRows) {
			return -1, api.StatusErrorf(http.StatusNotFound, "Storage bucket backup not found")
		}

		return bucketID, err
	},
	path: func(fullName string) string {
		return internalUtil.VarPath("backups", "buckets", daemonTestSuiteDefaultStoragePool, project.StorageBucket(api.ProjectDefaultName, fullName))
	},
	prune: pruneExpiredStorageBucketBackups,
}

// checkPrune creates the rows, runs the kind's prune and checks which records and files it kept.
func (s *backupPruneTestSuite) checkPrune(kind backupPruneKind, rows []backupPruneRow) {
	parentIDs := make([]int64, len(rows))
	err := s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		for i, row := range rows {
			var err error
			parentIDs[i], err = kind.createParent(ctx, tx, row.name, row.member)
			if err != nil {
				return err
			}

			expiry := time.Now().Add(-time.Minute)
			if row.future {
				expiry = time.Now().Add(time.Hour)
			}

			err = kind.createBackup(ctx, tx, parentIDs[i], row.name+"/b", time.Now().Add(-time.Hour), expiry)
			if err != nil {
				return err
			}

			if row.sibling {
				err = kind.createBackup(ctx, tx, parentIDs[i], row.name+"/s", time.Now().Add(-time.Hour), time.Now().Add(time.Hour))
				if err != nil {
					return err
				}
			}
		}

		return nil
	})
	s.Require().NoError(err)

	writeFile := func(fullName string) {
		path := kind.path(fullName)
		s.Require().NoError(os.MkdirAll(filepath.Dir(path), 0o700))
		s.Require().NoError(os.WriteFile(path, []byte(fullName), 0o600))
	}

	for _, row := range rows {
		if row.file {
			writeFile(row.name + "/b")
		}

		if row.sibling {
			writeFile(row.name + "/s")
		}
	}

	s.Require().NoError(kind.prune(context.Background(), s.d.State()))

	// Check every row, so that a failure lists all the wrongly pruned or kept backups.
	for i, row := range rows {
		var parentID int64
		err := s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
			var err error
			parentID, err = kind.getParentID(ctx, tx, row.name+"/b")

			return err
		})
		if row.kept {
			s.NoError(err, "%s: record not kept", row.name)
			s.Equal(parentIDs[i], parentID, row.name)
		} else {
			s.True(api.StatusErrorCheck(err, http.StatusNotFound), "%s: record not pruned: %v", row.name, err)
		}

		content, err := os.ReadFile(kind.path(row.name + "/b"))
		if row.file && row.kept {
			s.NoError(err, "%s: file not kept", row.name)
			s.Equal(row.name+"/b", string(content), row.name)
		} else {
			s.ErrorIs(err, os.ErrNotExist, "%s: file not pruned", row.name)
		}
	}
}

// checkPrunePhases runs the standalone, single-member cluster and two-member rows of a kind.
func (s *backupPruneTestSuite) checkPrunePhases(kind backupPruneKind, standalone []backupPruneRow, single []backupPruneRow, twoMembers []backupPruneRow) {
	// A standalone server holds every backup file, so it prunes records without a file.
	s.checkPrune(kind, standalone)

	// A cluster member, even the only one, prunes such a record only when it holds the file.
	err := s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		_, err := tx.Tx().ExecContext(ctx, "UPDATE nodes SET address = ? WHERE id = ?", "192.0.2.1:8443", tx.GetNodeID())

		return err
	})
	s.Require().NoError(err)

	s.checkPrune(kind, single)

	err = s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		_, err := tx.CreateNode("member2", "192.0.2.2:8443")

		return err
	})
	s.Require().NoError(err)

	s.checkPrune(kind, twoMembers)
}

// TestPruneExpiredInstanceBackups checks that only the member holding an instance backup's file prunes it.
func (s *backupPruneTestSuite) TestPruneExpiredInstanceBackups() {
	s.checkPrunePhases(backupPruneInstances,
		[]backupPruneRow{{name: "standalone", member: "none"}},
		[]backupPruneRow{{name: "single", member: "none", kept: true}},
		[]backupPruneRow{
			{name: "remote", member: "member2", kept: true},
			{name: "local", member: "none", kept: true},
			{name: "evacuated", member: "member2", file: true},
			{name: "held", member: "none", file: true},
			{name: "future", member: "none", file: true, future: true, kept: true},
			{name: "sibling", member: "none", sibling: true, kept: true},
		})
}

// TestPruneExpiredStorageVolumeBackups checks that a pool-wide volume's backup is pruned only by the member holding its file.
func (s *backupPruneTestSuite) TestPruneExpiredStorageVolumeBackups() {
	s.checkPrunePhases(backupPruneVolumes,
		[]backupPruneRow{{name: "standalone"}},
		[]backupPruneRow{{name: "single", kept: true}},
		[]backupPruneRow{
			{name: "pool", kept: true},
			{name: "poolheld", file: true},
			{name: "local", member: "none"},
			{name: "localheld", member: "none", file: true},
			{name: "remote", member: "member2", kept: true},
			{name: "remoteheld", member: "member2", file: true, kept: true},
			{name: "future", file: true, future: true, kept: true},
			{name: "sibling", sibling: true, kept: true},
		})
}

// TestPruneExpiredStorageBucketBackups checks that a bucket backup is pruned only by its bucket's member or the member holding its file.
func (s *backupPruneTestSuite) TestPruneExpiredStorageBucketBackups() {
	s.checkPrunePhases(backupPruneBuckets,
		[]backupPruneRow{{name: "standalone"}},
		[]backupPruneRow{{name: "single", kept: true}},
		[]backupPruneRow{
			{name: "pool", kept: true},
			{name: "poolheld", file: true},
			{name: "local", member: "none"},
			{name: "localheld", member: "none", file: true},
			{name: "remote", member: "member2", kept: true},
			{name: "remoteheld", member: "member2", file: true, kept: true},
			{name: "future", file: true, future: true, kept: true},
			{name: "sibling", sibling: true, kept: true},
		})
}
