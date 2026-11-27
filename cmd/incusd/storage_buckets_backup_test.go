package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/suite"

	"github.com/lxc/incus/v7/internal/server/backup"
	"github.com/lxc/incus/v7/internal/server/db"
	dbCluster "github.com/lxc/incus/v7/internal/server/db/cluster"
	"github.com/lxc/incus/v7/internal/server/db/operationtype"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/project"
	"github.com/lxc/incus/v7/internal/server/request"
	"github.com/lxc/incus/v7/internal/server/response"
	storagePools "github.com/lxc/incus/v7/internal/server/storage"
	internalUtil "github.com/lxc/incus/v7/internal/util"
	"github.com/lxc/incus/v7/shared/api"
)

type storageBucketBackupTestSuite struct {
	daemonTestSuite
}

// TestStorageBucketBackups checks that the bucket backup API acts on the requested backup by its full name.
func TestStorageBucketBackups(t *testing.T) {
	suite.Run(t, &storageBucketBackupTestSuite{})
}

// createPool creates a dir pool record, a real pool with bucket support while MockMode is off.
func (s *storageBucketBackupTestSuite) createPool(poolName string) {
	_, err := dbStoragePoolCreateAndUpdateCache(context.Background(), s.d.State(), poolName, "", "dir", map[string]string{"source": s.T().TempDir()})
	s.Require().NoError(err)
}

// createBucket creates a bucket on this member, on another member, or pool-wide for an empty member.
func (s *storageBucketBackupTestSuite) createBucket(projectName string, poolName string, bucketName string, member string) int64 {
	var bucketID int64

	err := s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		poolID, err := tx.GetStoragePoolID(ctx, poolName)
		if err != nil {
			return err
		}

		bucketID, err = tx.CreateStoragePoolBucket(ctx, poolID, projectName, false, api.StorageBucketsPost{Name: bucketName})
		if err != nil {
			return err
		}

		if member == "" {
			return nil
		}

		node, err := tx.GetNodeByName(ctx, member)
		if err != nil {
			return err
		}

		_, err = tx.Tx().ExecContext(ctx, "UPDATE storage_buckets SET node_id = ? WHERE id = ?", node.ID, bucketID)

		return err
	})
	s.Require().NoError(err)

	return bucketID
}

// archivePath returns the path of a bucket backup's archive.
func (s *storageBucketBackupTestSuite) archivePath(projectName string, poolName string, fullName string) string {
	return internalUtil.VarPath("backups", "buckets", poolName, project.StorageBucket(projectName, fullName))
}

// writeArchive writes an archive holding the given content.
func (s *storageBucketBackupTestSuite) writeArchive(path string, content string) {
	s.Require().NoError(os.MkdirAll(filepath.Dir(path), 0o700))
	s.Require().NoError(os.WriteFile(path, []byte(content), 0o600))
}

// createBackup creates a backup record and, if asked, its archive holding its full name.
func (s *storageBucketBackupTestSuite) createBackup(projectName string, poolName string, bucketID int64, fullName string, archive bool) {
	err := s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		return tx.CreateStoragePoolBucketBackup(ctx, db.StoragePoolBucketBackup{BucketID: bucketID, Name: fullName, CreationDate: time.Now(), ExpiryDate: time.Now().Add(time.Hour)})
	})
	s.Require().NoError(err)

	if archive {
		s.writeArchive(s.archivePath(projectName, poolName, fullName), fullName)
	}
}

// archive returns an archive's content, or "<missing>" if its path does not exist.
func (s *storageBucketBackupTestSuite) archive(projectName string, poolName string, fullName string) string {
	content, err := os.ReadFile(s.archivePath(projectName, poolName, fullName))
	if os.IsNotExist(err) {
		return "<missing>"
	}

	s.NoError(err)
	return string(content)
}

// backupRows returns the names of all bucket backup records, by ID.
func (s *storageBucketBackupTestSuite) backupRows() map[int]string {
	rows := map[int]string{}

	err := s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		result, err := tx.Tx().QueryContext(ctx, "SELECT id, name FROM storage_buckets_backups")
		if err != nil {
			return err
		}

		defer func() { _ = result.Close() }()

		for result.Next() {
			var id int
			var name string

			err = result.Scan(&id, &name)
			if err != nil {
				return err
			}

			rows[id] = name
		}

		return result.Err()
	})
	s.Require().NoError(err)

	return rows
}

// backupID returns the ID of the bucket backup record with the given full name.
func (s *storageBucketBackupTestSuite) backupID(fullName string) int {
	for id, name := range s.backupRows() {
		if name == fullName {
			return id
		}
	}

	s.Require().Fail("Missing backup record", fullName)

	return -1
}

// seed creates the dir pool "bpool" with the buckets "alpha" (backups "alpha/beta" and "alpha/keep") and "beta" (backup "beta/b0").
func (s *storageBucketBackupTestSuite) seed() {
	s.createPool("bpool")

	alpha := s.createBucket(api.ProjectDefaultName, "bpool", "alpha", s.d.State().ServerName)
	beta := s.createBucket(api.ProjectDefaultName, "bpool", "beta", s.d.State().ServerName)
	s.createBackup(api.ProjectDefaultName, "bpool", alpha, "alpha/beta", true)
	s.createBackup(api.ProjectDefaultName, "bpool", alpha, "alpha/keep", true)
	s.createBackup(api.ProjectDefaultName, "bpool", beta, "beta/b0", true)
}

// call runs an API handler against the real pools and waits for its operation, if any.
func (s *storageBucketBackupTestSuite) call(handler func(d *Daemon, r *http.Request) response.Response, method string, url string, body string, values map[string]string) (int, string, operationtype.Type, error) {
	req := httptest.NewRequest(method, url, strings.NewReader(body))
	for key, value := range values {
		req.SetPathValue(key, value)
	}

	resp := func() response.Response {
		s.d.os.MockMode = false
		defer func() { s.d.os.MockMode = true }()

		return handler(s.d, req)
	}()

	rec := httptest.NewRecorder()
	s.Require().NoError(resp.Render(rec))

	if rec.Code != http.StatusAccepted {
		return rec.Code, rec.Body.String(), -1, nil
	}

	op, err := operations.OperationGetInternal(resp.String())
	s.Require().NoError(err)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	return rec.Code, rec.Body.String(), op.Type(), op.Wait(ctx)
}

// values returns the path values of a bucket backup request.
func (s *storageBucketBackupTestSuite) values(poolName string, bucketName string, backupName string) map[string]string {
	return map[string]string{"poolName": poolName, "bucketName": bucketName, "backupName": backupName}
}

// TestDeleteSiblings checks that a delete removes only the requested backup, not a bucket named like it.
func (s *storageBucketBackupTestSuite) TestDeleteSiblings() {
	s.seed()

	code, _, _, err := s.call(storagePoolBucketBackupDelete, "DELETE", "/1.0/storage-pools/bpool/buckets/alpha/backups/beta", "", s.values("bpool", "alpha", "beta"))
	s.Equal(http.StatusAccepted, code)
	s.NoError(err)

	s.ElementsMatch([]string{"alpha/keep", "beta/b0"}, s.names(s.backupRows()))
	s.Equal("<missing>", s.archive(api.ProjectDefaultName, "bpool", "alpha/beta"))
	s.Equal("alpha/keep", s.archive(api.ProjectDefaultName, "bpool", "alpha/keep"))
	s.Equal("beta/b0", s.archive(api.ProjectDefaultName, "bpool", "beta/b0"))
}

// TestDeleteLast checks that deleting a bucket's last backup also removes its empty backups directory.
func (s *storageBucketBackupTestSuite) TestDeleteLast() {
	s.seed()

	code, _, _, err := s.call(storagePoolBucketBackupDelete, "DELETE", "/1.0/storage-pools/bpool/buckets/beta/backups/b0", "", s.values("bpool", "beta", "b0"))
	s.Equal(http.StatusAccepted, code)
	s.NoError(err)

	s.ElementsMatch([]string{"alpha/beta", "alpha/keep"}, s.names(s.backupRows()))
	s.NoDirExists(filepath.Dir(s.archivePath(api.ProjectDefaultName, "bpool", "beta/b0")))
	s.Equal("alpha/beta", s.archive(api.ProjectDefaultName, "bpool", "alpha/beta"))
	s.Equal("alpha/keep", s.archive(api.ProjectDefaultName, "bpool", "alpha/keep"))
}

// TestDeleteMissingArchive checks that a backup whose archive is gone can still be deleted.
func (s *storageBucketBackupTestSuite) TestDeleteMissingArchive() {
	s.seed()
	gamma := s.createBucket(api.ProjectDefaultName, "bpool", "gamma", "")
	s.createBackup(api.ProjectDefaultName, "bpool", gamma, "gamma/g0", false)

	code, _, _, err := s.call(storagePoolBucketBackupDelete, "DELETE", "/1.0/storage-pools/bpool/buckets/gamma/backups/g0", "", s.values("bpool", "gamma", "g0"))
	s.Equal(http.StatusAccepted, code)
	s.NoError(err)

	s.ElementsMatch([]string{"alpha/beta", "alpha/keep", "beta/b0"}, s.names(s.backupRows()))
}

// TestRename checks that a rename moves only the requested backup and renames its record.
func (s *storageBucketBackupTestSuite) TestRename() {
	s.seed()
	id := s.backupID("alpha/beta")

	code, _, opType, err := s.call(storagePoolBucketBackupPost, "POST", "/1.0/storage-pools/bpool/buckets/alpha/backups/beta", `{"name": "gamma"}`, s.values("bpool", "alpha", "beta"))
	s.Equal(http.StatusAccepted, code)
	s.NoError(err)
	s.Equal(operationtype.BucketBackupRename, opType)

	s.Equal("alpha/gamma", s.backupRows()[id])
	s.ElementsMatch([]string{"alpha/gamma", "alpha/keep", "beta/b0"}, s.names(s.backupRows()))
	s.Equal("alpha/beta", s.archive(api.ProjectDefaultName, "bpool", "alpha/gamma"))
	s.Equal("<missing>", s.archive(api.ProjectDefaultName, "bpool", "alpha/beta"))
	s.Equal("alpha/keep", s.archive(api.ProjectDefaultName, "bpool", "alpha/keep"))
	s.Equal("beta/b0", s.archive(api.ProjectDefaultName, "bpool", "beta/b0"))

	code, body, _, _ := s.call(storagePoolBucketBackupGet, "GET", "/1.0/storage-pools/bpool/buckets/alpha/backups/gamma", "", s.values("bpool", "alpha", "gamma"))
	s.Equal(http.StatusOK, code)
	s.Equal("gamma", s.rendered(body).Name)
}

// TestRenameNoVictimDirectory checks a rename when no bucket is named like the backup.
func (s *storageBucketBackupTestSuite) TestRenameNoVictimDirectory() {
	s.seed()

	code, _, _, err := s.call(storagePoolBucketBackupPost, "POST", "/1.0/storage-pools/bpool/buckets/alpha/backups/keep", `{"name": "kept"}`, s.values("bpool", "alpha", "keep"))
	s.Equal(http.StatusAccepted, code)
	s.NoError(err)

	s.ElementsMatch([]string{"alpha/beta", "alpha/kept", "beta/b0"}, s.names(s.backupRows()))
	s.Equal("alpha/keep", s.archive(api.ProjectDefaultName, "bpool", "alpha/kept"))
}

// renameConflict renames "alpha/beta" to newName and checks that nothing changed.
func (s *storageBucketBackupTestSuite) renameConflict(newName string) error {
	rows := s.backupRows()
	entry := backup.NewBucketBackup(s.d.State(), api.ProjectDefaultName, "bpool", "alpha", s.backupID("alpha/beta"), "alpha/beta", time.Now(), time.Now())

	err := entry.Rename(newName)

	s.Equal(rows, s.backupRows())
	s.Equal("alpha/beta", s.archive(api.ProjectDefaultName, "bpool", "alpha/beta"))
	s.Equal("alpha/keep", s.archive(api.ProjectDefaultName, "bpool", "alpha/keep"))
	s.Equal("beta/b0", s.archive(api.ProjectDefaultName, "bpool", "beta/b0"))

	return err
}

// TestRenameConflictSameBucket checks that a rename never overwrites another backup of the bucket.
func (s *storageBucketBackupTestSuite) TestRenameConflictSameBucket() {
	s.seed()

	err := s.renameConflict("alpha/keep")
	s.True(api.StatusErrorCheck(err, http.StatusConflict), "error: %v", err)
	s.EqualError(err, `Storage bucket backup "alpha/keep" already exists`)
}

// createProject creates a project with its own storage buckets.
func (s *storageBucketBackupTestSuite) createProject(projectName string) {
	err := s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		id, err := dbCluster.CreateProject(ctx, tx.Tx(), dbCluster.Project{Name: projectName})
		if err != nil {
			return err
		}

		return dbCluster.CreateProjectConfig(ctx, tx.Tx(), id, map[string]string{"features.storage.buckets": "true"})
	})
	s.Require().NoError(err)
}

// insertBackup adds a backup record directly, as the schema allows the same name in each bucket, and returns its ID.
func (s *storageBucketBackupTestSuite) insertBackup(bucketID int64, fullName string, expiry time.Time) int {
	var id int64
	err := s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		result, err := tx.Tx().ExecContext(ctx, "INSERT INTO storage_buckets_backups (storage_bucket_id, name, creation_date, expiry_date) VALUES (?, ?, ?, ?)", bucketID, fullName, time.Now().Unix(), expiry.Unix())
		if err != nil {
			return err
		}

		id, err = result.LastInsertId()
		return err
	})
	s.Require().NoError(err)

	return int(id)
}

// TestRenameOtherBucketName checks that a rename may use a name a bucket of another project and pool uses.
func (s *storageBucketBackupTestSuite) TestRenameOtherBucketName() {
	s.seed()
	s.createPool("opool")
	s.createProject("p2")

	other := s.createBucket("p2", "opool", "alpha", "")
	s.createBackup("p2", "opool", other, "alpha/other", true)
	expected := s.backupRows()
	expected[s.backupID("alpha/beta")] = "alpha/other"

	code, _, _, err := s.call(storagePoolBucketBackupPost, "POST", "/1.0/storage-pools/bpool/buckets/alpha/backups/beta", `{"name": "other"}`, s.values("bpool", "alpha", "beta"))
	s.Equal(http.StatusAccepted, code)
	s.NoError(err)

	s.Equal(expected, s.backupRows())
	s.Equal("<missing>", s.archive(api.ProjectDefaultName, "bpool", "alpha/beta"))
	s.Equal("alpha/beta", s.archive(api.ProjectDefaultName, "bpool", "alpha/other"))
	s.Equal("alpha/other", s.archive("p2", "opool", "alpha/other"))
}

// TestListMembers checks that a bucket lists only its own backups when another member has a bucket of the same name.
func (s *storageBucketBackupTestSuite) TestListMembers() {
	s.createPool("bpool")
	s.createMember2()
	local := s.createBucket(api.ProjectDefaultName, "bpool", "logs", s.d.State().ServerName)
	remote := s.createBucket(api.ProjectDefaultName, "bpool", "logs", "member2")
	s.createBackup(api.ProjectDefaultName, "bpool", local, "logs/a", false)
	s.createBackup(api.ProjectDefaultName, "bpool", remote, "logs/b", false)

	listURL := "/1.0/storage-pools/bpool/buckets/logs/backups?target=" + s.d.State().ServerName
	values := map[string]string{"poolName": "bpool", "bucketName": "logs"}

	code, body, _, _ := s.call(storagePoolBucketBackupsGet, "GET", listURL, "", values)
	s.Equal(http.StatusOK, code)

	var urls []string
	s.NoError(json.Unmarshal(s.metadata(body), &urls))
	s.Equal([]string{"/1.0/storage-pools/bpool/buckets/logs/backups/a"}, urls)

	code, body, _, _ = s.call(storagePoolBucketBackupsGet, "GET", listURL+"&recursion=1", "", values)
	s.Equal(http.StatusOK, code)

	var list []api.StorageBucketBackup
	s.NoError(json.Unmarshal(s.metadata(body), &list))
	s.Len(list, 1)

	// The bucket list with recursion=2 renders every member's buckets on this member.
	bucketsGet := func(d *Daemon, r *http.Request) response.Response {
		ctx := context.WithValue(r.Context(), request.CtxUsername, "root")
		ctx = context.WithValue(ctx, request.CtxProtocol, "unix")
		return storagePoolBucketsGet(d, r.WithContext(ctx))
	}

	code, body, _, _ = s.call(bucketsGet, "GET", "/1.0/storage-pools/bpool/buckets?recursion=2", "", map[string]string{"poolName": "bpool"})
	s.Equal(http.StatusOK, code)

	var buckets []api.StorageBucketFull
	s.NoError(json.Unmarshal(s.metadata(body), &buckets))

	names := map[string][]string{}
	for _, bucket := range buckets {
		for _, entry := range bucket.Backups {
			names[bucket.Location] = append(names[bucket.Location], entry.Name)
		}
	}

	s.Equal(map[string][]string{s.d.State().ServerName: {"a"}, "member2": {"b"}}, names)
}

// TestDefaultName checks that the default backup name and the creation only consider the bucket's own backups.
func (s *storageBucketBackupTestSuite) TestDefaultName() {
	s.createPool("bpool")
	s.createPool("opool")
	s.createPool("ppool")
	s.createMember2()
	s.createProject("p2")
	s.createBucket(api.ProjectDefaultName, "bpool", "logs", s.d.State().ServerName)

	// Same-named buckets on another member, on another pool and in another project.
	member2 := s.createBucket(api.ProjectDefaultName, "bpool", "logs", "member2")
	otherPool := s.createBucket(api.ProjectDefaultName, "opool", "logs", "")
	otherProject := s.createBucket("p2", "ppool", "logs", "")
	s.createBackup(api.ProjectDefaultName, "bpool", member2, "logs/backup7", false)
	s.createBackup(api.ProjectDefaultName, "opool", otherPool, "logs/backup8", false)
	s.createBackup("p2", "ppool", otherProject, "logs/backup0", false)
	rows := s.backupRows()

	// A file where the bucket's backups directory goes stops the creation at its archive.
	s.writeArchive(internalUtil.VarPath("backups", "buckets", "bpool", project.StorageBucket(api.ProjectDefaultName, "logs")), "blocker")

	code, body, _, err := s.call(storagePoolBucketBackupsPost, "POST", "/1.0/storage-pools/bpool/buckets/logs/backups?target="+s.d.State().ServerName, `{}`, map[string]string{"poolName": "bpool", "bucketName": "logs"})
	s.Equal(http.StatusAccepted, code)
	s.Contains(body, "/1.0/storage-pools/bpool/buckets/logs/backups/backup0")
	s.ErrorIs(err, syscall.ENOTDIR)
	s.Equal(rows, s.backupRows())
}

// TestCreateRollback checks that a failed creation removes only its own record when another bucket has a backup of that name.
func (s *storageBucketBackupTestSuite) TestCreateRollback() {
	s.createPool("bpool")
	s.createPool("opool")
	bucketID := s.createBucket(api.ProjectDefaultName, "bpool", "logs", s.d.State().ServerName)
	s.createBackup(api.ProjectDefaultName, "opool", s.createBucket(api.ProjectDefaultName, "opool", "logs", ""), "logs/backup0", true)
	rows := s.backupRows()

	// The archive target is a directory, which fails the creation after its record.
	s.Require().NoError(os.MkdirAll(s.archivePath(api.ProjectDefaultName, "bpool", "logs/backup0"), 0o700))

	err := func() error {
		mockMode := s.d.os.MockMode
		s.d.os.MockMode = false
		defer func() { s.d.os.MockMode = mockMode }()

		return bucketBackupCreate(context.Background(), s.d.State(), db.StoragePoolBucketBackup{BucketID: bucketID, Name: "logs/backup0", CreationDate: time.Now(), CompressionAlgorithm: "none"}, api.ProjectDefaultName, "bpool", "logs", nil)
	}()
	s.ErrorIs(err, syscall.EISDIR)
	s.Equal(rows, s.backupRows())
	s.Equal("logs/backup0", s.archive(api.ProjectDefaultName, "opool", "logs/backup0"))
}

// TestPruneSameName checks that the expiry prune deletes only the expired backup when another bucket has a backup of that name.
func (s *storageBucketBackupTestSuite) TestPruneSameName() {
	// Pool-wide buckets "logs" on two pools, created in this order; each position holds the expired backup once.
	rounds := []struct {
		pools   [2]string
		expired string
		live    string
	}{
		{pools: [2]string{"a1", "a2"}, expired: "a1", live: "a2"},
		{pools: [2]string{"b1", "b2"}, expired: "b2", live: "b1"},
	}

	for _, round := range rounds {
		s.Run(round.expired, func() {
			ids := map[string]int{}
			for _, pool := range round.pools {
				s.createPool(pool)

				expiry := time.Now().Add(time.Hour)
				if pool == round.expired {
					expiry = time.Now().Add(-time.Hour)
				}

				ids[pool] = s.insertBackup(s.createBucket(api.ProjectDefaultName, pool, "logs", ""), "logs/backup0", expiry)
				s.writeArchive(s.archivePath(api.ProjectDefaultName, pool, "logs/backup0"), pool)
			}

			expected := s.backupRows()
			delete(expected, ids[round.expired])

			s.Require().NoError(pruneExpiredStorageBucketBackups(context.Background(), s.d.State()))

			s.Equal(expected, s.backupRows())
			s.Equal("<missing>", s.archive(api.ProjectDefaultName, round.expired, "logs/backup0"))
			s.Equal(round.live, s.archive(api.ProjectDefaultName, round.live, "logs/backup0"))
		})
	}
}

// TestRenameConflictOrphanArchive checks that a rename never overwrites an archive without a record.
func (s *storageBucketBackupTestSuite) TestRenameConflictOrphanArchive() {
	s.seed()
	s.writeArchive(s.archivePath(api.ProjectDefaultName, "bpool", "alpha/orphan"), "orphan")

	err := s.renameConflict("alpha/orphan")
	s.True(api.StatusErrorCheck(err, http.StatusConflict), "error: %v", err)
	s.EqualError(err, `Storage bucket backup archive for "alpha/orphan" already exists`)
	s.Equal("orphan", s.archive(api.ProjectDefaultName, "bpool", "alpha/orphan"))
}

// TestRenameConflictCurrentName checks that a rename to the current name is a conflict.
func (s *storageBucketBackupTestSuite) TestRenameConflictCurrentName() {
	s.seed()

	err := s.renameConflict("alpha/beta")
	s.True(api.StatusErrorCheck(err, http.StatusConflict), "error: %v", err)
	s.EqualError(err, `Storage bucket backup "alpha/beta" already exists`)
}

// TestWrongPool checks that a request naming a same-named bucket of another pool finds no backup and changes nothing.
func (s *storageBucketBackupTestSuite) TestWrongPool() {
	s.seed()
	s.createPool("p2")
	s.createBucket(api.ProjectDefaultName, "p2", "alpha", "")
	rows := s.backupRows()

	code, body, _, _ := s.call(storagePoolBucketBackupGet, "GET", "/1.0/storage-pools/p2/buckets/alpha/backups/beta", "", s.values("p2", "alpha", "beta"))
	s.Equal(http.StatusNotFound, code, body)

	code, body, _, _ = s.call(storagePoolBucketBackupPost, "POST", "/1.0/storage-pools/p2/buckets/alpha/backups/beta", `{"name": "gamma"}`, s.values("p2", "alpha", "beta"))
	s.Equal(http.StatusNotFound, code, body)

	code, body, _, _ = s.call(storagePoolBucketBackupDelete, "DELETE", "/1.0/storage-pools/p2/buckets/alpha/backups/beta", "", s.values("p2", "alpha", "beta"))
	s.Equal(http.StatusNotFound, code, body)

	s.Equal(rows, s.backupRows())
	s.Equal("alpha/beta", s.archive(api.ProjectDefaultName, "bpool", "alpha/beta"))
}

// createMember2 adds a second cluster member.
func (s *storageBucketBackupTestSuite) createMember2() {
	err := s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		_, err := tx.CreateNode("member2", "192.0.2.2:8443")
		return err
	})
	s.Require().NoError(err)
}

// TestTargetedLocal checks a targeted delete when another member has a bucket of the same name.
func (s *storageBucketBackupTestSuite) TestTargetedLocal() {
	s.seed()
	s.createMember2()
	s.createBucket(api.ProjectDefaultName, "bpool", "alpha", "member2")

	code, _, _, err := s.call(storagePoolBucketBackupDelete, "DELETE", "/1.0/storage-pools/bpool/buckets/alpha/backups/beta?target="+s.d.State().ServerName, "", s.values("bpool", "alpha", "beta"))
	s.Equal(http.StatusAccepted, code)
	s.NoError(err)

	s.ElementsMatch([]string{"alpha/keep", "beta/b0"}, s.names(s.backupRows()))
	s.Equal("<missing>", s.archive(api.ProjectDefaultName, "bpool", "alpha/beta"))
	s.Equal("beta/b0", s.archive(api.ProjectDefaultName, "bpool", "beta/b0"))

	var count int
	err = s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		return tx.Tx().QueryRowContext(ctx, "SELECT COUNT(*) FROM storage_buckets JOIN nodes ON nodes.id = storage_buckets.node_id WHERE storage_buckets.name = ? AND nodes.name = ?", "alpha", "member2").Scan(&count)
	})
	s.Require().NoError(err)
	s.Equal(1, count)
}

// TestTargetedOtherMember checks that a request targeted at this member finds no backup of another member's bucket.
func (s *storageBucketBackupTestSuite) TestTargetedOtherMember() {
	s.createPool("bpool")
	s.createMember2()
	alpha := s.createBucket(api.ProjectDefaultName, "bpool", "alpha", "member2")
	s.createBackup(api.ProjectDefaultName, "bpool", alpha, "alpha/beta", false)
	rows := s.backupRows()

	code, body, _, _ := s.call(storagePoolBucketBackupGet, "GET", "/1.0/storage-pools/bpool/buckets/alpha/backups/beta?target="+s.d.State().ServerName, "", s.values("bpool", "alpha", "beta"))
	s.Equal(http.StatusNotFound, code, body)
	s.Equal(rows, s.backupRows())
}

// TestNaming checks that the API still shows the short backup names, and that the list without recursion works.
func (s *storageBucketBackupTestSuite) TestNaming() {
	s.seed()

	entry := backup.NewBucketBackup(s.d.State(), api.ProjectDefaultName, "bpool", "alpha", s.backupID("alpha/beta"), "alpha/beta", time.Now(), time.Now())
	s.Equal("alpha/beta", entry.Name())
	s.Equal("beta", entry.Render().Name)

	values := map[string]string{"poolName": "bpool", "bucketName": "alpha"}

	s.NotPanics(func() {
		code, body, _, _ := s.call(storagePoolBucketBackupsGet, "GET", "/1.0/storage-pools/bpool/buckets/alpha/backups", "", values)
		s.Equal(http.StatusOK, code)

		var urls []string
		s.NoError(json.Unmarshal(s.metadata(body), &urls))
		s.Equal([]string{"/1.0/storage-pools/bpool/buckets/alpha/backups/beta", "/1.0/storage-pools/bpool/buckets/alpha/backups/keep"}, urls)
	})

	code, body, _, _ := s.call(storagePoolBucketBackupsGet, "GET", "/1.0/storage-pools/bpool/buckets/alpha/backups?recursion=1", "", values)
	s.Equal(http.StatusOK, code)

	var list []api.StorageBucketBackup
	s.NoError(json.Unmarshal(s.metadata(body), &list))
	s.Len(list, 2)

	if len(list) == 2 {
		s.Equal("beta", list[0].Name)
		s.Equal("keep", list[1].Name)
	}

	code, body, _, _ = s.call(storagePoolBucketBackupGet, "GET", "/1.0/storage-pools/bpool/buckets/alpha/backups/beta", "", s.values("bpool", "alpha", "beta"))
	s.Equal(http.StatusOK, code)
	s.Equal("beta", s.rendered(body).Name)

	s.d.os.MockMode = false
	pool, err := storagePools.LoadByName(s.d.State(), "bpool")
	s.d.os.MockMode = true
	s.Require().NoError(err)

	var bucket *db.StorageBucket
	err = s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		bucket, err = tx.GetStoragePoolBucket(ctx, pool.ID(), api.ProjectDefaultName, true, "alpha")
		return err
	})
	s.Require().NoError(err)

	full, err := getBucketFull(context.Background(), s.d.State(), pool, bucket.ID, bucket.StorageBucket, false)
	if s.NoError(err) && s.NotNil(full) && s.Len(full.Backups, 2) {
		s.Equal("beta", full.Backups[0].Name)
		s.Equal("keep", full.Backups[1].Name)
	}
}

// names returns the names of the given backup records.
func (s *storageBucketBackupTestSuite) names(m map[int]string) []string {
	values := make([]string, 0, len(m))
	for _, value := range m {
		values = append(values, value)
	}

	return values
}

// metadata returns the metadata of a rendered API response.
func (s *storageBucketBackupTestSuite) metadata(body string) json.RawMessage {
	var resp struct {
		Metadata json.RawMessage `json:"metadata"`
	}

	s.NoError(json.Unmarshal([]byte(body), &resp))

	return resp.Metadata
}

// rendered returns the bucket backup of a rendered API response.
func (s *storageBucketBackupTestSuite) rendered(body string) api.StorageBucketBackup {
	var result api.StorageBucketBackup
	s.NoError(json.Unmarshal(s.metadata(body), &result))

	return result
}
