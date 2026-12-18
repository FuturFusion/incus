package main

import (
	"archive/tar"
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/suite"

	"github.com/lxc/incus/v7/internal/server/auth"
	"github.com/lxc/incus/v7/internal/server/db"
	dbCluster "github.com/lxc/incus/v7/internal/server/db/cluster"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/request"
	"github.com/lxc/incus/v7/internal/server/response"
	"github.com/lxc/incus/v7/internal/server/state"
	internalUtil "github.com/lxc/incus/v7/internal/util"
	"github.com/lxc/incus/v7/shared/api"
)

// issue376Grants allows only the listed object and entitlement pairs and denies everything else with a 403.
type issue376Grants struct {
	auth.Authorizer

	granted map[string]bool
}

// CheckPermission allows a granted pair.
func (g *issue376Grants) CheckPermission(_ context.Context, _ *http.Request, object auth.Object, entitlement auth.Entitlement) error {
	key := object.String() + "|" + string(entitlement)
	if g.granted[key] {
		return nil
	}

	return api.StatusErrorf(http.StatusForbidden, "Denied %s", key)
}

type issue376OperationSuite struct {
	daemonTestSuite
}

// TestIssue376OperationIdentity checks that volume and bucket operations are authorized on the resource's own identity.
func TestIssue376OperationIdentity(t *testing.T) {
	suite.Run(t, &issue376OperationSuite{})
}

// setup creates the project p1 without own storage, the volume v and the bucket bk in default, each with two backups.
func (s *issue376OperationSuite) setup(clustered bool) {
	s.d.serverClustered = clustered
	s.T().Cleanup(func() { s.d.serverClustered = false })

	ctx := context.Background()
	st := s.d.State()

	_, err := dbStoragePoolCreateAndUpdateCache(ctx, st, "bpool", "", "dir", map[string]string{"source": s.T().TempDir()})
	s.Req.NoError(err)

	err = st.DB.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
		_, err := dbCluster.CreateProject(ctx, tx.Tx(), dbCluster.Project{Name: "p1"})
		if err != nil {
			return err
		}

		err = tx.StoragePoolCreated("bpool")
		if err != nil {
			return err
		}

		poolID, err := tx.GetStoragePoolID(ctx, daemonTestSuiteDefaultStoragePool)
		if err != nil {
			return err
		}

		volID, err := tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, "v", "", db.StoragePoolVolumeTypeCustom, poolID, nil, db.StoragePoolVolumeContentTypeFS, time.Now())
		if err != nil {
			return err
		}

		for _, name := range []string{"v/b0", "v/b5"} {
			err = tx.CreateStoragePoolVolumeBackup(ctx, db.StoragePoolVolumeBackup{VolumeID: volID, Name: name, CreationDate: time.Now()})
			if err != nil {
				return err
			}
		}

		bucketPoolID, err := tx.GetStoragePoolID(ctx, "bpool")
		if err != nil {
			return err
		}

		bucketID, err := tx.CreateStoragePoolBucket(ctx, bucketPoolID, api.ProjectDefaultName, true, api.StorageBucketsPost{Name: "bk"})
		if err != nil {
			return err
		}

		for _, name := range []string{"bk/b0", "bk/b5"} {
			err = tx.CreateStoragePoolBucketBackup(ctx, db.StoragePoolBucketBackup{BucketID: bucketID, Name: name, CreationDate: time.Now(), ExpiryDate: time.Now().Add(time.Hour)})
			if err != nil {
				return err
			}
		}

		return nil
	})
	s.Req.NoError(err)

	s.Req.NoError(os.MkdirAll(internalUtil.VarPath("storage-pools", "bpool", "buckets"), 0o711))
}

// realStorage runs f, which also waits for the operation, with the real drivers that the dir pool's buckets need.
func (s *issue376OperationSuite) realStorage(f func()) {
	mockMode := s.d.os.MockMode
	s.d.os.MockMode = false
	defer func() { s.d.os.MockMode = mockMode }()

	f()
}

// apiRequest returns a request in the project p1 with the given body and path values.
func (s *issue376OperationSuite) apiRequest(method string, url string, body string, pathValues map[string]string) *http.Request {
	req := httptest.NewRequest(method, url, strings.NewReader(body))
	for key, value := range pathValues {
		req.SetPathValue(key, value)
	}

	return req
}

// backupTarball returns a backup holding only its index.
func (s *issue376OperationSuite) backupTarball(index string) *bytes.Reader {
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	s.Require().NoError(tw.WriteHeader(&tar.Header{Name: "backup/index.yaml", Mode: 0o644, Size: int64(len(index))}))
	_, err := tw.Write([]byte(index))
	s.Require().NoError(err)
	s.Require().NoError(tw.Close())

	return bytes.NewReader(buf.Bytes())
}

// requireIdentity checks that only a grant on the resource's own identity lets another user view the operation.
func (s *issue376OperationSuite) requireIdentity(resp response.Response, entitlement auth.Entitlement, object auth.Object, requestedObject auth.Object) {
	s.Require().Equal(http.StatusAccepted, resp.Code(), "%v", resp)

	op, err := operations.OperationGetInternal(resp.String())
	s.Require().NoError(err)
	s.Require().Equal("p1", op.Project())

	viewer := httptest.NewRequest(http.MethodGet, "/1.0/operations/"+op.ID(), nil)
	viewer = viewer.WithContext(context.WithValue(context.WithValue(viewer.Context(), request.CtxUsername, "viewer"), request.CtxProtocol, "oidc"))

	// The checking state has no database: the check must not need one.
	ownErr := operationCheckViewAccess(&state.State{Authorizer: &issue376Grants{granted: map[string]bool{object.String() + "|" + string(entitlement): true}}}, viewer, op)
	requestedErr := operationCheckViewAccess(&state.State{Authorizer: &issue376Grants{granted: map[string]bool{requestedObject.String() + "|" + string(entitlement): true}}}, viewer, op)

	s.Require().NoError(resp.Render(httptest.NewRecorder()))
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	_ = op.Wait(ctx)
	s.Require().True(op.Status().IsFinal(), "operation did not end: %s", op.Status())

	s.NoError(ownErr, "grant on %s", object)
	s.True(api.StatusErrorCheck(requestedErr, http.StatusForbidden), "grant on the requested project's %s: %v", requestedObject, requestedErr)
}

// TestCreators checks the operations of the nine creators of volume and bucket operations with a permission.
func (s *issue376OperationSuite) TestCreators() {
	s.setup(true)
	st := s.d.State()
	member := st.ServerName
	pool := daemonTestSuiteDefaultStoragePool

	volume := auth.ObjectStorageVolume(api.ProjectDefaultName, pool, "custom", "v", member)
	requestedVolume := auth.ObjectStorageVolume("p1", pool, "custom", "v", "")
	volumeVars := map[string]string{"poolName": pool, "type": "custom", "volumeName": "v"}
	volumeBackupVars := map[string]string{"poolName": pool, "type": "custom", "volumeName": "v", "backupName": "b0"}
	volumeURL := "/1.0/storage-pools/" + pool + "/volumes/custom/v"

	bucket := auth.ObjectStorageBucket(api.ProjectDefaultName, "bpool", "bk", member)
	requestedBucket := auth.ObjectStorageBucket("p1", "bpool", "bk", "")
	bucketVars := map[string]string{"poolName": "bpool", "bucketName": "bk"}
	bucketBackupVars := map[string]string{"poolName": "bpool", "bucketName": "bk", "backupName": "b0"}
	bucketURL := "/1.0/storage-pools/bpool/buckets/bk"

	s.Run("volume_backup_create", func() {
		resp := storagePoolVolumeTypeCustomBackupsPost(s.d, s.apiRequest(http.MethodPost, volumeURL+"/backups?project=p1", `{"name": "b1"}`, volumeVars))
		s.requireIdentity(resp, auth.EntitlementCanManageBackups, volume, requestedVolume)
	})

	s.Run("volume_backup_rename", func() {
		resp := storagePoolVolumeTypeCustomBackupPost(s.d, s.apiRequest(http.MethodPost, volumeURL+"/backups/b0?project=p1", `{"name": "b9"}`, volumeBackupVars))
		s.requireIdentity(resp, auth.EntitlementCanManageBackups, volume, requestedVolume)
	})

	s.Run("volume_backup_remove", func() {
		resp := storagePoolVolumeTypeCustomBackupDelete(s.d, s.apiRequest(http.MethodDelete, volumeURL+"/backups/b5?project=p1", "", map[string]string{"poolName": pool, "type": "custom", "volumeName": "v", "backupName": "b5"}))
		s.requireIdentity(resp, auth.EntitlementCanManageBackups, volume, requestedVolume)
	})

	s.Run("volume_rebuild", func() {
		resp := storagePoolVolumeTypeRebuildPost(s.d, s.apiRequest(http.MethodPost, volumeURL+"/rebuild?project=p1", `{}`, volumeVars))
		s.requireIdentity(resp, auth.EntitlementCanEdit, volume, requestedVolume)
	})

	s.Run("volume_restore", func() {
		req := s.apiRequest(http.MethodPost, "/1.0/storage-pools/"+pool+"/volumes?project=p1", "", map[string]string{"poolName": pool})
		resp := createStoragePoolVolumeFromBackup(st, req, "p1", api.ProjectDefaultName, s.backupTarball("name: v2\nbackend: mock\npool: "+pool+"\ntype: custom\n"), pool, "")
		s.requireIdentity(resp, auth.EntitlementCanEdit, auth.ObjectStorageVolume(api.ProjectDefaultName, pool, "custom", "v2", member), auth.ObjectStorageVolume("p1", pool, "custom", "v2", ""))
	})

	s.Run("bucket_backup_create", func() {
		s.realStorage(func() {
			resp := storagePoolBucketBackupsPost(s.d, s.apiRequest(http.MethodPost, bucketURL+"/backups?project=p1", `{"name": "b1"}`, bucketVars))
			s.requireIdentity(resp, auth.EntitlementCanManageBackups, bucket, requestedBucket)
		})
	})

	s.Run("bucket_backup_rename", func() {
		s.realStorage(func() {
			resp := storagePoolBucketBackupPost(s.d, s.apiRequest(http.MethodPost, bucketURL+"/backups/b0?project=p1", `{"name": "b9"}`, bucketBackupVars))
			s.requireIdentity(resp, auth.EntitlementCanManageBackups, bucket, requestedBucket)
		})
	})

	s.Run("bucket_backup_remove", func() {
		s.realStorage(func() {
			resp := storagePoolBucketBackupDelete(s.d, s.apiRequest(http.MethodDelete, bucketURL+"/backups/b5?project=p1", "", map[string]string{"poolName": "bpool", "bucketName": "bk", "backupName": "b5"}))
			s.requireIdentity(resp, auth.EntitlementCanManageBackups, bucket, requestedBucket)
		})
	})

	s.Run("bucket_restore", func() {
		s.realStorage(func() {
			req := s.apiRequest(http.MethodPost, "/1.0/storage-pools/bpool/buckets?project=p1", "", map[string]string{"poolName": "bpool"})
			resp := createStoragePoolBucketFromBackup(st, req, "p1", api.ProjectDefaultName, s.backupTarball("name: bk2\nbackend: dir\npool: bpool\ntype: bucket\n"), "bpool", "")
			s.requireIdentity(resp, auth.EntitlementCanEdit, auth.ObjectStorageBucket(api.ProjectDefaultName, "bpool", "bk2", member), auth.ObjectStorageBucket("p1", "bpool", "bk2", ""))
		})
	})
}

// TestCreatorsStandalone checks that a standalone server authorizes volume and bucket operations without a member.
func (s *issue376OperationSuite) TestCreatorsStandalone() {
	s.setup(false)
	pool := daemonTestSuiteDefaultStoragePool

	s.Run("volume_backup_create", func() {
		resp := storagePoolVolumeTypeCustomBackupsPost(s.d, s.apiRequest(http.MethodPost, "/1.0/storage-pools/"+pool+"/volumes/custom/v/backups?project=p1", `{"name": "b1"}`, map[string]string{"poolName": pool, "type": "custom", "volumeName": "v"}))
		s.requireIdentity(resp, auth.EntitlementCanManageBackups, auth.ObjectStorageVolume(api.ProjectDefaultName, pool, "custom", "v", ""), auth.ObjectStorageVolume("p1", pool, "custom", "v", ""))
	})

	s.Run("bucket_backup_create", func() {
		s.realStorage(func() {
			resp := storagePoolBucketBackupsPost(s.d, s.apiRequest(http.MethodPost, "/1.0/storage-pools/bpool/buckets/bk/backups?project=p1", `{"name": "b1"}`, map[string]string{"poolName": "bpool", "bucketName": "bk"}))
			s.requireIdentity(resp, auth.EntitlementCanManageBackups, auth.ObjectStorageBucket(api.ProjectDefaultName, "bpool", "bk", ""), auth.ObjectStorageBucket("p1", "bpool", "bk", ""))
		})
	})
}
