package main

import (
	"archive/tar"
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"

	"github.com/lxc/incus/v7/internal/server/auth"
	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/internal/server/db/operationtype"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/request"
	"github.com/lxc/incus/v7/internal/server/response"
	"github.com/lxc/incus/v7/internal/server/state"
	"github.com/lxc/incus/v7/internal/version"
	"github.com/lxc/incus/v7/shared/api"
)

// issue384Authorizer grants only the listed object and entitlement pairs and records every check.
type issue384Authorizer struct {
	auth.Authorizer

	granted map[string]bool
	checked []string
}

// CheckPermission allows a granted pair and denies everything else with a 403.
func (a *issue384Authorizer) CheckPermission(_ context.Context, _ *http.Request, object auth.Object, entitlement auth.Entitlement) error {
	key := object.String() + "|" + string(entitlement)
	a.checked = append(a.checked, key)
	if a.granted[key] {
		return nil
	}

	return api.StatusErrorf(http.StatusForbidden, "Denied %s", key)
}

// issue384State returns a state whose authorizer grants only the given pairs.
func issue384State(grants ...string) (*state.State, *issue384Authorizer) {
	authorizer := &issue384Authorizer{granted: map[string]bool{}}
	for _, grant := range grants {
		authorizer.granted[grant] = true
	}

	return &state.State{Authorizer: authorizer}, authorizer
}

// issue384URL returns the API URL made of the given path components.
func issue384URL(parts ...string) api.URL {
	return *api.NewURL().Path(append([]string{version.APIVersion}, parts...)...)
}

// issue384Op creates an operation outside any daemon and runs it to its end when the test finishes.
func issue384Op(t *testing.T, projectName string, opType operationtype.Type, resources map[string][]api.URL) *operations.Operation {
	t.Helper()

	op, err := operations.OperationCreate(nil, projectName, operations.OperationClassTask, opType, resources, nil, func(*operations.Operation) error { return nil }, nil, nil, nil)
	require.NoError(t, err)

	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		require.NoError(t, op.Start())
		require.NoError(t, op.Wait(ctx))
	})

	return op
}

// TestIssue384OperationAccess checks that the operation of a backup or snapshot is authorized on the resource it belongs to.
func TestIssue384OperationAccess(t *testing.T) {
	instanceURL := issue384URL("instances", "c1")
	snapshotURL := issue384URL("instances", "c1", "snapshots", "s1")
	volumeURL := issue384URL("storage-pools", "p", "volumes", "custom", "v")
	volumeBackupURL := issue384URL("storage-pools", "p", "volumes", "custom", "v", "backups", "b1")
	bucketURL := issue384URL("storage-pools", "p", "buckets", "bk")
	bucketBackupURL := issue384URL("storage-pools", "p", "buckets", "bk", "backups", "b1")

	instanceBackup := map[string][]api.URL{"instances": {instanceURL}, "backups": {issue384URL("instances", "c1", "backups", "b1")}}
	instanceSnapshot := map[string][]api.URL{"instances": {instanceURL}, "instances_snapshots": {snapshotURL}}
	volumeBackup := map[string][]api.URL{"storage_volumes": {volumeURL}, "backups": {volumeBackupURL}}
	bucketBackup := map[string][]api.URL{"storage_buckets": {bucketURL}, "backups": {bucketBackupURL}}

	// The permission result is "" (allowed), "denied" (a clean 403) or "error" (any other failure).
	cases := []struct {
		name      string
		opType    operationtype.Type
		resources map[string][]api.URL
		grants    []string
		viewOK    bool
		perm      string
		noChecks  bool
	}{
		{"instance_backup_create", operationtype.BackupCreate, instanceBackup, []string{"instance:default/c1|can_manage_backups"}, true, "", false},
		{"instance_snapshot_create", operationtype.SnapshotCreate, instanceSnapshot, []string{"instance:default/c1|can_manage_snapshots"}, true, "", false},
		{"instance_snapshot_update", operationtype.SnapshotUpdate, instanceSnapshot, []string{"instance:default/c1|can_manage_snapshots"}, true, "", false},
		{"instance_snapshot_rename", operationtype.SnapshotRename, instanceSnapshot, []string{"instance:default/c1|can_manage_snapshots"}, true, "", false},
		{"instance_snapshot_delete", operationtype.SnapshotDelete, instanceSnapshot, []string{"instance:default/c1|can_manage_snapshots"}, true, "", false},
		{"instance_snapshot_transfer", operationtype.SnapshotTransfer, instanceSnapshot, []string{"instance:default/c1|can_manage_snapshots"}, true, "", false},
		{"instance_snapshot_child_only", operationtype.SnapshotCreate, map[string][]api.URL{"instances_snapshots": {snapshotURL}}, []string{"instance:default/c1|can_manage_snapshots"}, true, "", false},
		{"volume_backup_create", operationtype.CustomVolumeBackupCreate, volumeBackup, []string{"storage_volume:default/p/custom/v|can_manage_backups"}, true, "", false},
		{"volume_backup_rename", operationtype.CustomVolumeBackupRename, volumeBackup, []string{"storage_volume:default/p/custom/v|can_manage_backups"}, true, "", false},
		{"volume_backup_remove", operationtype.CustomVolumeBackupRemove, volumeBackup, []string{"storage_volume:default/p/custom/v|can_manage_backups"}, true, "", false},
		{"volume_snapshot_child", operationtype.CustomVolumeBackupCreate, map[string][]api.URL{"storage_volumes": {issue384URL("storage-pools", "p", "volumes", "custom", "v", "snapshots", "s1")}}, []string{"storage_volume:default/p/custom/v|can_manage_backups"}, true, "", false},
		{"bucket_backup_create", operationtype.BucketBackupCreate, bucketBackup, []string{"storage_bucket:default/p/bk|can_manage_backups"}, true, "", false},
		{"bucket_backup_create_direct", operationtype.BucketBackupCreate, map[string][]api.URL{"storage_buckets": {bucketURL}}, []string{"storage_bucket:default/p/bk|can_manage_backups"}, true, "", false},
		{"bucket_backup_rename", operationtype.BucketBackupRename, bucketBackup, []string{"storage_bucket:default/p/bk|can_manage_backups"}, true, "", false},
		{"bucket_backup_remove", operationtype.BucketBackupRemove, bucketBackup, []string{"storage_bucket:default/p/bk|can_manage_backups"}, true, "", false},
		{"bucket_backup_restore", operationtype.BucketBackupRestore, map[string][]api.URL{"storage_buckets": {bucketURL}}, []string{"storage_bucket:default/p/bk|can_edit"}, true, "", false},
		{"bucket_backup_percent_pool", operationtype.BucketBackupRemove, map[string][]api.URL{"storage_buckets": {issue384URL("storage-pools", "p%41", "buckets", "bk")}, "backups": {issue384URL("storage-pools", "p%41", "buckets", "bk", "backups", "b1")}}, []string{"storage_bucket:default/p%41/bk|can_manage_backups"}, true, "", false},
		{"instance_start", operationtype.InstanceStart, map[string][]api.URL{"instances": {instanceURL}}, []string{"instance:default/c1|can_update_state"}, true, "", false},
		{"exec_alias", operationtype.CommandExec, map[string][]api.URL{"instances": {instanceURL}, "containers": {instanceURL}}, []string{"instance:default/c1|can_exec"}, true, "", false},
		{"container_parent", operationtype.CommandExec, map[string][]api.URL{"containers": {issue384URL("containers", "c1")}}, []string{"instance:default/c1|can_exec"}, true, "", false},
		{"image_delete", operationtype.ImageDelete, map[string][]api.URL{"images": {issue384URL("images", "abc")}}, []string{"image:default/abc|can_edit"}, true, "", false},
		{"project_viewer", operationtype.BackupCreate, instanceBackup, []string{"project:default|can_view_operations"}, true, "denied", false},
		{"other_instance", operationtype.BackupCreate, instanceBackup, []string{"instance:default/c2|can_manage_backups"}, false, "denied", false},
		{"wrong_entitlement", operationtype.BackupCreate, instanceBackup, []string{"instance:default/c1|can_view"}, false, "denied", false},
		{"other_pool", operationtype.CustomVolumeBackupCreate, volumeBackup, []string{"storage_volume:default/q/custom/v|can_manage_backups"}, false, "denied", false},
		{"other_volume_type", operationtype.CustomVolumeBackupCreate, volumeBackup, []string{"storage_volume:default/p/container/v|can_manage_backups"}, false, "denied", false},
		{"other_volume_name", operationtype.CustomVolumeBackupCreate, volumeBackup, []string{"storage_volume:default/p/custom/v2|can_manage_backups"}, false, "denied", false},
		{"old_child_identity", operationtype.CustomVolumeBackupCreate, volumeBackup, []string{"storage_volume:default/p/custom/v/b1|can_manage_backups"}, false, "denied", false},
		{"bucket_as_volume", operationtype.BucketBackupCreate, bucketBackup, []string{"storage_volume:default/p/bk|can_manage_backups"}, false, "denied", false},
		{"parent_and_other_child", operationtype.SnapshotCreate, map[string][]api.URL{"instances": {instanceURL}, "instances_snapshots": {issue384URL("instances", "c2", "snapshots", "s1")}}, []string{"instance:default/c1|can_manage_snapshots"}, false, "denied", false},
		{"backup_parent_and_other_child", operationtype.BackupCreate, map[string][]api.URL{"instances": {instanceURL}, "backups": {issue384URL("instances", "c2", "backups", "b1")}}, []string{"instance:default/c1|can_manage_backups"}, false, "denied", false},
		{"other_child_only", operationtype.SnapshotCreate, map[string][]api.URL{"instances_snapshots": {issue384URL("instances", "c2", "snapshots", "s1")}}, []string{"instance:default/c1|can_manage_snapshots"}, false, "denied", false},
		{"bulk_one_ungranted", operationtype.InstanceStart, map[string][]api.URL{"instances": {instanceURL, issue384URL("instances", "c2")}}, []string{"instance:default/c1|can_update_state"}, false, "denied", false},
		{"snapshot_revoked", operationtype.SnapshotTransfer, instanceSnapshot, nil, false, "denied", false},
		{"unrelated_url", operationtype.BackupCreate, map[string][]api.URL{"instances": {instanceURL}, "networks": {issue384URL("networks", "n1")}}, []string{"instance:default/c1|can_manage_backups"}, false, "error", false},
		{"unknown_url", operationtype.SnapshotCreate, map[string][]api.URL{"instances": {issue384URL("unknown", "c1")}}, []string{"instance:default/c1|can_manage_snapshots"}, false, "error", false},
		{"bucket_restore_type_segment", operationtype.BucketBackupRestore, map[string][]api.URL{"storage_buckets": {issue384URL("storage-pools", "p", "buckets", "bucket", "bk")}}, []string{"storage_bucket:default/p/bk|can_edit"}, false, "error", false},
		{"bucket_backup_extra_component", operationtype.BucketBackupCreate, map[string][]api.URL{"storage_buckets": {issue384URL("storage-pools", "p", "buckets", "bk", "backups", "b1", "x")}}, []string{"storage_bucket:default/p/bk|can_manage_backups"}, false, "error", false},
		{"bucket_backup_empty_name", operationtype.BucketBackupCreate, map[string][]api.URL{"storage_buckets": {issue384URL("storage-pools", "p", "buckets", "bk", "backups", "")}}, []string{"storage_bucket:default/p/bk|can_manage_backups"}, false, "error", false},
		{"bucket_other_child", operationtype.BucketBackupCreate, map[string][]api.URL{"storage_buckets": {issue384URL("storage-pools", "p", "buckets", "bk", "snapshots", "s1")}}, []string{"storage_bucket:default/p/bk|can_manage_backups"}, false, "error", false},
		{"volume_snapshot_no_permission", operationtype.VolumeSnapshotCreate, map[string][]api.URL{"storage_volumes": {volumeURL}}, []string{"storage_volume:default/p/custom/v|can_manage_snapshots"}, false, "denied", true},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			op := issue384Op(t, api.ProjectDefaultName, c.opType, c.resources)
			r := httptest.NewRequest(http.MethodGet, "/1.0/operations/"+op.ID(), nil)

			// Viewing falls back to the operation's permission after the project check.
			s, authorizer := issue384State(c.grants...)
			err := operationCheckViewAccess(s, r, op)
			if c.viewOK {
				require.NoError(t, err)
			} else {
				require.True(t, api.StatusErrorCheck(err, http.StatusForbidden), "view: %v", err)
				require.ErrorContains(t, err, "can_view_operations")
			}

			seen := map[string]bool{}
			for _, key := range authorizer.checked {
				require.False(t, seen[key], "checked twice: %s in %v", key, authorizer.checked)
				seen[key] = true
			}

			// The permission check serves cancellation and the access recheck task.
			s, authorizer = issue384State(c.grants...)
			permErr := operationCheckPermission(s, r, op)
			if c.noChecks {
				require.Empty(t, authorizer.checked)
			}

			if c.opType == operationtype.VolumeSnapshotCreate {
				require.ErrorContains(t, permErr, "Operation has no associated permission")
			}

			cancelErr := operationCheckCancelAccess(s, r, op)
			for _, checkErr := range []error{permErr, cancelErr} {
				switch c.perm {
				case "":
					require.NoError(t, checkErr)
				case "denied":
					require.True(t, auth.IsDenied(checkErr), "expected a clean deny: %v", checkErr)
				default:
					require.Error(t, checkErr)
					require.False(t, auth.IsDenied(checkErr), "expected a failure, not a deny: %v", checkErr)
					require.False(t, api.StatusErrorCheck(checkErr, http.StatusForbidden), "expected a plain error: %v", checkErr)
					require.ErrorContains(t, checkErr, "Unable to parse operation resource URL")
				}
			}
		})
	}
}

// TestIssue384OperationProject checks that the resource is authorized in the operation's own project.
func TestIssue384OperationProject(t *testing.T) {
	op := issue384Op(t, "p1", operationtype.BackupCreate, map[string][]api.URL{"instances": {issue384URL("instances", "c1")}, "backups": {issue384URL("instances", "c1", "backups", "b1")}})
	r := httptest.NewRequest(http.MethodGet, "/1.0/operations/"+op.ID(), nil)

	s, _ := issue384State("instance:p1/c1|can_manage_backups")
	require.NoError(t, operationCheckViewAccess(s, r, op))

	s, _ = issue384State("instance:default/c1|can_manage_backups")
	err := operationCheckPermission(s, r, op)
	require.True(t, auth.IsDenied(err), "expected a clean deny: %v", err)
	require.ErrorContains(t, err, "Denied instance:p1/c1|can_manage_backups")
}

// issue384Suite drives the real creators of snapshot and bucket restore operations in the mock daemon.
type issue384Suite struct {
	daemonTestSuite
}

// TestIssue384OperationCreators runs the creator tests.
func TestIssue384OperationCreators(t *testing.T) {
	suite.Run(t, &issue384Suite{})
}

// requireViewAndFinish checks that a caller with only the given grant can view the operation, then runs it to its end.
func (s *issue384Suite) requireViewAndFinish(resp response.Response, grant string) *operations.Operation {
	op, err := operations.OperationGetInternal(resp.String())
	s.Req.NoError(err)

	st := s.d.State()
	st.Authorizer = &issue384Authorizer{granted: map[string]bool{grant: true}}

	// A viewer other than the anonymous creator, so that the resource grant decides.
	viewer := httptest.NewRequest(http.MethodGet, "/1.0/operations/"+op.ID(), nil)
	viewer = viewer.WithContext(context.WithValue(context.WithValue(viewer.Context(), request.CtxUsername, "viewer"), request.CtxProtocol, "oidc"))
	viewErr := operationCheckViewAccess(st, viewer, op)

	s.Req.NoError(resp.Render(httptest.NewRecorder()))
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	_ = op.Wait(ctx)
	s.Req.True(op.Status().IsFinal(), "operation did not end: %s", op.Status())
	s.Req.NoError(viewErr)

	return op
}

// TestSnapshotCreate checks a snapshot operation created by its handler.
func (s *issue384Suite) TestSnapshotCreate() {
	_, op, _, err := instance.CreateInternal(s.d.State(), db.InstanceArgs{Type: instancetype.Container, Name: "c1"}, nil, true, true, false)
	s.Req.NoError(err)
	op.Done(nil)

	r := httptest.NewRequest(http.MethodPost, "/1.0/instances/c1/snapshots", strings.NewReader(`{"name":"s1"}`))
	r.SetPathValue("name", "c1")
	resp := instanceSnapshotsPost(s.d, r)
	s.Req.Equal(http.StatusAccepted, resp.Code())

	s.requireViewAndFinish(resp, "instance:default/c1|can_manage_snapshots")
}

// TestBucketRestore checks the resource URL and access of a bucket restore operation created by its handler.
func (s *issue384Suite) TestBucketRestore() {
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	index := "name: bk\nbackend: dir\npool: p\ntype: bucket\n"
	s.Req.NoError(tw.WriteHeader(&tar.Header{Name: "backup/index.yaml", Mode: 0o644, Size: int64(len(index))}))
	_, err := tw.Write([]byte(index))
	s.Req.NoError(err)
	s.Req.NoError(tw.Close())

	// The restore loads its pool before creating the operation.
	_, err = dbStoragePoolCreateAndUpdateCache(context.Background(), s.d.State(), "p", "", "mock", map[string]string{})
	s.Req.NoError(err)

	r := httptest.NewRequest(http.MethodPost, "/1.0/storage-pools/p/buckets", nil)
	resp := createStoragePoolBucketFromBackup(s.d.State(), r, api.ProjectDefaultName, api.ProjectDefaultName, bytes.NewReader(buf.Bytes()), "p", "")
	s.Req.Equal(http.StatusAccepted, resp.Code())

	op := s.requireViewAndFinish(resp, "storage_bucket:default/p/bk|can_edit")
	urls := op.Resources()["storage_buckets"]
	s.Req.Len(urls, 1)
	s.Req.Equal("/1.0/storage-pools/p/buckets/bk", urls[0].URL.Path)
}

// TestVolumeBackupRename checks the resource URL and parent access of a volume backup rename operation.
func (s *issue384Suite) TestVolumeBackupRename() {
	st := s.d.State()

	err := st.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		poolID, err := tx.GetStoragePoolID(ctx, daemonTestSuiteDefaultStoragePool)
		if err != nil {
			return err
		}

		volID, err := tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, "v", "", db.StoragePoolVolumeTypeCustom, poolID, nil, db.StoragePoolVolumeContentTypeFS, time.Now())
		if err != nil {
			return err
		}

		return tx.CreateStoragePoolVolumeBackup(ctx, db.StoragePoolVolumeBackup{VolumeID: volID, Name: "v/backup0", CreationDate: time.Now()})
	})
	s.Req.NoError(err)

	req := httptest.NewRequest(http.MethodPost, "/1.0/storage-pools/"+daemonTestSuiteDefaultStoragePool+"/volumes/custom/v/backups/backup0", strings.NewReader(`{"name": "backup9"}`))
	req.SetPathValue("poolName", daemonTestSuiteDefaultStoragePool)
	req.SetPathValue("type", "custom")
	req.SetPathValue("volumeName", "v")
	req.SetPathValue("backupName", "backup0")

	resp := storagePoolVolumeTypeCustomBackupPost(s.d, req)
	s.Req.Equal(http.StatusAccepted, resp.Code())

	op := s.requireViewAndFinish(resp, "storage_volume:default/"+daemonTestSuiteDefaultStoragePool+"/custom/v|can_manage_backups")
	urls := op.Resources()["backups"]
	s.Req.Len(urls, 1)
	s.Req.Equal("/1.0/storage-pools/"+daemonTestSuiteDefaultStoragePool+"/volumes/custom/v/backups/backup0", urls[0].URL.Path)
}
