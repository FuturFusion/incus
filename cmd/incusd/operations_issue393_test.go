package main

import (
	"archive/tar"
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"

	"github.com/lxc/incus/v7/internal/server/auth"
	"github.com/lxc/incus/v7/internal/server/db"
	dbCluster "github.com/lxc/incus/v7/internal/server/db/cluster"
	"github.com/lxc/incus/v7/internal/server/db/operationtype"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/request"
	"github.com/lxc/incus/v7/internal/server/state"
	"github.com/lxc/incus/v7/shared/api"
)

// issue393Authorizer records checks and returns configured grants or failures.
type issue393Authorizer struct {
	auth.Authorizer

	granted  map[string]bool
	failures map[string]bool
	checked  []string
}

// CheckPermission returns a configured failure or grant and otherwise denies access.
func (a *issue393Authorizer) CheckPermission(_ context.Context, _ *http.Request, object auth.Object, entitlement auth.Entitlement) error {
	key := object.String() + "|" + string(entitlement)
	a.checked = append(a.checked, key)
	if a.failures[key] {
		return api.StatusErrorf(http.StatusInternalServerError, "Failed %s", key)
	}

	if a.granted[key] {
		return nil
	}

	return api.StatusErrorf(http.StatusForbidden, "Denied %s", key)
}

// issue393State returns a fresh state and recording authorizer for one check.
func issue393State(grants, failures []string) (*state.State, *issue393Authorizer) {
	authorizer := &issue393Authorizer{granted: map[string]bool{}, failures: map[string]bool{}}
	for _, grant := range grants {
		authorizer.granted[grant] = true
	}

	for _, key := range failures {
		authorizer.failures[key] = true
	}

	return &state.State{Authorizer: authorizer}, authorizer
}

// issue393Request returns a request with the given identity, or an anonymous request.
func issue393Request(method, target, user, protocol string) *http.Request {
	r := httptest.NewRequest(method, target, nil)
	if user == "" && protocol == "" {
		return r
	}

	ctx := context.WithValue(r.Context(), request.CtxUsername, user)
	ctx = context.WithValue(ctx, request.CtxProtocol, protocol)
	return r.WithContext(ctx)
}

// issue393Op creates an operation and registers bounded cleanup for its class.
func issue393Op(t *testing.T, projectName string, class operations.OperationClass, opType operationtype.Type, resources map[string][]api.URL, creator *http.Request) *operations.Operation {
	t.Helper()

	var run func(*operations.Operation) error
	if class != operations.OperationClassToken {
		run = func(*operations.Operation) error { return nil }
	}

	op, err := operations.OperationCreate(nil, projectName, class, opType, resources, nil, run, nil, nil, creator)
	require.NoError(t, err)

	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		require.NoError(t, op.Start())
		if class == operations.OperationClassToken {
			done, err := op.Cancel()
			require.NoError(t, err)

			select {
			case cancelErr := <-done:
				require.NoError(t, cancelErr)
			case <-ctx.Done():
				require.FailNow(t, "Timed out cancelling token operation")
			}

			return
		}

		require.NoError(t, op.Wait(ctx))
	})

	return op
}

// issue393RequireStatus checks success or the expected HTTP error status.
func issue393RequireStatus(t *testing.T, err error, status int) {
	t.Helper()

	if status == 0 {
		require.NoError(t, err)
		return
	}

	require.True(t, api.StatusErrorCheck(err, status), "expected status %d, got %v", status, err)
}

// issue393CheckUnique checks that one helper invocation did not repeat an authorization check.
func issue393CheckUnique(t *testing.T, checked []string) {
	t.Helper()

	seen := map[string]bool{}
	for _, key := range checked {
		require.False(t, seen[key], "checked twice: %s in %v", key, checked)
		seen[key] = true
	}
}

// TestIssue393OperationAccess checks operation access and preserves the raw recheck contract.
func TestIssue393OperationAccess(t *testing.T) {
	alice := issue393Request(http.MethodGet, "/1.0/operations", "alice", "oidc")
	aliceTLS := issue393Request(http.MethodGet, "/1.0/operations", "alice", "tls")
	bob := issue393Request(http.MethodGet, "/1.0/operations", "bob", "oidc")
	mallory := issue393Request(http.MethodGet, "/1.0/operations", "mallory", "oidc")
	anonymous := httptest.NewRequest(http.MethodGet, "/1.0/operations", nil)

	instanceURL := issue384URL("instances", "c1")
	volumeURL := issue384URL("storage-pools", "pool", "volumes", "custom", "vol")
	instanceResources := map[string][]api.URL{"instances": {instanceURL}}
	volumeResources := map[string][]api.URL{"storage_volumes": {volumeURL}}
	volumeSnapshotResources := map[string][]api.URL{"storage_volumes": {volumeURL}, "storage_volume_snapshots": {issue384URL("storage-pools", "pool", "volumes", "custom", "vol", "snapshots", "s1")}}
	bucketResources := map[string][]api.URL{"storage_buckets": {issue384URL("storage-pools", "pool", "buckets", "bk")}}
	imageResources := map[string][]api.URL{"images": {issue384URL("images", "abc")}}
	mixedResources := map[string][]api.URL{"instances": {instanceURL}, "backups": {}}
	const taskClass = operations.OperationClassTask
	const tokenClass = operations.OperationClassToken
	const denied = http.StatusForbidden

	cases := []struct {
		name             string
		project          string
		class            operations.OperationClass
		opType           operationtype.Type
		resources        map[string][]api.URL
		creator          *http.Request
		caller           *http.Request
		grants           []string
		failures         []string
		viewStatus       int
		cancelStatus     int
		permissionStatus int
		zeroViewCalls    bool
	}{
		{"01_image_download_nil", "p1", taskClass, operationtype.ImageDownload, nil, alice, mallory, nil, nil, denied, denied, 0, false},
		{"02_image_refresh_empty_slice", "p1", taskClass, operationtype.ImageRefresh, map[string][]api.URL{"images": {}}, alice, mallory, nil, nil, denied, denied, 0, false},
		{"03_bulk_state_empty_map", "p1", taskClass, operationtype.InstanceStart, map[string][]api.URL{}, alice, mallory, nil, nil, denied, denied, 0, false},
		{"04_scheduled_default", "", taskClass, operationtype.SnapshotCreate, nil, nil, mallory, nil, nil, denied, denied, 0, false},
		{"05_scheduled_anonymous", "", taskClass, operationtype.SnapshotCreate, nil, nil, anonymous, nil, nil, denied, denied, 0, false},
		{"06_project_viewer", "p1", taskClass, operationtype.ImageDownload, nil, alice, mallory, []string{"project:p1|can_view_operations"}, nil, 0, denied, 0, false},
		{"07_project_editor", "p1", taskClass, operationtype.ImageDownload, nil, alice, mallory, []string{"project:p1|can_edit"}, nil, denied, 0, 0, false},
		{"08_default_project_grants", "", taskClass, operationtype.SnapshotCreate, nil, nil, mallory, []string{"project:default|can_view_operations", "project:default|can_edit"}, nil, 0, 0, 0, false},
		{"09_empty_owner", "p1", taskClass, operationtype.ImageDownload, nil, alice, alice, nil, nil, 0, 0, 0, true},
		{"10_other_protocol", "p1", taskClass, operationtype.ImageDownload, nil, alice, aliceTLS, nil, nil, denied, denied, 0, false},
		{"11_volume_snapshot_owner", "p1", taskClass, operationtype.VolumeSnapshotCreate, volumeSnapshotResources, alice, alice, nil, nil, 0, 0, denied, true},
		{"12_volume_snapshot_peer", "p1", taskClass, operationtype.VolumeSnapshotCreate, volumeSnapshotResources, alice, mallory, []string{"storage_volume:p1/pool/custom/vol|can_manage_snapshots"}, nil, denied, denied, denied, false},
		{"13_volume_migrate_owner", "p1", taskClass, operationtype.VolumeMigrate, volumeResources, alice, alice, nil, nil, denied, denied, denied, false},
		{"13b_volume_migrate_editor", "p1", taskClass, operationtype.VolumeMigrate, volumeResources, alice, mallory, []string{"storage_volume:p1/pool/custom/vol|can_edit"}, nil, 0, 0, 0, false},
		{"14_instance_import_owner", "p1", taskClass, operationtype.BackupRestore, instanceResources, alice, alice, []string{"project:p1|can_create_instances"}, nil, 0, denied, denied, true},
		{"15_instance_import_peer", "p1", taskClass, operationtype.BackupRestore, instanceResources, alice, bob, []string{"project:p1|can_create_instances"}, nil, denied, denied, denied, false},
		{"16_instance_import_resource_grant", "p1", taskClass, operationtype.BackupRestore, instanceResources, alice, bob, []string{"instance:p1/c1|can_manage_backups"}, nil, 0, 0, 0, false},
		{"17_volume_import_owner", "p1", taskClass, operationtype.CustomVolumeBackupRestore, volumeResources, alice, alice, nil, nil, 0, denied, denied, false},
		{"18_bucket_import_owner", "p1", taskClass, operationtype.BucketBackupRestore, bucketResources, alice, alice, nil, nil, 0, denied, denied, false},
		{"19_resource_owner_denied", "p1", taskClass, operationtype.InstanceStart, instanceResources, alice, alice, nil, nil, denied, denied, denied, false},
		{"20_mixed_resources_allowed", "p1", taskClass, operationtype.InstanceStart, mixedResources, alice, mallory, []string{"instance:p1/c1|can_update_state"}, nil, 0, 0, 0, false},
		{"21_mixed_resources_denied", "p1", taskClass, operationtype.InstanceStart, mixedResources, alice, mallory, nil, nil, denied, denied, denied, false},
		{"22_certificate_token_owner", api.ProjectDefaultName, tokenClass, operationtype.CertificateAddToken, nil, alice, alice, []string{"server:incus|can_create_certificates"}, nil, denied, 0, denied, false},
		{"23_cluster_token_owner", api.ProjectDefaultName, tokenClass, operationtype.ClusterJoinToken, nil, alice, alice, []string{"server:incus|can_edit"}, nil, denied, 0, denied, false},
		{"24_token_gate_first", "p1", taskClass, operationtype.CertificateAddToken, nil, alice, alice, nil, nil, denied, denied, denied, false},
		{"25_image_token_owner", "p1", tokenClass, operationtype.ImageToken, imageResources, alice, alice, nil, nil, denied, denied, denied, false},
		{"26_project_failure_peer", "p1", taskClass, operationtype.ImageDownload, nil, alice, mallory, nil, []string{"project:p1|can_view_operations"}, http.StatusInternalServerError, denied, 0, false},
		{"27_project_failure_owner", "p1", taskClass, operationtype.ImageDownload, nil, alice, alice, nil, []string{"project:p1|can_view_operations"}, 0, 0, 0, true},
	}

	for _, row := range cases {
		t.Run(row.name, func(t *testing.T) {
			op := issue393Op(t, row.project, row.class, row.opType, row.resources, row.creator)

			st, authorizer := issue393State(row.grants, row.failures)
			err := operationCheckViewAccess(st, row.caller, op)
			issue393RequireStatus(t, err, row.viewStatus)
			issue393CheckUnique(t, authorizer.checked)
			if row.zeroViewCalls {
				require.Empty(t, authorizer.checked)
			}

			if row.project == "" {
				require.Equal(t, []string{"project:default|can_view_operations"}, authorizer.checked)
			}

			st, authorizer = issue393State(row.grants, row.failures)
			err = operationCheckCancelAccess(st, row.caller, op)
			issue393RequireStatus(t, err, row.cancelStatus)
			issue393CheckUnique(t, authorizer.checked)

			st, authorizer = issue393State(row.grants, row.failures)
			err = operationCheckPermission(st, row.caller, op)
			issue393RequireStatus(t, err, row.permissionStatus)
			issue393CheckUnique(t, authorizer.checked)

			resourceCount := 0
			for _, urls := range row.resources {
				resourceCount += len(urls)
			}

			if resourceCount == 0 {
				require.Empty(t, authorizer.checked)
				objectType, _ := op.Permission()
				if objectType == "" {
					require.ErrorContains(t, err, "Operation has no associated permission")
				}
			}
		})
	}
}

// issue393Suite exercises operation creators in the mock daemon.
type issue393Suite struct {
	daemonTestSuite
}

// TestIssue393OperationCreators runs the creator regression test.
func TestIssue393OperationCreators(t *testing.T) {
	suite.Run(t, &issue393Suite{})
}

// TestBucketRestore checks requestor viewing with distinct requested and effective projects.
func (s *issue393Suite) TestBucketRestore() {
	st := s.d.State()
	err := st.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		_, err := dbCluster.CreateProject(ctx, tx.Tx(), dbCluster.Project{Name: "p1"})
		return err
	})

	s.Req.NoError(err)

	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	index := "name: bk\nbackend: dir\npool: p\ntype: bucket\n"
	s.Req.NoError(tw.WriteHeader(&tar.Header{Name: "backup/index.yaml", Mode: 0o644, Size: int64(len(index))}))
	_, err = tw.Write([]byte(index))
	s.Req.NoError(err)
	s.Req.NoError(tw.Close())

	// The restore loads its pool before creating the operation.
	_, err = dbStoragePoolCreateAndUpdateCache(context.Background(), s.d.State(), "p", "", "mock", map[string]string{})
	s.Req.NoError(err)

	r := issue393Request(http.MethodPost, "/1.0/storage-pools/p/buckets?project=p1", "alice", "oidc")
	resp := createStoragePoolBucketFromBackup(st, r, "p1", api.ProjectDefaultName, bytes.NewReader(buf.Bytes()), "p", "")
	s.Req.Equal(http.StatusAccepted, resp.Code())
	op, err := operations.OperationGetInternal(resp.String())
	s.Req.NoError(err)
	s.Req.Equal("p1", op.Project())
	s.Req.NotNil(op.Requestor())
	s.Req.Equal("alice", op.Requestor().Username)
	s.Req.Equal("oidc", op.Requestor().Protocol)

	ownerState, ownerAuthorizer := issue393State(nil, nil)
	ownerErr := operationCheckViewAccess(ownerState, r, op)
	bob := issue393Request(http.MethodGet, "/1.0/operations/"+op.ID(), "bob", "oidc")
	peerState, _ := issue393State([]string{"project:default|can_create_storage_buckets"}, nil)
	peerErr := operationCheckViewAccess(peerState, bob, op)

	s.Req.NoError(resp.Render(httptest.NewRecorder()))
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	_ = op.Wait(ctx)
	s.Req.True(op.Status().IsFinal(), "operation did not end: %s", op.Status())
	s.Req.NoError(ownerErr)
	s.Req.Empty(ownerAuthorizer.checked)
	s.Req.True(api.StatusErrorCheck(peerErr, http.StatusForbidden), "peer view: %v", peerErr)
}
