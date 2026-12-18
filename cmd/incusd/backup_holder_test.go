package main

import (
	"context"
	"crypto/tls"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/suite"

	clusterRequest "github.com/lxc/incus/v7/internal/server/cluster/request"
	"github.com/lxc/incus/v7/internal/server/db"
	dbCluster "github.com/lxc/incus/v7/internal/server/db/cluster"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/project"
	"github.com/lxc/incus/v7/internal/server/response"
	internalUtil "github.com/lxc/incus/v7/internal/util"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/logger"
)

type backupHolderTestSuite struct {
	daemonTestSuite
}

// TestBackupHolder checks that stored-backup requests reach the cluster member that holds the backup's file.
func TestBackupHolder(t *testing.T) {
	suite.Run(t, &backupHolderTestSuite{})
}

// backupHolderRequest is a request received by a fake cluster member.
type backupHolderRequest struct {
	method    string
	path      string
	query     string
	userAgent string
	body      string
}

// backupHolderMember is a fake cluster member that records its requests and answers holder probes with a fixed status.
type backupHolderMember struct {
	mu       sync.Mutex
	requests []backupHolderRequest
}

// received returns the requests the member received.
func (m *backupHolderMember) received() []backupHolderRequest {
	m.mu.Lock()
	defer m.mu.Unlock()

	return append([]backupHolderRequest{}, m.requests...)
}

// backupHolderLogger records the warnings about backup files on members that could not be checked.
type backupHolderLogger struct {
	logger.Logger

	mu       sync.Mutex
	warnings []logger.Ctx
}

// Warn records the warning about unchecked members and passes everything on.
func (l *backupHolderLogger) Warn(msg string, args ...logger.Ctx) {
	if strings.HasPrefix(msg, "Deleted backup record whose file may remain") {
		l.mu.Lock()
		l.warnings = append(l.warnings, args...)
		l.mu.Unlock()
	}

	l.Logger.Warn(msg, args...)
}

// clustered makes the daemon a cluster member until the returned function runs.
func (s *backupHolderTestSuite) clustered() func() {
	s.d.serverClustered = true

	return func() { s.d.serverClustered = false }
}

// addMember starts a fake member answering holder probes with probeStatus, and registers it with the given heartbeat.
func (s *backupHolderTestSuite) addMember(name string, probeStatus int, heartbeat time.Time) *backupHolderMember {
	member := &backupHolderMember{}

	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		member.mu.Lock()
		member.requests = append(member.requests, backupHolderRequest{method: r.Method, path: r.URL.Path, query: r.URL.RawQuery, userAgent: r.UserAgent(), body: string(body)})
		member.mu.Unlock()

		if r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/export") {
			_, _ = w.Write([]byte("archive on " + name))
			return
		}

		w.Header().Set("Content-Type", "application/json")
		if r.Method == http.MethodGet {
			w.WriteHeader(probeStatus)
		}

		_, _ = w.Write([]byte(`{"type":"sync","status":"Success","status_code":200,"metadata":{}}`))
	}))
	server.TLS = &tls.Config{Certificates: []tls.Certificate{s.d.endpoints.NetworkCert().KeyPair()}}
	server.StartTLS()
	s.T().Cleanup(server.Close)

	s.addMemberRow(name, server.Listener.Addr().String(), heartbeat)

	return member
}

// addMemberRow registers a cluster member with the given heartbeat.
func (s *backupHolderTestSuite) addMemberRow(name string, address string, heartbeat time.Time) {
	err := s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		_, err := tx.CreateNode(name, address)
		if err != nil {
			return err
		}

		return tx.SetNodeHeartbeat(address, heartbeat)
	})
	s.Require().NoError(err)
}

// createInstanceBackups creates the instance "c1" on member with the given backups, each with its file if withFiles.
func (s *backupHolderTestSuite) createInstanceBackups(member string, withFiles bool, backupNames ...string) {
	err := s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		id, err := dbCluster.CreateInstance(ctx, tx.Tx(), dbCluster.Instance{Project: api.ProjectDefaultName, Name: "c1", Node: member, Type: instancetype.Container, Architecture: 1, CreationDate: time.Now()})
		if err != nil {
			return err
		}

		for _, backupName := range backupNames {
			err = tx.CreateInstanceBackup(ctx, db.InstanceBackup{InstanceID: int(id), Name: "c1/" + backupName, CreationDate: time.Now(), ExpiryDate: time.Now().Add(time.Hour)})
			if err != nil {
				return err
			}
		}

		return nil
	})
	s.Require().NoError(err)

	if withFiles {
		for _, backupName := range backupNames {
			s.writeFile(internalUtil.VarPath("backups", "instances", project.Instance(api.ProjectDefaultName, "c1/"+backupName)))
		}
	}
}

// createBucketBackups creates the bucket "gamma" of the dir pool "bpool" with the given backups and no archives.
func (s *backupHolderTestSuite) createBucketBackups(poolWide bool, backupNames ...string) {
	_, err := dbStoragePoolCreateAndUpdateCache(context.Background(), s.d.State(), "bpool", "", "dir", map[string]string{"source": s.T().TempDir()})
	s.Require().NoError(err)

	err = s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		poolID, err := tx.GetStoragePoolID(ctx, "bpool")
		if err != nil {
			return err
		}

		bucketID, err := tx.CreateStoragePoolBucket(ctx, poolID, api.ProjectDefaultName, false, api.StorageBucketsPost{Name: "gamma"})
		if err != nil {
			return err
		}

		if !poolWide {
			_, err = tx.Tx().ExecContext(ctx, "UPDATE storage_buckets SET node_id = ? WHERE id = ?", tx.GetNodeID(), bucketID)
			if err != nil {
				return err
			}
		}

		for _, backupName := range backupNames {
			err = tx.CreateStoragePoolBucketBackup(ctx, db.StoragePoolBucketBackup{BucketID: bucketID, Name: "gamma/" + backupName, CreationDate: time.Now(), ExpiryDate: time.Now().Add(time.Hour)})
			if err != nil {
				return err
			}
		}

		return nil
	})
	s.Require().NoError(err)
}

// writeFile creates a backup file.
func (s *backupHolderTestSuite) writeFile(path string) {
	s.Require().NoError(os.MkdirAll(filepath.Dir(path), 0o700))
	s.Require().NoError(os.WriteFile(path, []byte("archive"), 0o600))
}

// instanceBackupNames returns the names of the instance backup records of "c1".
func (s *backupHolderTestSuite) instanceBackupNames() []string {
	var names []string

	err := s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		var err error
		names, err = tx.GetInstanceBackups(ctx, api.ProjectDefaultName, "c1")

		return err
	})
	s.Require().NoError(err)

	return names
}

// bucketBackupNames returns the names of the backup records of the bucket "gamma".
func (s *backupHolderTestSuite) bucketBackupNames() []string {
	var names []string

	err := s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		poolID, err := tx.GetStoragePoolID(ctx, "bpool")
		if err != nil {
			return err
		}

		bucket, err := tx.GetStoragePoolBucket(ctx, poolID, api.ProjectDefaultName, false, "gamma")
		if err != nil {
			return err
		}

		names, err = tx.GetStoragePoolBucketBackupsName(ctx, bucket.ID)

		return err
	})
	s.Require().NoError(err)

	return names
}

// serve runs a handler with the given path values, waits for its operation, if any, and returns the rendered answer.
func (s *backupHolderTestSuite) serve(handler func(d *Daemon, r *http.Request) response.Response, method string, url string, body string, values map[string]string, notification bool) (int, string, error) {
	req := httptest.NewRequest(method, url, strings.NewReader(body))
	for key, value := range values {
		req.SetPathValue(key, value)
	}

	if notification {
		req.Header.Set("User-Agent", clusterRequest.UserAgentNotifier)
	}

	resp := func() response.Response {
		s.d.os.MockMode = false
		defer func() { s.d.os.MockMode = true }()

		return handler(s.d, req)
	}()

	rec := httptest.NewRecorder()
	if resp.Code() != http.StatusAccepted {
		err := resp.Render(rec)
		return rec.Code, rec.Body.String(), err
	}

	op, err := operations.OperationGetInternal(resp.String())
	s.Require().NoError(err)
	s.Require().NoError(resp.Render(rec))

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	return rec.Code, rec.Body.String(), op.Wait(ctx)
}

// instanceBackupHolderValues returns the path values of a backup request of the instance "c1".
func instanceBackupHolderValues(backupName string) map[string]string {
	return map[string]string{"name": "c1", "backupName": backupName}
}

// bucketBackupHolderValues returns the path values of a backup request of the bucket "gamma".
func bucketBackupHolderValues(backupName string) map[string]string {
	return map[string]string{"poolName": "bpool", "bucketName": "gamma", "backupName": backupName}
}

// TestInstanceDeleteHandedToHolder checks that deleting a backup whose file is on another member is handed over to that member.
func (s *backupHolderTestSuite) TestInstanceDeleteHandedToHolder() {
	restore := s.clustered()
	defer restore()

	holder := s.addMember("m2", http.StatusOK, time.Now())
	s.createInstanceBackups("none", false, "b0", "export")

	for _, backupName := range []string{"b0", "export"} {
		code, body, err := s.serve(instanceBackupDelete, "DELETE", "/1.0/instances/c1/backups/"+backupName+"?target=m9", "", instanceBackupHolderValues(backupName), false)
		s.NoError(err, backupName)
		s.Equal(http.StatusOK, code, body)
	}

	s.Equal([]backupHolderRequest{
		{method: "GET", path: "/1.0/instances/c1/backups/b0", userAgent: clusterRequest.UserAgentNotifier},
		{method: "DELETE", path: "/1.0/instances/c1/backups/b0", userAgent: clusterRequest.UserAgentNotifier},
		{method: "GET", path: "/1.0/instances/c1/backups/export", userAgent: clusterRequest.UserAgentNotifier},
		{method: "DELETE", path: "/1.0/instances/c1/backups/export", userAgent: clusterRequest.UserAgentNotifier},
	}, holder.received())

	// The holder deletes the records: the fake left them, and so must this member.
	s.ElementsMatch([]string{"c1/b0", "c1/export"}, s.instanceBackupNames())
}

// TestHandedOverRequestsUseLocalFile checks that a handed-over request is served only from this member's own file.
func (s *backupHolderTestSuite) TestHandedOverRequestsUseLocalFile() {
	restore := s.clustered()
	defer restore()

	other := s.addMember("m2", http.StatusOK, time.Now())
	s.createInstanceBackups("m2", false, "b0", "b1")
	s.writeFile(internalUtil.VarPath("backups", "instances", "c1/b0"))

	// A handed-over delete is served here, although the instance is on another member.
	code, body, err := s.serve(instanceBackupDelete, "DELETE", "/1.0/instances/c1/backups/b0", "", instanceBackupHolderValues("b0"), true)
	s.NoError(err)
	s.Equal(http.StatusAccepted, code, body)
	s.NoFileExists(internalUtil.VarPath("backups", "instances", "c1/b0"))

	// Without the file here, a handed-over delete is refused and keeps the record.
	code, _, _ = s.serve(instanceBackupDelete, "DELETE", "/1.0/instances/c1/backups/b1", "", instanceBackupHolderValues("b1"), true)
	s.Equal(http.StatusNotFound, code)
	s.Empty(other.received())

	err = s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		_, err := tx.GetInstanceBackup(ctx, api.ProjectDefaultName, "c1/b1")
		return err
	})
	s.NoError(err)
}

// TestProbeAnswersFromLocalFile checks that a holder probe is answered from this member's own file, and ordinary reads are unchanged.
func (s *backupHolderTestSuite) TestProbeAnswersFromLocalFile() {
	restore := s.clustered()
	defer restore()

	holder := s.addMember("m2", http.StatusOK, time.Now())
	s.createInstanceBackups("none", false, "b0")
	s.createBucketBackups(true, "g0")

	code, _, _ := s.serve(instanceBackupGet, "GET", "/1.0/instances/c1/backups/b0", "", instanceBackupHolderValues("b0"), true)
	s.Equal(http.StatusNotFound, code, "instance probe without the file")

	code, _, _ = s.serve(storagePoolBucketBackupGet, "GET", "/1.0/storage-pools/bpool/buckets/gamma/backups/g0", "", bucketBackupHolderValues("g0"), true)
	s.Equal(http.StatusNotFound, code, "bucket probe without the archive")

	code, _, _ = s.serve(instanceBackupGet, "GET", "/1.0/instances/c1/backups/b0", "", instanceBackupHolderValues("b0"), false)
	s.Equal(http.StatusOK, code, "ordinary instance read without the file")

	code, _, _ = s.serve(storagePoolBucketBackupGet, "GET", "/1.0/storage-pools/bpool/buckets/gamma/backups/g0", "", bucketBackupHolderValues("g0"), false)
	s.Equal(http.StatusOK, code, "ordinary bucket read without the archive")
	s.Empty(holder.received())

	s.writeFile(internalUtil.VarPath("backups", "instances", "c1/b0"))
	s.writeFile(internalUtil.VarPath("backups", "buckets", "bpool", project.StorageBucket(api.ProjectDefaultName, "gamma/g0")))

	code, _, _ = s.serve(instanceBackupGet, "GET", "/1.0/instances/c1/backups/b0", "", instanceBackupHolderValues("b0"), true)
	s.Equal(http.StatusOK, code, "instance probe with the file")

	code, _, _ = s.serve(storagePoolBucketBackupGet, "GET", "/1.0/storage-pools/bpool/buckets/gamma/backups/g0", "", bucketBackupHolderValues("g0"), true)
	s.Equal(http.StatusOK, code, "bucket probe with the archive")
}

// TestBucketBackupHandedToHolder checks that delete, rename and export of a pool-wide bucket backup reach the member holding its archive.
func (s *backupHolderTestSuite) TestBucketBackupHandedToHolder() {
	restore := s.clustered()
	defer restore()

	holder := s.addMember("m2", http.StatusOK, time.Now())
	s.createBucketBackups(true, "g0", "g1", "g2")

	code, body, err := s.serve(storagePoolBucketBackupDelete, "DELETE", "/1.0/storage-pools/bpool/buckets/gamma/backups/g0?target=none", "", bucketBackupHolderValues("g0"), false)
	s.NoError(err)
	s.Equal(http.StatusOK, code, body)

	code, body, err = s.serve(storagePoolBucketBackupPost, "POST", "/1.0/storage-pools/bpool/buckets/gamma/backups/g1?target=none", `{"name": "g9"}`, bucketBackupHolderValues("g1"), false)
	s.NoError(err)
	s.Equal(http.StatusOK, code, body)

	code, body, err = s.serve(storagePoolBucketBackupExportGet, "GET", "/1.0/storage-pools/bpool/buckets/gamma/backups/g2/export?target=none", "", bucketBackupHolderValues("g2"), false)
	s.NoError(err)
	s.Equal(http.StatusOK, code)
	s.Equal("archive on m2", body)

	probe := backupHolderRequest{method: "GET", userAgent: clusterRequest.UserAgentNotifier}
	s.Equal([]backupHolderRequest{
		{method: probe.method, path: "/1.0/storage-pools/bpool/buckets/gamma/backups/g0", userAgent: probe.userAgent},
		{method: "DELETE", path: "/1.0/storage-pools/bpool/buckets/gamma/backups/g0", userAgent: clusterRequest.UserAgentNotifier},
		{method: probe.method, path: "/1.0/storage-pools/bpool/buckets/gamma/backups/g1", userAgent: probe.userAgent},
		{method: "POST", path: "/1.0/storage-pools/bpool/buckets/gamma/backups/g1", userAgent: clusterRequest.UserAgentNotifier, body: `{"name": "g9"}`},
		{method: probe.method, path: "/1.0/storage-pools/bpool/buckets/gamma/backups/g2", userAgent: probe.userAgent},
		{method: "GET", path: "/1.0/storage-pools/bpool/buckets/gamma/backups/g2/export", userAgent: clusterRequest.UserAgentNotifier},
	}, holder.received())

	// The holder changes the records: the fake left them, and so must this member.
	s.ElementsMatch([]string{"gamma/g0", "gamma/g1", "gamma/g2"}, s.bucketBackupNames())
}

// TestDeleteWithoutHolder checks that a backup whose file no member holds stays deletable, with a warning naming the members that could not be checked.
func (s *backupHolderTestSuite) TestDeleteWithoutHolder() {
	restore := s.clustered()
	defer restore()

	warnLog := &backupHolderLogger{Logger: logger.Log}
	logger.Log = warnLog
	defer func() { logger.Log = warnLog.Logger }()

	checked := s.addMember("m2", http.StatusNotFound, time.Now())
	s.createInstanceBackups("none", false, "b0", "b1")
	s.createBucketBackups(true, "g0", "g1")

	// Every member was checked: the records go without a warning.
	_, _, err := s.serve(instanceBackupDelete, "DELETE", "/1.0/instances/c1/backups/b0", "", instanceBackupHolderValues("b0"), false)
	s.NoError(err)
	_, _, err = s.serve(storagePoolBucketBackupDelete, "DELETE", "/1.0/storage-pools/bpool/buckets/gamma/backups/g0", "", bucketBackupHolderValues("g0"), false)
	s.NoError(err)
	s.Empty(warnLog.warnings)

	// An offline member and a failing one could not be checked: the records still go, with a warning naming both.
	offline := s.addMember("m3", http.StatusOK, time.Now().Add(-time.Hour))
	failing := s.addMember("m4", http.StatusInternalServerError, time.Now())

	_, _, err = s.serve(instanceBackupDelete, "DELETE", "/1.0/instances/c1/backups/b1", "", instanceBackupHolderValues("b1"), false)
	s.NoError(err)
	_, _, err = s.serve(storagePoolBucketBackupDelete, "DELETE", "/1.0/storage-pools/bpool/buckets/gamma/backups/g1", "", bucketBackupHolderValues("g1"), false)
	s.NoError(err)

	s.Empty(s.instanceBackupNames())
	s.Empty(s.bucketBackupNames())
	s.Equal([]logger.Ctx{
		{"project": api.ProjectDefaultName, "backup": "c1/b1", "members": "m3, m4"},
		{"project": api.ProjectDefaultName, "backup": "gamma/g1", "members": "m3, m4"},
	}, warnLog.warnings)

	s.Len(checked.received(), 4)
	s.Len(failing.received(), 2)
	s.Empty(offline.received())
}

// TestBucketBackupWithoutHolder checks that rename and export of a pool-wide bucket backup whose archive no member holds are refused.
func (s *backupHolderTestSuite) TestBucketBackupWithoutHolder() {
	restore := s.clustered()
	defer restore()

	checked := s.addMember("m2", http.StatusNotFound, time.Now())
	s.createBucketBackups(true, "g0")

	code, _, _ := s.serve(storagePoolBucketBackupPost, "POST", "/1.0/storage-pools/bpool/buckets/gamma/backups/g0", `{"name": "g9"}`, bucketBackupHolderValues("g0"), false)
	s.Equal(http.StatusNotFound, code, "rename, every member checked")

	code, _, _ = s.serve(storagePoolBucketBackupExportGet, "GET", "/1.0/storage-pools/bpool/buckets/gamma/backups/g0/export", "", bucketBackupHolderValues("g0"), false)
	s.Equal(http.StatusNotFound, code, "export, every member checked")
	s.Len(checked.received(), 2)

	offline := s.addMember("m3", http.StatusOK, time.Now().Add(-time.Hour))

	code, body, _ := s.serve(storagePoolBucketBackupPost, "POST", "/1.0/storage-pools/bpool/buckets/gamma/backups/g0", `{"name": "g9"}`, bucketBackupHolderValues("g0"), false)
	s.Equal(http.StatusServiceUnavailable, code, "rename, m3 not checked")
	s.Contains(body, "m3")

	code, body, _ = s.serve(storagePoolBucketBackupExportGet, "GET", "/1.0/storage-pools/bpool/buckets/gamma/backups/g0/export", "", bucketBackupHolderValues("g0"), false)
	s.Equal(http.StatusServiceUnavailable, code, "export, m3 not checked")
	s.Contains(body, "m3")

	s.Equal([]string{"gamma/g0"}, s.bucketBackupNames())
	s.Empty(offline.received())
}

// TestMultipleBackupHolders checks that ambiguous archives cause a conflict without handing off or changing records.
func (s *backupHolderTestSuite) TestMultipleBackupHolders() {
	restore := s.clustered()
	defer restore()

	absent := s.addMember("m2", http.StatusNotFound, time.Now())
	first := s.addMember("m3", http.StatusOK, time.Now())
	second := s.addMember("m4", http.StatusOK, time.Now())
	s.createInstanceBackups("none", false, "b0")
	s.createBucketBackups(true, "g0")

	cases := []struct {
		handler func(*Daemon, *http.Request) response.Response
		method  string
		url     string
		body    string
		values  map[string]string
	}{
		{instanceBackupDelete, "DELETE", "/1.0/instances/c1/backups/b0", "", instanceBackupHolderValues("b0")},
		{storagePoolBucketBackupDelete, "DELETE", "/1.0/storage-pools/bpool/buckets/gamma/backups/g0", "", bucketBackupHolderValues("g0")},
		{storagePoolBucketBackupPost, "POST", "/1.0/storage-pools/bpool/buckets/gamma/backups/g0", `{"name": "g9"}`, bucketBackupHolderValues("g0")},
		{storagePoolBucketBackupExportGet, "GET", "/1.0/storage-pools/bpool/buckets/gamma/backups/g0/export", "", bucketBackupHolderValues("g0")},
	}

	for _, test := range cases {
		code, body, err := s.serve(test.handler, test.method, test.url, test.body, test.values, false)
		s.NoError(err, test.method+" "+test.url)
		s.Equal(http.StatusConflict, code, body)
		s.Contains(body, "m3, m4")
		s.NotContains(body, "m2")
		s.Equal([]string{"c1/b0"}, s.instanceBackupNames())
		s.Equal([]string{"gamma/g0"}, s.bucketBackupNames())
	}

	expected := []backupHolderRequest{
		{method: "GET", path: "/1.0/instances/c1/backups/b0", userAgent: clusterRequest.UserAgentNotifier},
		{method: "GET", path: "/1.0/storage-pools/bpool/buckets/gamma/backups/g0", userAgent: clusterRequest.UserAgentNotifier},
		{method: "GET", path: "/1.0/storage-pools/bpool/buckets/gamma/backups/g0", userAgent: clusterRequest.UserAgentNotifier},
		{method: "GET", path: "/1.0/storage-pools/bpool/buckets/gamma/backups/g0", userAgent: clusterRequest.UserAgentNotifier},
	}

	s.Equal(expected, absent.received())
	s.Equal(expected, first.received())
	s.Equal(expected, second.received())
}

// TestDeletedBackupNotExported checks that an export of a backup without a record is refused without asking other members.
func (s *backupHolderTestSuite) TestDeletedBackupNotExported() {
	restore := s.clustered()
	defer restore()

	holder := s.addMember("m2", http.StatusOK, time.Now())
	s.createBucketBackups(true, "g0")

	// The archive of "g1" stayed on m2 when its record was deleted while m2 was offline.
	code, body, err := s.serve(storagePoolBucketBackupExportGet, "GET", "/1.0/storage-pools/bpool/buckets/gamma/backups/g1/export", "", bucketBackupHolderValues("g1"), false)
	s.NoError(err)
	s.Equal(http.StatusNotFound, code, body)
	s.Empty(holder.received())
}

// TestNoSearch checks that no member is asked when the file is here, on a standalone server, or for a member-local bucket.
func (s *backupHolderTestSuite) TestNoSearch() {
	holder := s.addMember("m2", http.StatusOK, time.Now())
	s.createInstanceBackups("none", false, "b0", "b1")
	s.writeFile(internalUtil.VarPath("backups", "instances", "c1/b1"))
	s.createBucketBackups(false, "g0")

	// Standalone server: the record of a missing file goes as before.
	_, _, err := s.serve(instanceBackupDelete, "DELETE", "/1.0/instances/c1/backups/b0", "", instanceBackupHolderValues("b0"), false)
	s.NoError(err)

	restore := s.clustered()
	defer restore()

	// The file is here.
	_, _, err = s.serve(instanceBackupDelete, "DELETE", "/1.0/instances/c1/backups/b1", "", instanceBackupHolderValues("b1"), false)
	s.NoError(err)

	// A member-local bucket's archives are on its member.
	_, _, err = s.serve(storagePoolBucketBackupPost, "POST", "/1.0/storage-pools/bpool/buckets/gamma/backups/g0", `{"name": "g9"}`, bucketBackupHolderValues("g0"), false)
	s.Error(err)

	_, _, err = s.serve(storagePoolBucketBackupExportGet, "GET", "/1.0/storage-pools/bpool/buckets/gamma/backups/g0/export", "", bucketBackupHolderValues("g0"), false)
	s.Error(err)

	_, _, err = s.serve(storagePoolBucketBackupDelete, "DELETE", "/1.0/storage-pools/bpool/buckets/gamma/backups/g0", "", bucketBackupHolderValues("g0"), false)
	s.NoError(err)

	s.Empty(holder.received())
	s.Empty(s.instanceBackupNames())
	s.Empty(s.bucketBackupNames())
}
