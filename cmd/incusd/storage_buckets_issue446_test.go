package main

import (
	"archive/tar"
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/suite"

	"github.com/lxc/incus/v7/internal/server/auth"
	"github.com/lxc/incus/v7/internal/server/db"
	dbCluster "github.com/lxc/incus/v7/internal/server/db/cluster"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/request"
	"github.com/lxc/incus/v7/internal/server/response"
	internalUtil "github.com/lxc/incus/v7/internal/util"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/logger"
)

// issue446HandlerRecorder allows everything and records the buckets added to and deleted from it.
type issue446HandlerRecorder struct {
	auth.Authorizer

	mu    sync.Mutex
	calls []string
}

// AddStorageBucket records the added bucket.
func (r *issue446HandlerRecorder) AddStorageBucket(_ context.Context, projectName string, poolName string, bucketName string, location string) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.calls = append(r.calls, "add "+auth.ObjectStorageBucket(projectName, poolName, bucketName, location).String())

	return nil
}

// DeleteStorageBucket records the deleted bucket.
func (r *issue446HandlerRecorder) DeleteStorageBucket(_ context.Context, projectName string, poolName string, bucketName string, location string) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.calls = append(r.calls, "delete "+auth.ObjectStorageBucket(projectName, poolName, bucketName, location).String())

	return nil
}

// recorded returns a copy of the recorded calls.
func (r *issue446HandlerRecorder) recorded() []string {
	r.mu.Lock()
	defer r.mu.Unlock()

	return append([]string{}, r.calls...)
}

type issue446BucketSuite struct {
	daemonTestSuite
}

// TestIssue446BucketHandlers checks the bucket handlers' authorizer registration and project restrictions.
func TestIssue446BucketHandlers(t *testing.T) {
	suite.Run(t, &issue446BucketSuite{})
}

// setup routes unix requests to a recorder and creates the dir pools "dirpool" and "otherpool".
func (s *issue446BucketSuite) setup() *issue446HandlerRecorder {
	allow, err := auth.LoadAuthorizer(context.Background(), auth.DriverAllow, logger.Log, nil)
	s.Require().NoError(err)

	rec := &issue446HandlerRecorder{Authorizer: allow}
	s.Require().NoError(s.d.authorizer.Configure(map[string]string{"unix": "issue446"}, map[string]auth.Authorizer{"issue446": rec}, false))
	s.T().Cleanup(func() { _ = s.d.authorizer.Configure(nil, nil, false) })

	ctx := context.Background()
	st := s.d.State()
	for _, poolName := range []string{"dirpool", "otherpool"} {
		_, err = dbStoragePoolCreateAndUpdateCache(ctx, st, poolName, "", "dir", map[string]string{"source": s.T().TempDir()})
		s.Require().NoError(err)

		err = st.DB.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
			return tx.StoragePoolCreated(poolName)
		})
		s.Require().NoError(err)

		s.Require().NoError(os.MkdirAll(internalUtil.VarPath("storage-pools", poolName, "buckets"), 0o711))
	}

	return rec
}

// request returns a unix request with the given body and path values.
func (s *issue446BucketSuite) request(method string, url string, body io.Reader, pathValues map[string]string) *http.Request {
	req := httptest.NewRequest(method, url, body)
	for key, value := range pathValues {
		req.SetPathValue(key, value)
	}

	ctx := context.WithValue(req.Context(), request.CtxProtocol, "unix")
	ctx = context.WithValue(ctx, request.CtxUsername, "issue446")

	return req.WithContext(ctx)
}

// render returns the response's status code and body.
func (s *issue446BucketSuite) render(resp response.Response) (int, string) {
	rr := httptest.NewRecorder()
	s.Require().NoError(resp.Render(rr))

	return rr.Code, rr.Body.String()
}

// TestCreateDelete checks that a bucket made and deleted through the API is registered once and removed once.
func (s *issue446BucketSuite) TestCreateDelete() {
	rec := s.setup()

	mockMode := s.d.os.MockMode
	s.d.os.MockMode = false
	defer func() { s.d.os.MockMode = mockMode }()

	code, body := s.render(storagePoolBucketsPost(s.d, s.request(http.MethodPost, "/1.0/storage-pools/dirpool/buckets", strings.NewReader(`{"name": "bucket1"}`), map[string]string{"poolName": "dirpool"})))
	s.Require().Equal(http.StatusCreated, code, body)

	object := auth.ObjectStorageBucket(api.ProjectDefaultName, "dirpool", "bucket1", "").String()
	s.Require().Equal([]string{"add " + object}, rec.recorded())

	code, body = s.render(storagePoolBucketDelete(s.d, s.request(http.MethodDelete, "/1.0/storage-pools/dirpool/buckets/bucket1", nil, map[string]string{"poolName": "dirpool", "bucketName": "bucket1"})))
	s.Require().Equal(http.StatusOK, code, body)
	s.Require().Equal([]string{"add " + object, "delete " + object}, rec.recorded())
}

// issue446CountingReader counts the reads of a request body.
type issue446CountingReader struct {
	r     io.Reader
	reads int
}

// Read counts the read and reads from the wrapped reader.
func (c *issue446CountingReader) Read(p []byte) (int, error) {
	c.reads++

	return c.r.Read(p)
}

// bucketBackup returns a bucket backup holding only its index, which names the given pool.
func (s *issue446BucketSuite) bucketBackup(poolName string) *issue446CountingReader {
	index := "name: bucket2\nbackend: dir\npool: " + poolName + "\ntype: bucket\n"

	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	s.Require().NoError(tw.WriteHeader(&tar.Header{Name: "backup/index.yaml", Mode: 0o644, Size: int64(len(index))}))
	_, err := tw.Write([]byte(index))
	s.Require().NoError(err)
	s.Require().NoError(tw.Close())

	return &issue446CountingReader{r: bytes.NewReader(buf.Bytes())}
}

// TestIssue451RestoreRestriction checks that a bucket restore obeys the project's storage pool restrictions, as a create does.
func (s *issue446BucketSuite) TestIssue451RestoreRestriction() {
	s.setup()

	// The projects share the default project's buckets, which is not restricted.
	projects := map[string]map[string]string{
		"p1": {"restricted": "true", "restricted.storage-pools.access": "dirpool"},
		"p2": {"limits.disk.pool.otherpool": "0"},
	}

	err := s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		for name, config := range projects {
			id, err := dbCluster.CreateProject(ctx, tx.Tx(), dbCluster.Project{Name: name})
			if err != nil {
				return err
			}

			err = dbCluster.CreateProjectConfig(ctx, tx.Tx(), id, config)
			if err != nil {
				return err
			}
		}

		return nil
	})
	s.Require().NoError(err)

	restore := func(projectName string, poolName string, body io.Reader) response.Response {
		req := s.request(http.MethodPost, "/1.0/storage-pools/"+poolName+"/buckets?project="+projectName, body, map[string]string{"poolName": poolName})
		req.Header.Set("Content-Type", "application/octet-stream")

		return storagePoolBucketsPost(s.d, req)
	}

	for _, projectName := range []string{"p1", "p2"} {
		s.Run("restore_refused_"+projectName, func() {
			// The backup names an allowed pool, the restore goes to the forbidden one.
			body := s.bucketBackup("dirpool")
			resp := restore(projectName, "otherpool", body)
			s.Require().NotEqual(http.StatusAccepted, resp.Code(), "The restore into a forbidden pool was accepted")

			code, out := s.render(resp)
			s.Require().NotEqual(http.StatusAccepted, code)
			s.Require().Contains(out, `Storage pool \"otherpool\" not allowed for project \"`+projectName+`\"`)
			s.Require().Zero(body.reads, "The backup was read before the restriction was checked")
		})
	}

	s.Run("restore_allowed", func() {
		resp := restore("p1", "dirpool", s.bucketBackup("otherpool"))
		s.Require().Equal(http.StatusAccepted, resp.Code(), "%v", resp)

		op, err := operations.OperationGetInternal(resp.String())
		s.Require().NoError(err)

		code, out := s.render(resp)
		s.Require().Equal(http.StatusAccepted, code, out)

		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		_ = op.Wait(ctx)
		s.Require().True(op.Status().IsFinal(), "The restore did not end: %s", op.Status())
	})

	s.Run("create_refused", func() {
		code, out := s.render(storagePoolBucketsPost(s.d, s.request(http.MethodPost, "/1.0/storage-pools/otherpool/buckets?project=p1", strings.NewReader(`{"name": "bucket3"}`), map[string]string{"poolName": "otherpool"})))
		s.Require().NotEqual(http.StatusOK, code)
		s.Require().Contains(out, `Storage pool \"otherpool\" not allowed for project \"p1\"`)
	})
}
