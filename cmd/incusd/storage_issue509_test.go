package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	cowsqldb "github.com/cowsql/go-cowsql/cluster/db"
	"github.com/stretchr/testify/suite"

	"github.com/lxc/incus/v7/internal/server/auth"
	serverCluster "github.com/lxc/incus/v7/internal/server/cluster"
	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/internal/server/events"
	"github.com/lxc/incus/v7/internal/server/request"
	"github.com/lxc/incus/v7/internal/server/response"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/logger"
)

type issue509Suite struct {
	daemonTestSuite
}

// TestIssue509StorageTargets checks file routing and registered bucket locations.
func TestIssue509StorageTargets(t *testing.T) {
	suite.Run(t, &issue509Suite{})
}

// fake routes OIDC requests to the recording authorizer.
func (s *issue509Suite) fake() *issue465Authorizer {
	allow, err := auth.LoadAuthorizer(context.Background(), auth.DriverAllow, logger.Log, nil)
	s.Require().NoError(err)

	fake := &issue465Authorizer{Authorizer: allow}
	s.Require().NoError(s.d.authorizer.Configure(map[string]string{"oidc": "issue509"}, map[string]auth.Authorizer{"issue509": fake}, false))
	return fake
}

// fixture creates a member-local pool and an addressed offline member.
func (s *issue509Suite) fixture() (int64, db.NodeInfo) {
	ctx := context.Background()
	st := s.d.State()
	poolID, err := dbStoragePoolCreateAndUpdateCache(ctx, st, "dirpool", "", "dir", map[string]string{"source": s.T().TempDir()})
	s.Require().NoError(err)

	const address = "192.0.2.196:8443"
	var member db.NodeInfo
	var localName string
	err = st.DB.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
		localName, err = tx.GetLocalNodeName(ctx)
		if err != nil {
			return err
		}

		_, err = tx.CreateNode("member2", address)
		if err != nil {
			return err
		}

		err = tx.SetNodeHeartbeat(address, time.Now().Add(-time.Hour))
		if err != nil {
			return err
		}

		member, err = tx.GetNodeByName(ctx, "member2")
		return err
	})
	s.Require().NoError(err)
	s.Require().Equal("none", localName)
	s.Require().True(member.IsOffline(st.GlobalConfig.OfflineThreshold()))
	return poolID, member
}

// request builds an OIDC request with router variables.
func (s *issue509Suite) request(method string, path string, target string, vars map[string]string) *http.Request {
	r := httptest.NewRequest(method, path, nil)
	query := r.URL.Query()
	query.Set("project", api.ProjectDefaultName)
	if target != "" {
		query.Set("target", target)
	}

	r.URL.RawQuery = query.Encode()
	for name, value := range vars {
		r.SetPathValue(name, value)
	}

	ctx := context.WithValue(r.Context(), request.CtxUsername, "alice")
	ctx = context.WithValue(ctx, request.CtxProtocol, api.AuthenticationMethodOIDC)
	return r.WithContext(ctx)
}

// key returns alice's exact permission key.
func (s *issue509Suite) key(object auth.Object, entitlement auth.Entitlement) string {
	return "alice|" + object.String() + "|" + string(entitlement)
}

// render captures a response from a handler or access check.
func (s *issue509Suite) render(resp response.Response) *httptest.ResponseRecorder {
	recorder := httptest.NewRecorder()
	s.Require().NoError(resp.Render(recorder))
	return recorder
}

// errorText decodes the message in an error response.
func (s *issue509Suite) errorText(recorder *httptest.ResponseRecorder) string {
	result := struct {
		Error string `json:"error"`
	}{}
	s.Require().NoError(json.Unmarshal(recorder.Body.Bytes(), &result))
	return result.Error
}

// TestFilesTarget checks explicit targeting and existing holder discovery.
func (s *issue509Suite) TestFilesTarget() {
	previousClustered := s.d.serverClustered
	previousName := s.d.serverName
	defer func() {
		s.d.serverClustered = previousClustered
		s.d.serverName = previousName
	}()

	fake := s.fake()
	defer func() {
		s.Require().NoError(s.d.authorizer.Configure(nil, nil, false))
	}()

	poolID, member := s.fixture()
	err := s.d.db.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		for _, name := range []string{"vol1", "vol2"} {
			id, err := tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, name, "", db.StoragePoolVolumeTypeCustom, poolID, nil, db.StoragePoolVolumeContentTypeFS, time.Now())
			if err != nil {
				return err
			}

			if name == "vol2" {
				_, err = tx.Tx().ExecContext(ctx, "UPDATE storage_volumes SET node_id=? WHERE id=?", member.ID, id)
				if err != nil {
					return err
				}
			}
		}

		return nil
	})
	s.Require().NoError(err)

	s.d.serverClustered = true
	s.d.serverName = "none"
	st := s.d.State()
	members := map[int64]cowsqldb.HeartbeatMember{member.ID: {ID: member.ID, Name: member.Name, Address: member.Address, Online: false}}
	inject := func(_ api.Event, _ events.EventSource) {}
	serverCluster.EventsUpdateListeners(st, members, inject)
	defer serverCluster.EventsUpdateListeners(st, map[int64]cowsqldb.HeartbeatMember{}, inject)

	volumeRequest := func(method string, name string, target string) *http.Request {
		return s.request(method, "/1.0/storage-pools/dirpool/volumes/custom/"+name+"/files?path=/", target, map[string]string{"poolName": "dirpool", "type": "custom", "volumeName": name})
	}

	s.Run("target-permission", func() {
		key := s.key(auth.ObjectStorageVolume(api.ProjectDefaultName, "dirpool", "custom", "vol1", "member2"), auth.EntitlementCanAccessFiles)
		fake.reset([]string{key}, nil, nil)
		r := volumeRequest(http.MethodGet, "vol1", "member2")
		rec := s.render(storagePoolVolumeTypeFileCmd.Get.AccessHandler(s.d, r))
		s.Require().Equal(http.StatusOK, rec.Code, rec.Body.String())
		s.Require().Equal([]string{key}, fake.recorded())
	})

	for _, tc := range []struct {
		name    string
		method  string
		volume  string
		target  string
		code    int
		message string
	}{
		{"get-target", http.MethodGet, "vol1", "member2", http.StatusServiceUnavailable, `Cluster member "member2" is offline`},
		{"head-target", http.MethodHead, "vol1", "member2", http.StatusServiceUnavailable, `Cluster member "member2" is offline`},
		{"delete-target", http.MethodDelete, "vol1", "member2", http.StatusServiceUnavailable, `Cluster member "member2" is offline`},
		{"post-target", http.MethodPost, "vol1", "member2", http.StatusServiceUnavailable, `Cluster member "member2" is offline`},
		{"local-target", http.MethodGet, "vol1", "none", http.StatusInternalServerError, "Pool is not a backend"},
		{"local-untargeted", http.MethodGet, "vol1", "", http.StatusInternalServerError, "Pool is not a backend"},
		{"remote-untargeted", http.MethodGet, "vol2", "", http.StatusInternalServerError, "Target cluster member is unavailable"},
	} {
		s.Run(tc.name, func() {
			r := volumeRequest(tc.method, tc.volume, tc.target)
			rec := s.render(storagePoolVolumeTypeFileHandler(s.d, r))
			s.Require().Equal(tc.code, rec.Code, rec.Body.String())
			s.Require().Equal(tc.message, s.errorText(rec))
		})
	}
}

// TestBucketLocation checks authorization against registered bucket locations.
func (s *issue509Suite) TestBucketLocation() {
	previousClustered := s.d.serverClustered
	previousName := s.d.serverName
	defer func() {
		s.d.serverClustered = previousClustered
		s.d.serverName = previousName
	}()

	fake := s.fake()
	defer func() {
		s.Require().NoError(s.d.authorizer.Configure(nil, nil, false))
	}()

	dirID, member := s.fixture()
	ctx := context.Background()
	objID, err := dbStoragePoolCreateAndUpdateCache(ctx, s.d.State(), "objpool", "", "cephobject", map[string]string{})
	s.Require().NoError(err)
	var remote bool
	err = s.d.db.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
		remote, err = tx.IsRemoteStorage(ctx, objID)
		if err != nil {
			return err
		}

		_, err = tx.CreateStoragePoolBucket(ctx, objID, api.ProjectDefaultName, false, api.StorageBucketsPost{Name: "b1"})
		if err != nil {
			return err
		}

		bucketID, err := tx.CreateStoragePoolBucket(ctx, dirID, api.ProjectDefaultName, true, api.StorageBucketsPost{Name: "b2"})
		if err != nil {
			return err
		}

		_, err = tx.Tx().ExecContext(ctx, "UPDATE storage_buckets SET node_id=? WHERE id=?", member.ID, bucketID)
		if err != nil {
			return err
		}

		for _, name := range []string{"b2", "b3"} {
			_, err = tx.CreateStoragePoolBucket(ctx, dirID, api.ProjectDefaultName, true, api.StorageBucketsPost{Name: name})
			if err != nil {
				return err
			}
		}

		return nil
	})
	s.Require().NoError(err)
	s.Require().True(remote)
	s.d.serverClustered = true
	s.d.serverName = "none"

	for _, tc := range []struct {
		name        string
		clustered   bool
		pool        string
		bucket      string
		target      string
		location    string
		suffix      string
		entitlement auth.Entitlement
		code        int
	}{
		{"remote-target", true, "objpool", "b1", "member2", "", "", auth.EntitlementCanView, http.StatusOK},
		{"remote-local-target", true, "objpool", "b1", "none", "", "", auth.EntitlementCanView, http.StatusOK},
		{"remote-keys-target", true, "objpool", "b1", "member2", "", "/keys", auth.EntitlementCanEdit, http.StatusOK},
		{"remote-backups-target", true, "objpool", "b1", "member2", "", "/backups", auth.EntitlementCanManageBackups, http.StatusOK},
		{"missing-pool-target", true, "nopool", "b1", "member2", "member2", "", auth.EntitlementCanView, http.StatusNotFound},
		{"remote-untargeted", true, "objpool", "b1", "", "", "", auth.EntitlementCanView, http.StatusOK},
		{"local-duplicate-target", true, "dirpool", "b2", "member2", "member2", "", auth.EntitlementCanView, http.StatusOK},
		{"local-duplicate-untargeted", true, "dirpool", "b2", "", "", "", auth.EntitlementCanView, http.StatusOK},
		{"local-unique-untargeted", true, "dirpool", "b3", "", "none", "", auth.EntitlementCanView, http.StatusOK},
		{"standalone-remote-target", false, "objpool", "b1", "member2", "", "", auth.EntitlementCanView, http.StatusOK},
		{"standalone-local-target", false, "dirpool", "b3", "member2", "", "", auth.EntitlementCanView, http.StatusOK},
	} {
		s.Run(tc.name, func() {
			s.d.serverClustered = tc.clustered
			method := http.MethodGet
			access := storagePoolBucketCmd.Get.AccessHandler
			switch tc.suffix {
			case "/keys":
				access = storagePoolBucketKeysCmd.Get.AccessHandler

			case "/backups":
				method = http.MethodPost
				access = storagePoolBucketBackupsCmd.Post.AccessHandler
			}

			key := s.key(auth.ObjectStorageBucket(api.ProjectDefaultName, tc.pool, tc.bucket, tc.location), tc.entitlement)
			fake.reset([]string{key}, nil, nil)
			r := s.request(method, "/1.0/storage-pools/"+tc.pool+"/buckets/"+tc.bucket+tc.suffix, tc.target, map[string]string{"poolName": tc.pool, "bucketName": tc.bucket})
			rec := s.render(access(s.d, r))
			s.Require().Equal(tc.code, rec.Code, rec.Body.String())
			if tc.code == http.StatusNotFound {
				s.Require().Empty(fake.recorded())
			} else {
				s.Require().Equal([]string{key}, fake.recorded())
			}
		})
	}
}
