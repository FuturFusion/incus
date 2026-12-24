package main

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	cowsqldb "github.com/cowsql/go-cowsql/cluster/db"
	"github.com/stretchr/testify/suite"

	"github.com/lxc/incus/v7/internal/server/auth"
	serverCluster "github.com/lxc/incus/v7/internal/server/cluster"
	"github.com/lxc/incus/v7/internal/server/db"
	dbCluster "github.com/lxc/incus/v7/internal/server/db/cluster"
	"github.com/lxc/incus/v7/internal/server/events"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/request"
	"github.com/lxc/incus/v7/internal/server/response"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/logger"
	localtls "github.com/lxc/incus/v7/shared/tls"
)

type issue496Suite struct {
	daemonTestSuite
}

// TestIssue496VolumeAuthorization checks member moves and registered volume locations.
func TestIssue496VolumeAuthorization(t *testing.T) {
	suite.Run(t, &issue496Suite{})
}

// issue496Body counts bytes read during authorization.
type issue496Body struct {
	reader io.Reader
	read   int
}

// Read counts bytes read from the underlying reader.
func (b *issue496Body) Read(p []byte) (int, error) {
	n, err := b.reader.Read(p)
	b.read += n
	return n, err
}

// Close implements the request body's closer.
func (b *issue496Body) Close() error {
	return nil
}

// fake routes OIDC requests to the recording fine-grained authorizer.
func (s *issue496Suite) fake() *issue465Authorizer {
	allow, err := auth.LoadAuthorizer(context.Background(), auth.DriverAllow, logger.Log, nil)
	s.Req.NoError(err)

	fake := &issue465Authorizer{Authorizer: allow}
	s.Req.NoError(s.d.authorizer.Configure(map[string]string{"oidc": "issue496"}, map[string]auth.Authorizer{"issue496": fake}, false))
	s.T().Cleanup(func() { _ = s.d.authorizer.Configure(nil, nil, false) })

	return fake
}

// key returns the exact permission key expected for alice.
func (s *issue496Suite) key(pool string, volumeType string, name string, location string, entitlement auth.Entitlement) string {
	return "alice|" + auth.ObjectStorageVolume(api.ProjectDefaultName, pool, volumeType, name, location).String() + "|" + string(entitlement)
}

// volumeRequest sets the router values and identity used by the real handlers.
func (s *issue496Suite) volumeRequest(method string, pool string, volumeType string, name string, suffix string, target string, body string) (*http.Request, *issue496Body) {
	url := "/1.0/storage-pools/" + pool + "/volumes/" + volumeType + "/" + name + suffix + "?project=default"
	if target != "" {
		url += "&target=" + target
	}

	counting := &issue496Body{reader: strings.NewReader(body)}
	r := httptest.NewRequest(method, url, nil)
	r.Body = counting
	r.SetPathValue("poolName", pool)
	r.SetPathValue("type", volumeType)
	r.SetPathValue("volumeName", name)
	if suffix == "/snapshots/snap0" {
		r.SetPathValue("snapshotName", "snap0")
	}

	r = r.WithContext(context.WithValue(context.WithValue(r.Context(), request.CtxUsername, "alice"), request.CtxProtocol, api.AuthenticationMethodOIDC))
	return r, counting
}

// render captures the HTTP response without running an access check a second time.
func (s *issue496Suite) render(resp response.Response) *httptest.ResponseRecorder {
	recorder := httptest.NewRecorder()
	s.Req.NoError(resp.Render(recorder))
	return recorder
}

// errorText reads the error message from a rendered response.
func (s *issue496Suite) errorText(recorder *httptest.ResponseRecorder) string {
	result := struct {
		Error string `json:"error"`
	}{}
	s.Req.NoError(json.Unmarshal(recorder.Body.Bytes(), &result))
	return result.Error
}

// waitAccepted lets a tip-side operation finish before another row or fixture cleanup.
func (s *issue496Suite) waitAccepted(recorder *httptest.ResponseRecorder) bool {
	if recorder.Code != http.StatusAccepted {
		return true
	}

	// Extract the accepted operation using checked assertions.
	result := api.ResponseRaw{}
	err := json.Unmarshal(recorder.Body.Bytes(), &result)
	if !s.NoError(err) {
		return false
	}

	metadata, ok := result.Metadata.(map[string]any)
	if !s.True(ok, recorder.Body.String()) {
		return false
	}

	id, ok := metadata["id"].(string)
	if !s.True(ok, recorder.Body.String()) {
		return false
	}

	op, err := operations.OperationGetInternal(id)
	if !s.NoError(err) {
		return false
	}

	// The operation's result is irrelevant, but it must stop before cleanup.
	waitCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = op.Wait(waitCtx)
	return s.NoError(waitCtx.Err(), "Accepted operation did not finish")
}

// fixture creates local and shared volumes and an addressed offline member.
func (s *issue496Suite) fixture() map[int64]cowsqldb.HeartbeatMember {
	// The shared driver only needs these tools to report its version.
	binDir := s.T().TempDir()
	for _, name := range []string{"ceph", "rbd"} {
		s.Req.NoError(os.WriteFile(filepath.Join(binDir, name), []byte("#!/bin/sh\necho 'ceph version 19.2.0 (0) squid (stable)'\n"), 0o755))
	}

	s.T().Setenv("PATH", binDir)
	ctx := context.Background()
	st := s.d.State()

	// Create both pool types using the existing database fixture.
	dirID, err := dbStoragePoolCreateAndUpdateCache(ctx, st, "dirpool", "", "dir", map[string]string{"source": s.T().TempDir()})
	s.Req.NoError(err)
	sharedID, err := dbStoragePoolCreateAndUpdateCache(ctx, st, "shared", "", "ceph", map[string]string{"ceph.rbd.du": "false"})
	s.Req.NoError(err)

	const address = "192.0.2.196:8443"
	var member2 int64
	var local, sharedLocation string
	var remote, offline bool
	err = st.DB.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
		var err error

		// Give the remote member an address and an expired heartbeat.
		local, err = tx.GetLocalNodeName(ctx)
		if err != nil {
			return err
		}

		member2, err = tx.CreateNode("member2", address)
		if err != nil {
			return err
		}

		err = tx.SetNodeHeartbeat(address, time.Now().Add(-time.Hour))
		if err != nil {
			return err
		}

		// Instance volumes and custom volumes exercise both owner-resolution paths.
		for _, volume := range []struct {
			poolID     int64
			name       string
			volumeType int
			onMember2  bool
		}{
			{dirID, "vol1", db.StoragePoolVolumeTypeCustom, false},
			{sharedID, "vol1", db.StoragePoolVolumeTypeCustom, false},
			{dirID, "c1", db.StoragePoolVolumeTypeContainer, false},
			{dirID, "vol2", db.StoragePoolVolumeTypeCustom, true},
			{dirID, "vm1", db.StoragePoolVolumeTypeVM, true},
			{sharedID, "attached", db.StoragePoolVolumeTypeCustom, false},

			// An image volume exists on each member that uses the image.
			{dirID, "img1", db.StoragePoolVolumeTypeImage, true},
			{dirID, "img1", db.StoragePoolVolumeTypeImage, false},
		} {
			id, err := tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, volume.name, "", volume.volumeType, volume.poolID, nil, db.StoragePoolVolumeContentTypeFS, time.Now())
			if err != nil {
				return err
			}

			if volume.onMember2 {
				_, err = tx.Tx().ExecContext(ctx, "UPDATE storage_volumes SET node_id=? WHERE id=?", member2, id)
				if err != nil {
					return err
				}
			}
		}

		// An instance on member2 uses the shared volume attached.
		instID, err := dbCluster.CreateInstance(ctx, tx.Tx(), dbCluster.Instance{Project: api.ProjectDefaultName, Name: "remote-instance", Node: "member2", Type: instancetype.Container, Architecture: 1, CreationDate: time.Now()})
		if err != nil {
			return err
		}

		devices, err := dbCluster.APIToDevices(map[string]map[string]string{"data": {"type": "disk", "pool": "shared", "source": "attached", "path": "/mnt"}})
		if err != nil {
			return err
		}

		err = dbCluster.CreateInstanceDevices(ctx, tx.Tx(), instID, devices)
		if err != nil {
			return err
		}

		// A separate storage project makes the cross-project refusal observable.
		id, err := dbCluster.CreateProject(ctx, tx.Tx(), dbCluster.Project{Name: "p2"})
		if err != nil {
			return err
		}

		err = dbCluster.CreateProjectConfig(ctx, tx.Tx(), id, map[string]string{"features.storage.volumes": "true"})
		if err != nil {
			return err
		}

		// Verify that the shared fixture is registered without a member.
		remote, err = tx.IsRemoteStorage(ctx, sharedID)
		if err != nil {
			return err
		}

		volume, err := tx.GetStoragePoolVolume(ctx, sharedID, api.ProjectDefaultName, db.StoragePoolVolumeTypeCustom, "vol1", true)
		if err != nil {
			return err
		}

		sharedLocation = volume.Location
		node, err := tx.GetNodeByName(ctx, "member2")
		if err != nil {
			return err
		}

		offline = node.IsOffline(st.GlobalConfig.OfflineThreshold())
		return nil
	})
	s.Req.NoError(err)
	s.Req.Equal("none", local)
	s.Req.True(remote)
	s.Req.Empty(sharedLocation)
	s.Req.True(offline)

	return map[int64]cowsqldb.HeartbeatMember{member2: {ID: member2, Name: "member2", Address: address, Online: false}}
}

// TestClustered checks access decisions and the handlers' member selection.
func (s *issue496Suite) TestClustered() {
	fake := s.fake()
	previousClustered := s.d.serverClustered
	previousName := s.d.serverName
	defer func() {
		s.d.serverClustered = previousClustered
		s.d.serverName = previousName
	}()

	// Mark the addressed offline member unavailable so forwarding fails without a wait.
	members := s.fixture()
	s.d.serverClustered = true
	s.d.serverName = "none"
	st := s.d.State()
	inject := func(_ api.Event, _ events.EventSource) {}
	serverCluster.EventsUpdateListeners(st, members, inject)
	defer serverCluster.EventsUpdateListeners(st, map[int64]cowsqldb.HeartbeatMember{}, inject)

	// Use the real route access handlers and exact ordered permission keys.
	post := storagePoolVolumeTypeCmd.Post.AccessHandler
	get := storagePoolVolumeTypeCmd.Get.AccessHandler
	state := storagePoolVolumeTypeStateCmd.Get.AccessHandler
	snapshot := storagePoolVolumeSnapshotTypeCmd.Post.AccessHandler
	editLocal := s.key("dirpool", "custom", "vol1", "none", auth.EntitlementCanEdit)
	editTarget := s.key("dirpool", "custom", "vol1", "member2", auth.EntitlementCanEdit)
	editShared := s.key("shared", "custom", "vol1", "", auth.EntitlementCanEdit)
	editRemote := s.key("dirpool", "custom", "vol2", "member2", auth.EntitlementCanEdit)
	viewLocal := s.key("dirpool", "custom", "vol1", "none", auth.EntitlementCanView)
	viewShared := s.key("shared", "custom", "vol1", "", auth.EntitlementCanView)
	viewSharedTarget := s.key("shared", "custom", "vol1", "none", auth.EntitlementCanView)
	viewRemote := s.key("dirpool", "custom", "vol2", "member2", auth.EntitlementCanView)
	viewContainer := s.key("dirpool", "container", "c1", "none", auth.EntitlementCanView)
	viewContainerTarget := s.key("dirpool", "container", "c1", "member2", auth.EntitlementCanView)
	viewVM := s.key("dirpool", "virtual-machine", "vm1", "member2", auth.EntitlementCanView)
	viewImage := s.key("dirpool", "image", "img1", "member2", auth.EntitlementCanView)
	manageLocal := s.key("dirpool", "custom", "vol1", "none", auth.EntitlementCanManageSnapshots)
	move := `{"name":"vol9","migration":true,"source":{"location":"none"}}`

	cases := []struct {
		name      string
		handler   func(*Daemon, *http.Request) response.Response
		method    string
		pool      string
		typ       string
		volume    string
		suffix    string
		target    string
		body      string
		forwarded bool
		grants    []string
		status    int
		checks    []string
	}{
		// Member moves require the source object's edit entitlement.
		{"move-source-grant", post, "POST", "dirpool", "custom", "vol1", "", "member2", move, false, []string{editLocal}, http.StatusOK, []string{editLocal}},
		{"move-target-grant", post, "POST", "dirpool", "custom", "vol1", "", "member2", move, false, []string{editTarget}, http.StatusForbidden, []string{editLocal}},
		{"move-forwarded", post, "POST", "dirpool", "custom", "vol1", "", "member2", move, true, []string{editLocal}, http.StatusOK, []string{editLocal}},
		{"move-remote-source", post, "POST", "dirpool", "custom", "vol2", "", "none", `{"name":"vol9","migration":true,"source":{"location":"member2"}}`, false, []string{editRemote}, http.StatusOK, []string{editRemote}},
		{"move-shared", post, "POST", "shared", "custom", "vol1", "", "member2", move, false, []string{editShared}, http.StatusOK, []string{editShared}},
		{"malformed-targeted-body", post, "POST", "dirpool", "custom", "vol1", "", "member2", "{not json", false, []string{editTarget}, http.StatusBadRequest, nil},

		// Other POST shapes retain their existing entitlements and member selection.
		{"migration-without-source", post, "POST", "dirpool", "custom", "vol1", "", "member2", `{"name":"vol9","migration":true}`, false, []string{editTarget}, http.StatusOK, []string{editTarget}},
		{"source-without-migration", post, "POST", "dirpool", "custom", "vol1", "", "none", `{"name":"vol9","source":{"location":"member2"}}`, false, []string{editLocal}, http.StatusOK, []string{editLocal}},
		{"copy-source-view-only", post, "POST", "dirpool", "custom", "vol1", "", "", `{"name":"vol9","migration":true}`, true, []string{viewLocal}, http.StatusForbidden, []string{editLocal, editLocal}},
		{"copy-source-fallback", snapshot, "POST", "dirpool", "custom", "vol1", "/snapshots/snap0", "", `{"name":"snap0","migration":true}`, true, []string{editLocal}, http.StatusOK, []string{manageLocal, editLocal}},
		{"snapshot-move-shaped-body", snapshot, "POST", "dirpool", "custom", "vol1", "/snapshots/snap0", "none", `{"name":"snap1","migration":true,"source":{"location":"member2"}}`, false, []string{manageLocal}, http.StatusOK, []string{manageLocal}},

		// Shared volumes never gain a member element from the target query.
		{"shared-target-local", get, "GET", "shared", "custom", "vol1", "", "none", "", false, []string{viewShared}, http.StatusOK, []string{viewShared}},
		{"shared-target-remote", get, "GET", "shared", "custom", "vol1", "", "member2", "", false, []string{viewShared}, http.StatusOK, []string{viewShared}},
		{"shared-rename", post, "POST", "shared", "custom", "vol1", "", "none", `{"name":"vol9"}`, false, []string{editShared}, http.StatusOK, []string{editShared}},
		{"shared-target-object-only", get, "GET", "shared", "custom", "vol1", "", "none", "", false, []string{viewSharedTarget}, http.StatusForbidden, []string{viewShared}},
		{"local-target", get, "GET", "dirpool", "custom", "vol1", "", "none", "", false, []string{viewLocal}, http.StatusOK, []string{viewLocal}},
		{"missing-pool", get, "GET", "missing", "custom", "vol1", "", "none", "", false, nil, http.StatusNotFound, nil},

		// Instance volumes use their database owner even when the target disagrees.
		{"container-owner-grant", get, "GET", "dirpool", "container", "c1", "", "member2", "", false, []string{viewContainer}, http.StatusOK, []string{viewContainer}},
		{"container-target-grant", get, "GET", "dirpool", "container", "c1", "", "member2", "", false, []string{viewContainerTarget}, http.StatusForbidden, []string{viewContainer}},
		{"vm-remote-owner", get, "GET", "dirpool", "virtual-machine", "vm1", "", "none", "", false, []string{viewVM}, http.StatusOK, []string{viewVM}},
		{"image-target", get, "GET", "dirpool", "image", "img1", "", "member2", "", false, []string{viewImage}, http.StatusOK, []string{viewImage}},
		{"container-state", state, "GET", "dirpool", "container", "c1", "/state", "member2", "", false, []string{viewContainer}, http.StatusOK, []string{viewContainer}},

		// State checks use the same registered objects as ordinary volume reads.
		{"state-local-target", state, "GET", "dirpool", "custom", "vol1", "/state", "none", "", false, []string{viewLocal}, http.StatusOK, []string{viewLocal}},
		{"state-remote-owner", state, "GET", "dirpool", "custom", "vol2", "/state", "", "", false, []string{viewRemote}, http.StatusOK, []string{viewRemote}},
		{"state-shared-target", state, "GET", "shared", "custom", "vol1", "/state", "none", "", false, []string{viewShared}, http.StatusOK, []string{viewShared}},
	}

	for _, tc := range cases {
		s.Run(tc.name, func() {
			fake.reset(tc.grants, nil, nil)
			r, _ := s.volumeRequest(tc.method, tc.pool, tc.typ, tc.volume, tc.suffix, tc.target, tc.body)

			// A forwarded request retains alice's OIDC identity on the receiving member.
			if tc.forwarded {
				ctx := context.WithValue(r.Context(), request.CtxProtocol, "cluster")
				ctx = context.WithValue(ctx, request.CtxUsername, "member")
				ctx = context.WithValue(ctx, request.CtxForwardedUsername, "alice")
				ctx = context.WithValue(ctx, request.CtxForwardedProtocol, api.AuthenticationMethodOIDC)
				r = r.WithContext(ctx)
			}

			query := r.URL.RawQuery
			resp := tc.handler(s.d, r)
			recorder := s.render(resp)
			s.Equal(tc.status, recorder.Code, recorder.Body.String())
			s.Equal(tc.status == http.StatusOK, resp == response.EmptySyncResponse)
			s.Equal(tc.checks, fake.recorded())

			// Authorization must leave the original body and query for the handler.
			body, err := io.ReadAll(r.Body)
			s.Req.NoError(err)
			s.Equal(tc.body, string(body))
			s.Equal(query, r.URL.RawQuery)
		})
	}

	// Restricted TLS certificates retain their existing project-based access.
	s.Run("tls-restricted", func() {
		certPEM, keyPEM, err := localtls.GenerateMemCert(true, false)
		s.Req.NoError(err)
		cert, err := localtls.KeyPairFromRaw(certPEM, keyPEM)
		s.Req.NoError(err)

		s.d.clientCerts.SetCertificates([]*api.Certificate{{Fingerprint: cert.Fingerprint(), CertificatePut: api.CertificatePut{Name: "restricted", Type: api.CertificateTypeClient, Restricted: true, Projects: []string{api.ProjectDefaultName}, Certificate: string(cert.PublicKey())}}})
		fake.reset(nil, nil, nil)
		r, _ := s.volumeRequest("POST", "dirpool", "custom", "vol1", "", "member2", move)
		ctx := context.WithValue(r.Context(), request.CtxUsername, cert.Fingerprint())
		ctx = context.WithValue(ctx, request.CtxProtocol, api.AuthenticationMethodTLS)
		resp := post(s.d, r.WithContext(ctx))
		recorder := s.render(resp)
		s.Equal(http.StatusOK, recorder.Code, recorder.Body.String())
		s.True(resp == response.EmptySyncResponse)
		s.Empty(fake.recorded())
	})

	// Call the POST handler directly to isolate its early cross-project refusal.
	createP2 := "alice|" + auth.ObjectProject("p2").String() + "|" + string(auth.EntitlementCanCreateStorageVolumes)
	const crossProjectError = "Moving a storage volume between cluster members and projects is not supported"
	handlerCases := []struct {
		name   string
		pool   string
		target string
		body   api.StorageVolumePost
		grants []string
		status int
		error  string
		checks []string
	}{
		{"cross-project-local", "dirpool", "member2", api.StorageVolumePost{Name: "vol9", Pool: "dirpool", Migration: true, Project: "p2", Source: api.StorageVolumeSource{Location: "none"}}, []string{createP2}, http.StatusBadRequest, crossProjectError, nil},
		{"cross-project-offline-shared", "shared", "none", api.StorageVolumePost{Name: "vol9", Pool: "shared", Migration: true, Project: "p2", Source: api.StorageVolumeSource{Location: "member2"}}, []string{createP2}, http.StatusBadRequest, crossProjectError, nil},
		{"project-omitted-member-move", "dirpool", "member2", api.StorageVolumePost{Name: "vol9", Pool: "dirpool", Migration: true, Source: api.StorageVolumeSource{Location: "none"}}, nil, http.StatusBadRequest, "Target cluster member is offline", nil},
		{"ordinary-project-move", "dirpool", "", api.StorageVolumePost{Name: "vol9", Project: "p2"}, nil, http.StatusForbidden, "Denied " + createP2, []string{createP2}},
	}

	stopped := false
	for _, tc := range handlerCases {
		s.Run(tc.name, func() {
			fake.reset(tc.grants, nil, nil)
			body, err := json.Marshal(tc.body)
			s.Req.NoError(err)
			r, _ := s.volumeRequest("POST", tc.pool, "custom", "vol1", "", tc.target, string(body))
			recorder := s.render(storagePoolVolumePost(s.d, r))

			// The unfixed shared-source branch can start a rename operation.
			if !s.waitAccepted(recorder) {
				stopped = true
				return
			}

			s.Equal(tc.status, recorder.Code, recorder.Body.String())
			s.Equal(tc.error, s.errorText(recorder))
			s.Equal(tc.checks, fake.recorded())
		})

		if stopped {
			return
		}
	}

	// Compare state forwarding with GET, including an explicit target different from the holder.
	for _, tc := range []struct {
		name   string
		volume string
		target string
		status int
		error  string
	}{
		{"state-forwards-target", "vol1", "member2", http.StatusServiceUnavailable, "Cluster member \"member2\" is offline"},
		{"state-forwards-holder", "vol2", "", http.StatusInternalServerError, "Target cluster member is unavailable"},
		{"state-reads-local", "vol1", "", http.StatusOK, ""},
	} {
		s.Run(tc.name, func() {
			fake.reset(nil, nil, nil)
			if tc.status != http.StatusOK {
				r, _ := s.volumeRequest("GET", "dirpool", "custom", tc.volume, "", tc.target, "")
				oracle := s.render(storagePoolVolumeGet(s.d, r))
				s.Req.Equal(tc.status, oracle.Code, oracle.Body.String())
				s.Req.Equal(tc.error, s.errorText(oracle))
			}

			r, _ := s.volumeRequest("GET", "dirpool", "custom", tc.volume, "/state", tc.target, "")
			recorder := s.render(storagePoolVolumeTypeStateGet(s.d, r))
			s.Equal(tc.status, recorder.Code, recorder.Body.String())
			s.Equal(tc.error, s.errorText(recorder))

			// A local success must contain volume state rather than an empty access response.
			if tc.status == http.StatusOK {
				result := struct {
					Metadata json.RawMessage `json:"metadata"`
				}{}
				s.Req.NoError(json.Unmarshal(recorder.Body.Bytes(), &result))
				s.JSONEq(`{"usage":null}`, string(result.Metadata))
			}
		})
	}

	// A shared volume is read here, even when an instance on an unavailable member uses it.
	s.Run("state-shared-attached", func() {
		r, _ := s.volumeRequest("GET", "shared", "custom", "attached", "/state", "", "")

		// Only the real backend reports the shared pool as remote.
		previousMockMode := s.d.os.MockMode
		s.d.os.MockMode = false
		resp := storagePoolVolumeTypeStateGet(s.d, r)
		s.d.os.MockMode = previousMockMode

		recorder := s.render(resp)
		s.Equal(http.StatusOK, recorder.Code, recorder.Body.String())

		result := struct {
			Metadata json.RawMessage `json:"metadata"`
		}{}
		s.Req.NoError(json.Unmarshal(recorder.Body.Bytes(), &result))
		s.JSONEq(`{"usage":{"total":0}}`, string(result.Metadata))
	})
}

// TestStandalone checks unlocated objects and avoids reading a move-shaped body during access.
func (s *issue496Suite) TestStandalone() {
	fake := s.fake()
	previousClustered := s.d.serverClustered
	previousName := s.d.serverName
	defer func() {
		s.d.serverClustered = previousClustered
		s.d.serverName = previousName
	}()

	s.fixture()
	s.d.serverClustered = false
	s.d.serverName = "none"

	// Both targeted reads and move-shaped POSTs authorize the unlocated volume.
	for _, tc := range []struct {
		name        string
		handler     func(*Daemon, *http.Request) response.Response
		method      string
		target      string
		body        string
		entitlement auth.Entitlement
	}{
		{"standalone-target", storagePoolVolumeTypeCmd.Get.AccessHandler, "GET", "host1", "", auth.EntitlementCanView},
		{"standalone-move-shape", storagePoolVolumeTypeCmd.Post.AccessHandler, "POST", "member2", `{"name":"vol9","migration":true,"source":{"location":"host1"}}`, auth.EntitlementCanEdit},
	} {
		s.Run(tc.name, func() {
			key := s.key("dirpool", "custom", "vol1", "", tc.entitlement)
			fake.reset([]string{key}, nil, nil)
			r, counting := s.volumeRequest(tc.method, "dirpool", "custom", "vol1", "", tc.target, tc.body)
			query := r.URL.RawQuery
			resp := tc.handler(s.d, r)

			// Capture the count before the test itself reads the restored body.
			readDuringAccess := counting.read
			recorder := s.render(resp)
			s.Equal(http.StatusOK, recorder.Code, recorder.Body.String())
			s.True(resp == response.EmptySyncResponse)
			s.Equal([]string{key}, fake.recorded())
			s.Zero(readDuringAccess)
			body, err := io.ReadAll(r.Body)
			s.Req.NoError(err)
			s.Equal(tc.body, string(body))
			s.Equal(query, r.URL.RawQuery)
		})
	}
}

// TestCopiedVolumesAccess checks which rights the dependent volumes of an instance copy need.
func (s *issue496Suite) TestCopiedVolumesAccess() {
	fake := s.fake()
	s.fixture()

	create := "alice|" + auth.ObjectProject(api.ProjectDefaultName).String() + "|" + string(auth.EntitlementCanCreateStorageVolumes)
	disk := func(source string, dependent string) map[string]string {
		return map[string]string{"type": "disk", "path": "/mnt", "pool": "shared", "source": source, "dependent": dependent}
	}

	for _, tc := range []struct {
		name    string
		device  map[string]string
		grants  []string
		refused bool
		kept    bool // The device needs the access of an attached volume.
		checks  []string
	}{
		{name: "new", device: disk("fresh", "true"), grants: []string{create}, checks: []string{create}},
		{name: "new-refused", device: disk("fresh", "true"), refused: true, checks: []string{create}},
		{name: "existing", device: disk("vol1", "true"), kept: true},
		{name: "not-dependent", device: disk("fresh", ""), kept: true},
	} {
		s.Run(tc.name, func() {
			fake.reset(tc.grants, nil, nil)
			r := httptest.NewRequest(http.MethodPost, "/1.0/instances", nil)
			r = r.WithContext(context.WithValue(context.WithValue(r.Context(), request.CtxUsername, "alice"), request.CtxProtocol, api.AuthenticationMethodOIDC))
			rest, err := checkCopiedVolumesAccess(s.d.State(), r, api.ProjectDefaultName, map[string]map[string]string{"data": tc.device})
			s.Equal(tc.checks, fake.recorded())
			if tc.refused {
				s.True(api.StatusErrorCheck(err, http.StatusForbidden), "%v", err)
				return
			}

			s.NoError(err)
			s.Equal(tc.kept, len(rest) == 1)
		})
	}
}
