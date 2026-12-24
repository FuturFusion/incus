package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/iotest"
	"time"

	cowsqldb "github.com/cowsql/go-cowsql/cluster/db"
	"github.com/gorilla/websocket"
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
	scriptletLoad "github.com/lxc/incus/v7/internal/server/scriptlet/load"
	"github.com/lxc/incus/v7/internal/version"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/logger"
	localtls "github.com/lxc/incus/v7/shared/tls"
	"github.com/lxc/incus/v7/shared/tls/tlstest"
)

// issue465Authorizer grants listed user|object|entitlement keys, fails listed keys and records every check.
type issue465Authorizer struct {
	auth.Authorizer

	mu       sync.Mutex
	grants   map[string]bool
	failures map[string]error
	paths    map[string]string // A grant listed here only applies to requests for that URL path.
	checks   []string
}

// key returns the user|object|entitlement key of a check, with the forwarded user of a cluster request.
func (a *issue465Authorizer) key(r *http.Request, object auth.Object, entitlement auth.Entitlement) string {
	ctxKey := request.CtxUsername
	if r.Context().Value(request.CtxProtocol) == "cluster" {
		ctxKey = request.CtxForwardedUsername
	}

	user, ok := r.Context().Value(ctxKey).(string)
	if !ok {
		user = ""
	}

	return user + "|" + object.String() + "|" + string(entitlement)
}

// CheckPermission fails a listed failure, allows a listed grant and denies everything else.
func (a *issue465Authorizer) CheckPermission(_ context.Context, r *http.Request, object auth.Object, entitlement auth.Entitlement) error {
	key := a.key(r, object, entitlement)

	a.mu.Lock()
	a.checks = append(a.checks, key)
	failure := a.failures[key]
	granted := a.grants[key]
	path, pathOnly := a.paths[key]
	a.mu.Unlock()

	if failure != nil {
		return failure
	}

	if granted && (!pathOnly || r.URL.Path == path) {
		return nil
	}

	return api.StatusErrorf(http.StatusForbidden, "Denied %s", key)
}

// reset replaces the grants and failures and clears the recorded checks.
func (a *issue465Authorizer) reset(grants []string, failures map[string]error, paths map[string]string) {
	a.mu.Lock()
	defer a.mu.Unlock()

	a.grants = map[string]bool{}
	for _, grant := range grants {
		a.grants[grant] = true
	}

	a.failures = failures
	a.paths = paths
	a.checks = nil
}

// clearChecks clears the recorded checks and keeps the grants.
func (a *issue465Authorizer) clearChecks() {
	a.mu.Lock()
	defer a.mu.Unlock()

	a.checks = nil
}

// recorded returns a copy of the recorded checks.
func (a *issue465Authorizer) recorded() []string {
	a.mu.Lock()
	defer a.mu.Unlock()

	return slices.Clone(a.checks)
}

// issue465Body is a request body that counts the bytes read from it and whether it was closed.
type issue465Body struct {
	reader io.Reader
	read   int
	closed bool
}

// Read reads from the underlying reader and counts the bytes.
func (b *issue465Body) Read(p []byte) (int, error) {
	n, err := b.reader.Read(p)
	b.read += n

	return n, err
}

// Close records that the body was closed.
func (b *issue465Body) Close() error {
	b.closed = true

	return nil
}

type issue465Suite struct {
	daemonTestSuite
}

// TestIssue465CopySourceAuthorization checks the authorization of cluster-internal copy pulls (issue 465).
func TestIssue465CopySourceAuthorization(t *testing.T) {
	suite.Run(t, &issue465Suite{})
}

// fake routes the given client classes to a fresh recording authorizer.
func (s *issue465Suite) fake(classes ...string) *issue465Authorizer {
	allow, err := auth.LoadAuthorizer(context.Background(), auth.DriverAllow, logger.Log, nil)
	s.Req.NoError(err)

	fake := &issue465Authorizer{Authorizer: allow}
	routes := map[string]string{}
	for _, class := range classes {
		routes[class] = "issue465"
	}

	s.Req.NoError(s.d.authorizer.Configure(routes, map[string]auth.Authorizer{"issue465": fake}, false))
	s.T().Cleanup(func() { _ = s.d.authorizer.Configure(nil, nil, false) })

	return fake
}

// createProject creates a project that keeps its custom volumes in the default project.
func (s *issue465Suite) createProject(name string) {
	err := s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		_, err := dbCluster.CreateProject(ctx, tx.Tx(), dbCluster.Project{Name: name})
		return err
	})
	s.Req.NoError(err)
}

// accessRequest returns a POST to target with the given body and path values, made by user directly or, with
// cluster set, by a cluster member on behalf of user.
func (s *issue465Suite) accessRequest(target string, body io.ReadCloser, cluster bool, user string, vars map[string]string) *http.Request {
	r := httptest.NewRequest(http.MethodPost, target, nil)
	r.Body = body
	for name, value := range vars {
		r.SetPathValue(name, value)
	}

	ctx := r.Context()
	if cluster {
		ctx = context.WithValue(ctx, request.CtxUsername, "member-fingerprint")
		ctx = context.WithValue(ctx, request.CtxProtocol, "cluster")
		ctx = context.WithValue(ctx, request.CtxForwardedUsername, user)
		ctx = context.WithValue(ctx, request.CtxForwardedProtocol, api.AuthenticationMethodOIDC)
	} else {
		ctx = context.WithValue(ctx, request.CtxUsername, user)
		ctx = context.WithValue(ctx, request.CtxProtocol, api.AuthenticationMethodOIDC)
	}

	return r.WithContext(ctx)
}

// jsonBody returns the JSON encoding of v as the client sends it.
func (s *issue465Suite) jsonBody(v any) []byte {
	data, err := json.Marshal(v)
	s.Req.NoError(err)

	return data
}

// TestSourceAccess drives the real access handlers of the volume and volume snapshot POST routes.
func (s *issue465Suite) TestSourceAccess() {
	fake := s.fake("oidc")
	s.createProject("inherit")

	volume := auth.ObjectStorageVolume(api.ProjectDefaultName, "pool1", "custom", "vol1", "").String()
	edit := "alice|" + volume + "|" + string(auth.EntitlementCanEdit)
	manage := "alice|" + volume + "|" + string(auth.EntitlementCanManageSnapshots)
	view := "alice|" + volume + "|" + string(auth.EntitlementCanView)
	projectView := "alice|" + auth.ObjectProject("inherit").String() + "|" + string(auth.EntitlementCanView)

	volumeVars := map[string]string{"poolName": "pool1", "type": "custom", "volumeName": "vol1"}
	snapshotVars := map[string]string{"poolName": "pool1", "type": "custom", "volumeName": "vol1", "snapshotName": "snap0"}
	volumeURL := "/1.0/storage-pools/pool1/volumes/custom/vol1"
	snapshotURL := "/1.0/storage-pools/pool1/volumes/custom/vol1/snapshots/snap0"

	pull := s.jsonBody(api.StorageVolumePost{Name: "vol1", Pool: "pool1", Migration: true})
	snapshotPull := s.jsonBody(api.StorageVolumeSnapshotPost{Name: "snap0", Migration: true})
	pushTarget := &api.StorageVolumePostTarget{Certificate: "cert", Operation: "https://192.0.2.1:8443/1.0/operations/abc", Websockets: map[string]string{"fs": "secret"}}

	backend := api.StatusErrorf(http.StatusInternalServerError, "issue465 backend failure")

	cases := []struct {
		name     string
		snapshot bool
		target   string
		body     []byte
		direct   bool
		grants   []string
		failures map[string]error
		vars     map[string]string
		allowed  bool
		checks   []string
		message  string // A substring of the refusal.
	}{
		// A member's pull of a copy source needs the copy's own source entitlement, edit access.
		{name: "cluster-volume-pull", body: pull, grants: []string{edit}, allowed: true, checks: []string{edit}},
		{name: "cluster-snapshot-pull", snapshot: true, body: snapshotPull, grants: []string{edit}, allowed: true, checks: []string{manage, edit}},
		{name: "cluster-volume-pull-sender-fields", body: s.jsonBody(api.StorageVolumePost{Name: "vol1", Pool: "pool1", Migration: true, VolumeOnly: true, Project: "other", Source: api.StorageVolumeSource{Location: "member2"}}), grants: []string{edit}, allowed: true, checks: []string{edit}},
		{name: "cluster-volume-pull-empty-target", target: "&target=", body: pull, grants: []string{edit}, allowed: true, checks: []string{edit}},

		// Everything else keeps the route's entitlement.
		{name: "direct-volume-pull", body: pull, direct: true, grants: []string{view}, checks: []string{edit}},
		{name: "direct-snapshot-pull", snapshot: true, body: snapshotPull, direct: true, grants: []string{edit}, checks: []string{manage}},
		{name: "cluster-volume-rename", body: s.jsonBody(api.StorageVolumePost{Name: "vol2"}), grants: []string{view}, checks: []string{edit}},
		{name: "cluster-volume-pool-move", body: s.jsonBody(api.StorageVolumePost{Name: "vol1", Pool: "pool2"}), grants: []string{view}, checks: []string{edit}},
		{name: "cluster-volume-project-move", body: s.jsonBody(api.StorageVolumePost{Name: "vol1", Project: "other"}), grants: []string{view}, checks: []string{edit}},
		{name: "cluster-volume-member-move", target: "&target=member3", body: s.jsonBody(api.StorageVolumePost{Name: "vol1", Migration: true, Source: api.StorageVolumeSource{Location: "member2"}}), grants: []string{view}, checks: []string{edit}},
		{name: "cluster-volume-push", body: s.jsonBody(api.StorageVolumePost{Name: "vol1", Migration: true, Target: pushTarget}), grants: []string{view}, checks: []string{edit}},
		{name: "cluster-snapshot-rename", snapshot: true, body: s.jsonBody(api.StorageVolumeSnapshotPost{Name: "snap1"}), grants: []string{edit}, checks: []string{manage}},
		{name: "cluster-snapshot-push", snapshot: true, body: s.jsonBody(api.StorageVolumeSnapshotPost{Name: "snap0", Migration: true, Target: pushTarget}), grants: []string{edit}, checks: []string{manage}},
		{name: "cluster-volume-malformed", body: []byte(`{"migration": true`), grants: []string{view}, checks: []string{edit}},
		{name: "cluster-snapshot-wrong-type", snapshot: true, body: []byte(`{"name": "snap0", "migration": "yes"}`), grants: []string{edit}, checks: []string{manage}},
		{name: "cluster-volume-decode-error-after-migration", body: []byte(`{"name": "vol1", "migration": true, "target": null, "volume_only": "yes"}`), grants: []string{view}, checks: []string{edit}},
		{name: "cluster-snapshot-decode-error-after-migration", snapshot: true, body: []byte(`{"name": "snap0", "migration": true, "target": "x"}`), grants: []string{edit}, checks: []string{manage}},
		{name: "cluster-volume-not-custom", body: pull, vars: map[string]string{"poolName": "pool1", "type": "container", "volumeName": "vol1"}, grants: []string{"alice|" + auth.ObjectStorageVolume(api.ProjectDefaultName, "pool1", "container", "vol1", "").String() + "|" + string(auth.EntitlementCanView)}, checks: []string{"alice|" + auth.ObjectStorageVolume(api.ProjectDefaultName, "pool1", "container", "vol1", "").String() + "|" + string(auth.EntitlementCanEdit)}},

		// The fallback never replaces an authorization decision it doesn't have.
		{name: "cluster-volume-pull-view-only", body: pull, grants: []string{view}, checks: []string{edit, edit}, message: string(auth.EntitlementCanEdit)},
		{name: "cluster-snapshot-pull-view-only", snapshot: true, body: snapshotPull, grants: []string{view}, checks: []string{manage, edit}, message: string(auth.EntitlementCanManageSnapshots)},
		{name: "cluster-volume-pull-editor", body: pull, grants: []string{edit}, allowed: true, checks: []string{edit}},
		{name: "cluster-snapshot-pull-manager", snapshot: true, body: snapshotPull, grants: []string{manage}, allowed: true, checks: []string{manage}},
		{name: "cluster-volume-pull-primary-failure", body: pull, grants: []string{view}, failures: map[string]error{edit: backend}, checks: []string{edit}, message: "issue465 backend failure"},
		{name: "cluster-snapshot-pull-fallback-failure", snapshot: true, body: snapshotPull, failures: map[string]error{edit: backend}, checks: []string{manage, edit}, message: "issue465 backend failure"},

		// An object inherited from the default project still needs access to the requested project.
		{name: "cluster-snapshot-pull-inherited-no-project", target: "?project=inherit", snapshot: true, body: snapshotPull, grants: []string{edit}, checks: []string{manage, edit, projectView}},
		{name: "cluster-snapshot-pull-inherited", target: "?project=inherit", snapshot: true, body: snapshotPull, grants: []string{edit, projectView}, allowed: true, checks: []string{manage, edit, projectView}},
	}

	for _, tc := range cases {
		s.Run(tc.name, func() {
			fake.reset(tc.grants, tc.failures, nil)

			handler := storagePoolVolumeTypeCmd.Post.AccessHandler
			target := volumeURL
			vars := volumeVars
			if tc.snapshot {
				handler = storagePoolVolumeSnapshotTypeCmd.Post.AccessHandler
				target = snapshotURL
				vars = snapshotVars
			}

			if tc.vars != nil {
				vars = tc.vars
				target = strings.Replace(target, "/custom/", "/"+tc.vars["type"]+"/", 1)
			}

			switch {
			case strings.HasPrefix(tc.target, "?"):
				target += tc.target
			case tc.target != "":
				target += "?project=default" + tc.target
			default:
				target += "?project=default"
			}

			body := &issue465Body{reader: bytes.NewReader(tc.body)}
			r := s.accessRequest(target, body, !tc.direct, "alice", vars)

			resp := handler(s.d, r)
			if tc.allowed {
				s.Equal(response.EmptySyncResponse, resp)
			} else {
				s.NotEqual(response.EmptySyncResponse, resp)
				recorder := httptest.NewRecorder()
				s.Req.NoError(resp.Render(recorder))
				if tc.message != "" {
					s.Contains(recorder.Body.String(), tc.message)
				}

				// An authorizer failure keeps its own status; a denial is a 403.
				status := http.StatusForbidden
				if tc.failures != nil {
					status = http.StatusInternalServerError
				}

				s.Equal(status, recorder.Code)
			}

			s.Equal(tc.checks, fake.recorded())

			// The handler still reads the request body as it was sent.
			rest, err := io.ReadAll(r.Body)
			s.Req.NoError(err)
			s.Equal(tc.body, rest)
		})
	}

	// The body isn't read at all when the route's own entitlement admits the request.
	s.Run("cluster-volume-pull-editor-body-untouched", func() {
		fake.reset([]string{edit}, nil, nil)
		body := &issue465Body{reader: bytes.NewReader(pull)}
		r := s.accessRequest(volumeURL+"?project=default", body, true, "alice", volumeVars)
		s.Equal(response.EmptySyncResponse, storagePoolVolumeTypeCmd.Post.AccessHandler(s.d, r))
		s.Equal(0, body.read)
	})

	// The handler gets every byte back, also past the size the check reads, and the original body is closed.
	s.Run("body-replay-past-limit", func() {
		fake.reset([]string{edit}, nil, nil)
		sent := append(append([]byte{}, snapshotPull...), bytes.Repeat([]byte(" "), 1024*1024)...)
		sent = append(sent, []byte("trailer")...)
		body := &issue465Body{reader: bytes.NewReader(sent)}
		r := s.accessRequest(snapshotURL+"?project=default", body, true, "alice", snapshotVars)
		s.Equal(response.EmptySyncResponse, storagePoolVolumeSnapshotTypeCmd.Post.AccessHandler(s.d, r))

		rest, err := io.ReadAll(r.Body)
		s.Req.NoError(err)
		s.Equal(sent, rest)
		s.Req.NoError(r.Body.Close())
		s.True(body.closed)
	})

	// A first JSON value larger than the size the check reads is not an export.
	s.Run("body-over-limit", func() {
		fake.reset([]string{edit}, nil, nil)
		sent := []byte(`{"name": "` + strings.Repeat("a", 1024*1024) + `", "migration": true}`)
		body := &issue465Body{reader: bytes.NewReader(sent)}
		r := s.accessRequest(snapshotURL+"?project=default", body, true, "alice", snapshotVars)
		resp := storagePoolVolumeSnapshotTypeCmd.Post.AccessHandler(s.d, r)
		s.Req.NotEqual(response.EmptySyncResponse, resp)
		recorder := httptest.NewRecorder()
		s.Req.NoError(resp.Render(recorder))
		s.Equal(http.StatusForbidden, recorder.Code)
		s.Equal([]string{edit}, fake.recorded())

		rest, err := io.ReadAll(r.Body)
		s.Req.NoError(err)
		s.Equal(sent, rest)
	})

	// A body that fails to read is not an export, and the handler sees the same bytes and the same failure.
	s.Run("body-read-error", func() {
		fake.reset([]string{edit}, nil, nil)
		// A complete pull export precedes the failure, so only the read failure refuses the fallback.
		readErr := errors.New("issue465 read failure")
		sent := pull
		body := &issue465Body{reader: io.MultiReader(bytes.NewReader(sent), iotest.ErrReader(readErr))}
		r := s.accessRequest(snapshotURL+"?project=default", body, true, "alice", snapshotVars)
		resp := storagePoolVolumeSnapshotTypeCmd.Post.AccessHandler(s.d, r)
		s.Req.NotEqual(response.EmptySyncResponse, resp)
		recorder := httptest.NewRecorder()
		s.Req.NoError(resp.Render(recorder))
		s.Equal(http.StatusForbidden, recorder.Code)
		s.Equal([]string{edit}, fake.recorded())

		rest, err := io.ReadAll(r.Body)
		s.ErrorIs(err, readErr)
		s.Equal(sent, rest)
	})

	// An authorizer that fails to reach a decision with a 403 is not a denial.
	s.Run("cluster-volume-pull-scriptlet-failure", func() {
		scriptlet, err := auth.LoadAuthorizer(context.Background(), auth.DriverScriptlet, logger.Log, nil)
		s.Req.NoError(err)
		s.Req.NoError(s.d.authorizer.Configure(map[string]string{"oidc": "issue465-scriptlet"}, map[string]auth.Authorizer{"issue465-scriptlet": scriptlet}, false))
		s.Req.NoError(scriptletLoad.AuthorizationSet("def authorize(details, object, entitlement):\n    if entitlement == \"can_edit\":\n        fail(\"issue465 scriptlet failure\")\n\n    return entitlement == \"can_view\"\n"))
		defer func() {
			_ = scriptletLoad.AuthorizationSet("")
			_ = s.d.authorizer.Configure(map[string]string{"oidc": "issue465"}, map[string]auth.Authorizer{"issue465": fake}, false)
		}()

		r := s.accessRequest(snapshotURL+"?project=default", io.NopCloser(bytes.NewReader(pull)), true, "alice", snapshotVars)
		resp := storagePoolVolumeSnapshotTypeCmd.Post.AccessHandler(s.d, r)
		s.Req.NotEqual(response.EmptySyncResponse, resp)

		recorder := httptest.NewRecorder()
		s.Req.NoError(resp.Render(recorder))
		s.Equal(http.StatusForbidden, recorder.Code)
		s.Contains(recorder.Body.String(), "issue465 scriptlet failure")
	})
}

// issue465Certificate returns a trust store entry for the certificate.
func (s *issue465Suite) issue465Certificate(name string, certType string, cert *localtls.CertInfo, projects []string) *api.Certificate {
	return &api.Certificate{
		Fingerprint: cert.Fingerprint(),
		CertificatePut: api.CertificatePut{
			Name:        name,
			Type:        certType,
			Restricted:  projects != nil,
			Projects:    projects,
			Certificate: string(cert.PublicKey()),
		},
	}
}

// issue465Member is a TLS server for the mock daemon's real API stack with the real access handlers of the volume
// and volume snapshot POST routes and observer execution handlers.
type issue465Member struct {
	server *httptest.Server
	stop   chan struct{}

	mu       sync.Mutex
	posts    int      // Requests that reached the server for the two routes.
	observed []string // protocol|forwarded user|path|query|body of the requests that reached an execution handler.
}

// issue465Describe returns the fields of a volume or volume snapshot POST body that a test compares.
func issue465Describe(snapshot bool, body []byte) string {
	if snapshot {
		req := api.StorageVolumeSnapshotPost{}
		err := json.Unmarshal(body, &req)
		if err != nil {
			return "undecodable"
		}

		return fmt.Sprintf("name=%s migration=%t push=%t", req.Name, req.Migration, req.Target != nil)
	}

	req := api.StorageVolumePost{}
	err := json.Unmarshal(body, &req)
	if err != nil {
		return "undecodable"
	}

	return fmt.Sprintf("name=%s pool=%s migration=%t push=%t volume_only=%t project=%s location=%s", req.Name, req.Pool, req.Migration, req.Target != nil, req.VolumeOnly, req.Project, req.Source.Location)
}

// issue465Sentinel is the error the observer execution handlers answer with.
const issue465Sentinel = "issue465 export reached the handler"

// member starts a TLS server whose certificate is the daemon's network certificate.
func (s *issue465Suite) member() *issue465Member {
	m := &issue465Member{stop: make(chan struct{})}

	observe := func(snapshot bool) func(d *Daemon, r *http.Request) response.Response {
		return func(d *Daemon, r *http.Request) response.Response {
			protocol := issue465String(r.Context().Value(request.CtxProtocol))
			user := issue465String(r.Context().Value(request.CtxForwardedUsername))

			body, err := io.ReadAll(r.Body)
			if err != nil {
				body = nil
			}

			m.mu.Lock()
			m.observed = append(m.observed, strings.Join([]string{protocol, user, r.URL.Path, r.URL.RawQuery, issue465Describe(snapshot, body)}, "|"))
			m.mu.Unlock()

			return response.Conflict(errors.New(issue465Sentinel))
		}
	}

	mux := http.NewServeMux()
	volumeCmd := storagePoolVolumeSnapshotTypeCmd
	volumeCmd.Post.Handler = observe(false)
	s.d.createCmd(mux, "1.0", volumeCmd)

	snapshotCmd := storagePoolVolumeSnapshotTypeCmd
	snapshotCmd.Post.Handler = observe(true)
	s.d.createCmd(mux, "1.0", snapshotCmd)

	// The cluster event listener reads the server first and then holds an events websocket.
	mux.HandleFunc("GET /1.0", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(api.ResponseRaw{
			Type:       api.SyncResponse,
			Status:     api.Success.String(),
			StatusCode: int(api.Success),
			Metadata:   api.Server{ServerUntrusted: api.ServerUntrusted{APIExtensions: version.APIExtensions}},
		})
	})

	upgrader := websocket.Upgrader{HandshakeTimeout: 5 * time.Second}
	mux.HandleFunc("GET /1.0/events", func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}

		defer func() { _ = conn.Close() }()

		<-m.stop
	})

	m.server = httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && strings.HasPrefix(r.URL.Path, "/1.0/storage-pools/") {
			m.mu.Lock()
			m.posts++
			m.mu.Unlock()
		}

		mux.ServeHTTP(w, r)
	}))

	m.server.TLS = &tls.Config{Certificates: []tls.Certificate{s.d.endpoints.NetworkCert().KeyPair()}, ClientAuth: tls.RequestClientCert}
	m.server.Config.ReadHeaderTimeout = 5 * time.Second
	m.server.StartTLS()

	return m
}

// close ends the event streams and stops the server; call it before the daemon stops.
func (m *issue465Member) close() {
	close(m.stop)
	m.server.Close()
}

// issue465String returns v if it is a string, and "" otherwise.
func issue465String(v any) string {
	str, ok := v.(string)
	if !ok {
		return ""
	}

	return str
}

// counts returns the number of POSTs and the observed requests.
func (m *issue465Member) counts() (int, []string) {
	m.mu.Lock()
	defer m.mu.Unlock()

	return m.posts, slices.Clone(m.observed)
}

// reset clears the recorded requests.
func (m *issue465Member) reset() {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.posts = 0
	m.observed = nil
}

// newCert returns a new client certificate.
func (s *issue465Suite) newCert() *localtls.CertInfo {
	certPEM, keyPEM, err := localtls.GenerateMemCert(true, false)
	s.Req.NoError(err)

	cert, err := localtls.KeyPairFromRaw(certPEM, keyPEM)
	s.Req.NoError(err)

	return cert
}

// TestSourceAccessTLS sends requests over TLS through the daemon's real authentication to the real access handlers.
func (s *issue465Suite) TestSourceAccessTLS() {
	s.createProject("inherit")
	m := s.member()
	defer m.close()

	memberCert := tlstest.TestingKeyPair(s.T())
	clientCert := tlstest.TestingAltKeyPair(s.T())
	defaultCert := s.newCert()
	otherCert := s.newCert()
	inheritCert := s.newCert()
	s.d.clientCerts.SetCertificates([]*api.Certificate{
		s.issue465Certificate("member", api.CertificateTypeServer, memberCert, nil),
		s.issue465Certificate("client", api.CertificateTypeClient, clientCert, nil),
		s.issue465Certificate("default", api.CertificateTypeClient, defaultCert, []string{api.ProjectDefaultName}),
		s.issue465Certificate("other", api.CertificateTypeClient, otherCert, []string{"other"}),
		s.issue465Certificate("inherit", api.CertificateTypeClient, inheritCert, []string{"inherit"}),
	})

	clientFor := func(cert *localtls.CertInfo) *http.Client {
		// Trust exactly the daemon's network certificate, which the member server presents.
		config, err := localtls.GetTLSConfigMem(string(cert.PublicKey()), string(cert.PrivateKey()), "", string(s.d.endpoints.NetworkCert().PublicKey()), false)
		s.Req.NoError(err)

		return &http.Client{Timeout: 10 * time.Second, Transport: &http.Transport{TLSClientConfig: config}}
	}

	member := clientFor(memberCert)
	direct := clientFor(clientCert)
	inheritDirect := clientFor(inheritCert)

	volumePath := "/1.0/storage-pools/pool1/volumes/custom/vol1"
	snapshotPath := "/1.0/storage-pools/pool1/volumes/custom/vol1/snapshots/snap0"
	pull := s.jsonBody(api.StorageVolumePost{Name: "vol1", Pool: "pool1", Migration: true})
	snapshotPull := s.jsonBody(api.StorageVolumeSnapshotPost{Name: "snap0", Migration: true})
	rename := s.jsonBody(api.StorageVolumePost{Name: "vol2"})
	push := s.jsonBody(api.StorageVolumePost{Name: "vol1", Migration: true, Target: &api.StorageVolumePostTarget{Operation: "https://192.0.2.1:8443/1.0/operations/abc"}})

	type tlsCase struct {
		name     string
		client   *http.Client
		path     string
		project  string
		body     []byte
		user     string // The requestor a member states, or a header value a client sets.
		protocol string
		allowed  bool
		checked  string // The user the fake authorizer must have checked, if the fake is in use.
	}

	var fake *issue465Authorizer
	run := func(cases []tlsCase) {
		for _, tc := range cases {
			s.Run(tc.name, func() {
				m.reset()
				if fake != nil {
					fake.clearChecks()
				}

				req, err := http.NewRequest(http.MethodPost, "https://"+m.server.Listener.Addr().String()+tc.path+"?project="+tc.project, bytes.NewReader(tc.body))
				s.Req.NoError(err)
				req.Header.Set("Content-Type", "application/json")
				if tc.user != "" {
					req.Header.Set(request.HeaderForwardedUsername, tc.user)
					req.Header.Set(request.HeaderForwardedProtocol, tc.protocol)
				}

				resp, err := tc.client.Do(req)
				s.Req.NoError(err)
				data, err := io.ReadAll(resp.Body)
				s.Req.NoError(err)
				s.Req.NoError(resp.Body.Close())

				_, observed := m.counts()
				if tc.allowed {
					s.Equal(http.StatusConflict, resp.StatusCode, string(data))
					s.Contains(string(data), issue465Sentinel)
					s.Equal([]string{"cluster|" + tc.user + "|" + tc.path + "|project=" + tc.project + "|" + issue465Describe(strings.Contains(tc.path, "/snapshots/"), tc.body)}, observed)
				} else {
					s.Equal(http.StatusForbidden, resp.StatusCode, string(data))
					s.Empty(observed)
				}

				// The authorization was decided for the requestor the request was authenticated for.
				if tc.checked != "" {
					checks := fake.recorded()
					s.NotEmpty(checks)
					for _, check := range checks {
						s.True(strings.HasPrefix(check, tc.checked+"|"), check)
					}
				}
			})
		}
	}

	// A user of a fine-grained authorizer who may edit the source but not manage its snapshots.
	fake = s.fake("oidc", "tls")
	volume := auth.ObjectStorageVolume(api.ProjectDefaultName, "pool1", "custom", "vol1", "").String()
	fake.reset([]string{"alice|" + volume + "|" + string(auth.EntitlementCanEdit)}, nil, nil)
	run([]tlsCase{
		{name: "member-volume-pull", client: member, path: volumePath, project: api.ProjectDefaultName, body: pull, user: "alice", protocol: api.AuthenticationMethodOIDC, allowed: true, checked: "alice"},
		{name: "member-snapshot-pull", client: member, path: snapshotPath, project: api.ProjectDefaultName, body: snapshotPull, user: "alice", protocol: api.AuthenticationMethodOIDC, allowed: true, checked: "alice"},
	})

	// A view-only user.
	fake.reset([]string{"alice|" + volume + "|" + string(auth.EntitlementCanView)}, nil, nil)
	run([]tlsCase{
		{name: "member-volume-pull-view-only", client: member, path: volumePath, project: api.ProjectDefaultName, body: pull, user: "alice", protocol: api.AuthenticationMethodOIDC, checked: "alice"},
		{name: "member-snapshot-pull-view-only", client: member, path: snapshotPath, project: api.ProjectDefaultName, body: snapshotPull, user: "alice", protocol: api.AuthenticationMethodOIDC, checked: "alice"},
		{name: "member-volume-rename", client: member, path: volumePath, project: api.ProjectDefaultName, body: rename, user: "alice", protocol: api.AuthenticationMethodOIDC, checked: "alice"},

		// A client's own requestor headers are ignored: the client is authorized as itself.
		{name: "client-volume-pull-with-requestor-headers", client: direct, path: volumePath, project: api.ProjectDefaultName, body: pull, user: "alice", protocol: api.AuthenticationMethodOIDC, checked: clientCert.Fingerprint()},
		{name: "client-snapshot-pull-with-requestor-headers", client: direct, path: snapshotPath, project: api.ProjectDefaultName, body: snapshotPull, user: "alice", protocol: api.AuthenticationMethodOIDC, checked: clientCert.Fingerprint()},
	})

	// The default TLS authorization.
	fake = nil
	s.Req.NoError(s.d.authorizer.Configure(nil, nil, false))
	run([]tlsCase{
		{name: "member-unrestricted-rename", client: member, path: volumePath, project: api.ProjectDefaultName, body: rename, user: clientCert.Fingerprint(), protocol: api.AuthenticationMethodTLS, allowed: true},
		{name: "member-restricted-pull", client: member, path: volumePath, project: api.ProjectDefaultName, body: pull, user: defaultCert.Fingerprint(), protocol: api.AuthenticationMethodTLS, allowed: true},
		{name: "member-restricted-rename", client: member, path: volumePath, project: api.ProjectDefaultName, body: rename, user: defaultCert.Fingerprint(), protocol: api.AuthenticationMethodTLS, allowed: true},
		{name: "member-restricted-other-pull", client: member, path: volumePath, project: api.ProjectDefaultName, body: pull, user: otherCert.Fingerprint(), protocol: api.AuthenticationMethodTLS},
		{name: "member-restricted-other-rename", client: member, path: volumePath, project: api.ProjectDefaultName, body: rename, user: otherCert.Fingerprint(), protocol: api.AuthenticationMethodTLS},

		// A certificate that may only view the default project's volumes through an inheriting project can't copy their data.
		{name: "member-restricted-inherited-pull", client: member, path: volumePath, project: "inherit", body: pull, user: inheritCert.Fingerprint(), protocol: api.AuthenticationMethodTLS},
		{name: "member-restricted-inherited-snapshot-pull", client: member, path: snapshotPath, project: "inherit", body: snapshotPull, user: inheritCert.Fingerprint(), protocol: api.AuthenticationMethodTLS},
		{name: "member-restricted-inherited-rename", client: member, path: volumePath, project: "inherit", body: rename, user: inheritCert.Fingerprint(), protocol: api.AuthenticationMethodTLS},
		{name: "member-restricted-inherited-push", client: member, path: volumePath, project: "inherit", body: push, user: inheritCert.Fingerprint(), protocol: api.AuthenticationMethodTLS},
		{name: "client-restricted-inherited-pull", client: inheritDirect, path: volumePath, project: "inherit", body: pull},
	})
}

// TestExplicitLocationCopy drives a copy naming another member as its source location through the real destination
// handler, the real pull sender over TLS, the real authentication and the real access handlers of the source routes.
func (s *issue465Suite) TestExplicitLocationCopy() {
	fake := s.fake("oidc")
	m := s.member()
	defer m.close()

	ctx := context.Background()
	st := s.d.State()

	// The daemon trusts its own server certificate as a cluster member's.
	s.d.clientCerts.SetCertificates([]*api.Certificate{s.issue465Certificate("member", api.CertificateTypeServer, s.d.serverCert(), nil)})

	poolID, err := dbStoragePoolCreateAndUpdateCache(ctx, st, "dirpool", "", "dir", map[string]string{"source": s.T().TempDir()})
	s.Req.NoError(err)

	var localName string
	var memberID int64
	err = st.DB.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
		localName, err = tx.GetLocalNodeName(ctx)
		if err != nil {
			return err
		}

		memberID, err = tx.CreateNode("member2", m.server.Listener.Addr().String())
		if err != nil {
			return err
		}

		_, err = tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, "vol1", "", db.StoragePoolVolumeTypeCustom, poolID, nil, db.StoragePoolVolumeContentTypeFS, time.Now())
		if err != nil {
			return err
		}

		_, err = tx.CreateStorageVolumeSnapshot(ctx, api.ProjectDefaultName, "vol1/snap0", "", db.StoragePoolVolumeTypeCustom, poolID, nil, time.Now(), time.Time{})

		return err
	})
	s.Req.NoError(err)

	previousClustered := s.d.serverClustered
	previousName := s.d.serverName
	s.d.serverClustered = true
	s.d.serverName = localName
	defer func() {
		s.d.serverClustered = previousClustered
		s.d.serverName = previousName
	}()

	// Register the member's event listener and remove it again before the member server stops.
	st = s.d.State()
	inject := func(_ api.Event, _ events.EventSource) {}
	serverCluster.EventsUpdateListeners(st, map[int64]cowsqldb.HeartbeatMember{memberID: {ID: memberID, Name: "member2", Address: m.server.Listener.Addr().String(), Online: true}}, inject)
	defer serverCluster.EventsUpdateListeners(st, map[int64]cowsqldb.HeartbeatMember{}, inject)

	waitCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	s.Req.NoError(serverCluster.EventListenerWait(waitCtx, m.server.Listener.Addr().String()))

	// The source routes check the volume where the database places it.
	source := auth.ObjectStorageVolume(api.ProjectDefaultName, "dirpool", "custom", "vol1", localName).String()
	named := auth.ObjectStorageVolume(api.ProjectDefaultName, "dirpool", "custom", "vol1", "member2").String()
	create := auth.ObjectProject(api.ProjectDefaultName).String() + "|" + string(auth.EntitlementCanCreateStorageVolumes)

	// The requests the pull sends to the member, as its handler decodes them.
	volumeObserved := "cluster|alice|/1.0/storage-pools/dirpool/volumes/custom/vol1|project=default|name=vol1 pool=dirpool migration=true push=false volume_only=false project= location=member2"
	snapshotObserved := "cluster|alice|/1.0/storage-pools/dirpool/volumes/custom/vol1/snapshots/snap0|project=default|name=snap0 migration=true push=false"

	cases := []struct {
		name     string
		typed    bool // Use the collection route that names the volume type.
		source   api.StorageVolumeSource
		grants   []string
		paths    map[string]string
		status   int
		message  string
		posts    int
		observed []string
		checks   []string
	}{
		{
			name:     "volume-editor",
			source:   api.StorageVolumeSource{Type: "copy", Name: "vol1", Pool: "dirpool", Location: "member2"},
			grants:   []string{"alice|" + create, "alice|" + named + "|can_edit", "alice|" + source + "|can_edit"},
			status:   http.StatusConflict,
			message:  issue465Sentinel,
			posts:    1,
			observed: []string{volumeObserved},
			checks:   []string{"alice|" + create, "alice|" + named + "|can_edit", "alice|" + source + "|can_edit"},
		},
		{
			name:     "snapshot-editor",
			typed:    true,
			source:   api.StorageVolumeSource{Type: "copy", Name: "vol1/snap0", Pool: "dirpool", Location: "member2"},
			grants:   []string{"alice|" + create, "alice|" + named + "|can_edit", "alice|" + source + "|can_edit"},
			status:   http.StatusConflict,
			message:  issue465Sentinel,
			posts:    1,
			observed: []string{snapshotObserved},
			checks:   []string{"alice|" + create, "alice|" + named + "|can_edit", "alice|" + source + "|can_manage_snapshots", "alice|" + source + "|can_edit"},
		},
		{
			// Without the copy's own source access the copy is refused before anything is pulled.
			name:    "volume-no-edit",
			source:  api.StorageVolumeSource{Type: "copy", Name: "vol1", Pool: "dirpool", Location: "member2"},
			grants:  []string{"alice|" + create, "alice|" + source + "|can_edit"},
			status:  http.StatusForbidden,
			message: named,
			checks:  []string{"alice|" + create, "alice|" + named + "|can_edit"},
		},
		{
			// An omitted source type with a source name is a copy too.
			name:    "volume-no-edit-untyped",
			source:  api.StorageVolumeSource{Name: "vol1", Pool: "dirpool", Location: "member2"},
			grants:  []string{"alice|" + create, "alice|" + source + "|can_edit"},
			status:  http.StatusForbidden,
			message: named,
			checks:  []string{"alice|" + create, "alice|" + named + "|can_edit"},
		},
		{
			// A migration source naming another member keeps today's authorization on that member.
			name:     "migration-type-unchanged",
			source:   api.StorageVolumeSource{Type: "migration", Name: "vol1", Pool: "dirpool", Location: "member2"},
			grants:   []string{"alice|" + create, "alice|" + source + "|can_edit"},
			status:   http.StatusConflict,
			message:  issue465Sentinel,
			posts:    1,
			observed: []string{volumeObserved},
			checks:   []string{"alice|" + create, "alice|" + source + "|can_edit"},
		},
		{
			// The copy's own check uses the copy request, not the request of the pull.
			name:    "volume-edit-on-export-only",
			source:  api.StorageVolumeSource{Type: "copy", Name: "vol1", Pool: "dirpool", Location: "member2"},
			grants:  []string{"alice|" + create, "alice|" + named + "|can_edit", "alice|" + source + "|can_edit"},
			paths:   map[string]string{"alice|" + named + "|can_edit": "/1.0/storage-pools/dirpool/volumes/custom/vol1"},
			status:  http.StatusForbidden,
			message: named,
			checks:  []string{"alice|" + create, "alice|" + named + "|can_edit"},
		},
	}

	for _, tc := range cases {
		s.Run(tc.name, func() {
			fake.reset(tc.grants, nil, tc.paths)
			m.reset()

			body := s.jsonBody(api.StorageVolumesPost{Name: "copy-" + tc.name, Type: "custom", Source: tc.source})
			target := "/1.0/storage-pools/dirpool/volumes"
			if tc.typed {
				target += "/custom"
			}

			r := httptest.NewRequest(http.MethodPost, target+"?project=default", bytes.NewReader(body))
			r.SetPathValue("poolName", "dirpool")
			if tc.typed {
				r.SetPathValue("type", "custom")
			}

			r = r.WithContext(context.WithValue(context.WithValue(r.Context(), request.CtxUsername, "alice"), request.CtxProtocol, api.AuthenticationMethodOIDC))

			recorder := httptest.NewRecorder()
			s.Req.NoError(storagePoolVolumesPost(s.d, r).Render(recorder))
			s.Equal(tc.status, recorder.Code, recorder.Body.String())
			s.Contains(recorder.Body.String(), tc.message)

			posts, observed := m.counts()
			s.Equal(tc.posts, posts)
			s.Equal(tc.observed, observed)
			s.Equal(tc.checks, fake.recorded())
		})
	}

	// The copy's own source check runs before a copy is routed to the member whose instance uses the volume.
	s.Run("attachment-no-edit", func() {
		// Loading the ceph driver only looks up these tools and asks rbd for its version.
		binDir := s.T().TempDir()
		for _, name := range []string{"ceph", "rbd"} {
			s.Req.NoError(os.WriteFile(filepath.Join(binDir, name), []byte("#!/bin/sh\necho 'ceph version 19.2.0 (0) squid (stable)'\n"), 0o755))
		}

		s.T().Setenv("PATH", binDir)

		sharedID, err := dbStoragePoolCreateAndUpdateCache(ctx, st, "shared", "", "ceph", map[string]string{})
		s.Req.NoError(err)

		err = st.DB.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
			_, err := tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, "attached", "", db.StoragePoolVolumeTypeCustom, sharedID, nil, db.StoragePoolVolumeContentTypeFS, time.Now())
			if err != nil {
				return err
			}

			instID, err := dbCluster.CreateInstance(ctx, tx.Tx(), dbCluster.Instance{Project: api.ProjectDefaultName, Name: "remote-instance", Node: "member2", Type: instancetype.Container, Architecture: 1, CreationDate: time.Now()})
			if err != nil {
				return err
			}

			devices, err := dbCluster.APIToDevices(map[string]map[string]string{"data": {"type": "disk", "pool": "shared", "source": "attached", "path": "/mnt"}})
			if err != nil {
				return err
			}

			return dbCluster.CreateInstanceDevices(ctx, tx.Tx(), instID, devices)
		})
		s.Req.NoError(err)

		attached := auth.ObjectStorageVolume(api.ProjectDefaultName, "shared", "custom", "attached", "").String()
		fake.reset([]string{"alice|" + create}, nil, nil)
		m.reset()

		body := s.jsonBody(api.StorageVolumesPost{Name: "copy-attached", Type: "custom", Source: api.StorageVolumeSource{Type: "copy", Name: "attached", Pool: "shared"}})
		r := httptest.NewRequest(http.MethodPost, "/1.0/storage-pools/shared/volumes?project=default", bytes.NewReader(body))
		r.SetPathValue("poolName", "shared")
		r = r.WithContext(context.WithValue(context.WithValue(r.Context(), request.CtxUsername, "alice"), request.CtxProtocol, api.AuthenticationMethodOIDC))

		// Only a real shared pool is routed; the test daemon's mock storage would copy locally.
		mockMode := s.d.os.MockMode
		s.d.os.MockMode = false
		resp := storagePoolVolumesPost(s.d, r)
		s.d.os.MockMode = mockMode

		recorder := httptest.NewRecorder()
		s.Req.NoError(resp.Render(recorder))
		s.Equal(http.StatusForbidden, recorder.Code, recorder.Body.String())

		posts, _ := m.counts()
		s.Equal(0, posts)
		s.Equal([]string{"alice|" + create, "alice|" + attached + "|can_edit"}, fake.recorded())
	})
}

// TestLocalSnapshotCopySourceCheck checks that a local snapshot copy is authorized on the snapshot's parent volume.
func (s *issue465Suite) TestLocalSnapshotCopySourceCheck() {
	fake := s.fake("oidc")
	ctx := context.Background()

	_, err := dbStoragePoolCreateAndUpdateCache(ctx, s.d.State(), "dirpool", "", "dir", map[string]string{"source": s.T().TempDir()})
	s.Req.NoError(err)

	parent := auth.ObjectStorageVolume(api.ProjectDefaultName, "dirpool", "custom", "vol1", "").String()
	create := auth.ObjectProject(api.ProjectDefaultName).String() + "|" + string(auth.EntitlementCanCreateStorageVolumes)
	fake.reset([]string{"alice|" + create, "alice|" + parent + "|can_edit"}, nil, nil)

	body := s.jsonBody(api.StorageVolumesPost{Name: "copy1", Type: "custom", Source: api.StorageVolumeSource{Type: "copy", Name: "vol1/snap0"}})
	r := httptest.NewRequest(http.MethodPost, "/1.0/storage-pools/dirpool/volumes?project=default", bytes.NewReader(body))
	r.SetPathValue("poolName", "dirpool")
	r = r.WithContext(context.WithValue(context.WithValue(r.Context(), request.CtxUsername, "alice"), request.CtxProtocol, api.AuthenticationMethodOIDC))

	resp := storagePoolVolumesPost(s.d, r)
	recorder := httptest.NewRecorder()
	s.Req.NoError(resp.Render(recorder))
	s.Equal(http.StatusAccepted, recorder.Code, recorder.Body.String())

	checks := fake.recorded()
	s.Req.GreaterOrEqual(len(checks), 2)
	s.Equal([]string{"alice|" + create, "alice|" + parent + "|can_edit"}, checks[:2])

	// Let the accepted copy operation end before the daemon stops.
	result := api.ResponseRaw{}
	s.Req.NoError(json.Unmarshal(recorder.Body.Bytes(), &result))
	metadata, ok := result.Metadata.(map[string]any)
	s.Req.True(ok)
	id, ok := metadata["id"].(string)
	s.Req.True(ok)

	op, err := operations.OperationGetInternal(id)
	s.Req.NoError(err)

	waitCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	_ = op.Wait(waitCtx)
}
