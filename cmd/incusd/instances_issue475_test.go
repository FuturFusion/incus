package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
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
	clusterRequest "github.com/lxc/incus/v7/internal/server/cluster/request"
	"github.com/lxc/incus/v7/internal/server/db"
	dbCluster "github.com/lxc/incus/v7/internal/server/db/cluster"
	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/internal/server/events"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/request"
	"github.com/lxc/incus/v7/internal/server/response"
	"github.com/lxc/incus/v7/internal/version"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/logger"
	localtls "github.com/lxc/incus/v7/shared/tls"
	"github.com/lxc/incus/v7/shared/tls/tlstest"
)

// issue475Authorizer grants listed user|object|entitlement keys, fails listed keys and records every check.
type issue475Authorizer struct {
	auth.Authorizer

	mu       sync.Mutex
	grants   map[string]bool
	failures map[string]error
	paths    map[string]string // A grant listed here only applies to requests for that URL path.
	checks   []string
}

// key returns the user|object|entitlement key of a check, with the forwarded user of a cluster request.
func (a *issue475Authorizer) key(r *http.Request, object auth.Object, entitlement auth.Entitlement) string {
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
func (a *issue475Authorizer) CheckPermission(_ context.Context, r *http.Request, object auth.Object, entitlement auth.Entitlement) error {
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
func (a *issue475Authorizer) reset(grants []string, failures map[string]error, paths map[string]string) {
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
func (a *issue475Authorizer) clearChecks() {
	a.mu.Lock()
	defer a.mu.Unlock()

	a.checks = nil
}

// recorded returns a copy of the recorded checks.
func (a *issue475Authorizer) recorded() []string {
	a.mu.Lock()
	defer a.mu.Unlock()

	return slices.Clone(a.checks)
}

// issue475Body is a request body that counts the bytes read from it and whether it was closed.
type issue475Body struct {
	reader io.Reader
	read   int
	closed bool
}

// Read reads from the underlying reader and counts the bytes.
func (b *issue475Body) Read(p []byte) (int, error) {
	n, err := b.reader.Read(p)
	b.read += n

	return n, err
}

// Close records that the body was closed.
func (b *issue475Body) Close() error {
	b.closed = true

	return nil
}

type issue475Suite struct {
	daemonTestSuite
}

// TestIssue475InstanceCopySourceAuthorization checks the authorization of cluster-internal instance copy pulls (issue 475).
func TestIssue475InstanceCopySourceAuthorization(t *testing.T) {
	suite.Run(t, &issue475Suite{})
}

// fake routes the given client classes to a fresh recording authorizer.
func (s *issue475Suite) fake(classes ...string) *issue475Authorizer {
	allow, err := auth.LoadAuthorizer(context.Background(), auth.DriverAllow, logger.Log, nil)
	s.Req.NoError(err)

	fake := &issue475Authorizer{Authorizer: allow}
	routes := map[string]string{}
	for _, class := range classes {
		routes[class] = "issue475"
	}

	s.Req.NoError(s.d.authorizer.Configure(routes, map[string]auth.Authorizer{"issue475": fake}, false))
	s.T().Cleanup(func() { _ = s.d.authorizer.Configure(nil, nil, false) })

	return fake
}

// createProject creates a project with default features.
func (s *issue475Suite) createProject(name string) {
	err := s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		_, err := dbCluster.CreateProject(ctx, tx.Tx(), dbCluster.Project{Name: name})
		return err
	})
	s.Req.NoError(err)
}

// accessRequest returns a POST made by user directly or, with cluster set, by a member on behalf of user.
func (s *issue475Suite) accessRequest(target string, body io.ReadCloser, cluster bool, user string, vars map[string]string) *http.Request {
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
func (s *issue475Suite) jsonBody(v any) []byte {
	data, err := json.Marshal(v)
	s.Req.NoError(err)

	return data
}

// issue475Key returns the fake authorizer key of alice's entitlement on an instance.
func issue475Key(projectName string, name string, entitlement auth.Entitlement) string {
	return "alice|" + auth.ObjectInstance(projectName, name).String() + "|" + string(entitlement)
}

// TestSourceAccess drives the real access handlers of the instance and instance snapshot POST routes.
func (s *issue475Suite) TestSourceAccess() {
	fake := s.fake("oidc")

	edit := issue475Key(api.ProjectDefaultName, "c1", auth.EntitlementCanEdit)
	manage := issue475Key(api.ProjectDefaultName, "c1", auth.EntitlementCanManageSnapshots)
	view := issue475Key(api.ProjectDefaultName, "c1", auth.EntitlementCanView)
	namedEdit := issue475Key("p475", "c1", auth.EntitlementCanEdit)
	namedManage := issue475Key("p475", "c1", auth.EntitlementCanManageSnapshots)

	// The pull bodies that clusterCopyContainerInternal sends.
	senderPull := s.jsonBody(api.InstancePost{Migration: true, InstanceOnly: true, Devices: api.DevicesMap{"root": {"type": "disk", "path": "/", "pool": "pool1"}}, AllowInconsistent: true})
	pull := s.jsonBody(api.InstancePost{Migration: true})
	snapshotPull := s.jsonBody(api.InstanceSnapshotPost{Migration: true})

	backend := api.StatusErrorf(http.StatusInternalServerError, "issue475 backend failure")

	cases := []struct {
		name     string
		snapshot bool
		project  string
		query    string
		body     []byte
		direct   bool
		grants   []string
		failures map[string]error
		allowed  bool
		checks   []string
		message  string // A substring of the refusal.
	}{
		// A member's stateless pull of a copy source needs the copy's own source entitlement, edit access.
		{name: "instance-sender-pull", body: senderPull, grants: []string{edit}, allowed: true, checks: []string{edit}},
		{name: "instance-pull-named-project", project: "p475", body: pull, grants: []string{namedEdit}, allowed: true, checks: []string{namedEdit}},
		{name: "instance-pull-inert-fields", body: s.jsonBody(api.InstancePost{Migration: true, Name: "c2", Refresh: true, Config: api.ConfigMap{"user.issue475": "yes"}, Profiles: []string{"default"}}), grants: []string{edit}, allowed: true, checks: []string{edit}},
		{name: "snapshot-pull", snapshot: true, project: "p475", body: snapshotPull, grants: []string{namedEdit}, allowed: true, checks: []string{namedManage, namedEdit}},
		{name: "snapshot-pull-inert-fields", snapshot: true, body: []byte(`{"migration": true, "pool": "pool2", "project": "p2"}`), grants: []string{edit}, allowed: true, checks: []string{manage, edit}},
		{name: "instance-pull-empty-target", query: "&target=", body: pull, grants: []string{edit}, allowed: true, checks: []string{edit}},
		{name: "snapshot-pull-raw-migration", snapshot: true, body: []byte(`{"migration": true, "Migration": false}`), grants: []string{edit}, allowed: true, checks: []string{manage, edit}},
		{name: "instance-pull-unknown-field-trailing", body: []byte(`{"migration": true, "issue475_unknown": 1} not json`), grants: []string{edit}, allowed: true, checks: []string{edit}},

		// Everything else keeps the route's entitlement.
		{name: "direct-instance-pull", body: senderPull, direct: true, grants: []string{view}, checks: []string{edit}},
		{name: "direct-snapshot-pull", snapshot: true, body: snapshotPull, direct: true, grants: []string{edit}, checks: []string{manage}},
		{name: "instance-rename", body: s.jsonBody(api.InstancePost{Name: "c2"}), grants: []string{view}, checks: []string{edit}},
		{name: "instance-pool-move-without-migration", body: s.jsonBody(api.InstancePost{Pool: "pool2"}), grants: []string{view}, checks: []string{edit}},
		{name: "instance-pool-move", body: s.jsonBody(api.InstancePost{Migration: true, Pool: "pool2"}), grants: []string{view}, checks: []string{edit}},
		{name: "instance-project-move", body: s.jsonBody(api.InstancePost{Migration: true, Project: "p2"}), grants: []string{view}, checks: []string{edit}},
		{name: "instance-member-move", query: "&target=member2", body: pull, grants: []string{view}, checks: []string{edit}},
		{name: "instance-live", body: s.jsonBody(api.InstancePost{Migration: true, Live: true}), grants: []string{view}, checks: []string{edit}},
		{name: "instance-live-case-variant", body: []byte(`{"migration": true, "live": false, "Live": true}`), grants: []string{view}, checks: []string{edit}},
		{name: "instance-move", body: s.jsonBody(api.InstancePost{Migration: true, Move: true}), grants: []string{view}, checks: []string{edit}},
		{name: "instance-push", body: []byte(`{"migration": true, "target": {}}`), grants: []string{view}, checks: []string{edit}},
		{name: "instance-wrong-type", body: []byte(`{"migration": "true"}`), grants: []string{view}, checks: []string{edit}},
		{name: "instance-malformed", body: []byte(`{"migration": true`), grants: []string{view}, checks: []string{edit}},
		{name: "snapshot-rename", snapshot: true, body: s.jsonBody(api.InstanceSnapshotPost{Name: "snap1"}), grants: []string{edit}, checks: []string{manage}},
		{name: "snapshot-typed-migration-only", snapshot: true, body: []byte(`{"Migration": true}`), grants: []string{edit}, checks: []string{manage}},
		{name: "snapshot-migration-null", snapshot: true, body: []byte(`{"migration": true, "migration": null}`), grants: []string{edit}, checks: []string{manage}},
		{name: "snapshot-live", snapshot: true, body: s.jsonBody(api.InstanceSnapshotPost{Migration: true, Live: true}), grants: []string{edit}, checks: []string{manage}},
		{name: "snapshot-move", snapshot: true, body: []byte(`{"migration": true, "move": true}`), grants: []string{edit}, checks: []string{manage}},
		{name: "snapshot-push", snapshot: true, body: []byte(`{"migration": true, "target": {}}`), grants: []string{edit}, checks: []string{manage}},
		{name: "snapshot-member-target", snapshot: true, query: "&target=member2", body: snapshotPull, grants: []string{edit}, checks: []string{manage}},
		{name: "snapshot-decode-error", snapshot: true, body: []byte(`{"migration": true, "pool": 1}`), grants: []string{edit}, checks: []string{manage}},

		// The fallback never replaces an authorization decision it doesn't have.
		{name: "instance-pull-view-only", body: pull, grants: []string{view}, checks: []string{edit, edit}, message: edit},
		{name: "snapshot-pull-view-only", snapshot: true, body: snapshotPull, grants: []string{view}, checks: []string{manage, edit}, message: manage},
		{name: "instance-pull-editor", body: pull, grants: []string{edit}, allowed: true, checks: []string{edit}},
		{name: "snapshot-pull-manager", snapshot: true, body: snapshotPull, grants: []string{manage}, allowed: true, checks: []string{manage}},
		{name: "instance-pull-primary-failure", body: pull, grants: []string{view}, failures: map[string]error{edit: backend}, checks: []string{edit}, message: "issue475 backend failure"},
		{name: "snapshot-pull-fallback-failure", snapshot: true, body: snapshotPull, failures: map[string]error{edit: backend}, checks: []string{manage, edit}, message: "issue475 backend failure"},
	}

	for _, tc := range cases {
		s.Run(tc.name, func() {
			fake.reset(tc.grants, tc.failures, nil)

			projectName := tc.project
			if projectName == "" {
				projectName = api.ProjectDefaultName
			}

			handler := instanceCmd.Post.AccessHandler
			target := "/1.0/instances/c1"
			vars := map[string]string{"name": "c1"}
			if tc.snapshot {
				handler = instanceSnapshotCmd.Post.AccessHandler
				target = "/1.0/instances/c1/snapshots/snap0"
				vars = map[string]string{"name": "c1", "snapshotName": "snap0"}
			}

			body := &issue475Body{reader: bytes.NewReader(tc.body)}
			r := s.accessRequest(target+"?project="+projectName+tc.query, body, !tc.direct, "alice", vars)

			resp := handler(s.d, r)
			if tc.allowed {
				s.Equal(response.EmptySyncResponse, resp)
			} else {
				s.NotEqual(response.EmptySyncResponse, resp)
				recorder := httptest.NewRecorder()
				s.Require().NoError(resp.Render(recorder))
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
			s.Require().NoError(err)
			s.Equal(tc.body, rest)
		})
	}

	// The body isn't read at all when the route's own entitlement admits the request.
	s.Run("instance-pull-editor-body-untouched", func() {
		fake.reset([]string{edit}, nil, nil)
		body := &issue475Body{reader: bytes.NewReader(pull)}
		r := s.accessRequest("/1.0/instances/c1?project=default", body, true, "alice", map[string]string{"name": "c1"})
		s.Equal(response.EmptySyncResponse, instanceCmd.Post.AccessHandler(s.d, r))
		s.Equal(0, body.read)
	})

	// The check reads at most 1 MiB, and the handler gets every byte back from the original body.
	s.Run("body-replay-past-limit", func() {
		fake.reset([]string{edit}, nil, nil)
		sent := append(append([]byte{}, snapshotPull...), bytes.Repeat([]byte(" "), 1024*1024)...)
		sent = append(sent, []byte("trailer")...)
		body := &issue475Body{reader: bytes.NewReader(sent)}
		r := s.accessRequest("/1.0/instances/c1/snapshots/snap0?project=default", body, true, "alice", map[string]string{"name": "c1", "snapshotName": "snap0"})
		s.Equal(response.EmptySyncResponse, instanceSnapshotCmd.Post.AccessHandler(s.d, r))
		s.LessOrEqual(body.read, 1024*1024)

		rest, err := io.ReadAll(r.Body)
		s.Require().NoError(err)
		s.Equal(sent, rest)
		s.Require().NoError(r.Body.Close())
		s.True(body.closed)
	})

	// A body that fails to read is not an export, and the handler sees the same bytes and the same failure.
	s.Run("body-read-error", func() {
		fake.reset([]string{edit}, nil, nil)

		// A complete pull export precedes the failure, so only the read failure refuses the fallback.
		readErr := errors.New("issue475 read failure")
		body := &issue475Body{reader: io.MultiReader(bytes.NewReader(pull), iotest.ErrReader(readErr))}
		r := s.accessRequest("/1.0/instances/c1/snapshots/snap0?project=default", body, true, "alice", map[string]string{"name": "c1", "snapshotName": "snap0"})
		resp := instanceSnapshotCmd.Post.AccessHandler(s.d, r)
		s.Require().NotEqual(response.EmptySyncResponse, resp)
		recorder := httptest.NewRecorder()
		s.Require().NoError(resp.Render(recorder))
		s.Equal(http.StatusForbidden, recorder.Code)
		s.Equal([]string{edit}, fake.recorded())

		rest, err := io.ReadAll(r.Body)
		s.ErrorIs(err, readErr)
		s.Equal(pull, rest)
	})
}

// issue475Certificate returns a trust store entry for the certificate.
func issue475Certificate(name string, certType string, cert *localtls.CertInfo, projects []string) *api.Certificate {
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

// issue475Member is a TLS server with the real instance POST access handlers and observer execution handlers.
type issue475Member struct {
	server *httptest.Server
	stop   chan struct{}

	mu       sync.Mutex
	posts    int               // POST requests that reached the server for an instance route.
	observed []issue475Request // The requests that reached an execution handler.
}

// issue475Request is a request that reached an observer execution handler.
type issue475Request struct {
	protocol string
	user     string // The forwarded requestor.
	path     string
	query    string
	body     []byte
}

// issue475Sentinel is the error the observer execution handlers answer with.
const issue475Sentinel = "issue475 export reached the handler"

// member starts a TLS server whose certificate is the daemon's network certificate.
func (s *issue475Suite) member() *issue475Member {
	m := &issue475Member{stop: make(chan struct{})}

	observe := func(d *Daemon, r *http.Request) response.Response {
		protocol, ok := r.Context().Value(request.CtxProtocol).(string)
		if !ok {
			protocol = ""
		}

		user, ok := r.Context().Value(request.CtxForwardedUsername).(string)
		if !ok {
			user = ""
		}

		body, err := io.ReadAll(r.Body)
		if err != nil {
			body = nil
		}

		m.mu.Lock()
		m.observed = append(m.observed, issue475Request{protocol: protocol, user: user, path: r.URL.Path, query: r.URL.RawQuery, body: body})
		m.mu.Unlock()

		return response.Conflict(errors.New(issue475Sentinel))
	}

	mux := http.NewServeMux()
	instCmd := instanceCmd
	instCmd.Post.Handler = observe
	s.d.createCmd(mux, "1.0", instCmd)

	snapshotCmd := instanceSnapshotCmd
	snapshotCmd.Post.Handler = observe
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
		if r.Method == http.MethodPost && strings.HasPrefix(r.URL.Path, "/1.0/instances") {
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
func (m *issue475Member) close() {
	close(m.stop)
	m.server.Close()
}

// counts returns the number of POSTs and the observed requests.
func (m *issue475Member) counts() (int, []issue475Request) {
	m.mu.Lock()
	defer m.mu.Unlock()

	return m.posts, slices.Clone(m.observed)
}

// reset clears the recorded requests.
func (m *issue475Member) reset() {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.posts = 0
	m.observed = nil
}

// newCert returns a new client certificate.
func (s *issue475Suite) newCert() *localtls.CertInfo {
	certPEM, keyPEM, err := localtls.GenerateMemCert(true, false)
	s.Req.NoError(err)

	cert, err := localtls.KeyPairFromRaw(certPEM, keyPEM)
	s.Req.NoError(err)

	return cert
}

// TestSourceAccessTLS sends requests over TLS through the daemon's real authentication to the real access handlers.
func (s *issue475Suite) TestSourceAccessTLS() {
	m := s.member()
	defer m.close()

	memberCert := tlstest.TestingKeyPair(s.T())
	clientCert := tlstest.TestingAltKeyPair(s.T())
	defaultCert := s.newCert()
	otherCert := s.newCert()
	s.d.clientCerts.SetCertificates([]*api.Certificate{
		issue475Certificate("member", api.CertificateTypeServer, memberCert, nil),
		issue475Certificate("client", api.CertificateTypeClient, clientCert, nil),
		issue475Certificate("default", api.CertificateTypeClient, defaultCert, []string{api.ProjectDefaultName}),
		issue475Certificate("other", api.CertificateTypeClient, otherCert, []string{"other"}),
	})
	defer updateCertificateCache(s.d)

	clientFor := func(cert *localtls.CertInfo) *http.Client {
		// Trust exactly the daemon's network certificate, which the member server presents.
		config, err := localtls.GetTLSConfigMem(string(cert.PublicKey()), string(cert.PrivateKey()), "", string(s.d.endpoints.NetworkCert().PublicKey()), false)
		s.Req.NoError(err)

		return &http.Client{Timeout: 10 * time.Second, Transport: &http.Transport{TLSClientConfig: config}}
	}

	member := clientFor(memberCert)
	direct := clientFor(clientCert)

	instancePath := "/1.0/instances/c1"
	snapshotPath := "/1.0/instances/c1/snapshots/snap0"
	pull := s.jsonBody(api.InstancePost{Migration: true, InstanceOnly: true, AllowInconsistent: true})
	snapshotPull := s.jsonBody(api.InstanceSnapshotPost{Migration: true})
	rename := s.jsonBody(api.InstancePost{Name: "c2"})
	live := s.jsonBody(api.InstancePost{Migration: true, Live: true})
	push := s.jsonBody(api.InstancePost{Migration: true, Target: &api.InstancePostTarget{Operation: "https://192.0.2.1:8443/1.0/operations/abc"}})

	type tlsCase struct {
		name     string
		client   *http.Client
		path     string
		query    string
		body     []byte
		user     string // The requestor a member states, or a header value a client sets.
		protocol string
		allowed  bool
		checked  string // The user the fake authorizer must have checked, if the fake is in use.
	}

	var fake *issue475Authorizer
	run := func(cases []tlsCase) {
		for _, tc := range cases {
			s.Run(tc.name, func() {
				m.reset()
				if fake != nil {
					fake.clearChecks()
				}

				req, err := http.NewRequest(http.MethodPost, "https://"+m.server.Listener.Addr().String()+tc.path+"?project=default"+tc.query, bytes.NewReader(tc.body))
				s.Require().NoError(err)
				req.Header.Set("Content-Type", "application/json")
				if tc.user != "" {
					req.Header.Set(request.HeaderForwardedUsername, tc.user)
					req.Header.Set(request.HeaderForwardedProtocol, tc.protocol)
				}

				resp, err := tc.client.Do(req)
				s.Require().NoError(err)
				data, err := io.ReadAll(resp.Body)
				s.Require().NoError(err)
				s.Require().NoError(resp.Body.Close())

				posts, observed := m.counts()
				s.Equal(1, posts)
				if tc.allowed {
					s.Equal(http.StatusConflict, resp.StatusCode, string(data))
					s.Contains(string(data), issue475Sentinel)
					s.Equal([]issue475Request{{protocol: "cluster", user: tc.user, path: tc.path, query: "project=default" + tc.query, body: tc.body}}, observed)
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
	fake.reset([]string{issue475Key(api.ProjectDefaultName, "c1", auth.EntitlementCanEdit)}, nil, nil)
	run([]tlsCase{
		{name: "member-instance-pull", client: member, path: instancePath, body: pull, user: "alice", protocol: api.AuthenticationMethodOIDC, allowed: true, checked: "alice"},
		{name: "member-snapshot-pull", client: member, path: snapshotPath, body: snapshotPull, user: "alice", protocol: api.AuthenticationMethodOIDC, allowed: true, checked: "alice"},
	})

	// A view-only user.
	fake.reset([]string{issue475Key(api.ProjectDefaultName, "c1", auth.EntitlementCanView)}, nil, nil)
	run([]tlsCase{
		{name: "member-instance-pull-view-only", client: member, path: instancePath, body: pull, user: "alice", protocol: api.AuthenticationMethodOIDC, checked: "alice"},
		{name: "member-snapshot-pull-view-only", client: member, path: snapshotPath, body: snapshotPull, user: "alice", protocol: api.AuthenticationMethodOIDC, checked: "alice"},
		{name: "member-instance-rename", client: member, path: instancePath, body: rename, user: "alice", protocol: api.AuthenticationMethodOIDC, checked: "alice"},
		{name: "member-instance-live", client: member, path: instancePath, body: live, user: "alice", protocol: api.AuthenticationMethodOIDC, checked: "alice"},
		{name: "member-instance-push", client: member, path: instancePath, body: push, user: "alice", protocol: api.AuthenticationMethodOIDC, checked: "alice"},
		{name: "member-instance-member-move", client: member, path: instancePath, query: "&target=member2", body: pull, user: "alice", protocol: api.AuthenticationMethodOIDC, checked: "alice"},

		// A client's own requestor headers are ignored: the client is authorized as itself.
		{name: "client-instance-pull-with-requestor-headers", client: direct, path: instancePath, body: pull, user: "alice", protocol: api.AuthenticationMethodOIDC, checked: clientCert.Fingerprint()},
		{name: "client-snapshot-pull-with-requestor-headers", client: direct, path: snapshotPath, body: snapshotPull, user: "alice", protocol: api.AuthenticationMethodOIDC, checked: clientCert.Fingerprint()},
	})

	// The default TLS authorization decides instance views and edits alike.
	fake = nil
	s.Req.NoError(s.d.authorizer.Configure(nil, nil, false))
	run([]tlsCase{
		{name: "member-unrestricted-rename", client: member, path: instancePath, body: rename, user: clientCert.Fingerprint(), protocol: api.AuthenticationMethodTLS, allowed: true},
		{name: "member-restricted-pull", client: member, path: instancePath, body: pull, user: defaultCert.Fingerprint(), protocol: api.AuthenticationMethodTLS, allowed: true},
		{name: "member-restricted-snapshot-pull", client: member, path: snapshotPath, body: snapshotPull, user: defaultCert.Fingerprint(), protocol: api.AuthenticationMethodTLS, allowed: true},
		{name: "member-restricted-other-pull", client: member, path: instancePath, body: pull, user: otherCert.Fingerprint(), protocol: api.AuthenticationMethodTLS},
		{name: "member-restricted-other-snapshot-pull", client: member, path: snapshotPath, body: snapshotPull, user: otherCert.Fingerprint(), protocol: api.AuthenticationMethodTLS},
	})
}

// TestRoutedCopy drives copies from another member through the real handlers, pull sender and authentication.
func (s *issue475Suite) TestRoutedCopy() {
	fake := s.fake("oidc")
	m := s.member()
	defer m.close()

	ctx := context.Background()
	st := s.d.State()

	// The daemon trusts its own server certificate as a cluster member's.
	s.d.clientCerts.SetCertificates([]*api.Certificate{issue475Certificate("member", api.CertificateTypeServer, s.d.serverCert(), nil)})
	defer updateCertificateCache(s.d)

	s.createProject("p475src")
	s.createProject("p475dst")

	// The source instance and its snapshot live on the observer member.
	source, op, _, err := instance.CreateInternal(st, db.InstanceArgs{
		Project: "p475src",
		Name:    "c1",
		Type:    instancetype.Container,
		Devices: deviceConfig.NewDevices(api.DevicesMap{"root": {"type": "disk", "path": "/", "pool": daemonTestSuiteDefaultStoragePool}}),
	}, nil, true, true, false)
	s.Req.NoError(err)
	op.Done(nil)
	s.Req.NoError(source.Snapshot("snap0", time.Time{}, false))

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

		_, err = tx.Tx().ExecContext(ctx, "UPDATE instances SET node_id=? WHERE id=?", memberID, source.ID())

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

	create := "alice|" + auth.ObjectProject("p475dst").String() + "|" + string(auth.EntitlementCanCreateInstances)
	view := issue475Key("p475src", "c1", auth.EntitlementCanView)
	edit := issue475Key("p475src", "c1", auth.EntitlementCanEdit)
	manage := issue475Key("p475src", "c1", auth.EntitlementCanManageSnapshots)

	// The requests the pull sends to the member: the copy's flags and devices, and nothing that moves the source.
	instancePull := &api.InstancePost{Migration: true, InstanceOnly: true, AllowInconsistent: true, Devices: api.DevicesMap{"root": {"type": "disk", "path": "/", "pool": daemonTestSuiteDefaultStoragePool}}}
	snapshotPull := &api.InstanceSnapshotPost{Migration: true}

	cases := []struct {
		name      string
		source    string
		live      bool
		target    string // The copy's target member, the local member if empty.
		forwarded bool   // The copy request comes from a member on behalf of alice.
		grants    []string
		paths     map[string]string
		denied    bool // The collection access handler refuses the copy.
		status    int
		message   string
		posts     int
		instance  *api.InstancePost         // The pull of the instance that must reach the member.
		snapshot  *api.InstanceSnapshotPost // The pull of the snapshot that must reach the member.
		checks    []string
	}{
		{
			name:     "instance-editor",
			source:   "c1",
			grants:   []string{create, edit},
			status:   http.StatusConflict,
			message:  issue475Sentinel,
			posts:    1,
			instance: instancePull,
			checks:   []string{create, edit, edit},
		},
		{
			name:     "snapshot-editor",
			source:   "c1/snap0",
			grants:   []string{create, edit},
			status:   http.StatusConflict,
			message:  issue475Sentinel,
			posts:    1,
			snapshot: snapshotPull,
			checks:   []string{create, edit, manage, edit},
		},
		{
			// A copy request that a member forwarded keeps its requestor up to the source.
			name:      "instance-editor-forwarded",
			source:    "c1",
			forwarded: true,
			grants:    []string{create, edit},
			status:    http.StatusConflict,
			message:   issue475Sentinel,
			posts:     1,
			instance:  instancePull,
			checks:    []string{create, edit, edit},
		},
		{
			// A routed copy never transfers the source's running state, so asking for it still pulls a stateless export.
			name:     "instance-live-editor",
			source:   "c1",
			live:     true,
			grants:   []string{create, edit},
			status:   http.StatusConflict,
			message:  issue475Sentinel,
			posts:    1,
			instance: instancePull,
			checks:   []string{create, edit, edit},
		},
		{
			name:    "no-create",
			source:  "c1",
			grants:  []string{edit},
			denied:  true,
			status:  http.StatusForbidden,
			message: create,
			checks:  []string{create},
		},
		{
			// Without the copy's own source access the copy is refused before anything is pulled.
			name:    "instance-view-only",
			source:  "c1",
			grants:  []string{create, view},
			status:  http.StatusForbidden,
			message: edit,
			checks:  []string{create, edit},
		},
		{
			// The source check also precedes a copy routed to another member.
			name:    "instance-view-only-targeted",
			source:  "c1",
			target:  "member2",
			grants:  []string{create, view},
			status:  http.StatusForbidden,
			message: edit,
			checks:  []string{create, edit},
		},
		{
			name:      "instance-view-only-targeted-forwarded",
			source:    "c1",
			target:    "member2",
			forwarded: true,
			grants:    []string{create, view},
			status:    http.StatusForbidden,
			message:   view,
			checks:    []string{create, edit},
		},
		{
			// The copy's own check uses the copy request, not the request of the pull.
			name:    "instance-edit-on-export-only",
			source:  "c1",
			grants:  []string{create, edit},
			paths:   map[string]string{edit: "/1.0/instances/c1"},
			status:  http.StatusForbidden,
			message: edit,
			checks:  []string{create, edit},
		},
	}

	for _, tc := range cases {
		s.Run(tc.name, func() {
			fake.reset(tc.grants, nil, tc.paths)
			m.reset()

			target := tc.target
			if target == "" {
				target = localName
			}

			body := s.jsonBody(api.InstancesPost{
				Name: "copy-" + tc.name,
				Type: api.InstanceTypeContainer,
				Source: api.InstanceSource{
					Type:              "copy",
					Source:            tc.source,
					Project:           "p475src",
					Live:              tc.live,
					InstanceOnly:      true,
					AllowInconsistent: true,
				},
			})

			r := httptest.NewRequest(http.MethodPost, "/1.0/instances?project=p475dst&target="+target, bytes.NewReader(body))
			reqCtx := r.Context()
			if tc.forwarded {
				r.Header.Set("User-Agent", clusterRequest.UserAgentNotifier)
				reqCtx = context.WithValue(reqCtx, request.CtxUsername, "member-fingerprint")
				reqCtx = context.WithValue(reqCtx, request.CtxProtocol, "cluster")
				reqCtx = context.WithValue(reqCtx, request.CtxForwardedUsername, "alice")
				reqCtx = context.WithValue(reqCtx, request.CtxForwardedProtocol, api.AuthenticationMethodOIDC)
			} else {
				reqCtx = context.WithValue(reqCtx, request.CtxUsername, "alice")
				reqCtx = context.WithValue(reqCtx, request.CtxProtocol, api.AuthenticationMethodOIDC)
			}

			r = r.WithContext(reqCtx)

			resp := instancesCmd.Post.AccessHandler(s.d, r)
			if !tc.denied {
				s.Require().Equal(response.EmptySyncResponse, resp)
				resp = instancesPost(s.d, r)
			}

			recorder := httptest.NewRecorder()
			s.Require().NoError(resp.Render(recorder))
			s.Equal(tc.status, recorder.Code, recorder.Body.String())
			s.Contains(recorder.Body.String(), tc.message)

			posts, observed := m.counts()
			s.Equal(tc.posts, posts)
			switch {
			case tc.instance != nil:
				s.Require().Len(observed, 1)
				s.Equal(issue475Request{protocol: "cluster", user: "alice", path: "/1.0/instances/c1", query: "project=p475src", body: observed[0].body}, observed[0])
				pulled := api.InstancePost{}
				s.Require().NoError(json.Unmarshal(observed[0].body, &pulled))
				s.Equal(*tc.instance, pulled)
			case tc.snapshot != nil:
				s.Require().Len(observed, 1)
				s.Equal(issue475Request{protocol: "cluster", user: "alice", path: "/1.0/instances/c1/snapshots/snap0", query: "project=p475src", body: observed[0].body}, observed[0])
				pulled := api.InstanceSnapshotPost{}
				s.Require().NoError(json.Unmarshal(observed[0].body, &pulled))
				s.Equal(*tc.snapshot, pulled)
			default:
				s.Empty(observed)
			}

			s.Equal(tc.checks, fake.recorded())
		})
	}
}

// TestRunRecheck checks that the periodic access recheck keeps a member's stateless copy export running on can_edit.
func (s *issue475Suite) TestRunRecheck() {
	fake := s.fake("oidc")
	st := s.d.State()

	inst, createOp, _, err := instance.CreateInternal(st, db.InstanceArgs{
		Name:    "c1",
		Type:    instancetype.Container,
		Devices: deviceConfig.NewDevices(api.DevicesMap{"root": {"type": "disk", "path": "/", "pool": daemonTestSuiteDefaultStoragePool}}),
	}, nil, true, true, false)
	s.Req.NoError(err)
	createOp.Done(nil)
	s.Req.NoError(inst.Snapshot("snap0", time.Time{}, false))

	edit := issue475Key(api.ProjectDefaultName, "c1", auth.EntitlementCanEdit)
	manage := issue475Key(api.ProjectDefaultName, "c1", auth.EntitlementCanManageSnapshots)
	view := issue475Key(api.ProjectDefaultName, "c1", auth.EntitlementCanView)
	pull := s.jsonBody(api.InstancePost{Migration: true, InstanceOnly: true})
	snapshotPull := s.jsonBody(api.InstanceSnapshotPost{Migration: true})

	recheck, _ := operationsRecheckAccessTask(s.d)

	// statusOf reads an operation's status under its lock, as its renders do.
	statusOf := func(op *operations.Operation) api.StatusCode {
		_, rendered, err := op.Render()
		s.Require().NoError(err)

		return rendered.StatusCode
	}

	// start sends an export through the real access handler and handler of its route and returns its operation.
	start := func(snapshot bool, cluster bool, query string, body []byte) *operations.Operation {
		endpoint := instanceCmd
		target := "/1.0/instances/c1"
		vars := map[string]string{"name": "c1"}
		if snapshot {
			endpoint = instanceSnapshotCmd
			target = "/1.0/instances/c1/snapshots/snap0"
			vars = map[string]string{"name": "c1", "snapshotName": "snap0"}
		}

		r := s.accessRequest(target+"?project=default"+query, io.NopCloser(bytes.NewReader(body)), cluster, "alice", vars)
		s.Require().Equal(response.EmptySyncResponse, endpoint.Post.AccessHandler(s.d, r))

		recorder := httptest.NewRecorder()
		s.Require().NoError(endpoint.Post.Handler(s.d, r).Render(recorder))
		result := api.ResponseRaw{}
		s.Require().NoError(json.Unmarshal(recorder.Body.Bytes(), &result))
		metadata, ok := result.Metadata.(map[string]any)
		s.Require().True(ok, recorder.Body.String())
		id, ok := metadata["id"].(string)
		s.Require().True(ok, recorder.Body.String())

		op, err := operations.OperationGetInternal(id)
		s.Require().NoError(err)
		s.Require().Equal(api.Running, statusOf(op))

		return op
	}

	// finish ends the export before the next one starts.
	finish := func(op *operations.Operation) {
		_, _ = op.Cancel()
		ctx, cancel := context.WithTimeout(context.Background(), 35*time.Second)
		defer cancel()
		_ = op.Wait(ctx)
	}

	cases := []struct {
		name      string
		snapshot  bool
		direct    bool
		query     string
		body      []byte
		grants    []string         // The grants when the export starts.
		recheck   []string         // The grants when the recheck runs.
		failures  map[string]error // The authorizer failures when the recheck runs.
		cancelled bool
	}{
		// A member's stateless copy export needs the copy's own source entitlement while it runs.
		{name: "instance-editor", body: pull, grants: []string{edit}, recheck: []string{edit}},
		{name: "snapshot-editor", snapshot: true, body: snapshotPull, grants: []string{edit}, recheck: []string{edit}},
		{name: "instance-edit-revoked", body: pull, grants: []string{edit, view}, recheck: []string{view}, cancelled: true},
		{name: "snapshot-edit-revoked", snapshot: true, body: snapshotPull, grants: []string{edit, view}, recheck: []string{view}, cancelled: true},

		// The fallback never replaces the operation's own entitlement.
		{name: "snapshot-manage-without-edit", snapshot: true, body: snapshotPull, grants: []string{manage, edit}, recheck: []string{manage}},

		// An export admitted on the operation's entitlement is marked by its shape too, and a failed fallback check cancels nothing.
		{name: "snapshot-manager-demoted-to-edit", snapshot: true, body: snapshotPull, grants: []string{manage, edit}, recheck: []string{edit}},
		{name: "snapshot-fallback-failure", snapshot: true, body: snapshotPull, grants: []string{edit}, failures: map[string]error{edit: api.StatusErrorf(http.StatusInternalServerError, "issue475 backend failure")}},

		// Every other export keeps the operation's own entitlement.
		{name: "instance-direct-editor-demoted", direct: true, body: pull, grants: []string{edit, view}, recheck: []string{view}, cancelled: true},
		{name: "snapshot-targeted-manager-demoted", snapshot: true, query: "&target=member2", body: snapshotPull, grants: []string{manage, edit}, recheck: []string{edit}, cancelled: true},
		{name: "instance-stopped-live-editor-demoted", body: s.jsonBody(api.InstancePost{Migration: true, Live: true}), grants: []string{edit, view}, recheck: []string{view}, cancelled: true},
		{name: "snapshot-live-manager-demoted", snapshot: true, body: s.jsonBody(api.InstanceSnapshotPost{Name: "c1", Migration: true, Live: true}), grants: []string{manage, edit}, recheck: []string{edit}, cancelled: true},
		{name: "instance-move-editor-demoted", body: s.jsonBody(api.InstancePost{Migration: true, Move: true}), grants: []string{edit, view}, recheck: []string{view}, cancelled: true},
	}

	for _, tc := range cases {
		s.Run(tc.name, func() {
			fake.reset(tc.grants, nil, nil)
			op := start(tc.snapshot, !tc.direct, tc.query, tc.body)
			defer finish(op)

			fake.reset(tc.recheck, tc.failures, nil)
			recheck(context.Background())

			status := statusOf(op)
			if tc.cancelled {
				s.Contains([]api.StatusCode{api.Cancelling, api.Cancelled}, status)
			} else {
				s.Equal(api.Running, status)
			}
		})
	}

	// Another viewer of the source can neither cancel nor view the export.
	for _, snapshot := range []bool{false, true} {
		name := "other-viewer-instance"
		body := pull
		if snapshot {
			name = "other-viewer-snapshot"
			body = snapshotPull
		}

		s.Run(name, func() {
			fake.reset([]string{edit}, nil, nil)
			op := start(snapshot, true, "", body)
			defer finish(op)

			fake.reset([]string{"bob|" + auth.ObjectInstance(api.ProjectDefaultName, "c1").String() + "|" + string(auth.EntitlementCanView)}, nil, nil)
			r := s.accessRequest("/1.0/operations/"+op.ID(), nil, false, "bob", nil)

			err := operationCheckCancelAccess(s.d.State(), r, op)
			s.True(api.StatusErrorCheck(err, http.StatusForbidden), "cancel: %v", err)

			err = operationCheckViewAccess(s.d.State(), r, op)
			s.True(api.StatusErrorCheck(err, http.StatusForbidden), "view: %v", err)
		})
	}
}
