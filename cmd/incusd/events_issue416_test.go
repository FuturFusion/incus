package main

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/auth"
	"github.com/lxc/incus/v7/internal/server/certificate"
	"github.com/lxc/incus/v7/internal/server/db"
	dbCluster "github.com/lxc/incus/v7/internal/server/db/cluster"
	"github.com/lxc/incus/v7/internal/server/db/operationtype"
	"github.com/lxc/incus/v7/internal/server/events"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/request"
	"github.com/lxc/incus/v7/internal/server/state"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/logger"
	"github.com/lxc/incus/v7/shared/tls"
	"github.com/lxc/incus/v7/shared/tls/tlstest"
)

// issue416FGA answers both permission calls from one grant list per user, as the OpenFGA driver answers from its tuples.
type issue416FGA struct {
	auth.Authorizer

	grants   map[string][]string
	failures map[string][]string
}

// issue416User returns the user a request acts for: the forwarded one for a cluster request.
func issue416User(r *http.Request) string {
	key := request.CtxUsername
	if r.Context().Value(request.CtxProtocol) == "cluster" {
		key = request.CtxForwardedUsername
	}

	user, ok := r.Context().Value(key).(string)
	if !ok {
		return ""
	}

	return user
}

// has reports whether the request's user holds the entitlement on the object.
func (a *issue416FGA) has(r *http.Request, object auth.Object, entitlement auth.Entitlement) bool {
	return slices.Contains(a.grants[issue416User(r)], object.String()+"|"+string(entitlement))
}

// CheckPermission fails a listed failure, allows a listed grant and denies everything else.
func (a *issue416FGA) CheckPermission(_ context.Context, r *http.Request, object auth.Object, entitlement auth.Entitlement) error {
	if slices.Contains(a.failures[issue416User(r)], object.String()+"|"+string(entitlement)) {
		return api.StatusErrorf(http.StatusInternalServerError, "Failed %s|%s", object, entitlement)
	}

	if a.has(r, object, entitlement) {
		return nil
	}

	return api.StatusErrorf(http.StatusForbidden, "Denied %s|%s", object, entitlement)
}

// GetPermissionChecker returns a checker over the listed grants.
func (a *issue416FGA) GetPermissionChecker(_ context.Context, r *http.Request, entitlement auth.Entitlement, _ auth.ObjectType) (auth.PermissionChecker, error) {
	return func(object auth.Object) bool {
		return a.has(r, object, entitlement)
	}, nil
}

// issue416Identity is the caller of a request.
type issue416Identity struct {
	user     string
	protocol string
}

// context returns the request context of the identity.
func (id issue416Identity) context(ctx context.Context) context.Context {
	ctx = context.WithValue(ctx, request.CtxUsername, id.user)
	return context.WithValue(ctx, request.CtxProtocol, id.protocol)
}

// request returns a request made by the identity.
func (id issue416Identity) request(method string, target string) *http.Request {
	r := httptest.NewRequest(method, target, nil)
	return r.WithContext(id.context(r.Context()))
}

// issue416Router returns a router that sends OIDC users to the fake driver and up to two restricted certificates, one per project list, to the TLS driver, with their identities.
func issue416Router(t *testing.T, fake *issue416FGA, restricted ...[]string) (*auth.Router, []issue416Identity) {
	t.Helper()

	certs := []*api.Certificate{}
	identities := []issue416Identity{}
	pairs := []*tls.CertInfo{tlstest.TestingKeyPair(t), tlstest.TestingAltKeyPair(t)}
	for i, projects := range restricted {
		certs = append(certs, &api.Certificate{
			CertificatePut: api.CertificatePut{Name: "issue416-" + strings.Join(projects, "-"), Type: api.CertificateTypeClient, Restricted: true, Projects: projects, Certificate: string(pairs[i].PublicKey())},
			Fingerprint:    pairs[i].Fingerprint(),
		})

		identities = append(identities, issue416Identity{user: pairs[i].Fingerprint(), protocol: api.AuthenticationMethodTLS})
	}

	cache := &certificate.Cache{}
	cache.SetCertificates(certs)

	router, err := auth.NewRouter(context.Background(), logger.Log, cache)
	require.NoError(t, err)
	require.NoError(t, router.Configure(map[string]string{"oidc": "issue416fga"}, map[string]auth.Authorizer{"issue416fga": fake}, false))

	return router, identities
}

// issue416Op starts a task operation in the given project, created by the given request, with its events sent to the server.
func issue416Op(t *testing.T, eventServer *events.Server, projectName string, opType operationtype.Type, creator *http.Request) *operations.Operation {
	t.Helper()

	op, err := operations.OperationCreate(nil, projectName, operations.OperationClassTask, opType, nil, nil, func(*operations.Operation) error { return nil }, nil, nil, creator)
	require.NoError(t, err)

	op.SetEventServer(eventServer)
	require.NoError(t, op.Start())

	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		require.NoError(t, op.Wait(ctx))
	})

	return op
}

// issue416Key identifies an event: the operation ID of an operation event, the message of a logging event.
func issue416Key(event api.Event) string {
	switch event.Type {
	case api.EventTypeOperation:
		op := api.Operation{}
		_ = json.Unmarshal(event.Metadata, &op)
		return op.ID
	case api.EventTypeLogging:
		entry := api.EventLogging{}
		_ = json.Unmarshal(event.Metadata, &entry)
		return entry.Message
	}

	return ""
}

// issue416Listener is one event subscription and the events it receives.
type issue416Listener struct {
	name   string
	id     issue416Identity
	query  string
	want   []string
	frames chan api.Event
}

// until returns the events received before the given key, and whether the key arrived within the timeout.
func (l *issue416Listener) until(key string, timeout time.Duration) ([]api.Event, bool) {
	seen := []api.Event{}
	deadline := time.After(timeout)
	for {
		select {
		case event, ok := <-l.frames:
			if !ok {
				return seen, false
			}

			if issue416Key(event) == key {
				return seen, true
			}

			seen = append(seen, event)
		case <-deadline:
			return seen, false
		}
	}
}

// TestIssue416ProjectlessOperationEvents checks that project-less operation events reach only listeners with event rights on the default project, and the requestor of the operation.
func TestIssue416ProjectlessOperationEvents(t *testing.T) {
	cluster, cleanup := db.NewTestCluster(t)
	t.Cleanup(cleanup)

	err := cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		for _, name := range []string{"p1", "p2"} {
			_, err := dbCluster.CreateProject(ctx, tx.Tx(), dbCluster.Project{Name: name})
			if err != nil {
				return err
			}
		}

		return nil
	})
	require.NoError(t, err)

	router, certs := issue416Router(t, &issue416FGA{grants: map[string][]string{
		"bob":   {"project:p1|can_view_events"},
		"carol": {"project:default|can_view_events"},
		"dave":  {"project:default|can_view_operations"},
		"erin":  {"project:p1|can_view_events", "project:default|can_view_events"},
		"frank": {"server:incus|can_view_privileged_events"},
		"gina":  {"project:p1|can_view_events"},
	}, failures: map[string][]string{
		"gina": {"project:default|can_view_events"},
	}}, []string{"p1"})

	eventServer := events.NewServer(false, false, nil)
	st := &state.State{Authorizer: router, Events: eventServer, DB: &db.DB{Cluster: cluster}, ShutdownCtx: context.Background()}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id := issue416Identity{user: r.Header.Get("X-Issue416-User"), protocol: r.Header.Get("X-Issue416-Protocol")}
		err := eventsSocket(st, r.WithContext(id.context(r.Context())), w)
		if err != nil {
			http.Error(w, err.Error(), http.StatusForbidden)
		}
	}))
	t.Cleanup(srv.Close)

	alice := issue416Identity{user: "alice", protocol: api.AuthenticationMethodOIDC}
	bob := issue416Identity{user: "bob", protocol: api.AuthenticationMethodOIDC}
	carol := issue416Identity{user: "carol", protocol: api.AuthenticationMethodOIDC}
	dave := issue416Identity{user: "dave", protocol: api.AuthenticationMethodOIDC}
	erin := issue416Identity{user: "erin", protocol: api.AuthenticationMethodOIDC}
	frank := issue416Identity{user: "frank", protocol: api.AuthenticationMethodOIDC}
	cert := certs[0]
	internal := issue416Identity{user: "issue416-member", protocol: "cluster"}

	projectless := []string{"task", "pull", "push", "rename", "rename-tls"}
	listeners := []*issue416Listener{
		{name: "alice-all", id: alice, query: "type=operation&all-projects=1"},
		{name: "bob-p1", id: bob, query: "type=operation&project=p1", want: []string{"rename", "p1"}},
		{name: "bob-all", id: bob, query: "type=operation&all-projects=1", want: []string{"rename", "p1"}},
		{name: "cert-p1", id: cert, query: "type=operation&project=p1", want: []string{"p1"}},
		{name: "cert-all", id: cert, query: "type=operation&all-projects=1", want: []string{"p1"}},
		{name: "carol-all", id: carol, query: "type=operation&all-projects=1", want: projectless},
		{name: "carol-default", id: carol, query: "type=operation&project=default", want: projectless},
		{name: "dave-all", id: dave, query: "type=operation&all-projects=1"},
		{name: "erin-p1", id: erin, query: "type=operation&project=p1", want: append(slices.Clone(projectless), "p1")},
		{name: "frank-all", id: frank, query: "type=operation,logging&all-projects=1", want: []string{"logging"}},
		{name: "internal-all", id: internal, query: "type=operation,logging&all-projects=1", want: append(slices.Clone(projectless), "p1", "logging")},
	}

	for _, l := range listeners {
		header := http.Header{}
		header.Set("X-Issue416-User", l.id.user)
		header.Set("X-Issue416-Protocol", l.id.protocol)
		conn, resp, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(srv.URL, "http")+"/1.0/events?"+l.query, header)
		if resp != nil && resp.Body != nil {
			_ = resp.Body.Close()
		}

		require.NoError(t, err, "Subscribe %s", l.name)
		t.Cleanup(func() { _ = conn.Close() })

		l.frames = make(chan api.Event, 1024)
		go func(conn *websocket.Conn, frames chan api.Event) {
			defer close(frames)

			for {
				event := api.Event{}
				err := conn.ReadJSON(&event)
				if err != nil {
					return
				}

				frames <- event
			}
		}(conn, l.frames)
	}

	// The upgrade returns before the listener is registered: resend a readiness marker until each listener has one.
	for _, l := range listeners {
		ready := false
		for range 50 {
			marker := issue416Op(t, eventServer, "", operationtype.ProjectRename, l.id.request(http.MethodPost, "/1.0/projects/p1"))
			_, ready = l.until(marker.ID(), 200*time.Millisecond)
			if ready {
				break
			}
		}

		require.True(t, ready, "Listener %s never became ready", l.name)
	}

	// Every candidate event is dispatched before its call returns.
	keys := map[string]string{}
	keys[issue416Op(t, eventServer, "", operationtype.ImagesUpdate, nil).ID()] = "task"
	for name, source := range map[string]events.EventSource{"pull": events.EventSourcePull, "push": events.EventSourcePush} {
		id := "issue416-injected-" + name
		metadata, err := json.Marshal(api.Operation{ID: id, Class: "task", Description: "Updating images", Status: "Running", StatusCode: api.Running})
		require.NoError(t, err)
		eventServer.Inject(api.Event{Type: api.EventTypeOperation, Timestamp: time.Now(), Metadata: metadata, Location: "issue416-other"}, source)
		keys[id] = name
	}

	keys[issue416Op(t, eventServer, "", operationtype.ProjectRename, bob.request(http.MethodPost, "/1.0/projects/p1")).ID()] = "rename"
	bobTLS := issue416Identity{user: "bob", protocol: api.AuthenticationMethodTLS}
	keys[issue416Op(t, eventServer, "", operationtype.ProjectRename, bobTLS.request(http.MethodPost, "/1.0/projects/p1")).ID()] = "rename-tls"
	keys[issue416Op(t, eventServer, "p1", operationtype.InstanceUpdate, nil).ID()] = "p1"
	require.NoError(t, eventServer.Send("", api.EventTypeLogging, api.EventLogging{Message: "issue416-logging", Level: "info"}))
	keys["issue416-logging"] = "logging"

	// A final marker per identity follows every candidate in each listener's ordered queue.
	finals := map[issue416Identity]string{}
	for _, l := range listeners {
		_, ok := finals[l.id]
		if !ok {
			finals[l.id] = issue416Op(t, eventServer, "", operationtype.ProjectRename, l.id.request(http.MethodPost, "/1.0/projects/p1")).ID()
		}
	}

	for _, l := range listeners {
		seen, ok := l.until(finals[l.id], 10*time.Second)
		require.True(t, ok, "Listener %s missed its final marker", l.name)

		got := []string{}
		for _, event := range seen {
			name, found := keys[issue416Key(event)]
			if found && !slices.Contains(got, name) {
				got = append(got, name)
			}
		}

		assert.ElementsMatch(t, l.want, got, "Listener %s", l.name)
	}

	// A failing check of the default project refuses a single-project subscription instead of silently withholding events.
	header := http.Header{}
	header.Set("X-Issue416-User", "gina")
	header.Set("X-Issue416-Protocol", api.AuthenticationMethodOIDC)
	conn, resp, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(srv.URL, "http")+"/1.0/events?type=operation&project=p1", header)
	if conn != nil {
		_ = conn.Close()
	}

	if assert.ErrorIs(t, err, websocket.ErrBadHandshake) && assert.NotNil(t, resp) {
		body, err := io.ReadAll(resp.Body)
		require.NoError(t, err)
		assert.Contains(t, string(body), "Failed project:default|can_view_events")
	}

	if resp != nil && resp.Body != nil {
		_ = resp.Body.Close()
	}
}
