package main

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/db"
	dbCluster "github.com/lxc/incus/v7/internal/server/db/cluster"
	"github.com/lxc/incus/v7/internal/server/endpoints"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/instance/operationlock"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/state"
	"github.com/lxc/incus/v7/shared/api"
	localtls "github.com/lxc/incus/v7/shared/tls"
	"github.com/lxc/incus/v7/shared/tls/tlstest"
)

// issue114PartBLocal records whether each stop and start of the instance ran as a step of a move.
type issue114PartBLocal struct {
	instance.Instance

	shutdownErr error
	calls       []string
}

// Name returns the instance name.
func (i *issue114PartBLocal) Name() string { return "partb1" }

// Project returns the instance project.
func (i *issue114PartBLocal) Project() api.Project { return api.Project{Name: api.ProjectDefaultName} }

// ID returns no database ID, which skips the forced stop warnings.
func (i *issue114PartBLocal) ID() int { return 0 }

// ExpandedConfig returns no config, so the default shutdown timeout applies.
func (i *issue114PartBLocal) ExpandedConfig() map[string]string { return map[string]string{} }

// CanMigrate returns the stop action, so a restore starts it statelessly.
func (i *issue114PartBLocal) CanMigrate() string { return "stop" }

// VolatileSet accepts the power state written after an evacuation stop.
func (i *issue114PartBLocal) VolatileSet(_ map[string]string) error { return nil }

// record notes the call and whether it was marked as a step of a move.
func (i *issue114PartBLocal) record(call string) {
	i.calls = append(i.calls, fmt.Sprintf("%s=%t", call, operationlock.IsMigrationStop(api.ProjectDefaultName, "partb1")))
}

// Shutdown records the call and fails if set to.
func (i *issue114PartBLocal) Shutdown(_ time.Duration) error {
	i.record("shutdown")
	return i.shutdownErr
}

// Stop records the call.
func (i *issue114PartBLocal) Stop(stateful bool) error {
	i.record(fmt.Sprintf("stop(%t)", stateful))
	return nil
}

// Start records the call.
func (i *issue114PartBLocal) Start(stateful bool) error {
	i.record(fmt.Sprintf("start(%t)", stateful))
	return nil
}

// TestIssue114PartBLocalStepsMarked checks that the evacuation stops and the restore start of a local instance keep it if ephemeral.
func TestIssue114PartBLocalStepsMarked(t *testing.T) {
	for _, tt := range []struct {
		name        string
		shutdownErr error
		run         func(inst instance.Instance) error
		want        []string
	}{
		{name: "force-stop", run: func(inst instance.Instance) error { return evacuateStopInstance(nil, inst, "force-stop") }, want: []string{"stop(false)=true"}},
		{name: "stateful-stop", run: func(inst instance.Instance) error { return evacuateStopInstance(nil, inst, "stateful-stop") }, want: []string{"stop(true)=true"}},
		{name: "stop", run: func(inst instance.Instance) error { return evacuateStopInstance(nil, inst, "stop") }, want: []string{"shutdown=true"}},
		{name: "no-target-fallback", shutdownErr: errors.New("Injected shutdown timeout"), run: func(inst instance.Instance) error { return evacuateStopInstance(nil, inst, "") }, want: []string{"shutdown=true", "stop(false)=true"}},
		{name: "restore-start", run: func(inst instance.Instance) error { return restoreStartInstance(inst, &operations.Operation{}) }, want: []string{"start(false)=true"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			inst := &issue114PartBLocal{shutdownErr: tt.shutdownErr}

			err := tt.run(inst)
			require.NoError(t, err)
			assert.Equal(t, tt.want, inst.calls)
			assert.False(t, operationlock.IsMigrationStop(api.ProjectDefaultName, "partb1"), "marker left after the call")
		})
	}
}

// issue114PartBRemote is the instance on the member it was evacuated to; a stop deletes it while ephemeral, as the stop hook does.
type issue114PartBRemote struct {
	mu sync.Mutex

	ephemeral bool
	version   int
	running   bool
	deleted   bool
	clearErr  string
	stopErr   string
	ops       map[string]string
	calls     []string
}

// reply answers with an operation that already ended, failed if opErr is set.
func (m *issue114PartBRemote) reply(w http.ResponseWriter, opErr string) {
	id := strconv.Itoa(len(m.ops))
	m.ops[id] = opErr
	restoreTestReply(w, http.StatusAccepted, api.ResponseRaw{Type: api.AsyncResponse, Status: api.OperationCreated.String(), StatusCode: int(api.OperationCreated), Operation: "/1.0/operations/" + id, Metadata: restoreTestOperation(id, opErr)})
}

// fail answers with an error.
func (m *issue114PartBRemote) fail(w http.ResponseWriter, code int, msg string) {
	restoreTestReply(w, code, api.ResponseRaw{Type: api.ErrorResponse, Error: msg, Code: code})
}

// serve starts the TLS API of the member holding the instance.
func (m *issue114PartBRemote) serve(cert *localtls.CertInfo) *httptest.Server {
	m.ops = map[string]string{}
	upgrader := websocket.Upgrader{}
	mux := http.NewServeMux()

	mux.HandleFunc("/1.0/events", func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}

		defer conn.Close()
		for {
			_, _, err := conn.ReadMessage()
			if err != nil {
				return
			}
		}
	})

	mux.HandleFunc("/1.0/instances/c1", func(w http.ResponseWriter, r *http.Request) {
		m.mu.Lock()
		defer m.mu.Unlock()

		if m.deleted {
			m.fail(w, http.StatusNotFound, "Instance not found")
			return
		}

		switch r.Method {
		case http.MethodGet:
			inst := api.Instance{Name: "c1", Status: api.Stopped.String(), StatusCode: api.Stopped, Location: "B"}
			if m.running {
				inst.Status = api.Running.String()
				inst.StatusCode = api.Running
			}

			inst.Ephemeral = m.ephemeral
			inst.Config = map[string]string{"volatile.evacuate.origin": "A", restoreTestPower: instance.PowerStateRunning}
			w.Header().Set("ETag", strconv.Itoa(m.version))
			restoreTestReply(w, http.StatusOK, api.ResponseRaw{Type: api.SyncResponse, Status: api.Success.String(), StatusCode: int(api.Success), Metadata: inst})
		case http.MethodPut:
			put := api.InstancePut{}
			_ = json.NewDecoder(r.Body).Decode(&put)
			if r.Header.Get("If-Match") != strconv.Itoa(m.version) {
				m.calls = append(m.calls, "update with a stale ETag")
				m.fail(w, http.StatusPreconditionFailed, "ETag doesn't match")
				return
			}

			if !put.Ephemeral && m.clearErr != "" {
				m.calls = append(m.calls, "update ephemeral=false refused")
				m.reply(w, m.clearErr)
				return
			}

			m.calls = append(m.calls, fmt.Sprintf("update ephemeral=%t", put.Ephemeral))
			m.ephemeral = put.Ephemeral
			m.version++
			m.reply(w, "")
		default:
			m.calls = append(m.calls, "migrate")
			m.reply(w, "")
		}
	})

	mux.HandleFunc("/1.0/instances/c1/state", func(w http.ResponseWriter, r *http.Request) {
		m.mu.Lock()
		defer m.mu.Unlock()

		req := api.InstanceStatePut{}
		_ = json.NewDecoder(r.Body).Decode(&req)
		m.calls = append(m.calls, fmt.Sprintf("stop force=%t ephemeral=%t", req.Force, m.ephemeral))
		if !req.Force && m.stopErr != "" {
			m.reply(w, m.stopErr)
			return
		}

		m.running = false
		m.deleted = m.ephemeral
		m.reply(w, "")
	})

	getOperation := func(w http.ResponseWriter, r *http.Request) {
		m.mu.Lock()
		defer m.mu.Unlock()

		id := r.PathValue("id")
		restoreTestReply(w, http.StatusOK, api.ResponseRaw{Type: api.SyncResponse, Status: api.Success.String(), StatusCode: int(api.Success), Metadata: restoreTestOperation(id, m.ops[id])})
	}

	mux.HandleFunc("/1.0/operations/{id}", getOperation)
	mux.HandleFunc("/1.0/operations/{id}/wait", getOperation)

	server := httptest.NewUnstartedServer(mux)
	server.TLS = &tls.Config{Certificates: []tls.Certificate{cert.KeyPair()}}
	server.StartTLS()

	return server
}

// issue114PartBRestored is the instance after its return, recording whether its start ran as a step of the restore.
type issue114PartBRestored struct {
	*restoreTestInstance

	marked *[]bool
}

// Start records whether the start was marked and starts the instance.
func (i *issue114PartBRestored) Start(stateful bool) error {
	*i.marked = append(*i.marked, operationlock.IsMigrationStop(api.ProjectDefaultName, "c1"))

	return i.restoreTestInstance.Start(stateful)
}

// TestIssue114PartBRestoreKeepsEphemeral checks that a restore keeps an ephemeral instance through its stop on the member holding it and its start after the return.
func TestIssue114PartBRestoreKeepsEphemeral(t *testing.T) {
	for _, tt := range []struct {
		name      string
		ephemeral bool
		clearErr  string
		stopErr   string

		wantErr   string
		wantCalls []string
		wantStart bool
	}{
		{name: "graceful", ephemeral: true, wantCalls: []string{"update ephemeral=false", "stop force=false ephemeral=false", "update ephemeral=true", "migrate"}, wantStart: true},
		{name: "forced", ephemeral: true, stopErr: "Injected shutdown timeout", wantCalls: []string{"update ephemeral=false", "stop force=false ephemeral=false", "stop force=true ephemeral=false", "update ephemeral=true", "migrate"}, wantStart: true},
		{name: "clear-refused", ephemeral: true, clearErr: "Injected storage failure", wantErr: "Injected storage failure", wantCalls: []string{"update ephemeral=false refused"}},
		{name: "persistent", wantCalls: []string{"stop force=false ephemeral=false", "migrate"}, wantStart: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			s, cleanup := state.NewTestState(t)
			defer cleanup()

			cert := tlstest.TestingKeyPair(t)
			s.Endpoints = &endpoints.Endpoints{}
			s.Endpoints.NetworkUpdateCert(cert)
			s.ServerCert = func() *localtls.CertInfo { return cert }

			remote := &issue114PartBRemote{ephemeral: tt.ephemeral, running: true, clearErr: tt.clearErr, stopErr: tt.stopErr}
			server := remote.serve(cert)
			defer server.Close()

			err := s.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
				_, err := tx.CreateNode("B", server.Listener.Addr().String())
				if err != nil {
					return err
				}

				_, err = dbCluster.CreateInstance(ctx, tx.Tx(), dbCluster.Instance{Project: api.ProjectDefaultName, Name: "c1", Node: "none", Type: instancetype.Container, Architecture: 1, CreationDate: time.Now(), Ephemeral: tt.ephemeral})

				return err
			})
			require.NoError(t, err)

			record := &restoreTestRecord{config: map[string]string{"volatile.evacuate.origin": "A"}}
			var marked []bool

			load := instance.Load
			instance.Load = func(_ *state.State, _ db.InstanceArgs, _ api.Project) (instance.Instance, error) {
				return &issue114PartBRestored{restoreTestInstance: &restoreTestInstance{record: record, location: "A", migration: "migrate", config: map[string]string{"volatile.evacuate.origin": "A"}}, marked: &marked}, nil
			}

			defer func() { instance.Load = load }()

			inst := &restoreTestInstance{record: record, location: "B", migration: "migrate", config: map[string]string{"volatile.evacuate.origin": "A"}}
			err = restoreClusterMemberFunc(inst, &operations.Operation{}, "A", nil, s)
			if tt.wantErr != "" {
				assert.ErrorContains(t, err, tt.wantErr)
			} else {
				assert.NoError(t, err)
			}

			remote.mu.Lock()
			defer remote.mu.Unlock()

			assert.Equal(t, tt.wantCalls, remote.calls, "requests to the member holding the instance")
			assert.False(t, remote.deleted, "instance deleted on the member holding it")
			assert.Equal(t, tt.ephemeral, remote.ephemeral, "ephemeral flag after the restore")
			if tt.wantStart {
				assert.Equal(t, []bool{true}, marked, "start after the return marked")
			} else {
				assert.Empty(t, marked, "starts")
			}

			assert.False(t, operationlock.IsMigrationStop(api.ProjectDefaultName, "c1"), "marker left after the restore")
		})
	}
}
