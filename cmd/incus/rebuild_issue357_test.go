//go:build !windows

package main

import (
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/cliconfig"
)

// issue357Remote is a fake server holding "v1" in a given status, which records the state changes and rebuilds asked of it.
type issue357Remote struct {
	path       string
	status     api.StatusCode
	rebuildErr string

	mu         sync.Mutex
	requests   []string
	operations map[string]api.Operation
	websockets []*websocket.Conn
}

// issue357NewRemote starts the fake server; a non-empty rebuildErr makes the rebuild operation fail with it.
func issue357NewRemote(t *testing.T, status api.StatusCode, rebuildErr string) *issue357Remote {
	t.Helper()

	r := &issue357Remote{path: filepath.Join(t.TempDir(), "r.socket"), status: status, rebuildErr: rebuildErr, operations: map[string]api.Operation{}}

	reply := func(w http.ResponseWriter, code int, resp api.Response) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(code)
		_ = json.NewEncoder(w).Encode(resp)
	}

	syncReply := func(w http.ResponseWriter, metadata any) {
		data, _ := json.Marshal(metadata)
		reply(w, http.StatusOK, api.Response{Type: api.SyncResponse, Status: api.Success.String(), StatusCode: int(api.Success), Metadata: data})
	}

	// Every operation is returned already final, so waiting on it needs no event.
	opReply := func(w http.ResponseWriter, errText string) {
		r.mu.Lock()
		op := api.Operation{ID: fmt.Sprintf("op-%d", len(r.operations)+1), Class: api.OperationClassTask, Status: api.Success.String(), StatusCode: api.Success}
		if errText != "" {
			op.Status = api.Failure.String()
			op.StatusCode = api.Failure
			op.Err = errText
		}

		r.operations[op.ID] = op
		r.mu.Unlock()

		data, _ := json.Marshal(op)
		reply(w, http.StatusAccepted, api.Response{Type: api.AsyncResponse, Status: api.OperationCreated.String(), StatusCode: int(api.OperationCreated), Operation: "/1.0/operations/" + op.ID, Metadata: data})
	}

	record := func(request string) {
		r.mu.Lock()
		r.requests = append(r.requests, request)
		r.mu.Unlock()
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /1.0", func(w http.ResponseWriter, _ *http.Request) {
		server := api.Server{ServerUntrusted: api.ServerUntrusted{APIExtensions: []string{"instances_rebuild"}, Auth: "trusted", APIVersion: "1.0"}}
		server.Environment.Addresses = []string{"127.0.0.1:8443"}
		syncReply(w, server)
	})

	mux.HandleFunc("GET /1.0/events", func(w http.ResponseWriter, req *http.Request) {
		upgrader := websocket.Upgrader{HandshakeTimeout: 10 * time.Second, CheckOrigin: func(*http.Request) bool { return true }}
		conn, err := upgrader.Upgrade(w, req, nil)
		if err != nil {
			return
		}

		r.mu.Lock()
		r.websockets = append(r.websockets, conn)
		r.mu.Unlock()
	})

	mux.HandleFunc("GET /1.0/instances/{name}", func(w http.ResponseWriter, req *http.Request) {
		syncReply(w, api.Instance{Name: req.PathValue("name"), Type: "container", Status: r.status.String(), StatusCode: r.status, InstancePut: api.InstancePut{Config: map[string]string{}, Devices: map[string]map[string]string{}}})
	})

	mux.HandleFunc("PUT /1.0/instances/{name}/state", func(w http.ResponseWriter, req *http.Request) {
		state := api.InstanceStatePut{}
		_ = json.NewDecoder(req.Body).Decode(&state)
		record(fmt.Sprintf("%s force=%v", state.Action, state.Force))
		opReply(w, "")
	})

	mux.HandleFunc("POST /1.0/instances/{name}/rebuild", func(w http.ResponseWriter, req *http.Request) {
		rebuild := api.InstanceRebuildPost{}
		_ = json.NewDecoder(req.Body).Decode(&rebuild)
		record("rebuild " + rebuild.Source.Type)
		opReply(w, r.rebuildErr)
	})

	for _, pattern := range []string{"GET /1.0/operations/{id}", "GET /1.0/operations/{id}/wait"} {
		mux.HandleFunc(pattern, func(w http.ResponseWriter, req *http.Request) {
			r.mu.Lock()
			op, ok := r.operations[req.PathValue("id")]
			r.mu.Unlock()

			if !ok {
				reply(w, http.StatusNotFound, api.Response{Type: api.ErrorResponse, Code: http.StatusNotFound, Error: "Operation not found"})
				return
			}

			syncReply(w, op)
		})
	}

	listener, err := net.Listen("unix", r.path)
	require.NoError(t, err)

	srv := httptest.NewUnstartedServer(mux)
	_ = srv.Listener.Close()
	srv.Listener = listener
	srv.Config.ReadTimeout = 10 * time.Second
	srv.Config.WriteTimeout = 10 * time.Second
	srv.Start()
	t.Cleanup(func() {
		srv.Close()
		r.mu.Lock()
		for _, conn := range r.websockets {
			_ = conn.Close()
		}

		r.mu.Unlock()
	})

	return r
}

// recorded returns the state changes and rebuilds asked of the server so far.
func (r *issue357Remote) recorded() []string {
	r.mu.Lock()
	defer r.mu.Unlock()

	return append([]string{}, r.requests...)
}

// TestIssue357RebuildForce checks that a forced rebuild stops and restarts every active instance, and only those.
func TestIssue357RebuildForce(t *testing.T) {
	cycle := []string{"stop force=true", "rebuild none", "start force=false"}

	for _, tc := range []struct {
		name       string
		status     api.StatusCode
		force      bool
		rebuildErr string
		want       []string
	}{
		{name: "running", status: api.Running, force: true, want: cycle},
		{name: "ready", status: api.Ready, force: true, want: cycle},
		{name: "frozen", status: api.Frozen, force: true, want: cycle},
		{name: "stopped", status: api.Stopped, force: true, want: []string{"rebuild none"}},
		{name: "error", status: api.Error, force: true, want: []string{"rebuild none"}},
		{name: "ready-without-force", status: api.Ready, want: []string{"rebuild none"}},
		{name: "ready-failed-rebuild", status: api.Ready, force: true, rebuildErr: "issue357 rebuild failed", want: []string{"stop force=true", "rebuild none"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			remote := issue357NewRemote(t, tc.status, tc.rebuildErr)
			remotes := map[string]cliconfig.Remote{"r": {Addrs: []string{"unix://" + remote.path}, Protocol: "incus"}}

			c := cmdRebuild{global: &cmdGlobal{conf: &cliconfig.Config{DefaultRemote: "r", ConfigDir: t.TempDir(), Remotes: remotes}, flagQuiet: true}}
			cmd := c.command()
			require.NoError(t, cmd.Flags().Set("empty", "true"))
			if tc.force {
				require.NoError(t, cmd.Flags().Set("force", "true"))
			}

			done := make(chan error, 1)
			go func() {
				done <- c.run(cmd, []string{"r:v1"})
			}()

			select {
			case err := <-done:
				if tc.rebuildErr != "" {
					require.ErrorContains(t, err, tc.rebuildErr)
				} else {
					require.NoError(t, err)
				}

			case <-time.After(30 * time.Second):
				require.FailNow(t, "Timed out waiting for the rebuild")
			}

			assert.Equal(t, tc.want, remote.recorded())
		})
	}
}
