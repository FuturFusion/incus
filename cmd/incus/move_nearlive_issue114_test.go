//go:build !windows

package main

import (
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/require"

	incus "github.com/lxc/incus/v7/client"
	"github.com/lxc/incus/v7/shared/api"
)

// issue114Remote is a fake server whose stop, or failed start, deletes an ephemeral instance as a real server's stop hook does.
type issue114Remote struct {
	path string

	mu           sync.Mutex
	instances    map[string]*api.Instance
	calls        []string
	creates      int
	operations   int
	websockets   []*websocket.Conn
	failPut      map[bool]bool
	failAfterPut map[bool]bool
	failStop     bool
	failStart    bool
	failCreates  int
	version      int
}

// newIssue114Remote starts the fake server on a unix socket.
func newIssue114Remote(t *testing.T, dir string, name string) *issue114Remote {
	t.Helper()

	r := &issue114Remote{path: filepath.Join(dir, name+".socket"), instances: map[string]*api.Instance{}, failPut: map[bool]bool{}, failAfterPut: map[bool]bool{}}

	reply := func(w http.ResponseWriter, code int, resp api.Response) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(code)
		_ = json.NewEncoder(w).Encode(resp)
	}

	syncReply := func(w http.ResponseWriter, metadata any) {
		data, _ := json.Marshal(metadata)
		reply(w, http.StatusOK, api.Response{Type: api.SyncResponse, Status: api.Success.String(), StatusCode: int(api.Success), Metadata: data})
	}

	errReply := func(w http.ResponseWriter, code int, message string) {
		reply(w, code, api.Response{Type: api.ErrorResponse, Code: code, Error: message})
	}

	// The ETag changes with every update and state change, as the server's covers the instance's config.
	etag := func() string {
		return fmt.Sprintf("\"v%d\"", r.version)
	}

	doneOp := func(id string) api.Operation {
		return api.Operation{ID: id, Class: api.OperationClassTask, Status: api.Success.String(), StatusCode: api.Success}
	}

	// Every operation is returned already completed, so waiting on it needs no event.
	opReply := func(w http.ResponseWriter) {
		r.operations++
		data, _ := json.Marshal(doneOp(fmt.Sprintf("%s-op-%d", name, r.operations)))
		reply(w, http.StatusAccepted, api.Response{Type: api.AsyncResponse, Status: api.OperationCreated.String(), StatusCode: int(api.OperationCreated), Operation: fmt.Sprintf("/1.0/operations/%s-op-%d", name, r.operations), Metadata: data})
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /1.0", func(w http.ResponseWriter, _ *http.Request) {
		server := api.Server{ServerUntrusted: api.ServerUntrusted{APIExtensions: []string{"container_backup", "container_push", "container_push_target", "container_incremental_copy"}, Auth: "trusted", APIVersion: "1.0"}}
		server.Environment.ServerName = name
		server.Environment.Addresses = []string{"127.0.0.1:8443"}
		syncReply(w, server)
	})

	mux.HandleFunc("GET /1.0/events", func(w http.ResponseWriter, req *http.Request) {
		upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
		conn, err := upgrader.Upgrade(w, req, nil)
		if err != nil {
			return
		}

		r.mu.Lock()
		r.websockets = append(r.websockets, conn)
		r.mu.Unlock()
	})

	mux.HandleFunc("GET /1.0/instances/{name}", func(w http.ResponseWriter, req *http.Request) {
		r.mu.Lock()
		defer r.mu.Unlock()

		inst := r.instances[req.PathValue("name")]
		if inst == nil {
			errReply(w, http.StatusNotFound, "Instance not found")
			return
		}

		w.Header().Set("ETag", etag())
		syncReply(w, inst)
	})

	mux.HandleFunc("PUT /1.0/instances/{name}", func(w http.ResponseWriter, req *http.Request) {
		r.mu.Lock()
		defer r.mu.Unlock()

		put := api.InstancePut{}
		_ = json.NewDecoder(req.Body).Decode(&put)
		r.calls = append(r.calls, fmt.Sprintf("put ephemeral=%t", put.Ephemeral))

		inst := r.instances[req.PathValue("name")]
		if inst == nil || r.failPut[put.Ephemeral] {
			errReply(w, http.StatusInternalServerError, "Injected update failure")
			return
		}

		// Unlike the server, refuse a missing ETag too: the helpers must always send the one of their latest read.
		if req.Header.Get("If-Match") != etag() {
			errReply(w, http.StatusPreconditionFailed, "ETag doesn't match")
			return
		}

		inst.Ephemeral = put.Ephemeral
		r.version++
		if r.failAfterPut[put.Ephemeral] {
			errReply(w, http.StatusInternalServerError, "Injected update failure after applying it")
			return
		}

		opReply(w)
	})

	mux.HandleFunc("PUT /1.0/instances/{name}/state", func(w http.ResponseWriter, req *http.Request) {
		r.mu.Lock()
		defer r.mu.Unlock()

		put := api.InstanceStatePut{}
		_ = json.NewDecoder(req.Body).Decode(&put)
		instName := req.PathValue("name")
		inst := r.instances[instName]

		if put.Force {
			r.calls = append(r.calls, "state "+put.Action+" force")
		} else {
			r.calls = append(r.calls, "state "+put.Action)
		}

		if inst == nil {
			errReply(w, http.StatusNotFound, "Instance not found")
			return
		}

		switch {
		case put.Action == "stop" && r.failStop && !put.Force:
			errReply(w, http.StatusInternalServerError, "Injected shutdown failure")
			return
		case put.Action == "stop":
			inst.StatusCode = api.Stopped
		case r.failStart:
			inst.StatusCode = api.Stopped
		default:
			inst.StatusCode = api.Running
		}

		inst.Status = inst.StatusCode.String()
		r.version++
		if inst.Ephemeral && inst.StatusCode == api.Stopped {
			delete(r.instances, instName)
		}

		if put.Action == "start" && r.failStart {
			errReply(w, http.StatusInternalServerError, "Injected start failure")
			return
		}

		opReply(w)
	})

	mux.HandleFunc("POST /1.0/instances/{name}", func(w http.ResponseWriter, req *http.Request) {
		r.mu.Lock()
		defer r.mu.Unlock()

		if r.instances[req.PathValue("name")] == nil {
			errReply(w, http.StatusNotFound, "Instance not found")
			return
		}

		opReply(w)
	})

	mux.HandleFunc("POST /1.0/instances", func(w http.ResponseWriter, req *http.Request) {
		r.mu.Lock()
		defer r.mu.Unlock()

		post := api.InstancesPost{}
		_ = json.NewDecoder(req.Body).Decode(&post)
		r.creates++
		if r.creates == r.failCreates {
			errReply(w, http.StatusInternalServerError, "Injected transfer failure")
			return
		}

		if r.instances[post.Name] == nil {
			r.instances[post.Name] = &api.Instance{Name: post.Name, Type: "container", Status: api.Stopped.String(), StatusCode: api.Stopped, InstancePut: api.InstancePut{Ephemeral: post.Ephemeral, Config: map[string]string{}, Devices: map[string]map[string]string{}}}
		}

		opReply(w)
	})

	mux.HandleFunc("DELETE /1.0/instances/{name}", func(w http.ResponseWriter, req *http.Request) {
		r.mu.Lock()
		defer r.mu.Unlock()

		delete(r.instances, req.PathValue("name"))
		opReply(w)
	})

	for _, pattern := range []string{"POST /1.0/instances/{name}/snapshots", "DELETE /1.0/instances/{name}/snapshots/{snap}"} {
		mux.HandleFunc(pattern, func(w http.ResponseWriter, _ *http.Request) {
			r.mu.Lock()
			defer r.mu.Unlock()

			opReply(w)
		})
	}

	for _, pattern := range []string{"GET /1.0/operations/{id}", "GET /1.0/operations/{id}/wait"} {
		mux.HandleFunc(pattern, func(w http.ResponseWriter, req *http.Request) { syncReply(w, doneOp(req.PathValue("id"))) })
	}

	listener, err := net.Listen("unix", r.path)
	require.NoError(t, err)

	srv := httptest.NewUnstartedServer(mux)
	_ = srv.Listener.Close()
	srv.Listener = listener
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

// instance returns a copy of the named instance, nil if it doesn't exist.
func (r *issue114Remote) instance(name string) *api.Instance {
	r.mu.Lock()
	defer r.mu.Unlock()

	inst := r.instances[name]
	if inst == nil {
		return nil
	}

	copied := *inst

	return &copied
}

// recorded returns the flag updates and state changes asked of the server.
func (r *issue114Remote) recorded() []string {
	r.mu.Lock()
	defer r.mu.Unlock()

	return slices.Clone(r.calls)
}

// TestIssue114NearLiveMoveKeepsEphemeralSource checks that the stops and starts of a near-live move never delete an ephemeral instance.
func TestIssue114NearLiveMoveKeepsEphemeralSource(t *testing.T) {
	clearFlag := "put ephemeral=false"
	restoreFlag := "put ephemeral=true"

	rows := []struct {
		name       string
		persistent bool
		setup      func(src *issue114Remote, dst *issue114Remote)
		wantErr    string
		wantStderr string
		wantSrc    []string
		wantDst    []string
		srcStatus  api.StatusCode
		srcFlag    bool
		dstExists  bool
	}{
		{name: "success", wantSrc: []string{clearFlag, "state stop", restoreFlag}, wantDst: []string{clearFlag, "state start", restoreFlag}, srcStatus: api.Stopped, srcFlag: true, dstExists: true},
		{name: "forced-stop", setup: func(src *issue114Remote, _ *issue114Remote) { src.failStop = true }, wantSrc: []string{clearFlag, "state stop", "state stop force", restoreFlag}, wantDst: []string{clearFlag, "state start", restoreFlag}, srcStatus: api.Stopped, srcFlag: true, dstExists: true},
		{name: "final-transfer-failure", setup: func(_ *issue114Remote, dst *issue114Remote) { dst.failCreates = 3 }, wantErr: "Injected transfer failure", wantSrc: []string{clearFlag, "state stop", restoreFlag, clearFlag, "state start", restoreFlag}, srcStatus: api.Running, srcFlag: true},
		{name: "target-start-failure", setup: func(_ *issue114Remote, dst *issue114Remote) { dst.failStart = true }, wantErr: "Injected start failure", wantSrc: []string{clearFlag, "state stop", restoreFlag}, wantDst: []string{clearFlag, "state start", restoreFlag}, srcStatus: api.Stopped, srcFlag: true, dstExists: true},
		{name: "clear-failure", setup: func(src *issue114Remote, _ *issue114Remote) { src.failPut[false] = true }, wantErr: "Injected update failure", wantSrc: []string{clearFlag}, srcStatus: api.Running, srcFlag: true},
		{name: "clear-applied-failure", setup: func(src *issue114Remote, _ *issue114Remote) { src.failAfterPut[false] = true }, wantErr: "Injected update failure after applying it", wantSrc: []string{clearFlag, restoreFlag}, srcStatus: api.Running, srcFlag: true},
		{name: "restore-failure", setup: func(src *issue114Remote, _ *issue114Remote) { src.failPut[true] = true }, wantStderr: "restore the ephemeral flag", wantSrc: []string{clearFlag, "state stop", restoreFlag}, wantDst: []string{clearFlag, "state start", restoreFlag}, srcStatus: api.Stopped, dstExists: true},
		{name: "persistent", persistent: true, wantSrc: []string{"state stop"}, wantDst: []string{"state start"}, srcStatus: api.Stopped, dstExists: true},
	}

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			dir := t.TempDir()
			src := newIssue114Remote(t, dir, "src")
			dst := newIssue114Remote(t, dir, "dst")
			src.instances["c1"] = &api.Instance{Name: "c1", Type: "container", Status: api.Running.String(), StatusCode: api.Running, InstancePut: api.InstancePut{Ephemeral: !row.persistent, Config: map[string]string{}, Devices: map[string]map[string]string{}}}
			if row.setup != nil {
				row.setup(src, dst)
			}

			srcServer, err := incus.ConnectIncusUnix(src.path, nil)
			require.NoError(t, err)

			dstServer, err := incus.ConnectIncusUnix(dst.path, nil)
			require.NoError(t, err)

			entry, _, err := srcServer.GetInstance("c1")
			require.NoError(t, err)

			c := &cmdCopy{global: &cmdGlobal{flagQuiet: true}}

			var moveErr error
			stderr := bug109Stderr(t, func() {
				moveErr = c.nearLiveMoveInstance(srcServer, dstServer, "c1", "c1", entry, &incus.InstanceCopyArgs{Name: "c1", Mode: "pull"})
			})

			if row.wantErr == "" {
				require.NoError(t, moveErr)
			} else {
				require.ErrorContains(t, moveErr, row.wantErr)
			}

			if row.wantStderr != "" {
				require.Contains(t, stderr, row.wantStderr)
			} else {
				require.False(t, strings.Contains(stderr, "ephemeral"), stderr)
			}

			// The source is kept, with its ephemeral flag as before unless restoring it failed.
			source := src.instance("c1")
			require.NotNil(t, source, "The move deleted the source instance")
			require.Equal(t, row.srcStatus, source.StatusCode)
			require.Equal(t, row.srcFlag, source.Ephemeral)
			require.Equal(t, row.wantSrc, src.recorded())

			target := dst.instance("c1")
			require.Equal(t, row.dstExists, target != nil)
			if target != nil {
				require.Equal(t, !row.persistent, target.Ephemeral)
			}

			require.Equal(t, row.wantDst, dst.recorded())
		})
	}
}
