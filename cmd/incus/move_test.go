//go:build !windows

package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"

	incus "github.com/lxc/incus/v7/client"
	u "github.com/lxc/incus/v7/cmd/incus/usage"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/cliconfig"
)

const backupMoveTimeout = 10 * time.Second

// backupMoveRemote is a fake server on a unix socket that completes operations at once and records the changes asked of it.
type backupMoveRemote struct {
	path     string
	instance api.Instance

	mu            sync.Mutex
	backups       []string
	listFails     bool
	listings      int
	mutations     []string
	operations    int
	onCreate      func()
	websockets    []*websocket.Conn
	extensions    []string
	volumeBackups map[string][]string
	volumeFails   bool
	volumeQueries []string
}

// newBackupMoveRemote starts a fake server holding the given instance under any name.
func newBackupMoveRemote(t *testing.T, dir string, name string, instance api.Instance) *backupMoveRemote {
	t.Helper()

	r := &backupMoveRemote{path: filepath.Join(dir, name+".socket"), instance: instance}
	r.extensions = []string{"container_backup", "container_push", "container_push_target", "container_incremental_copy", "dependent", "custom_volume_backup"}

	reply := func(w http.ResponseWriter, code int, resp api.Response) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(code)
		_ = json.NewEncoder(w).Encode(resp)
	}

	syncReply := func(w http.ResponseWriter, metadata any) {
		data, _ := json.Marshal(metadata)
		reply(w, http.StatusOK, api.Response{Type: api.SyncResponse, Status: api.Success.String(), StatusCode: int(api.Success), Metadata: data})
	}

	doneOp := func(id string) api.Operation {
		return api.Operation{ID: id, Class: api.OperationClassTask, Status: api.Success.String(), StatusCode: api.Success}
	}

	// Every operation is returned already completed, so waiting on it needs no event.
	opReply := func(w http.ResponseWriter) {
		r.mu.Lock()
		r.operations++
		id := fmt.Sprintf("%s-op-%d", name, r.operations)
		r.mu.Unlock()

		data, _ := json.Marshal(doneOp(id))
		reply(w, http.StatusAccepted, api.Response{Type: api.AsyncResponse, Status: api.OperationCreated.String(), StatusCode: int(api.OperationCreated), Operation: "/1.0/operations/" + id, Metadata: data})
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /1.0", func(w http.ResponseWriter, _ *http.Request) {
		r.mu.Lock()
		extensions := r.extensions
		r.mu.Unlock()

		server := api.Server{ServerUntrusted: api.ServerUntrusted{APIExtensions: extensions, Auth: "trusted", APIVersion: "1.0"}}
		server.Environment.ServerName = name
		server.Environment.Addresses = []string{"127.0.0.1:8443"}
		server.Environment.ServerClustered = r.instance.Location != ""
		syncReply(w, server)
	})

	mux.HandleFunc("GET /1.0/events", func(w http.ResponseWriter, req *http.Request) {
		upgrader := websocket.Upgrader{HandshakeTimeout: backupMoveTimeout, CheckOrigin: func(*http.Request) bool { return true }}
		conn, err := upgrader.Upgrade(w, req, nil)
		if err != nil {
			return
		}

		r.mu.Lock()
		r.websockets = append(r.websockets, conn)
		r.mu.Unlock()
	})

	mux.HandleFunc("GET /1.0/instances/{name}", func(w http.ResponseWriter, req *http.Request) {
		inst := r.instance
		inst.Name = req.PathValue("name")
		syncReply(w, inst)
	})

	mux.HandleFunc("GET /1.0/instances/{name}/backups", func(w http.ResponseWriter, req *http.Request) {
		r.mu.Lock()
		r.listings++
		fails := r.listFails
		urls := []string{}
		for _, backup := range r.backups {
			urls = append(urls, "/1.0/instances/"+req.PathValue("name")+"/backups/"+backup)
		}

		r.mu.Unlock()

		if fails {
			reply(w, http.StatusInternalServerError, api.Response{Type: api.ErrorResponse, Code: http.StatusInternalServerError, Error: "Injected backup listing failure"})
			return
		}

		syncReply(w, urls)
	})

	mux.HandleFunc("GET /1.0/storage-pools/{pool}/volumes/custom/{volume}/backups", func(w http.ResponseWriter, req *http.Request) {
		key := req.PathValue("pool") + "/" + req.PathValue("volume")

		r.mu.Lock()
		r.volumeQueries = append(r.volumeQueries, key+"?"+req.URL.RawQuery)
		fails := r.volumeFails
		urls := []string{}
		for _, backup := range r.volumeBackups[key] {
			urls = append(urls, "/1.0/storage-pools/"+req.PathValue("pool")+"/volumes/custom/"+req.PathValue("volume")+"/backups/"+backup)
		}

		r.mu.Unlock()

		if fails {
			reply(w, http.StatusInternalServerError, api.Response{Type: api.ErrorResponse, Code: http.StatusInternalServerError, Error: "Injected volume backup listing failure"})
			return
		}

		syncReply(w, urls)
	})

	mux.HandleFunc("POST /1.0/instances", func(w http.ResponseWriter, _ *http.Request) {
		r.mu.Lock()
		onCreate := r.onCreate
		r.mu.Unlock()

		if onCreate != nil {
			onCreate()
		}

		opReply(w)
	})

	for _, pattern := range []string{"POST /1.0/instances/{name}", "PUT /1.0/instances/{name}/state", "DELETE /1.0/instances/{name}"} {
		mux.HandleFunc(pattern, func(w http.ResponseWriter, _ *http.Request) { opReply(w) })
	}

	for _, pattern := range []string{"GET /1.0/operations/{id}", "GET /1.0/operations/{id}/wait"} {
		mux.HandleFunc(pattern, func(w http.ResponseWriter, req *http.Request) { syncReply(w, doneOp(req.PathValue("id"))) })
	}

	// Record every change asked of the server, including the ones it doesn't serve.
	handler := http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.Method != http.MethodGet {
			r.mu.Lock()
			r.mutations = append(r.mutations, req.Method+" "+req.URL.Path)
			r.mu.Unlock()
		}

		mux.ServeHTTP(w, req)
	})

	listener, err := net.Listen("unix", r.path)
	require.NoError(t, err)

	srv := httptest.NewUnstartedServer(handler)
	_ = srv.Listener.Close()
	srv.Listener = listener
	srv.Config.ReadTimeout = backupMoveTimeout
	srv.Config.WriteTimeout = backupMoveTimeout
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

// setBackups sets the stored backups the server lists.
func (r *backupMoveRemote) setBackups(names ...string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.backups = names
}

// failListing makes the backup listing fail.
func (r *backupMoveRemote) failListing() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.listFails = true
}

// setVolumeBackups sets the stored backups the server lists for the volume "<pool>/<volume>".
func (r *backupMoveRemote) setVolumeBackups(volume string, names ...string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.volumeBackups = map[string][]string{volume: names}
}

// failVolumeListing makes the volume backup listing fail.
func (r *backupMoveRemote) failVolumeListing() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.volumeFails = true
}

// volumeListings returns the volume backup listings asked of the server, as "<pool>/<volume>?<query>".
func (r *backupMoveRemote) volumeListings() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string{}, r.volumeQueries...)
}

// setExtensions sets the API extensions the server advertises.
func (r *backupMoveRemote) setExtensions(extensions ...string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.extensions = extensions
}

// setOnCreate sets a function run when the server is asked to create an instance.
func (r *backupMoveRemote) setOnCreate(fn func()) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.onCreate = fn
}

// recorded returns the changes asked of the server so far.
func (r *backupMoveRemote) recorded() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string{}, r.mutations...)
}

// listingCount returns how often the backups were listed.
func (r *backupMoveRemote) listingCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.listings
}

// TestMoveFallbackStoredBackups checks that a move by copy never deletes a source with stored backups.
func TestMoveFallbackStoredBackups(t *testing.T) {
	stopped := api.Instance{Type: "container", Status: api.Stopped.String(), StatusCode: api.Stopped, InstancePut: api.InstancePut{Config: map[string]string{}, Devices: map[string]map[string]string{}}}
	running := api.Instance{Type: "container", Status: api.Running.String(), StatusCode: api.Running, InstancePut: api.InstancePut{Config: map[string]string{}, Devices: map[string]map[string]string{}}}
	ephemeral := api.Instance{Type: "container", Status: api.Running.String(), StatusCode: api.Running, InstancePut: api.InstancePut{Ephemeral: true, Config: map[string]string{}, Devices: map[string]map[string]string{}}}

	refused := []string{"c1", "b1", "would delete its stored backups"}

	for _, tc := range []struct {
		name      string
		instance  api.Instance
		backups   []string
		listFails bool
		late      func(source *backupMoveRemote)
		oneRemote bool
		args      []string
		flags     func(c *cmdMove)
		wantErr   []string
		want500   bool
		listings  int
		wantSrc   []string
		wantDst   []string
	}{
		{name: "cross-server-before-copy", instance: stopped, backups: []string{"b1"}, args: []string{"src:c1", "dst:"}, wantErr: refused, listings: 1},
		{name: "same-server-before-copy", instance: stopped, backups: []string{"b1"}, oneRemote: true, args: []string{"c1", "c2"}, flags: func(c *cmdMove) { c.flagMode = "relay"; c.flagStorage = "p2" }, wantErr: refused, listings: 1},
		{name: "near-live-ephemeral-before-copy", instance: ephemeral, backups: []string{"b1"}, args: []string{"src:c1", "dst:"}, flags: func(c *cmdMove) { c.flagRefresh = true; c.flagStateless = true }, wantErr: refused, listings: 1},
		{name: "listing-error-before-copy", instance: stopped, listFails: true, args: []string{"src:c1", "dst:"}, wantErr: []string{"Failed listing the stored backups", "Injected backup listing failure"}, want500: true, listings: 1},
		{name: "backup-before-delete", instance: running, late: func(source *backupMoveRemote) { source.setBackups("b1") }, args: []string{"src:c1", "dst:"}, flags: func(c *cmdMove) { c.flagStateless = true }, wantErr: []string{"c1", "b1", "got stored backups during the move"}, listings: 2, wantSrc: []string{"POST /1.0/instances/c1"}, wantDst: []string{"POST /1.0/instances", "PUT /1.0/instances/c1/state"}},
		{name: "listing-error-before-delete", instance: running, late: func(source *backupMoveRemote) { source.failListing() }, args: []string{"src:c1", "dst:"}, flags: func(c *cmdMove) { c.flagStateless = true }, wantErr: []string{"listing its stored backups failed", "Injected backup listing failure"}, want500: true, listings: 2, wantSrc: []string{"POST /1.0/instances/c1"}, wantDst: []string{"POST /1.0/instances", "PUT /1.0/instances/c1/state"}},
		{name: "no-backups", instance: stopped, args: []string{"src:c1", "dst:"}, listings: -1, wantSrc: []string{"POST /1.0/instances/c1", "DELETE /1.0/instances/c1"}, wantDst: []string{"POST /1.0/instances"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			source := newBackupMoveRemote(t, dir, "src", tc.instance)
			source.setBackups(tc.backups...)
			if tc.listFails {
				source.failListing()
			}

			remotes := map[string]cliconfig.Remote{"src": {Addrs: []string{"unix://" + source.path}, Protocol: "incus"}}

			target := source
			if !tc.oneRemote {
				target = newBackupMoveRemote(t, dir, "dst", stopped)
				remotes["dst"] = cliconfig.Remote{Addrs: []string{"unix://" + target.path}, Protocol: "incus"}
			}

			// A backup created on the source, or a listing failure, while the instance is being copied.
			if tc.late != nil {
				target.setOnCreate(func() { tc.late(source) })
			}

			c := cmdMove{global: &cmdGlobal{conf: &cliconfig.Config{DefaultRemote: "src", ConfigDir: t.TempDir(), Remotes: remotes}, flagQuiet: true}}
			cmd := c.command()
			if tc.flags != nil {
				tc.flags(&c)
			}

			result := make(chan error, 1)
			go func() {
				result <- c.run(cmd, tc.args)
			}()

			var err error
			select {
			case err = <-result:
			case <-time.After(backupMoveTimeout):
				require.FailNow(t, "Move did not finish before the test deadline")
			}

			if tc.wantErr == nil {
				require.NoError(t, err)
			} else {
				for _, part := range tc.wantErr {
					require.ErrorContains(t, err, part)
				}
			}

			if tc.want500 {
				require.True(t, api.StatusErrorCheck(err, http.StatusInternalServerError), "The listing error wasn't kept: %v", err)
			}

			if tc.listings >= 0 {
				require.Equal(t, tc.listings, source.listingCount(), "Unexpected number of backup listings")
			}

			// The source must never be stopped or deleted while it has stored backups.
			if tc.wantSrc == nil {
				require.Empty(t, source.recorded(), "The source was changed")
			} else {
				require.Equal(t, tc.wantSrc, source.recorded())
			}

			if !tc.oneRemote {
				if tc.listings >= 0 {
					require.Zero(t, target.listingCount(), "The target's backups were listed")
				}

				if tc.wantDst == nil {
					require.Empty(t, target.recorded(), "The target was changed")
				} else {
					require.Equal(t, tc.wantDst, target.recorded())
				}
			}
		})
	}
}

// TestMoveFallbackDependentVolumeBackups checks that a move by copy never deletes a source whose dependent volumes have stored backups.
func TestMoveFallbackDependentVolumeBackups(t *testing.T) {
	dependent := map[string]map[string]string{"data": {"type": "disk", "path": "/mnt", "pool": "p1", "source": "vol1", "dependent": "true"}}
	newInstance := func(status api.StatusCode, devices map[string]map[string]string, expanded map[string]map[string]string, location string) api.Instance {
		return api.Instance{Type: "container", Status: status.String(), StatusCode: status, Location: location, ExpandedDevices: expanded, InstancePut: api.InstancePut{Config: map[string]string{}, Devices: devices}}
	}

	twoDevices := map[string]map[string]string{"data": dependent["data"], "alias": {"type": "disk", "path": "/alias", "pool": "p1", "source": "vol1", "dependent": "true"}}
	stopped := newInstance(api.Stopped, dependent, dependent, "")
	running := newInstance(api.Running, dependent, dependent, "")
	noVolumeBackupExtension := []string{"container_backup", "container_push", "container_push_target", "container_incremental_copy", "dependent"}
	refused := []string{"c1", "p1/vol1: b0", "deletes the source with its dependent volumes"}
	moved := []string{"POST /1.0/instances/c1", "DELETE /1.0/instances/c1"}

	for _, tc := range []struct {
		name       string
		instance   api.Instance
		backups    bool
		listFails  bool
		late       func(source *backupMoveRemote)
		extensions []string
		project    string
		oneRemote  bool
		args       []string
		flags      func(c *cmdMove)
		wantErr    []string
		want500    bool
		listings   []string
		wantSrc    []string
		wantDst    []string
	}{
		{name: "cross-server-before-copy", instance: newInstance(api.Stopped, twoDevices, twoDevices, ""), backups: true, args: []string{"src:c1", "dst:"}, wantErr: refused, listings: []string{"p1/vol1?"}},
		{name: "same-server-before-copy", instance: stopped, backups: true, oneRemote: true, args: []string{"c1", "c2"}, flags: func(c *cmdMove) { c.flagMode = "relay"; c.flagStorage = "p2" }, wantErr: refused, listings: []string{"p1/vol1?"}},
		{name: "listing-error-before-copy", instance: stopped, listFails: true, args: []string{"src:c1", "dst:"}, wantErr: []string{"Failed listing the stored backups of the dependent volumes of instance", "p1/vol1", "Injected volume backup listing failure"}, want500: true, listings: []string{"p1/vol1?"}},
		{name: "backup-before-delete", instance: running, late: func(source *backupMoveRemote) { source.setVolumeBackups("p1/vol1", "b0") }, args: []string{"src:c1", "dst:"}, flags: func(c *cmdMove) { c.flagStateless = true }, wantErr: []string{"c1", "p1/vol1: b0", "its dependent volumes got stored backups during the move"}, listings: []string{"p1/vol1?", "p1/vol1?"}, wantSrc: []string{"POST /1.0/instances/c1"}, wantDst: []string{"POST /1.0/instances", "PUT /1.0/instances/c1/state"}},
		{name: "listing-error-before-delete", instance: running, late: func(source *backupMoveRemote) { source.failVolumeListing() }, args: []string{"src:c1", "dst:"}, flags: func(c *cmdMove) { c.flagStateless = true }, wantErr: []string{"listing the stored backups of its dependent volumes failed", "Injected volume backup listing failure"}, want500: true, listings: []string{"p1/vol1?", "p1/vol1?"}, wantSrc: []string{"POST /1.0/instances/c1"}, wantDst: []string{"POST /1.0/instances", "PUT /1.0/instances/c1/state"}},
		{name: "clustered-source", instance: newInstance(api.Stopped, dependent, dependent, "member1"), backups: true, project: "proj", args: []string{"src:c1", "dst:"}, wantErr: refused, listings: []string{"p1/vol1?project=proj&target=member1"}},
		{name: "profile-device", instance: newInstance(api.Stopped, map[string]map[string]string{}, dependent, ""), backups: true, args: []string{"src:c1", "dst:"}, wantErr: refused, listings: []string{"p1/vol1?"}},
		{name: "volume-source-with-subpath", instance: newInstance(api.Stopped, map[string]map[string]string{}, map[string]map[string]string{"data": {"type": "disk", "path": "/mnt", "pool": "p1", "source": "vol1/sub", "dependent": "true"}}, ""), backups: true, args: []string{"src:c1", "dst:"}, wantErr: refused, listings: []string{"p1/vol1?"}},
		{name: "without-instance-backups", instance: stopped, backups: true, extensions: []string{"container_push", "container_push_target", "container_incremental_copy", "dependent", "custom_volume_backup"}, args: []string{"src:c1", "dst:"}, wantErr: refused, listings: []string{"p1/vol1?"}},
		{name: "no-volume-backups", instance: stopped, args: []string{"src:c1", "dst:"}, listings: []string{"p1/vol1?", "p1/vol1?"}, wantSrc: moved, wantDst: []string{"POST /1.0/instances"}},
		{name: "not-dependent", instance: newInstance(api.Stopped, map[string]map[string]string{}, map[string]map[string]string{"data": {"type": "disk", "path": "/mnt", "pool": "p1", "source": "vol1"}}, ""), backups: true, args: []string{"src:c1", "dst:"}, wantSrc: moved, wantDst: []string{"POST /1.0/instances"}},
		{name: "without-dependent-extension", instance: stopped, backups: true, extensions: []string{"container_backup", "container_push", "container_push_target", "container_incremental_copy", "custom_volume_backup"}, args: []string{"src:c1", "dst:"}, wantSrc: moved, wantDst: []string{"POST /1.0/instances"}},
		{name: "without-volume-backup-extension", instance: stopped, backups: true, extensions: noVolumeBackupExtension, args: []string{"src:c1", "dst:"}, wantSrc: moved, wantDst: []string{"POST /1.0/instances"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			source := newBackupMoveRemote(t, dir, "src", tc.instance)
			if tc.backups {
				source.setVolumeBackups("p1/vol1", "b0")
			}

			if tc.listFails {
				source.failVolumeListing()
			}

			if tc.extensions != nil {
				source.setExtensions(tc.extensions...)
			}

			remotes := map[string]cliconfig.Remote{"src": {Addrs: []string{"unix://" + source.path}, Protocol: "incus", Project: tc.project}}

			target := source
			if !tc.oneRemote {
				target = newBackupMoveRemote(t, dir, "dst", api.Instance{Type: "container", Status: api.Stopped.String(), StatusCode: api.Stopped, InstancePut: api.InstancePut{Config: map[string]string{}, Devices: map[string]map[string]string{}}})
				remotes["dst"] = cliconfig.Remote{Addrs: []string{"unix://" + target.path}, Protocol: "incus"}
			}

			// A backup created on a dependent volume, or a listing failure, while the instance is being copied.
			if tc.late != nil {
				target.setOnCreate(func() { tc.late(source) })
			}

			c := cmdMove{global: &cmdGlobal{conf: &cliconfig.Config{DefaultRemote: "src", ConfigDir: t.TempDir(), Remotes: remotes}, flagQuiet: true}}
			cmd := c.command()
			if tc.flags != nil {
				tc.flags(&c)
			}

			result := make(chan error, 1)
			go func() {
				result <- c.run(cmd, tc.args)
			}()

			var err error
			select {
			case err = <-result:
			case <-time.After(backupMoveTimeout):
				require.FailNow(t, "Move did not finish before the test deadline")
			}

			if tc.wantErr == nil {
				require.NoError(t, err)
			} else {
				for _, part := range tc.wantErr {
					require.ErrorContains(t, err, part)
				}
			}

			if tc.want500 {
				require.True(t, api.StatusErrorCheck(err, http.StatusInternalServerError), "The listing error wasn't kept: %v", err)
			}

			if tc.listings == nil {
				require.Empty(t, source.volumeListings(), "The volume backups were listed")
			} else {
				require.Equal(t, tc.listings, source.volumeListings())
			}

			// The source must never be stopped or deleted while its dependent volumes have stored backups.
			if tc.wantSrc == nil {
				require.Empty(t, source.recorded(), "The source was changed")
			} else {
				require.Equal(t, tc.wantSrc, source.recorded())
			}

			if !tc.oneRemote {
				if tc.wantDst == nil {
					require.Empty(t, target.recorded(), "The target was changed")
				} else {
					require.Equal(t, tc.wantDst, target.recorded())
				}
			}
		})
	}
}

// bug109Remote is a fake server on a unix socket recording the migration requests it gets.
type bug109Remote struct {
	path string

	mu    sync.Mutex
	moves []string
}

// newBug109Remote starts a fake server advertising the given API extensions and holding a running virtual machine.
func newBug109Remote(t *testing.T, dir string, name string, extensions ...string) *bug109Remote {
	t.Helper()

	r := &bug109Remote{path: filepath.Join(dir, name+".socket")}

	reply := func(w http.ResponseWriter, code int, resp api.Response) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(code)
		_ = json.NewEncoder(w).Encode(resp)
	}

	syncReply := func(w http.ResponseWriter, metadata any) {
		data, _ := json.Marshal(metadata)
		reply(w, http.StatusOK, api.Response{Type: api.SyncResponse, Status: api.Success.String(), StatusCode: int(api.Success), Metadata: data})
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /1.0", func(w http.ResponseWriter, _ *http.Request) {
		server := api.Server{ServerUntrusted: api.ServerUntrusted{APIExtensions: extensions, Auth: "trusted", APIVersion: "1.0"}}
		server.Environment.ServerName = name
		server.Environment.Addresses = []string{"127.0.0.1:8443"}
		syncReply(w, server)
	})

	mux.HandleFunc("GET /1.0/instances/{name}", func(w http.ResponseWriter, req *http.Request) {
		syncReply(w, api.Instance{Name: req.PathValue("name"), Type: string(api.InstanceTypeVM), Status: api.Running.String(), StatusCode: api.Running, InstancePut: api.InstancePut{Config: map[string]string{}, Devices: map[string]map[string]string{}}})
	})

	mux.HandleFunc("POST /1.0/instances/{name}", func(w http.ResponseWriter, req *http.Request) {
		body, _ := io.ReadAll(req.Body)
		r.mu.Lock()
		r.moves = append(r.moves, string(body))
		r.mu.Unlock()

		op := api.Operation{ID: name + "-op", Class: api.OperationClassWebsocket, Status: api.Running.String(), StatusCode: api.Running, Metadata: map[string]any{api.SecretNameControl: "secret"}}
		data, _ := json.Marshal(op)
		reply(w, http.StatusAccepted, api.Response{Type: api.AsyncResponse, Status: api.OperationCreated.String(), StatusCode: int(api.OperationCreated), Operation: "/1.0/operations/" + op.ID, Metadata: data})
	})

	// The target refuses to create the instance, so the move fails after the source was asked to send it.
	mux.HandleFunc("POST /1.0/instances", func(w http.ResponseWriter, _ *http.Request) {
		reply(w, http.StatusInternalServerError, api.Response{Type: api.ErrorResponse, Code: http.StatusInternalServerError, Error: "Creation refused"})
	})

	mux.HandleFunc("DELETE /1.0/operations/{id}", func(w http.ResponseWriter, _ *http.Request) {
		syncReply(w, nil)
	})

	listener, err := net.Listen("unix", r.path)
	require.NoError(t, err)

	srv := httptest.NewUnstartedServer(mux)
	_ = srv.Listener.Close()
	srv.Listener = listener
	srv.Start()
	t.Cleanup(srv.Close)

	return r
}

// requests returns the migration requests received so far.
func (r *bug109Remote) requests() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string{}, r.moves...)
}

// bug109Stderr runs fn and returns what it wrote to stderr.
func bug109Stderr(t *testing.T, fn func()) string {
	t.Helper()

	reader, writer, err := os.Pipe()
	require.NoError(t, err)

	saved := os.Stderr
	os.Stderr = writer
	defer func() { os.Stderr = saved }()

	output := make(chan string, 1)
	go func() {
		data, _ := io.ReadAll(reader)
		output <- string(data)
	}()

	fn()

	_ = writer.Close()
	return <-output
}

// TestBug109MoveRequestsSourceStop checks that a live move of a running virtual machine asks the source to stop it once handed over.
func TestBug109MoveRequestsSourceStop(t *testing.T) {
	for _, supported := range []bool{true, false} {
		t.Run(map[bool]string{true: "new-source", false: "old-source"}[supported], func(t *testing.T) {
			dir := t.TempDir()
			extensions := []string{"container_push", "container_push_target", "dependent"}
			if supported {
				extensions = append(extensions, "fincus_instance_migration_move")
			}

			source := newBug109Remote(t, dir, "src", extensions...)
			target := newBug109Remote(t, dir, "dst", extensions...)

			conf := &cliconfig.Config{
				DefaultRemote: "src",
				ConfigDir:     t.TempDir(),
				Remotes: map[string]cliconfig.Remote{
					"src": {Addrs: []string{"unix://" + source.path}, Protocol: "incus"},
					"dst": {Addrs: []string{"unix://" + target.path}, Protocol: "incus"},
				},
			}

			c := cmdMove{global: &cmdGlobal{conf: conf}}
			cmd := c.command()

			var err error
			stderr := bug109Stderr(t, func() { err = c.run(cmd, []string{"src:v1", "dst:"}) })
			require.Error(t, err, "The move must fail once the target refuses the instance")

			requests := source.requests()
			require.Len(t, requests, 1, "The source wasn't asked to send the instance")

			fields := map[string]any{}
			require.NoError(t, json.Unmarshal([]byte(requests[0]), &fields))
			move, ok := fields["move"].(bool)
			require.Equal(t, supported, ok && move, "Unexpected move intent: %s", requests[0])

			if supported {
				require.Contains(t, stderr, "may have handed its running state over to the target")
				require.NotContains(t, stderr, "does not support stopping the source")
			} else {
				require.Contains(t, stderr, "does not support stopping the source")
			}

			// The hint must not claim what happened to the source.
			require.NotContains(t, stderr, "was stopped")
		})
	}
}

// bug109FakeServer fakes one remote of a move for copyOrMove.
type bug109FakeServer struct {
	incus.InstanceServer

	url     string
	copyErr error
	op      *bug109Operation
	args    *incus.InstanceCopyArgs
}

// HasExtension reports every extension as supported.
func (s *bug109FakeServer) HasExtension(string) bool {
	return true
}

// GetConnectionInfo returns the fake server's connection identity.
func (s *bug109FakeServer) GetConnectionInfo() (*incus.ConnectionInfo, error) {
	return &incus.ConnectionInfo{URL: s.url}, nil
}

// GetInstance returns a running virtual machine.
func (s *bug109FakeServer) GetInstance(name string) (*api.Instance, string, error) {
	return &api.Instance{Name: name, Type: string(api.InstanceTypeVM), Status: api.Running.String(), StatusCode: api.Running, InstancePut: api.InstancePut{Config: map[string]string{}, Devices: map[string]map[string]string{}}}, "", nil
}

// CopyInstance records the copy arguments and returns the fake operation or the injected error.
func (s *bug109FakeServer) CopyInstance(_ incus.InstanceServer, _ api.Instance, args *incus.InstanceCopyArgs) (incus.RemoteOperation, error) {
	s.args = args
	if s.copyErr != nil {
		return nil, s.copyErr
	}

	return s.op, nil
}

// bug109Operation is a started transfer whose progress handler or wait can fail.
type bug109Operation struct {
	handlerErr error
	waitErr    error
}

// AddHandler returns the injected handler error.
func (o *bug109Operation) AddHandler(func(api.Operation)) (*incus.EventTarget, error) {
	return nil, o.handlerErr
}

// CancelTarget does nothing.
func (o *bug109Operation) CancelTarget() error {
	return nil
}

// GetTarget returns no target operation.
func (o *bug109Operation) GetTarget() (*api.Operation, error) {
	return nil, nil
}

// Wait returns the injected wait error.
func (o *bug109Operation) Wait() error {
	return o.waitErr
}

// TestBug109MoveHintAfterTransferStart checks that a failed live move prints the recovery hint once the transfer started, and only then.
func TestBug109MoveHintAfterTransferStart(t *testing.T) {
	injected := errors.New("Injected transfer failure")
	for _, mode := range []string{"handler-error", "wait-error", "refused", "success"} {
		t.Run(mode, func(t *testing.T) {
			source := &bug109FakeServer{url: "https://source.invalid"}
			target := &bug109FakeServer{url: "https://target.invalid", op: &bug109Operation{}}
			switch mode {
			case "handler-error":
				target.op.handlerErr = injected
			case "wait-error":
				target.op.waitErr = injected
			case "refused":
				target.copyErr = injected
			}

			c := cmdCopy{global: &cmdGlobal{flagQuiet: true}}
			src := &u.Parsed{RemoteServer: source, RemoteObject: &u.Parsed{String: "v1"}}
			dst := &u.Parsed{RemoteServer: target, RemoteObject: &u.Parsed{String: "v1"}}

			var err error
			stderr := bug109Stderr(t, func() {
				err = c.copyOrMove(&cobra.Command{Use: "move"}, src, dst, true, -1, true, false, "pull", "", true)
			})

			// The move flag is read through JSON so this test builds against code that predates it.
			require.NotNil(t, target.args, "The copy wasn't started")
			encoded, jsonErr := json.Marshal(target.args)
			require.NoError(t, jsonErr)
			fields := map[string]any{}
			require.NoError(t, json.Unmarshal(encoded, &fields))
			require.Equal(t, true, fields["Move"], "The live move of a running VM didn't ask the source to stop it")

			if mode == "success" {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, injected)
			}

			hinted := mode == "handler-error" || mode == "wait-error"
			require.Equal(t, hinted, strings.Contains(stderr, "may have handed its running state over to the target"), "Hint printed: %q", stderr)
		})
	}
}
