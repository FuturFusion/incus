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

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/cliconfig"
)

// issue511Remote serves volume rows and records their state requests.
type issue511Remote struct {
	path       string
	clustered  bool
	volumes    []api.StorageVolume
	stateError string

	mu       sync.Mutex
	requests []string
}

// start serves the fixture over a temporary Unix socket.
func (r *issue511Remote) start(t *testing.T) {
	t.Helper()
	r.path = filepath.Join(t.TempDir(), "r.socket")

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
		server := api.Server{ServerUntrusted: api.ServerUntrusted{APIExtensions: []string{"storage", "storage_volume_state"}, Auth: "trusted", APIVersion: "1.0"}}
		server.Environment.ServerClustered = r.clustered
		syncReply(w, server)
	})

	mux.HandleFunc("GET /1.0/storage-pools/{pool}/volumes", func(w http.ResponseWriter, _ *http.Request) {
		syncReply(w, r.volumes)
	})

	mux.HandleFunc("GET /1.0/storage-pools/{pool}/volumes/{type}/{name}/state", func(w http.ResponseWriter, req *http.Request) {
		projectName := req.URL.Query().Get("project")
		volumeType := req.PathValue("type")
		volumeName := req.PathValue("name")
		target := req.URL.Query().Get("target")
		r.mu.Lock()
		r.requests = append(r.requests, fmt.Sprintf("%s %s/%s target=%q", projectName, volumeType, volumeName, target))
		r.mu.Unlock()

		if r.stateError != "" {
			reply(w, http.StatusInternalServerError, api.Response{Type: api.ErrorResponse, Code: http.StatusInternalServerError, Error: r.stateError})
			return
		}

		if r.clustered && projectName == api.ProjectDefaultName && volumeType == "custom" && volumeName == "data" && target == "" {
			reply(w, http.StatusInternalServerError, api.Response{Type: api.ErrorResponse, Code: http.StatusInternalServerError, Error: `More than one cluster member has a volume named "data". Please target a specific member`})
			return
		}

		usage := uint64(1024)
		if target == "m2" {
			usage = 2048
		}

		syncReply(w, api.StorageVolumeState{Usage: &api.StorageVolumeStateUsage{Used: usage}})
	})

	listener, err := net.Listen("unix", r.path)
	require.NoError(t, err)

	srv := httptest.NewUnstartedServer(mux)
	_ = srv.Listener.Close()
	srv.Listener = listener
	srv.Config.ReadTimeout = 10 * time.Second
	srv.Config.WriteTimeout = 10 * time.Second
	srv.Start()
	t.Cleanup(srv.Close)
}

// recorded returns a copy of the state requests.
func (r *issue511Remote) recorded() []string {
	r.mu.Lock()
	defer r.mu.Unlock()

	return append([]string{}, r.requests...)
}

// TestIssue511VolumeListState checks row targets, state exclusions and error propagation.
func TestIssue511VolumeListState(t *testing.T) {
	for _, tc := range []struct {
		name       string
		clustered  bool
		volumes    []api.StorageVolume
		stateError string
		want       []string
	}{
		{
			"clustered",
			true,
			[]api.StorageVolume{
				{Name: "data", Type: "custom", Project: "default", Location: "m1", ContentType: "filesystem"},
				{Name: "data", Type: "custom", Project: "default", Location: "m2", ContentType: "filesystem"},
				{Name: "shared", Type: "custom", Project: "default", Location: "", ContentType: "filesystem"},
				{Name: "c1", Type: "container", Project: "default", Location: "m2", ContentType: "filesystem"},
				{Name: "img", Type: "image", Project: "default", Location: "m1", ContentType: "filesystem"},
				{Name: "data/snap0", Type: "custom", Project: "default", Location: "m1", ContentType: "filesystem"},
				{Name: "other", Type: "custom", Project: "p2", Location: "m1", ContentType: "filesystem"},
			},
			"",
			[]string{
				`default custom/data target="m1"`,
				`default custom/data target="m2"`,
				`default custom/shared target=""`,
				`default container/c1 target="m2"`,
				`p2 custom/other target="m1"`,
			},
		},
		{
			"standalone",
			false,
			[]api.StorageVolume{
				{Name: "data", Type: "custom", Project: "default", Location: "none", ContentType: "filesystem"},
				{Name: "data2", Type: "custom", Project: "default", Location: "none", ContentType: "filesystem"},
				{Name: "shared", Type: "custom", Project: "default", Location: "", ContentType: "filesystem"},
			},
			"",
			[]string{
				`default custom/data target=""`,
				`default custom/data2 target=""`,
				`default custom/shared target=""`,
			},
		},
		{
			"state-error",
			true,
			[]api.StorageVolume{
				{Name: "broken", Type: "custom", Project: "default", ContentType: "filesystem"},
			},
			"issue511 state lookup failed",
			[]string{`default custom/broken target=""`},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			remote := &issue511Remote{clustered: tc.clustered, volumes: tc.volumes, stateError: tc.stateError}
			remote.start(t)
			remotes := map[string]cliconfig.Remote{"r": {Addrs: []string{"unix://" + remote.path}, Protocol: "incus"}}
			global := &cmdGlobal{conf: &cliconfig.Config{DefaultRemote: "r", ConfigDir: t.TempDir(), Remotes: remotes}, flagQuiet: true}
			c := cmdStorageVolumeList{global: global, storage: &cmdStorage{global: global}, storageVolume: &cmdStorageVolume{global: global}}
			cmd := c.command()
			columns := "ntU"
			if tc.clustered {
				columns = "ntLU"
			}

			require.NoError(t, cmd.Flags().Set("columns", columns))
			require.NoError(t, cmd.Flags().Set("format", "csv"))

			done := make(chan error, 1)
			go func() {
				done <- c.run(cmd, []string{"r:pool"})
			}()

			var runErr error
			select {
			case runErr = <-done:
			case <-time.After(30 * time.Second):
				require.FailNow(t, "Timed out waiting for volume state")
			}

			if tc.stateError != "" {
				require.ErrorContains(t, runErr, tc.stateError)
			} else {
				require.NoError(t, runErr)
			}

			require.Equal(t, tc.want, remote.recorded())
		})
	}
}
