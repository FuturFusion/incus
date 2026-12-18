//go:build !windows

package main

import (
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/cliconfig"
	"github.com/lxc/incus/v7/shared/termios"
)

// issue514Refusal is the error the fake answers SFTP and NBD connections with.
const issue514Refusal = "issue514 connection refused"

// issue514Remote records the volume requests of the file and nbd commands.
type issue514Remote struct {
	path string

	mu       sync.Mutex
	requests []string
}

// start serves the fixture over a temporary Unix socket.
func (r *issue514Remote) start(t *testing.T) {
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

	record := func(req *http.Request, kind string) {
		r.mu.Lock()
		r.requests = append(r.requests, fmt.Sprintf("%s target=%q", kind, req.URL.Query().Get("target")))
		r.mu.Unlock()
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /1.0", func(w http.ResponseWriter, _ *http.Request) {
		syncReply(w, api.Server{ServerUntrusted: api.ServerUntrusted{APIExtensions: []string{"storage", "custom_volume_sftp", "storage_volume_nbd"}, Auth: "trusted", APIVersion: "1.0"}})
	})

	mux.HandleFunc("GET /1.0/storage-pools/{pool}/volumes/{type}/{name}", func(w http.ResponseWriter, req *http.Request) {
		record(req, "volume")
		if req.PathValue("name") == "missing" {
			reply(w, http.StatusNotFound, api.Response{Type: api.ErrorResponse, Code: http.StatusNotFound, Error: "Storage volume not found"})
			return
		}

		syncReply(w, api.StorageVolume{Name: req.PathValue("name"), Type: req.PathValue("type"), ContentType: "block"})
	})

	for _, proto := range []string{"sftp", "nbd"} {
		mux.HandleFunc("GET /1.0/storage-pools/{pool}/volumes/{type}/{name}/"+proto, func(w http.ResponseWriter, req *http.Request) {
			record(req, proto)
			reply(w, http.StatusNotFound, api.Response{Type: api.ErrorResponse, Code: http.StatusNotFound, Error: issue514Refusal})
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
	t.Cleanup(srv.Close)
}

// recorded returns a copy of the volume requests.
func (r *issue514Remote) recorded() []string {
	r.mu.Lock()
	defer r.mu.Unlock()

	return append([]string{}, r.requests...)
}

// TestIssue514VolumeTargetFlag checks that the file and nbd commands send --target on their volume requests.
func TestIssue514VolumeTargetFlag(t *testing.T) {
	for _, tc := range []struct {
		name  string
		sub   string // The file subcommand, "pull-helper" or "nbd".
		args  func(dir string) []string
		kinds []string
		err   string
	}{
		{"create", "create", func(string) []string { return []string{"r:pool", "vol/f"} }, []string{"sftp"}, issue514Refusal},
		{"delete", "delete", func(string) []string { return []string{"r:pool", "vol/f"} }, []string{"sftp"}, issue514Refusal},
		{"pull", "pull", func(dir string) []string { return []string{"r:pool", "vol/f", filepath.Join(dir, "out")} }, []string{"sftp"}, issue514Refusal},
		{"pull-helper", "pull-helper", func(dir string) []string { return []string{"r:pool", "vol/f", filepath.Join(dir, "out")} }, []string{"sftp"}, issue514Refusal},
		{"push", "push", func(dir string) []string { return []string{filepath.Join(dir, "in"), "r:pool", "vol/f"} }, []string{"sftp"}, issue514Refusal},
		{"edit", "edit", func(string) []string { return []string{"r:pool", "vol/f"} }, []string{"sftp"}, issue514Refusal},
		{"mount-path", "mount", func(dir string) []string { return []string{"r:pool", "vol", dir} }, []string{"sftp"}, issue514Refusal},
		{"mount-listener", "mount", func(string) []string { return []string{"r:pool", "missing"} }, []string{"volume"}, "Storage volume not found"},
		{"nbd", "nbd", func(string) []string { return []string{"r:pool", "vol"} }, []string{"volume", "nbd"}, issue514Refusal},
	} {
		for _, target := range []string{"m2", ""} {
			name := tc.name + "-targeted"
			if target == "" {
				name = tc.name + "-untargeted"
			}

			t.Run(name, func(t *testing.T) {
				remote := &issue514Remote{}
				remote.start(t)
				dir := t.TempDir()
				require.NoError(t, os.WriteFile(filepath.Join(dir, "in"), []byte("issue514\n"), 0o600))

				remotes := map[string]cliconfig.Remote{"r": {Addrs: []string{"unix://" + remote.path}, Protocol: "incus"}}
				global := &cmdGlobal{conf: &cliconfig.Config{DefaultRemote: "r", ConfigDir: t.TempDir(), Remotes: remotes}, flagQuiet: true}
				storage := &cmdStorage{global: global}
				volume := &cmdStorageVolume{global: global, storage: storage}
				file := &cmdStorageVolumeFile{global: global, storage: storage, storageVolume: volume}

				setTarget := func(cmd *cobra.Command) {
					if target != "" {
						require.NoError(t, cmd.Flags().Set("target", target))
					}
				}

				var run func() error
				var nbdAddress string
				switch tc.sub {
				case "nbd":
					nbd := cmdStorageVolumeNBD{global: global, storage: storage, storageVolume: volume}
					cmd := nbd.Command()
					setTarget(cmd)

					listener, err := net.Listen("tcp", "127.0.0.1:0")
					require.NoError(t, err)
					nbdAddress = listener.Addr().String()
					require.NoError(t, listener.Close())
					require.NoError(t, cmd.Flags().Set("address", nbdAddress))
					run = func() error { return cmd.RunE(cmd, tc.args(dir)) }

				case "pull-helper":
					// Interactive edit calls the pull helper directly, without the pull command's run.
					pull := cmdStorageVolumeFilePull{global: global, storage: storage, storageVolume: volume, storageVolumeFile: file, puller: &pullable{}}
					cmd := pull.command()
					setTarget(cmd)
					run = func() error {
						parsed, err := global.Parse(cmdStorageVolumeFilePullUsage, cmd, tc.args(dir))
						if err != nil {
							return err
						}

						return pull.pull(parsed[0], parsed[1], parsed[2].String)
					}

				default:
					var cmd *cobra.Command
					for _, child := range file.command().Commands() {
						if child.Name() == tc.sub {
							cmd = child
						}
					}

					require.NotNil(t, cmd)
					setTarget(cmd)
					run = func() error { return cmd.RunE(cmd, tc.args(dir)) }
				}

				// Edit pushes standard input when it is not a terminal.
				if tc.sub == "edit" {
					if termios.IsTerminal(getStdinFd()) {
						t.Skip("Standard input is a terminal")
					}

					stdin, err := os.Open(filepath.Join(dir, "in"))
					require.NoError(t, err)
					previous := os.Stdin
					os.Stdin = stdin
					defer func() {
						os.Stdin = previous
						_ = stdin.Close()
					}()
				}

				done := make(chan error, 1)
				go func() {
					done <- run()
				}()

				// The nbd command connects to NBD only once a client connected to its listener.
				if nbdAddress != "" {
					var conn net.Conn
					var err error
					for range 100 {
						conn, err = net.Dial("tcp", nbdAddress)
						if err == nil {
							break
						}

						time.Sleep(50 * time.Millisecond)
					}

					require.NoError(t, err)
					defer func() { _ = conn.Close() }()
				}

				var runErr error
				select {
				case runErr = <-done:
				case <-time.After(30 * time.Second):
					require.FailNow(t, "Timed out waiting for the command")
				}

				require.ErrorContains(t, runErr, tc.err)

				want := []string{}
				for _, kind := range tc.kinds {
					want = append(want, fmt.Sprintf("%s target=%q", kind, target))
				}

				require.Equal(t, want, remote.recorded())
			})
		}
	}
}
