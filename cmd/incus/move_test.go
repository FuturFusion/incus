//go:build !windows

package main

import (
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"

	incus "github.com/lxc/incus/v7/client"
	u "github.com/lxc/incus/v7/cmd/incus/usage"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/cliconfig"
)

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

	copyErr error
	op      *bug109Operation
	args    *incus.InstanceCopyArgs
}

// HasExtension reports every extension as supported.
func (s *bug109FakeServer) HasExtension(string) bool {
	return true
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
			source := &bug109FakeServer{}
			target := &bug109FakeServer{op: &bug109Operation{}}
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
