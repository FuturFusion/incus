package incus

import (
	"encoding/json"
	"encoding/pem"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/shared/api"
)

// bug109Server is a fake server recording the instance requests it gets.
type bug109Server struct {
	client *ProtocolIncus

	mu       sync.Mutex
	requests []string
}

// newBug109Server starts a fake server advertising the given API extensions.
func newBug109Server(t *testing.T, name string, extensions ...string) *bug109Server {
	t.Helper()

	s := &bug109Server{}

	mux := http.NewServeMux()
	mux.HandleFunc("POST /1.0/instances/{name}", func(w http.ResponseWriter, r *http.Request) {
		s.record(r)

		op := api.Operation{ID: name + "-op", Class: api.OperationClassWebsocket, Status: api.Running.String(), StatusCode: api.Running, Metadata: map[string]any{api.SecretNameControl: "secret"}}
		data, _ := json.Marshal(op)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusAccepted)
		_ = json.NewEncoder(w).Encode(api.Response{Type: api.AsyncResponse, Status: api.OperationCreated.String(), StatusCode: int(api.OperationCreated), Operation: "/1.0/operations/" + op.ID, Metadata: data})
	})

	// Creating an instance is refused, so a copy ends right after its requests were sent.
	mux.HandleFunc("POST /1.0/instances", func(w http.ResponseWriter, r *http.Request) {
		s.record(r)

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusInternalServerError)
		_ = json.NewEncoder(w).Encode(api.Response{Type: api.ErrorResponse, Code: http.StatusInternalServerError, Error: "Creation refused"})
	})

	mux.HandleFunc("DELETE /1.0/operations/{id}", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(api.Response{Type: api.SyncResponse, Status: api.Success.String(), StatusCode: int(api.Success)})
	})

	srv := httptest.NewTLSServer(mux)
	t.Cleanup(srv.Close)

	cert := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw})
	client, err := ConnectIncus(srv.URL, &ConnectionArgs{TLSServerCert: string(cert), SkipGetEvents: true, SkipGetServer: true})
	require.NoError(t, err)

	protocol, ok := client.(*ProtocolIncus)
	require.True(t, ok)

	// Extension checks read the cached server information.
	protocol.server = &api.Server{ServerUntrusted: api.ServerUntrusted{APIExtensions: append([]string{"container_push", "container_push_target", "dependent"}, extensions...)}}
	s.client = protocol
	t.Cleanup(protocol.Disconnect)

	return s
}

// record keeps the method, path and body of a request.
func (s *bug109Server) record(r *http.Request) {
	body, _ := io.ReadAll(r.Body)

	s.mu.Lock()
	defer s.mu.Unlock()
	s.requests = append(s.requests, r.Method+" "+r.URL.Path+" "+string(body))
}

// recorded returns the requests received so far.
func (s *bug109Server) recorded() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string{}, s.requests...)
}

// bug109Moves returns whether a recorded migration request asks the source to treat the transfer as a move.
func bug109Moves(t *testing.T, request string) bool {
	t.Helper()

	_, body, _ := strings.Cut(strings.TrimPrefix(request, "POST "), " ")
	fields := map[string]any{}
	require.NoError(t, json.Unmarshal([]byte(body), &fields))
	move, ok := fields["move"].(bool)
	return ok && move
}

// TestBug109MigrateInstanceMove checks that a live move request only goes to a server that can honour it.
func TestBug109MigrateInstanceMove(t *testing.T) {
	for _, supported := range []bool{false, true} {
		t.Run(map[bool]string{false: "old-server", true: "new-server"}[supported], func(t *testing.T) {
			extensions := []string{}
			if supported {
				extensions = append(extensions, "fincus_instance_migration_move")
			}

			server := newBug109Server(t, "source", extensions...)

			// The move field comes as JSON so this test builds against code that predates it.
			req := api.InstancePost{}
			require.NoError(t, json.Unmarshal([]byte(`{"migration":true,"live":true,"move":true}`), &req))

			op, err := server.client.MigrateInstance("v1", req)
			requests := server.recorded()
			if !supported {
				require.ErrorContains(t, err, "fincus_instance_migration_move")
				require.Empty(t, requests, "A move request went to a server that can't honour it")
				return
			}

			require.NoError(t, err)
			require.NotNil(t, op)
			require.Len(t, requests, 1)
			require.True(t, bug109Moves(t, requests[0]), "The move intent got lost: %s", requests[0])
		})
	}
}

// TestBug109CopyInstanceMove checks which cross-server copies ask the source to treat the transfer as a move.
func TestBug109CopyInstanceMove(t *testing.T) {
	for _, mode := range []string{"push-old-source", "pull-new-source", "pull-stopped"} {
		t.Run(mode, func(t *testing.T) {
			extensions := []string{"fincus_instance_migration_move"}
			if mode == "push-old-source" {
				extensions = nil
			}

			source := newBug109Server(t, "source", extensions...)
			target := newBug109Server(t, "target")

			// The move flag comes as JSON so this test builds against code that predates it.
			args := InstanceCopyArgs{}
			encoded := `{"Live":true,"Move":true,"Mode":"pull"}`
			if mode == "push-old-source" {
				encoded = `{"Live":true,"Move":true,"Mode":"push"}`
			}

			require.NoError(t, json.Unmarshal([]byte(encoded), &args))

			inst := api.Instance{Name: "v1", Type: string(api.InstanceTypeVM), Status: api.Running.String(), StatusCode: api.Running}
			if mode == "pull-stopped" {
				inst.Status = api.Stopped.String()
				inst.StatusCode = api.Stopped
			}

			rop, err := target.client.CopyInstance(source.client, inst, &args)
			if err == nil {
				done := make(chan error, 1)
				go func() { done <- rop.Wait() }()
				select {
				case waitErr := <-done:
					// The target refuses to create the instance.
					require.Error(t, waitErr)
				case <-time.After(10 * time.Second):
					t.Fatal("Timed out waiting for the copy to end")
				}
			}

			if mode == "push-old-source" {
				require.ErrorContains(t, err, "fincus_instance_migration_move")
				require.Empty(t, target.recorded(), "A target operation was created for a move the source can't honour")
				require.Empty(t, source.recorded())
				return
			}

			requests := source.recorded()
			require.Len(t, requests, 1)
			require.Equal(t, mode == "pull-new-source", bug109Moves(t, requests[0]), "Unexpected move intent: %s", requests[0])
		})
	}
}
