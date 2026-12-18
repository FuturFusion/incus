package incus

import (
	"context"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/shared/api"
)

// issue423Stream is an events websocket accepted by the fake daemon.
type issue423Stream struct {
	conn        *websocket.Conn
	types       []string
	project     string
	allProjects bool
}

// issue423Daemon is a fake daemon whose events endpoint filters by type like the real server.
type issue423Daemon struct {
	mu        sync.Mutex
	streams   []*issue423Stream
	refreshed chan struct{}
}

// newIssue423Daemon starts the fake daemon and connects a client using project "p423" to it.
func newIssue423Daemon(t *testing.T) (*issue423Daemon, *ProtocolIncus) {
	t.Helper()

	d := &issue423Daemon{refreshed: make(chan struct{}, 10)}

	writeOperation := func(w http.ResponseWriter, code int) {
		op := api.Operation{ID: "op423", Class: api.OperationClassTask, Status: api.Running.String(), StatusCode: api.Running}
		data, _ := json.Marshal(op)
		resp := api.Response{Type: api.SyncResponse, Status: api.Success.String(), StatusCode: int(api.Success), Metadata: data}
		if code == http.StatusAccepted {
			resp = api.Response{Type: api.AsyncResponse, Status: api.OperationCreated.String(), StatusCode: int(api.OperationCreated), Operation: "/1.0/operations/op423", Metadata: data}
		}

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(code)
		_ = json.NewEncoder(w).Encode(resp)
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /1.0/events", func(w http.ResponseWriter, r *http.Request) {
		stream := &issue423Stream{project: r.FormValue("project"), allProjects: r.FormValue("all-projects") == "true"}
		if r.FormValue("type") != "" {
			stream.types = strings.Split(r.FormValue("type"), ",")
		}

		conn, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
		if err != nil {
			return
		}

		stream.conn = conn
		d.mu.Lock()
		d.streams = append(d.streams, stream)
		d.mu.Unlock()
	})

	mux.HandleFunc("DELETE /1.0/instances/{name}", func(w http.ResponseWriter, _ *http.Request) {
		writeOperation(w, http.StatusAccepted)
	})

	mux.HandleFunc("GET /1.0/operations/{id}", func(w http.ResponseWriter, _ *http.Request) {
		writeOperation(w, http.StatusOK)
		d.refreshed <- struct{}{}
	})

	mux.HandleFunc("DELETE /1.0/operations/{id}", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(api.Response{Type: api.SyncResponse, Status: api.Success.String(), StatusCode: int(api.Success)})
	})

	srv := httptest.NewTLSServer(mux)
	cert := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw})

	client, err := ConnectIncus(srv.URL, &ConnectionArgs{TLSServerCert: string(cert), SkipGetServer: true, HTTPClient: &http.Client{Timeout: 10 * time.Second}})
	require.NoError(t, err)

	protocol, ok := client.UseProject("p423").(*ProtocolIncus)
	require.True(t, ok)

	t.Cleanup(func() {
		client.Disconnect()

		d.mu.Lock()
		for _, stream := range d.streams {
			_ = stream.conn.Close()
		}

		d.mu.Unlock()

		srv.CloseClientConnections()
		srv.Close()
	})

	return d, protocol
}

// sync waits until the daemon accepted every websocket the client has opened.
func (d *issue423Daemon) sync(t *testing.T, client *ProtocolIncus) {
	t.Helper()

	client.eventConnsLock.Lock()
	conns := len(client.eventConns)
	client.eventConnsLock.Unlock()

	require.Eventually(t, func() bool {
		d.mu.Lock()
		defer d.mu.Unlock()

		return len(d.streams) == conns
	}, 5*time.Second, 10*time.Millisecond)
}

// send writes an event to every stream whose type filter carries it, as the server does.
func (d *issue423Daemon) send(t *testing.T, eventType string, metadata any) {
	t.Helper()

	data, err := json.Marshal(metadata)
	require.NoError(t, err)

	d.mu.Lock()
	defer d.mu.Unlock()

	for _, stream := range d.streams {
		if len(stream.types) > 0 && !slices.Contains(stream.types, eventType) {
			continue
		}

		_ = stream.conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
		require.NoError(t, stream.conn.WriteJSON(api.Event{Type: eventType, Timestamp: time.Now(), Metadata: data}))
	}
}

// runOperation starts an operation, completes it through the events once it was refreshed and returns its wait result.
func (d *issue423Daemon) runOperation(t *testing.T, client *ProtocolIncus) error {
	t.Helper()

	op, err := client.DeleteInstance("c1")
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	result := make(chan error, 1)
	go func() { result <- op.WaitContext(ctx) }()

	select {
	case <-d.refreshed:
	case <-time.After(10 * time.Second):
		t.Fatal("The operation was never refreshed")
	}

	d.sync(t, client)
	d.send(t, api.EventTypeOperation, api.Operation{ID: "op423", Class: api.OperationClassTask, Status: api.Success.String(), StatusCode: api.Success})

	select {
	case err = <-result:
	case <-time.After(10 * time.Second):
		t.Fatal("The operation wait never returned")
	}

	return err
}

// filters returns the type filter of every accepted stream.
func (d *issue423Daemon) filters() [][]string {
	d.mu.Lock()
	defer d.mu.Unlock()

	filters := [][]string{}
	for _, stream := range d.streams {
		filters = append(filters, stream.types)
	}

	return filters
}

// issue423Listeners returns every listener registered on the client.
func issue423Listeners(client *ProtocolIncus) []*EventListener {
	client.eventListenersLock.Lock()
	defer client.eventListenersLock.Unlock()

	listeners := []*EventListener{}
	for _, entries := range client.eventListeners {
		listeners = append(listeners, entries...)
	}

	return listeners
}

// TestEventsTypeFilterIssue423 checks that event listeners only share a websocket when they request the same events.
func TestEventsTypeFilterIssue423(t *testing.T) {
	t.Run("operation-after-typed", func(t *testing.T) {
		d, client := newIssue423Daemon(t)

		_, err := client.GetEventsByType([]string{api.EventTypeLifecycle})
		require.NoError(t, err)

		require.NoError(t, d.runOperation(t, client))
		require.ElementsMatch(t, [][]string{{api.EventTypeLifecycle}, nil}, d.filters())
	})

	for _, allProjects := range []bool{false, true} {
		name := "typed-after-untyped"
		if allProjects {
			name += "-all-projects"
		}

		t.Run(name, func(t *testing.T) {
			d, client := newIssue423Daemon(t)

			getAll := client.GetEvents
			getTyped := client.GetEventsByType
			if allProjects {
				getAll = client.GetEventsAllProjects
				getTyped = client.GetEventsAllProjectsByType
			}

			_, err := getAll()
			require.NoError(t, err)

			typed, err := getTyped([]string{api.EventTypeLifecycle})
			require.NoError(t, err)

			events := typed.AddChannel(nil, 0)
			d.sync(t, client)
			d.send(t, api.EventTypeOperation, api.Operation{ID: "other"})
			d.send(t, api.EventTypeLifecycle, api.EventLifecycle{Action: "instance-created"})

			select {
			case event := <-events:
				require.Equal(t, api.EventTypeLifecycle, event.Type)
			case <-time.After(5 * time.Second):
				t.Fatal("No event reached the typed listener")
			}
		})
	}

	t.Run("filters-and-scope", func(t *testing.T) {
		d, client := newIssue423Daemon(t)

		_, err := client.GetEventsByType([]string{api.EventTypeLifecycle, api.EventTypeLogging})
		require.NoError(t, err)

		types := []string{api.EventTypeLogging, api.EventTypeLifecycle, api.EventTypeLogging}
		_, err = client.GetEventsByType(types)
		require.NoError(t, err)
		require.Equal(t, []string{api.EventTypeLogging, api.EventTypeLifecycle, api.EventTypeLogging}, types)

		_, err = client.GetEventsByType([]string{api.EventTypeLifecycle})
		require.NoError(t, err)

		_, err = client.GetEventsAllProjectsByType([]string{api.EventTypeLifecycle})
		require.NoError(t, err)

		d.sync(t, client)
		d.mu.Lock()
		streams := []string{}
		for _, stream := range d.streams {
			streams = append(streams, fmt.Sprintf("project=%q all=%v types=%v", stream.project, stream.allProjects, stream.types))
		}

		d.mu.Unlock()

		require.ElementsMatch(t, []string{
			`project="p423" all=false types=[lifecycle logging]`,
			`project="p423" all=false types=[lifecycle]`,
			`project="" all=true types=[lifecycle]`,
		}, streams)
	})

	t.Run("untyped-shared-by-operations", func(t *testing.T) {
		d, client := newIssue423Daemon(t)

		_, err := client.GetEvents()
		require.NoError(t, err)

		_, err = client.GetEventsByType(nil)
		require.NoError(t, err)

		_, err = client.GetEventsByType([]string{})
		require.NoError(t, err)

		require.NoError(t, d.runOperation(t, client))
		require.Equal(t, [][]string{nil}, d.filters())
	})

	t.Run("disconnect", func(t *testing.T) {
		_, client := newIssue423Daemon(t)

		untyped, err := client.GetEvents()
		require.NoError(t, err)

		typed, err := client.GetEventsByType([]string{api.EventTypeLifecycle})
		require.NoError(t, err)

		require.ElementsMatch(t, []*EventListener{untyped, typed}, issue423Listeners(client))
		typed.Disconnect()
		require.Equal(t, []*EventListener{untyped}, issue423Listeners(client))
	})
}
