package incus

import (
	"bytes"
	"encoding/json"
	"encoding/pem"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"testing"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/shared/api"
)

// rawUploadDaemon is a fake daemon starting a task operation for every upload and recording how the client waits on it.
type rawUploadDaemon struct {
	// eventsStatus, when set, answers the first eventsRefusals events requests (all if negative) with that error status.
	eventsStatus   int
	eventsRefusals int

	mu       sync.Mutex
	requests []string
	events   int
	conns    []*websocket.Conn
}

func (d *rawUploadDaemon) record(request string) {
	d.mu.Lock()
	defer d.mu.Unlock()

	d.requests = append(d.requests, request)
	if request == "events" {
		d.events++
	}
}

func (d *rawUploadDaemon) writeResponse(w http.ResponseWriter, code int, resp api.Response) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(resp)
}

func (d *rawUploadDaemon) writeOperation(w http.ResponseWriter, code int, status api.StatusCode) {
	op := api.Operation{ID: "upload", Class: api.OperationClassTask, Status: status.String(), StatusCode: status}

	if code == http.StatusAccepted {
		op.Metadata = map[string]any{"secret": "issue-285"}
		data, _ := json.Marshal(op)
		d.writeResponse(w, code, api.Response{Type: api.AsyncResponse, Status: api.OperationCreated.String(), StatusCode: int(api.OperationCreated), Operation: "/1.0/operations/upload", Metadata: data})
		return
	}

	data, _ := json.Marshal(op)
	d.writeResponse(w, code, api.Response{Type: api.SyncResponse, Status: api.Success.String(), StatusCode: int(api.Success), Metadata: data})
}

// newRawUploadDaemon starts the fake daemon and connects a client to it.
func newRawUploadDaemon(t *testing.T, skipEvents bool, eventsStatus int, eventsRefusals int) (*rawUploadDaemon, *ProtocolIncus) {
	t.Helper()

	d := &rawUploadDaemon{eventsStatus: eventsStatus, eventsRefusals: eventsRefusals}

	mux := http.NewServeMux()
	mux.HandleFunc("POST /1.0/", func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		d.record("upload")
		d.writeOperation(w, http.StatusAccepted, api.Running)
	})

	mux.HandleFunc("GET /1.0/events", func(w http.ResponseWriter, r *http.Request) {
		d.record("events")

		d.mu.Lock()
		refuse := d.eventsStatus != 0 && (d.eventsRefusals < 0 || d.events <= d.eventsRefusals)
		d.mu.Unlock()

		if refuse {
			d.writeResponse(w, d.eventsStatus, api.Response{Type: api.ErrorResponse, Code: d.eventsStatus, Error: http.StatusText(d.eventsStatus)})
			return
		}

		conn, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
		if err != nil {
			return
		}

		d.mu.Lock()
		d.conns = append(d.conns, conn)
		d.mu.Unlock()
	})

	mux.HandleFunc("GET /1.0/operations/{id}/wait", func(w http.ResponseWriter, r *http.Request) {
		d.record("wait")
		d.writeOperation(w, http.StatusOK, api.Success)
	})

	mux.HandleFunc("GET /1.0/operations/{id}", func(w http.ResponseWriter, r *http.Request) {
		d.writeOperation(w, http.StatusOK, api.Success)
	})

	srv := httptest.NewTLSServer(mux)
	cert := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw})

	client, err := ConnectIncus(srv.URL, &ConnectionArgs{TLSServerCert: string(cert), SkipGetEvents: skipEvents, SkipGetServer: true, HTTPClient: &http.Client{Timeout: copyTimeout}})
	require.NoError(t, err)

	protocol, ok := client.(*ProtocolIncus)
	require.True(t, ok)

	t.Cleanup(func() {
		protocol.Disconnect()

		d.mu.Lock()
		for _, conn := range d.conns {
			_ = conn.Close()
		}

		d.mu.Unlock()

		srv.CloseClientConnections()
		srv.Close()
	})

	return d, protocol
}

// TestRawUploadEvents checks that raw uploads honour SkipGetEvents and wait through the API when events are forbidden.
func TestRawUploadEvents(t *testing.T) {
	uploads := []struct {
		name string

		// subscribeFirst is set for queryOperation, which connects to events before sending its request.
		subscribeFirst bool
		upload         func(c *ProtocolIncus, body io.Reader) (Operation, error)
	}{
		{name: "image", upload: func(c *ProtocolIncus, body io.Reader) (Operation, error) {
			return c.CreateImage(api.ImagesPost{}, &ImageCreateArgs{MetaFile: body, MetaName: "image.tar.xz"})
		}},
		{name: "instance", upload: func(c *ProtocolIncus, body io.Reader) (Operation, error) {
			return c.CreateInstanceFromBackup(InstanceBackupArgs{BackupFile: body, Name: "c1"})
		}},
		{name: "bucket", upload: func(c *ProtocolIncus, body io.Reader) (Operation, error) {
			return c.CreateStoragePoolBucketFromBackup("pool", StoragePoolBucketBackupArgs{BackupFile: body, Name: "b1"})
		}},
		{name: "volume", upload: func(c *ProtocolIncus, body io.Reader) (Operation, error) {
			return c.CreateStoragePoolVolumeFromBackup("pool", StorageVolumeBackupArgs{BackupFile: body, Name: "v1"})
		}},
		{name: "iso", upload: func(c *ProtocolIncus, body io.Reader) (Operation, error) {
			return c.CreateStoragePoolVolumeFromISO("pool", StorageVolumeBackupArgs{BackupFile: body, Name: "i1"})
		}},
		// Control: an import without overrides goes through queryOperation.
		{name: "query", subscribeFirst: true, upload: func(c *ProtocolIncus, body io.Reader) (Operation, error) {
			return c.CreateInstanceFromBackup(InstanceBackupArgs{BackupFile: body})
		}},
	}

	modes := []struct {
		name           string
		skipEvents     bool
		eventsStatus   int
		eventsRefusals int
		events         int
		waits          int
	}{
		{name: "skip", skipEvents: true, waits: 1},
		{name: "forbidden", eventsStatus: http.StatusForbidden, eventsRefusals: -1, events: 1, waits: 1},
		{name: "unavailable", eventsStatus: http.StatusServiceUnavailable, eventsRefusals: 1, events: 2},
		{name: "allowed", events: 1},
	}

	for _, mode := range modes {
		for _, upload := range uploads {
			t.Run(mode.name+"_"+upload.name, func(t *testing.T) {
				d, client := newRawUploadDaemon(t, mode.skipEvents, mode.eventsStatus, mode.eventsRefusals)

				op, err := upload.upload(client, bytes.NewReader([]byte("issue-285 upload")))
				require.NoError(t, err)
				require.Equal(t, "issue-285", op.Get().Metadata["secret"])

				done := make(chan error, 1)
				go func() {
					done <- op.Wait()
				}()

				require.NoError(t, requireDone(t, done))

				// Only queryOperation connects to events before its request.
				want := []string{"upload"}
				for range mode.events {
					want = append(want, "events")
				}

				for range mode.waits {
					want = append(want, "wait")
				}

				if upload.subscribeFirst && mode.events > 0 {
					want[0], want[1] = want[1], want[0]
				}

				d.mu.Lock()
				requests := slices.Clone(d.requests)
				d.mu.Unlock()

				require.Equal(t, want, requests)
				require.Equal(t, mode.skipEvents, client.getSkipEvents())

				// The finished operation leaves no event listener behind.
				client.eventListenersLock.Lock()
				listeners := 0
				for _, entries := range client.eventListeners {
					listeners += len(entries)
				}

				client.eventListenersLock.Unlock()
				require.Zero(t, listeners)

				// Operations waiting through the API refuse event handlers.
				if mode.waits > 0 {
					_, err = op.AddHandler(func(api.Operation) {})
					require.EqualError(t, err, "Cannot add handler, client operation does not support event listeners")
				}
			})
		}
	}
}
