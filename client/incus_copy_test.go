package incus

import (
	"encoding/json"
	"encoding/pem"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/shared/api"
)

const (
	// copyPendingWindow is how long a copy has to stay unfinished to count as still waiting.
	copyPendingWindow = 300 * time.Millisecond

	// copyTimeout bounds every wait for something that is expected to happen.
	copyTimeout = 10 * time.Second
)

// fakeDaemon is a minimal Incus API server whose single operation runs until the test finishes it.
type fakeDaemon struct {
	name     string
	client   *ProtocolIncus
	failPost bool

	mu    sync.Mutex
	opID  string
	conns []*websocket.Conn

	result     string
	released   chan struct{}
	finishOnce sync.Once

	waiting     chan struct{}
	waitingOnce sync.Once

	replied     chan struct{}
	repliedOnce sync.Once

	cancelled chan string
	stop      chan struct{}
}

// newFakeDaemon starts a fake daemon (refusing to start operations if failPost is set) and connects a client to it.
func newFakeDaemon(t *testing.T, name string, failPost bool) *fakeDaemon {
	t.Helper()

	d := &fakeDaemon{
		name:      name,
		failPost:  failPost,
		released:  make(chan struct{}),
		waiting:   make(chan struct{}),
		replied:   make(chan struct{}),
		cancelled: make(chan string, 10),
		stop:      make(chan struct{}),
	}

	mux := http.NewServeMux()
	mux.HandleFunc("POST /1.0/", d.startOperation)
	mux.HandleFunc("GET /1.0/instances/{name}", d.getInstance)
	mux.HandleFunc("GET /1.0/operations/{id}/wait", d.waitOperation)
	mux.HandleFunc("GET /1.0/operations/{id}/websocket", d.connectOperation)
	mux.HandleFunc("DELETE /1.0/operations/{id}", d.cancelOperation)

	srv := httptest.NewTLSServer(mux)

	t.Cleanup(func() {
		close(d.stop)

		d.mu.Lock()
		for _, conn := range d.conns {
			_ = conn.Close()
		}

		d.mu.Unlock()

		srv.Close()
	})

	cert := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw})

	client, err := ConnectIncus(srv.URL, &ConnectionArgs{TLSServerCert: string(cert), SkipGetEvents: true, SkipGetServer: true})
	require.NoError(t, err)

	protocol, ok := client.(*ProtocolIncus)
	require.True(t, ok)

	d.client = protocol

	return d
}

// finish ends the operation of the daemon, with a failure unless result is empty.
func (d *fakeDaemon) finish(result string) {
	d.finishOnce.Do(func() {
		d.mu.Lock()
		d.result = result
		d.mu.Unlock()

		close(d.released)
	})
}

// operationID returns the ID of the operation the daemon started.
func (d *fakeDaemon) operationID() string {
	d.mu.Lock()
	defer d.mu.Unlock()

	return d.opID
}

func (d *fakeDaemon) writeResponse(w http.ResponseWriter, code int, resp api.Response) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(resp)
}

func (d *fakeDaemon) writeMetadata(w http.ResponseWriter, metadata any) {
	data, _ := json.Marshal(metadata)
	d.writeResponse(w, http.StatusOK, api.Response{Type: api.SyncResponse, Status: api.Success.String(), StatusCode: int(api.Success), Metadata: data})
}

// startOperation starts a running operation offering a control websocket, for any creation or migration.
func (d *fakeDaemon) startOperation(w http.ResponseWriter, r *http.Request) {
	if d.failPost {
		d.writeResponse(w, http.StatusInternalServerError, api.Response{Type: api.ErrorResponse, Code: http.StatusInternalServerError, Error: "Transfer refused"})
		return
	}

	id := d.name + "-op"

	d.mu.Lock()
	d.opID = id
	d.mu.Unlock()

	op := api.Operation{
		ID:         id,
		Class:      api.OperationClassWebsocket,
		Status:     api.Running.String(),
		StatusCode: api.Running,
		Metadata:   map[string]any{api.SecretNameControl: "secret"},
	}

	data, _ := json.Marshal(op)
	d.writeResponse(w, http.StatusAccepted, api.Response{Type: api.AsyncResponse, Status: api.OperationCreated.String(), StatusCode: int(api.OperationCreated), Operation: "/1.0/operations/" + id, Metadata: data})
}

func (d *fakeDaemon) getInstance(w http.ResponseWriter, r *http.Request) {
	d.writeMetadata(w, api.Instance{Name: r.PathValue("name"), Type: string(api.InstanceTypeContainer), Status: api.Stopped.String(), StatusCode: api.Stopped})
}

// waitOperation answers once the test has finished the operation.
func (d *fakeDaemon) waitOperation(w http.ResponseWriter, r *http.Request) {
	d.waitingOnce.Do(func() { close(d.waiting) })

	result := "Fake daemon stopped"

	select {
	case <-d.released:
		d.mu.Lock()
		result = d.result
		d.mu.Unlock()
	case <-d.stop:
	case <-r.Context().Done():
		return
	}

	op := api.Operation{ID: r.PathValue("id"), Status: api.Success.String(), StatusCode: api.Success}
	if result != "" {
		op.Status = api.Failure.String()
		op.StatusCode = api.Failure
		op.Err = result
	}

	d.writeMetadata(w, op)

	flusher, ok := w.(http.Flusher)
	if ok {
		flusher.Flush()
	}

	d.repliedOnce.Do(func() { close(d.replied) })
}

// connectOperation accepts the websockets of the operation, used by relay transfers.
func (d *fakeDaemon) connectOperation(w http.ResponseWriter, r *http.Request) {
	upgrader := websocket.Upgrader{}

	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}

	d.mu.Lock()
	defer d.mu.Unlock()

	// A connection arriving after the cleanup has closed the others is closed straight away.
	select {
	case <-d.stop:
		_ = conn.Close()
		return
	default:
	}

	d.conns = append(d.conns, conn)
}

func (d *fakeDaemon) cancelOperation(w http.ResponseWriter, r *http.Request) {
	select {
	case d.cancelled <- r.PathValue("id"):
	default:
	}

	d.writeMetadata(w, map[string]any{})
}

// copyTest is a copy between two servers through one of the client functions.
type copyTest struct {
	kind string
	mode string
}

func copyTests() []copyTest {
	tests := []copyTest{}
	for _, kind := range []string{"instance", "snapshot", "volume"} {
		for _, mode := range []string{"pull", "push", "relay"} {
			tests = append(tests, copyTest{kind: kind, mode: mode})
		}
	}

	return tests
}

// start begins the copy from the source daemon to the target daemon.
func (c copyTest) start(t *testing.T, source *fakeDaemon, target *fakeDaemon) RemoteOperation {
	t.Helper()

	var rop RemoteOperation
	var err error

	switch c.kind {
	case "instance":
		rop, err = target.client.CopyInstance(source.client, api.Instance{Name: "c1", Type: string(api.InstanceTypeContainer)}, &InstanceCopyArgs{Mode: c.mode})
	case "snapshot":
		rop, err = target.client.CopyInstanceSnapshot(source.client, "c1", api.InstanceSnapshot{Name: "snap0"}, &InstanceSnapshotCopyArgs{Name: "c2", Mode: c.mode})
	case "volume":
		rop, err = target.client.CopyStoragePoolVolume("default", source.client, "default", api.StorageVolume{Name: "vol1", Type: "custom"}, &StoragePoolVolumeCopyArgs{Mode: c.mode})
	default:
		t.Fatalf("Unknown copy kind %q", c.kind)
	}

	require.NoError(t, err)

	return rop
}

// waitRemote returns a channel receiving the result of the remote operation.
func waitRemote(rop RemoteOperation) <-chan error {
	ch := make(chan error, 1)

	go func() {
		ch <- rop.Wait()
	}()

	return ch
}

// requirePending fails the test if the remote operation finishes within copyPendingWindow.
func requirePending(t *testing.T, done <-chan error) {
	t.Helper()

	select {
	case err := <-done:
		t.Fatalf("The copy finished while an operation was still running (err=%v)", err)
	case <-time.After(copyPendingWindow):
	}
}

// requireDone returns the result of the remote operation, failing the test if it doesn't finish.
func requireDone(t *testing.T, done <-chan error) error {
	t.Helper()

	select {
	case err := <-done:
		return err
	case <-time.After(copyTimeout):
		t.Fatal("The copy didn't finish")
	}

	return nil
}

// requireClosed fails the test if the channel isn't closed in time.
func requireClosed(t *testing.T, ch <-chan struct{}) {
	t.Helper()

	select {
	case <-ch:
	case <-time.After(copyTimeout):
		t.Fatal("Timed out")
	}
}

// TestCopyWaitsForBothOperations checks that a copy doesn't succeed while either of its operations still runs.
func TestCopyWaitsForBothOperations(t *testing.T) {
	for _, c := range copyTests() {
		for _, sourceFirst := range []bool{true, false} {
			name := c.kind + "/" + c.mode + "/target-first"
			if sourceFirst {
				name = c.kind + "/" + c.mode + "/source-first"
			}

			t.Run(name, func(t *testing.T) {
				source := newFakeDaemon(t, "source", false)
				target := newFakeDaemon(t, "target", false)

				first, last := target, source
				if sourceFirst {
					first, last = source, target
				}

				done := waitRemote(c.start(t, source, target))

				// Let the client receive the first success before checking it still waits.
				first.finish("")
				requireClosed(t, first.replied)
				requirePending(t, done)

				last.finish("Late failure")
				require.ErrorContains(t, requireDone(t, done), "Late failure")
			})
		}
	}
}

// TestCopyReportsFirstFailure checks that a failure on either side ends the copy straight away.
func TestCopyReportsFirstFailure(t *testing.T) {
	for _, c := range copyTests() {
		for _, sourceFails := range []bool{true, false} {
			name := c.kind + "/" + c.mode + "/target-fails"
			if sourceFails {
				name = c.kind + "/" + c.mode + "/source-fails"
			}

			t.Run(name, func(t *testing.T) {
				source := newFakeDaemon(t, "source", false)
				target := newFakeDaemon(t, "target", false)

				failing, other := target, source
				if sourceFails {
					failing, other = source, target
				}

				rop := c.start(t, source, target)
				done := waitRemote(rop)

				// Both operations are being waited for when the first one fails.
				requireClosed(t, failing.waiting)
				requireClosed(t, other.waiting)

				failing.finish("First failure")
				require.ErrorContains(t, requireDone(t, done), "First failure")

				// The result of the other operation doesn't change the outcome.
				other.finish("Second failure")
				requireClosed(t, other.replied)
				require.ErrorContains(t, rop.Wait(), "First failure")
			})
		}
	}
}

// TestCopyBothOperationsSucceed checks that a copy succeeds once both of its operations have succeeded.
func TestCopyBothOperationsSucceed(t *testing.T) {
	for _, c := range copyTests() {
		t.Run(c.kind+"/"+c.mode, func(t *testing.T) {
			source := newFakeDaemon(t, "source", false)
			target := newFakeDaemon(t, "target", false)

			done := waitRemote(c.start(t, source, target))

			source.finish("")
			target.finish("")
			require.NoError(t, requireDone(t, done))
		})
	}
}

// TestCopyStorageVolumeRemoteOperationTarget checks that a storage volume copy exposes the operation it drives.
func TestCopyStorageVolumeRemoteOperationTarget(t *testing.T) {
	for _, mode := range []string{"pull", "push"} {
		t.Run(mode, func(t *testing.T) {
			source := newFakeDaemon(t, "source", false)
			target := newFakeDaemon(t, "target", false)

			rop := copyTest{kind: "volume", mode: mode}.start(t, source, target)

			// The client drives the creation on the target when pulling and the migration on the source when pushing.
			driven := target
			if mode == "push" {
				driven = source
			}

			// The client waits for the driven operation once it is associated with the copy.
			requireClosed(t, driven.waiting)

			opAPI, err := rop.GetTarget()
			require.NoError(t, err)
			require.Equal(t, driven.operationID(), opAPI.ID)

			// The driven operation can be read while the copy finishes.
			done := waitRemote(rop)
			ticker := time.NewTicker(time.Millisecond)
			defer ticker.Stop()
			timeout := time.NewTimer(copyTimeout)
			defer timeout.Stop()

			source.finish("")
			target.finish("")

			for {
				opAPI, err = rop.GetTarget()
				require.NoError(t, err)
				require.Equal(t, driven.operationID(), opAPI.ID)

				select {
				case err := <-done:
					require.NoError(t, err)
					return
				case <-timeout.C:
					t.Fatal("The copy didn't finish")
				case <-ticker.C:
				}
			}
		})
	}
}

// recordingOperation is an operation recording its handlers, its Wait blocks until it is released.
type recordingOperation struct {
	Operation

	id string

	mu       sync.Mutex
	handlers []func(api.Operation)

	waiting     chan struct{}
	waitingOnce sync.Once

	released    chan struct{}
	releaseOnce sync.Once
}

func (o *recordingOperation) AddHandler(function func(api.Operation)) (*EventTarget, error) {
	o.mu.Lock()
	defer o.mu.Unlock()

	o.handlers = append(o.handlers, function)

	return &EventTarget{}, nil
}

func (o *recordingOperation) Cancel() error {
	return nil
}

func (o *recordingOperation) Get() api.Operation {
	return api.Operation{ID: o.id}
}

func (o *recordingOperation) Wait() error {
	o.waitingOnce.Do(func() { close(o.waiting) })
	<-o.released

	return nil
}

func (o *recordingOperation) release() {
	o.releaseOnce.Do(func() { close(o.released) })
}

// gatedVolumeSource is a source server whose storage volume migration request is held until released.
type gatedVolumeSource struct {
	*ProtocolIncus

	op       *recordingOperation
	gate     chan struct{}
	gateOnce sync.Once
}

func (s *gatedVolumeSource) MigrateStoragePoolVolume(pool string, volume api.StorageVolumePost) (Operation, error) {
	<-s.gate

	return s.op, nil
}

func (s *gatedVolumeSource) open() {
	s.gateOnce.Do(func() { close(s.gate) })
}

// TestCopyStorageVolumeRemoteOperationHandlers checks that handlers added before or after the start reach the operation.
func TestCopyStorageVolumeRemoteOperationHandlers(t *testing.T) {
	source := newFakeDaemon(t, "source", false)
	target := newFakeDaemon(t, "target", false)

	op := &recordingOperation{id: "source-op", waiting: make(chan struct{}), released: make(chan struct{})}
	gated := &gatedVolumeSource{ProtocolIncus: source.client, op: op, gate: make(chan struct{})}
	t.Cleanup(gated.open)
	t.Cleanup(op.release)

	rop, err := target.client.CopyStoragePoolVolume("default", gated, "default", api.StorageVolume{Name: "vol1", Type: "custom"}, &StoragePoolVolumeCopyArgs{Mode: "push"})
	require.NoError(t, err)

	before := 0
	_, err = rop.AddHandler(func(api.Operation) { before++ })
	require.NoError(t, err)

	gated.open()
	requireClosed(t, op.waiting)

	after := 0
	_, err = rop.AddHandler(func(api.Operation) { after++ })
	require.NoError(t, err)

	op.mu.Lock()
	handlers := slices.Clone(op.handlers)
	op.mu.Unlock()

	for _, handler := range handlers {
		handler(api.Operation{})
	}

	require.Equal(t, 1, before)
	require.Equal(t, 1, after)

	opAPI, err := rop.GetTarget()
	require.NoError(t, err)
	require.Equal(t, "source-op", opAPI.ID)

	op.release()
	target.finish("")
	require.NoError(t, requireDone(t, waitRemote(rop)))
}

// TestCopyCancelsPeerOnFailure checks that the peer operation is cancelled when the driven side can't start.
func TestCopyCancelsPeerOnFailure(t *testing.T) {
	tests := []struct {
		copyTest
		sourceFails bool
	}{
		{copyTest: copyTest{kind: "snapshot", mode: "push"}, sourceFails: true},
		{copyTest: copyTest{kind: "volume", mode: "push"}, sourceFails: true},
		{copyTest: copyTest{kind: "volume", mode: "pull"}, sourceFails: false},
	}

	for _, test := range tests {
		t.Run(test.kind+"/"+test.mode, func(t *testing.T) {
			source := newFakeDaemon(t, "source", test.sourceFails)
			target := newFakeDaemon(t, "target", !test.sourceFails)

			peer := source
			if test.sourceFails {
				peer = target
			}

			rop := test.start(t, source, target)
			require.ErrorContains(t, requireDone(t, waitRemote(rop)), "Transfer refused")

			select {
			case id := <-peer.cancelled:
				require.Equal(t, peer.operationID(), id)
			case <-time.After(copyTimeout):
				t.Fatal("The operation on the other server wasn't cancelled")
			}
		})
	}
}

// TestTryCreateInstanceWithoutPeer checks that a creation without a source operation ends with the creation.
func TestTryCreateInstanceWithoutPeer(t *testing.T) {
	for _, result := range []string{"", "Creation failed"} {
		t.Run("result="+result, func(t *testing.T) {
			target := newFakeDaemon(t, "target", false)

			rop, err := target.client.tryCreateInstance(api.InstancesPost{Name: "c1", Source: api.InstanceSource{Type: "image", Fingerprint: "abcdef"}}, []string{"https://images.example.com"}, nil)
			require.NoError(t, err)

			done := waitRemote(rop)
			requirePending(t, done)

			target.finish(result)

			err = requireDone(t, done)
			if result == "" {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, result)
			}
		})
	}
}
