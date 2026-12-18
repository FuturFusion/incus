package incus

import (
	"crypto/sha256"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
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

	// Image copies: the served image, the upload behaviour, the requests received and the test gates.
	image         []byte
	legacy        bool
	uploadAliases []string
	aliasPosts    []api.ImageAliasesPost
	aliases       map[string]bool
	events        []*websocket.Conn

	uploadGate  chan struct{}
	refreshGate chan struct{}
	refreshing  chan struct{}
	refreshOnce sync.Once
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
		aliases:   make(map[string]bool),
	}

	mux := http.NewServeMux()
	mux.HandleFunc("POST /1.0/", d.startOperation)
	mux.HandleFunc("GET /1.0/instances/{name}", d.getInstance)
	mux.HandleFunc("GET /1.0/operations/{id}/wait", d.waitOperation)
	mux.HandleFunc("GET /1.0/operations/{id}/websocket", d.connectOperation)
	mux.HandleFunc("DELETE /1.0/operations/{id}", d.cancelOperation)
	mux.HandleFunc("GET /1.0/images/{fingerprint}/export", d.exportImage)
	mux.HandleFunc("POST /1.0/images", d.uploadImage)
	mux.HandleFunc("POST /1.0/images/aliases", d.createImageAlias)
	mux.HandleFunc("GET /1.0/events", d.connectEvents)
	mux.HandleFunc("GET /1.0/operations/{id}", d.getOperation)

	srv := httptest.NewTLSServer(mux)

	t.Cleanup(func() {
		close(d.stop)

		if d.client != nil {
			d.client.Disconnect()
		}

		d.mu.Lock()
		conns := append(slices.Clone(d.conns), d.events...)
		d.mu.Unlock()

		for _, conn := range conns {
			_ = conn.Close()
		}

		srv.CloseClientConnections()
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
		close(d.released)
		events := slices.Clone(d.events)
		op := d.imageOperationLocked()
		d.mu.Unlock()

		for _, conn := range events {
			d.sendImageEvent(conn, op)
		}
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

// imageOperationLocked snapshots the image operation while d.mu is held.
func (d *fakeDaemon) imageOperationLocked() api.Operation {
	op := api.Operation{
		ID:         d.opID,
		Class:      api.OperationClassTask,
		Status:     api.Running.String(),
		StatusCode: api.Running,
	}

	select {
	case <-d.released:
		op.Status = api.Success.String()
		op.StatusCode = api.Success
		if d.result != "" {
			op.Status = api.Failure.String()
			op.StatusCode = api.Failure
			op.Err = d.result
		}

	default:
	}

	return op
}

// sendImageEvent sends a terminal snapshot without holding d.mu.
func (d *fakeDaemon) sendImageEvent(conn *websocket.Conn, op api.Operation) {
	data, err := json.Marshal(op)
	if err != nil {
		return
	}

	err = conn.SetWriteDeadline(time.Now().Add(copyTimeout))
	if err != nil {
		return
	}

	_ = conn.WriteJSON(api.Event{Type: "operation", Metadata: data})
}

// exportImage serves the image of the daemon as a unified image.
func (d *fakeDaemon) exportImage(w http.ResponseWriter, r *http.Request) {
	d.mu.Lock()
	data := slices.Clone(d.image)
	d.mu.Unlock()

	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Disposition", "attachment; filename=image.tar.xz")
	_, _ = w.Write(data)
}

// uploadImage starts the import of an uploaded image, creating its aliases from the upload unless the daemon is legacy.
func (d *fakeDaemon) uploadImage(w http.ResponseWriter, r *http.Request) {
	_, err := io.Copy(io.Discard, r.Body)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	if d.failPost {
		d.writeResponse(w, http.StatusInternalServerError, api.Response{Type: api.ErrorResponse, Code: http.StatusInternalServerError, Error: "Transfer refused"})
		return
	}

	values, err := url.ParseQuery(r.Header.Get("X-Incus-aliases"))
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	d.mu.Lock()
	d.uploadAliases = values["alias"]
	if !d.legacy {
		for _, name := range d.uploadAliases {
			d.aliases[name] = true
		}
	}

	d.opID = d.name + "-op"
	id := d.opID
	gate := d.uploadGate
	d.mu.Unlock()

	if gate != nil {
		select {
		case <-gate:
		case <-d.stop:
			return
		case <-r.Context().Done():
			return
		}
	}

	op := api.Operation{
		ID:         id,
		Class:      api.OperationClassTask,
		Status:     api.Running.String(),
		StatusCode: api.Running,
	}

	data, _ := json.Marshal(op)
	d.writeResponse(w, http.StatusAccepted, api.Response{Type: api.AsyncResponse, Status: api.OperationCreated.String(), StatusCode: int(api.OperationCreated), Operation: "/1.0/operations/" + id, Metadata: data})
}

// createImageAlias creates an image alias, refusing a name that already exists.
func (d *fakeDaemon) createImageAlias(w http.ResponseWriter, r *http.Request) {
	alias := api.ImageAliasesPost{}
	err := json.NewDecoder(r.Body).Decode(&alias)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	d.mu.Lock()
	d.aliasPosts = append(d.aliasPosts, alias)
	exists := d.aliases[alias.Name]
	if !exists {
		d.aliases[alias.Name] = true
	}

	d.mu.Unlock()

	if exists {
		d.writeResponse(w, http.StatusConflict, api.Response{Type: api.ErrorResponse, Code: http.StatusConflict, Error: fmt.Sprintf("Alias %q already exists", alias.Name)})
		return
	}

	d.writeMetadata(w, map[string]any{})
}

// connectEvents accepts an events connection, sending the result at once if the operation already finished.
func (d *fakeDaemon) connectEvents(w http.ResponseWriter, r *http.Request) {
	upgrader := websocket.Upgrader{}

	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}

	d.mu.Lock()
	select {
	case <-d.stop:
		d.mu.Unlock()
		_ = conn.Close()
		return
	default:
	}

	d.events = append(d.events, conn)
	op := d.imageOperationLocked()
	d.mu.Unlock()

	if op.StatusCode.IsFinal() {
		d.sendImageEvent(conn, op)
	}
}

// getOperation answers the state of the operation, holding the first request while the refresh gate is set.
func (d *fakeDaemon) getOperation(w http.ResponseWriter, r *http.Request) {
	d.waitingOnce.Do(func() { close(d.waiting) })

	first := false
	d.refreshOnce.Do(func() { first = true })

	d.mu.Lock()
	gate := d.refreshGate
	refreshing := d.refreshing
	d.mu.Unlock()

	if first && gate != nil {
		close(refreshing)

		select {
		case <-gate:
		case <-d.stop:
			return
		case <-r.Context().Done():
			return
		}
	}

	d.mu.Lock()
	op := d.imageOperationLocked()
	d.mu.Unlock()

	d.writeMetadata(w, op)
}

// setServer configures the cached server identity and capabilities before a copy starts.
func (d *fakeDaemon) setServer(name string, extensions ...string) {
	server := &api.Server{}
	server.APIExtensions = extensions
	server.Environment.ServerName = name
	d.client.server = server
}

// startImageRelay starts a copy with a fingerprint matching the exported bytes.
func startImageRelay(t *testing.T, source *fakeDaemon, target *fakeDaemon, aliases []api.ImageAlias, args ImageCopyArgs) (RemoteOperation, string) {
	t.Helper()

	data := []byte("issue-76 image")
	source.mu.Lock()
	source.image = data
	source.mu.Unlock()

	digest := sha256.Sum256(data)
	fingerprint := fmt.Sprintf("%x", digest)
	img := api.Image{
		Aliases:     aliases,
		Filename:    "image.tar.xz",
		Fingerprint: fingerprint,
		Type:        "container",
	}

	args.Mode = "relay"

	type result struct {
		rop RemoteOperation
		err error
	}

	results := make(chan result, 1)
	go func() {
		rop, err := target.client.CopyImage(source.client, img, &args)
		results <- result{rop: rop, err: err}
	}()

	select {
	case res := <-results:
		require.NoError(t, res.err)
		require.NotNil(t, res.rop)
		return res.rop, fingerprint
	case <-time.After(copyTimeout):
		t.Fatal("CopyImage did not return")
	}

	return nil, ""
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

// TestCopyImageRelayErrors checks that each asynchronous failure reaches the caller.
func TestCopyImageRelayErrors(t *testing.T) {
	tests := []struct {
		name      string
		failPost  bool
		legacy    bool
		aliases   []api.ImageAlias
		result    string
		wantError string
		status    int
	}{
		{
			name:      "upload-rejected",
			failPost:  true,
			wantError: "Failed to copy image: Transfer refused",
			status:    http.StatusInternalServerError,
		},
		{
			name:      "operation-fails",
			aliases:   []api.ImageAlias{{Name: "occupied-upload"}},
			result:    "Alias already exists: occupied-upload",
			wantError: "Failed to copy image: Alias already exists: occupied-upload",
		},
		{
			name:      "legacy-alias-conflict",
			legacy:    true,
			aliases:   []api.ImageAlias{{Name: "occupied-legacy"}, {Name: "second"}},
			wantError: "Failed to add alias: Alias \"occupied-legacy\" already exists",
			status:    http.StatusConflict,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			source := newFakeDaemon(t, "source", false)
			target := newFakeDaemon(t, "target", test.failPost)

			target.mu.Lock()
			target.legacy = test.legacy
			if test.legacy {
				target.aliases["occupied-legacy"] = true
			}

			target.mu.Unlock()

			extensions := []string{"image_create_aliases"}
			if !test.legacy {
				extensions = append(extensions, "image_import_alias")
			}

			target.setServer("target", extensions...)

			rop, fingerprint := startImageRelay(t, source, target, nil, ImageCopyArgs{Aliases: test.aliases})
			done := waitRemote(rop)
			if !test.failPost {
				requireClosed(t, target.waiting)
				target.finish(test.result)
			}

			err := requireDone(t, done)
			require.EqualError(t, err, test.wantError)
			if test.status != 0 {
				require.True(t, api.StatusErrorCheck(err, test.status))
			} else {
				cause := errors.Unwrap(err)
				require.NotNil(t, cause)
				require.EqualError(t, cause, test.result)
			}

			target.mu.Lock()
			posts := slices.Clone(target.aliasPosts)
			target.mu.Unlock()

			if test.legacy {
				require.Len(t, posts, 1)
				require.Equal(t, "occupied-legacy", posts[0].Name)
				require.Equal(t, fingerprint, posts[0].Target)
			} else {
				require.Empty(t, posts)
			}
		})
	}
}

// TestCopyImageRelayAliases checks alias handling on current and legacy servers.
func TestCopyImageRelayAliases(t *testing.T) {
	tests := []struct {
		name    string
		legacy  bool
		aliases bool
	}{
		{name: "no-aliases"},
		{name: "import-alias", aliases: true},
		{name: "legacy-aliases", legacy: true, aliases: true},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			source := newFakeDaemon(t, "source", false)
			target := newFakeDaemon(t, "target", false)

			target.mu.Lock()
			target.legacy = test.legacy
			target.mu.Unlock()

			extensions := []string{"image_create_aliases"}
			if !test.legacy {
				extensions = append(extensions, "image_import_alias")
			}

			target.setServer("target", extensions...)

			var sourceAliases []api.ImageAlias
			var wantAliases []string
			args := ImageCopyArgs{}
			if test.aliases {
				sourceAliases = []api.ImageAlias{{Name: "src-alias"}}
				wantAliases = []string{"src-alias", "extra-alias"}
				args.CopyAliases = true
				args.Aliases = []api.ImageAlias{{Name: "extra-alias"}}
			}

			rop, fingerprint := startImageRelay(t, source, target, sourceAliases, args)
			done := waitRemote(rop)
			requireClosed(t, target.waiting)
			requirePending(t, done)
			target.finish("")
			require.NoError(t, requireDone(t, done))

			target.mu.Lock()
			uploadAliases := slices.Clone(target.uploadAliases)
			posts := slices.Clone(target.aliasPosts)
			target.mu.Unlock()

			require.Equal(t, wantAliases, uploadAliases)
			if !test.legacy {
				require.Empty(t, posts)
				return
			}

			require.Len(t, posts, len(wantAliases))
			for i, alias := range posts {
				require.Equal(t, wantAliases[i], alias.Name)
				require.Equal(t, fingerprint, alias.Target)
			}
		})
	}
}

// TestCopyImageRelayHandlers checks forwarding before, during and after target publication.
func TestCopyImageRelayHandlers(t *testing.T) {
	source := newFakeDaemon(t, "source", false)
	target := newFakeDaemon(t, "target", false)
	target.setServer("target", "image_create_aliases", "image_import_alias")

	uploadGate := make(chan struct{})
	refreshGate := make(chan struct{})
	refreshing := make(chan struct{})
	target.mu.Lock()
	target.uploadGate = uploadGate
	target.refreshGate = refreshGate
	target.refreshing = refreshing
	target.mu.Unlock()

	rop, _ := startImageRelay(t, source, target, nil, ImageCopyArgs{})

	const marker = "relay-handler-marker"

	counts := [3]int{}
	handler := func(index int) func(api.Operation) {
		return func(event api.Operation) {
			if event.Description == marker {
				counts[index]++
			}
		}
	}

	_, err := rop.AddHandler(handler(0))
	require.NoError(t, err)

	close(uploadGate)
	requireClosed(t, refreshing)

	remote, ok := rop.(*remoteOperation)
	require.True(t, ok)

	locked := remote.handlerLock.TryLock()
	if locked {
		remote.handlerLock.Unlock()
		t.Error("Target publication and handler replay must hold the wrapper lock")
	}

	overlapStarted := make(chan struct{})
	overlapDone := make(chan error, 1)
	go func() {
		close(overlapStarted)
		_, err := rop.AddHandler(handler(1))
		overlapDone <- err
	}()

	requireClosed(t, overlapStarted)
	requirePending(t, overlapDone)

	close(refreshGate)
	require.NoError(t, requireDone(t, overlapDone))

	_, err = rop.AddHandler(handler(2))
	require.NoError(t, err)

	target.finish("")
	require.NoError(t, requireDone(t, waitRemote(rop)))

	remote.handlerLock.Lock()
	targetOp := remote.targetOp
	remote.handlerLock.Unlock()

	op, ok := targetOp.(*operation)
	require.True(t, ok)

	op.handlerLock.Lock()
	handlers := slices.Clone(op.handlers)
	id := op.ID
	op.handlerLock.Unlock()

	data, err := json.Marshal(api.Operation{ID: id, Description: marker})
	require.NoError(t, err)

	for _, entry := range handlers {
		entry.function(api.Event{Type: "operation", Metadata: data})
	}

	require.Equal(t, [3]int{1, 1, 1}, counts)
}
