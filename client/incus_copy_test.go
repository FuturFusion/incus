package incus

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"maps"
	"mime"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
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

	// Relay temporary files and metadata: split exports, the gate before the upload body is read, the recorded upload.
	rootfs        []byte
	uploadEntered chan struct{}
	enteredOnce   sync.Once
	bodyGate      chan struct{}
	uploadHeaders http.Header
	uploadParts   [][]byte

	// The imported image: its fingerprint, its record, the requests after the upload and the injected failures.
	fingerprint       string
	importFingerprint string
	noFingerprint     bool
	record            *api.Image
	recordVersion     int
	imagePuts         []relayImagePut
	aliasPuts         []relayAliasPut
	requests          []string
	waits             int
	failImageGet      int
	failImagePut      int
	failAliasPut      int
}

// relayImagePut is an image update received by the fake daemon.
type relayImagePut struct {
	ifMatch string
	put     api.ImagePut
}

// relayAliasPut is an alias update received by the fake daemon.
type relayAliasPut struct {
	name string
	put  api.ImageAliasesEntryPut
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

		uploadEntered: make(chan struct{}),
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
	mux.HandleFunc("GET /1.0/images/{fingerprint}", d.getImage)
	mux.HandleFunc("PUT /1.0/images/{fingerprint}", d.putImage)
	mux.HandleFunc("PUT /1.0/images/aliases/{name}", d.putImageAlias)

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
		d.requests = append(d.requests, "finish")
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
	d.mu.Lock()
	d.waits++
	d.mu.Unlock()

	d.waitingOnce.Do(func() { close(d.waiting) })

	result := "Fake daemon stopped"
	var metadata map[string]any

	select {
	case <-d.released:
		d.mu.Lock()
		result = d.result
		metadata = d.imageMetadataLocked()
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
	} else {
		op.Metadata = metadata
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
		op.Metadata = d.imageMetadataLocked()
		if d.result != "" {
			op.Status = api.Failure.String()
			op.StatusCode = api.Failure
			op.Err = d.result
			op.Metadata = nil
		}

	default:
	}

	return op
}

// imageMetadataLocked returns the metadata of a successful image import while d.mu is held, as the server sets it.
func (d *fakeDaemon) imageMetadataLocked() map[string]any {
	if d.fingerprint == "" || d.noFingerprint {
		return nil
	}

	return map[string]any{"fingerprint": d.fingerprint}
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

// exportImage serves the image of the daemon as a unified image, or as a split image when it has a rootfs.
func (d *fakeDaemon) exportImage(w http.ResponseWriter, r *http.Request) {
	d.mu.Lock()
	data := slices.Clone(d.image)
	rootfs := slices.Clone(d.rootfs)
	d.mu.Unlock()

	if rootfs != nil {
		body := &bytes.Buffer{}
		writer := multipart.NewWriter(body)
		for _, part := range []struct {
			field string
			name  string
			data  []byte
		}{{field: "metadata", name: "meta.tar.xz", data: data}, {field: "rootfs", name: "rootfs.squashfs", data: rootfs}} {
			fw, err := writer.CreateFormFile(part.field, part.name)
			if err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}

			_, err = fw.Write(part.data)
			if err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
		}

		err := writer.Close()
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}

		w.Header().Set("Content-Type", writer.FormDataContentType())
		_, _ = w.Write(body.Bytes())
		return
	}

	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Disposition", "attachment; filename=image.tar.xz")
	_, _ = w.Write(data)
}

// uploadImage starts the import of an uploaded image, creating its aliases from the upload unless the daemon is legacy.
func (d *fakeDaemon) uploadImage(w http.ResponseWriter, r *http.Request) {
	d.mu.Lock()
	d.uploadHeaders = r.Header.Clone()
	d.requests = append(d.requests, r.Method+" "+r.URL.Path)
	bodyGate := d.bodyGate
	d.mu.Unlock()

	d.enteredOnce.Do(func() { close(d.uploadEntered) })

	if bodyGate != nil {
		select {
		case <-bodyGate:
		case <-d.stop:
			return
		case <-r.Context().Done():
			return
		}
	}

	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	parts, err := relayUploadParts(r.Header.Get("Content-Type"), body)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	// The server's fingerprint covers the metadata and then the rootfs contents.
	hash := sha256.New()
	for _, part := range parts {
		_, _ = hash.Write(part)
	}

	d.mu.Lock()
	d.uploadParts = parts
	d.fingerprint = fmt.Sprintf("%x", hash.Sum(nil))
	if d.importFingerprint != "" {
		d.fingerprint = d.importFingerprint
	}

	d.mu.Unlock()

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
	d.requests = append(d.requests, r.Method+" "+r.URL.Path)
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

// writeFailure answers a request with an error of the given status.
func (d *fakeDaemon) writeFailure(w http.ResponseWriter, status int) {
	d.writeResponse(w, status, api.Response{Type: api.ErrorResponse, Code: status, Error: http.StatusText(status)})
}

// recordETagLocked returns the ETag of the image record while d.mu is held.
func (d *fakeDaemon) recordETagLocked() string {
	return fmt.Sprintf("record-%d", d.recordVersion)
}

// getImage serves the image record with its ETag.
func (d *fakeDaemon) getImage(w http.ResponseWriter, r *http.Request) {
	d.mu.Lock()
	d.requests = append(d.requests, r.Method+" "+r.URL.Path)
	status := d.failImageGet
	var record api.Image
	found := d.record != nil && d.record.Fingerprint == r.PathValue("fingerprint")
	if found {
		record = *d.record
		record.Properties = maps.Clone(d.record.Properties)
		record.Profiles = slices.Clone(d.record.Profiles)
	}

	etag := d.recordETagLocked()
	d.mu.Unlock()

	if status != 0 {
		d.writeFailure(w, status)
		return
	}

	if !found {
		d.writeResponse(w, http.StatusNotFound, api.Response{Type: api.ErrorResponse, Code: http.StatusNotFound, Error: "Image not found"})
		return
	}

	w.Header().Set("ETag", etag)
	d.writeMetadata(w, record)
}

// putImage replaces the writable fields of the image record as the server does, refusing a stale ETag.
func (d *fakeDaemon) putImage(w http.ResponseWriter, r *http.Request) {
	put := api.ImagePut{}
	err := json.NewDecoder(r.Body).Decode(&put)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	d.mu.Lock()
	d.requests = append(d.requests, r.Method+" "+r.URL.Path)
	d.imagePuts = append(d.imagePuts, relayImagePut{ifMatch: r.Header.Get("If-Match"), put: put})
	status := d.applyImagePutLocked(r, put)
	d.mu.Unlock()

	if status != http.StatusOK {
		d.writeFailure(w, status)
		return
	}

	d.writeMetadata(w, map[string]any{})
}

// applyImagePutLocked applies an image update to the record while d.mu is held, returning the answer's status.
func (d *fakeDaemon) applyImagePutLocked(r *http.Request, put api.ImagePut) int {
	if d.failImagePut != 0 {
		return d.failImagePut
	}

	if d.record == nil || d.record.Fingerprint != r.PathValue("fingerprint") {
		return http.StatusNotFound
	}

	match := r.Header.Get("If-Match")
	if match != "" && match != d.recordETagLocked() {
		return http.StatusPreconditionFailed
	}

	d.record.Properties = put.Properties
	if !put.ExpiresAt.IsZero() {
		d.record.ExpiresAt = put.ExpiresAt
	}

	d.record.Public = put.Public
	d.record.AutoUpdate = put.AutoUpdate
	d.record.Profiles = put.Profiles
	if put.Profiles == nil {
		d.record.Profiles = []string{"default"}
	}

	d.recordVersion++

	return http.StatusOK
}

// putImageAlias records an alias update.
func (d *fakeDaemon) putImageAlias(w http.ResponseWriter, r *http.Request) {
	put := api.ImageAliasesEntryPut{}
	err := json.NewDecoder(r.Body).Decode(&put)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	d.mu.Lock()
	d.requests = append(d.requests, r.Method+" "+r.URL.Path)
	d.aliasPuts = append(d.aliasPuts, relayAliasPut{name: r.PathValue("name"), put: put})
	status := d.failAliasPut
	d.mu.Unlock()

	if status != 0 {
		d.writeFailure(w, status)
		return
	}

	d.writeMetadata(w, map[string]any{})
}

// relayUploadParts decodes an image upload into its metadata and rootfs contents.
func relayUploadParts(contentType string, body []byte) ([][]byte, error) {
	mediaType, params, err := mime.ParseMediaType(contentType)
	if err != nil || mediaType != "multipart/form-data" {
		return [][]byte{body}, nil
	}

	parts := [][]byte{}
	reader := multipart.NewReader(bytes.NewReader(body), params["boundary"])
	for {
		part, err := reader.NextPart()
		if errors.Is(err, io.EOF) {
			return parts, nil
		}

		if err != nil {
			return nil, err
		}

		data, err := io.ReadAll(part)
		if err != nil {
			return nil, err
		}

		parts = append(parts, data)
	}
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

	// Handler forwarding needs the events listener, which the fixture's clients skip by default.
	target.client.skipEvents = false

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

// relayTempSource is an image source that records the temporary files a relay copy downloads into.
type relayTempSource struct {
	ImageServer

	mu    sync.Mutex
	files []*os.File
	names []string
	err   error
}

// GetImageFile records the target files, then fails with the configured error or downloads the image.
func (s *relayTempSource) GetImageFile(fingerprint string, req ImageFileRequest) (*ImageFileResponse, error) {
	s.mu.Lock()
	for _, target := range []io.ReadWriteSeeker{req.MetaFile, req.RootfsFile} {
		file, ok := target.(*os.File)
		if ok {
			s.files = append(s.files, file)
			s.names = append(s.names, file.Name())
		}
	}

	err := s.err
	s.mu.Unlock()

	if err != nil {
		return nil, err
	}

	return s.ImageServer.GetImageFile(fingerprint, req)
}

// recorded returns the recorded files and their names.
func (s *relayTempSource) recorded() ([]*os.File, []string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	return slices.Clone(s.files), slices.Clone(s.names)
}

// closeFiles closes the recorded files at the end of a test.
func (s *relayTempSource) closeFiles() {
	files, _ := s.recorded()
	for _, file := range files {
		_ = file.Close()
	}
}

// requireRelayFilesReleased checks that both temporary files of a relay copy are closed and removed.
func requireRelayFilesReleased(t *testing.T, source *relayTempSource) {
	t.Helper()

	files, names := source.recorded()
	require.Len(t, files, 2)

	for i, file := range files {
		_, err := file.Stat()
		require.ErrorIs(t, err, os.ErrClosed, "Temporary file %q is still open", names[i])

		_, err = os.Stat(names[i])
		require.ErrorIs(t, err, os.ErrNotExist, "Temporary file %q still exists", names[i])
	}
}

// startImageRelayFrom starts a relay copy from any image server, failing the test if CopyImage doesn't return.
func startImageRelayFrom(t *testing.T, target *fakeDaemon, source ImageServer, image api.Image, args ImageCopyArgs) (RemoteOperation, error) {
	t.Helper()

	args.Mode = "relay"

	type result struct {
		rop RemoteOperation
		err error
	}

	results := make(chan result, 1)
	go func() {
		rop, err := target.client.CopyImage(source, image, &args)
		results <- result{rop: rop, err: err}
	}()

	select {
	case res := <-results:
		return res.rop, res.err
	case <-time.After(copyTimeout):
		t.Fatal("CopyImage did not return")
	}

	return nil, errors.New("CopyImage did not return")
}

// requestsAfterImport returns the requests a daemon received after its import operation finished.
func requestsAfterImport(t *testing.T, d *fakeDaemon) []string {
	t.Helper()

	d.mu.Lock()
	requests := slices.Clone(d.requests)
	d.mu.Unlock()

	index := slices.Index(requests, "finish")
	require.NotEqual(t, -1, index, "The import never finished: %v", requests)
	require.Equal(t, []string{"POST /1.0/images"}, requests[:index])

	return requests[index+1:]
}

// TestCopyImageRelayTempFiles checks that a relay copy keeps its temporary files for the upload, then releases them.
func TestCopyImageRelayTempFiles(t *testing.T) {
	errDownload := errors.New("Download refused")

	tests := []struct {
		name        string
		split       bool
		failPost    bool
		downloadErr error
	}{
		{name: "unified"},
		{name: "split", split: true},
		{name: "upload-refused", failPost: true},
		{name: "download-fails", downloadErr: errDownload},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			source := newFakeDaemon(t, "source", false)
			target := newFakeDaemon(t, "target", test.failPost)

			meta := []byte("issue-91 metadata")
			rootfs := []byte("issue-91 rootfs")
			wantParts := [][]byte{meta}
			wantSizes := []int64{int64(len(meta)), 0}
			hash := sha256.New()
			_, _ = hash.Write(meta)
			if test.split {
				_, _ = hash.Write(rootfs)
				wantParts = append(wantParts, rootfs)
				wantSizes[1] = int64(len(rootfs))
			}

			source.mu.Lock()
			source.image = meta
			if test.split {
				source.rootfs = rootfs
			}

			source.mu.Unlock()

			bodyGate := make(chan struct{})
			target.mu.Lock()
			target.bodyGate = bodyGate
			target.mu.Unlock()

			target.client.tempPath = t.TempDir()

			recorder := &relayTempSource{ImageServer: source.client, err: test.downloadErr}
			t.Cleanup(recorder.closeFiles)

			img := api.Image{Fingerprint: fmt.Sprintf("%x", hash.Sum(nil)), Filename: "image.tar.xz", Type: "container"}
			rop, err := startImageRelayFrom(t, target, recorder, img, ImageCopyArgs{})
			if test.downloadErr != nil {
				require.ErrorIs(t, err, errDownload)
				require.Nil(t, rop)
				requireRelayFilesReleased(t, recorder)

				target.mu.Lock()
				requests := slices.Clone(target.requests)
				target.mu.Unlock()

				require.Empty(t, requests)
				return
			}

			require.NoError(t, err)
			requireClosed(t, target.uploadEntered)

			// CopyImage has returned and the target hasn't read the upload yet: both files must still be there.
			files, names := recorder.recorded()
			require.Len(t, files, 2)
			for i, name := range names {
				info, err := os.Stat(name)
				require.NoError(t, err, "Temporary file %q is gone while the upload still needs it", name)
				require.Equal(t, wantSizes[i], info.Size())
			}

			done := waitRemote(rop)
			close(bodyGate)

			if test.failPost {
				require.EqualError(t, requireDone(t, done), "Failed to copy image: Transfer refused")
				requireRelayFilesReleased(t, recorder)
				return
			}

			// The files are released once the upload returned, before the import finishes.
			requireClosed(t, target.waiting)
			requireRelayFilesReleased(t, recorder)

			target.finish("")
			require.NoError(t, requireDone(t, done))

			target.mu.Lock()
			parts := slices.Clone(target.uploadParts)
			target.mu.Unlock()

			require.Equal(t, wantParts, parts)
		})
	}
}

// TestCreateImageSkipGetEvents checks that a raw image upload of a client skipping events waits without them.
func TestCreateImageSkipGetEvents(t *testing.T) {
	for _, result := range []string{"", "Import failed"} {
		name := "success"
		if result != "" {
			name = "failure"
		}

		t.Run(name, func(t *testing.T) {
			target := newFakeDaemon(t, "target", false)

			op, err := target.client.CreateImage(api.ImagesPost{}, &ImageCreateArgs{MetaFile: bytes.NewReader([]byte("issue-92 image")), MetaName: "image.tar.xz"})
			require.NoError(t, err)

			done := make(chan error, 1)
			go func() {
				done <- op.Wait()
			}()

			requireClosed(t, target.waiting)
			target.finish(result)

			err = requireDone(t, done)
			if result == "" {
				require.NoError(t, err)
			} else {
				require.EqualError(t, err, result)
			}

			target.mu.Lock()
			waits := target.waits
			events := len(target.events)
			target.mu.Unlock()

			require.Equal(t, 1, waits)
			require.Equal(t, 0, events)
			require.True(t, target.client.getSkipEvents())

			_, err = op.AddHandler(func(api.Operation) {})
			require.EqualError(t, err, "Cannot add handler, client operation does not support event listeners")
		})
	}
}

// TestCopyImageRelayMetadata checks that a relay copy carries alias descriptions, properties and expiry like a pull.
func TestCopyImageRelayMetadata(t *testing.T) {
	data := []byte("issue-94 image")
	digest := sha256.Sum256(data)
	fingerprint := fmt.Sprintf("%x", digest)
	imagePath := "/1.0/images/" + fingerprint

	archive := map[string]string{"os": "archive-os", "release": "same", "archive-only": "from the upload"}
	source := map[string]string{"os": "source-os", "release": "same", "source-only": "from the source record"}
	archiveExpiry := time.Date(2030, 1, 2, 3, 4, 5, 0, time.UTC)
	sourceExpiry := time.Date(2031, 6, 7, 8, 9, 10, 0, time.UTC)

	described := api.ImageAlias{Name: "src-alias", Description: "source alias description"}
	extra := api.ImageAlias{Name: "extra-alias", Description: "extra alias description"}

	tests := []struct {
		name           string
		legacy         bool
		prefix         bool
		properties     map[string]string
		expiresAt      time.Time
		sourceAliases  []api.ImageAlias
		aliases        []api.ImageAlias
		wantRequests   []string
		wantAliasPuts  []relayAliasPut
		wantPosts      []api.ImageAlias
		wantProperties map[string]string
		wantExpiry     time.Time
		wantPut        bool
	}{
		{
			name:           "authoritative-current",
			properties:     source,
			expiresAt:      sourceExpiry,
			sourceAliases:  []api.ImageAlias{described, {Name: "src-plain"}},
			aliases:        []api.ImageAlias{extra},
			wantRequests:   []string{"PUT /1.0/images/aliases/src-alias", "PUT /1.0/images/aliases/extra-alias", "GET " + imagePath, "PUT " + imagePath},
			wantAliasPuts:  []relayAliasPut{{name: "src-alias", put: api.ImageAliasesEntryPut{Description: described.Description, Target: fingerprint}}, {name: "extra-alias", put: api.ImageAliasesEntryPut{Description: extra.Description, Target: fingerprint}}},
			wantProperties: source,
			wantExpiry:     sourceExpiry,
			wantPut:        true,
		},
		{
			name:           "empty-properties",
			properties:     map[string]string{},
			wantRequests:   []string{"GET " + imagePath, "PUT " + imagePath},
			wantProperties: map[string]string{},
			wantExpiry:     archiveExpiry,
			wantPut:        true,
		},
		{
			name:           "nil-properties-with-expiry",
			expiresAt:      sourceExpiry,
			wantRequests:   []string{"GET " + imagePath, "PUT " + imagePath},
			wantProperties: archive,
			wantExpiry:     sourceExpiry,
			wantPut:        true,
		},
		{
			name:           "descriptions-only",
			aliases:        []api.ImageAlias{{Name: "described-only", Description: "only a description"}},
			wantRequests:   []string{"PUT /1.0/images/aliases/described-only"},
			wantAliasPuts:  []relayAliasPut{{name: "described-only", put: api.ImageAliasesEntryPut{Description: "only a description", Target: fingerprint}}},
			wantProperties: archive,
			wantExpiry:     archiveExpiry,
		},
		{
			name:           "legacy",
			legacy:         true,
			prefix:         true,
			sourceAliases:  []api.ImageAlias{described},
			aliases:        []api.ImageAlias{{Name: "extra-plain"}},
			wantRequests:   []string{"POST /1.0/images/aliases", "POST /1.0/images/aliases"},
			wantPosts:      []api.ImageAlias{described, {Name: "extra-plain"}},
			wantProperties: archive,
			wantExpiry:     archiveExpiry,
		},
		{
			name:           "absent-metadata",
			aliases:        []api.ImageAlias{{Name: "plain-alias"}},
			wantRequests:   []string{},
			wantProperties: archive,
			wantExpiry:     archiveExpiry,
		},
		{
			name:           "already-matching",
			properties:     maps.Clone(archive),
			expiresAt:      archiveExpiry,
			wantRequests:   []string{"GET " + imagePath},
			wantProperties: archive,
			wantExpiry:     archiveExpiry,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			sourceDaemon := newFakeDaemon(t, "source", false)
			target := newFakeDaemon(t, "target", false)

			sourceDaemon.mu.Lock()
			sourceDaemon.image = data
			sourceDaemon.mu.Unlock()

			target.mu.Lock()
			target.legacy = test.legacy
			target.record = &api.Image{Fingerprint: fingerprint, ImagePut: api.ImagePut{Properties: maps.Clone(archive), ExpiresAt: archiveExpiry, Public: true, AutoUpdate: true, Profiles: []string{"default", "extra"}}}
			target.mu.Unlock()

			extensions := []string{"image_create_aliases"}
			if !test.legacy {
				extensions = append(extensions, "image_import_alias")
			}

			target.setServer("target", extensions...)

			input := fingerprint
			if test.prefix {
				input = fingerprint[:12]
			}

			img := api.Image{Fingerprint: input, Filename: "image.tar.xz", Type: "container", Aliases: test.sourceAliases}
			img.Properties = test.properties
			img.ExpiresAt = test.expiresAt

			rop, err := startImageRelayFrom(t, target, sourceDaemon.client, img, ImageCopyArgs{Aliases: test.aliases, CopyAliases: test.sourceAliases != nil})
			require.NoError(t, err)

			done := waitRemote(rop)
			requireClosed(t, target.waiting)
			target.finish("")
			require.NoError(t, requireDone(t, done))

			var wantNames []string
			for _, alias := range append(slices.Clone(test.sourceAliases), test.aliases...) {
				wantNames = append(wantNames, alias.Name)
			}

			target.mu.Lock()
			headers := target.uploadHeaders.Clone()
			uploadAliases := slices.Clone(target.uploadAliases)
			aliasPuts := slices.Clone(target.aliasPuts)
			aliasPosts := slices.Clone(target.aliasPosts)
			imagePuts := slices.Clone(target.imagePuts)
			record := *target.record
			target.mu.Unlock()

			require.Empty(t, headers.Values("X-Incus-properties"))
			require.Equal(t, wantNames, uploadAliases)
			require.Equal(t, test.wantRequests, requestsAfterImport(t, target))
			require.Equal(t, test.wantAliasPuts, aliasPuts)

			posts := []api.ImageAlias{}
			for _, post := range aliasPosts {
				require.Equal(t, fingerprint, post.Target)
				posts = append(posts, api.ImageAlias{Name: post.Name, Description: post.Description})
			}

			if test.wantPosts == nil {
				require.Empty(t, posts)
			} else {
				require.Equal(t, test.wantPosts, posts)
			}

			if test.wantPut {
				require.Len(t, imagePuts, 1)
				require.Equal(t, "record-0", imagePuts[0].ifMatch)
			} else {
				require.Empty(t, imagePuts)
			}

			require.Equal(t, test.wantProperties, record.Properties)
			require.True(t, record.ExpiresAt.Equal(test.wantExpiry), "Expiry %v, want %v", record.ExpiresAt, test.wantExpiry)
			require.True(t, record.Public)
			require.True(t, record.AutoUpdate)
			require.Equal(t, []string{"default", "extra"}, record.Profiles)
		})
	}
}

// TestCopyImageRelayMetadataErrors checks that a failure to carry the metadata reaches the caller and stops the copy.
func TestCopyImageRelayMetadataErrors(t *testing.T) {
	data := []byte("issue-94 image")
	digest := sha256.Sum256(data)
	fingerprint := fmt.Sprintf("%x", digest)
	imagePath := "/1.0/images/" + fingerprint

	tests := []struct {
		name          string
		noFingerprint bool
		failImageGet  int
		failImagePut  int
		failAliasPut  int
		aliases       []api.ImageAlias
		wantError     string
		wantStatus    int
		wantRequests  []string
	}{
		{
			name:          "missing-fingerprint",
			noFingerprint: true,
			wantError:     "Failed to copy image: Bad fingerprint",
			wantRequests:  []string{},
		},
		{
			name:         "get-fails",
			failImageGet: http.StatusForbidden,
			aliases:      []api.ImageAlias{{Name: "described", Description: "description"}},
			wantError:    "Failed to get copied image: Forbidden",
			wantStatus:   http.StatusForbidden,
			wantRequests: []string{"PUT /1.0/images/aliases/described", "GET " + imagePath},
		},
		{
			name:         "put-fails",
			failImagePut: http.StatusPreconditionFailed,
			wantError:    "Failed to update copied image: Precondition Failed",
			wantStatus:   http.StatusPreconditionFailed,
			wantRequests: []string{"GET " + imagePath, "PUT " + imagePath},
		},
		{
			name:         "alias-put-fails",
			failAliasPut: http.StatusForbidden,
			aliases:      []api.ImageAlias{{Name: "first", Description: "first description"}, {Name: "second", Description: "second description"}},
			wantError:    "Failed to update alias: Forbidden",
			wantStatus:   http.StatusForbidden,
			wantRequests: []string{"PUT /1.0/images/aliases/first"},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			source := newFakeDaemon(t, "source", false)
			target := newFakeDaemon(t, "target", false)

			source.mu.Lock()
			source.image = data
			source.mu.Unlock()

			target.mu.Lock()
			target.noFingerprint = test.noFingerprint
			target.failImageGet = test.failImageGet
			target.failImagePut = test.failImagePut
			target.failAliasPut = test.failAliasPut
			target.record = &api.Image{Fingerprint: fingerprint, ImagePut: api.ImagePut{Properties: map[string]string{"os": "archive-os"}}}
			target.mu.Unlock()

			target.setServer("target", "image_create_aliases", "image_import_alias")

			img := api.Image{Fingerprint: fingerprint, Filename: "image.tar.xz", Type: "container"}
			img.Properties = map[string]string{"os": "source-os"}

			rop, err := startImageRelayFrom(t, target, source.client, img, ImageCopyArgs{Aliases: test.aliases})
			require.NoError(t, err)

			done := waitRemote(rop)
			requireClosed(t, target.waiting)
			target.finish("")

			err = requireDone(t, done)
			require.EqualError(t, err, test.wantError)
			if test.wantStatus != 0 {
				require.True(t, api.StatusErrorCheck(err, test.wantStatus))
			} else {
				cause := errors.Unwrap(err)
				require.NotNil(t, cause)
				require.EqualError(t, cause, "Bad fingerprint")
			}

			require.Equal(t, test.wantRequests, requestsAfterImport(t, target))
		})
	}
}
