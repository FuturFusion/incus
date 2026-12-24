package main

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/suite"

	incus "github.com/lxc/incus/v7/client"
	"github.com/lxc/incus/v7/internal/migration"
	"github.com/lxc/incus/v7/internal/server/auth"
	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/internal/server/db/operationtype"
	"github.com/lxc/incus/v7/internal/server/endpoints"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/response"
	"github.com/lxc/incus/v7/internal/server/state"
	storagePools "github.com/lxc/incus/v7/internal/server/storage"
	storageDrivers "github.com/lxc/incus/v7/internal/server/storage/drivers"
	internalUtil "github.com/lxc/incus/v7/internal/util"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/archive"
	"github.com/lxc/incus/v7/shared/logger"
	localtls "github.com/lxc/incus/v7/shared/tls"
	"github.com/lxc/incus/v7/shared/tls/tlstest"
)

const (
	issue525Pool        = "dirpool"
	issue525Size        = 4 * 1024 * 1024
	issue525Short       = 1024 * 1024
	issue525Pattern     = 0xab
	issue525SourceError = "issue525 source read error"
)

// issue525Suite checks that custom volume transfers only complete with a complete transfer.
type issue525Suite struct {
	daemonTestSuite
}

// TestIssue525VolumeTransferCompletion runs the issue 525 tests.
func TestIssue525VolumeTransferCompletion(t *testing.T) {
	suite.Run(t, &issue525Suite{})
}

// issue525Gate is an authorizer that can hold the registration of a received volume, which the backend does
// after the driver received the data and before the volume is committed.
type issue525Gate struct {
	auth.Authorizer

	mu      sync.Mutex
	entered chan struct{}
	release chan struct{}
}

// hold makes the next registrations wait for the returned release function.
func (g *issue525Gate) hold() (<-chan struct{}, func()) {
	g.mu.Lock()
	defer g.mu.Unlock()

	g.entered = make(chan struct{}, 1)
	g.release = make(chan struct{})

	return g.entered, sync.OnceFunc(func() {
		g.mu.Lock()
		defer g.mu.Unlock()

		close(g.release)
		g.entered = nil
		g.release = nil
	})
}

// AddStoragePoolVolume waits while the gate is held.
func (g *issue525Gate) AddStoragePoolVolume(_ context.Context, _ string, _ string, _ string, _ string, _ string) error {
	g.mu.Lock()
	entered := g.entered
	release := g.release
	g.mu.Unlock()

	if release == nil {
		return nil
	}

	select {
	case entered <- struct{}{}:
	default:
	}

	<-release

	return nil
}

// setupDirPool creates the dir pool the tests transfer volumes on.
func (s *issue525Suite) setupDirPool() {
	ctx := context.Background()
	st := s.d.State()
	_, err := dbStoragePoolCreateAndUpdateCache(ctx, st, issue525Pool, "", "dir", map[string]string{"source": s.T().TempDir()})
	s.Req.NoError(err)

	err = st.DB.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
		return tx.StoragePoolCreated(issue525Pool)
	})
	s.Req.NoError(err)

	for _, dir := range []string{"custom", "custom-snapshots"} {
		s.Req.NoError(os.MkdirAll(internalUtil.VarPath("storage-pools", issue525Pool, dir), 0o711))
	}
}

// setupGate routes every volume registration through a gate authorizer.
func (s *issue525Suite) setupGate() *issue525Gate {
	allow, err := auth.LoadAuthorizer(context.Background(), auth.DriverAllow, logger.Log, nil)
	s.Req.NoError(err)

	gate := &issue525Gate{Authorizer: allow}
	s.Req.NoError(s.d.authorizer.Configure(nil, map[string]auth.Authorizer{"issue525": gate}, false))
	s.T().Cleanup(func() { _ = s.d.authorizer.Configure(nil, nil, false) })

	return gate
}

// realStorage runs f with the real storage drivers.
func (s *issue525Suite) realStorage(f func()) {
	mockMode := s.d.os.MockMode
	runWrapper := archive.RunWrapper
	s.d.os.MockMode = false
	archive.RunWrapper = nil
	defer func() {
		s.d.os.MockMode = mockMode
		archive.RunWrapper = runWrapper
	}()

	f()
}

// createBlockVolume creates a block volume of the test size on the dir pool.
func (s *issue525Suite) createBlockVolume(name string) {
	pool, err := storagePools.LoadByName(s.d.State(), issue525Pool)
	s.Require().NoError(err)

	err = pool.CreateCustomVolume(api.ProjectDefaultName, name, "", map[string]string{"size": fmt.Sprintf("%d", issue525Size)}, storageDrivers.ContentTypeBlock, nil)
	s.Require().NoError(err)
}

// volumeExists reports whether the volume has a database record on the dir pool.
func (s *issue525Suite) volumeExists(name string) bool {
	pool, err := storagePools.LoadByName(s.d.State(), issue525Pool)
	s.Require().NoError(err)

	_, err = storagePools.VolumeDBGet(pool, api.ProjectDefaultName, name, storageDrivers.VolumeTypeCustom)
	if response.IsNotFoundError(err) {
		return false
	}

	s.Require().NoError(err)

	return true
}

// volumeFile returns the path of a block volume's file on the dir pool.
func issue525VolumeFile(name string) string {
	return internalUtil.VarPath("storage-pools", issue525Pool, "custom", "default_"+name, "root.img")
}

// issue525Payload returns size bytes of the payload pattern.
func issue525Payload(size int) []byte {
	data := make([]byte, size)
	for i := range data {
		data[i] = issue525Pattern
	}

	return data
}

// issue525Source is a fake migration source connected to a push-mode sink.
type issue525Source struct {
	ctrl *websocket.Conn
	fs   *websocket.Conn
}

// startSink starts a push-mode sink receiving the block volume name and connects a fake source to it.
func (s *issue525Suite) startSink(name string, refresh bool) (*operations.Operation, *issue525Source) {
	st := s.d.State()
	req := &api.StorageVolumesPost{
		Name:        name,
		Type:        "custom",
		ContentType: "block",
		Source:      api.StorageVolumeSource{Type: "migration", Mode: "push", Refresh: refresh},
	}

	resp := doVolumeMigration(st, httptest.NewRequest(http.MethodPost, "/1.0/storage-pools/"+issue525Pool+"/volumes/custom", nil), api.ProjectDefaultName, api.ProjectDefaultName, issue525Pool, req)
	s.Require().NoError(resp.Render(httptest.NewRecorder()))

	op, err := operations.OperationGetInternal(resp.String())
	s.Require().NoError(err)

	ctrlSecret, ok := op.Metadata()[api.SecretNameControl].(string)
	s.Require().True(ok)

	fsSecret, ok := op.Metadata()[api.SecretNameFilesystem].(string)
	s.Require().True(ok)

	client, err := incus.ConnectIncusUnix(st.OS.GetUnixSocket(), nil)
	s.Require().NoError(err)

	src := &issue525Source{}
	src.ctrl, err = client.GetOperationWebsocket(op.ID(), ctrlSecret)
	s.Require().NoError(err)

	src.fs, err = client.GetOperationWebsocket(op.ID(), fsSecret)
	s.Require().NoError(err)

	// Whatever happens in the row, the sink must end before the next row.
	s.T().Cleanup(func() {
		_ = src.ctrl.Close()
		_ = src.fs.Close()

		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
		defer cancel()

		_ = op.Wait(ctx)
	})

	zero := uint32(0)
	size := int64(issue525Size)
	err = migration.ProtoSend(src.ctrl, &migration.MigrationHeader{Fs: migration.MigrationFSType_BLOCK_AND_RSYNC.Enum(), IndexHeaderVersion: &zero, VolumeSize: &size})
	s.Require().NoError(err)

	respHeader := migration.MigrationHeader{}
	s.Require().NoError(migration.ProtoRecv(src.ctrl, &respHeader))

	return op, src
}

// sendData sends size bytes of the payload and ends the stream cleanly.
func (src *issue525Source) sendData(size int) error {
	err := src.fs.WriteMessage(websocket.BinaryMessage, issue525Payload(size))
	if err != nil {
		return err
	}

	return src.fs.WriteMessage(websocket.TextMessage, []byte{})
}

// readAck reads the sink's control message.
func (src *issue525Source) readAck() (*migration.MigrationControl, error) {
	msg := migration.MigrationControl{}
	err := migration.ProtoRecv(src.ctrl, &msg)
	if err != nil {
		return nil, err
	}

	return &msg, nil
}

// fail sends the source's failure message.
func (src *issue525Source) fail() {
	migration.ProtoSendControl(src.ctrl, errors.New(issue525SourceError))
}

// closeNormally ends the control connection with a close message, as a finished source does.
func (src *issue525Source) closeNormally() {
	_ = src.ctrl.WriteMessage(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""))
	_ = src.ctrl.Close()
	_ = src.fs.Close()
}

// waitOp waits for an operation with a bound.
func (s *issue525Suite) waitOp(op *operations.Operation) error {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	err := op.Wait(ctx)
	s.Require().NotErrorIs(err, context.DeadlineExceeded)

	return err
}

// TestSinkWaitsForSource checks that the sink only reports a transfer the source completed.
func (s *issue525Suite) TestSinkWaitsForSource() {
	s.setupDirPool()
	gate := s.setupGate()

	tests := []struct {
		name     string
		refresh  bool
		existing bool
		source   func(op *operations.Operation, src *issue525Source)
		wantErr  string
		wantKept bool
	}{
		{
			name: "late_failure",
			source: func(_ *operations.Operation, src *issue525Source) {
				s.Require().NoError(src.sendData(issue525Short))
				ack, err := src.readAck()
				s.Require().NoError(err)
				s.Require().True(ack.GetSuccess())
				src.fail()
				src.closeNormally()
			},
			wantErr: issue525SourceError,
		},
		{
			name:     "refresh_existing_late_failure",
			refresh:  true,
			existing: true,
			source: func(_ *operations.Operation, src *issue525Source) {
				s.Require().NoError(src.sendData(issue525Short))
				_, err := src.readAck()
				s.Require().NoError(err)
				src.fail()
				src.closeNormally()
			},
			wantErr:  issue525SourceError,
			wantKept: true,
		},
		{
			name:    "refresh_missing_late_failure",
			refresh: true,
			source: func(_ *operations.Operation, src *issue525Source) {
				s.Require().NoError(src.sendData(issue525Short))
				_, err := src.readAck()
				s.Require().NoError(err)
				src.fail()
				src.closeNormally()
			},
			wantErr: issue525SourceError,
		},
		{
			name: "held_close",
			source: func(op *operations.Operation, src *issue525Source) {
				s.Require().NoError(src.sendData(issue525Size))
				_, err := src.readAck()
				s.Require().NoError(err)

				// The source hasn't ended the exchange, so the transfer isn't complete yet.
				time.Sleep(300 * time.Millisecond)
				s.Require().Equal(api.Running, op.Status(), "The sink finished before the source ended the transfer")
				src.closeNormally()
			},
			wantKept: true,
		},
		{
			name: "gated_control_first",
			source: func(op *operations.Operation, src *issue525Source) {
				entered, release := gate.hold()
				defer release()

				s.Require().NoError(src.sendData(issue525Short))

				// The receive has the data and waits before committing the volume when the source fails.
				select {
				case <-entered:
				case <-time.After(time.Minute):
					s.Require().FailNow("The receive did not reach the volume registration")
				}

				src.fail()
				time.Sleep(300 * time.Millisecond)
				s.Require().Equal(api.Running, op.Status(), "The sink finished before the receive ended")
				release()
				src.closeNormally()
			},
			wantErr: issue525SourceError,
		},
		{
			name: "abrupt_close_after_ack",
			source: func(_ *operations.Operation, src *issue525Source) {
				s.Require().NoError(src.sendData(issue525Size))
				_, err := src.readAck()
				s.Require().NoError(err)

				// A relay closes the connection without a close message.
				_ = src.ctrl.UnderlyingConn().Close()
				_ = src.fs.UnderlyingConn().Close()
			},
			wantKept: true,
		},
		{
			name: "close_after_ack",
			source: func(_ *operations.Operation, src *issue525Source) {
				s.Require().NoError(src.sendData(issue525Size))
				_, err := src.readAck()
				s.Require().NoError(err)
				src.closeNormally()
			},
			wantKept: true,
		},
		{
			name: "cancel_after_ack",
			source: func(op *operations.Operation, src *issue525Source) {
				s.Require().NoError(src.sendData(issue525Size))
				_, err := src.readAck()
				s.Require().NoError(err)

				// The transfer is cancelled while the source hasn't ended it yet.
				_, _ = op.Cancel()
			},
			wantErr:  "Storage volume transfer was cancelled after the target confirmed it, the received volume was kept",
			wantKept: true,
		},
		{
			name: "early_failure",
			source: func(_ *operations.Operation, src *issue525Source) {
				src.fail()

				// The sink may already have closed the data connection.
				_ = src.sendData(issue525Short)
				src.closeNormally()
			},
			wantErr: issue525SourceError,
		},
	}

	for i, tc := range tests {
		s.Run(tc.name, func() {
			name := fmt.Sprintf("issue525-sink-%d", i)

			s.realStorage(func() {
				if tc.existing {
					s.createBlockVolume(name)
				}

				op, src := s.startSink(name, tc.refresh)
				tc.source(op, src)
				err := s.waitOp(op)

				if tc.wantErr != "" {
					s.Require().ErrorContains(err, tc.wantErr)
				} else {
					s.Require().NoError(err)
				}

				s.Require().Equal(tc.wantKept, s.volumeExists(name))

				_, err = os.Stat(issue525VolumeFile(name))
				if !tc.wantKept {
					s.Require().ErrorIs(err, os.ErrNotExist)
					return
				}

				s.Require().NoError(err)

				if tc.wantErr != "" {
					return
				}

				// A completed transfer holds the payload.
				data, err := os.ReadFile(issue525VolumeFile(name))
				s.Require().NoError(err)
				s.Require().Len(data, issue525Size)
				s.Require().Equal(byte(issue525Pattern), data[0])
				s.Require().Equal(byte(issue525Pattern), data[len(data)-1])
			})
		})
	}
}

// issue525Member is a fake destination member of a custom volume member move.
type issue525Member struct {
	server *httptest.Server
	stop   chan struct{}

	mu        sync.Mutex
	pending   api.Operation
	final     api.Operation
	listening chan struct{}
	finished  chan struct{}
	posts     chan api.StorageVolumesPost
}

// finish publishes the destination operation's final result.
func (m *issue525Member) finish(err error) {
	m.mu.Lock()
	m.final = m.pending
	m.final.Status = api.Success.String()
	m.final.StatusCode = api.Success
	if err != nil {
		m.final.Status = api.Failure.String()
		m.final.StatusCode = api.Failure
		m.final.Err = err.Error()
	}

	m.mu.Unlock()
	close(m.finished)
}

// issue525NewMember starts a fake destination member; handle runs for the volume create request and returns
// the error to refuse it with.
func (s *issue525Suite) issue525NewMember(id string, handle func(m *issue525Member, req api.StorageVolumesPost) error) *issue525Member {
	m := &issue525Member{
		stop:      make(chan struct{}),
		pending:   api.Operation{ID: id, Status: api.Running.String(), StatusCode: api.Running},
		listening: make(chan struct{}),
		finished:  make(chan struct{}),
		posts:     make(chan api.StorageVolumesPost, 1),
	}

	upgrader := websocket.Upgrader{}
	var listening sync.Once

	mux := http.NewServeMux()
	mux.HandleFunc("/1.0/events", func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}

		defer func() { _ = conn.Close() }()

		// Publish the result once the client refreshed the operation and the row released it.
		for _, ch := range []chan struct{}{m.listening, m.finished} {
			select {
			case <-ch:
			case <-m.stop:
				return
			}
		}

		m.mu.Lock()
		final := m.final
		m.mu.Unlock()

		err = conn.WriteJSON(map[string]any{"type": "operation", "metadata": final})
		if err != nil {
			return
		}

		<-m.stop
	})

	mux.HandleFunc("/1.0/operations/", func(w http.ResponseWriter, r *http.Request) {
		// A member client skips the event listener and waits for the operation, which only returns once it ended.
		if strings.HasSuffix(r.URL.Path, "/wait") {
			select {
			case <-m.finished:
			case <-m.stop:
				return
			}
		}

		m.mu.Lock()
		result := m.pending
		select {
		case <-m.finished:
			result = m.final
		default:
		}

		m.mu.Unlock()
		listening.Do(func() { close(m.listening) })

		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(api.ResponseRaw{Type: api.SyncResponse, Status: api.Success.String(), StatusCode: int(api.Success), Metadata: result})
	})

	mux.HandleFunc("/1.0/storage-pools/", func(w http.ResponseWriter, r *http.Request) {
		req := api.StorageVolumesPost{}
		err := json.NewDecoder(r.Body).Decode(&req)
		if err == nil {
			m.posts <- req
			err = handle(m, req)
		}

		w.Header().Set("Content-Type", "application/json")
		if err != nil {
			w.WriteHeader(http.StatusInternalServerError)
			_ = json.NewEncoder(w).Encode(api.ResponseRaw{Type: api.ErrorResponse, Code: http.StatusInternalServerError, Error: err.Error()})
			return
		}

		w.WriteHeader(http.StatusAccepted)
		_ = json.NewEncoder(w).Encode(api.ResponseRaw{Type: api.AsyncResponse, Status: api.OperationCreated.String(), StatusCode: int(api.OperationCreated), Operation: "/1.0/operations/" + id, Metadata: m.pending})
	})

	cert := tlstest.TestingKeyPair(s.T())
	m.server = httptest.NewUnstartedServer(mux)
	m.server.TLS = &tls.Config{Certificates: []tls.Certificate{cert.KeyPair()}}
	m.server.StartTLS()
	s.T().Cleanup(m.server.Close)
	s.T().Cleanup(func() { close(m.stop) })

	return m
}

// issue525SourceOp returns the source operation a destination request names.
func issue525SourceOp(req api.StorageVolumesPost) (*operations.Operation, error) {
	op, err := operations.OperationGetInternal(path.Base(req.Source.Operation))
	if err != nil {
		return nil, err
	}

	if op.Class() != operations.OperationClassWebsocket || op.Type() != operationtype.VolumeMigrate {
		return nil, errors.New("Unexpected migration source operation")
	}

	return op, nil
}

// issue525CancelVolumeSource cancels the source operation a destination request names.
func issue525CancelVolumeSource(req api.StorageVolumesPost) error {
	op, err := issue525SourceOp(req)
	if err != nil {
		return err
	}

	cancelled, err := op.Cancel()
	if err != nil {
		return err
	}

	select {
	case err = <-cancelled:
		return err
	case <-time.After(time.Minute):
		return errors.New("Timed out cancelling the migration source")
	}
}

// issue525Sink receives a volume from the source operation a destination request names, like a destination does.
func issue525Sink(st *state.State, req api.StorageVolumesPost) error {
	client, err := incus.ConnectIncusUnix(st.OS.GetUnixSocket(), nil)
	if err != nil {
		return err
	}

	opID := path.Base(req.Source.Operation)
	ctrl, err := client.GetOperationWebsocket(opID, req.Source.Websockets[api.SecretNameControl])
	if err != nil {
		return err
	}

	defer func() { _ = ctrl.Close() }()

	fs, err := client.GetOperationWebsocket(opID, req.Source.Websockets[api.SecretNameFilesystem])
	if err != nil {
		return err
	}

	defer func() { _ = fs.Close() }()

	offer := migration.MigrationHeader{}
	err = migration.ProtoRecvHeader(ctrl, &offer)
	if err != nil {
		return err
	}

	zero := uint32(0)
	err = migration.ProtoSend(ctrl, &migration.MigrationHeader{Fs: migration.MigrationFSType_BLOCK_AND_RSYNC.Enum(), IndexHeaderVersion: &zero})
	if err != nil {
		return err
	}

	// Read the volume up to the end of its stream.
	for {
		mt, r, err := fs.NextReader()
		if err != nil {
			return err
		}

		if mt == websocket.TextMessage {
			break
		}

		_, err = io.Copy(io.Discard, r)
		if err != nil {
			return err
		}
	}

	migration.ProtoSendControl(ctrl, nil)

	// The source closes the connection once it got the confirmation.
	_, _, _ = ctrl.NextReader()

	return nil
}

// TestMemberMoveWaitsForTransfer checks that a member move completes with its transfer.
func (s *issue525Suite) TestMemberMoveWaitsForTransfer() {
	s.setupDirPool()

	const receiverMessage = "Fake receiver failure: no space left on device"
	const sourceMessage = "Failed waiting for migration \"control\" connection on source: Connection already disconnected"

	tests := []struct {
		name string
		// handle runs in the destination's create request and returns the error refusing it.
		handle func(m *issue525Member, req api.StorageVolumesPost) error
		// during runs while the move runs; it receives the request, the move's result channel and the source name.
		during    func(m *issue525Member, req api.StorageVolumesPost, done <-chan error, srcName string)
		wantErr   string
		wantMoved bool
	}{
		{
			name: "source_gated",
			handle: func(m *issue525Member, req api.StorageVolumesPost) error {
				return nil
			},
			during: func(m *issue525Member, req api.StorageVolumesPost, done <-chan error, srcName string) {
				// The destination hasn't started the transfer yet.
				time.Sleep(300 * time.Millisecond)
				select {
				case err := <-done:
					s.Require().FailNow(fmt.Sprintf("The move finished before its transfer: %v", err))
				default:
				}

				m.finish(issue525Sink(s.d.State(), req))
			},
			wantMoved: true,
		},
		{
			name: "destination_gated",
			handle: func(m *issue525Member, req api.StorageVolumesPost) error {
				return nil
			},
			during: func(m *issue525Member, req api.StorageVolumesPost, done <-chan error, srcName string) {
				s.Require().NoError(issue525Sink(s.d.State(), req))

				srcOp, err := issue525SourceOp(req)
				if err == nil {
					_ = s.waitOp(srcOp)
				}

				// The destination hasn't finished yet.
				time.Sleep(300 * time.Millisecond)
				select {
				case err := <-done:
					s.Require().FailNow(fmt.Sprintf("The move finished before its destination: %v", err))
				default:
				}

				s.Require().True(s.volumeExists(srcName), "The source was deleted before the destination finished")
				m.finish(nil)
			},
			wantMoved: true,
		},
		{
			name: "target_fails",
			handle: func(m *issue525Member, req api.StorageVolumesPost) error {
				err := issue525CancelVolumeSource(req)
				if err != nil {
					return err
				}

				m.finish(errors.New(receiverMessage))
				return nil
			},
			wantErr: "Storage volume move to destination failed: " + receiverMessage + " (on source: " + sourceMessage + ")",
		},
		{
			name: "source_only",
			handle: func(m *issue525Member, req api.StorageVolumesPost) error {
				err := issue525CancelVolumeSource(req)
				if err != nil {
					return err
				}

				m.finish(nil)
				return nil
			},
			wantErr: "Storage volume move to destination failed on source: " + sourceMessage,
		},
		{
			name: "request_rejected",
			handle: func(m *issue525Member, req api.StorageVolumesPost) error {
				return errors.New("Fake request refused")
			},
			wantErr: "Failed requesting volume create on destination: Fake request refused",
		},
		{
			name: "success",
			handle: func(m *issue525Member, req api.StorageVolumesPost) error {
				// Both ends finish before the request is answered.
				err := issue525Sink(s.d.State(), req)
				if err != nil {
					return err
				}

				srcOp, err := issue525SourceOp(req)
				if err == nil {
					_ = s.waitOp(srcOp)
				}

				m.finish(nil)
				return nil
			},
			wantMoved: true,
		},
	}

	for i, tc := range tests {
		s.Run(tc.name, func() {
			srcName := fmt.Sprintf("issue525-move-src-%d", i)
			dstName := fmt.Sprintf("issue525-move-dst-%d", i)

			m := s.issue525NewMember(fmt.Sprintf("issue525-move-%d", i), tc.handle)

			cert := tlstest.TestingKeyPair(s.T())
			st := s.d.State()
			st.Endpoints = &endpoints.Endpoints{}
			st.Endpoints.NetworkUpdateCert(cert)
			st.ServerCert = func() *localtls.CertInfo { return cert }

			srcMember := db.NodeInfo{Name: "m1", Address: "127.0.0.1:8443", Heartbeat: time.Now()}
			newMember := db.NodeInfo{Name: "m2", Address: m.server.Listener.Addr().String(), Heartbeat: time.Now()}

			s.realStorage(func() {
				s.createBlockVolume(srcName)

				srcPool, err := storagePools.LoadByName(st, issue525Pool)
				s.Require().NoError(err)

				r := httptest.NewRequest(http.MethodPost, "/1.0/storage-pools/"+issue525Pool+"/volumes/custom/"+srcName, nil)
				run, err := storageVolumePostClusteringMigrate(st, r, srcPool, api.ProjectDefaultName, srcName, issue525Pool, "", dstName, srcMember, newMember, false)
				s.Require().NoError(err)

				done := make(chan error, 1)
				go func() { done <- run(&operations.Operation{}) }()

				var req api.StorageVolumesPost
				select {
				case req = <-m.posts:
				case <-time.After(time.Minute):
					s.Require().FailNow("The destination got no create request")
				}

				// Whatever happens in the row, the source operation must end before the next row.
				defer func() {
					srcOp, err := issue525SourceOp(req)
					if err == nil {
						_, _ = srcOp.Cancel()
						_ = s.waitOp(srcOp)
					}
				}()

				if tc.during != nil {
					tc.during(m, req, done, srcName)
				}

				var moveErr error
				select {
				case moveErr = <-done:
				case <-time.After(time.Minute):
					s.Require().FailNow("The move did not finish")
				}

				if tc.wantErr != "" {
					s.Require().EqualError(moveErr, tc.wantErr)

					// No source operation is left running.
					srcOp, err := issue525SourceOp(req)
					if err == nil {
						s.Require().True(srcOp.Status().IsFinal(), "The source operation still runs after the move returned")
					}
				} else {
					s.Require().NoError(moveErr)
				}

				s.Require().Equal(!tc.wantMoved, s.volumeExists(srcName))
			})
		})
	}
}
