package main

import (
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/suite"

	incus "github.com/lxc/incus/v7/client"
	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/instance/operationlock"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/shared/api"
)

type instanceMoveTestSuite struct {
	daemonTestSuite
}

func TestInstanceMoveTestSuite(t *testing.T) {
	suite.Run(t, &instanceMoveTestSuite{})
}

// createVolumeRecord adds the storage volume record of a container, which the mock storage doesn't create.
func (s *instanceMoveTestSuite) createVolumeRecord(name string, poolName string) {
	err := s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		poolID, err := tx.GetStoragePoolID(ctx, poolName)
		if err != nil {
			return err
		}

		_, err = tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, name, "", db.StoragePoolVolumeTypeContainer, poolID, nil, db.StoragePoolVolumeContentTypeFS, time.Now())

		return err
	})
	s.Req.NoError(err)
}

// setupMoveSource creates pool "poolB" and the stopped container "c1" with snapshots "s1" and "s2", and returns a daemon client.
func (s *instanceMoveTestSuite) setupMoveSource() incus.InstanceServer {
	st := s.d.State()

	_, err := dbStoragePoolCreateAndUpdateCache(context.Background(), st, "poolB", "", "mock", map[string]string{})
	s.Req.NoError(err)

	inst, op, _, err := instance.CreateInternal(st, db.InstanceArgs{Type: instancetype.Container, Name: "c1"}, nil, true, true, false)
	s.Req.NoError(err)
	op.Done(nil)

	s.createVolumeRecord("c1", daemonTestSuiteDefaultStoragePool)

	s.Req.NoError(inst.Snapshot("s1", time.Time{}, false))
	s.Req.NoError(inst.Snapshot("s2", time.Time{}, false))

	client, err := incus.ConnectIncusUnix(st.OS.GetUnixSocket(), nil)
	s.Req.NoError(err)

	return client
}

// startFakeServer serves handler on a unix socket that the move's local client connects to.
func (s *instanceMoveTestSuite) startFakeServer(handler http.Handler) {
	path := filepath.Join(s.tmpdir, "fake.socket")

	listener, err := net.Listen("unix", path)
	s.Req.NoError(err)

	server := &http.Server{Handler: handler}
	go func() { _ = server.Serve(listener) }()

	s.T().Cleanup(func() { _ = server.Close() })
	s.T().Setenv("INCUS_SOCKET", path)
}

// startFakeMoveTarget serves the move's event stream and refuses its copy request after calling onCopy with the request body.
func (s *instanceMoveTestSuite) startFakeMoveTarget(onCopy func(body []byte)) {
	stop := make(chan struct{})
	upgrader := websocket.Upgrader{}

	mux := http.NewServeMux()
	mux.HandleFunc("/1.0/events", func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}

		defer func() { _ = conn.Close() }()
		<-stop
	})

	mux.HandleFunc("/1.0/instances", func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		onCopy(body)

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte(`{"type":"error","error":"Fake copy refused","error_code":500}`))
	})

	s.startFakeServer(mux)

	// Registered after the server's cleanup, so it runs first and lets the event handler return.
	s.T().Cleanup(func() { close(stop) })
}

// changeSnapshots tries each snapshot change of "c1" (API, and the direct snapshot of the scheduled task) and returns the errors.
func (s *instanceMoveTestSuite) changeSnapshots(client incus.InstanceServer) map[string]error {
	errs := map[string]error{}

	record := func(name string, op incus.Operation, err error) {
		if err == nil {
			err = op.Wait()
		}

		errs[name] = err
	}

	op, err := client.CreateInstanceSnapshot("c1", api.InstanceSnapshotsPost{Name: "s3"})
	record("create", op, err)

	op, err = client.DeleteInstanceSnapshot("c1", "s1")
	record("delete", op, err)

	op, err = client.RenameInstanceSnapshot("c1", "s2", api.InstanceSnapshotPost{Name: "s4"})
	record("rename", op, err)

	op, err = client.UpdateInstanceSnapshot("c1", "s2", api.InstanceSnapshotPut{ExpiresAt: time.Now().Add(time.Hour)}, "")
	record("expiry-put", op, err)

	op, _, err = client.RawOperation(http.MethodPatch, "/instances/c1/snapshots/s2", api.InstanceSnapshotPut{ExpiresAt: time.Now().Add(time.Hour)}, "")
	record("expiry-patch", op, err)

	inst, err := instance.LoadByProjectAndName(s.d.State(), api.ProjectDefaultName, "c1")
	if err == nil {
		err = inst.Snapshot("s5", time.Time{}, false)
	}

	errs["scheduled"] = err

	return errs
}

// requireSnapshotsUnchanged checks that the instance still has exactly the snapshots "s1" and "s2", without expiry.
func (s *instanceMoveTestSuite) requireSnapshotsUnchanged(name string) {
	inst, err := instance.LoadByProjectAndName(s.d.State(), api.ProjectDefaultName, name)
	s.Req.NoError(err)

	snaps, err := inst.Snapshots()
	s.Req.NoError(err)

	names := make([]string, 0, len(snaps))
	for _, snap := range snaps {
		names = append(names, snap.Name())
		s.True(snap.ExpiryDate().IsZero(), snap.Name())
	}

	s.Equal([]string{name + "/s1", name + "/s2"}, names)
}

// TestMoveSameMemberRefusesSnapshotChanges checks that snapshot changes, restores and renames are refused while a same-member move copies the source.
func (s *instanceMoveTestSuite) TestMoveSameMemberRefusesSnapshotChanges() {
	client := s.setupMoveSource()

	type attempts struct {
		snapshots map[string]error
		restore   error
		rename    error
	}

	results := make(chan attempts, 1)
	s.startFakeMoveTarget(func(_ []byte) {
		result := attempts{snapshots: s.changeSnapshots(client)}

		op, err := client.UpdateInstance("c1", api.InstancePut{Restore: "s1"}, "")
		if err == nil {
			err = op.Wait()
		}

		result.restore = err

		op, err = client.RenameInstance("c1", api.InstancePost{Name: "c9"})
		if err == nil {
			err = op.Wait()
		}

		result.rename = err
		results <- result
	})

	inst, err := instance.LoadByProjectAndName(s.d.State(), api.ProjectDefaultName, "c1")
	s.Req.NoError(err)

	err = migrateInstance(context.Background(), s.d.State(), inst, api.InstancePost{Pool: "poolB", Migration: true}, nil, nil, "", &operations.Operation{}, func(api.Operation) {})
	s.Req.ErrorContains(err, "Fake copy refused")

	result := <-results
	s.Len(result.snapshots, 6)
	for name, err := range result.snapshots {
		s.ErrorContains(err, `Instance snapshots can't be changed while the instance is busy running a "move" operation`, name)
	}

	s.ErrorContains(result.restore, `Instance is busy running a "move" operation`)
	s.ErrorContains(result.rename, `Instance is busy running a "move" operation`)

	s.requireSnapshotsUnchanged("c1")

	// The failed move released the source.
	op, err := client.CreateInstanceSnapshot("c1", api.InstanceSnapshotsPost{Name: "s6"})
	s.Req.NoError(err)
	s.Req.NoError(op.Wait())
}

// TestSnapshotChangesRefusedDuringInstanceDelete checks that snapshot changes are refused while the instance is deleted, as at the end of a move.
func (s *instanceMoveTestSuite) TestSnapshotChangesRefusedDuringInstanceDelete() {
	client := s.setupMoveSource()

	deleteOp, err := operationlock.Create(api.ProjectDefaultName, "c1", nil, operationlock.ActionDelete, false, false)
	s.Req.NoError(err)

	errs := s.changeSnapshots(client)
	deleteOp.Done(nil)

	s.Len(errs, 6)
	for name, err := range errs {
		s.ErrorContains(err, `Instance snapshots can't be changed while the instance is busy running a "delete" operation`, name)
	}

	s.requireSnapshotsUnchanged("c1")
}

// TestMoveCopyUsesCurrentSourceConfig checks that the move copies the source as it is under the move lock, not as first loaded.
func (s *instanceMoveTestSuite) TestMoveCopyUsesCurrentSourceConfig() {
	client := s.setupMoveSource()

	inst, err := instance.LoadByProjectAndName(s.d.State(), api.ProjectDefaultName, "c1")
	s.Req.NoError(err)

	// Change the source after the move request loaded it.
	current, etag, err := client.GetInstance("c1")
	s.Req.NoError(err)

	put := current.Writable()
	put.Config["user.marker"] = "changed"

	op, err := client.UpdateInstance("c1", put, etag)
	s.Req.NoError(err)
	s.Req.NoError(op.Wait())

	bodies := make(chan []byte, 1)
	s.startFakeMoveTarget(func(body []byte) { bodies <- body })

	err = migrateInstance(context.Background(), s.d.State(), inst, api.InstancePost{Pool: "poolB", Migration: true}, nil, nil, "", &operations.Operation{}, func(api.Operation) {})
	s.Req.ErrorContains(err, "Fake copy refused")

	copyReq := api.InstancesPost{}
	s.Req.NoError(json.Unmarshal(<-bodies, &copyReq))
	s.Equal("changed", copyReq.Config["user.marker"])
}

// runSuccessfulMove moves "c1" to "poolB", renamed to newName unless it's "c1", through the daemon itself and checks the result.
func (s *instanceMoveTestSuite) runSuccessfulMove(newName string) {
	s.setupMoveSource()
	st := s.d.State()

	inst, err := instance.LoadByProjectAndName(st, api.ProjectDefaultName, "c1")
	s.Req.NoError(err)

	// The copy gets a temporary name, whose volume record the mock storage doesn't create either.
	tmpName, err := instance.MoveTemporaryName(inst)
	s.Req.NoError(err)

	s.createVolumeRecord(tmpName, "poolB")

	req := api.InstancePost{Pool: "poolB", Migration: true}
	if newName != "c1" {
		// The mock storage doesn't rename the volume record either.
		s.createVolumeRecord(newName, daemonTestSuiteDefaultStoragePool)
		req.Name = newName
	}

	// Pass the move's local requests on to the daemon.
	daemonSocket := st.OS.GetUnixSocket()
	s.startFakeServer(&httputil.ReverseProxy{
		Rewrite: func(r *httputil.ProxyRequest) {
			r.SetURL(&url.URL{Scheme: "http", Host: "incus"})
		},
		Transport: &http.Transport{
			DialContext: func(ctx context.Context, _ string, _ string) (net.Conn, error) {
				var dialer net.Dialer

				return dialer.DialContext(ctx, "unix", daemonSocket)
			},
		},
	})

	inst, err = instance.LoadByProjectAndName(st, api.ProjectDefaultName, "c1")
	s.Req.NoError(err)

	err = migrateInstance(context.Background(), st, inst, req, nil, nil, "", &operations.Operation{}, func(api.Operation) {})
	s.Req.NoError(err)

	moved, err := instance.LoadByProjectAndName(st, api.ProjectDefaultName, newName)
	s.Req.NoError(err)
	s.NotEqual(inst.ID(), moved.ID())
	s.Equal("poolB", moved.ExpandedDevices()["root"]["pool"])

	_, err = instance.LoadByProjectAndName(st, api.ProjectDefaultName, tmpName)
	s.True(api.StatusErrorCheck(err, http.StatusNotFound), err)

	if newName != "c1" {
		_, err = instance.LoadByProjectAndName(st, api.ProjectDefaultName, "c1")
		s.True(api.StatusErrorCheck(err, http.StatusNotFound), err)
	}

	s.requireSnapshotsUnchanged(newName)
	s.Nil(operationlock.Get(api.ProjectDefaultName, "c1"))
	s.Nil(operationlock.Get(api.ProjectDefaultName, newName))
}

// TestMoveSameMemberSucceeds checks that a same-member pool move still completes and leaves no lock behind.
func (s *instanceMoveTestSuite) TestMoveSameMemberSucceeds() {
	s.runSuccessfulMove("c1")
}

// TestMoveSameMemberWithRenameSucceeds checks the same for a move that also renames the instance.
func (s *instanceMoveTestSuite) TestMoveSameMemberWithRenameSucceeds() {
	s.runSuccessfulMove("c2")
}

// updateSnapshotExpiry runs the snapshot expiry update of the API on snap and returns the error of its operation.
func (s *instanceMoveTestSuite) updateSnapshotExpiry(snap instance.Instance) error {
	req := httptest.NewRequest(http.MethodPut, "/1.0/instances/c1/snapshots/s1", strings.NewReader(`{"expires_at": "2099-01-01T00:00:00Z"}`))
	resp := snapshotPut(s.d.State(), req, snap)

	err := resp.Render(httptest.NewRecorder())
	if err != nil {
		return err
	}

	op, err := operations.OperationGetInternal(resp.String())
	if err != nil {
		return err
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	return op.Wait(ctx)
}

// TestMoveWithRenameRefusesStaleSnapshotChange checks that neither name of a renamed and moved instance takes snapshot changes during the move.
func (s *instanceMoveTestSuite) TestMoveWithRenameRefusesStaleSnapshotChange() {
	s.setupMoveSource()
	st := s.d.State()

	// The mock storage doesn't rename the volume record.
	s.createVolumeRecord("c2", daemonTestSuiteDefaultStoragePool)

	// A request that loaded the snapshot before the move renamed its instance.
	staleSnap, err := instance.LoadByProjectAndName(st, api.ProjectDefaultName, "c1/s1")
	s.Req.NoError(err)

	results := make(chan []error, 1)
	s.startFakeMoveTarget(func(_ []byte) {
		staleErr := s.updateSnapshotExpiry(staleSnap)

		renamed, err := instance.LoadByProjectAndName(st, api.ProjectDefaultName, "c2")
		if err == nil {
			err = renamed.Snapshot("s3", time.Time{}, false)
		}

		results <- []error{staleErr, err}
	})

	inst, err := instance.LoadByProjectAndName(st, api.ProjectDefaultName, "c1")
	s.Req.NoError(err)

	err = migrateInstance(context.Background(), st, inst, api.InstancePost{Name: "c2", Pool: "poolB", Migration: true}, nil, nil, "", &operations.Operation{}, func(api.Operation) {})
	s.Req.ErrorContains(err, "Fake copy refused")

	for _, err := range <-results {
		s.ErrorContains(err, `Instance snapshots can't be changed while the instance is busy running a "move" operation`)
	}

	s.requireSnapshotsUnchanged("c2")
	s.Nil(operationlock.Get(api.ProjectDefaultName, "c1"))
	s.Nil(operationlock.Get(api.ProjectDefaultName, "c2"))
}
