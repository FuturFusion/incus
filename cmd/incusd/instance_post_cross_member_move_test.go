package main

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"

	incus "github.com/lxc/incus/v7/client"
	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/internal/server/db/operationtype"
	"github.com/lxc/incus/v7/internal/server/endpoints"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/instance/operationlock"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/state"
	"github.com/lxc/incus/v7/shared/api"
	localtls "github.com/lxc/incus/v7/shared/tls"
	"github.com/lxc/incus/v7/shared/tls/tlstest"
)

const (
	crossMemberSnapshotRefusal = "Instance snapshots can't be changed while the instance is being moved to another cluster member"
	crossMemberBackupRefusal   = "Instance backups can't be created while the instance is being moved to another cluster member"
)

// crossMemberChanges tries each snapshot change of "c1", the expiry updates before the rename, and a stored backup creation, and returns the errors.
func (s *instanceMoveTestSuite) crossMemberChanges(client incus.InstanceServer, createBackup func(name string) (incus.Operation, error)) map[string]error {
	errs := map[string]error{}
	wait := func(name string, op incus.Operation, err error) {
		if err == nil {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			err = op.WaitContext(ctx)
			cancel()
		}

		errs[name] = err
	}

	op, err := client.CreateInstanceSnapshot("c1", api.InstanceSnapshotsPost{Name: "s3"})
	wait("create", op, err)

	op, err = client.DeleteInstanceSnapshot("c1", "s1")
	wait("delete", op, err)

	op, err = client.UpdateInstanceSnapshot("c1", "s2", api.InstanceSnapshotPut{ExpiresAt: time.Now().Add(time.Hour)}, "")
	wait("expiry-put", op, err)

	op, _, err = client.RawOperation(http.MethodPatch, "/instances/c1/snapshots/s2", api.InstanceSnapshotPut{ExpiresAt: time.Now().Add(time.Hour)}, "")
	wait("expiry-patch", op, err)

	op, err = client.RenameInstanceSnapshot("c1", "s2", api.InstanceSnapshotPost{Name: "s4"})
	wait("rename", op, err)

	inst, err := instance.LoadByProjectAndName(s.d.State(), api.ProjectDefaultName, "c1")
	if err == nil {
		err = inst.Snapshot("s5", time.Time{}, false)
	}

	errs["scheduled"] = err

	op, err = createBackup("b9")
	wait("backup", op, err)

	return errs
}

// crossMemberRequireRefused checks that the destination request ran crossMemberChanges and that every change was refused because of the move.
func (s *instanceMoveTestSuite) crossMemberRequireRefused(results chan map[string]error) {
	var errs map[string]error
	select {
	case errs = <-results:
	default:
		s.Req.FailNow("The destination got no request during the move")
	}

	s.crossMemberRequireRefusedErrors(errs)
}

// crossMemberRequireRefusedErrors checks that every change of crossMemberChanges was refused because of the move.
func (s *instanceMoveTestSuite) crossMemberRequireRefusedErrors(errs map[string]error) {
	s.Len(errs, 7)
	for name, err := range errs {
		refusal := crossMemberSnapshotRefusal
		if name == "backup" {
			refusal = crossMemberBackupRefusal
		}

		s.ErrorContains(err, refusal, name)
	}
}

// crossMemberRequireReleased checks that the move left no reservation on the given names.
func (s *instanceMoveTestSuite) crossMemberRequireReleased(names ...string) {
	for _, name := range names {
		release, err := operationlock.ReserveSnapshotChange(api.ProjectDefaultName, name)
		s.Req.NoError(err, name)
		release()
	}
}

// crossMemberStartMember starts a fake cluster member that refuses the move's migration request after calling onRequest, and returns a state that reaches it.
func (s *instanceMoveTestSuite) crossMemberStartMember(onRequest func()) (*state.State, *db.NodeInfo) {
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
		_, _ = io.Copy(io.Discard, r.Body)
		onRequest()

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte(`{"type":"error","error":"Fake migration refused","error_code":500}`))
	})

	cert := tlstest.TestingKeyPair(s.T())
	server := httptest.NewUnstartedServer(mux)
	server.TLS = &tls.Config{Certificates: []tls.Certificate{cert.KeyPair()}}
	server.StartTLS()
	s.T().Cleanup(server.Close)

	// Registered after the server's cleanup, so it runs first and lets the event handler return.
	s.T().Cleanup(func() { close(stop) })

	st := s.d.State()
	st.Endpoints = &endpoints.Endpoints{}
	st.Endpoints.NetworkUpdateCert(cert)
	st.ServerCert = func() *localtls.CertInfo { return cert }

	return st, &db.NodeInfo{Name: "m2", Address: server.Listener.Addr().String()}
}

// crossMemberCancelOperations ends the migration sources that refused moves left waiting for their connections.
func (s *instanceMoveTestSuite) crossMemberCancelOperations(baseline map[string]*operations.Operation) {
	for id, op := range operations.Clone() {
		_, ok := baseline[id]
		if ok || op.Type() != operationtype.InstanceMigrate {
			continue
		}

		_, _ = op.Cancel()

		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		_ = op.Wait(ctx)
		waitErr := ctx.Err()
		cancel()
		s.NoError(waitErr, "Timed out waiting for migration source cleanup")
	}
}

// crossMemberBackupProbe completes a backup when the move loads its source pool.
type crossMemberBackupProbe struct {
	instance.Instance

	createBackup func() error
}

// StoragePool completes the backup after the early check and returns the source pool.
func (i *crossMemberBackupProbe) StoragePool() (string, error) {
	err := i.createBackup()
	if err != nil {
		return "", err
	}

	return i.Instance.StoragePool()
}

// crossMemberSnapshotsProbe records, whenever its snapshots are listed, whether a snapshot change would be admitted.
type crossMemberSnapshotsProbe struct {
	instance.Instance

	mu       *sync.Mutex
	admitted *[]error
}

// Snapshots records whether a snapshot change is refused at this point and lists the snapshots.
func (i *crossMemberSnapshotsProbe) Snapshots() ([]instance.Instance, error) {
	release, err := operationlock.ReserveSnapshotChange(i.Project().Name, i.Name())
	if err == nil {
		release()
	}

	i.mu.Lock()
	*i.admitted = append(*i.admitted, err)
	i.mu.Unlock()

	return i.Instance.Snapshots()
}

// TestCrossMemberProjectMoveRefusesChanges checks that snapshot changes and backup creations are refused while a stopped project move to another member copies the source.
func (s *instanceMoveTestSuite) TestCrossMemberProjectMoveRefusesChanges() {
	client := s.setupMoveSource()
	createBackup := s.allowStoredBackups(client)
	s.Req.NoError(client.CreateProject(api.ProjectsPost{Name: "p2"}))

	results := make(chan map[string]error, 1)
	s.startFakeMoveTarget(func(_ []byte) {
		results <- s.crossMemberChanges(client, createBackup)
	})

	inst, err := instance.LoadByProjectAndName(s.d.State(), api.ProjectDefaultName, "c1")
	s.Req.NoError(err)

	err = migrateInstance(context.Background(), s.d.State(), inst, api.InstancePost{Project: "p2", Migration: true}, nil, &db.NodeInfo{Name: "m2"}, "", false, &operations.Operation{}, func(api.Operation) {})
	s.Req.ErrorContains(err, "Fake copy refused")

	s.crossMemberRequireRefused(results)
	s.requireSnapshotsUnchanged("c1")
	s.requireNoBackups("c1")
	s.crossMemberRequireReleased("c1")
	s.Req.NoError(inst.Snapshot("after-move", time.Time{}, false))
}

// TestCrossMemberClusterMoveRefusesChanges checks that snapshot changes and backup creations are refused from the first snapshot listing of stopped cluster moves on.
func (s *instanceMoveTestSuite) TestCrossMemberClusterMoveRefusesChanges() {
	client := s.setupMoveSource()
	createBackup := s.allowStoredBackups(client)

	// The refused moves leave their migration sources waiting for connections.
	baseline := operations.Clone()
	defer s.crossMemberCancelOperations(baseline)

	results := make(chan map[string]error, 2)
	var quiet atomic.Bool
	st, member := s.crossMemberStartMember(func() {
		if !quiet.Load() {
			results <- s.crossMemberChanges(client, createBackup)
		}
	})

	for _, req := range []api.InstancePost{{Migration: true}, {Pool: "poolB", Migration: true}} {
		inst, err := instance.LoadByProjectAndName(st, api.ProjectDefaultName, "c1")
		s.Req.NoError(err)

		err = migrateInstance(context.Background(), st, inst, req, nil, member, "", false, &operations.Operation{}, func(api.Operation) {})
		s.Req.ErrorContains(err, "Fake migration refused")

		s.crossMemberRequireRefused(results)
		s.requireSnapshotsUnchanged("c1")
		s.requireNoBackups("c1")
		s.crossMemberRequireReleased("c1")
		s.Req.NoError(inst.Snapshot("after-move", time.Time{}, false))

		snap, err := instance.LoadByProjectAndName(st, api.ProjectDefaultName, "c1/after-move")
		s.Req.NoError(err)
		s.Req.NoError(snap.Delete(true, true))
	}

	// Without changes from the API, record each snapshot listing of the source during a cluster move.
	quiet.Store(true)

	var mu sync.Mutex
	var admitted []error

	load := instance.Load
	defer func() { instance.Load = load }()

	instance.Load = func(st *state.State, args db.InstanceArgs, p api.Project) (instance.Instance, error) {
		inst, err := load(st, args, p)
		if err != nil || args.Name != "c1" {
			return inst, err
		}

		return &crossMemberSnapshotsProbe{Instance: inst, mu: &mu, admitted: &admitted}, nil
	}

	inst, err := instance.LoadByProjectAndName(st, api.ProjectDefaultName, "c1")
	s.Req.NoError(err)

	err = migrateInstance(context.Background(), st, inst, api.InstancePost{Migration: true}, nil, member, "", false, &operations.Operation{}, func(api.Operation) {})
	s.Req.ErrorContains(err, "Fake migration refused")

	instance.Load = load

	mu.Lock()
	defer mu.Unlock()

	s.NotEmpty(admitted)
	for _, err := range admitted {
		s.ErrorContains(err, crossMemberSnapshotRefusal)
	}
}

// TestCrossMemberProjectMoveKeepsSnapshots runs a stopped project move to another member whose copy completes, and checks that snapshot changes after the copy are refused rather than lost.
func (s *instanceMoveTestSuite) TestCrossMemberProjectMoveKeepsSnapshots() {
	client := s.setupMoveSource()
	createBackup := s.allowStoredBackups(client)
	s.Req.NoError(client.CreateProject(api.ProjectsPost{Name: "p2"}))
	st := s.d.State()

	var memberID int64
	err := st.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		var err error
		memberID, err = tx.CreateNode("m2", "192.0.2.2:8443")

		return err
	})
	s.Req.NoError(err)

	stop := make(chan struct{})
	upgrader := websocket.Upgrader{}
	finished := api.Operation{ID: "crossmember", Status: api.Success.String(), StatusCode: api.Success}

	mux := http.NewServeMux()
	mux.HandleFunc("/1.0/events", func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}

		defer func() { _ = conn.Close() }()
		<-stop
	})

	mux.HandleFunc("/1.0/operations/", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(api.ResponseRaw{Type: api.SyncResponse, Status: api.Success.String(), StatusCode: int(api.Success), Metadata: finished})
	})

	results := make(chan map[string]error, 1)
	mux.HandleFunc("/1.0/instances", func(w http.ResponseWriter, r *http.Request) {
		req := api.InstancesPost{}
		err := json.NewDecoder(r.Body).Decode(&req)
		if err == nil {
			// Copy on this daemon, as the target member would, and place the copy on that member.
			var op incus.Operation
			op, err = client.UseProject(r.URL.Query().Get("project")).CreateInstance(req)
			if err == nil {
				ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
				err = op.WaitContext(ctx)
				cancel()
			}
		}

		if err == nil {
			err = st.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
				_, err := tx.Tx().ExecContext(ctx, "UPDATE instances SET node_id = ? WHERE name = 'c1' AND project_id = (SELECT id FROM projects WHERE name = 'p2')", memberID)

				return err
			})
		}

		// The copy is complete: change the source's snapshots before the move deletes it.
		errs := s.crossMemberChanges(client, createBackup)
		errs["copy"] = err
		results <- errs

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusAccepted)
		_ = json.NewEncoder(w).Encode(api.ResponseRaw{Type: api.AsyncResponse, Status: api.OperationCreated.String(), StatusCode: int(api.OperationCreated), Operation: "/1.0/operations/" + finished.ID, Metadata: finished})
	})

	s.startFakeServer(mux)

	// Registered after the server's cleanup, so it runs first and lets the event handler return.
	s.T().Cleanup(func() { close(stop) })

	inst, err := instance.LoadByProjectAndName(st, api.ProjectDefaultName, "c1")
	s.Req.NoError(err)

	err = migrateInstance(context.Background(), st, inst, api.InstancePost{Project: "p2", Migration: true}, nil, &db.NodeInfo{ID: memberID, Name: "m2", Address: "192.0.2.2:8443"}, "", false, &operations.Operation{}, func(api.Operation) {})
	s.Req.NoError(err)

	var errs map[string]error
	select {
	case errs = <-results:
	default:
		s.Req.FailNow("The destination got no copy request")
	}

	s.Req.NoError(errs["copy"])
	delete(errs, "copy")
	s.crossMemberRequireRefusedErrors(errs)

	// The source is gone, and the moved instance has the snapshots the source had.
	_, err = instance.LoadByProjectAndName(st, api.ProjectDefaultName, "c1")
	s.True(api.StatusErrorCheck(err, http.StatusNotFound), err)

	moved, err := instance.LoadByProjectAndName(st, "p2", "c1")
	s.Req.NoError(err)

	snaps, err := moved.Snapshots()
	s.Req.NoError(err)

	names := make([]string, 0, len(snaps))
	for _, snap := range snaps {
		names = append(names, snap.Name())
		s.True(snap.ExpiryDate().IsZero(), snap.Name())
	}

	s.Equal([]string{"c1/s1", "c1/s2"}, names)
	s.crossMemberRequireReleased("c1")
}

// TestCrossMemberMoveSkipsPrune checks that the expiry prune leaves the snapshots of an instance moved to another member to a later run.
func (s *instanceMoveTestSuite) TestCrossMemberMoveSkipsPrune() {
	client := s.setupMoveSource()
	s.issue616Expire("s1")
	s.Req.NoError(client.CreateProject(api.ProjectsPost{Name: "p2"}))
	st := s.d.State()

	other, op, _, err := instance.CreateInternal(st, db.InstanceArgs{Type: instancetype.Container, Name: "c9"}, nil, true, true, false)
	s.Req.NoError(err)
	op.Done(nil)

	s.createVolumeRecord("c9", daemonTestSuiteDefaultStoragePool)
	s.Req.NoError(other.Snapshot("s1", issue616Past, false))

	expired := make([]instance.Instance, 0, 2)
	for _, name := range []string{"c1/s1", "c9/s1"} {
		snap, err := instance.LoadByProjectAndName(st, api.ProjectDefaultName, name)
		s.Req.NoError(err)

		expired = append(expired, snap)
	}

	results := make(chan error, 1)
	s.startFakeMoveTarget(func(_ []byte) {
		results <- pruneExpiredInstanceSnapshots(context.Background(), s.d.State(), expired)
	})

	inst, err := instance.LoadByProjectAndName(st, api.ProjectDefaultName, "c1")
	s.Req.NoError(err)

	err = migrateInstance(context.Background(), st, inst, api.InstancePost{Project: "p2", Migration: true}, nil, &db.NodeInfo{Name: "m2"}, "", false, &operations.Operation{}, func(api.Operation) {})
	s.Req.ErrorContains(err, "Fake copy refused")

	select {
	case err = <-results:
		s.NoError(err)
	default:
		s.Req.FailNow("The destination got no copy request")
	}

	// The moved instance kept its snapshot, the other one lost its own.
	s.requireMoveSnapshots("c1", issue616Past)

	snaps, err := other.Snapshots()
	s.Req.NoError(err)
	s.Empty(snaps)

	// A later run prunes it.
	s.Req.NoError(pruneExpiredInstanceSnapshots(context.Background(), s.d.State(), expired[:1]))

	moved, err := instance.LoadByProjectAndName(st, api.ProjectDefaultName, "c1")
	s.Req.NoError(err)

	snaps, err = moved.Snapshots()
	s.Req.NoError(err)
	s.Req.Len(snaps, 1)
	s.Equal("c1/s2", snaps[0].Name())
}

// TestCrossMemberMoveRefusedWhileChangesRun checks that a move to another member is refused before the copy while a snapshot change or backup creation runs.
func (s *instanceMoveTestSuite) TestCrossMemberMoveRefusedWhileChangesRun() {
	client := s.setupMoveSource()
	s.Req.NoError(client.CreateProject(api.ProjectsPost{Name: "p2"}))
	st := s.d.State()

	copies := make(chan struct{}, 3)
	s.startFakeMoveTarget(func(_ []byte) { copies <- struct{}{} })

	inst, err := instance.LoadByProjectAndName(st, api.ProjectDefaultName, "c1")
	s.Req.NoError(err)

	for _, change := range []struct {
		reserve func(projectName string, instanceName string) (func(), error)
		refusal string
	}{
		{reserve: operationlock.ReserveSnapshotChange, refusal: "Instance is busy changing its snapshots"},
		{reserve: operationlock.ReserveBackupCreation, refusal: "Instance is busy creating backups"},
	} {
		release, err := change.reserve(api.ProjectDefaultName, "c1")
		s.Req.NoError(err)

		err = migrateInstance(context.Background(), st, inst, api.InstancePost{Project: "p2", Migration: true}, nil, &db.NodeInfo{Name: "m2"}, "", false, &operations.Operation{}, func(api.Operation) {})
		release()

		// The cluster rebalance skips an instance refused with this text.
		s.EqualError(err, clusterRebalanceMoveReservationErrorPrefix+change.refusal)
	}

	createBackup := s.allowStoredBackups(client)
	probe := &crossMemberBackupProbe{
		Instance: inst,
		createBackup: sync.OnceValue(func() error {
			op, err := createBackup("b9")
			if err != nil {
				return err
			}

			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()

			return op.WaitContext(ctx)
		}),
	}

	err = migrateInstance(context.Background(), st, probe, api.InstancePost{Project: "p2", Migration: true}, nil, &db.NodeInfo{Name: "m2"}, "", false, &operations.Operation{}, func(api.Operation) {})
	s.ErrorContains(err, `Can't move instance "c1" in project "default": it has stored backups (b9)`)
	s.Zero(len(copies))
	s.crossMemberRequireReleased("c1")
}

// TestCrossMemberMoveWithRenameRefusesChanges checks that neither name of a renamed instance moved to another member takes snapshot changes during the move.
func (s *instanceMoveTestSuite) TestCrossMemberMoveWithRenameRefusesChanges() {
	client := s.setupMoveSource()
	s.Req.NoError(client.CreateProject(api.ProjectsPost{Name: "p2"}))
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

	err = migrateInstance(context.Background(), st, inst, api.InstancePost{Name: "c2", Project: "p2", Migration: true}, nil, &db.NodeInfo{Name: "m2"}, "", false, &operations.Operation{}, func(api.Operation) {})
	s.Req.ErrorContains(err, "Fake copy refused")

	select {
	case errs := <-results:
		for _, err := range errs {
			s.ErrorContains(err, crossMemberSnapshotRefusal)
		}

	default:
		s.Req.FailNow("The destination got no copy request")
	}

	s.requireSnapshotsUnchanged("c2")
	s.crossMemberRequireReleased("c1", "c2")
}
