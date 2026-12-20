package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/suite"
	"golang.org/x/sys/unix"

	incus "github.com/lxc/incus/v7/client"
	"github.com/lxc/incus/v7/internal/server/db"
	dbCluster "github.com/lxc/incus/v7/internal/server/db/cluster"
	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/instance/operationlock"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/project"
	"github.com/lxc/incus/v7/internal/server/state"
	internalUtil "github.com/lxc/incus/v7/internal/util"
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
	s.requireMoveSnapshots(name, time.Time{})
}

// requireMoveSnapshots checks that the instance still has exactly the snapshots "s1", with the given expiry, and "s2", without one.
func (s *instanceMoveTestSuite) requireMoveSnapshots(name string, s1Expiry time.Time) {
	inst, err := instance.LoadByProjectAndName(s.d.State(), api.ProjectDefaultName, name)
	s.Req.NoError(err)

	snaps, err := inst.Snapshots()
	s.Req.NoError(err)

	names := make([]string, 0, len(snaps))
	for _, snap := range snaps {
		names = append(names, snap.Name())
		expiry := time.Time{}
		if snap.Name() == name+"/s1" {
			expiry = s1Expiry
		}

		s.True(snap.ExpiryDate().Equal(expiry), snap.Name())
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

	err = migrateInstance(context.Background(), s.d.State(), inst, api.InstancePost{Pool: "poolB", Migration: true}, nil, nil, "", false, &operations.Operation{}, func(api.Operation) {})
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

	err = migrateInstance(context.Background(), s.d.State(), inst, api.InstancePost{Pool: "poolB", Migration: true}, nil, nil, "", false, &operations.Operation{}, func(api.Operation) {})
	s.Req.ErrorContains(err, "Fake copy refused")

	copyReq := api.InstancesPost{}
	s.Req.NoError(json.Unmarshal(<-bodies, &copyReq))
	s.Equal("changed", copyReq.Config["user.marker"])
}

// moveBackup is a stored backup of the move source: its database record and the content of its file.
type moveBackup struct {
	row     db.InstanceBackup
	content []byte
}

// backupPath returns the path of the file of the stored backup with the given full name.
func (s *instanceMoveTestSuite) backupPath(name string) string {
	return internalUtil.VarPath("backups", "instances", project.Instance(api.ProjectDefaultName, name))
}

// seedMoveBackups adds the stored backups "b1" and "b2" of inst, records and files, and returns them.
func (s *instanceMoveTestSuite) seedMoveBackups(inst instance.Instance) []moveBackup {
	created := time.Date(2026, time.December, 4, 10, 0, 0, 0, time.UTC)
	backups := []moveBackup{
		{row: db.InstanceBackup{InstanceID: inst.ID(), Name: inst.Name() + "/b1", CreationDate: created, InstanceOnly: true, OptimizedStorage: true}, content: []byte("backup one")},
		{row: db.InstanceBackup{InstanceID: inst.ID(), Name: inst.Name() + "/b2", CreationDate: created, ExpiryDate: created.AddDate(100, 0, 0), RootOnly: true}, content: []byte("backup two")},
	}

	for i, backup := range backups {
		err := s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
			err := tx.CreateInstanceBackup(ctx, backup.row)
			if err != nil {
				return err
			}

			// Keep the record as stored, with its ID.
			backups[i].row, err = tx.GetInstanceBackup(ctx, api.ProjectDefaultName, backup.row.Name)

			return err
		})
		s.Req.NoError(err)

		path := s.backupPath(backup.row.Name)
		s.Req.NoError(os.MkdirAll(filepath.Dir(path), 0o700))
		s.Req.NoError(os.WriteFile(path, backup.content, 0o600))
	}

	return backups
}

// requireMoveBackups checks backup ownership, names, metadata and file contents.
func (s *instanceMoveTestSuite) requireMoveBackups(instName string, ownerID int, parentName string, backups []moveBackup) {
	want := make([]string, 0, len(backups))
	for _, backup := range backups {
		_, backupName, _ := api.GetParentAndSnapshotName(backup.row.Name)
		want = append(want, parentName+"/"+backupName)
	}

	err := s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		names, err := tx.GetInstanceBackups(ctx, api.ProjectDefaultName, instName)
		if err != nil {
			return err
		}

		s.ElementsMatch(want, names)

		for i, backup := range backups {
			row, err := tx.GetInstanceBackup(ctx, api.ProjectDefaultName, want[i])
			if err != nil {
				return err
			}

			wantRow := backup.row
			wantRow.InstanceID = ownerID
			wantRow.Name = want[i]
			s.Equal(wantRow, row)
		}

		return nil
	})
	s.Req.NoError(err)

	for i, backup := range backups {
		content, err := os.ReadFile(s.backupPath(want[i]))
		s.Req.NoError(err)
		s.Equal(backup.content, content)
	}
}

// requireNoBackups checks that the instance has no backups.
func (s *instanceMoveTestSuite) requireNoBackups(instName string) {
	err := s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		names, err := tx.GetInstanceBackups(ctx, api.ProjectDefaultName, instName)
		s.Empty(names, instName)

		return err
	})
	s.Req.NoError(err)
}

// execSQL runs a statement on the cluster database, such as a trigger that makes a step of the move fail.
func (s *instanceMoveTestSuite) execSQL(stmt string) {
	err := s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		_, err := tx.Tx().ExecContext(ctx, stmt)

		return err
	})
	s.Req.NoError(err)
}

// startDaemonProxy passes the move's local requests on to the daemon.
func (s *instanceMoveTestSuite) startDaemonProxy() {
	daemonSocket := s.d.State().OS.GetUnixSocket()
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
}

// prepareMove prepares a move with backups and returns its source, temporary name, backups and request.
func (s *instanceMoveTestSuite) prepareMove(newName string) (instance.Instance, string, []moveBackup, api.InstancePost) {
	s.setupMoveSource()
	st := s.d.State()

	inst, err := instance.LoadByProjectAndName(st, api.ProjectDefaultName, "c1")
	s.Req.NoError(err)

	backups := s.seedMoveBackups(inst)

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

	s.startDaemonProxy()

	inst, err = instance.LoadByProjectAndName(st, api.ProjectDefaultName, "c1")
	s.Req.NoError(err)

	return inst, tmpName, backups, req
}

// runSuccessfulMove moves "c1" to "poolB", renamed to newName unless it's "c1", through the daemon itself and checks the result.
func (s *instanceMoveTestSuite) runSuccessfulMove(newName string) {
	inst, tmpName, backups, req := s.prepareMove(newName)
	st := s.d.State()

	err := migrateInstance(context.Background(), st, inst, req, nil, nil, "", false, &operations.Operation{}, func(api.Operation) {})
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

		for _, backup := range backups {
			s.NoFileExists(s.backupPath(backup.row.Name))
		}
	}

	// The moved instance has the backups, under its name and with their files.
	s.requireMoveBackups(newName, moved.ID(), newName, backups)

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

// TestMoveDeleteFailureRestoresBackups checks that the source keeps its backups when its delete fails after the copy.
func (s *instanceMoveTestSuite) TestMoveDeleteFailureRestoresBackups() {
	inst, tmpName, backups, req := s.prepareMove("c1")
	st := s.d.State()

	s.execSQL(fmt.Sprintf("CREATE TRIGGER refuse_source_delete BEFORE DELETE ON instances WHEN OLD.id = %d BEGIN SELECT RAISE(ABORT, 'Test source delete refused'); END", inst.ID()))

	err := migrateInstance(context.Background(), st, inst, req, nil, nil, "", false, &operations.Operation{}, func(api.Operation) {})
	s.Req.ErrorContains(err, "Test source delete refused")
	s.ErrorContains(err, "backup ownership restored")

	source, err := instance.LoadByProjectAndName(st, api.ProjectDefaultName, "c1")
	s.Req.NoError(err)
	s.Equal(inst.ID(), source.ID())

	moved, err := instance.LoadByProjectAndName(st, api.ProjectDefaultName, tmpName)
	s.Req.NoError(err)
	s.NotEqual(source.ID(), moved.ID())

	s.requireMoveBackups("c1", inst.ID(), "c1", backups)
	s.requireNoBackups(tmpName)
	s.Nil(operationlock.Get(api.ProjectDefaultName, "c1"))
	s.Nil(operationlock.Get(api.ProjectDefaultName, tmpName))
}

// TestMoveBackupRestoreFailureKeepsCopyOwnership checks that the copy keeps the backups when they can't be given back to the source.
func (s *instanceMoveTestSuite) TestMoveBackupRestoreFailureKeepsCopyOwnership() {
	inst, tmpName, backups, req := s.prepareMove("c1")
	st := s.d.State()

	s.execSQL(fmt.Sprintf("CREATE TRIGGER refuse_source_delete BEFORE DELETE ON instances WHEN OLD.id = %d BEGIN SELECT RAISE(ABORT, 'Test source delete refused'); END", inst.ID()))
	s.execSQL(fmt.Sprintf("CREATE TRIGGER refuse_backup_restore BEFORE UPDATE OF instance_id ON instances_backups WHEN NEW.instance_id = %d AND OLD.instance_id != NEW.instance_id BEGIN SELECT RAISE(ABORT, 'Test backup restore refused'); END", inst.ID()))

	moveErr := migrateInstance(context.Background(), st, inst, req, nil, nil, "", false, &operations.Operation{}, func(api.Operation) {})
	s.Req.ErrorContains(moveErr, "Test source delete refused")
	s.ErrorContains(moveErr, "Test backup restore refused")

	source, err := instance.LoadByProjectAndName(st, api.ProjectDefaultName, "c1")
	s.Req.NoError(err)
	s.Equal(inst.ID(), source.ID())

	moved, err := instance.LoadByProjectAndName(st, api.ProjectDefaultName, tmpName)
	s.Req.NoError(err)
	s.ErrorContains(moveErr, fmt.Sprintf("%q (ID %d)", tmpName, moved.ID()))

	s.requireMoveBackups(tmpName, moved.ID(), "c1", backups)
	s.requireNoBackups("c1")
	s.Nil(operationlock.Get(api.ProjectDefaultName, "c1"))
	s.Nil(operationlock.Get(api.ProjectDefaultName, tmpName))
}

// TestMoveRenameFailureKeepsBackups checks that the copy keeps the backups when its rename fails after the source delete.
func (s *instanceMoveTestSuite) TestMoveRenameFailureKeepsBackups() {
	inst, tmpName, backups, req := s.prepareMove("c1")
	st := s.d.State()

	s.execSQL("CREATE TRIGGER refuse_final_rename BEFORE UPDATE OF name ON instances WHEN NEW.name = 'c1' BEGIN SELECT RAISE(ABORT, 'Test final rename refused'); END")

	err := migrateInstance(context.Background(), st, inst, req, nil, nil, "", false, &operations.Operation{}, func(api.Operation) {})
	s.Req.ErrorContains(err, "Test final rename refused")

	_, err = instance.LoadByProjectAndName(st, api.ProjectDefaultName, "c1")
	s.True(api.StatusErrorCheck(err, http.StatusNotFound), err)

	moved, err := instance.LoadByProjectAndName(st, api.ProjectDefaultName, tmpName)
	s.Req.NoError(err)

	s.requireMoveBackups(tmpName, moved.ID(), "c1", backups)
	s.Nil(operationlock.Get(api.ProjectDefaultName, "c1"))
	s.Nil(operationlock.Get(api.ProjectDefaultName, tmpName))
}

// allowStoredBackups lets the mock daemon create a stored backup of "c1" and returns a function that creates one.
func (s *instanceMoveTestSuite) allowStoredBackups(client incus.InstanceServer) func(name string) (incus.Operation, error) {
	httpClient, err := client.GetHTTPClient()
	s.Req.NoError(err)
	httpClient.Timeout = 30 * time.Second

	inst, err := instance.LoadByProjectAndName(s.d.State(), api.ProjectDefaultName, "c1")
	s.Req.NoError(err)

	// The backup index needs the instance directory; the mock storage gives no snapshot config, and "none" needs no compressor.
	s.Req.NoError(os.MkdirAll(inst.Path(), 0o711))

	return func(name string) (incus.Operation, error) {
		return client.CreateInstanceBackup("c1", api.InstanceBackupsPost{Name: name, InstanceOnly: true, CompressionAlgorithm: "none"})
	}
}

// TestMoveSameMemberRefusesBackupCreation checks that stored backups can't be created while a same-member move copies the source.
func (s *instanceMoveTestSuite) TestMoveSameMemberRefusesBackupCreation() {
	client := s.setupMoveSource()
	createBackup := s.allowStoredBackups(client)

	results := make(chan error, 1)
	s.startFakeMoveTarget(func(_ []byte) {
		op, err := createBackup("b9")
		if err == nil {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			err = op.WaitContext(ctx)
			cancel()
		}

		results <- err
	})

	inst, err := instance.LoadByProjectAndName(s.d.State(), api.ProjectDefaultName, "c1")
	s.Req.NoError(err)

	err = migrateInstance(context.Background(), s.d.State(), inst, api.InstancePost{Pool: "poolB", Migration: true}, nil, nil, "", false, &operations.Operation{}, func(api.Operation) {})
	s.Req.ErrorContains(err, "Fake copy refused")

	select {
	case err := <-results:
		s.ErrorContains(err, `Instance backups can't be created while the instance is busy running a "move" operation`)
	case <-time.After(30 * time.Second):
		s.Req.Fail("Backup creation during the move didn't end")
	}

	s.requireNoBackups("c1")
	s.NoFileExists(s.backupPath("c1/b9"))

	// The failed move released the source.
	op, err := createBackup("b10")
	s.Req.NoError(err)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	s.Req.NoError(op.WaitContext(ctx))

	info, err := os.Stat(s.backupPath("c1/b10"))
	s.Req.NoError(err)
	s.Positive(info.Size())
}

// TestMoveSameMemberRefusesActiveBackupCreation checks that a same-member move is refused while a stored backup is created.
func (s *instanceMoveTestSuite) TestMoveSameMemberRefusesActiveBackupCreation() {
	client := s.setupMoveSource()
	createBackup := s.allowStoredBackups(client)
	st := s.d.State()

	// Hold the creation where it opens its file, after it created its record.
	fifoPath := s.backupPath("c1/b9")
	s.Req.NoError(os.MkdirAll(filepath.Dir(fifoPath), 0o700))
	s.Req.NoError(unix.Mkfifo(fifoPath, 0o600))

	op, err := createBackup("b9")
	s.Req.NoError(err)

	serverOp, err := operations.OperationGetInternal(op.Get().ID)
	s.Req.NoError(err)

	defer client.Disconnect()

	// Finish the creation before the suite stops the daemon, also when an assertion fails.
	finish := sync.OnceValue(func() error {
		reader, err := os.OpenFile(fifoPath, os.O_RDWR, 0)
		if err != nil {
			return err
		}

		drained := make(chan struct{})
		go func() {
			defer close(drained)

			_, _ = io.Copy(io.Discard, reader)
		}()

		finishCtx, finishCancel := context.WithTimeout(context.Background(), 30*time.Second)
		err = serverOp.Wait(finishCtx)
		finishCancel()

		_ = reader.Close()

		select {
		case <-drained:
		case <-time.After(30 * time.Second):
			err = errors.Join(err, errors.New("Backup FIFO reader didn't end"))
		}

		return err
	})

	defer func() { s.NoError(finish()) }()

	pollCtx, pollCancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer pollCancel()

	s.Req.Eventually(func() bool {
		var names []string
		err := st.DB.Cluster.Transaction(pollCtx, func(ctx context.Context, tx *db.ClusterTx) error {
			var err error

			names, err = tx.GetInstanceBackups(ctx, api.ProjectDefaultName, "c1")

			return err
		})

		return err == nil && len(names) == 1
	}, 30*time.Second, 10*time.Millisecond)

	copied := make(chan struct{}, 2)
	s.startFakeMoveTarget(func(_ []byte) { copied <- struct{}{} })

	inst, err := instance.LoadByProjectAndName(st, api.ProjectDefaultName, "c1")
	s.Req.NoError(err)

	err = migrateInstance(context.Background(), st, inst, api.InstancePost{Pool: "poolB", Migration: true}, nil, nil, "", false, &operations.Operation{}, func(api.Operation) {})
	s.Req.ErrorContains(err, "Instance is busy creating backups")
	s.Empty(copied)

	s.Req.NoError(finish())

	// The finished creation released the source.
	err = migrateInstance(context.Background(), st, inst, api.InstancePost{Pool: "poolB", Migration: true}, nil, nil, "", false, &operations.Operation{}, func(api.Operation) {})
	s.Req.ErrorContains(err, "Fake copy refused")
	s.Len(copied, 1)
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

	err = migrateInstance(context.Background(), st, inst, api.InstancePost{Name: "c2", Pool: "poolB", Migration: true}, nil, nil, "", false, &operations.Operation{}, func(api.Operation) {})
	s.Req.ErrorContains(err, "Fake copy refused")

	for _, err := range <-results {
		s.ErrorContains(err, `Instance snapshots can't be changed while the instance is busy running a "move" operation`)
	}

	s.requireSnapshotsUnchanged("c2")
	s.Nil(operationlock.Get(api.ProjectDefaultName, "c1"))
	s.Nil(operationlock.Get(api.ProjectDefaultName, "c2"))
}

// moveBackupStorageProbe records whether a refused move reaches storage.
type moveBackupStorageProbe struct {
	instance.Instance

	calls int
}

// StoragePool stops the move before it can modify storage.
func (i *moveBackupStorageProbe) StoragePool() (string, error) {
	i.calls++
	return "", errors.New("Migration reached storage")
}

// requireStoredBackupsRefusal checks the refusal to move "c1" with its stored backups "b1" and "b2".
func (s *instanceMoveTestSuite) requireStoredBackupsRefusal(err error) {
	s.Req.ErrorContains(err, `Can't move instance "c1" in project "default": it has stored backups (`)
	s.True(strings.Contains(err.Error(), "(b1, b2)") || strings.Contains(err.Error(), "(b2, b1)"), err.Error())
}

// TestMoveMemberRefusesStoredBackups checks that a move to another member refuses an instance with stored backups before touching its storage.
func (s *instanceMoveTestSuite) TestMoveMemberRefusesStoredBackups() {
	s.setupMoveSource()
	st := s.d.State()
	inst, err := instance.LoadByProjectAndName(st, api.ProjectDefaultName, "c1")
	s.Req.NoError(err)

	backups := s.seedMoveBackups(inst)
	probe := &moveBackupStorageProbe{Instance: inst}
	err = migrateInstance(context.Background(), st, probe, api.InstancePost{Migration: true}, nil, &db.NodeInfo{Name: "B"}, "", false, &operations.Operation{}, func(api.Operation) {})
	s.requireStoredBackupsRefusal(err)
	s.Zero(probe.calls)
	s.requireMoveBackups(inst.Name(), inst.ID(), inst.Name(), backups)
}

// TestMoveProjectRefusesStoredBackups checks that a project move on the same member refuses an instance with stored backups before copying it.
func (s *instanceMoveTestSuite) TestMoveProjectRefusesStoredBackups() {
	s.setupMoveSource()
	st := s.d.State()
	inst, err := instance.LoadByProjectAndName(st, api.ProjectDefaultName, "c1")
	s.Req.NoError(err)

	backups := s.seedMoveBackups(inst)
	err = st.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		_, err := dbCluster.CreateProject(ctx, tx.Tx(), dbCluster.Project{Name: "p2"})
		return err
	})
	s.Req.NoError(err)

	copied := make(chan struct{}, 1)
	s.startFakeMoveTarget(func(_ []byte) { copied <- struct{}{} })

	err = migrateInstance(context.Background(), st, inst, api.InstancePost{Project: "p2", Migration: true}, nil, nil, "", false, &operations.Operation{}, func(api.Operation) {})
	s.requireStoredBackupsRefusal(err)
	s.Empty(copied)
	s.requireMoveBackups(inst.Name(), inst.ID(), inst.Name(), backups)
	s.Nil(operationlock.Get(api.ProjectDefaultName, inst.Name()))
}

// evacuateRunningInstance exercises the stop decision without starting a guest.
type evacuateRunningInstance struct {
	instance.Instance
}

// IsRunning makes evacuation plan a stop before a cold migration.
func (i *evacuateRunningInstance) IsRunning() bool { return true }

// TestEvacuateRefusesDependentVolumeBackupsBeforeStop checks that an evacuation leaves a running instance as it is when its move would delete the stored backups of a dependent volume.
func (s *instanceMoveTestSuite) TestEvacuateRefusesDependentVolumeBackupsBeforeStop() {
	st := s.d.State()
	ctx := context.Background()
	pool := daemonTestSuiteDefaultStoragePool
	s.createDependentVolume(pool, "data", "b1")
	inst := s.createDependentInstance("c1", pool, map[string]map[string]string{
		"data": {"type": "disk", "path": "/mnt", "pool": pool, "source": "data", "dependent": "true"},
	})
	backups := s.dependentVolumeBackups(pool, "data")

	err := st.DB.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
		err := tx.UpdateNodeStatus(1, db.ClusterMemberStateEvacuating)
		if err != nil {
			return err
		}

		_, err = tx.CreateNode("B", "10.0.0.2:8443")
		if err != nil {
			return err
		}

		return tx.SetNodeHeartbeat("10.0.0.2:8443", time.Now())
	})
	s.Req.NoError(err)

	stops := 0
	moves := 0
	opts := evacuateOpts{
		s:             st,
		mode:          "migrate",
		srcMemberName: inst.Location(),
		stopInstance: func(_ *state.State, _ instance.Instance, _ string) error {
			stops++
			return nil
		},
		migrateInstance: func(_ context.Context, _ *state.State, _ instance.Instance, _ *db.NodeInfo, _ *db.NodeInfo, _ string, _ bool, _ *operations.Operation) (bool, error) {
			moves++
			return false, nil
		},
		op: &operations.Operation{},
	}

	err = evacuateProjectInstances(ctx, newInstanceLimiter(1), []instance.Instance{&evacuateRunningInstance{Instance: inst}}, opts)
	s.Req.ErrorContains(err, "which would delete their stored backups ("+pool+"/data: b1)")
	s.ErrorContains(err, "instance \"c1\" in project \"default\"")
	s.Zero(stops)
	s.Zero(moves)
	s.Empty(inst.LocalConfig()["volatile.evacuate.origin"])
	s.True(s.dependentVolumeExists(pool, "data"))
	s.Equal(backups, s.dependentVolumeBackups(pool, "data"))
}

// createDependentVolume adds the record of a dependent custom volume on the pool and, unless backup is empty, a stored backup of it.
func (s *instanceMoveTestSuite) createDependentVolume(poolName string, name string, backup string) int64 {
	var volID int64

	err := s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		poolID, err := tx.GetStoragePoolID(ctx, poolName)
		if err != nil {
			return err
		}

		volID, err = tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, name, "", db.StoragePoolVolumeTypeCustom, poolID, map[string]string{"dependent": "true"}, db.StoragePoolVolumeContentTypeFS, time.Now())
		if err != nil {
			return err
		}

		if backup == "" {
			return nil
		}

		return tx.CreateStoragePoolVolumeBackup(ctx, db.StoragePoolVolumeBackup{VolumeID: volID, Name: name + "/" + backup, CreationDate: time.Now()})
	})
	s.Req.NoError(err)

	return volID
}

// dependentVolumeExists returns whether the custom volume exists on this member.
func (s *instanceMoveTestSuite) dependentVolumeExists(poolName string, name string) bool {
	err := s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		poolID, err := tx.GetStoragePoolID(ctx, poolName)
		if err != nil {
			return err
		}

		_, err = tx.GetStoragePoolVolume(ctx, poolID, api.ProjectDefaultName, db.StoragePoolVolumeTypeCustom, name, true)

		return err
	})
	if api.StatusErrorCheck(err, http.StatusNotFound) {
		return false
	}

	s.Req.NoError(err)

	return true
}

// dependentVolumeBackups returns the names of the stored backups of the custom volumes of that name on the pool.
func (s *instanceMoveTestSuite) dependentVolumeBackups(poolName string, name string) []string {
	backups := []string{}

	err := s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		poolID, err := tx.GetStoragePoolID(ctx, poolName)
		if err != nil {
			return err
		}

		rows, err := tx.GetStoragePoolVolumeBackups(ctx, api.ProjectDefaultName, name, poolID)
		if err != nil {
			return err
		}

		backups = []string{}
		for _, row := range rows {
			backups = append(backups, row.Name)
		}

		return nil
	})
	s.Req.NoError(err)

	return backups
}

// createDependentInstance creates the stopped container name with its root disk on rootPool and the given other disks.
func (s *instanceMoveTestSuite) createDependentInstance(name string, rootPool string, disks map[string]map[string]string) instance.Instance {
	st := s.d.State()
	root := map[string]string{"type": "disk", "path": "/", "pool": rootPool}

	inst, op, _, err := instance.CreateInternal(st, db.InstanceArgs{Type: instancetype.Container, Name: name, Devices: deviceConfig.Devices{"root": root}}, nil, true, true, false)
	s.Req.NoError(err)
	op.Done(nil)

	s.createVolumeRecord(name, rootPool)

	// Added directly, as the device validation of the mock pools looks volumes up in the pool with ID 1.
	devices := map[string]map[string]string{"root": root}
	maps.Copy(devices, disks)

	err = st.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		dbDevices, err := dbCluster.APIToDevices(devices)
		if err != nil {
			return err
		}

		return dbCluster.UpdateInstanceDevices(ctx, tx.Tx(), int64(inst.ID()), dbDevices)
	})
	s.Req.NoError(err)

	inst, err = instance.LoadByProjectAndName(st, api.ProjectDefaultName, name)
	s.Req.NoError(err)

	return inst
}

// TestMoveRefusesDependentVolumeBackups checks that a move doesn't start while it would delete the stored backups of a dependent volume.
func (s *instanceMoveTestSuite) TestMoveRefusesDependentVolumeBackups() {
	st := s.d.State()
	ctx := context.Background()

	// Loading a ceph pool only looks up these tools and asks rbd for its version.
	binDir := s.T().TempDir()
	for _, name := range []string{"ceph", "rbd"} {
		err := os.WriteFile(filepath.Join(binDir, name), []byte("#!/bin/sh\necho 'ceph version 19.2.0 (0) squid (stable)'\n"), 0o755)
		s.Req.NoError(err)
	}

	s.T().Setenv("PATH", binDir)

	for _, pool := range []struct{ name, driver string }{{"poolB", "mock"}, {"shared", "ceph"}, {"shared2", "ceph"}} {
		_, err := dbStoragePoolCreateAndUpdateCache(ctx, st, pool.name, "", pool.driver, map[string]string{})
		s.Req.NoError(err)
	}

	// Project "p2" has its own storage volumes.
	var memberID int64
	err := st.DB.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
		id, err := dbCluster.CreateProject(ctx, tx.Tx(), dbCluster.Project{Name: "p2"})
		if err != nil {
			return err
		}

		err = dbCluster.CreateProjectConfig(ctx, tx.Tx(), id, map[string]string{"features.storage.volumes": "true"})
		if err != nil {
			return err
		}

		memberID, err = tx.CreateNode("member2", "10.0.0.2:8443")

		return err
	})
	s.Req.NoError(err)

	var copiesLock sync.Mutex
	copies := 0
	s.startFakeMoveTarget(func([]byte) {
		copiesLock.Lock()
		copies++
		copiesLock.Unlock()
	})

	copyCount := func() int {
		copiesLock.Lock()
		defer copiesLock.Unlock()

		return copies
	}

	for i, tc := range []struct {
		name    string
		shared  bool
		backup  bool
		alias   bool
		setup   func(volName string)
		req     func(volName string) api.InstancePost
		refused bool
	}{
		{name: "pool-override", backup: true, alias: true, refused: true, req: func(v string) api.InstancePost {
			return api.InstancePost{Pool: "poolB", Migration: true, Devices: api.DevicesMap{"data": {"type": "disk", "path": "/mnt", "pool": "poolB", "source": v, "dependent": "true"}}}
		}},
		{name: "source-override", backup: true, refused: true, req: func(v string) api.InstancePost {
			return api.InstancePost{Pool: "poolB", Migration: true, Devices: api.DevicesMap{"data": {"type": "disk", "path": "/mnt", "pool": daemonTestSuiteDefaultStoragePool, "source": v + "-new", "dependent": "true"}}}
		}},
		{name: "rename-and-pool-override", backup: true, refused: true, req: func(v string) api.InstancePost {
			return api.InstancePost{Name: "renamed", Pool: "poolB", Migration: true, Devices: api.DevicesMap{"data": {"type": "disk", "path": "/mnt", "pool": "poolB", "source": v, "dependent": "true"}}}
		}},
		{name: "project-change", backup: true, refused: true, req: func(string) api.InstancePost {
			return api.InstancePost{Project: "p2", Migration: true}
		}},
		{name: "shared-pool-override", shared: true, backup: true, refused: true, req: func(v string) api.InstancePost {
			return api.InstancePost{Pool: "shared2", Migration: true, Devices: api.DevicesMap{"data": {"type": "disk", "path": "/mnt", "pool": "shared2", "source": v, "dependent": "true"}}}
		}},
		{name: "shared-project-change", shared: true, backup: true, refused: true, req: func(string) api.InstancePost {
			return api.InstancePost{Project: "p2", Migration: true}
		}},
		{name: "shared-kept", shared: true, backup: true, req: func(string) api.InstancePost {
			return api.InstancePost{Pool: "shared2", Migration: true}
		}},
		{name: "no-backups", req: func(v string) api.InstancePost {
			return api.InstancePost{Pool: "poolB", Migration: true, Devices: api.DevicesMap{"data": {"type": "disk", "path": "/mnt", "pool": "poolB", "source": v, "dependent": "true"}}}
		}},
		{name: "backups-of-same-name-elsewhere", setup: func(v string) {
			s.createDependentVolume("poolB", v, "other-pool")

			// A volume of the same name and pool on another member.
			otherID := s.createDependentVolume(daemonTestSuiteDefaultStoragePool, v, "other-member")
			s.execSQL(fmt.Sprintf("UPDATE storage_volumes SET node_id = %d WHERE id = %d", memberID, otherID))
		}, req: func(v string) api.InstancePost {
			return api.InstancePost{Pool: "poolB", Migration: true, Devices: api.DevicesMap{"data": {"type": "disk", "path": "/mnt", "pool": daemonTestSuiteDefaultStoragePool, "source": v + "-new", "dependent": "true"}}}
		}},
	} {
		s.Run(tc.name, func() {
			require := s.Require()

			instName := fmt.Sprintf("c%d", i)
			volName := fmt.Sprintf("vol%d", i)
			pool := daemonTestSuiteDefaultStoragePool
			if tc.shared {
				pool = "shared"
			}

			if tc.setup != nil {
				tc.setup(volName)
			}

			backup := ""
			if tc.backup {
				backup = "backup0"
			}

			s.createDependentVolume(pool, volName, backup)
			disks := map[string]map[string]string{"data": {"type": "disk", "path": "/mnt", "pool": pool, "source": volName, "dependent": "true"}}
			if tc.alias {
				disks["alias"] = map[string]string{"type": "disk", "path": "/alias", "pool": pool, "source": volName, "dependent": "true"}
			}

			inst := s.createDependentInstance(instName, pool, disks)
			backupsBefore := s.dependentVolumeBackups(pool, volName)

			// The ceph pools are only treated as shared when they are really loaded.
			if tc.shared {
				s.d.os.MockMode = false
				defer func() { s.d.os.MockMode = true }()
			}

			before := copyCount()
			err := migrateInstance(ctx, st, inst, tc.req(volName), nil, nil, "", false, &operations.Operation{}, func(api.Operation) {})

			if !tc.refused {
				require.ErrorContains(err, "Fake copy refused")
				require.Equal(before+1, copyCount())

				return
			}

			require.ErrorContains(err, fmt.Sprintf("Can't move instance %q", instName))
			require.ErrorContains(err, "which would delete their stored backups ("+pool+"/"+volName+": backup0)")
			require.Equal(before, copyCount(), "The move started copying")

			// Nothing was changed: no rename, the volume and its backup are unchanged, no lock is left.
			_, err = instance.LoadByProjectAndName(st, api.ProjectDefaultName, instName)
			require.NoError(err)

			require.True(s.dependentVolumeExists(pool, volName))
			require.Equal(backupsBefore, s.dependentVolumeBackups(pool, volName))
			require.Nil(operationlock.Get(api.ProjectDefaultName, instName))
		})
	}
}

// TestCleanupDependentDisksKeepsVolumesWithBackups checks that the cleanup after a move keeps the dependent volumes that have stored backups.
func (s *instanceMoveTestSuite) TestCleanupDependentDisksKeepsVolumesWithBackups() {
	st := s.d.State()
	ctx := context.Background()

	_, err := dbStoragePoolCreateAndUpdateCache(ctx, st, "dirpool", "", "dir", map[string]string{"source": s.T().TempDir()})
	s.Req.NoError(err)

	// "kept" has a stored backup, "deleted" none, and the backups of "unlisted" can't be listed.
	s.createDependentVolume("dirpool", "kept", "backup0")
	s.createDependentVolume("dirpool", "deleted", "")
	s.createDependentVolume("dirpool", "unlisted", "backup0")
	s.execSQL("UPDATE storage_volumes_backups SET volume_only = 'invalid' WHERE name = 'unlisted/backup0'")

	err = st.DB.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
		poolID, err := tx.GetStoragePoolID(ctx, "dirpool")
		if err != nil {
			return err
		}

		_, err = tx.GetStoragePoolVolumeBackups(ctx, api.ProjectDefaultName, "unlisted", poolID)

		return err
	})
	s.Req.Error(err, "The broken backup record can be listed")

	backupFile := internalUtil.VarPath("backups", "custom", "dirpool", project.StorageVolume(api.ProjectDefaultName, "kept"), "backup0")
	s.Req.NoError(os.MkdirAll(filepath.Dir(backupFile), 0o700))
	s.Req.NoError(os.WriteFile(backupFile, []byte("volume backup"), 0o600))

	disks := map[string]map[string]string{}
	for _, name := range []string{"kept", "deleted", "unlisted"} {
		disks[name] = map[string]string{"type": "disk", "path": "/mnt/" + name, "pool": "dirpool", "source": name, "dependent": "true"}
	}

	inst := s.createDependentInstance("c1", daemonTestSuiteDefaultStoragePool, disks)

	// The dir pool is only a real pool when MockMode is off.
	s.d.os.MockMode = false
	err = cleanupDependentDisks(st, inst, nil, "", &operations.Operation{})
	s.d.os.MockMode = true
	s.Req.NoError(err)

	s.True(s.dependentVolumeExists("dirpool", "kept"))
	s.Equal([]string{"kept/backup0"}, s.dependentVolumeBackups("dirpool", "kept"))
	s.FileExists(backupFile)
	s.False(s.dependentVolumeExists("dirpool", "deleted"))
	s.True(s.dependentVolumeExists("dirpool", "unlisted"))
}
