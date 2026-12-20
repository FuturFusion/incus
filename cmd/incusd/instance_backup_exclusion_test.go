package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sys/unix"

	incus "github.com/lxc/incus/v7/client"
	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/operationlock"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/idmap"
)

const (
	backupExclusionSnapshotRefusal = "Instance snapshots can't be changed while the instance is busy creating backups"
	backupExclusionRestoreRefusal  = "Instance snapshots can't be restored while the instance is busy creating backups"
	backupExclusionBackupRefusal   = "Instance backups can't be created while the instance is busy deleting snapshots"
	backupExclusionProbeError      = `Unsupported backup target protocol "probe"`
)

// backupExclusionHeldDelete blocks a snapshot's deletion until released, or fails it with fail.
type backupExclusionHeldDelete struct {
	instance.Instance

	entered chan struct{}
	release chan struct{}
	fail    error
}

// Delete signals its start, waits for the release and then fails or deletes the snapshot.
func (i *backupExclusionHeldDelete) Delete(deleteSnapshots bool, deleteVolumes bool) error {
	close(i.entered)
	select {
	case <-i.release:
	case <-time.After(30 * time.Second):
		return errors.New("The snapshot deletion hold timed out")
	}

	if i.fail != nil {
		return i.fail
	}

	return i.Instance.Delete(deleteSnapshots, deleteVolumes)
}

// backupExclusionRestored runs restore in place of the snapshot restore of the instance it wraps.
type backupExclusionRestored struct {
	instance.Container

	restore func(restoreInstance func() error) error
}

// Restore runs the replacement, which gets the function doing the real restore.
func (i *backupExclusionRestored) Restore(source instance.Instance, stateful bool, diskOnly bool) error {
	return i.restore(func() error { return i.Container.Restore(source, stateful, diskOnly) })
}

// backupExclusionWrapRestore makes restores of "c1" run restore until the returned function is called.
func backupExclusionWrapRestore(restore func(restoreInstance func() error) error) func() {
	return liveMoveWrapLoad("c1", func(inst instance.Instance) instance.Instance {
		c, ok := inst.(instance.Container)
		if !ok {
			return inst
		}

		return &backupExclusionRestored{Container: c, restore: restore}
	})
}

// backupExclusionGated holds the first ID call of the backup run that loaded it, after the backup's admission.
type backupExclusionGated struct {
	instance.Container

	gate *backupExclusionGate
}

// backupExclusionGate is shared by the wrappers of one hold.
type backupExclusionGate struct {
	once    sync.Once
	entered chan struct{}
	release chan struct{}
}

// ID blocks its first caller until the gate is released.
func (i *backupExclusionGated) ID() int {
	first := false
	i.gate.once.Do(func() { first = true })
	if first {
		close(i.gate.entered)
		select {
		case <-i.gate.release:
		case <-time.After(30 * time.Second):
			return -1
		}
	}

	return i.Container.ID()
}

// backupExclusionLoaded runs used when the creation of a backup reads the idmap of the instance it wraps.
type backupExclusionLoaded struct {
	instance.Container

	used func()
}

// DiskIdmap reports the use of the instance.
func (i *backupExclusionLoaded) DiskIdmap() (*idmap.Set, error) {
	i.used()

	return i.Container.DiskIdmap()
}

// backupExclusionRefused returns the error of a reservation that should be refused, releasing it if it was granted.
func backupExclusionRefused(release func(), err error) error {
	if release != nil {
		release()
	}

	return err
}

// backupExclusionDirect creates a direct backup of "c1" into a new file and returns the bytes received and the error.
func (s *instanceMoveTestSuite) backupExclusionDirect(client incus.InstanceServer) (int64, error) {
	f, err := os.CreateTemp(s.T().TempDir(), "direct")
	s.Require().NoError(err)
	defer func() { _ = f.Close() }()

	err = client.CreateInstanceBackupStream("c1", api.InstanceBackupsPost{InstanceOnly: true, CompressionAlgorithm: "none"}, &incus.BackupFileRequest{BackupFile: f})

	info, statErr := f.Stat()
	s.Require().NoError(statErr)

	return info.Size(), err
}

// backupExclusionAwaitBackupsDone waits until a finished direct stream's operation released "c1", which a same-member move lock shows while no other change runs.
func (s *instanceMoveTestSuite) backupExclusionAwaitBackupsDone() {
	s.Require().Eventually(func() bool {
		op, err := operationlock.CreateMove(api.ProjectDefaultName, "c1", nil)
		if err != nil {
			return false
		}

		op.Done(nil)

		return true
	}, 30*time.Second, 10*time.Millisecond)
}

// backupExclusionTarget creates a target backup of "c1" whose upload fails at once, and returns the operation's error.
func (s *instanceMoveTestSuite) backupExclusionTarget(client incus.InstanceServer) error {
	op, err := client.CreateInstanceBackup("c1", api.InstanceBackupsPost{InstanceOnly: true, CompressionAlgorithm: "none", Target: &api.BackupTarget{Protocol: "probe", URL: "https://127.0.0.1:1/x"}})

	return liveMoveWait(op, err)
}

// backupExclusionRequireRefusedBackups checks that stored, direct and target backups of "c1" are all refused with refusal.
func (s *instanceMoveTestSuite) backupExclusionRequireRefusedBackups(client incus.InstanceServer, createBackup func(string) (incus.Operation, error), storedName string, refusal string) {
	s.EqualError(liveMoveWait(createBackup(storedName)), refusal, "stored")

	size, err := s.backupExclusionDirect(client)
	s.EqualError(err, refusal, "direct")
	s.True(api.StatusErrorCheck(err, http.StatusConflict), "direct status: %v", err)
	s.Zero(size, "direct bytes")

	s.EqualError(s.backupExclusionTarget(client), refusal, "target")
}

// backupExclusionHoldStored starts the stored backup name of "c1" held where it opens its file, and returns the function finishing it.
func (s *instanceMoveTestSuite) backupExclusionHoldStored(createBackup func(string) (incus.Operation, error), name string) func() error {
	fifoPath := s.backupPath("c1/" + name)
	s.Req.NoError(os.MkdirAll(filepath.Dir(fifoPath), 0o700))
	s.Req.NoError(unix.Mkfifo(fifoPath, 0o600))

	op, err := createBackup(name)
	s.Req.NoError(err)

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

		serverOp, err := operations.OperationGetInternal(op.Get().ID)
		if err == nil {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			err = serverOp.Wait(ctx)
			cancel()
		}

		_ = reader.Close()

		select {
		case <-drained:
		case <-time.After(30 * time.Second):
			err = errors.Join(err, errors.New("Backup FIFO reader didn't end"))
		}

		return err
	})

	handedOff := false
	defer func() {
		if !handedOff {
			s.NoError(finish())
		}
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	s.Req.Eventually(func() bool {
		var names []string
		err := s.d.State().DB.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
			var err error
			names, err = tx.GetInstanceBackups(ctx, api.ProjectDefaultName, "c1")

			return err
		})
		if err != nil {
			return false
		}

		for _, backupName := range names {
			if backupName == "c1/"+name {
				return true
			}
		}

		return false
	}, 30*time.Second, 10*time.Millisecond)

	handedOff = true

	return finish
}

// backupExclusionDeleteSnapshot deletes a snapshot of "c1" through the API and returns the operation's error.
func (s *instanceMoveTestSuite) backupExclusionDeleteSnapshot(client incus.InstanceServer, name string) error {
	op, err := client.DeleteInstanceSnapshot("c1", name)

	return liveMoveWait(op, err)
}

// backupExclusionPrune runs the expiry prune of the snapshot name of "c1" and returns its error.
func (s *instanceMoveTestSuite) backupExclusionPrune(name string) error {
	snap, err := instance.LoadByProjectAndName(s.d.State(), api.ProjectDefaultName, "c1/"+name)
	s.Require().NoError(err)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	return pruneExpiredInstanceSnapshots(ctx, []instance.Instance{snap})
}

// backupExclusionSnapshotExists returns whether the snapshot name of "c1" still exists.
func (s *instanceMoveTestSuite) backupExclusionSnapshotExists(name string) bool {
	_, err := instance.LoadByProjectAndName(s.d.State(), api.ProjectDefaultName, "c1/"+name)

	return err == nil
}

// TestBackupExcludesSnapshotDeletion checks that a running backup refuses API snapshot deletions and skips expiry prunes, but not other snapshot changes.
func (s *instanceMoveTestSuite) TestBackupExcludesSnapshotDeletion() {
	client := s.setupMoveSource()
	createBackup := s.allowStoredBackups(client)
	defer client.Disconnect()

	finish := s.backupExclusionHoldStored(createBackup, "b1")
	defer func() { s.NoError(finish()) }()

	s.EqualError(s.backupExclusionDeleteSnapshot(client, "s1"), backupExclusionSnapshotRefusal)
	s.True(s.backupExclusionSnapshotExists("s1"), "s1 deleted during the backup")

	s.NoError(s.backupExclusionPrune("s2"))
	s.True(s.backupExclusionSnapshotExists("s2"), "s2 pruned during the backup")

	// Other snapshot changes and creations are not refused by a backup.
	s.NoError(backupExclusionRefused(operationlock.ReserveSnapshotChange(api.ProjectDefaultName, "c1")))
	s.NoError(backupExclusionRefused(operationlock.ReserveSnapshotCreation(api.ProjectDefaultName, "c1", nil)))

	s.Req.NoError(finish())

	// The finished backup released the instance.
	s.NoError(s.backupExclusionDeleteSnapshot(client, "s1"))
	s.False(s.backupExclusionSnapshotExists("s1"))
	s.NoError(s.backupExclusionPrune("s2"))
	s.False(s.backupExclusionSnapshotExists("s2"))
}

// backupExclusionHoldDeletion starts an API deletion of s1 ("delete") or an expiry prune of s2 ("prune") held in its Delete, and returns the function releasing it and returning its error.
func (s *instanceMoveTestSuite) backupExclusionHoldDeletion(client incus.InstanceServer, holder string, fail error) func() error {
	req := s.Require()
	held := &backupExclusionHeldDelete{entered: make(chan struct{}), release: make(chan struct{}), fail: fail}
	release := sync.OnceFunc(func() { close(held.release) })
	done := make(chan error, 1)

	if holder == "delete" {
		restore := liveMoveWrapLoad("c1/s1", func(inst instance.Instance) instance.Instance {
			held.Instance = inst

			return held
		})
		defer restore()

		op, err := client.DeleteInstanceSnapshot("c1", "s1")
		req.NoError(err)
		go func() { done <- liveMoveWait(op, nil) }()
	} else {
		snap, err := instance.LoadByProjectAndName(s.d.State(), api.ProjectDefaultName, "c1/s2")
		req.NoError(err)
		held.Instance = snap
		go func() { done <- pruneExpiredInstanceSnapshots(context.Background(), []instance.Instance{held}) }()
	}

	select {
	case <-held.entered:
	case <-time.After(30 * time.Second):
		release()
		req.FailNow("The snapshot deletion didn't start")
	}

	return sync.OnceValue(func() error {
		release()

		select {
		case err := <-done:
			return err
		case <-time.After(30 * time.Second):
			return errors.New("The snapshot deletion didn't end")
		}
	})
}

// TestSnapshotDeletionExcludesBackups checks that a running API snapshot deletion or expiry prune refuses every backup kind.
func (s *instanceMoveTestSuite) TestSnapshotDeletionExcludesBackups() {
	client := s.setupMoveSource()
	createBackup := s.allowStoredBackups(client)
	defer client.Disconnect()

	for _, holder := range []string{"delete", "prune"} {
		s.Run(holder, func() {
			req := s.Require()
			finish := s.backupExclusionHoldDeletion(client, holder, nil)
			defer func() { _ = finish() }()

			s.backupExclusionRequireRefusedBackups(client, createBackup, "b-"+holder, backupExclusionBackupRefusal)
			req.NoError(finish())

			// The finished deletion released the instance.
			req.NoError(liveMoveWait(createBackup("b-" + holder + "-after")))
			size, err := s.backupExclusionDirect(client)
			req.NoError(err)
			s.Positive(size)
			s.backupExclusionAwaitBackupsDone()
		})
	}
}

// TestBackupKindsExcludedDuringMigration checks that direct and target backups are refused during live migrations and cross-member moves, as stored ones are.
func (s *instanceMoveTestSuite) TestBackupKindsExcludedDuringMigration() {
	client := s.setupMoveSource()
	createBackup := s.allowStoredBackups(client)
	defer client.Disconnect()

	tests := []struct {
		name    string
		reserve func(string, string) (func(), error)
		refusal string
	}{
		{name: "live", reserve: operationlock.ReserveLiveMigration, refusal: "Instance backups can't be created while the instance is undergoing live migration"},
		{name: "cross-member", reserve: operationlock.ReserveCrossMemberMove, refusal: crossMemberBackupRefusal},
	}

	for _, tt := range tests {
		s.Run(tt.name, func() {
			req := s.Require()
			release, err := tt.reserve(api.ProjectDefaultName, "c1")
			req.NoError(err)
			defer release()

			s.backupExclusionRequireRefusedBackups(client, createBackup, "b-"+tt.name, tt.refusal)

			release()
			size, err := s.backupExclusionDirect(client)
			req.NoError(err)
			s.Positive(size)
			s.backupExclusionAwaitBackupsDone()
			s.EqualError(s.backupExclusionTarget(client), backupExclusionProbeError)
		})
	}
}

// TestPipedBackupsRefusedDuringParentOperations checks that direct and target backups are refused while the instance is moved on its member or deleted.
func (s *instanceMoveTestSuite) TestPipedBackupsRefusedDuringParentOperations() {
	client := s.setupMoveSource()
	defer client.Disconnect()
	s.allowStoredBackups(client)

	for _, action := range []operationlock.Action{operationlock.ActionMove, operationlock.ActionDelete} {
		s.Run(string(action), func() {
			req := s.Require()

			var op *operationlock.InstanceOperation
			var err error
			if action == operationlock.ActionMove {
				op, err = operationlock.CreateMove(api.ProjectDefaultName, "c1", nil)
			} else {
				op, err = operationlock.Create(api.ProjectDefaultName, "c1", nil, action, false, false)
			}

			req.NoError(err)
			defer op.Done(nil)

			refusal := `Instance backups can't be created while the instance is busy running a "` + string(action) + `" operation`
			size, err := s.backupExclusionDirect(client)
			s.EqualError(err, refusal, "direct")
			s.True(api.StatusErrorCheck(err, http.StatusConflict), "direct status: %v", err)
			s.Zero(size, "direct bytes")
			s.EqualError(s.backupExclusionTarget(client), refusal, "target")

			op.Done(nil)
			size, err = s.backupExclusionDirect(client)
			req.NoError(err)
			s.Positive(size)
			s.backupExclusionAwaitBackupsDone()
		})
	}
}

// TestActiveBackupsRefuseDeletionMigrationAndRestore checks that each backup kind, once admitted and until it ends, refuses snapshot deletions, moves, migrations and restores.
func (s *instanceMoveTestSuite) TestActiveBackupsRefuseDeletionMigrationAndRestore() {
	client := s.setupMoveSource()
	createBackup := s.allowStoredBackups(client)
	defer client.Disconnect()

	httpClient, err := client.GetHTTPClient()
	s.Req.NoError(err)

	body, err := json.Marshal(api.InstanceBackupsPost{InstanceOnly: true, CompressionAlgorithm: "none"})
	s.Req.NoError(err)

	for _, kind := range []string{"stored", "direct", "target"} {
		s.Run(kind, func() {
			req := s.Require()
			gate := &backupExclusionGate{entered: make(chan struct{}), release: make(chan struct{})}
			releaseGate := sync.OnceFunc(func() { close(gate.release) })
			defer releaseGate()

			restore := liveMoveWrapLoad("c1", func(inst instance.Instance) instance.Instance {
				c, ok := inst.(instance.Container)
				if !ok {
					return inst
				}

				return &backupExclusionGated{Container: c, gate: gate}
			})
			defer restore()

			result := make(chan error, 1)
			headers := make(chan *http.Response, 1)
			go func() {
				switch kind {
				case "stored":
					result <- liveMoveWait(createBackup("b-active"))
				case "direct":
					request, err := http.NewRequest(http.MethodPost, "http://unix.socket/1.0/instances/c1/backups", bytes.NewReader(body))
					if err != nil {
						result <- err
						return
					}

					request.Header.Set("Accept", "application/octet-stream")
					request.Header.Set("Content-Type", "application/json")
					resp, err := httpClient.Do(request)
					if err != nil {
						result <- err
						return
					}

					headers <- resp
					n, err := io.Copy(io.Discard, resp.Body)
					_ = resp.Body.Close()
					if err == nil && (resp.StatusCode != http.StatusOK || n == 0) {
						err = errors.New("Unexpected direct backup response")
					}

					result <- err
				case "target":
					result <- s.backupExclusionTarget(client)
				}
			}()

			finish := sync.OnceValue(func() error {
				releaseGate()

				select {
				case err := <-result:
					return err
				case <-time.After(30 * time.Second):
					return errors.New("The backup didn't end")
				}
			})
			defer func() { _ = finish() }()

			select {
			case <-gate.entered:
			case err := <-result:
				result <- err
				req.FailNow("The backup ended before its hold", "%v", err)
			case <-time.After(30 * time.Second):
				req.FailNow("The backup didn't reach its hold")
			}

			// Competing requests must not be wrapped, and the direct handler must have returned.
			restore()
			if kind == "direct" {
				select {
				case resp := <-headers:
					req.Equal(http.StatusOK, resp.StatusCode)
				case <-time.After(30 * time.Second):
					req.FailNow("The direct backup sent no headers")
				}
			}

			err := s.backupExclusionDeleteSnapshot(client, "s1")
			s.EqualError(err, backupExclusionSnapshotRefusal, "delete")
			s.NoError(s.backupExclusionPrune("s2"), "prune")
			s.True(s.backupExclusionSnapshotExists("s1"), "s1 deleted during the backup")
			s.True(s.backupExclusionSnapshotExists("s2"), "s2 pruned during the backup")

			move, err := operationlock.CreateMove(api.ProjectDefaultName, "c1", nil)
			if move != nil {
				move.Done(nil)
			}

			s.EqualError(err, "Instance is busy creating backups", "same-member move")
			s.EqualError(backupExclusionRefused(operationlock.ReserveLiveMigration(api.ProjectDefaultName, "c1")), "Instance is busy creating backups", "live migration")
			s.EqualError(backupExclusionRefused(operationlock.ReserveCrossMemberMove(api.ProjectDefaultName, "c1")), "Instance is busy creating backups", "cross-member move")

			// A refused restore never reaches the instance, so it can't have stopped it.
			var restores atomic.Int32
			unwrap := backupExclusionWrapRestore(func(restoreInstance func() error) error {
				restores.Add(1)

				return restoreInstance()
			})
			defer unwrap()

			for _, put := range []api.InstancePut{{Restore: "s1"}, {Restore: "s1", DiskOnly: true}, {Restore: "s1", Stateful: true}} {
				op, err := client.UpdateInstance("c1", put, "")
				req.NoError(err)
				s.EqualError(liveMoveWait(op, nil), backupExclusionRestoreRefusal, "disk-only=%t stateful=%t", put.DiskOnly, put.Stateful)
			}

			s.Zero(restores.Load(), "restores that reached the instance")
			unwrap()

			err = finish()
			if kind == "target" {
				s.EqualError(err, backupExclusionProbeError)
			} else {
				req.NoError(err)
			}

			// The ended backup released the instance; a direct stream can end before its operation releases it.
			s.backupExclusionAwaitBackupsDone()
			req.NoError(backupExclusionRefused(operationlock.ReserveLiveMigration(api.ProjectDefaultName, "c1")))
			req.NoError(backupExclusionRefused(operationlock.ReserveSnapshotPrune(api.ProjectDefaultName, "c1")))
			move, err = operationlock.CreateMove(api.ProjectDefaultName, "c1", nil)
			req.NoError(err)
			move.Done(nil)

			req.NoError(liveMoveWait(client.UpdateInstance("c1", api.InstancePut{Restore: "s1"}, "")))
		})
	}
}

// TestSnapshotRestoreExcludesBackups checks that a snapshot restore refuses every backup kind until it ends, also after the instance's own restore lock has ended.
func (s *instanceMoveTestSuite) TestSnapshotRestoreExcludesBackups() {
	client := s.setupMoveSource()
	createBackup := s.allowStoredBackups(client)
	defer client.Disconnect()

	const refusal = "Instance backups can't be created while the instance is being restored from a snapshot"

	for _, tt := range []struct {
		name string
		fail error
	}{
		{name: "success"},
		{name: "failure", fail: errors.New("Injected snapshot restore failure")},
	} {
		s.Run(tt.name, func() {
			req := s.Require()
			entered := make(chan struct{})
			release := make(chan struct{})
			unwrap := backupExclusionWrapRestore(func(restoreInstance func() error) error {
				err := tt.fail
				if err == nil {
					err = restoreInstance()
				}

				close(entered)
				select {
				case <-release:
					return err
				case <-time.After(30 * time.Second):
					return errors.New("The snapshot restore hold timed out")
				}
			})
			defer unwrap()

			op, err := client.UpdateInstance("c1", api.InstancePut{Restore: "s1"}, "")
			req.NoError(err)
			finish := sync.OnceValue(func() error {
				close(release)

				return liveMoveWait(op, nil)
			})
			defer func() { _ = finish() }()

			select {
			case <-entered:
			case <-time.After(30 * time.Second):
				req.FailNow("The snapshot restore didn't reach its hold", "%v", finish())
			}

			// Competing requests must not be wrapped.
			unwrap()
			s.Nil(operationlock.Get(api.ProjectDefaultName, "c1"), "The instance's own lock is still held")
			s.ErrorIs(backupExclusionRefused(operationlock.ReserveBackupCreation(api.ProjectDefaultName, "c1")), operationlock.ErrBackupsLocked)
			s.backupExclusionRequireRefusedBackups(client, createBackup, "b-"+tt.name, refusal)

			err = finish()
			if tt.fail != nil {
				s.EqualError(err, tt.fail.Error())
			} else {
				req.NoError(err)
			}

			// The ended restore released the instance.
			req.NoError(liveMoveWait(createBackup("b-" + tt.name + "-after")))
			size, err := s.backupExclusionDirect(client)
			req.NoError(err)
			s.Positive(size)
			s.backupExclusionAwaitBackupsDone()
		})
	}
}

// TestSnapshotRestoreReservationScope checks which reservations refuse a snapshot restore, and that they do so before anything is loaded.
func (s *instanceMoveTestSuite) TestSnapshotRestoreReservationScope() {
	client := s.setupMoveSource()
	defer client.Disconnect()

	restore := func(snap string) error {
		return instanceSnapRestore(s.d.State(), api.ProjectDefaultName, "c1", snap, false, false, nil)
	}

	holdBackup := func(projectName string, name string) func() {
		release, err := operationlock.ReserveBackupCreation(projectName, name)
		s.Req.NoError(err)

		return release
	}

	first := holdBackup(api.ProjectDefaultName, "c1")
	defer first()
	second := holdBackup(api.ProjectDefaultName, "c1")
	defer second()

	first()
	first()

	var loads atomic.Int32
	unwrap := liveMoveWrapLoad("c1", func(inst instance.Instance) instance.Instance {
		loads.Add(1)

		return inst
	})
	defer unwrap()

	s.EqualError(restore("s1"), backupExclusionRestoreRefusal)
	s.EqualError(restore("missing"), backupExclusionRestoreRefusal)
	s.Zero(loads.Load(), "loads before the refusal")
	unwrap()
	second()

	// A restore failing before it reaches the instance leaves nothing reserved.
	s.EqualError(restore("missing"), "Snapshot c1/missing does not exist")
	s.Req.NoError(backupExclusionRefused(operationlock.ReserveBackupCreation(api.ProjectDefaultName, "c1")))

	releaseMove, err := operationlock.ReserveCrossMemberMove(api.ProjectDefaultName, "c1")
	s.Req.NoError(err)
	defer releaseMove()

	s.EqualError(restore("s1"), "Instance snapshots can't be restored while the instance is being moved to another cluster member")
	releaseMove()

	releaseMigration, err := operationlock.ReserveLiveMigration(api.ProjectDefaultName, "c1")
	s.Req.NoError(err)
	defer releaseMigration()

	s.EqualError(restore("s1"), "Instance snapshots can't be restored while the instance is undergoing live migration")
	releaseMigration()

	otherInstance := holdBackup(api.ProjectDefaultName, "c2")
	defer otherInstance()
	otherProject := holdBackup("p2", "c1")
	defer otherProject()

	s.Req.NoError(restore("s1"))
}

// TestBackupsUseInstanceLoadedAfterAdmission checks that every backup kind is created from the instance as loaded after its admission, not before it.
func (s *instanceMoveTestSuite) TestBackupsUseInstanceLoadedAfterAdmission() {
	client := s.setupMoveSource()
	createBackup := s.allowStoredBackups(client)
	defer client.Disconnect()

	// An admitted backup refuses snapshot deletions.
	admitted := func() bool {
		return backupExclusionRefused(operationlock.ReserveSnapshotDeletion(api.ProjectDefaultName, "c1")) != nil
	}

	var loadedBefore, loadedAfter atomic.Int32
	unwrap := liveMoveWrapLoad("c1", func(inst instance.Instance) instance.Instance {
		c, ok := inst.(instance.Container)
		if !ok {
			return inst
		}

		used := &loadedBefore
		if admitted() {
			used = &loadedAfter
		}

		return &backupExclusionLoaded{Container: c, used: func() { used.Add(1) }}
	})
	defer unwrap()

	s.NoError(liveMoveWait(createBackup("b1")), "stored")
	s.EqualValues(1, loadedAfter.Load(), "stored")

	_, err := s.backupExclusionDirect(client)
	s.NoError(err, "direct")
	s.backupExclusionAwaitBackupsDone()
	s.EqualValues(2, loadedAfter.Load(), "direct")

	s.EqualError(s.backupExclusionTarget(client), backupExclusionProbeError, "target")
	s.EqualValues(3, loadedAfter.Load(), "target")
	s.Zero(loadedBefore.Load(), "backups of an instance loaded before their admission")
}

// TestSnapshotDeletionReservationReleased checks that failed and successful snapshot deletions and prunes refuse backups while they run and release the instance when they end.
func (s *instanceMoveTestSuite) TestSnapshotDeletionReservationReleased() {
	client := s.setupMoveSource()
	defer client.Disconnect()

	httpClient, err := client.GetHTTPClient()
	s.Req.NoError(err)
	httpClient.Timeout = 30 * time.Second

	injected := errors.New("Injected snapshot deletion failure")
	tests := []struct {
		name     string
		holder   string
		snapshot string
		fail     error
	}{
		{name: "delete-failure", holder: "delete", snapshot: "s1", fail: injected},
		{name: "delete-success", holder: "delete", snapshot: "s1"},
		{name: "prune-failure", holder: "prune", snapshot: "s2", fail: injected},
		{name: "prune-success", holder: "prune", snapshot: "s2"},
	}

	for _, tt := range tests {
		s.Run(tt.name, func() {
			req := s.Require()
			finish := s.backupExclusionHoldDeletion(client, tt.holder, tt.fail)
			defer func() { _ = finish() }()

			s.EqualError(backupExclusionRefused(operationlock.ReserveBackupCreation(api.ProjectDefaultName, "c1")), backupExclusionBackupRefusal)

			err := finish()
			if tt.fail != nil {
				s.ErrorContains(err, tt.fail.Error())
				s.True(s.backupExclusionSnapshotExists(tt.snapshot))
			} else {
				req.NoError(err)
				s.False(s.backupExclusionSnapshotExists(tt.snapshot))
			}

			req.NoError(backupExclusionRefused(operationlock.ReserveBackupCreation(api.ProjectDefaultName, "c1")))
		})
	}
}
