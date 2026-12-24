package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sys/unix"

	incus "github.com/lxc/incus/v7/client"
	"github.com/lxc/incus/v7/internal/server/db"
	dbCluster "github.com/lxc/incus/v7/internal/server/db/cluster"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/instance/operationlock"
	"github.com/lxc/incus/v7/internal/server/operations"
	serverRequest "github.com/lxc/incus/v7/internal/server/request"
	"github.com/lxc/incus/v7/internal/version"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/idmap"
)

const (
	backupExclusionSnapshotRefusal = "Instance snapshots can't be changed while the instance is busy creating backups"
	backupExclusionRestoreRefusal  = "Instance snapshots can't be restored while the instance is busy creating backups"
	backupExclusionBackupRefusal   = "Instance backups can't be created while the instance is busy deleting snapshots"
	backupExclusionDuringRefresh   = "Instance backups can't be created while the instance is being refreshed"
	backupExclusionRefreshRefusal  = "Instance can't be refreshed while the instance is busy creating backups"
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
	s.issue616Expire(name)
	snap, err := instance.LoadByProjectAndName(s.d.State(), api.ProjectDefaultName, "c1/"+name)
	s.Require().NoError(err)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	return pruneExpiredInstanceSnapshots(ctx, s.d.State(), []instance.Instance{snap})
}

// backupExclusionCreateSource creates the stopped container "src" with the snapshot "s1", to refresh "c1" from.
func (s *instanceMoveTestSuite) backupExclusionCreateSource() {
	src, op, _, err := instance.CreateInternal(s.d.State(), db.InstanceArgs{Type: instancetype.Container, Name: "src"}, nil, true, true, false)
	s.Req.NoError(err)
	op.Done(nil)
	s.createVolumeRecord("src", daemonTestSuiteDefaultStoragePool)
	s.Req.NoError(src.Snapshot("s1", time.Time{}, false))
}

// backupExclusionRefresh refreshes "c1" from "src", which has no "s2", and returns the operation's error.
func (s *instanceMoveTestSuite) backupExclusionRefresh(client incus.InstanceServer) error {
	op, err := client.CreateInstance(api.InstancesPost{Name: "c1", Type: api.InstanceTypeContainer, Source: api.InstanceSource{Type: "copy", Source: "src", Refresh: true}})

	return liveMoveWait(op, err)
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

	name := "c1/s1"
	if holder == "prune" {
		s.issue616Expire("s2")
		name = "c1/s2"
	}

	restore := liveMoveWrapLoad(name, func(inst instance.Instance) instance.Instance {
		held.Instance = inst

		return held
	})
	defer restore()

	if holder == "delete" {
		op, err := client.DeleteInstanceSnapshot("c1", "s1")
		req.NoError(err)
		go func() { done <- liveMoveWait(op, nil) }()
	} else {
		snap, err := instance.LoadByProjectAndName(s.d.State(), api.ProjectDefaultName, name)
		req.NoError(err)
		go func() {
			done <- pruneExpiredInstanceSnapshots(context.Background(), s.d.State(), []instance.Instance{snap})
		}()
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
	s.backupExclusionCreateSource()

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
			s.EqualError(s.backupExclusionRefresh(client), "Failed getting exclusive access to target instance: "+backupExclusionRefreshRefusal, "refresh")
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

// backupExclusionHeldSource holds a refresh where it lists the snapshots of its source, or fails it there.
type backupExclusionHeldSource struct {
	instance.Container

	entered chan struct{}
	release chan struct{}
	fail    error
}

// Snapshots signals its start, waits for the release and then fails or lists the snapshots.
func (i *backupExclusionHeldSource) Snapshots() ([]instance.Instance, error) {
	close(i.entered)
	select {
	case <-i.release:
	case <-time.After(30 * time.Second):
		return nil, errors.New("The refresh hold timed out")
	}

	if i.fail != nil {
		return nil, i.fail
	}

	return i.Container.Snapshots()
}

// backupExclusionRefreshedTarget runs updated when a refresh writes the backup file of the instance it wraps, as it does in its last step.
type backupExclusionRefreshedTarget struct {
	instance.Container

	updated func()
}

// UpdateBackupFile reports the write.
func (i *backupExclusionRefreshedTarget) UpdateBackupFile() error {
	i.updated()

	return i.Container.UpdateBackupFile()
}

// TestInstanceRefreshExcludesBackups checks that a refresh refuses every backup kind until it ends, also after the instance's own lock has ended.
func (s *instanceMoveTestSuite) TestInstanceRefreshExcludesBackups() {
	client := s.setupMoveSource()
	createBackup := s.allowStoredBackups(client)
	defer client.Disconnect()
	s.backupExclusionCreateSource()

	for _, tt := range []struct {
		name string
		fail error
	}{
		{name: "failure", fail: errors.New("Injected refresh failure")},
		{name: "success"},
	} {
		s.Run(tt.name, func() {
			req := s.Require()
			held := &backupExclusionHeldSource{entered: make(chan struct{}), release: make(chan struct{}), fail: tt.fail}
			unwrap := liveMoveWrapLoad("src", func(inst instance.Instance) instance.Instance {
				c, ok := inst.(instance.Container)
				if !ok {
					return inst
				}

				held.Container = c

				return held
			})
			defer unwrap()

			updates := 0
			unwrapTarget := liveMoveWrapLoad("c1", func(inst instance.Instance) instance.Instance {
				c, ok := inst.(instance.Container)
				if !ok {
					return inst
				}

				return &backupExclusionRefreshedTarget{Container: c, updated: func() {
					updates++
					s.EqualError(backupExclusionRefused(operationlock.ReserveBackupCreation(api.ProjectDefaultName, "c1")), backupExclusionDuringRefresh, "backup file")
				}}
			})
			defer unwrapTarget()

			result := make(chan error, 1)
			go func() { result <- s.backupExclusionRefresh(client) }()
			finish := sync.OnceValue(func() error {
				close(held.release)

				return <-result
			})
			defer func() { _ = finish() }()

			select {
			case <-held.entered:
			case <-time.After(30 * time.Second):
				req.FailNow("The refresh didn't reach its hold")
			}

			// An update of a container ends the lock like this.
			lock := operationlock.Get(api.ProjectDefaultName, "c1")
			req.Equal(operationlock.ActionCreate, lock.Action())
			lock.Done(nil)

			s.backupExclusionRequireRefusedBackups(client, createBackup, "b-"+tt.name, backupExclusionDuringRefresh)

			err := finish()
			if tt.fail != nil {
				s.EqualError(err, tt.fail.Error())
			} else {
				req.NoError(err)
				s.GreaterOrEqual(updates, 2) // After each deleted snapshot, and at the end.
				s.False(s.backupExclusionSnapshotExists("s2"), "s2 kept by the refresh")
			}

			unwrapTarget()

			// The ended refresh released the instance.
			req.NoError(liveMoveWait(createBackup("b-" + tt.name + "-after")))
		})
	}
}

// TestRefreshRunsOnItsTargetsMember checks that a refresh within a cluster runs on the member of the existing instance, whatever member is asked or least loaded.
func (s *instanceMoveTestSuite) TestRefreshRunsOnItsTargetsMember() {
	client := s.setupMoveSource()
	client.Disconnect()
	s.backupExclusionCreateSource()

	// The other member answers a forwarded request with an operation of its own.
	type forward struct {
		target string
		req    api.InstancesPost
	}

	forwards := make(chan forward, 4)
	mux := http.NewServeMux()
	mux.HandleFunc("GET /1.0", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(api.ResponseRaw{Type: api.SyncResponse, StatusCode: int(api.Success), Metadata: api.Server{ServerUntrusted: api.ServerUntrusted{APIExtensions: version.APIExtensions}}})
	})
	mux.HandleFunc("POST /1.0/instances", func(w http.ResponseWriter, r *http.Request) {
		received := forward{target: r.URL.Query().Get("target")}
		_ = json.NewDecoder(r.Body).Decode(&received.req)
		forwards <- received

		w.WriteHeader(http.StatusAccepted)
		_ = json.NewEncoder(w).Encode(api.ResponseRaw{Type: api.AsyncResponse, StatusCode: int(api.OperationCreated), Operation: "/1.0/operations/forwarded", Metadata: api.Operation{ID: "forwarded", StatusCode: api.Running}})
	})
	server := httptest.NewUnstartedServer(mux)
	server.TLS = &tls.Config{Certificates: []tls.Certificate{s.d.endpoints.NetworkCert().KeyPair()}}
	server.StartTLS()
	defer server.Close()

	const otherMember = "member2"
	var localMember string
	setMember := func(name string) {
		s.Req.NoError(s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
			_, err := tx.Tx().ExecContext(ctx, "UPDATE instances SET node_id = (SELECT id FROM nodes WHERE name = ?) WHERE name = 'c1'", name)

			return err
		}))
	}

	s.Req.NoError(s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		var err error
		localMember, err = tx.GetLocalNodeName(ctx)
		if err != nil {
			return err
		}

		_, err = tx.CreateNode(otherMember, server.Listener.Addr().String())

		return err
	}))

	previousName := s.d.serverName
	s.d.serverClustered = true
	s.d.serverName = localMember
	defer func() {
		s.d.serverClustered = false
		s.d.serverName = previousName
	}()

	for _, tt := range []struct {
		name      string
		member    string
		query     string
		instance  string
		forwarded bool
	}{
		{name: "other-member", member: otherMember, instance: "c1", forwarded: true},
		{name: "other-member-local-target", member: otherMember, query: "?target=" + localMember, instance: "c1", forwarded: true},
		{name: "other-member-group-target", member: otherMember, query: "?target=@default", instance: "c1", forwarded: true},
		{name: "new-instance", member: otherMember, query: "?target=" + localMember, instance: "c9"},
		{name: "local-member", member: localMember, instance: "c1"}, // The other member has no instances then.
	} {
		s.Run(tt.name, func() {
			req := s.Require()
			setMember(tt.member)

			body, err := json.Marshal(api.InstancesPost{Name: tt.instance, Type: api.InstanceTypeContainer, Source: api.InstanceSource{Type: "copy", Source: "src", Refresh: true}})
			req.NoError(err)
			r := httptest.NewRequest(http.MethodPost, "/1.0/instances"+tt.query, bytes.NewReader(body))
			ctx := context.WithValue(r.Context(), serverRequest.CtxProtocol, "unix")
			r = r.WithContext(context.WithValue(ctx, serverRequest.CtxUsername, "root"))

			resp := instancesPost(s.d, r)
			req.Equal(http.StatusAccepted, resp.Code(), resp.String())
			if tt.forwarded {
				req.Len(forwards, 1)
				received := <-forwards
				s.Equal(otherMember, received.target)
				s.Equal(tt.instance, received.req.Name)
				s.True(received.req.Source.Refresh)
				s.NotContains(received.req.Config, "volatile.cluster.group")
				s.True(s.backupExclusionSnapshotExists("s2"), "c1 refreshed here")

				return
			}

			req.Empty(forwards)
			op, err := operations.OperationGetInternal(resp.String())
			req.NoError(err)
			req.NoError(resp.Render(httptest.NewRecorder()))
			waitCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			req.NoError(op.Wait(waitCtx))
			s.Equal(tt.instance != "c1", s.backupExclusionSnapshotExists("s2"), "c1/s2")
		})
	}
}

// backupExclusionReceiver checks a received refresh from inside its transfer, or fails it.
type backupExclusionReceiver struct {
	instance.Instance

	receive func(args instance.MigrateReceiveArgs) error
}

// MigrateReceive runs the check in place of the transfer.
func (i *backupExclusionReceiver) MigrateReceive(args instance.MigrateReceiveArgs) error {
	return i.receive(args)
}

// TestReceivedRefreshExcludesBackups checks that a refresh received by a migration and backups refuse each other until it ends or fails.
func (s *containerTestSuite) TestReceivedRefreshExcludesBackups() {
	st := s.d.State()
	server, _, cleanup := s.bug123Member(st, false)
	defer cleanup()
	s.bug123RegisterMember(st, server, "backup-exclusion-member")

	for _, tt := range []struct {
		name string
		fail error
	}{
		{name: "success"},
		{name: "failure", fail: errors.New("Injected receive failure")},
	} {
		s.Run(tt.name, func() {
			req := s.Require()
			target := s.issue314Create("backup-exclusion-"+tt.name, false, false)
			reserveBackup := func() error {
				return backupExclusionRefused(operationlock.ReserveBackupCreation(api.ProjectDefaultName, target.Name()))
			}

			receives := 0
			restore := bug123WrapLoad(target.Name(), func(inst instance.Instance) instance.Instance {
				return &backupExclusionReceiver{Instance: inst, receive: func(args instance.MigrateReceiveArgs) error {
					receives++
					args.InstanceOperation.Done(nil)
					s.EqualError(reserveBackup(), backupExclusionDuringRefresh)

					return tt.fail
				}}
			})
			defer restore()

			refresh := func() error {
				refreshReq := bug123Request(target.Name(), s.bug123Architecture(target), daemonTestSuiteDefaultStoragePool)
				bug123Pull(&refreshReq, st, server)
				resp := createFromMigration(context.Background(), st, httptest.NewRequest(http.MethodPost, "/1.0/instances", nil), api.ProjectDefaultName, nil, &refreshReq)
				if resp.Code() != http.StatusAccepted {
					return errors.New(resp.String())
				}

				return s.bug123Wait(resp)
			}

			release, err := operationlock.ReserveBackupCreation(api.ProjectDefaultName, target.Name())
			req.NoError(err)
			defer release()

			s.EqualError(refresh(), "Failed getting exclusive access to instance: "+backupExclusionRefreshRefusal)
			s.Zero(receives, "receives during the backup")
			s.Nil(operationlock.Get(api.ProjectDefaultName, target.Name()), "lock left by the refused refresh")
			release()

			// A refresh that fails before its operation starts leaves nothing reserved.
			lock, err := operationlock.Create(api.ProjectDefaultName, target.Name(), nil, operationlock.ActionUpdate, false, false)
			req.NoError(err)
			s.EqualError(refresh(), `Failed getting exclusive access to instance: Instance is busy running a "update" operation`)
			lock.Done(nil)
			s.NoError(reserveBackup(), "after the failed setup")

			err = refresh()
			if tt.fail != nil {
				s.ErrorContains(err, tt.fail.Error())
			} else {
				req.NoError(err)
			}

			s.Equal(1, receives)
			s.NoError(reserveBackup(), "after the refresh")
		})
	}
}

// TestSnapshotRestoreExcludesItsDeletion checks that a snapshot being restored isn't deleted or pruned, that one being deleted isn't restored, and that other snapshots are free.
func (s *instanceMoveTestSuite) TestSnapshotRestoreExcludesItsDeletion() {
	client := s.setupMoveSource()
	defer client.Disconnect()

	// Every deletion of a snapshot holds this lock, see Delete of the drivers.
	deletion, err := operationlock.Create(api.ProjectDefaultName, "c1/s1", nil, operationlock.ActionDelete, false, false)
	s.Req.NoError(err)
	defer deletion.Done(nil)

	restore := func() (incus.Operation, error) {
		return client.UpdateInstance("c1", api.InstancePut{Restore: "s1"}, "")
	}

	var restores atomic.Int32
	unwrap := backupExclusionWrapRestore(func(func() error) error {
		restores.Add(1)

		return nil
	})
	defer unwrap()

	s.EqualError(liveMoveWait(restore()), `Snapshot "c1/s1" can't be restored: Instance is busy running a "delete" operation`)
	s.Zero(restores.Load(), "restores that reached the instance")
	unwrap()
	deletion.Done(nil)

	entered := make(chan struct{})
	release := make(chan struct{})
	unwrap = backupExclusionWrapRestore(func(restoreInstance func() error) error {
		close(entered)
		select {
		case <-release:
			return restoreInstance()
		case <-time.After(30 * time.Second):
			return errors.New("The snapshot restore hold timed out")
		}
	})
	defer unwrap()

	op, err := restore()
	s.Req.NoError(err)
	finish := sync.OnceValue(func() error {
		close(release)

		return liveMoveWait(op, nil)
	})
	defer func() { _ = finish() }()

	select {
	case <-entered:
	case <-time.After(30 * time.Second):
		s.Req.FailNow("The snapshot restore didn't reach its hold")
	}

	unwrap()

	// An edit of the snapshot must not end its lock.
	expiry := time.Now().Add(time.Hour)
	editOp, err := client.UpdateInstanceSnapshot("c1", "s1", api.InstanceSnapshotPut{ExpiresAt: expiry}, "")
	s.ErrorContains(liveMoveWait(editOp, err), `Instance is busy running a "restore_source" operation`)

	s.ErrorContains(s.backupExclusionDeleteSnapshot(client, "s1"), `Instance is busy running a "restore_source" operation`)
	s.NoError(s.backupExclusionPrune("s1"), "prune of s1")
	s.NoError(s.backupExclusionPrune("s2"), "prune of s2")
	s.True(s.backupExclusionSnapshotExists("s1"), "s1 deleted during its restore")
	s.True(s.backupExclusionSnapshotExists("s2"), "s2 pruned during the restore")
	s.NoError(s.backupExclusionDeleteSnapshot(client, "s2"), "deletion of another snapshot")

	s.Req.NoError(finish())

	// The ended restore released the snapshot.
	s.NoError(s.backupExclusionDeleteSnapshot(client, "s1"))
	s.False(s.backupExclusionSnapshotExists("s1"))
}

// TestRestoreKeepsIdentity checks that a snapshot of another instance restores its config but not its identity, and an own one does both.
func (s *instanceMoveTestSuite) TestRestoreKeepsIdentity() {
	client := s.setupMoveSource()
	defer client.Disconnect()
	st := s.d.State()

	load := func(name string) instance.Instance {
		inst, err := instance.LoadByProjectAndName(st, api.ProjectDefaultName, name)
		s.Req.NoError(err)

		return inst
	}

	// The source's snapshot was taken while it was running.
	source := load("c1")
	s.Req.NoError(source.VolatileSet(map[string]string{"volatile.eth0.hwaddr": "10:66:6a:11:11:11", "volatile.eth0.host_name": "veth584", "volatile.eth0.name": "eth0"}))
	s.Req.NoError(source.Snapshot("s3", time.Time{}, false))
	s.Req.NoError(source.VolatileSet(map[string]string{"volatile.eth0.hwaddr": "10:66:6a:22:22:22"}))

	op, err := client.CreateInstance(api.InstancesPost{Name: "c2", Type: api.InstanceTypeContainer, Source: api.InstanceSource{Type: "copy", Source: "c1"}})
	s.Req.NoError(liveMoveWait(op, err))
	s.createVolumeRecord("c2", daemonTestSuiteDefaultStoragePool)
	s.Req.NoError(load("c2").VolatileSet(map[string]string{"volatile.eth0.hwaddr": "10:66:6a:33:33:33"}))

	identityKeys := []string{"volatile.uuid", "volatile.cloud-init.instance-id", "volatile.eth0.hwaddr"}
	identity := func(name string) map[string]string {
		result := map[string]string{}
		for _, key := range identityKeys {
			result[key] = load(name).LocalConfig()[key]
		}

		return result
	}

	want := identity("c2")
	s.Req.NotEqual(identity("c1")["volatile.uuid"], want["volatile.uuid"])
	snapshotConfig := maps.Clone(load("c2/s3").LocalConfig())

	for _, tt := range []struct {
		name       string
		diskOnly   bool
		addNIC     bool
		restricted bool
	}{
		{name: "disk-only", diskOnly: true},
		{name: "full"},
		{name: "added-nic", addNIC: true},
		{name: "restricted", restricted: true},
	} {
		s.Run(tt.name, func() {
			req := s.Require()
			if tt.restricted {
				req.NoError(st.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
					id, err := dbCluster.GetProjectID(ctx, tx.Tx(), api.ProjectDefaultName)
					if err != nil {
						return err
					}

					return dbCluster.CreateProjectConfig(ctx, tx.Tx(), id, map[string]string{"restricted": "true"})
				}))
			}

			if tt.addNIC {
				put, etag, err := client.GetInstance("c2")
				req.NoError(err)
				put.Devices["eth1"] = map[string]string{"type": "nic", "nictype": "p2p", "name": "eth1"}
				updateOp, err := client.UpdateInstance("c2", put.Writable(), etag)
				req.NoError(liveMoveWait(updateOp, err))
				req.NoError(load("c2").VolatileSet(map[string]string{"volatile.eth1.hwaddr": "10:66:6a:44:44:44"}))
			}

			// The restore stops a running copy first, so its own host side is outdated too.
			req.NoError(load("c2").VolatileSet(map[string]string{"volatile.eth0.host_name": "vethcopy"}))
			before := maps.Clone(load("c2").LocalConfig())
			restoreOp, err := client.UpdateInstance("c2", api.InstancePut{Restore: "s3", DiskOnly: tt.diskOnly}, "")
			req.NoError(liveMoveWait(restoreOp, err))

			config := load("c2").LocalConfig()
			if tt.addNIC {
				// The guest's cloud-init runs again after a change of its NICs.
				req.NotEmpty(config["volatile.cloud-init.instance-id"])
				s.NotEqual(snapshotConfig["volatile.cloud-init.instance-id"], config["volatile.cloud-init.instance-id"])
				s.NotEqual(before["volatile.cloud-init.instance-id"], config["volatile.cloud-init.instance-id"])
				want["volatile.cloud-init.instance-id"] = config["volatile.cloud-init.instance-id"]
			}

			s.Equal(want, identity("c2"))
			s.NotEqual(before["volatile.uuid.generation"], config["volatile.uuid.generation"])
			if tt.diskOnly {
				s.Equal("vethcopy", config["volatile.eth0.host_name"])
				s.NotContains(config, "volatile.eth0.name")
			} else {
				s.NotContains(config, "volatile.eth0.host_name")
				s.NotContains(config, "volatile.eth1.hwaddr")
				s.Equal("eth0", config["volatile.eth0.name"])
			}

			s.Equal(snapshotConfig, load("c2/s3").LocalConfig(), "snapshot record")
		})
	}

	// An own snapshot brings back the MAC address it was taken with.
	op, err = client.UpdateInstance("c1", api.InstancePut{Restore: "s3"}, "")
	s.Req.NoError(liveMoveWait(op, err))
	s.Equal("10:66:6a:11:11:11", identity("c1")["volatile.eth0.hwaddr"])
}

// TestSnapshotRestoreReservationScope checks which reservations refuse a snapshot restore, and that they do so before anything is loaded.
func (s *instanceMoveTestSuite) TestSnapshotRestoreReservationScope() {
	client := s.setupMoveSource()
	defer client.Disconnect()

	restore := func(snap string) error {
		return instanceSnapRestore(s.d.State(), api.ProjectDefaultName, "c1", snap, false, false, &operations.Operation{})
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
	second()

	deletion, err := operationlock.Create(api.ProjectDefaultName, "c1/s1", nil, operationlock.ActionDelete, false, false)
	s.Req.NoError(err)
	defer deletion.Done(nil)

	s.EqualError(restore("s1"), `Snapshot "c1/s1" can't be restored: Instance is busy running a "delete" operation`)
	s.Zero(loads.Load(), "loads before the snapshot's lock")
	deletion.Done(nil)
	unwrap()

	// A restore failing before it reaches the instance leaves nothing reserved.
	s.EqualError(restore("missing"), "Snapshot c1/missing does not exist")
	s.Nil(operationlock.Get(api.ProjectDefaultName, "c1/missing"))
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
