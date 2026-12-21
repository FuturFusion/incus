package main

import (
	"context"
	"errors"
	"os"
	"path"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	incus "github.com/lxc/incus/v7/client"
	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/instance/operationlock"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/state"
	"github.com/lxc/incus/v7/shared/api"
)

// liveMoveSource exposes probes around the real source's snapshots, deletion and rollback restart.
type liveMoveSource struct {
	*nearLiveTestSource

	transfer func(instance.MigrateSendArgs) error
	snapshot func(string, time.Time, bool) error
	remove   func(bool, bool) error
	restart  func(bool) error
}

// MigrateSend runs the transfer probe without sending storage data.
func (i *liveMoveSource) MigrateSend(args instance.MigrateSendArgs) error {
	if i.transfer != nil {
		return i.transfer(args)
	}

	return nil
}

// Snapshot runs the creation probe when configured.
func (i *liveMoveSource) Snapshot(name string, expiry time.Time, stateful bool) error {
	if i.snapshot != nil {
		return i.snapshot(name, expiry, stateful)
	}

	return i.Instance.Snapshot(name, expiry, stateful)
}

// Delete runs the source deletion probe when configured.
func (i *liveMoveSource) Delete(deleteSnapshots bool, deleteVolumes bool) error {
	if i.remove != nil {
		return i.remove(deleteSnapshots, deleteVolumes)
	}

	return i.Instance.Delete(deleteSnapshots, deleteVolumes)
}

// Start runs the rollback restart probe when configured.
func (i *liveMoveSource) Start(stateful bool) error {
	if i.restart != nil {
		return i.restart(stateful)
	}

	return i.nearLiveTestSource.Start(stateful)
}

// liveMoveTarget probes copy requests and permits the completed move's target start.
type liveMoveTarget struct {
	*nearLiveTestTarget

	beforeCopy func()
	copyErr    error
}

// CreateInstance probes each round and connects the source even when the copy is refused.
func (t *liveMoveTarget) CreateInstance(req api.InstancesPost) (incus.Operation, error) {
	if t.beforeCopy != nil {
		t.beforeCopy()
	}

	if t.copyErr != nil {
		t.requested = append(t.requested, req.Config["volatile.last_state.power"])
		conn, err := t.GetOperationWebsocket(path.Base(req.Source.Operation), req.Source.Websockets[api.SecretNameControl])
		if err != nil {
			return nil, err
		}

		_ = conn.Close()

		return &nearLiveTestOperation{err: t.copyErr}, nil
	}

	return t.nearLiveTestTarget.CreateInstance(req)
}

// UpdateInstanceState completes the fake target start.
func (t *liveMoveTarget) UpdateInstanceState(name string, put api.InstanceStatePut, etag string) (incus.Operation, error) {
	if put.Action == "start" {
		t.started = append(t.started, name)

		return &nearLiveTestOperation{}, nil
	}

	return t.nearLiveTestTarget.UpdateInstanceState(name, put, etag)
}

// liveMoveWrapLoad preserves a source wrapper across reloads and returns the loader restoration.
func liveMoveWrapLoad(name string, wrap func(instance.Instance) instance.Instance) func() {
	load := instance.Load
	instance.Load = func(st *state.State, args db.InstanceArgs, p api.Project) (instance.Instance, error) {
		inst, err := load(st, args, p)
		if err != nil || args.Name != name {
			return inst, err
		}

		return wrap(inst), nil
	}

	return func() { instance.Load = load }
}

// liveMoveWait bounds a client operation's completion wait.
func liveMoveWait(op incus.Operation, err error) error {
	if err != nil {
		return err
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	return op.WaitContext(ctx)
}

// liveMoveSend connects the baseline sender and returns the operation's result even if reservation refused the connection.
func liveMoveSend(client incus.InstanceServer, req api.InstancePost) error {
	op, err := client.MigrateInstance("c1", req)
	if err != nil {
		return err
	}

	secret, ok := op.Get().Metadata[api.SecretNameControl].(string)
	if !ok {
		return errors.New("Missing migration control secret")
	}

	conn, connectErr := client.GetOperationWebsocket(op.Get().ID, secret)
	if connectErr == nil {
		defer func() { _ = conn.Close() }()
	}

	err = liveMoveWait(op, nil)
	if err != nil {
		return err
	}

	return connectErr
}

// liveMoveFakeCriu satisfies the live container source's executable lookup.
func (s *instanceMoveTestSuite) liveMoveFakeCriu() {
	dir := s.T().TempDir()
	s.Require().NoError(os.WriteFile(filepath.Join(dir, "criu"), []byte("#!/bin/sh\nexit 1\n"), 0o700))
	s.T().Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
}

type liveMoveAttempts struct {
	changes  map[string]error
	prune    error
	pruneRun error
	retained error
}

// liveMoveProbe tries a prune and the seven external changes while the source still exists.
func (s *instanceMoveTestSuite) liveMoveProbe(client incus.InstanceServer, createBackup func(string) (incus.Operation, error)) liveMoveAttempts {
	result := liveMoveAttempts{}
	release, err := operationlock.ReserveSnapshotPrune(api.ProjectDefaultName, "c1")
	result.prune = err
	if err == nil {
		release()
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	snap, err := instance.LoadByProjectAndName(s.d.State(), api.ProjectDefaultName, "c1/s1")
	if err == nil {
		err = pruneExpiredInstanceSnapshots(ctx, s.d.State(), []instance.Instance{snap})
	}

	result.pruneRun = err
	_, result.retained = instance.LoadByProjectAndName(s.d.State(), api.ProjectDefaultName, "c1/s1")
	result.changes = s.crossMemberChanges(client, createBackup)

	return result
}

// liveMoveRequireRefused checks the full refusal texts, direct sentinels and retained pruned snapshot.
func (s *instanceMoveTestSuite) liveMoveRequireRefused(result liveMoveAttempts, live bool) {
	snapshotRefusal := crossMemberSnapshotRefusal
	backupRefusal := crossMemberBackupRefusal
	if live {
		snapshotRefusal = "Instance snapshots can't be changed while the instance is undergoing live migration"
		backupRefusal = "Instance backups can't be created while the instance is undergoing live migration"
	}

	s.Len(result.changes, 7)
	for name, err := range result.changes {
		refusal := snapshotRefusal
		if name == "backup" {
			refusal = backupRefusal
		}

		s.ErrorContains(err, refusal, name)
	}

	s.ErrorIs(result.changes["scheduled"], operationlock.ErrSnapshotsLocked)
	s.ErrorIs(result.prune, operationlock.ErrSnapshotsLocked)
	s.EqualError(result.prune, snapshotRefusal)
	s.NoError(result.pruneRun)
	s.NoError(result.retained)
}

// TestLiveMoveClusterRefusesChanges checks live cluster moves from their first snapshot capture through the destination request.
func (s *instanceMoveTestSuite) TestLiveMoveClusterRefusesChanges() {
	client := s.setupMoveSource()
	s.issue616Expire("s1")
	createBackup := s.allowStoredBackups(client)
	s.liveMoveFakeCriu()
	s.Require().NoError(client.CreateProject(api.ProjectsPost{Name: "p2"}))
	baseline := operations.Clone()
	defer s.crossMemberCancelOperations(baseline)

	results := make(chan liveMoveAttempts, 1)
	st, member := s.crossMemberStartMember(func() {
		results <- s.liveMoveProbe(client, createBackup)
	})

	var mu sync.Mutex
	var admitted []error
	restore := liveMoveWrapLoad("c1", func(inst instance.Instance) instance.Instance {
		probe := &crossMemberSnapshotsProbe{Instance: inst, mu: &mu, admitted: &admitted}
		return &liveMoveSource{nearLiveTestSource: &nearLiveTestSource{Instance: probe}}
	})
	defer restore()

	for _, req := range []api.InstancePost{
		{Migration: true, Live: true},
		{Migration: true, Live: true, Pool: "poolB"},
		{Migration: true, Live: true, Project: "p2"},
	} {
		mu.Lock()
		admitted = nil
		mu.Unlock()

		inst, err := instance.LoadByProjectAndName(st, api.ProjectDefaultName, "c1")
		s.Require().NoError(err)
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		err = migrateInstance(ctx, st, inst, req, nil, member, "", false, &operations.Operation{}, func(api.Operation) {})
		cancel()
		s.Require().ErrorContains(err, "Fake migration refused")

		select {
		case result := <-results:
			s.liveMoveRequireRefused(result, false)
		default:
			s.Require().FailNow("The destination got no request during the move")
		}

		mu.Lock()
		captures := append([]error(nil), admitted...)
		mu.Unlock()
		s.Require().NotEmpty(captures)
		s.ErrorIs(captures[0], operationlock.ErrSnapshotsLocked)
		s.EqualError(captures[0], crossMemberSnapshotRefusal)
		s.requireMoveSnapshots("c1", issue616Past)
		s.requireNoBackups("c1")
		s.crossMemberRequireReleased("c1")
	}
}

// TestLiveMoveNearLiveProtectsEveryRound checks owned snapshot creation, every copy round and source deletion.
func (s *instanceMoveTestSuite) TestLiveMoveNearLiveProtectsEveryRound() {
	client := s.setupMoveSource()
	s.issue616Expire("s1")
	createBackup := s.allowStoredBackups(client)
	st := s.d.State()
	source, err := instance.LoadByProjectAndName(st, api.ProjectDefaultName, "c1")
	s.Require().NoError(err)
	tmpName, err := instance.MoveTemporaryName(source)
	s.Require().NoError(err)
	s.createVolumeRecord(tmpName, daemonTestSuiteDefaultStoragePool)
	rendered, _, err := source.Render()
	s.Require().NoError(err)
	info, ok := rendered.(*api.Instance)
	s.Require().True(ok)

	var phases []string
	var attempts []liveMoveAttempts
	var ownErrors []error
	probe := func(phase string) {
		phases = append(phases, phase)
		attempts = append(attempts, s.liveMoveProbe(client, createBackup))
	}

	wrapped := &liveMoveSource{nearLiveTestSource: &nearLiveTestSource{Instance: source}}
	wrapped.snapshot = func(name string, expiry time.Time, stateful bool) error {
		probe("snapshot")
		err := source.Snapshot(name, expiry, stateful)
		ownErrors = append(ownErrors, err)

		return err
	}

	wrapped.remove = func(snapshots bool, volumes bool) error {
		probe("delete")
		return source.Delete(snapshots, volumes)
	}

	target := &liveMoveTarget{
		nearLiveTestTarget: &nearLiveTestTarget{InstanceServer: client, st: st, source: wrapped.nearLiveTestSource},
		beforeCopy:         func() { probe("copy") },
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	err = migrateInstanceNearLive(ctx, st, wrapped, target, info, &db.NodeInfo{Name: "member1", Address: "127.0.0.1:8443"}, nil, &operations.Operation{}, func(api.Operation) {})
	s.Require().NoError(err)
	s.Equal([]string{"snapshot", "copy", "snapshot", "copy", "copy", "delete"}, phases)
	s.Len(ownErrors, 2)
	for _, err := range ownErrors {
		s.NoError(err)
	}

	for _, attempt := range attempts {
		s.liveMoveRequireRefused(attempt, false)
	}

	s.Equal([]bool{true, true, false}, target.sourceRunning)
	s.Equal([]string{"c1"}, target.started)
	s.crossMemberRequireReleased("c1", tmpName)
}

// TestLiveMoveRefusedWhileChangesRun checks exclusion before any copy or send and the direct near-live backup check.
func (s *instanceMoveTestSuite) TestLiveMoveRefusedWhileChangesRun() {
	client := s.setupMoveSource()
	createBackup := s.allowStoredBackups(client)
	s.liveMoveFakeCriu()
	baseline := operations.Clone()
	defer s.crossMemberCancelOperations(baseline)
	var copies atomic.Int32
	st, member := s.crossMemberStartMember(func() { copies.Add(1) })
	source, err := instance.LoadByProjectAndName(st, api.ProjectDefaultName, "c1")
	s.Require().NoError(err)
	rendered, _, err := source.Render()
	s.Require().NoError(err)
	info, ok := rendered.(*api.Instance)
	s.Require().True(ok)

	tests := []struct {
		name    string
		reserve func(string, string) (func(), error)
		reason  string
	}{
		{name: "snapshot", reserve: operationlock.ReserveSnapshotChange, reason: "Instance is busy changing its snapshots"},
		{name: "prune", reserve: operationlock.ReserveSnapshotPrune, reason: "Instance is busy changing its snapshots"},
		{name: "backup", reserve: operationlock.ReserveBackupCreation, reason: "Instance is busy creating backups"},
		{
			name: "update",
			reserve: func(projectName string, instanceName string) (func(), error) {
				op, err := operationlock.Create(projectName, instanceName, nil, operationlock.ActionUpdate, false, false)
				if err != nil {
					return nil, err
				}

				return func() { op.Done(nil) }, nil
			},
			reason: `Instance is busy running a "update" operation`,
		},
	}

	for _, tt := range tests {
		s.Run(tt.name, func() {
			req := s.Require()
			release, err := tt.reserve(api.ProjectDefaultName, "c1")
			req.NoError(err)
			defer release()
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()

			wrapped := &liveMoveSource{nearLiveTestSource: &nearLiveTestSource{Instance: source}}
			before := copies.Load()
			err = migrateInstance(ctx, st, wrapped, api.InstancePost{Migration: true, Live: true}, nil, member, "", false, &operations.Operation{}, func(api.Operation) {})
			s.EqualError(err, "Failed reserving cross-member instance move: "+tt.reason)
			s.Equal(before, copies.Load())

			target := &liveMoveTarget{
				nearLiveTestTarget: &nearLiveTestTarget{InstanceServer: client, st: st, source: wrapped.nearLiveTestSource},
				copyErr:            errors.New("Injected copy failure"),
			}

			err = migrateInstanceNearLive(ctx, st, wrapped, target, info, &db.NodeInfo{Name: "member1", Address: "127.0.0.1:8443"}, nil, &operations.Operation{}, func(api.Operation) {})
			s.EqualError(err, "Failed reserving cross-member instance move: "+tt.reason)
			s.Empty(target.requested)

			var sends atomic.Int32
			restore := liveMoveWrapLoad("c1", func(inst instance.Instance) instance.Instance {
				return &liveMoveSource{
					nearLiveTestSource: &nearLiveTestSource{Instance: inst},
					transfer: func(_ instance.MigrateSendArgs) error {
						sends.Add(1)
						return nil
					},
				}
			})
			defer restore()
			err = liveMoveSend(client, api.InstancePost{Migration: true, Live: true})
			s.EqualError(err, "Failed reserving live instance migration: "+tt.reason)
			s.Zero(sends.Load())
		})
	}

	s.Require().NoError(liveMoveWait(createBackup("b1")))
	wrapped := &liveMoveSource{nearLiveTestSource: &nearLiveTestSource{Instance: source}}
	target := &liveMoveTarget{
		nearLiveTestTarget: &nearLiveTestTarget{InstanceServer: client, st: st, source: wrapped.nearLiveTestSource},
		copyErr:            errors.New("Injected copy failure"),
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	err = migrateInstanceNearLive(ctx, st, wrapped, target, info, &db.NodeInfo{Name: "member1", Address: "127.0.0.1:8443"}, nil, &operations.Operation{}, func(api.Operation) {})
	s.EqualError(err, `Can't move instance "c1" in project "default": it has stored backups (b1), which can't move with it. Download the backups you want to keep, then delete them and try again`)
	s.Empty(target.requested)
	s.crossMemberRequireReleased("c1")
}

// TestLiveMigrationRefusesChanges checks live sends with snapshots, instance-only sends and move intent in both outcomes.
func (s *instanceMoveTestSuite) TestLiveMigrationRefusesChanges() {
	client := s.setupMoveSource()
	s.issue616Expire("s1")
	createBackup := s.allowStoredBackups(client)
	s.liveMoveFakeCriu()

	for _, req := range []api.InstancePost{
		{Migration: true, Live: true},
		{Migration: true, Live: true, InstanceOnly: true},
		{Migration: true, Live: true, Move: true},
	} {
		for _, fail := range []bool{false, true} {
			func() {
				results := make(chan liveMoveAttempts, 1)
				sent := make(chan instance.MigrateSendArgs, 1)
				restore := liveMoveWrapLoad("c1", func(inst instance.Instance) instance.Instance {
					return &liveMoveSource{
						nearLiveTestSource: &nearLiveTestSource{Instance: inst},
						transfer: func(args instance.MigrateSendArgs) error {
							sent <- args
							results <- s.liveMoveProbe(client, createBackup)
							if fail {
								return errors.New("Injected transfer failure")
							}

							return nil
						},
					}
				})
				defer restore()

				err := liveMoveSend(client, req)
				if fail {
					s.ErrorContains(err, "Injected transfer failure")
				} else {
					s.NoError(err)
				}

				select {
				case args := <-sent:
					s.True(args.Live)
					s.Equal(!req.InstanceOnly, args.Snapshots)
					s.Equal(req.Move, args.Move)
				default:
					s.Require().FailNow("The migration made no transfer")
				}

				select {
				case result := <-results:
					s.liveMoveRequireRefused(result, true)
				default:
					s.Require().FailNow("The migration made no probes")
				}

				s.requireMoveSnapshots("c1", issue616Past)
				s.requireNoBackups("c1")
				s.crossMemberRequireReleased("c1")
			}()
		}
	}
}

// TestLiveMoveRefusesStatefulSnapshotBeforeDriver checks refusal before entering the stateful snapshot driver.
func (s *instanceMoveTestSuite) TestLiveMoveRefusesStatefulSnapshotBeforeDriver() {
	client := s.setupMoveSource()
	var entered atomic.Int32
	var stateful atomic.Bool
	driverErr := errors.New("Snapshot driver entered")
	restore := liveMoveWrapLoad("c1", func(inst instance.Instance) instance.Instance {
		return &liveMoveSource{
			nearLiveTestSource: &nearLiveTestSource{Instance: inst},
			snapshot: func(_ string, _ time.Time, saveState bool) error {
				entered.Add(1)
				stateful.Store(saveState)
				return driverErr
			},
		}
	})
	defer restore()

	create := func() error {
		op, err := client.CreateInstanceSnapshot("c1", api.InstanceSnapshotsPost{Name: "stateful", Stateful: true})
		if err != nil {
			return err
		}

		serverOp, err := operations.OperationGetInternal(op.Get().ID)
		if err != nil {
			return err
		}

		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()

		return serverOp.Wait(ctx)
	}

	release, err := operationlock.ReserveCrossMemberMove(api.ProjectDefaultName, "c1")
	s.Require().NoError(err)
	defer release()
	err = create()
	s.ErrorIs(err, operationlock.ErrSnapshotsLocked)
	s.EqualError(err, crossMemberSnapshotRefusal)
	s.Zero(entered.Load())
	release()
	s.ErrorIs(create(), driverErr)
	s.Equal(int32(1), entered.Load())
	s.True(stateful.Load())
}

// TestLiveMoveNearLiveRollbackStartupSnapshot checks owned startup snapshots and external exclusion during both rollback restarts.
func (s *instanceMoveTestSuite) TestLiveMoveNearLiveRollbackStartupSnapshot() {
	client := s.setupMoveSource()
	s.createHealSharedPool()
	shared := s.createDependentInstance("shared-source", "shared", nil)
	st, member := s.crossMemberStartMember(func() {})
	source, err := instance.LoadByProjectAndName(st, api.ProjectDefaultName, "c1")
	s.Require().NoError(err)
	tmpName, err := instance.MoveTemporaryName(source)
	s.Require().NoError(err)
	s.createVolumeRecord(tmpName, daemonTestSuiteDefaultStoragePool)
	baseline := operations.Clone()
	defer s.crossMemberCancelOperations(baseline)

	for _, tt := range []struct {
		name   string
		source instance.Instance
		shared bool
	}{
		{name: "local", source: source},
		{name: "shared", source: shared, shared: true},
	} {
		s.Run(tt.name, func() {
			req := s.Require()
			var externalErr error
			var startupErr error
			restarts := 0
			wrap := func(inst instance.Instance) *liveMoveSource {
				wrapped := &liveMoveSource{nearLiveTestSource: &nearLiveTestSource{Instance: inst}}
				wrapped.restart = func(_ bool) error {
					restarts++
					release, err := operationlock.ReserveSnapshotChange(inst.Project().Name, inst.Name())
					externalErr = err
					if err == nil {
						release()
					}

					// Use mock storage for the real startup snapshot after shared-storage dispatch.
					mockMode := st.OS.MockMode
					st.OS.MockMode = true
					defer func() { st.OS.MockMode = mockMode }()
					startupErr = inst.Snapshot("startup", time.Time{}, false)

					return startupErr
				}

				return wrapped
			}

			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			wrapped := wrap(tt.source)
			if tt.shared {
				restore := liveMoveWrapLoad(tt.source.Name(), func(inst instance.Instance) instance.Instance { return wrap(inst) })
				defer restore()
				st.OS.MockMode = false
				defer func() { st.OS.MockMode = true }()
				err := migrateInstance(ctx, st, wrapped, api.InstancePost{Migration: true, Refresh: true}, nil, member, "", false, &operations.Operation{}, func(api.Operation) {})
				req.ErrorContains(err, "Fake migration refused")
			} else {
				rendered, _, err := tt.source.Render()
				req.NoError(err)
				info, ok := rendered.(*api.Instance)
				req.True(ok)
				target := &liveMoveTarget{
					nearLiveTestTarget: &nearLiveTestTarget{InstanceServer: client, st: st, source: wrapped.nearLiveTestSource, failFinal: true},
				}

				err = migrateInstanceNearLive(ctx, st, wrapped, target, info, &db.NodeInfo{Name: "member1", Address: "127.0.0.1:8443"}, nil, &operations.Operation{}, func(api.Operation) {})
				req.ErrorContains(err, "Injected transfer failure")
				s.Equal([]bool{true, true, false}, target.sourceRunning)
			}

			s.Equal(1, restarts)
			s.NoError(startupErr)
			s.ErrorIs(externalErr, operationlock.ErrSnapshotsLocked)
			s.EqualError(externalErr, crossMemberSnapshotRefusal)
			_, err := instance.LoadByProjectAndName(st, api.ProjectDefaultName, tt.source.Name()+"/startup")
			req.NoError(err)
			release, err := operationlock.ReserveSnapshotChange(api.ProjectDefaultName, tt.source.Name())
			req.NoError(err)
			release()
		})
	}
}

// TestLiveMoveScheduledSnapshotsContinue checks that a reserved instance doesn't end the scheduled batch.
func (s *instanceMoveTestSuite) TestLiveMoveScheduledSnapshotsContinue() {
	st := s.d.State()
	first := s.issue616Create("c1", issue616Schedule())
	s.Require().NoError(first.Snapshot("s1", time.Time{}, false))
	s.Require().NoError(first.Snapshot("s2", time.Time{}, false))
	second, createOp, _, err := instance.CreateInternal(st, db.InstanceArgs{Type: instancetype.Container, Name: "c2", Config: issue616Schedule()}, nil, true, true, false)
	s.Require().NoError(err)
	createOp.Done(nil)
	s.createVolumeRecord("c2", daemonTestSuiteDefaultStoragePool)
	release, err := operationlock.ReserveCrossMemberMove(api.ProjectDefaultName, "c1")
	s.Require().NoError(err)
	defer release()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	err = autoCreateInstanceSnapshots(ctx, st, []instance.Instance{first, second}, nil)
	s.NoError(err)
	s.requireSnapshotsUnchanged("c1")
	snaps, err := second.Snapshots()
	s.Require().NoError(err)
	s.Len(snaps, 1)
}
