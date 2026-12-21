package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/instance/operationlock"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/state"
	"github.com/lxc/incus/v7/shared/api"
)

// issue616Past is an expiry date that was reached.
var issue616Past = time.Unix(1, 0).UTC()

// issue616Schedule returns the config of an instance with scheduled snapshots, also while it's stopped.
func issue616Schedule() map[string]string {
	return map[string]string{"snapshots.schedule": "@daily", "snapshots.schedule.stopped": "true"}
}

// issue616Refusal is the refusal of a change of an instance or snapshot that is on the member by now.
func issue616Refusal(name string, member string) string {
	return fmt.Sprintf("Instance is on another cluster member: %q in project %q is located on %q", name, api.ProjectDefaultName, member)
}

// issue616Outdated is an instance or snapshot from before a reservation, which must not be changed any more.
type issue616Outdated struct {
	instance.Instance
}

var errIssue616Outdated = errors.New("The outdated object was used")

// Snapshot refuses to snapshot the outdated instance.
func (i *issue616Outdated) Snapshot(_ string, _ time.Time, _ bool) error { return errIssue616Outdated }

// Delete refuses to delete the outdated snapshot.
func (i *issue616Outdated) Delete(_ bool, _ bool) error { return errIssue616Outdated }

// Rename refuses to rename the outdated snapshot.
func (i *issue616Outdated) Rename(_ string, _ bool) error { return errIssue616Outdated }

// Update refuses to update the outdated snapshot.
func (i *issue616Outdated) Update(_ db.InstanceArgs, _ bool) error { return errIssue616Outdated }

// issue616OnFirstLoad runs loaded once on the next load of the name, whose result replaces the loaded object, until the returned function is called.
func issue616OnFirstLoad(name string, loaded func(inst instance.Instance) instance.Instance) func() {
	var once sync.Once

	return liveMoveWrapLoad(name, func(inst instance.Instance) instance.Instance {
		once.Do(func() { inst = loaded(inst) })

		return inst
	})
}

// issue616FailLoad makes every load of the names fail until the returned function is called.
func issue616FailLoad(names ...string) func() {
	load := instance.Load
	instance.Load = func(st *state.State, args db.InstanceArgs, p api.Project) (instance.Instance, error) {
		for _, name := range names {
			if args.Name == name {
				return nil, errors.New("Injected load failure")
			}
		}

		return load(st, args, p)
	}

	return func() { instance.Load = load }
}

// issue616Members adds online cluster members.
func (s *instanceMoveTestSuite) issue616Members(names ...string) {
	err := s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		for i, name := range names {
			address := fmt.Sprintf("192.0.2.%d:8443", i+10)
			_, err := tx.CreateNode(name, address)
			if err != nil {
				return err
			}

			err = tx.SetNodeHeartbeat(address, time.Now())
			if err != nil {
				return err
			}
		}

		return nil
	})
	s.Require().NoError(err)
}

// issue616Move gives the instance to the member, as the end of a move by another request does.
func (s *instanceMoveTestSuite) issue616Move(name string, member string) {
	err := s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		// The volume of an instance that keeps its name isn't looked up, so the pool doesn't matter.
		return tx.UpdateInstanceNode(ctx, api.ProjectDefaultName, name, name, member, 0, db.StoragePoolVolumeTypeContainer)
	})
	s.Require().NoError(err)
}

// issue616Expire makes the snapshot of "c1" expired.
func (s *instanceMoveTestSuite) issue616Expire(name string) {
	err := s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		id, err := tx.GetInstanceSnapshotID(ctx, api.ProjectDefaultName, "c1", name)
		if err != nil {
			return err
		}

		return tx.UpdateInstanceSnapshot(id, "", issue616Past)
	})
	s.Require().NoError(err)
}

// issue616Create creates a stopped container with the config.
func (s *instanceMoveTestSuite) issue616Create(name string, config map[string]string) instance.Instance {
	st := s.d.State()
	_, op, _, err := instance.CreateInternal(st, db.InstanceArgs{Type: instancetype.Container, Name: name, Config: config}, nil, true, true, false)
	s.Require().NoError(err)
	op.Done(nil)
	s.createVolumeRecord(name, daemonTestSuiteDefaultStoragePool)

	inst, err := instance.LoadByProjectAndName(st, api.ProjectDefaultName, name)
	s.Require().NoError(err)

	return inst
}

// issue616RequireIdle checks that no change of the names is registered any more, as a move to another member requires.
func (s *instanceMoveTestSuite) issue616RequireIdle(names ...string) {
	for _, name := range names {
		release, err := operationlock.ReserveCrossMemberMove(api.ProjectDefaultName, name)
		s.Require().NoError(err, name)
		release()
	}
}

// issue616Snapshots returns the value of "user.state" in each snapshot of the instance, none if it's gone.
func (s *instanceMoveTestSuite) issue616Snapshots(name string) []string {
	states := []string{}
	inst, err := instance.LoadByProjectAndName(s.d.State(), api.ProjectDefaultName, name)
	if api.StatusErrorCheck(err, http.StatusNotFound) {
		return states
	}

	s.Require().NoError(err)
	snaps, err := inst.Snapshots()
	s.Require().NoError(err)
	for _, snap := range snaps {
		states = append(states, snap.LocalConfig()["user.state"])
	}

	return states
}

// TestIssue616ScheduledSnapshots checks that a scheduled run takes each instance as it is by then, and only if it's still on this member.
func (s *instanceMoveTestSuite) TestIssue616ScheduledSnapshots() {
	s.issue616Members("m2")
	config := func(userState string) map[string]string {
		schedule := issue616Schedule()
		schedule["user.state"] = userState

		return schedule
	}

	remove := func(name string) {
		inst, err := instance.LoadByProjectAndName(s.d.State(), api.ProjectDefaultName, name)
		s.Require().NoError(err)
		s.Require().NoError(inst.Delete(true, true))
		s.execSQL(fmt.Sprintf("DELETE FROM storage_volumes WHERE name='%s'", name))
	}

	// The last instance shows that the others don't end the run.
	tests := []struct {
		name     string
		change   func(name string)
		expected []string
	}{
		{name: "moved", change: func(name string) { s.issue616Move(name, "m2") }, expected: []string{}},
		{name: "deleted", change: remove, expected: []string{}},
		{name: "replaced", change: func(name string) {
			remove(name)
			s.issue616Create(name, config("new"))
		}, expected: []string{"new"}},
		{name: "replaced-unscheduled", change: func(name string) {
			remove(name)
			s.issue616Create(name, map[string]string{"snapshots.schedule.stopped": "true"})
		}, expected: []string{}},
		{name: "stopped", change: func(name string) {
			s.execSQL(fmt.Sprintf("DELETE FROM instances_config WHERE key='snapshots.schedule.stopped' AND instance_id=(SELECT id FROM instances WHERE name='%s')", name))
		}, expected: []string{}},
		{name: "broken", change: func(_ string) {}, expected: []string{}},
		{name: "unchanged", change: func(_ string) {}, expected: []string{"old"}},
	}

	// All of them were running when they were listed, and none is any more.
	listed := make([]instance.Instance, 0, len(tests))
	for _, tt := range tests {
		listed = append(listed, &evacuateRunningInstance{Instance: s.issue616Create(tt.name, config("old"))})
	}

	for _, tt := range tests {
		tt.change(tt.name)
	}

	restore := issue616FailLoad("broken")
	err := autoCreateInstanceSnapshots(context.Background(), s.d.State(), listed, nil)
	restore()
	s.EqualError(err, `Error loading instance "broken" (project "default") for its scheduled snapshot: Failed to load instance: Injected load failure`)

	for _, tt := range tests {
		s.Equal(tt.expected, s.issue616Snapshots(tt.name), tt.name)
		s.issue616RequireIdle(tt.name)
	}
}

// TestIssue616Prune checks that a prune only deletes the snapshots that are still expired and on this member.
func (s *instanceMoveTestSuite) TestIssue616Prune() {
	client := s.setupMoveSource()
	defer client.Disconnect()
	s.createHealSharedPool()
	s.issue616Members("m2")

	expire := func(name string, expiry time.Time) {
		op, err := client.UpdateInstanceSnapshot(name, "old", api.InstanceSnapshotPut{ExpiresAt: expiry}, "")
		s.Require().NoError(liveMoveWait(op, err))
	}

	// The last snapshot shows that the others don't end the run.
	tests := []struct {
		name   string
		change func(name string)
		kept   int
	}{
		{name: "moved-shared", change: func(name string) { s.issue616Move(name, "m2") }, kept: 1},
		{name: "moved-local", change: func(name string) {
			s.issue616Move(name, "m2")
			s.execSQL(fmt.Sprintf("UPDATE storage_volumes SET node_id=(SELECT id FROM nodes WHERE name='m2') WHERE name='%s'", name))
		}, kept: 1},
		{name: "extended", change: func(name string) { expire(name, time.Now().Add(time.Hour)) }, kept: 1},
		{name: "cleared", change: func(name string) { expire(name, time.Time{}) }, kept: 1},
		{name: "gone", change: func(name string) { s.Require().NoError(liveMoveWait(client.DeleteInstanceSnapshot(name, "old"))) }},
		{name: "broken", change: func(_ string) {}, kept: 1},
		{name: "expired", change: func(_ string) {}},
	}

	listed := make([]instance.Instance, 0, len(tests))
	for _, tt := range tests {
		pool := daemonTestSuiteDefaultStoragePool
		if tt.name == "moved-shared" {
			pool = "shared"
		}

		s.Require().NoError(s.createDependentInstance(tt.name, pool, nil).Snapshot("old", issue616Past, false))
		snap, err := instance.LoadByProjectAndName(s.d.State(), api.ProjectDefaultName, tt.name+"/old")
		s.Require().NoError(err)
		listed = append(listed, &issue616Outdated{Instance: snap})
	}

	for _, tt := range tests {
		tt.change(tt.name)
	}

	restore := issue616FailLoad("broken/old")
	err := pruneExpiredInstanceSnapshots(context.Background(), s.d.State(), listed)
	restore()
	s.EqualError(err, `Failed to delete expired instance snapshot "broken/old" in project "default": Failed to load instance: Injected load failure`)

	for i, tt := range tests {
		s.Len(s.issue616Snapshots(tt.name), tt.kept, tt.name)
		_, running := instSnapshotsPruneRunning.Load(listed[i].ID())
		s.False(running, tt.name)
		s.issue616RequireIdle(tt.name)
	}
}

// TestIssue616Requests checks that the requests which change snapshots or create backups take the instance as it is once they're admitted, and are refused if it's on another member by then.
func (s *instanceMoveTestSuite) TestIssue616Requests() {
	client := s.setupMoveSource()
	defer client.Disconnect()
	createBackup := s.allowStoredBackups(client)
	s.issue616Members("m2")

	tests := []struct {
		name    string
		loaded  string
		request func() error
		refused bool // Also refused without a move.
	}{
		{name: "create", loaded: "c1", request: func() error {
			return liveMoveWait(client.CreateInstanceSnapshot("c1", api.InstanceSnapshotsPost{Name: "s3"}))
		}},
		{name: "stateful create", loaded: "c1", refused: true, request: func() error {
			return liveMoveWait(client.CreateInstanceSnapshot("c1", api.InstanceSnapshotsPost{Name: "s4", Stateful: true}))
		}},
		{name: "update", loaded: "c1/s1", request: func() error {
			return liveMoveWait(client.UpdateInstanceSnapshot("c1", "s1", api.InstanceSnapshotPut{ExpiresAt: time.Now().Add(time.Hour)}, ""))
		}},
		{name: "delete", loaded: "c1/s1", request: func() error { return liveMoveWait(client.DeleteInstanceSnapshot("c1", "s1")) }},
		{name: "restore", loaded: "c1", request: func() error { return liveMoveWait(client.UpdateInstance("c1", api.InstancePut{Restore: "s2"}, "")) }},
		{name: "rename", loaded: "c1/s2", request: func() error {
			return liveMoveWait(client.RenameInstanceSnapshot("c1", "s2", api.InstanceSnapshotPost{Name: "s5"}))
		}},
		{name: "stored backup", loaded: "c1", request: func() error { return liveMoveWait(createBackup("b1")) }},
		{name: "direct backup", loaded: "c1", request: func() error {
			size, err := s.backupExclusionDirect(client)
			s.Equal(err == nil, size > 0)

			return err
		}},
	}

	for _, tt := range tests {
		s.Run("moved "+tt.name, func() {
			restore := issue616OnFirstLoad(tt.loaded, func(inst instance.Instance) instance.Instance {
				s.issue616Move("c1", "m2")

				return inst
			})
			err := tt.request()
			restore()
			s.ErrorContains(err, issue616Refusal(tt.loaded, "m2"))

			s.issue616Move("c1", "none")
			s.requireSnapshotsUnchanged("c1")
			s.requireNoBackups("c1")
			s.issue616RequireIdle("c1")
		})
	}

	for _, tt := range tests {
		if tt.refused {
			continue
		}

		s.Run("changed "+tt.name, func() {
			restore := issue616OnFirstLoad(tt.loaded, func(inst instance.Instance) instance.Instance { return &issue616Outdated{Instance: inst} })
			defer restore()
			s.NoError(tt.request())
		})
	}

	// The operation of the direct backup ends after its stream.
	s.backupExclusionAwaitBackupsDone()
}

// TestIssue616Move checks that a move planned before another one moved the instance away is refused before its target is asked.
func (s *instanceMoveTestSuite) TestIssue616Move() {
	s.setupMoveSource()
	s.issue616Members("m3")
	baseline := operations.Clone()
	defer s.crossMemberCancelOperations(baseline)

	var asked atomic.Bool
	st, member := s.crossMemberStartMember(func() { asked.Store(true) })
	s.startFakeMoveTarget(func(_ []byte) { asked.Store(true) })

	inst, err := instance.LoadByProjectAndName(st, api.ProjectDefaultName, "c1")
	s.Require().NoError(err)
	s.issue616Move("c1", "m3")

	err = migrateInstance(context.Background(), st, inst, api.InstancePost{Migration: true}, nil, member, "", false, &operations.Operation{}, func(api.Operation) {})
	s.EqualError(err, issue616Refusal("c1", "m3"), "other member")

	err = migrateInstance(context.Background(), st, inst, api.InstancePost{Migration: true, Pool: "poolB"}, nil, nil, "", false, &operations.Operation{}, func(api.Operation) {})
	s.EqualError(err, issue616Refusal("c1", "m3"), "other pool")

	s.False(asked.Load())
	s.issue616RequireIdle("c1")
}

// TestIssue616Evacuation checks that an evacuation leaves an instance alone that another request moved away, without an error.
func (s *instanceMoveTestSuite) TestIssue616Evacuation() {
	s.setupMoveSource()
	s.issue616Members("m2", "m3")
	st := s.d.State()
	load := func() instance.Instance {
		inst, err := instance.LoadByProjectAndName(st, api.ProjectDefaultName, "c1")
		s.Require().NoError(err)

		return inst
	}

	moves := 0
	var move func(inst instance.Instance, target *db.NodeInfo) error
	opts := evacuateOpts{
		s:             st,
		srcMemberName: "none",
		stopInstance:  func(_ *state.State, _ instance.Instance, _ string) error { return errors.New("Injected stop failure") },
		migrateInstance: func(_ context.Context, _ *state.State, inst instance.Instance, _ *db.NodeInfo, target *db.NodeInfo, _ string, _ bool, _ *operations.Operation) (bool, error) {
			moves++

			return false, move(inst, target)
		},
		op: &operations.Operation{},
	}

	// step runs the move step and returns the number of attempted moves.
	step := func(inst instance.Instance, action string) int {
		moves = 0
		started, err := evacuateMoveInstanceStep(context.Background(), inst, evacuateInstancePlan{action: action}, opts)
		s.NoError(err, action)
		s.False(started, action)

		return moves
	}

	move = func(_ instance.Instance, _ *db.NodeInfo) error { return nil }
	before := load()
	s.issue616Move("c1", "m3")
	for _, action := range []string{"migrate", "live-migrate"} {
		s.Zero(step(before, action), action)
		s.Zero(step(load(), action), action+" with a late load")
	}

	s.NoError(evacuateStopInstanceStep(before, evacuateInstancePlan{action: "migrate", isRunning: true}, opts))
	s.Empty(load().LocalConfig()["volatile.evacuate.origin"])

	// Healing runs on another member than the evacuated one.
	opts.srcMemberName = "m3"
	s.Equal(1, step(load(), "migrate"), "healing")

	// The instance moves away after the evacuation selected its target.
	s.issue616Move("c1", "none")
	opts.srcMemberName = "none"
	move = func(inst instance.Instance, target *db.NodeInfo) error {
		s.issue616Move("c1", "m3")

		err := migrateInstance(context.Background(), st, inst, api.InstancePost{Migration: true}, nil, target, "", false, &operations.Operation{}, func(api.Operation) {})
		s.EqualError(err, issue616Refusal("c1", "m3"))

		return fmt.Errorf("Failed to migrate instance: %w", err)
	}

	s.Equal(1, step(load(), "migrate"), "late move")
}
