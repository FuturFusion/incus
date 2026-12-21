package main

import (
	"context"
	"errors"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/task"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/logger"
)

// snapshotScheduleInstance adds a container, with the storage volume record that the mock storage doesn't create if volumeRecord is set.
func (s *containerTestSuite) snapshotScheduleInstance(name string, config map[string]string, volumeRecord bool) instance.Instance {
	st := s.d.State()

	_, op, _, err := instance.CreateInternal(st, db.InstanceArgs{Type: instancetype.Container, Name: name, Config: config}, nil, true, true, false)
	s.Require().NoError(err)
	op.Done(nil)

	if volumeRecord {
		err = st.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
			poolID, err := tx.GetStoragePoolID(ctx, daemonTestSuiteDefaultStoragePool)
			if err != nil {
				return err
			}

			_, err = tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, name, "", db.StoragePoolVolumeTypeContainer, poolID, nil, db.StoragePoolVolumeContentTypeFS, time.Now())

			return err
		})
		s.Require().NoError(err)
	}

	inst, err := instance.LoadByProjectAndName(st, api.ProjectDefaultName, name)
	s.Require().NoError(err)

	return inst
}

// TestAutoCreateInstanceSnapshotsItemFailures checks that a failing instance doesn't end the scheduled snapshot batch.
func (s *containerTestSuite) TestAutoCreateInstanceSnapshotsItemFailures() {
	st := s.d.State()

	// snapshotNames returns the names of the instance's snapshots.
	snapshotNames := func(inst instance.Instance) []string {
		snaps, err := inst.Snapshots()
		s.Require().NoError(err)

		names := []string{}
		for _, snap := range snaps {
			names = append(names, snap.Name())
		}

		return names
	}

	scheduled := func(name string, pattern string, volumeRecord bool) instance.Instance {
		config := issue616Schedule()
		config["snapshots.pattern"] = pattern

		return s.snapshotScheduleInstance(name, config, volumeRecord)
	}

	// c1 fails in storage (no volume record), c2 has no usable snapshot name, c4 renders a snapshot name with a space.
	c1 := scheduled("c1", "", false)
	c2 := scheduled("c2", "snap%d-%d", true)
	c3 := scheduled("c3", "", true)
	c4 := scheduled("c4", "daily 1", true)

	err := autoCreateInstanceSnapshots(context.Background(), st, []instance.Instance{c1, c2, c3, c4}, nil)
	s.EqualError(err, `Error creating snapshot "snap0" for instance "c1" (project "default"): Failed getting instance pool: Instance storage pool not found`+"\n"+
		`Error retrieving next snapshot name for instance "c2" (project "default"): Snapshot pattern may contain '%d' only once`+"\n"+
		`Error creating snapshot "daily 1" for instance "c4" (project "default"): Failed creating instance snapshot record "daily 1": Invalid instance snapshot name: Cannot contain space or / characters`)
	s.Equal([]string{}, snapshotNames(c1))
	s.Equal([]string{}, snapshotNames(c2))
	s.Equal([]string{"c3/snap0"}, snapshotNames(c3))
	s.Equal([]string{}, snapshotNames(c4))

	// A cancelled batch stops before the next instance.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	err = autoCreateInstanceSnapshots(ctx, st, []instance.Instance{c3}, nil)
	s.ErrorIs(err, context.Canceled)
	s.Equal([]string{"c3/snap0"}, snapshotNames(c3))
}

// snapshotTaskFakeClock runs f with a clock that starts at a full hour and only moves on while everything waits.
func snapshotTaskFakeClock(t *testing.T, d *Daemon, f func()) {
	synctest.Test(t, func(t *testing.T) {
		// The clean-up of an operation waits for the shutdown too, which must not come from outside of the fake clock.
		shutdownCtx := d.shutdownCtx
		ctx, cancel := context.WithCancel(context.Background())
		d.shutdownCtx = ctx
		defer func() {
			cancel()
			d.shutdownCtx = shutdownCtx
		}()

		// The clock starts at midnight UTC, which isn't a full hour everywhere.
		time.Sleep(time.Duration(60-time.Now().Minute()) * time.Minute)
		f()
	})
}

// snapshotTaskSlowLog makes the first creation of scheduled snapshots take a while.
type snapshotTaskSlowLog struct {
	logger.Logger

	wait time.Duration
}

// Info waits when the creation begins.
func (l *snapshotTaskSlowLog) Info(msg string, args ...logger.Ctx) {
	if strings.HasPrefix(msg, "Creating scheduled ") {
		time.Sleep(l.wait)
		l.wait = 0
	}

	l.Logger.Info(msg, args...)
}

// snapshotScheduleDelete is a snapshot whose deletion takes a while, or fails.
type snapshotScheduleDelete struct {
	instance.Instance

	wait time.Duration
	fail error
}

// Delete waits and then fails or deletes the snapshot.
func (i *snapshotScheduleDelete) Delete(deleteSnapshots bool, deleteVolumes bool) error {
	time.Sleep(i.wait)
	if i.fail != nil {
		return i.fail
	}

	return i.Instance.Delete(deleteSnapshots, deleteVolumes)
}

// TestInstanceSnapshotTaskMissedMinutes checks that the scheduled times which pass while the task fails or is busy aren't lost.
func (s *containerTestSuite) TestInstanceSnapshotTaskMissedMinutes() {
	type test struct {
		name     string
		schedule string
		manual   bool     // Gets snapshots at 00:00 and 05:30.
		expected []string // Minutes and seconds of the snapshots.
	}

	tests := []test{
		{name: "failed", schedule: "2 * * * *", expected: []string{"12:00"}},
		{name: "missed", schedule: "7 * * * *", expected: []string{"12:00"}},
		{name: "repeated", schedule: "*/5 * * * *", expected: []string{"12:00"}},
		{name: "covered", schedule: "6 * * * *", manual: true, expected: []string{"00:00", "05:30"}},
		{name: "reopened", schedule: "4,9 * * * *", manual: true, expected: []string{"00:00", "05:30", "12:00"}},
		{name: "later", schedule: "30 * * * *"},
	}

	snapshotTaskFakeClock(s.T(), s.d, func() {
		add := func(tt test) instance.Instance {
			return s.snapshotScheduleInstance(tt.name, map[string]string{"snapshots.schedule": tt.schedule, "snapshots.schedule.stopped": "true"}, true)
		}

		instances := map[string]instance.Instance{}
		for _, tt := range tests {
			instances[tt.name] = add(tt)
			if tt.manual {
				s.Require().NoError(instances[tt.name].Snapshot("old", time.Time{}, false))
			}
		}

		run, schedule := pruneExpiredAndAutoCreateInstanceSnapshotsTask(s.d)

		// The list of a first run at 01:00 fails, then the snapshots of the second run last from 02:00 to 12:00.
		slowLog := &snapshotTaskSlowLog{Logger: logger.Log, wait: 10 * time.Minute}
		logger.Log = slowLog
		defer func() { logger.Log = slowLog.Logger }()

		cancelled, cancel := context.WithCancel(context.Background())
		cancel()

		time.Sleep(time.Minute)
		run(cancelled)

		stop, _ := task.Start(context.Background(), run, schedule)
		time.Sleep(4*time.Minute + 30*time.Second)
		for _, tt := range tests {
			if tt.manual {
				s.Require().NoError(instances[tt.name].Snapshot("manual", time.Time{}, false))
			}
		}

		// A schedule set at 12:30 doesn't count for the minutes that the run at 12:00 handled.
		time.Sleep(7 * time.Minute)
		tests = append(tests, test{name: "new", schedule: "7 * * * *"})
		instances["new"] = add(tests[len(tests)-1])

		time.Sleep(time.Minute) // Stop at 13:30, between two runs.
		s.Require().NoError(stop(time.Minute))

		for _, tt := range tests {
			snaps, err := instances[tt.name].Snapshots()
			s.Require().NoError(err)

			var created []string
			for _, snap := range snaps {
				created = append(created, snap.CreationDate().Local().Format("04:05"))
			}

			s.Equal(tt.expected, created, tt.name)
		}
	})
}

// TestPruneExpiredInstanceSnapshotsItemFailures checks that a snapshot which can't be deleted doesn't keep the other expired ones.
func (s *containerTestSuite) TestPruneExpiredInstanceSnapshotsItemFailures() {
	var expired, parents []instance.Instance
	for _, name := range []string{"c1", "c2", "c3"} {
		inst := s.snapshotScheduleInstance(name, nil, true)
		s.Require().NoError(inst.Snapshot("old", time.Now().Add(-time.Minute), false))
		snaps, err := inst.Snapshots()
		s.Require().NoError(err)
		s.Require().Len(snaps, 1)

		parents = append(parents, inst)
		expired = append(expired, snaps[0])
	}

	// expiredExists returns whether the instance still has its snapshot.
	expiredExists := func(inst instance.Instance) bool {
		snaps, err := inst.Snapshots()
		s.Require().NoError(err)

		return len(snaps) > 0
	}

	full := func(inst instance.Instance) instance.Instance {
		return &snapshotScheduleDelete{Instance: inst, fail: errors.New("No space left on device")}
	}

	restoreFirst := liveMoveWrapLoad("c1/old", full)
	defer restoreFirst()
	restoreLast := liveMoveWrapLoad("c3/old", full)
	defer restoreLast()

	// A cancelled prune stops before the next snapshot.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	err := pruneExpiredInstanceSnapshots(ctx, s.d.State(), expired[1:])
	s.ErrorIs(err, context.Canceled)
	s.True(expiredExists(parents[1]))

	err = pruneExpiredInstanceSnapshots(context.Background(), s.d.State(), expired)
	s.EqualError(err, `Failed to delete expired instance snapshot "c1/old" in project "default": No space left on device`+"\n"+
		`Failed to delete expired instance snapshot "c3/old" in project "default": No space left on device`)

	s.True(expiredExists(parents[0]))
	s.False(expiredExists(parents[1]))
	s.True(expiredExists(parents[2]))
}
