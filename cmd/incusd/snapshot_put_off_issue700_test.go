package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"time"

	"github.com/mattn/go-sqlite3"

	clusterRequest "github.com/lxc/incus/v7/internal/server/cluster/request"
	"github.com/lxc/incus/v7/internal/server/db"
	dbCluster "github.com/lxc/incus/v7/internal/server/db/cluster"
	"github.com/lxc/incus/v7/internal/server/db/operationtype"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/instance/operationlock"
	"github.com/lxc/incus/v7/internal/server/locking"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/project"
	"github.com/lxc/incus/v7/internal/server/request"
	"github.com/lxc/incus/v7/internal/server/state"
	storageDrivers "github.com/lxc/incus/v7/internal/server/storage/drivers"
	"github.com/lxc/incus/v7/internal/server/task"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/logger"
)

// issue700Running is an instance that runs, except during a start or restart, as in the drivers.
type issue700Running struct {
	instance.Instance

	running *atomic.Bool
}

// IsRunning returns whether the instance runs.
func (i *issue700Running) IsRunning() bool {
	op := operationlock.Get(i.Project().Name, i.Name())

	return i.running.Load() && (op == nil || !op.ActionMatch(operationlock.ActionStart, operationlock.ActionRestart))
}

// issue700Log counts the warnings about snapshots that are put off.
type issue700Log struct {
	logger.Logger

	putOff atomic.Int32
}

// Warn counts the warning.
func (l *issue700Log) Warn(msg string, args ...logger.Ctx) {
	if msg == "Put off scheduled instance snapshot" || msg == "Put off scheduled custom volume snapshot" {
		l.putOff.Add(1)
	}

	l.Logger.Warn(msg, args...)
}

// AddContext keeps counting.
func (l *issue700Log) AddContext(_ logger.Ctx) logger.Logger {
	return l
}

// issue700Lock returns a function that holds the lock of the name, and returns its release.
func issue700Lock(lockName func(name string) string) func(name string) (func(), error) {
	return func(name string) (func(), error) {
		unlock, err := locking.Lock(context.Background(), lockName(name))

		return unlock, err
	}
}

// issue700VolumeLock returns the name of the lock of a volume's snapshots.
func issue700VolumeLock(poolName string, volType storageDrivers.VolumeType, volStorageName string) string {
	return storageDrivers.OperationLockName("VolumeSnapshots", poolName, volType, "", volStorageName)
}

// issue700Operation returns a function that starts the operation on an instance, and returns its end.
func issue700Operation(action operationlock.Action) func(name string) (func(), error) {
	return func(name string) (func(), error) {
		op, err := operationlock.Create(api.ProjectDefaultName, name, nil, action, false, false)

		return func() { op.Done(nil) }, err
	}
}

// issue700Reservation returns a function that reserves the instance, and returns its release.
func issue700Reservation(reserve func(projectName string, instanceName string) (func(), error)) func(name string) (func(), error) {
	return func(name string) (func(), error) { return reserve(api.ProjectDefaultName, name) }
}

// issue700Starting is the member starting its instances.
func issue700Starting(_ string) (func(), error) {
	instancesStarting.Add(1)

	return func() { instancesStarting.Add(-1) }, nil
}

// issue700Creations returns the number of operations of the type, which are kept for 5 s after their end, without the known ones of earlier tests.
func issue700Creations(opType operationtype.Type, known map[string]*operations.Operation) int {
	count := 0
	for id, op := range operations.Clone() {
		if op.Type() == opType && known[id] == nil {
			count++
		}
	}

	return count
}

// issue700FailLoad makes the load of the instance fail while fails is set, and returns a function that ends that.
func issue700FailLoad(name string, fails *atomic.Bool) func() {
	load := instance.Load
	instance.Load = func(st *state.State, args db.InstanceArgs, p api.Project) (instance.Instance, error) {
		if args.Name == name && fails.Load() {
			return nil, errors.New("Injected load failure")
		}

		return load(st, args, p)
	}

	return func() { instance.Load = load }
}

// issue700Instance adds a container with a root disk and a dependent volume on the mock pool.
func (s *containerTestSuite) issue700Instance(name string, config map[string]string) instance.Instance {
	inst := s.snapshotScheduleInstance(name, config, true)
	devices, err := dbCluster.APIToDevices(map[string]map[string]string{
		"root": {"type": "disk", "path": "/", "pool": daemonTestSuiteDefaultStoragePool},
		"data": {"type": "disk", "path": "/data", "pool": daemonTestSuiteDefaultStoragePool, "source": name + "-data", "dependent": "true"},
	})
	s.Require().NoError(err)
	s.Require().NoError(s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		return dbCluster.UpdateInstanceDevices(ctx, tx.Tx(), int64(inst.ID()), devices)
	}))

	inst, err = instance.LoadByProjectAndName(s.d.State(), api.ProjectDefaultName, name)
	s.Require().NoError(err)

	return inst
}

// issue700Taken returns the minutes and seconds of the instance's snapshots.
func (s *containerTestSuite) issue700Taken(name string) []string {
	inst, err := instance.LoadByProjectAndName(s.d.State(), api.ProjectDefaultName, name)
	s.Require().NoError(err)
	snapshots, err := inst.Snapshots()
	s.Require().NoError(err)

	taken := []string{}
	for _, snapshot := range snapshots {
		taken = append(taken, snapshot.CreationDate().Local().Format("04:05"))
	}

	return taken
}

// issue700Remove removes the records of the instances and their volumes.
func (s *containerTestSuite) issue700Remove(names ...string) {
	s.Require().NoError(s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		poolID, err := tx.GetStoragePoolID(ctx, daemonTestSuiteDefaultStoragePool)
		if err != nil {
			return err
		}

		for _, name := range names {
			err = tx.DeleteInstance(ctx, api.ProjectDefaultName, name)
			if err != nil {
				return err
			}

			err = tx.RemoveStoragePoolVolume(ctx, api.ProjectDefaultName, name, db.StoragePoolVolumeTypeContainer, poolID)
			if err != nil {
				return err
			}
		}

		return nil
	}))
}

// TestIssue700Busy checks that the scheduled and the expired snapshots of a busy instance are put off to the first run that finds it free, and don't hold up those of the others.
func (s *containerTestSuite) TestIssue700Busy() {
	free := func(string) (func(), error) { return func() {}, nil }
	manual := func(inst instance.Instance) error { return inst.Snapshot("manual", time.Time{}, false) }
	unschedule := func(inst instance.Instance) error {
		return s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
			return tx.DeleteInstanceConfigKey(ctx, int64(inst.ID()), "snapshots.schedule")
		})
	}

	replace := func(inst instance.Instance) error {
		s.issue700Remove(inst.Name())
		replaced := s.issue700Instance(inst.Name(), inst.LocalConfig())
		s.NotEqual(inst.ID(), replaced.ID())

		return nil
	}

	instanceLock := issue700Lock(func(name string) string {
		return "instance_snapshots_" + project.Instance(api.ProjectDefaultName, name)
	})
	rootLock := issue700Lock(func(name string) string {
		return issue700VolumeLock(daemonTestSuiteDefaultStoragePool, storageDrivers.VolumeTypeContainer, project.Instance(api.ProjectDefaultName, name))
	})
	dependentLock := issue700Lock(func(name string) string {
		return issue700VolumeLock(daemonTestSuiteDefaultStoragePool, storageDrivers.VolumeTypeCustom, project.StorageVolume(api.ProjectDefaultName, name+"-data"))
	})

	// The run at 02:00 takes the snapshots for minute 3. The instance is busy from 01:30 to 04:30.
	tests := []struct {
		name     string
		schedule string // Minute 3 unless set.
		pattern  string
		running  bool // The instance runs, instead of having a schedule for stopped ones too.
		stops    bool // The instance is stopped from 04:00 to 10:00.
		busy     func(name string) (func(), error)
		after    func(inst instance.Instance) error // Runs at 04:30.
		taken    []string
	}{
		{name: "free", busy: free, taken: []string{"02:00"}},
		{name: "move", busy: issue700Reservation(operationlock.ReserveCrossMemberMove), taken: []string{"05:00"}},
		{name: "live-migration", busy: issue700Reservation(operationlock.ReserveLiveMigration), running: true, taken: []string{"05:00"}},
		{name: "local-move", busy: issue700Operation(operationlock.ActionMove), taken: []string{"05:00"}},
		{name: "pool-move", busy: issue700Operation(operationlock.ActionMove), after: replace, taken: []string{"05:00"}},
		{name: "creation", busy: issue700Operation(operationlock.ActionCreate), taken: []string{"05:00"}},
		{name: "start", busy: issue700Operation(operationlock.ActionStart), running: true, taken: []string{"05:00"}},
		{name: "restart", busy: issue700Operation(operationlock.ActionRestart), running: true, taken: []string{"05:00"}},
		{name: "restore", busy: issue700Operation(operationlock.ActionRestore), taken: []string{"05:00"}},
		{name: "refresh", busy: issue700Reservation(operationlock.ReserveRefresh), taken: []string{"05:00"}},
		{name: "dependent-refresh", busy: func(name string) (func(), error) {
			return reserveCustomVolumeRefresh(customVolumeSnapshotKey{projectName: api.ProjectDefaultName, poolName: daemonTestSuiteDefaultStoragePool, volumeName: name + "-data"})
		}, taken: []string{"05:00"}},
		{name: "instance-lock", busy: instanceLock, taken: []string{"05:00"}},
		{name: "root-lock", busy: rootLock, taken: []string{"05:00"}},
		{name: "dependent-lock", busy: dependentLock, taken: []string{"05:00"}},
		{name: "several-missed", schedule: "3,4 * * * *", busy: instanceLock, taken: []string{"05:00"}},
		{name: "several-and-now", schedule: "3,4,6 * * * *", busy: instanceLock, taken: []string{"05:00"}},
		{name: "covered", busy: instanceLock, after: manual, taken: []string{"04:30"}},
		{name: "unscheduled", busy: instanceLock, after: unschedule, taken: []string{}},
		{name: "failed-creation", pattern: "snap%d-%d", busy: instanceLock, taken: []string{}},
		{name: "failed-start", busy: issue700Operation(operationlock.ActionStart), running: true, stops: true, taken: []string{}},
	}

	for _, tt := range tests {
		s.Run(tt.name, func() {
			snapshotTaskFakeClock(s.T(), s.d, func() {
				known := operations.Clone()
				log := &issue700Log{Logger: logger.Log}
				logger.Log = log
				defer func() { logger.Log = log.Logger }()

				if tt.schedule == "" {
					tt.schedule = "3 * * * *"
				}

				busyName, freeName := "a-"+tt.name, "b-"+tt.name
				config := map[string]string{"snapshots.schedule": tt.schedule, "snapshots.schedule.stopped": "true"}
				if tt.pattern != "" {
					config["snapshots.pattern"] = tt.pattern
				}

				if tt.running {
					delete(config, "snapshots.schedule.stopped")

					var running atomic.Bool
					running.Store(true)
					defer liveMoveWrapLoad(busyName, func(inst instance.Instance) instance.Instance {
						return &issue700Running{Instance: inst, running: &running}
					})()

					if tt.stops {
						time.AfterFunc(4*time.Minute, func() { running.Store(false) })
						time.AfterFunc(10*time.Minute, func() { running.Store(true) })
					}
				}

				inst := s.issue700Instance(busyName, config)
				s.issue700Instance(freeName, map[string]string{"snapshots.schedule": "3 * * * *", "snapshots.schedule.stopped": "true"})

				run, schedule := pruneExpiredAndAutoCreateInstanceSnapshotsTask(s.d)
				stop, _ := task.Start(context.Background(), run, schedule)
				time.Sleep(90 * time.Second)
				release, err := tt.busy(busyName)
				s.Require().NoError(err)

				time.Sleep(91 * time.Second)
				s.Zero(issue700Creations(operationtype.SnapshotCreate, known), "Operations of the run at 03:00")

				time.Sleep(89 * time.Second)
				release()
				if tt.after != nil {
					s.Require().NoError(tt.after(inst))
				}

				// The run at 05:00 is the only one that has anything to do.
				time.Sleep(91 * time.Second)
				if tt.schedule == "3 * * * *" {
					s.Zero(issue700Creations(operationtype.SnapshotCreate, known), "Operations of the run at 06:00")
				}

				time.Sleep(20 * time.Minute)
				s.Require().NoError(stop(time.Minute))
				s.Equal(tt.taken, s.issue700Taken(busyName))
				s.Equal([]string{"02:00"}, s.issue700Taken(freeName))

				warnings := int32(1)
				if tt.name == "free" {
					warnings = 0
				}

				s.Equal(warnings, log.putOff.Load())
				s.issue700Remove(busyName, freeName)
			})
		})
	}
}

// TestIssue700ServerStartingCount checks that the start of the server's instances is known as long as it takes.
func (s *containerTestSuite) TestIssue700ServerStartingCount() {
	instancesStartMu.Lock()
	done := make(chan struct{})
	go func() {
		defer close(done)
		instancesStart(s.d.State(), nil)
	}()

	s.Eventually(func() bool { return instancesStarting.Load() == 1 }, 10*time.Second, time.Millisecond)
	instancesStartMu.Unlock()
	<-done
	s.Zero(instancesStarting.Load())
}

// TestIssue700ServerStarting checks that an instance which the server may still start gets its scheduled snapshot after that, if it runs then, and that nothing expires meanwhile.
func (s *containerTestSuite) TestIssue700ServerStarting() {
	snapshotTaskFakeClock(s.T(), s.d, func() {
		known := operations.Clone()

		var running atomic.Bool
		defer liveMoveWrapLoad("starts", func(inst instance.Instance) instance.Instance {
			return &issue700Running{Instance: inst, running: &running}
		})()

		s.issue700Instance("starts", map[string]string{"snapshots.schedule": "3 * * * *"})
		s.issue700Instance("stays-stopped", map[string]string{"snapshots.schedule": "3 * * * *"})
		s.issue700Instance("schedule-stopped", map[string]string{"snapshots.schedule": "3 * * * *", "snapshots.schedule.stopped": "true"})
		s.Require().NoError(s.issue700Instance("expired", nil).Snapshot("old", time.Now().Add(-time.Minute), false))

		release, err := issue700Starting("")
		s.Require().NoError(err)
		run, schedule := pruneExpiredAndAutoCreateInstanceSnapshotsTask(s.d)
		stop, _ := task.Start(context.Background(), run, schedule)
		time.Sleep(3*time.Minute + time.Second)
		s.Zero(issue700Creations(operationtype.SnapshotsExpire, known), "Operations of the run at 04:00")
		time.Sleep(89 * time.Second)
		s.Len(s.issue700Taken("expired"), 1)
		running.Store(true)
		release()

		time.Sleep(20 * time.Minute)
		s.Require().NoError(stop(time.Minute))
		s.Equal([]string{"05:00"}, s.issue700Taken("starts"))
		s.Empty(s.issue700Taken("stays-stopped"))
		s.Equal([]string{"02:00"}, s.issue700Taken("schedule-stopped"))
		s.Empty(s.issue700Taken("expired"))
	})
}

// TestIssue700Expiry checks that an expired snapshot of a busy instance is deleted by a later run, and that neither it nor a deletion that takes long holds up the others.
func (s *containerTestSuite) TestIssue700Expiry() {
	for _, tt := range []struct {
		name string
		busy func(name string) (func(), error)
	}{
		{name: "start", busy: issue700Operation(operationlock.ActionStart)},
		{name: "restart", busy: issue700Operation(operationlock.ActionRestart)},
		{name: "local-move", busy: issue700Operation(operationlock.ActionMove)},
		{name: "instance-lock", busy: issue700Lock(func(name string) string {
			return "instance_snapshots_" + project.Instance(api.ProjectDefaultName, name)
		})},
		{name: "root-lock", busy: issue700Lock(func(name string) string {
			return issue700VolumeLock(daemonTestSuiteDefaultStoragePool, storageDrivers.VolumeTypeContainer, project.Instance(api.ProjectDefaultName, name))
		})},
		{name: "dependent-lock", busy: issue700Lock(func(name string) string {
			return issue700VolumeLock(daemonTestSuiteDefaultStoragePool, storageDrivers.VolumeTypeCustom, project.StorageVolume(api.ProjectDefaultName, name+"-data"))
		})},
	} {
		s.Run(tt.name, func() {
			snapshotTaskFakeClock(s.T(), s.d, func() {
				for _, name := range []string{"a-x" + tt.name, "b-x" + tt.name} {
					s.Require().NoError(s.issue700Instance(name, nil).Snapshot("old", time.Now().Add(100*time.Second), false))
				}

				run, schedule := pruneExpiredAndAutoCreateInstanceSnapshotsTask(s.d)
				stop, _ := task.Start(context.Background(), run, schedule)
				time.Sleep(90 * time.Second)
				release, err := tt.busy("a-x" + tt.name)
				s.Require().NoError(err)
				time.Sleep(40 * time.Second)
				s.Len(s.issue700Taken("a-x"+tt.name), 1)
				s.Empty(s.issue700Taken("b-x" + tt.name))
				release()
				time.Sleep(time.Minute)
				s.Empty(s.issue700Taken("a-x" + tt.name))
				s.Require().NoError(stop(time.Minute))
				s.issue700Remove("a-x"+tt.name, "b-x"+tt.name)
			})
		})
	}
}

// TestIssue700LongExpiry checks that the scheduled snapshots only wait for the first 30 s of an expiry, and that the next runs don't start a second expiry beside it.
func (s *containerTestSuite) TestIssue700LongExpiry() {
	for _, tt := range []struct {
		name  string
		wait  time.Duration
		left  int // Expired snapshots at 10:30.
		taken []string
	}{
		{name: "short", wait: 10 * time.Second, taken: []string{"01:10", "04:00"}},
		{name: "long", wait: 10 * time.Minute, left: 2, taken: []string{"01:30", "04:00"}},
	} {
		s.Run(tt.name, func() {
			snapshotTaskFakeClock(s.T(), s.d, func() {
				s.Require().NoError(s.issue700Instance("a-merges", nil).Snapshot("old", time.Now().Add(-time.Minute), false))
				s.Require().NoError(s.issue700Instance("b-expires", nil).Snapshot("old", time.Now().Add(150*time.Second), false))
				s.issue700Instance("c-scheduled", map[string]string{"snapshots.schedule": "2,5 * * * *", "snapshots.schedule.stopped": "true"})
				defer liveMoveWrapLoad("a-merges/old", func(inst instance.Instance) instance.Instance {
					return &snapshotScheduleDelete{Instance: inst, wait: tt.wait}
				})()

				run, schedule := pruneExpiredAndAutoCreateInstanceSnapshotsTask(s.d)
				stop, _ := task.Start(context.Background(), run, schedule)
				time.Sleep(10*time.Minute + 30*time.Second)
				s.Equal(tt.left, len(s.issue700Taken("a-merges"))+len(s.issue700Taken("b-expires")))
				time.Sleep(2 * time.Minute)
				s.Empty(s.issue700Taken("a-merges"))
				s.Empty(s.issue700Taken("b-expires"))
				s.Equal(tt.taken, s.issue700Taken("c-scheduled"))
				s.Require().NoError(stop(time.Minute))
				s.issue700Remove("a-merges", "b-expires", "c-scheduled")
			})
		})
	}
}

// TestIssue700ExpiryStops checks that an expiry which already runs stops when the server starts instances.
func (s *containerTestSuite) TestIssue700ExpiryStops() {
	snapshotTaskFakeClock(s.T(), s.d, func() {
		names := []string{"first", "second"}
		for _, name := range names {
			s.Require().NoError(s.issue700Instance(name, nil).Snapshot("old", time.Now().Add(-time.Minute), false))
			defer liveMoveWrapLoad(name+"/old", func(inst instance.Instance) instance.Instance {
				return &snapshotScheduleDelete{Instance: inst, wait: 5 * time.Minute}
			})()
		}

		left := func() int { return len(s.issue700Taken("first")) + len(s.issue700Taken("second")) }
		run, schedule := pruneExpiredAndAutoCreateInstanceSnapshotsTask(s.d)
		stop, _ := task.Start(context.Background(), run, schedule)
		time.Sleep(4 * time.Minute)
		release, err := issue700Starting("")
		s.Require().NoError(err)
		time.Sleep(10 * time.Minute)
		s.Equal(1, left())
		release()
		time.Sleep(10 * time.Minute)
		s.Zero(left())
		s.Require().NoError(stop(time.Minute))
	})
}

// TestIssue700Arrival checks that an instance which moves to this member gets the scheduled snapshot that its old member refused during the move.
func (s *containerTestSuite) TestIssue700Arrival() {
	snapshotTaskFakeClock(s.T(), s.d, func() {
		st := s.d.State()
		s.Require().NoError(st.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
			_, err := tx.CreateNode("m2", "192.0.2.2:8443")

			return err
		}))

		onMember := func(name string, member string) {
			s.Require().NoError(st.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
				return tx.UpdateInstanceNode(ctx, api.ProjectDefaultName, name, name, member, 0, 0)
			}))
		}

		// receive sends the request of a move's transfer, which is refused later on because the instance exists with another type.
		receive := func(source string, name string, refresh bool) {
			arch := "x86_64"
			req := api.InstancesPost{Name: name, Type: api.InstanceTypeVM, InstancePut: api.InstancePut{Architecture: arch}}
			req.Source = api.InstanceSource{Type: "migration", Mode: "pull", Source: source, Refresh: refresh}
			r := httptest.NewRequest(http.MethodPost, "/1.0/instances", nil)
			r.Header.Set("User-Agent", clusterRequest.UserAgentNotifier)
			r = r.WithContext(context.WithValue(r.Context(), request.CtxForwardedProtocol, ""))
			resp := createFromMigration(context.Background(), st, r, api.ProjectDefaultName, nil, &req)
			s.Require().GreaterOrEqual(resp.Code(), http.StatusBadRequest)
		}

		// The near-live move receives under a temporary name.
		s.issue700Instance("near-live-temporary", nil)
		names := []string{"arrives", "covered", "near-live", "same-minute", "too-early", "unnoted"}
		instances := map[string]instance.Instance{}
		for _, name := range names {
			minute := "3"
			switch name {
			case "same-minute":
				minute = "2" // The old member may look at the minute after the move began.
			case "too-early":
				minute = "1"
			}

			instances[name] = s.issue700Instance(name, map[string]string{"snapshots.schedule": minute + " * * * *", "snapshots.schedule.stopped": "true"})
			onMember(name, "m2")
		}

		var fails atomic.Bool
		defer issue700FailLoad("unnoted", &fails)()

		run, schedule := pruneExpiredAndAutoCreateInstanceSnapshotsTask(s.d)
		stop, _ := task.Start(context.Background(), run, schedule)
		time.Sleep(90 * time.Second)
		receive("arrives", "arrives", false)
		receive("covered", "covered", false)
		receive("same-minute", "same-minute", false)
		receive("too-early", "too-early", false)
		receive("near-live", "near-live-temporary", false)
		time.Sleep(2 * time.Minute)
		receive("near-live", "near-live-temporary", true)
		s.Require().NoError(instances["covered"].Snapshot("by-m2", time.Time{}, false))
		time.Sleep(time.Minute)
		for _, name := range names {
			onMember(name, st.ServerName)
		}

		// The listing of the run at 05:00 fails.
		fails.Store(true)
		time.Sleep(time.Minute)
		fails.Store(false)
		time.Sleep(20 * time.Minute)
		s.Require().NoError(stop(time.Minute))
		s.Equal([]string{"06:00"}, s.issue700Taken("arrives"))
		s.Equal([]string{"03:30"}, s.issue700Taken("covered"))
		s.Equal([]string{"06:00"}, s.issue700Taken("near-live"))
		s.Equal([]string{"06:00"}, s.issue700Taken("same-minute"))
		s.Empty(s.issue700Taken("too-early"))
		s.Empty(s.issue700Taken("unnoted"))
		for _, name := range names {
			s.NotContains(instanceArrivals, project.Instance(api.ProjectDefaultName, name))
		}
	})
}

// TestIssue700ArrivalDuringRun checks that an instance which arrives while a run takes long doesn't get a snapshot for a time before its move.
func (s *containerTestSuite) TestIssue700ArrivalDuringRun() {
	snapshotTaskFakeClock(s.T(), s.d, func() {
		s.issue700Instance("slow", map[string]string{"snapshots.schedule": "2 * * * *", "snapshots.schedule.stopped": "true"})
		slowLog := &snapshotTaskSlowLog{Logger: logger.Log, wait: 10 * time.Minute}
		logger.Log = slowLog
		defer func() { logger.Log = slowLog.Logger }()

		run, schedule := pruneExpiredAndAutoCreateInstanceSnapshotsTask(s.d)
		stop, _ := task.Start(context.Background(), run, schedule)
		time.Sleep(7*time.Minute + 30*time.Second)
		for name, schedule := range map[string]string{"before": "3 * * * *", "after": "9 * * * *"} {
			s.issue700Instance(name, map[string]string{"snapshots.schedule": schedule, "snapshots.schedule.stopped": "true"})
			noteInstanceArrival(api.ProjectDefaultName, name)
		}

		time.Sleep(20 * time.Minute)
		s.Require().NoError(stop(time.Minute))
		s.Equal([]string{"11:00"}, s.issue700Taken("slow"))
		s.Empty(s.issue700Taken("before"))
		s.Equal([]string{"11:00"}, s.issue700Taken("after"))
	})
}

// TestIssue700CustomVolumes checks that the scheduled and the expired snapshots of a volume whose snapshots are in use are put off, and don't hold up those of the others.
func (s *storageVolumesSnapshotTestSuite) TestIssue700CustomVolumes() {
	snapshotTaskFakeClock(s.T(), s.d, func() {
		known := operations.Clone()
		log := &issue700Log{Logger: logger.Log}
		logger.Log = log
		defer func() { logger.Log = log.Logger }()

		s.setupSnapshotItemFailures(false)

		// inPool runs f in a transaction with the ID of the dir pool.
		inPool := func(f func(ctx context.Context, tx *db.ClusterTx, poolID int64) error) {
			s.Require().NoError(s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
				poolID, err := tx.GetStoragePoolID(ctx, "dirpool")
				if err != nil {
					return err
				}

				return f(ctx, tx, poolID)
			}))
		}

		// The run at 02:00 takes the snapshots for minute 3, and the old ones expire at 01:40.
		names := []string{"a-busy", "a-covered", "a-fails", "a-expires", "a-refreshed", "b-expires", "b-free"}
		inPool(func(ctx context.Context, tx *db.ClusterTx, poolID int64) error {
			for _, name := range names {
				volumePath := filepath.Join(os.Getenv("INCUS_DIR"), "storage-pools", "dirpool", "custom", "default_"+name)
				s.Require().NoError(os.MkdirAll(volumePath, 0o711))
				s.Require().NoError(os.WriteFile(filepath.Join(volumePath, "root.img"), make([]byte, 8192), 0o600))

				config := map[string]string{"snapshots.schedule": "3,4 * * * *"}
				if name == "a-fails" {
					config["snapshots.pattern"] = "snap%d-%d"
				}

				expires := name == "a-expires" || name == "b-expires"
				if expires {
					config = map[string]string{}
				}

				_, err := tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, name, "", db.StoragePoolVolumeTypeCustom, poolID, config, db.StoragePoolVolumeContentTypeBlock, time.Now())
				if err != nil {
					return err
				}

				if expires {
					_, err = tx.CreateStorageVolumeSnapshot(ctx, api.ProjectDefaultName, name+"/old", "", db.StoragePoolVolumeTypeCustom, poolID, map[string]string{}, time.Now().UTC(), time.Now().Add(100*time.Second).UTC())
					if err != nil {
						return err
					}
				}
			}

			return nil
		})

		taken := func(name string) []string {
			times := []string{}
			inPool(func(ctx context.Context, tx *db.ClusterTx, poolID int64) error {
				snapshots, err := tx.GetLocalStoragePoolVolumeSnapshotsWithType(ctx, api.ProjectDefaultName, name, db.StoragePoolVolumeTypeCustom, poolID)
				for _, snapshot := range snapshots {
					times = append(times, snapshot.CreationDate.Local().Format("04:05"))
				}

				return err
			})

			return times
		}

		run, schedule := pruneExpiredAndAutoCreateCustomVolumeSnapshotsTask(s.d)
		s.Require().NoError(s.withoutMockMode(func() error {
			stop, _ := task.Start(context.Background(), run, schedule)
			time.Sleep(90 * time.Second)

			var releases []func()
			for _, name := range names[:4] {
				unlock, err := issue700Lock(func(name string) string {
					return issue700VolumeLock("dirpool", storageDrivers.VolumeTypeCustom, project.StorageVolume(api.ProjectDefaultName, name))
				})(name)
				s.Require().NoError(err)
				releases = append(releases, unlock)
			}

			refreshed, err := reserveCustomVolumeRefresh(customVolumeSnapshotKey{projectName: api.ProjectDefaultName, poolName: "dirpool", volumeName: "a-refreshed"})
			s.Require().NoError(err)
			releases = append(releases, refreshed)

			time.Sleep(151 * time.Second)
			s.Zero(issue700Creations(operationtype.VolumeSnapshotCreate, known), "Operations of the run at 04:00")
			s.Equal([]string{"02:00", "03:00"}, taken("b-free"))
			s.Empty(taken("a-busy"))
			s.Empty(taken("a-refreshed"))
			s.Len(taken("a-expires"), 1)
			s.Empty(taken("b-expires"))
			s.Equal(int32(4), log.putOff.Load())

			time.Sleep(29 * time.Second)
			for _, release := range releases {
				release()
			}

			inPool(func(ctx context.Context, tx *db.ClusterTx, poolID int64) error {
				_, err := tx.CreateStorageVolumeSnapshot(ctx, api.ProjectDefaultName, "a-covered/other", "", db.StoragePoolVolumeTypeCustom, poolID, map[string]string{}, time.Now().UTC(), time.Time{})

				return err
			})

			// Nothing expires while the server starts its instances.
			release, err := issue700Starting("")
			s.Require().NoError(err)
			time.Sleep(time.Minute)
			s.Len(taken("a-expires"), 1)
			release()

			// The run at 05:00 is the only one that has snapshots to create.
			time.Sleep(31 * time.Second)
			s.Zero(issue700Creations(operationtype.VolumeSnapshotCreate, known), "Operations of the run at 06:00")
			time.Sleep(20 * time.Minute)

			return stop(time.Minute)
		}))

		s.Equal([]string{"05:00"}, taken("a-busy"))
		s.Equal([]string{"05:00"}, taken("a-refreshed"))
		s.Equal([]string{"04:30"}, taken("a-covered"))
		s.Empty(taken("a-fails"))
		s.Empty(taken("a-expires"))
		s.Equal([]string{"02:00", "03:00"}, taken("b-free"))
	})
}

// TestIssue700FailedListing checks that a snapshot which was put off isn't forgotten when a later run can't list the schedules.
func (s *containerTestSuite) TestIssue700FailedListing() {
	snapshotTaskFakeClock(s.T(), s.d, func() {
		s.issue700Instance("a-busy", map[string]string{"snapshots.schedule": "3 * * * *", "snapshots.schedule.stopped": "true"})
		s.issue700Instance("b-fails", nil)

		var fails atomic.Bool
		defer issue700FailLoad("b-fails", &fails)()

		run, schedule := pruneExpiredAndAutoCreateInstanceSnapshotsTask(s.d)
		stop, _ := task.Start(context.Background(), run, schedule)
		time.Sleep(90 * time.Second)
		release, err := issue700Operation(operationlock.ActionMove)("a-busy")
		s.Require().NoError(err)
		time.Sleep(time.Minute)
		fails.Store(true)
		time.Sleep(time.Minute)
		fails.Store(false)
		release()
		time.Sleep(20 * time.Minute)
		s.Require().NoError(stop(time.Minute))
		s.Equal([]string{"04:00"}, s.issue700Taken("a-busy"))
	})
}

// TestIssue700RepeatedListing checks that an instance gets one snapshot when the database makes the task list the schedules again.
func (s *containerTestSuite) TestIssue700RepeatedListing() {
	snapshotTaskFakeClock(s.T(), s.d, func() {
		for _, name := range []string{"first", "second"} {
			s.issue700Instance(name, map[string]string{"snapshots.schedule": "2 * * * *", "snapshots.schedule.stopped": "true"})
		}

		load := instance.Load
		defer func() { instance.Load = load }()
		loads := 0
		instance.Load = func(st *state.State, args db.InstanceArgs, p api.Project) (instance.Instance, error) {
			loads++
			if loads == 2 {
				return nil, sqlite3.ErrBusy
			}

			return load(st, args, p)
		}

		run, _ := pruneExpiredAndAutoCreateInstanceSnapshotsTask(s.d)
		time.Sleep(time.Minute)
		run(context.Background())
		s.Greater(loads, 2)
		s.Len(s.issue700Taken("first"), 1)
		s.Len(s.issue700Taken("second"), 1)
	})
}

// TestIssue700CustomVolumesServerStarting checks that an expiry of volumes which already runs deletes nothing more once the server starts instances.
func (s *storageVolumesSnapshotTestSuite) TestIssue700CustomVolumesServerStarting() {
	expired := s.setupSnapshotItemFailures(true)
	release, err := issue700Starting("")
	s.Require().NoError(err)
	err = s.withoutMockMode(func() error { return pruneExpiredCustomVolumeSnapshots(context.Background(), s.d.State(), expired) })
	release()
	s.NoError(err)
	s.True(s.snapshotRecordExists("dirpool", "volb/snap0"))
}

// TestIssue700SharedVolume checks that a shared volume keeps its place when no member can be chosen for its snapshot, but not once another member is.
func (s *storageVolumesSnapshotTestSuite) TestIssue700SharedVolume() {
	remoteDriverNames := db.StorageRemoteDriverNames
	db.StorageRemoteDriverNames = func() []string { return []string{"dir"} }
	defer func() { db.StorageRemoteDriverNames = remoteDriverNames }()

	snapshotTaskFakeClock(s.T(), s.d, func() {
		s.setupSnapshotItemFailures(false)
		st := s.d.State()
		exec := func(stmt string, args ...any) {
			s.Require().NoError(st.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
				_, err := tx.Tx().ExecContext(ctx, stmt, args...)

				return err
			}))
		}

		// online sets the only member that is online.
		online := func(name string) {
			exec("UPDATE nodes SET heartbeat = CASE WHEN name = ? THEN ? ELSE ? END", name, time.Now().Add(time.Hour).UTC(), time.Now().Add(-time.Hour).UTC())
		}

		names := []string{"attached", "leaves"}
		s.Require().NoError(st.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
			_, err := tx.CreateNode("m2", "192.0.2.2:8443")
			if err != nil {
				return err
			}

			poolID, err := tx.GetStoragePoolID(ctx, "dirpool")
			if err != nil {
				return err
			}

			for i, name := range names {
				volumePath := filepath.Join(os.Getenv("INCUS_DIR"), "storage-pools", "dirpool", "custom", "default_"+name)
				s.Require().NoError(os.MkdirAll(volumePath, 0o711))
				s.Require().NoError(os.WriteFile(filepath.Join(volumePath, "root.img"), make([]byte, 8192), 0o600))

				config := map[string]string{"snapshots.schedule": fmt.Sprintf("%d * * * *", 3+10*i)}
				_, err = tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, name, "", db.StoragePoolVolumeTypeCustom, poolID, config, db.StoragePoolVolumeContentTypeBlock, time.Now())
				if err != nil {
					return err
				}
			}

			// An instance on this member uses the first one.
			id, err := dbCluster.CreateInstance(ctx, tx.Tx(), dbCluster.Instance{Project: api.ProjectDefaultName, Name: "user", Node: st.ServerName, Type: instancetype.VM, Architecture: 1, CreationDate: time.Now()})
			if err != nil {
				return err
			}

			devices, err := dbCluster.APIToDevices(map[string]map[string]string{"data": {"type": "disk", "pool": "dirpool", "source": "attached"}})
			if err != nil {
				return err
			}

			return dbCluster.CreateInstanceDevices(ctx, tx.Tx(), id, devices)
		}))
		exec("UPDATE storage_volumes SET node_id = NULL WHERE name IN (?, ?)", names[0], names[1])

		taken := func(name string) int {
			count := 0
			s.Require().NoError(st.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
				return tx.Tx().QueryRowContext(ctx, "SELECT count(*) FROM storage_volumes_snapshots JOIN storage_volumes ON storage_volumes.id = storage_volume_id WHERE storage_volumes.name = ?", name).Scan(&count)
			}))

			return count
		}

		busy := func(name string) func() {
			unlock, err := locking.Lock(context.Background(), issue700VolumeLock("dirpool", storageDrivers.VolumeTypeCustom, project.StorageVolume(api.ProjectDefaultName, name)))
			s.Require().NoError(err)

			return unlock
		}

		online(st.ServerName)
		run, schedule := pruneExpiredAndAutoCreateCustomVolumeSnapshotsTask(s.d)
		s.Require().NoError(s.withoutMockMode(func() error {
			stop, _ := task.Start(context.Background(), run, schedule)
			time.Sleep(90 * time.Second)

			// The member of the instance counts as offline at 03:00.
			unlock := busy("attached")
			time.Sleep(time.Minute)
			online("m2")
			time.Sleep(time.Minute)
			online(st.ServerName)
			unlock()
			time.Sleep(time.Minute)
			s.Equal(1, taken("attached"))

			// The other member is the only one online at 13:00, and takes over the volume that no instance uses.
			time.Sleep(7 * time.Minute)
			unlock = busy("leaves")
			time.Sleep(time.Minute)
			online("m2")
			time.Sleep(time.Minute)
			online(st.ServerName)
			unlock()
			time.Sleep(5 * time.Minute)
			s.Zero(taken("leaves"))
			s.Equal(1, taken("attached"))

			return stop(time.Minute)
		}))
	})
}
