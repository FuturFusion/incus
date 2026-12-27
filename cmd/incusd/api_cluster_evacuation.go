package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/cowsql/go-cowsql/cluster/membership"

	incus "github.com/lxc/incus/v7/client"
	"github.com/lxc/incus/v7/internal/server/cluster"
	"github.com/lxc/incus/v7/internal/server/db"
	dbCluster "github.com/lxc/incus/v7/internal/server/db/cluster"
	"github.com/lxc/incus/v7/internal/server/db/operationtype"
	"github.com/lxc/incus/v7/internal/server/instance"
	instanceDrivers "github.com/lxc/incus/v7/internal/server/instance/drivers"
	"github.com/lxc/incus/v7/internal/server/instance/operationlock"
	"github.com/lxc/incus/v7/internal/server/lifecycle"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/project"
	"github.com/lxc/incus/v7/internal/server/response"
	"github.com/lxc/incus/v7/internal/server/scriptlet"
	"github.com/lxc/incus/v7/internal/server/state"
	storagePools "github.com/lxc/incus/v7/internal/server/storage"
	"github.com/lxc/incus/v7/internal/server/task"
	"github.com/lxc/incus/v7/shared/api"
	apiScriptlet "github.com/lxc/incus/v7/shared/api/scriptlet"
	"github.com/lxc/incus/v7/shared/logger"
	"github.com/lxc/incus/v7/shared/osarch"
	"github.com/lxc/incus/v7/shared/revert"
	"github.com/lxc/incus/v7/shared/subprocess"
)

type (
	evacuateStopFunc    func(s *state.State, inst instance.Instance, action string) error
	evacuateMigrateFunc func(ctx context.Context, s *state.State, inst instance.Instance, sourceMemberInfo *db.NodeInfo, targetMemberInfo *db.NodeInfo, action string, startInstance bool, op *operations.Operation) (bool, error)
)

// evacuationProgressHandler allows wrapping progress data with a prefix string (instance identifier).
func evacuationProgressHandler(op *operations.Operation, prefix string) func(newOp api.Operation) {
	return func(newOp api.Operation) {
		msg := prefix

		for key, value := range newOp.Metadata {
			if !strings.HasSuffix(key, "_progress") {
				continue
			}

			str, ok := value.(string)
			if !ok || str == "" {
				continue
			}

			msg = fmt.Sprintf("%s: %s", prefix, str)
			break
		}

		_ = op.ExtendMetadata(map[string]any{"evacuation_progress": msg})
	}
}

type evacuateOpts struct {
	s               *state.State
	instances       []instance.Instance
	mode            string
	srcMemberName   string
	stopInstance    evacuateStopFunc
	migrateInstance evacuateMigrateFunc
	op              *operations.Operation
}

// evacuateReconcileState reverts the transient state left on a member by an interrupted evacuation or restore.
func evacuateReconcileState(s *state.State, name string) error {
	return s.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		node, err := tx.GetNodeByName(ctx, name)
		if err != nil {
			return fmt.Errorf("Failed to get cluster member by name: %w", err)
		}

		// Match what the operation's own reverter would have done.
		var newState int
		switch node.State {
		case db.ClusterMemberStateEvacuating:
			newState = db.ClusterMemberStateCreated
		case db.ClusterMemberStateRestoring:
			newState = db.ClusterMemberStateEvacuated
		default:
			return nil
		}

		logger.Warn("Reverting cluster member state left by an interrupted operation", logger.Ctx{"server": name, "state": node.State, "newState": newState})

		err = tx.UpdateNodeStatus(node.ID, newState)
		if err != nil {
			return fmt.Errorf("Failed to update cluster member status: %w", err)
		}

		return nil
	})
}

func evacuateClusterSetState(s *state.State, name string, newState int) error {
	return s.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		// Get the node.
		node, err := tx.GetNodeByName(ctx, name)
		if err != nil {
			return fmt.Errorf("Failed to get cluster member by name: %w", err)
		}

		if node.State == db.ClusterMemberStatePending {
			return errors.New("Cannot evacuate or restore a pending cluster member")
		}

		// Do nothing if the node is already in expected state.
		if node.State == newState {
			switch newState {
			case db.ClusterMemberStateEvacuated:
				return errors.New("Cluster member is already evacuated")
			case db.ClusterMemberStateCreated:
				return errors.New("Cluster member is already restored")
			}

			return errors.New("Cluster member is already in requested state")
		}

		// Set node status to requested value.
		err = tx.UpdateNodeStatus(node.ID, newState)
		if err != nil {
			return fmt.Errorf("Failed to update cluster member status: %w", err)
		}

		return nil
	})
}

func evacuateStopInstance(s *state.State, inst instance.Instance, action string) error {
	l := logger.AddContext(logger.Ctx{"project": inst.Project().Name, "instance": inst.Name()})

	// The stop is a step of the evacuation, so it keeps an ephemeral instance.
	release := operationlock.ReserveMigrationStop(inst.Project().Name, inst.Name())
	defer release()

	switch action {
	case "force-stop":
		// Handle forced shutdown.
		err := inst.Stop(false)
		if err != nil && !errors.Is(err, instanceDrivers.ErrInstanceIsStopped) {
			return fmt.Errorf("Failed to force stop instance %q in project %q: %w", inst.Name(), inst.Project().Name, err)
		}

	case "stateful-stop":
		// Handle stateful stop.
		err := inst.Stop(true)
		if err != nil && !errors.Is(err, instanceDrivers.ErrInstanceIsStopped) {
			return fmt.Errorf("Failed to stateful stop instance %q in project %q: %w", inst.Name(), inst.Project().Name, err)
		}

	default:
		// Clean shutdown, falling back to a forced stop.
		err := instanceShutdownOrForceStop(s, inst, "evacuation")
		if err != nil {
			return err
		}
	}

	// Mark the instance as RUNNING in volatile so its state can be properly restored.
	err := inst.VolatileSet(map[string]string{"volatile.last_state.power": instance.PowerStateRunning})
	if err != nil {
		l.Warn("Failed to set instance state to RUNNING", logger.Ctx{"err": err})
	}

	return nil
}

// evacuateMigrateInstance returns the evacuation callback, which reports whether it started the instance on its target.
func evacuateMigrateInstance(r *http.Request) evacuateMigrateFunc {
	return func(ctx context.Context, s *state.State, inst instance.Instance, sourceMemberInfo *db.NodeInfo, targetMemberInfo *db.NodeInfo, action string, startInstance bool, op *operations.Operation) (bool, error) {
		// An instance that a failed move already left on the target only needs starting there.
		if inst.Location() != targetMemberInfo.Name {
			// Migrate the instance.
			req := api.InstancePost{
				Migration: true,
				Live:      action == "live-migrate",
				Refresh:   action == "refresh-migrate",
			}

			progressHandler := evacuationProgressHandler(op, fmt.Sprintf("Migrating %q in project %q to %q", inst.Name(), inst.Project().Name, targetMemberInfo.Name))

			err := migrateInstance(ctx, s, inst, req, sourceMemberInfo, targetMemberInfo, "", false, op, progressHandler)
			if err != nil {
				return false, fmt.Errorf("Failed to migrate instance %q in project %q: %w", inst.Name(), inst.Project().Name, err)
			}
		}

		if !startInstance || action == "live-migrate" || action == "refresh-migrate" {
			return false, nil
		}

		// Start it back up on target.
		dest, err := cluster.Connect(targetMemberInfo.Address, s.Endpoints.NetworkCert(), s.ServerCert(), r, true)
		if err != nil {
			return false, fmt.Errorf("Failed to connect to destination %q for instance %q in project %q: %w", targetMemberInfo.Address, inst.Name(), inst.Project().Name, err)
		}

		dest = dest.UseProject(inst.Project().Name)

		if op != nil {
			_ = op.ExtendMetadata(map[string]any{"evacuation_progress": fmt.Sprintf("Starting %q in project %q", inst.Name(), inst.Project().Name)})
		}

		err = evacuateStartInstance(dest, inst.Name())

		return err == nil, err
	}
}

// evacuateStartInstance starts the moved instance on its target, keeping it if the start fails.
func evacuateStartInstance(dest incus.InstanceServer, name string) error {
	return instanceKeepEphemeral(dest, name, func() error {
		startOp, err := dest.UpdateInstanceState(name, api.InstanceStatePut{Action: "start"}, "")
		if err != nil {
			return err
		}

		return startOp.Wait()
	})
}

// evacuateWaitForOperations waits for local instance operations that would block a migration to complete.
func evacuateWaitForOperations(ctx context.Context, op *operations.Operation) error {
	// Bounded operations that hold the instance lock (exec, console and stop are excluded).
	blockingTypes := []operationtype.Type{
		operationtype.InstanceCreate,
		operationtype.InstanceUpdate,
		operationtype.InstanceRename,
		operationtype.InstanceMigrate,
		operationtype.InstanceLiveMigrate,
		operationtype.InstanceFreeze,
		operationtype.InstanceUnfreeze,
		operationtype.InstanceDelete,
		operationtype.InstanceStart,
		operationtype.InstanceRestart,
		operationtype.InstanceRebuild,
		operationtype.SnapshotCreate,
		operationtype.SnapshotRename,
		operationtype.SnapshotRestore,
		operationtype.SnapshotTransfer,
		operationtype.SnapshotUpdate,
		operationtype.SnapshotDelete,
		operationtype.BackupCreate,
		operationtype.BackupRestore,
	}

	lastCount := -1

	for {
		count := 0
		for _, localOp := range operations.Clone() {
			if slices.Contains(blockingTypes, localOp.Type()) && !localOp.Status().IsFinal() {
				count++
			}
		}

		if count == 0 {
			return nil
		}

		if op != nil && count != lastCount {
			lastCount = count
			_ = op.ExtendMetadata(map[string]any{"evacuation_progress": fmt.Sprintf("Waiting for %d instance operations to complete", count)})
		}

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Second):
		}
	}
}

func evacuateClusterMember(ctx context.Context, s *state.State, op *operations.Operation, name string, mode string, stopInstance evacuateStopFunc, migrateInstance evacuateMigrateFunc) error {
	// Setup a reverter.
	reverter := revert.New()
	defer reverter.Fail()

	// Set cluster member status to EVACUATING to prevent any new instance from being placed on it.
	err := evacuateClusterSetState(s, name, db.ClusterMemberStateEvacuating)
	if err != nil {
		return err
	}

	reverter.Add(func() {
		_ = evacuateClusterSetState(s, name, db.ClusterMemberStateCreated)
	})

	// Wait for ongoing instance operations to complete (skipped when healing an offline member).
	if mode != "heal" {
		err = evacuateWaitForOperations(ctx, op)
		if err != nil {
			return err
		}
	}

	// Get the instance list for the server being evacuated.
	var dbInstances []dbCluster.Instance
	err = s.DB.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
		var err error

		dbInstances, err = dbCluster.GetInstances(ctx, tx.Tx(), dbCluster.InstanceFilter{Node: &name})
		if err != nil {
			return fmt.Errorf("Failed to get instances: %w", err)
		}

		return nil
	})
	if err != nil {
		return err
	}

	// Load the instance structs, skipping any deleted since the listing.
	instances := make([]instance.Instance, 0, len(dbInstances))
	for _, dbInst := range dbInstances {
		inst, err := instance.LoadByProjectAndName(s, dbInst.Project, dbInst.Name)
		if api.StatusErrorCheck(err, http.StatusNotFound) {
			continue
		}

		if err != nil {
			return fmt.Errorf("Failed to load instance: %w", err)
		}

		instances = append(instances, inst)
	}

	// Perform the evacuation.
	opts := evacuateOpts{
		s:               s,
		instances:       instances,
		mode:            mode,
		srcMemberName:   name,
		stopInstance:    stopInstance,
		migrateInstance: migrateInstance,
		op:              op,
	}

	err = evacuateInstances(ctx, opts)
	if err != nil {
		return err
	}

	// Stop networks after evacuation.
	if mode != "heal" && networkShutdown(s) {
		// Stopping the networks may have cut the path to the OVN northbound database without its client noticing.
		// Reconnect it now, so that a restore doesn't send its first requests into a dead connection.
		ovnnb, _, err := s.OVN()
		if err == nil {
			ovnnb.Disconnect()
		}
	}

	// Set cluster member status to EVACUATED.
	err = evacuateClusterSetState(s, name, db.ClusterMemberStateEvacuated)
	if err != nil {
		return err
	}

	reverter.Success()

	if mode != "heal" {
		s.Events.SendLifecycle(api.ProjectDefaultName, lifecycle.ClusterMemberEvacuated.Event(name, op.Requestor(), nil))
	}

	return nil
}

// evacuateInstancePlan is what was decided for an instance before acting on it.
type evacuateInstancePlan struct {
	action    string
	isRunning bool
}

// evacuateInstanceAction returns the action for the instance, empty if it must be left as it is.
func evacuateInstanceAction(inst instance.Instance, mode string) string {
	// An explicit mode overrides the instance's policy.
	if mode != "" && mode != "auto" && mode != "heal" {
		return mode
	}

	// Check if migratable.
	action := inst.CanMigrate()
	if mode != "heal" {
		return action
	}

	// Source server is dead, live-migration isn't an option.
	if action == "live-migrate" || action == "refresh-migrate" {
		return "migrate"
	}

	// We can only migrate instances or leave them as they are.
	if action != "migrate" {
		return ""
	}

	return action
}

func evacuateInstances(ctx context.Context, opts evacuateOpts) error {
	if opts.migrateInstance == nil {
		return errors.New("Missing migration callback function")
	}

	limit := newInstanceLimiter(max(runtime.NumCPU()/16, 1))

	return instancesPerProject(opts.instances, func(projectInstances []instance.Instance) error {
		return evacuateProjectInstances(ctx, limit, projectInstances, opts)
	})
}

// evacuateProjectInstances evacuates the instances of a single project.
func evacuateProjectInstances(ctx context.Context, limit *instanceLimiter, instances []instance.Instance, opts evacuateOpts) error {
	// Decide on all actions first, only instances going through a stop or start get ordered.
	plans := make(map[instance.Instance]evacuateInstancePlan, len(instances))
	var ordered, unordered []instance.Instance
	var refusedErrs []error

	for _, inst := range instances {
		action := evacuateInstanceAction(inst, opts.mode)
		if action == "" {
			continue
		}

		// Leave an instance that the move would refuse as it is, rather than stop it first.
		if opts.mode != "heal" && !evacuateActionStays(action) {
			err := checkMoveInstanceBackups(ctx, opts.s, inst)
			if err != nil {
				refusedErrs = append(refusedErrs, err)
				continue
			}

			err = checkMoveDependentVolumeBackups(opts.s, inst, nil, "")
			if err != nil {
				refusedErrs = append(refusedErrs, fmt.Errorf("Can't evacuate instance %q in project %q: %w", inst.Name(), inst.Project().Name, err))
				continue
			}
		}

		isRunning := inst.IsRunning()
		plans[inst] = evacuateInstancePlan{action: action, isRunning: isRunning}

		isLive := (action == "live-migrate" || action == "refresh-migrate") && isRunning
		willStart := !evacuateActionStays(action) && instanceShouldAutoStart(inst)
		if !isLive && (isRunning || willStart) {
			ordered = append(ordered, inst)
		} else {
			unordered = append(unordered, inst)
		}
	}

	evacuate := func(inst instance.Instance) error {
		err := evacuateStopInstanceStep(inst, plans[inst], opts)
		if err != nil {
			return err
		}

		_, err = evacuateMoveInstanceStep(ctx, inst, plans[inst], opts)

		return err
	}

	// Keep everything in parallel unless the order was configured.
	isConfigured := func(inst instance.Instance) bool {
		config := inst.ExpandedConfig()

		return config["boot.stop.priority"] != "" || config["boot.autostart.priority"] != "" || config["boot.autostart.delay"] != ""
	}

	if !slices.ContainsFunc(ordered, isConfigured) {
		return errors.Join(append(refusedErrs, concurrentInstanceActions(limit, append(ordered, unordered...), "Failed to evacuate instances", evacuate))...)
	}

	// Instances outside of the order don't wait for it.
	var wg sync.WaitGroup
	var unorderedErr error
	wg.Go(func() {
		unorderedErr = concurrentInstanceActions(limit, unordered, "Failed to evacuate instances", evacuate)
	})

	// Stop everything first, then move and start, to match a regular shutdown and startup.
	var movingLock sync.Mutex
	var moving []instance.Instance
	stopErr := instancesInStopOrder(limit, ordered, "Failed to stop instances", func(inst instance.Instance) error {
		err := evacuateStopInstanceStep(inst, plans[inst], opts)
		if err != nil {
			return err
		}

		if !evacuateActionStays(plans[inst].action) {
			movingLock.Lock()
			moving = append(moving, inst)
			movingLock.Unlock()
		}

		return nil
	})

	// Only an instance actually started on its target delays the next one.
	moveErr := instancesInStartOrder(ctx, limit, moving, "Failed to evacuate instances", func(inst instance.Instance) (bool, error) {
		return evacuateMoveInstanceStep(ctx, inst, plans[inst], opts)
	})

	wg.Wait()

	return errors.Join(append(refusedErrs, stopErr, moveErr, unorderedErr)...)
}

// evacuateActionStays returns whether the action leaves the instance on its member.
func evacuateActionStays(action string) bool {
	return action == "stop" || action == "stateful-stop" || action == "force-stop"
}

// evacuateReloadInstance reloads the instance, returning nil if it was deleted or moved off the evacuated member since the evacuation started.
func evacuateReloadInstance(s *state.State, inst instance.Instance, srcMemberName string) (instance.Instance, error) {
	l := logger.AddContext(logger.Ctx{"project": inst.Project().Name, "instance": inst.Name()})

	current, err := instance.LoadByProjectAndName(s, inst.Project().Name, inst.Name())
	if api.StatusErrorCheck(err, http.StatusNotFound) {
		l.Info("Instance was deleted during its evacuation")
		return nil, nil
	}

	if err != nil {
		return nil, err
	}

	if current.Location() != srcMemberName {
		l.Info("Instance was moved away during its evacuation", logger.Ctx{"location": current.Location()})
		return nil, nil
	}

	return current, nil
}

// evacuateStopInstanceStep stops the instance if its action requires it.
func evacuateStopInstanceStep(inst instance.Instance, plan evacuateInstancePlan, opts evacuateOpts) error {
	if plan.action == "live-migrate" || plan.action == "refresh-migrate" || opts.stopInstance == nil || !plan.isRunning {
		return nil
	}

	_ = opts.op.ExtendMetadata(map[string]any{"evacuation_progress": fmt.Sprintf("Stopping %q in project %q", inst.Name(), inst.Project().Name)})

	err := opts.stopInstance(opts.s, inst, plan.action)
	if err == nil {
		return nil
	}

	current, loadErr := evacuateReloadInstance(opts.s, inst, opts.srcMemberName)
	if loadErr == nil && current == nil {
		return nil
	}

	return err
}

// evacuateMoveInstanceStep moves the instance to another member if its action requires it and returns whether it started it there.
func evacuateMoveInstanceStep(ctx context.Context, inst instance.Instance, plan evacuateInstancePlan, opts evacuateOpts) (bool, error) {
	instProject := inst.Project()
	l := logger.AddContext(logger.Ctx{"project": instProject.Name, "instance": inst.Name()})

	action := plan.action
	isRunning := plan.isRunning
	if action == "live-migrate" || action == "refresh-migrate" {
		// Not stopped by us, so it may have stopped on its own since the plan was made.
		isRunning = inst.IsRunning()
		if !isRunning {
			action = "migrate"
		}
	} else if action != "migrate" {
		// Done with this instance.
		return false, nil
	}

	// A stopped instance may have been deleted or moved since the plan was made.
	if action == "migrate" {
		var err error
		inst, err = evacuateReloadInstance(opts.s, inst, opts.srcMemberName)
		if err != nil {
			return false, err
		}

		if inst == nil {
			return false, nil
		}
	}

	// Find a new location for the instance.
	sourceMemberInfo, targetMemberInfo, err := evacuateClusterSelectTarget(ctx, opts.s, inst)
	if err != nil {
		if api.StatusErrorCheck(err, http.StatusNotFound) {
			// No target was available, so stop the instance in place instead.
			l.Warn("No migration target available for instance, stopping it in place")

			if opts.stopInstance != nil && inst.IsRunning() {
				_ = opts.op.ExtendMetadata(map[string]any{"evacuation_progress": fmt.Sprintf("Stopping %q in project %q", inst.Name(), instProject.Name)})

				return false, opts.stopInstance(opts.s, inst, "")
			}

			return false, nil
		}

		return false, err
	}

	defer scriptlet.InstancePlacementPendingClear(instProject.Name, inst.Name())

	// Start migrating the instance.
	_ = opts.op.ExtendMetadata(map[string]any{"evacuation_progress": fmt.Sprintf("Migrating %q in project %q to %q", inst.Name(), instProject.Name, targetMemberInfo.Name)})

	// Set origin server (but skip if already set as that suggests more than one server being evacuated).
	if inst.LocalConfig()["volatile.evacuate.origin"] == "" {
		_ = inst.VolatileSet(map[string]string{"volatile.evacuate.origin": opts.srcMemberName})
	}

	start := isRunning || instanceShouldAutoStart(inst)

	// Every migration callback goes through here, so that a start on the target by any of them is reported.
	started := false
	migrate := func(moved instance.Instance, moveAction string, startInstance bool) error {
		ok, err := opts.migrateInstance(ctx, opts.s, moved, sourceMemberInfo, targetMemberInfo, moveAction, startInstance, opts.op)
		started = started || ok

		return err
	}

	// After a failed move, return the instance to move again, or nil with the result once it was deleted, reported or started where the move left it.
	handleFailure := func(moved instance.Instance, failedAction string, moveErr error) (instance.Instance, error) {
		// Another request moved the instance away before this move was admitted.
		if errors.Is(moveErr, errInstanceMoved) {
			l.Info("Instance was moved away during its evacuation")
			return nil, nil
		}

		// A move that kept its copy on the target deleted the source or tried to, so the instance is neither gone nor to be moved again.
		keptCopy := errors.As(moveErr, new(nearLiveKeptCopyError))
		if keptCopy {
			moveErr = fmt.Errorf("Migration to cluster member %q failed: %w", targetMemberInfo.Name, moveErr)
		}

		// The instance may have been deleted, stopped or restarted on its own during the migration.
		current, err := instance.LoadByProjectAndName(opts.s, moved.Project().Name, moved.Name())
		if err != nil {
			if !keptCopy && api.StatusErrorCheck(err, http.StatusNotFound) {
				l.Info("Instance was deleted during its evacuation")
				return nil, nil
			}

			return nil, moveErr
		}

		if failedAction == "migrate" {
			return nil, moveErr
		}

		// A move that failed after handing the instance over to the target only has to start it there.
		if current.Location() == targetMemberInfo.Name {
			l.Warn("Live migration failed after moving the instance to its target, starting it there", logger.Ctx{"err": moveErr})

			startErr := migrate(current, "migrate", start)
			if keptCopy {
				return nil, errors.Join(moveErr, startErr)
			}

			return nil, startErr
		}

		if keptCopy || current.Location() != sourceMemberInfo.Name {
			return nil, moveErr
		}

		return current, moveErr
	}

	err = migrate(inst, action, start)
	if err == nil {
		return started, nil
	}

	current, err := handleFailure(inst, action, err)
	if current == nil {
		return started, err
	}

	running := current.IsRunning()
	if running {
		// A reboot handled by the stop hook interrupts a live migration, retry it once.
		if !current.LastUsedDate().After(inst.LastUsedDate()) {
			return started, err
		}

		l.Warn("Live migration failed on an instance that restarted, retrying", logger.Ctx{"err": err})
	} else {
		action = "migrate"
		l.Warn("Live migration failed on an instance that stopped, migrating it stopped", logger.Ctx{"err": err})
	}

	err = migrate(current, action, running || instanceShouldAutoStart(current))
	if err == nil {
		return started, nil
	}

	_, err = handleFailure(current, action, err)

	return started, err
}

// evacuateShutdown performs an evacuation of the local cluster member as part of the daemon shutdown sequence.
func evacuateShutdown(ctx context.Context, s *state.State, name string) error {
	run := func(op *operations.Operation) error {
		return evacuateClusterMember(ctx, s, op, name, "", evacuateStopInstance, evacuateMigrateInstance(nil))
	}

	op, err := operations.OperationCreate(s, "", operations.OperationClassTask, operationtype.ClusterMemberEvacuate, nil, nil, run, nil, nil, nil)
	if err != nil {
		return fmt.Errorf("Failed creating cluster member evacuate operation: %w", err)
	}

	err = op.Start()
	if err != nil {
		return fmt.Errorf("Failed starting cluster member evacuate operation: %w", err)
	}

	err = op.Wait(ctx)
	if err != nil {
		return fmt.Errorf("Failed to evacuate cluster member: %w", err)
	}

	return nil
}

func restoreClusterMember(d *Daemon, r *http.Request, skipInstances bool) response.Response {
	s := d.State()

	originName, err := pathVar(r, "name")
	if err != nil {
		return response.SmartError(err)
	}

	// Handle instances.
	instances := make([]instance.Instance, 0)
	localInstances := make([]instance.Instance, 0)

	if !skipInstances {
		var dbInstances []dbCluster.Instance
		err = s.DB.Cluster.Transaction(r.Context(), func(ctx context.Context, tx *db.ClusterTx) error {
			dbInstances, err = dbCluster.GetInstances(ctx, tx.Tx())
			if err != nil {
				return fmt.Errorf("Failed to get instances: %w", err)
			}

			return nil
		})
		if err != nil {
			return response.SmartError(err)
		}

		for _, dbInst := range dbInstances {
			inst, err := instance.LoadByProjectAndName(s, dbInst.Project, dbInst.Name)
			if err != nil {
				return response.SmartError(fmt.Errorf("Failed to load instance: %w", err))
			}

			if dbInst.Node == originName {
				localInstances = append(localInstances, inst)
				continue
			}

			// Only consider instances where volatile.evacuate.origin is set to the node which needs to be restored.
			val, ok := inst.LocalConfig()["volatile.evacuate.origin"]
			if !ok || val != originName {
				continue
			}

			instances = append(instances, inst)
		}
	}

	run := func(op *operations.Operation) error {
		// Setup a reverter.
		reverter := revert.New()
		defer reverter.Fail()

		// Set node status to RESTORING.
		err := evacuateClusterSetState(s, originName, db.ClusterMemberStateRestoring)
		if err != nil {
			return err
		}

		// Ensure node is put into its previous state if anything fails.
		reverter.Add(func() {
			_ = evacuateClusterSetState(s, originName, db.ClusterMemberStateEvacuated)
		})

		// Restart the networks.
		err = networkStartup(d.State, d.stateReady.Done())
		if err != nil {
			return err
		}

		// Restart the local instances and migrate back the remote ones.
		restoring := slices.Clone(instances)
		for _, inst := range localInstances {
			// Don't start instances which were stopped by the user or are already running.
			if inst.LocalConfig()["volatile.last_state.power"] == instance.PowerStateRunning && !inst.IsRunning() {
				restoring = append(restoring, inst)
			}
		}

		limit := newInstanceLimiter(max(runtime.NumCPU()/16, 1))

		// Instances that can't be restored get reported at the end, they don't keep the member out of service.
		restoreErr := instancesPerProject(restoring, func(projectInstances []instance.Instance) error {
			return restoreProjectInstances(s, r, op, originName, limit, projectInstances, localInstances)
		})

		// Set node status to CREATED.
		err = evacuateClusterSetState(s, originName, db.ClusterMemberStateCreated)
		if err != nil {
			return err
		}

		reverter.Success()

		s.Events.SendLifecycle(api.ProjectDefaultName, lifecycle.ClusterMemberRestored.Event(originName, op.Requestor(), nil))

		return restoreErr
	}

	op, err := operations.OperationCreate(s, "", operations.OperationClassTask, operationtype.ClusterMemberRestore, nil, nil, run, nil, nil, r)
	if err != nil {
		return response.InternalError(err)
	}

	return operations.OperationResponse(op)
}

// restoreProjectInstances restores the instances of a single project.
func restoreProjectInstances(s *state.State, r *http.Request, op *operations.Operation, originName string, limit *instanceLimiter, instances []instance.Instance, localInstances []instance.Instance) error {
	restore := func(inst instance.Instance) error {
		if slices.Contains(localInstances, inst) {
			return restoreStartInstance(inst, op)
		}

		return restoreClusterMemberFunc(inst, op, originName, r, s)
	}

	// Only the instances getting started follow the boot order.
	var ordered, unordered []instance.Instance
	for _, inst := range instances {
		action := inst.CanMigrate()
		isLive := action == "live-migrate" || action == "refresh-migrate"
		if slices.Contains(localInstances, inst) || (!isLive && inst.LocalConfig()["volatile.last_state.power"] == instance.PowerStateRunning) {
			ordered = append(ordered, inst)
		} else {
			unordered = append(unordered, inst)
		}
	}

	// Instances outside of the order don't wait for it.
	var wg sync.WaitGroup
	var unorderedErr error
	wg.Go(func() {
		unorderedErr = concurrentInstanceActions(limit, unordered, "Failed to restore instances", restore)
	})

	orderedErr := instancesInStartOrder(s.ShutdownCtx, limit, ordered, "Failed to restore instances", func(inst instance.Instance) (bool, error) {
		err := restore(inst)

		return err == nil, err
	})

	wg.Wait()

	return errors.Join(orderedErr, unorderedErr)
}

// restoreStartInstance starts an instance left on the member being restored.
func restoreStartInstance(inst instance.Instance, op *operations.Operation) error {
	_ = op.ExtendMetadata(map[string]any{"evacuation_progress": fmt.Sprintf("Starting %q in project %q", inst.Name(), inst.Project().Name)})

	// The start is a step of the restore, so the stop of a failed start keeps an ephemeral instance.
	release := operationlock.ReserveMigrationStop(inst.Project().Name, inst.Name())
	defer release()

	// If configured for stateful stop, try restoring its state.
	err := inst.Start(inst.CanMigrate() == "stateful-stop")
	if err != nil {
		// The stop of a failed start marks it stopped, so keep it marked running for a retried restore.
		markErr := inst.VolatileSet(map[string]string{"volatile.last_state.power": instance.PowerStateRunning})
		if markErr != nil {
			logger.Warn("Failed to set instance state to RUNNING", logger.Ctx{"project": inst.Project().Name, "instance": inst.Name(), "err": markErr})
		}

		return fmt.Errorf("Failed to start instance %q: %w", inst.Name(), err)
	}

	return nil
}

func restoreClusterMemberFunc(inst instance.Instance, op *operations.Operation, originName string, r *http.Request, s *state.State) error {
	var err error
	var source incus.InstanceServer
	var sourceNode db.NodeInfo

	l := logger.AddContext(logger.Ctx{"project": inst.Project().Name, "instance": inst.Name()})

	// The stored backups stay on the member holding the instance, so refuse its return before stopping it.
	err = checkMoveInstanceBackups(context.Background(), s, inst)
	if err != nil {
		return err
	}

	// Check the action.
	action := inst.CanMigrate()
	live := action == "live-migrate"
	liveOrNearLive := live || action == "refresh-migrate"

	_ = op.ExtendMetadata(map[string]any{"evacuation_progress": fmt.Sprintf("Migrating %q in project %q from %q", inst.Name(), inst.Project().Name, inst.Location())})

	err = s.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		sourceNode, err = tx.GetNodeByName(ctx, inst.Location())
		if err != nil {
			return fmt.Errorf("Failed to get node %q: %w", inst.Location(), err)
		}

		return nil
	})
	if err != nil {
		return fmt.Errorf("Failed to get node: %w", err)
	}

	// The return deletes the dependent volumes on the member holding the instance, so refuse it before stopping anything.
	err = checkRestoreDependentVolumeBackups(s, inst, sourceNode.ID)
	if err != nil {
		return err
	}

	source, err = cluster.Connect(sourceNode.Address, s.Endpoints.NetworkCert(), s.ServerCert(), r, true)
	if err != nil {
		return fmt.Errorf("Failed to connect to source: %w", err)
	}

	// Close the event listener connections once done.
	defer source.Disconnect()

	source = source.UseProject(inst.Project().Name)

	apiInst, _, err := source.GetInstance(inst.Name())
	if err != nil {
		return fmt.Errorf("Failed to get instance %q: %w", inst.Name(), err)
	}

	// Check for broken instances.
	if apiInst.StatusCode == api.Error {
		return fmt.Errorf("Instance %q in project %q is in error state", inst.Name(), inst.Project().Name)
	}

	// Anything other than a Stopped status needs the instance to be cleanly stopped first.
	isRunning := apiInst.StatusCode != api.Stopped

	// Start it after its return if it runs now or was meant to, such as after an evacuation that couldn't start it on its target.
	startInstance := isRunning || apiInst.Config["volatile.last_state.power"] == instance.PowerStateRunning

	if isRunning && !liveOrNearLive {
		_ = op.ExtendMetadata(map[string]any{"evacuation_progress": fmt.Sprintf("Stopping %q in project %q", inst.Name(), inst.Project().Name)})

		timeout := inst.ExpandedConfig()["boot.host_shutdown_timeout"]
		val, err := strconv.Atoi(timeout)
		if err != nil {
			val = instanceShutdownDefaultTimeout
		}

		// The stop is a step of the restore, so it keeps an ephemeral instance.
		err = instanceKeepEphemeral(source, inst.Name(), func() error {
			// Attempt a clean stop.
			stopOp, err := source.UpdateInstanceState(inst.Name(), api.InstanceStatePut{Action: "stop", Force: false, Timeout: val}, "")
			if err != nil {
				return fmt.Errorf("Failed to stop instance %q: %w", inst.Name(), err)
			}

			// Wait for the stop operation to complete or timeout.
			err = stopOp.Wait()
			if err != nil {
				l.Warn("Failed shutting down instance, forcing stop", logger.Ctx{"timeout": time.Duration(val) * time.Second, "err": err})
				instanceForcedStopWarn(s, inst, fmt.Sprintf("Didn't shut down within %s during cluster member restore", time.Duration(val)*time.Second))

				// On failure, attempt a forceful stop.
				stopOp, err = source.UpdateInstanceState(inst.Name(), api.InstanceStatePut{Action: "stop", Force: true}, "")
				if err != nil {
					// If this fails too, fail the whole operation.
					return fmt.Errorf("Failed to stop instance %q: %w", inst.Name(), err)
				}

				// Wait for the forceful stop to complete.
				err = stopOp.Wait()
				if err != nil && !strings.Contains(err.Error(), "The instance is already stopped") {
					return fmt.Errorf("Failed to stop instance %q: %w", inst.Name(), err)
				}
			} else {
				instanceForcedStopResolve(s, inst)
			}

			return nil
		})
		if err != nil {
			return err
		}

		// Keep it marked as running so that a retried restore still starts it if the return fails.
		err = inst.VolatileSet(map[string]string{"volatile.last_state.power": instance.PowerStateRunning})
		if err != nil {
			l.Warn("Failed to set instance state to RUNNING", logger.Ctx{"err": err})
		}
	}

	req := api.InstancePost{
		Name:      inst.Name(),
		Migration: true,
		Live:      live,
		Refresh:   action == "refresh-migrate",
	}

	source = source.UseTarget(originName)

	_, err = source.GetEvents()
	if err != nil {
		return fmt.Errorf("Failed to connect to source events: %w", err)
	}

	migrationOp, err := source.MigrateInstance(inst.Name(), req)
	if err != nil {
		return fmt.Errorf("Migration API failure: %w", err)
	}

	_, err = migrationOp.AddHandler(evacuationProgressHandler(op, fmt.Sprintf("Migrating %q in project %q from %q", inst.Name(), inst.Project().Name, inst.Location())))
	if err != nil {
		return fmt.Errorf("Failed to setup migration progress handler: %w", err)
	}

	err = migrationOp.Wait()
	if err != nil {
		return fmt.Errorf("Failed to wait for migration to finish: %w", err)
	}

	// Reload the instance after migration.
	inst, err = instance.LoadByProjectAndName(s, inst.Project().Name, inst.Name())
	if err != nil {
		return fmt.Errorf("Failed to load instance: %w", err)
	}

	config := inst.LocalConfig()
	delete(config, "volatile.evacuate.origin")

	args := db.InstanceArgs{
		Architecture: inst.Architecture(),
		Config:       config,
		Description:  inst.Description(),
		Devices:      inst.LocalDevices(),
		Ephemeral:    inst.IsEphemeral(),
		Profiles:     inst.Profiles(),
		Project:      inst.Project().Name,
		ExpiryDate:   inst.ExpiryDate(),
	}

	err = inst.Update(args, false)
	if err != nil {
		return fmt.Errorf("Failed to update instance %q: %w", inst.Name(), err)
	}

	// A running instance moved live or near-live is already running here.
	if !startInstance || (isRunning && liveOrNearLive) {
		return nil
	}

	_ = op.ExtendMetadata(map[string]any{"evacuation_progress": fmt.Sprintf("Starting %q in project %q", inst.Name(), inst.Project().Name)})

	// The start is a step of the restore, so the stop of a failed start keeps an ephemeral instance.
	release := operationlock.ReserveMigrationStop(inst.Project().Name, inst.Name())
	defer release()

	err = inst.Start(false)
	if err != nil {
		// The stop of a failed start marks it stopped, so keep it marked running for a retried restore.
		markErr := inst.VolatileSet(map[string]string{"volatile.last_state.power": instance.PowerStateRunning})
		if markErr != nil {
			l.Warn("Failed to set instance state to RUNNING", logger.Ctx{"err": markErr})
		}

		return fmt.Errorf("Failed to start instance %q: %w", inst.Name(), err)
	}

	return nil
}

// checkRestoreDependentVolumeBackups refuses to return an instance whose move would delete the stored backups of its dependent volumes on the member holding it.
func checkRestoreDependentVolumeBackups(s *state.State, inst instance.Instance, memberID int64) error {
	volumes, err := moveDependentVolumes(s, inst, nil, "")
	if err != nil {
		return fmt.Errorf("Can't restore instance %q in project %q: %w", inst.Name(), inst.Project().Name, err)
	}

	if len(volumes) == 0 {
		return nil
	}

	var found []string
	err = s.DB.Cluster.Transaction(context.TODO(), func(ctx context.Context, tx *db.ClusterTx) error {
		found = []string{}

		// Look the volumes up on the member holding the instance, not on this one.
		tx.NodeID(memberID)

		for _, vol := range volumes {
			backups, err := memberDependentVolumeBackupNames(ctx, tx, vol)
			if err != nil {
				return fmt.Errorf("Can't move instance %q: failed listing the stored backups of its dependent volume %q on pool %q: %w", inst.Name(), vol.name, vol.pool.Name(), err)
			}

			if len(backups) > 0 {
				found = append(found, fmt.Sprintf("%s/%s: %s", vol.pool.Name(), vol.name, strings.Join(backups, ", ")))
			}
		}

		return nil
	})
	if err == nil && len(found) > 0 {
		err = fmt.Errorf("Can't move instance %q: the move deletes its dependent volumes from the source, which would delete their stored backups (%s). Download the backups you want to keep, then delete them from the volumes and try again", inst.Name(), strings.Join(found, "; "))
	}

	if err != nil {
		return fmt.Errorf("Can't restore instance %q in project %q: %w", inst.Name(), inst.Project().Name, err)
	}

	return nil
}

// memberDependentVolumeBackupNames returns the names of the stored backups of the volume on the transaction's member.
func memberDependentVolumeBackupNames(ctx context.Context, tx *db.ClusterTx, vol moveDependentVolume) ([]string, error) {
	poolID, err := tx.GetStoragePoolID(ctx, vol.pool.Name())
	if err != nil {
		return nil, err
	}

	// The volume has to exist there, as the move's own check on that member requires.
	_, err = tx.GetStoragePoolVolume(ctx, poolID, vol.project, db.StoragePoolVolumeTypeCustom, vol.name, true)
	if err != nil {
		return nil, err
	}

	// The listing only has the backups of the volume on the transaction's member.
	backups, err := tx.GetStoragePoolVolumeBackups(ctx, vol.project, vol.name, poolID)
	if err != nil {
		return nil, err
	}

	names := make([]string, 0, len(backups))
	for _, backup := range backups {
		_, backupName, _ := strings.Cut(backup.Name, "/")
		names = append(names, backupName)
	}

	return names, nil
}

// evacuatePlacementMu serializes target selection so each placement sees the moves already decided.
var evacuatePlacementMu sync.Mutex

func evacuateClusterSelectTarget(ctx context.Context, s *state.State, inst instance.Instance) (*db.NodeInfo, *db.NodeInfo, error) {
	var sourceMemberInfo *db.NodeInfo
	var targetMemberInfo *db.NodeInfo

	evacuatePlacementMu.Lock()
	defer evacuatePlacementMu.Unlock()

	// Get candidate cluster members to move instances to.
	var candidateMembers []db.NodeInfo
	err := s.DB.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
		// Get the source member info.
		srcMember, err := tx.GetNodeByName(ctx, inst.Location())
		if err != nil {
			return fmt.Errorf("Failed loading location details %q for instance %q in project %q: %w", inst.Location(), inst.Name(), inst.Project().Name, err)
		}

		sourceMemberInfo = &srcMember

		allMembers, err := tx.GetNodes(ctx)
		if err != nil {
			return fmt.Errorf("Failed getting cluster members: %w", err)
		}

		// Filter candidates by the instance's cluster group and offline servers.
		group := inst.LocalConfig()["volatile.cluster.group"]
		instProject := inst.Project()
		clusterGroupsAllowed := project.GetRestrictedClusterGroups(&instProject)
		candidateMembers, err = tx.GetCandidateMembers(ctx, allMembers, []int{inst.Architecture()}, group, clusterGroupsAllowed, s.GlobalConfig.OfflineThreshold())
		if err != nil {
			return err
		}

		return nil
	})
	if err != nil {
		return nil, nil, err
	}

	// Nothing for the scriptlet to choose from, so stop the instance in place.
	if len(candidateMembers) == 0 {
		return nil, nil, api.StatusErrorf(http.StatusNotFound, "Couldn't find a cluster member for instance %q in project %q", inst.Name(), inst.Project().Name)
	}

	// Run instance placement scriptlet if enabled.
	if s.GlobalConfig.InstancesPlacementScriptlet() != "" {
		leaderAddress, err := s.Cluster.LeaderAddress()
		if err != nil {
			return nil, nil, err
		}

		// Copy request so we don't modify it when expanding the config.
		reqExpanded := apiScriptlet.InstancePlacement{
			InstancesPost: api.InstancesPost{
				Name: inst.Name(),
				Type: api.InstanceType(inst.Type().String()),
				InstancePut: api.InstancePut{
					Config:  inst.ExpandedConfig(),
					Devices: inst.ExpandedDevices().CloneNative(),
				},
			},
			Project: inst.Project().Name,
			Reason:  apiScriptlet.InstancePlacementReasonEvacuation,
		}

		reqExpanded.Architecture, err = osarch.ArchitectureName(inst.Architecture())
		if err != nil {
			return nil, nil, fmt.Errorf("Failed getting architecture for instance %q in project %q: %w", inst.Name(), inst.Project().Name, err)
		}

		for _, p := range inst.Profiles() {
			reqExpanded.Profiles = append(reqExpanded.Profiles, p.Name)
		}

		ctx, cancel := context.WithTimeout(ctx, time.Second*10)
		targetMemberInfo, err = scriptlet.InstancePlacementRun(ctx, logger.Log, s, &reqExpanded, candidateMembers, leaderAddress)
		if err != nil {
			cancel()
			return nil, nil, fmt.Errorf("Failed instance placement scriptlet for instance %q in project %q: %w", inst.Name(), inst.Project().Name, err)
		}

		cancel()
	}

	// If target member not specified yet, then find the least loaded cluster member which
	// supports the instance's architecture.
	if targetMemberInfo == nil {
		targetMemberInfo = &candidateMembers[0]
	}

	// Let later placements account for this move until it completes.
	scriptlet.InstancePlacementPendingSet(inst.Project().Name, inst.Name(), sourceMemberInfo.Name, targetMemberInfo.Name)

	return sourceMemberInfo, targetMemberInfo, nil
}

// memberNeedsHealing returns whether the member is offline for longer than the healing threshold and also fails a ping.
func memberNeedsHealing(member db.NodeInfo, healingThreshold time.Duration) bool {
	// Ignore members which have been evacuated, and those which haven't exceeded the healing offline trigger threshold.
	if member.State == db.ClusterMemberStateEvacuated || !member.IsOffline(healingThreshold) {
		return false
	}

	// As an extra safety net, make sure the dead system doesn't still respond on the network.
	hostAddress, _, err := net.SplitHostPort(member.Address)
	if err == nil {
		_, err := subprocess.RunCommand("ping", "-w1", "-c1", "-n", "-q", hostAddress)
		if err == nil {
			// Server isn't fully dead, not risking auto-healing.
			return false
		}
	}

	return true
}

// findMembersToHeal returns the members offline for longer than the healing threshold which also fail a ping.
func findMembersToHeal(ctx context.Context, s *state.State, healingThreshold time.Duration) ([]db.NodeInfo, error) {
	var members []db.NodeInfo
	err := s.DB.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
		var err error
		members, err = tx.GetNodes(ctx)
		if err != nil {
			return fmt.Errorf("Failed getting cluster members: %w", err)
		}

		return nil
	})
	if err != nil {
		return nil, err
	}

	var offlineMembers []db.NodeInfo
	for _, member := range members {
		if memberNeedsHealing(member, healingThreshold) {
			offlineMembers = append(offlineMembers, member)
		}
	}

	return offlineMembers, nil
}

func autoHealClusterTask(d *Daemon) (task.Func, task.Schedule) {
	f := func(ctx context.Context) {
		s := d.State()
		healingThreshold := s.GlobalConfig.ClusterHealingThreshold()
		if healingThreshold == 0 {
			return // Skip healing if it's disabled.
		}

		leader, err := s.Cluster.LeaderAddress()
		if err != nil {
			if errors.Is(err, membership.ErrNodeIsNotClustered) {
				return // Skip healing if not clustered.
			}

			logger.Error("Failed to get leader cluster member address", logger.Ctx{"err": err})
			return
		}

		if s.LocalConfig.ClusterAddress() != leader {
			return // Skip healing if not cluster leader.
		}

		offlineMembers, err := findMembersToHeal(ctx, s, healingThreshold)
		if err != nil {
			logger.Error("Failed healing cluster instances", logger.Ctx{"err": err})
			return
		}

		if len(offlineMembers) == 0 {
			return // Skip healing if there are no cluster members to evacuate.
		}

		// Announce the offline members so external tooling can power them off before the evacuation.
		healingDelay := s.GlobalConfig.ClusterHealingDelay()
		for _, member := range offlineMembers {
			logger.Warn("Cluster member detected as offline, scheduling healing", logger.Ctx{"server": member.Name, "delay": healingDelay})
			s.Events.SendLifecycle(api.ProjectDefaultName, lifecycle.ClusterMemberOffline.Event(member.Name, nil, map[string]any{"healing_delay": int64(healingDelay.Seconds())}))
		}

		if healingDelay > 0 {
			select {
			case <-ctx.Done():
				return
			case <-time.After(healingDelay):
			}

			// Only heal the members which are still offline after the delay.
			stillOffline, err := findMembersToHeal(ctx, s, healingThreshold)
			if err != nil {
				logger.Error("Failed healing cluster instances", logger.Ctx{"err": err})
				return
			}

			offlineMembers = slices.DeleteFunc(offlineMembers, func(member db.NodeInfo) bool {
				return !slices.ContainsFunc(stillOffline, func(m db.NodeInfo) bool { return m.Name == member.Name })
			})

			if len(offlineMembers) == 0 {
				return
			}
		}

		opRun := func(op *operations.Operation) error {
			var firstErr error

			for _, member := range offlineMembers {
				err := healClusterMember(d, op, member.Name, healingThreshold)
				if err != nil {
					// The error comes back from the target member over the API, so errors.Is can't match it.
					if strings.Contains(err.Error(), errInstanceStorageInUse.Error()) {
						continue
					}

					// Go on with the other members, so one failing member can't keep them unhealed.
					logger.Error("Failed healing cluster instances", logger.Ctx{"server": member.Name, "err": err})
					if firstErr == nil {
						firstErr = err
					}
				}
			}

			return firstErr
		}

		op, err := operations.OperationCreate(s, "", operations.OperationClassTask, operationtype.ClusterHeal, nil, nil, opRun, nil, nil, nil)
		if err != nil {
			logger.Error("Failed creating cluster instances heal operation", logger.Ctx{"err": err})
			return
		}

		err = op.Start()
		if err != nil {
			logger.Error("Failed starting cluster instances heal operation", logger.Ctx{"err": err})
			return
		}

		err = op.Wait(ctx)
		if err != nil {
			logger.Error("Failed healing cluster instances", logger.Ctx{"err": err})
			return
		}
	}

	return f, task.Every(time.Minute)
}

// healStartInstance starts a healed instance on its target, retrying every interval for up to five minutes.
func healStartInstance(ctx context.Context, dest incus.InstanceServer, name string, interval time.Duration) error {
	startCtx, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()

	// retry waits for the next attempt, returning false once the time is up.
	retry := func(err error) bool {
		logger.Warn("Failed starting healed instance, retrying", logger.Ctx{"instance": name, "err": err})

		select {
		case <-startCtx.Done():
			return false
		case <-time.After(interval):
			return true
		}
	}

	// Keep an ephemeral instance through every failed start, retrying the flag change as it needs the storage too.
	for {
		entered := false
		err := instanceKeepEphemeral(dest, name, func() error {
			entered = true

			for {
				startOp, err := dest.UpdateInstanceState(name, api.InstanceStatePut{Action: "start"}, "")
				if err == nil {
					err = startOp.Wait()
				}

				if err == nil || !retry(err) {
					return err
				}
			}
		})
		if err == nil || entered || !retry(err) {
			return err
		}
	}
}

func healClusterMember(d *Daemon, op *operations.Operation, name string, healingThreshold time.Duration) error {
	s := d.State()

	// needsHealing re-reads the member, as it may have come back since the healing run started.
	needsHealing := func() (bool, error) {
		var member db.NodeInfo
		err := s.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
			var err error
			member, err = tx.GetNodeByName(ctx, name)

			return err
		})
		if err != nil {
			return false, fmt.Errorf("Failed checking cluster member %q: %w", name, err)
		}

		return memberNeedsHealing(member, healingThreshold), nil
	}

	heal, err := needsHealing()
	if err != nil {
		logger.Error("Failed to heal cluster member", logger.Ctx{"server": name, "err": err})
		return err
	}

	if !heal {
		logger.Info("Skipping cluster healing", logger.Ctx{"server": name})
		return nil
	}

	logger.Info("Starting cluster healing", logger.Ctx{"server": name})
	defer logger.Info("Completed cluster healing", logger.Ctx{"server": name})

	migrateFunc := func(ctx context.Context, s *state.State, inst instance.Instance, sourceMemberInfo *db.NodeInfo, targetMemberInfo *db.NodeInfo, action string, startInstance bool, op *operations.Operation) (bool, error) {
		// This returns an error if the instance's storage pool is local.
		// Since we only care about remote backed instances, this can be ignored and return nil instead.
		poolName, err := inst.StoragePool()
		if err != nil {
			if api.StatusErrorCheck(err, http.StatusNotFound) {
				return false, nil // We only care about remote backed instances.
			}

			return false, err
		}

		pool, err := storagePools.LoadByName(s, poolName)
		if err != nil {
			return false, err
		}

		// Ignore anything using a local storage pool.
		if !pool.Driver().Info().Remote {
			return false, nil
		}

		// Migrate the instance.
		req := api.InstancePost{
			Migration: true,
		}

		dest, err := cluster.Connect(targetMemberInfo.Address, s.Endpoints.NetworkCert(), s.ServerCert(), nil, true)
		if err != nil {
			return false, err
		}

		dest = dest.UseProject(inst.Project().Name)
		dest = dest.UseTarget(targetMemberInfo.Name)

		migrateOp, err := dest.MigrateInstance(inst.Name(), req)
		if err != nil {
			return false, err
		}

		err = migrateOp.Wait()
		if err != nil {
			return false, err
		}

		if !startInstance {
			return false, nil
		}

		// Start it back up on target, retrying while the dead member's storage locks expire.
		err = healStartInstance(ctx, dest, inst.Name(), 10*time.Second)

		return err == nil, err
	}

	// The member may have died in the middle of its own evacuation or restore.
	err = evacuateReconcileState(s, name)
	if err != nil {
		logger.Error("Failed to heal cluster member", logger.Ctx{"server": name, "err": err})
		return err
	}

	// Attempt up to 5 evacuations.
	for attempt := range 5 {
		if attempt > 0 {
			// Stop retrying once the member no longer needs healing, still reporting the failed attempt.
			retry, checkErr := needsHealing()
			if checkErr != nil {
				err = checkErr
				break
			}

			if !retry {
				logger.Info("Skipping cluster healing", logger.Ctx{"server": name})
				break
			}
		}

		err = evacuateClusterMember(context.Background(), s, op, name, "heal", nil, migrateFunc)
		if err == nil {
			s.Events.SendLifecycle(api.ProjectDefaultName, lifecycle.ClusterMemberHealed.Event(name, op.Requestor(), nil))

			return nil
		}

		// Retry on a later healing run once the member's storage locks are released.
		// The error comes back from the target member over the API, so errors.Is can't match it.
		if strings.Contains(err.Error(), errInstanceStorageInUse.Error()) {
			logger.Warn("Some instances couldn't be healed as their storage is still in use, retrying on the next run", logger.Ctx{"server": name, "err": err})
			return err
		}
	}

	logger.Error("Failed to heal cluster member", logger.Ctx{"server": name, "err": err})
	return err
}
