package operationlock

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/project"
	"github.com/lxc/incus/v7/shared/logger"
)

// Action indicates the operation action type.
type Action string

// ActionCreate for creating an instance.
const ActionCreate Action = "create"

// ActionStart for starting an instance.
const ActionStart Action = "start"

// ActionStop for stopping an instance.
const ActionStop Action = "stop"

// ActionRestart for restarting an instance.
const ActionRestart Action = "restart"

// ActionRestore for restoring an instance.
const ActionRestore Action = "restore"

// ActionRestoreSource for the snapshot an instance is being restored from; updates of the snapshot don't inherit it.
const ActionRestoreSource Action = "restore_source"

// ActionUpdate for updating an instance.
const ActionUpdate Action = "update"

// ActionDelete for deleting an instance.
const ActionDelete Action = "delete"

// ActionMigrate for migrating an instance.
const ActionMigrate Action = "migrate"

// ActionRecoverMigration for merging back the temporary snapshots of a live migration that incusd's restart abandoned.
const ActionRecoverMigration Action = "recover_migration"

// ActionConsoleRetrieve for retrieving and saving a VM's console history.
const ActionConsoleRetrieve Action = "console_retrieve"

// ActionMove for moving an instance to another storage pool or project through a copy on the same member.
const ActionMove Action = "move"

// ActionRename for renaming an instance.
const ActionRename Action = "rename"

// ErrNonReusuableSucceeded is returned when no operation is created due to having to wait for a matching
// non-reusuable operation that has now completed successfully.
var ErrNonReusuableSucceeded = errors.New("A matching non-reusable operation has now succeeded")

// ErrSnapshotsLocked is returned when a snapshot reservation conflicts with an operation in progress.
var ErrSnapshotsLocked = errors.New("Instance snapshots can't be changed")

// ErrBackupsLocked is returned when a backup reservation conflicts with an operation in progress.
var ErrBackupsLocked = errors.New("Instance backups can't be created")

// ErrRestoresLocked is returned when a restore reservation conflicts with an operation in progress.
var ErrRestoresLocked = errors.New("Instance snapshots can't be restored")

// ErrRefreshesLocked is returned when a refresh reservation conflicts with an operation in progress.
var ErrRefreshesLocked = errors.New("Instance can't be refreshed")

// ErrCopiesLocked is returned when a copy reservation conflicts with an operation in progress.
var ErrCopiesLocked = errors.New("Instance can't be copied")

var (
	instanceOperationsLock sync.Mutex
	instanceOperations     = make(map[string]*InstanceOperation)

	// snapshotChanges counts the snapshot changes in progress per instance, using the keys of instanceOperations.
	snapshotChanges = make(map[string]int)

	// snapshotDeletions counts the API snapshot deletions in progress per instance, using the keys of instanceOperations.
	snapshotDeletions = make(map[string]int)

	// backupCreations counts backup creations in progress per instance, using the keys of instanceOperations.
	backupCreations = make(map[string]int)

	// snapshotRestores counts the snapshot restores in progress per instance, using the keys of instanceOperations.
	snapshotRestores = make(map[string]int)

	// instanceRefreshes counts the refreshes of existing instances in progress per instance, using the keys of instanceOperations.
	instanceRefreshes = make(map[string]int)

	// migrationStops counts the moves, migrations and evacuations whose stops must keep the instance, using the keys of instanceOperations.
	migrationStops = make(map[string]int)

	// crossMemberMoves marks the instances being moved to another cluster member, with the operation that may still create their snapshots (or nil), using the keys of instanceOperations.
	crossMemberMoves = make(map[string]*operations.Operation)

	// liveMigrations marks the running instances being live-migrated to another server, using the keys of instanceOperations.
	liveMigrations = make(map[string]bool)

	// snapshotPrunes counts the expired snapshot deletions in progress per instance, using the keys of instanceOperations.
	snapshotPrunes = make(map[string]int)

	// copySources counts the copies, moves and refreshes reading the instance, using the keys of instanceOperations.
	copySources = make(map[string]int)
)

// InstanceOperation operation locking.
type InstanceOperation struct {
	action            Action
	chanDone          chan struct{}
	err               error
	projectName       string
	instanceName      string
	reusable          bool
	instanceInitiated bool
	op                *operations.Operation
	processEnded      atomic.Bool
}

// Create creates a new operation lock for an Instance if one does not already exist and returns it.
// The lock will be released after TimeoutDefault or when Done() is called, which ever occurs first.
// If createReusuable is set as true then future lock attempts can specify the reuseExisting argument as true
// which will then trigger a reset of the timeout to TimeoutDefault on the existing lock and return it.
func Create(projectName string, instanceName string, apiOp *operations.Operation, action Action, createReusuable bool, reuseExisting bool) (*InstanceOperation, error) {
	if projectName == "" || instanceName == "" {
		return nil, errors.New("Invalid project or instance name")
	}

	instanceOperationsLock.Lock()
	defer instanceOperationsLock.Unlock()

	return createLocked(projectName, instanceName, apiOp, action, createReusuable, reuseExisting)
}

// CreateMove creates a move lock unless snapshots are changing or backups are being created.
func CreateMove(projectName string, instanceName string, apiOp *operations.Operation) (*InstanceOperation, error) {
	if projectName == "" || instanceName == "" {
		return nil, errors.New("Invalid project or instance name")
	}

	instanceOperationsLock.Lock()
	defer instanceOperationsLock.Unlock()

	opKey := project.Instance(projectName, instanceName)

	if snapshotChanges[opKey] > 0 || snapshotDeletions[opKey] > 0 {
		return nil, errors.New("Instance is busy changing its snapshots")
	}

	if backupCreations[opKey] > 0 {
		return nil, errors.New("Instance is busy creating backups")
	}

	return createLocked(projectName, instanceName, apiOp, ActionMove, false, false)
}

// ReserveCrossMemberMove reserves an instance for its move to another cluster member and returns the release; refused while the instance is busy.
func ReserveCrossMemberMove(projectName string, instanceName string) (func(), error) {
	return reserveMigration(projectName, instanceName, true, nil)
}

// ReserveCrossMemberMoveForOperation reserves an instance for its move to another cluster member, whose snapshots apiOp may still create, and returns the release.
func ReserveCrossMemberMoveForOperation(projectName string, instanceName string, apiOp *operations.Operation) (func(), error) {
	return reserveMigration(projectName, instanceName, true, apiOp)
}

// ReserveLiveMigration reserves a running instance for its live migration to another server and returns the release; refused while the instance is busy.
func ReserveLiveMigration(projectName string, instanceName string) (func(), error) {
	return reserveMigration(projectName, instanceName, false, nil)
}

// reserveMigration reserves an instance for a move to another cluster member or a live migration and returns the release; refused while the instance is busy.
func reserveMigration(projectName string, instanceName string, crossMember bool, snapshotOp *operations.Operation) (func(), error) {
	if projectName == "" || instanceName == "" {
		return nil, errors.New("Invalid project or instance name")
	}

	instanceOperationsLock.Lock()
	defer instanceOperationsLock.Unlock()

	opKey := project.Instance(projectName, instanceName)

	_, moving := crossMemberMoves[opKey]
	if moving {
		return nil, errors.New("Instance is already being moved to another cluster member")
	}

	if liveMigrations[opKey] {
		return nil, errors.New("Instance is already undergoing live migration")
	}

	if snapshotChanges[opKey] > 0 || snapshotDeletions[opKey] > 0 || snapshotPrunes[opKey] > 0 {
		return nil, errors.New("Instance is busy changing its snapshots")
	}

	if backupCreations[opKey] > 0 {
		return nil, errors.New("Instance is busy creating backups")
	}

	op := instanceOperations[opKey]
	if op != nil {
		return nil, fmt.Errorf("Instance is busy running a %q operation", op.action)
	}

	if crossMember {
		crossMemberMoves[opKey] = snapshotOp
	} else {
		liveMigrations[opKey] = true
	}

	release := sync.OnceFunc(func() {
		instanceOperationsLock.Lock()
		defer instanceOperationsLock.Unlock()

		if crossMember {
			delete(crossMemberMoves, opKey)
		} else {
			delete(liveMigrations, opKey)
		}
	})

	return release, nil
}

// ReserveSnapshotChange registers a snapshot change of the instance and returns its release; refused during a move, live migration or delete.
func ReserveSnapshotChange(projectName string, instanceName string) (func(), error) {
	return reserveChange(snapshotChanges, ErrSnapshotsLocked, projectName, instanceName, true, nil)
}

// ReserveSnapshotCreation registers a snapshot creation by apiOp like ReserveSnapshotChange, also refused during a refresh and allowed for the operation moving the instance to another member.
func ReserveSnapshotCreation(projectName string, instanceName string, apiOp *operations.Operation) (func(), error) {
	return reserveChange(snapshotChanges, ErrSnapshotsLocked, projectName, instanceName, true, apiOp,
		changeConflict{instanceRefreshes, "being refreshed"})
}

// ReserveSnapshotDeletion registers an API snapshot deletion or rename and returns its release; refused during a refresh, backup, copy, move, live migration or delete.
func ReserveSnapshotDeletion(projectName string, instanceName string) (func(), error) {
	return reserveChange(snapshotDeletions, ErrSnapshotsLocked, projectName, instanceName, true, nil,
		changeConflict{instanceRefreshes, "being refreshed"},
		changeConflict{backupCreations, "busy creating backups"},
		changeConflict{copySources, "being copied"})
}

// ReserveSnapshotPrune registers the deletion of an expired snapshot of the instance and returns its release; refused during a refresh, a move to another member, a live migration, a snapshot restore, or while backups or copies of the instance are created.
func ReserveSnapshotPrune(projectName string, instanceName string) (func(), error) {
	return reserveChange(snapshotPrunes, ErrSnapshotsLocked, projectName, instanceName, false, nil,
		changeConflict{instanceRefreshes, "being refreshed"},
		changeConflict{backupCreations, "busy creating backups"},
		changeConflict{copySources, "being copied"},
		changeConflict{snapshotRestores, "being restored from a snapshot"})
}

// ReserveBackupCreation registers a backup creation and returns its release; refused during a snapshot deletion or restore, refresh, move, live migration or delete.
func ReserveBackupCreation(projectName string, instanceName string) (func(), error) {
	return reserveChange(backupCreations, ErrBackupsLocked, projectName, instanceName, true, nil,
		changeConflict{snapshotDeletions, "busy deleting snapshots"},
		changeConflict{snapshotPrunes, "busy deleting snapshots"},
		changeConflict{snapshotRestores, "being restored from a snapshot"},
		changeConflict{instanceRefreshes, "being refreshed"})
}

// ReserveRefresh registers a refresh of the existing instance and returns its release; refused while the instance's snapshots are changed, deleted or restored, while backups or copies of it are created, or during a move to another member or a live migration.
func ReserveRefresh(projectName string, instanceName string) (func(), error) {
	return reserveChange(instanceRefreshes, ErrRefreshesLocked, projectName, instanceName, false, nil,
		changeConflict{snapshotChanges, "busy changing its snapshots"},
		changeConflict{snapshotDeletions, "busy deleting or renaming snapshots"},
		changeConflict{snapshotPrunes, "busy deleting snapshots"},
		changeConflict{snapshotRestores, "being restored from a snapshot"},
		changeConflict{backupCreations, "busy creating backups"},
		changeConflict{copySources, "being copied"})
}

// ReserveSnapshotRestore registers a snapshot restore of the instance and returns its release; refused during a refresh, while backups or copies of the instance are created, or during a move to another member or a live migration.
func ReserveSnapshotRestore(projectName string, instanceName string) (func(), error) {
	return reserveChange(snapshotRestores, ErrRestoresLocked, projectName, instanceName, false, nil,
		changeConflict{instanceRefreshes, "being refreshed"},
		changeConflict{backupCreations, "busy creating backups"},
		changeConflict{copySources, "being copied"})
}

// ReserveCopySource registers a copy, move or refresh that reads the instance and returns its release; refused while the instance's snapshots are deleted or restored, or while it is refreshed.
// Moves, migrations and deletions of the instance are not checked: they keep its snapshots unchanged themselves, and their own transfer takes this reservation.
func ReserveCopySource(projectName string, instanceName string) (func(), error) {
	if projectName == "" || instanceName == "" {
		return nil, errors.New("Invalid project or instance name")
	}

	instanceOperationsLock.Lock()
	defer instanceOperationsLock.Unlock()

	opKey := project.Instance(projectName, instanceName)

	for _, conflict := range []changeConflict{
		{snapshotDeletions, "busy deleting snapshots"},
		{snapshotPrunes, "busy deleting snapshots"},
		{snapshotRestores, "being restored from a snapshot"},
		{instanceRefreshes, "being refreshed"},
	} {
		if conflict.counts[opKey] > 0 {
			return nil, fmt.Errorf("%w while the instance is %s", ErrCopiesLocked, conflict.reason)
		}
	}

	copySources[opKey]++

	return sync.OnceFunc(func() {
		instanceOperationsLock.Lock()
		defer instanceOperationsLock.Unlock()

		copySources[opKey]--
		if copySources[opKey] <= 0 {
			delete(copySources, opKey)
		}
	}), nil
}

// changeConflict is a kind of change that refuses a reservation while it's in progress, with the reason to report.
type changeConflict struct {
	counts map[string]int
	reason string
}

// reserveChange registers a change of the instance in counts and returns its release; refused with lockedErr during a move to another member not owned by snapshotOp, a live migration, a move or delete when checkParentOperation is set, or while any of conflicts counts a change, with that conflict's reason.
func reserveChange(counts map[string]int, lockedErr error, projectName string, instanceName string, checkParentOperation bool, snapshotOp *operations.Operation, conflicts ...changeConflict) (func(), error) {
	if projectName == "" || instanceName == "" {
		return nil, errors.New("Invalid project or instance name")
	}

	instanceOperationsLock.Lock()
	defer instanceOperationsLock.Unlock()

	opKey := project.Instance(projectName, instanceName)

	owner, moving := crossMemberMoves[opKey]
	if moving && (snapshotOp == nil || snapshotOp != owner) {
		return nil, fmt.Errorf("%w while the instance is being moved to another cluster member", lockedErr)
	}

	if liveMigrations[opKey] {
		return nil, fmt.Errorf("%w while the instance is undergoing live migration", lockedErr)
	}

	op := instanceOperations[opKey]
	if checkParentOperation && op != nil && op.ActionMatch(ActionMove, ActionDelete) {
		return nil, fmt.Errorf("%w while the instance is busy running a %q operation", lockedErr, op.action)
	}

	for _, conflict := range conflicts {
		if conflict.counts[opKey] > 0 {
			return nil, fmt.Errorf("%w while the instance is %s", lockedErr, conflict.reason)
		}
	}

	counts[opKey]++

	release := sync.OnceFunc(func() {
		instanceOperationsLock.Lock()
		defer instanceOperationsLock.Unlock()

		counts[opKey]--
		if counts[opKey] <= 0 {
			delete(counts, opKey)
		}
	})

	return release, nil
}

// ReserveMigrationStop marks stops of the instance as steps of a move, migration or evacuation until the returned release is called.
func ReserveMigrationStop(projectName string, instanceName string) func() {
	instanceOperationsLock.Lock()
	defer instanceOperationsLock.Unlock()

	opKey := project.Instance(projectName, instanceName)
	migrationStops[opKey]++

	return sync.OnceFunc(func() {
		instanceOperationsLock.Lock()
		defer instanceOperationsLock.Unlock()

		migrationStops[opKey]--
		if migrationStops[opKey] <= 0 {
			delete(migrationStops, opKey)
		}
	})
}

// IsMigrationStop returns whether a stop of the instance is currently a step of a move, migration or evacuation.
func IsMigrationStop(projectName string, instanceName string) bool {
	instanceOperationsLock.Lock()
	defer instanceOperationsLock.Unlock()

	return migrationStops[project.Instance(projectName, instanceName)] > 0
}

// createLocked creates a new operation lock as described for Create; instanceOperationsLock must be held.
func createLocked(projectName string, instanceName string, apiOp *operations.Operation, action Action, createReusuable bool, reuseExisting bool) (*InstanceOperation, error) {
	opKey := project.Instance(projectName, instanceName)

	op := instanceOperations[opKey]
	if op != nil {
		if op.reusable && reuseExisting {
			logger.Debug("Instance operation lock reused", logger.Ctx{"project": op.projectName, "instance": op.instanceName, "action": op.action, "reusable": op.reusable})

			return op, nil
		}

		return nil, fmt.Errorf("Instance is busy running a %q operation", op.action)
	}

	op = &InstanceOperation{}
	op.projectName = projectName
	op.instanceName = instanceName
	op.action = action
	op.reusable = createReusuable
	op.chanDone = make(chan struct{})
	op.op = apiOp

	instanceOperations[opKey] = op
	logger.Debug("Instance operation lock created", logger.Ctx{"project": op.projectName, "instance": op.instanceName, "action": op.action, "reusable": op.reusable})

	return op, nil
}

// CreateWaitGet is a weird function which does what we happen to want most of the time.
//
// If the instance has an operation of the same type and it's not reusable
// or the caller doesn't want to reuse it, the function will wait and
// indicate that it did so.
//
// If the instance has an existing operation of one of the inheritableActions types, then the operation is returned
// to the user. This allows an operation started in one function/routine to be inherited by another.
//
// If the instance doesn't have an ongoing operation, has an operation of a different type that is not in the
// inheritableActions list or has the right type and is being reused, then this behaves as a Create call.
//
// Returns ErrWaitedForMatching if it waited for a matching operation to finish and it's finished successfully and
// so didn't return create a new operation.
func CreateWaitGet(projectName string, instanceName string, apiOp *operations.Operation, action Action, inheritableActions []Action, createReusuable bool, reuseExisting bool) (*InstanceOperation, error) {
	return createWaitGet(projectName, instanceName, apiOp, action, inheritableActions, false, createReusuable, reuseExisting)
}

// CreateWaitGetOwn is CreateWaitGet but only inherits an operation created for the same API operation.
func CreateWaitGetOwn(projectName string, instanceName string, apiOp *operations.Operation, action Action, inheritableActions []Action, createReusuable bool, reuseExisting bool) (*InstanceOperation, error) {
	return createWaitGet(projectName, instanceName, apiOp, action, inheritableActions, true, createReusuable, reuseExisting)
}

// createWaitGet is the implementation of CreateWaitGet and CreateWaitGetOwn.
func createWaitGet(projectName string, instanceName string, apiOp *operations.Operation, action Action, inheritableActions []Action, inheritOwnOnly bool, createReusuable bool, reuseExisting bool) (*InstanceOperation, error) {
	op := Get(projectName, instanceName)

	// No existing operation, call create.
	if op == nil {
		op, err := Create(projectName, instanceName, apiOp, action, createReusuable, reuseExisting)
		return op, err
	}

	// Operation action matches but is not reusable or we have been asked not to reuse,
	// so wait and return result.
	if op.action == action && (!reuseExisting || !op.reusable) {
		err := op.Wait(context.Background())
		if err != nil {
			return nil, err
		}

		// The matching operation ended without error, but this means we've not created a new
		// operation for this request, so return a special error indicating this scenario.
		return nil, ErrNonReusuableSucceeded
	}

	// Without an API operation, the caller can't be told apart from another request.
	ownOp := apiOp != nil && op.op == apiOp

	// Operation action matches one the inheritable actions, return the operation.
	// Locks taken by the instance itself (stop hook) are never shared with other requests.
	if op.ActionMatch(inheritableActions...) && !op.GetInstanceInitiated() && (ownOp || !inheritOwnOnly) {
		logger.Debug("Instance operation lock inherited", logger.Ctx{"project": op.projectName, "instance": op.instanceName, "action": op.action, "reusable": op.reusable, "inheritedByAction": action})

		return op, nil
	}

	// Send the rest to Create to try and create a new operation.
	op, err := Create(projectName, instanceName, apiOp, action, createReusuable, reuseExisting)

	return op, err
}

// Get retrieves an existing lock or returns nil if no lock exists.
func Get(projectName string, instanceName string) *InstanceOperation {
	instanceOperationsLock.Lock()
	defer instanceOperationsLock.Unlock()

	opKey := project.Instance(projectName, instanceName)

	return instanceOperations[opKey]
}

// Action returns operation's action.
func (op *InstanceOperation) Action() Action {
	// This function can be called on a nil struct.
	if op == nil {
		return ""
	}

	return op.action
}

// ActionMatch returns true if operation's action matches one of the matchActions.
func (op *InstanceOperation) ActionMatch(matchActions ...Action) bool {
	return slices.Contains(matchActions, op.action)
}

// Wait waits for an operation to finish.
func (op *InstanceOperation) Wait(ctx context.Context) error {
	// This function can be called on a nil struct.
	if op == nil {
		return nil
	}

	select {
	case <-op.chanDone:
		return op.err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Done indicates the operation has finished.
func (op *InstanceOperation) Done(err error) {
	// This function can be called on a nil struct.
	if op == nil {
		return
	}

	instanceOperationsLock.Lock()
	defer instanceOperationsLock.Unlock()

	opKey := project.Instance(op.projectName, op.instanceName)

	// Check if already done.
	runningOp, ok := instanceOperations[opKey]
	if !ok || runningOp != op {
		return
	}

	op.err = err
	delete(instanceOperations, opKey) // Delete before closing chanDone.
	close(op.chanDone)
	logger.Debug("Instance operation lock finished", logger.Ctx{"project": op.projectName, "instance": op.instanceName, "action": op.action, "reusable": op.reusable, "err": err})
}

// SetInstanceInitiated sets the instance initiated marker.
func (op *InstanceOperation) SetInstanceInitiated(instanceInitiated bool) {
	// This function can be called on a nil struct.
	if op == nil {
		return
	}

	op.instanceInitiated = instanceInitiated
}

// GetInstanceInitiated gets the instance initiated marker.
func (op *InstanceOperation) GetInstanceInitiated() bool {
	// This function can be called on a nil struct.
	if op == nil {
		return false
	}

	return op.instanceInitiated
}

// SetProcessEnded records that the instance's process has ended while the operation still runs.
func (op *InstanceOperation) SetProcessEnded() {
	op.processEnded.Store(true)
}

// ProcessEnded returns whether the instance's process has ended while the operation still runs.
func (op *InstanceOperation) ProcessEnded() bool {
	// This function can be called on a nil struct.
	if op == nil {
		return false
	}

	return op.processEnded.Load()
}

// GetOperation gets the API background operation.
func (op *InstanceOperation) GetOperation() *operations.Operation {
	// This function can be called on a nil struct.
	if op == nil {
		return nil
	}

	return op.op
}
