package operationlock

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// reserve reserves a snapshot change and releases it at the end of the test at the latest.
func reserve(t *testing.T, projectName string, instanceName string) func() {
	t.Helper()

	release, err := ReserveSnapshotChange(projectName, instanceName)
	require.NoError(t, err)
	t.Cleanup(release)

	return release
}

// reserveBackup reserves a stored backup creation and releases it at the end of the test at the latest.
func reserveBackup(t *testing.T, projectName string, instanceName string) func() {
	t.Helper()

	release, err := ReserveBackupCreation(projectName, instanceName)
	require.NoError(t, err)
	t.Cleanup(release)

	return release
}

// lock takes an operation lock, or a move lock when action is ActionMove, and releases it at the end of the test at the latest.
func lock(t *testing.T, projectName string, instanceName string, action Action) *InstanceOperation {
	t.Helper()

	var op *InstanceOperation
	var err error
	if action == ActionMove {
		op, err = CreateMove(projectName, instanceName, nil)
	} else {
		op, err = Create(projectName, instanceName, nil, action, false, false)
	}

	require.NoError(t, err)
	t.Cleanup(func() { op.Done(nil) })

	return op
}

// TestSnapshotChangeAndMove checks that a move and snapshot changes of one instance refuse each other in both orders.
func TestSnapshotChangeAndMove(t *testing.T) {
	// A snapshot change refuses a move until it ends.
	release := reserve(t, "p1", "c1")

	_, err := CreateMove("p1", "c1", nil)
	require.EqualError(t, err, "Instance is busy changing its snapshots")

	lock(t, "p1", "c2", ActionMove).Done(nil)
	lock(t, "p2", "c1", ActionMove).Done(nil)

	release()

	// A move refuses snapshot changes until it's done.
	move := lock(t, "p1", "c1", ActionMove)
	require.Equal(t, ActionMove, move.Action())

	_, err = ReserveSnapshotChange("p1", "c1")
	require.ErrorIs(t, err, ErrSnapshotsLocked)
	require.EqualError(t, err, `Instance snapshots can't be changed while the instance is busy running a "move" operation`)

	reserve(t, "p1", "c2")()

	move.Done(nil)

	reserve(t, "p1", "c1")()
}

// TestSnapshotChangeDuringOtherOperations checks which operations refuse snapshot changes and that a move needs a free instance.
func TestSnapshotChangeDuringOtherOperations(t *testing.T) {
	deleteOp := lock(t, "p1", "c3", ActionDelete)

	_, err := ReserveSnapshotChange("p1", "c3")
	require.ErrorIs(t, err, ErrSnapshotsLocked)
	require.ErrorContains(t, err, `busy running a "delete" operation`)

	deleteOp.Done(nil)

	updateOp := lock(t, "p1", "c3", ActionUpdate)

	reserve(t, "p1", "c3")()

	_, err = CreateMove("p1", "c3", nil)
	require.EqualError(t, err, `Instance is busy running a "update" operation`)

	updateOp.Done(nil)
}

// TestSnapshotChangeRelease checks that a move waits for every snapshot change and that a release counts once.
func TestSnapshotChangeRelease(t *testing.T) {
	first := reserve(t, "p1", "c4")
	second := reserve(t, "p1", "c4")

	first()
	first()

	_, err := CreateMove("p1", "c4", nil)
	require.Error(t, err)

	second()

	lock(t, "p1", "c4", ActionMove).Done(nil)

	instanceOperationsLock.Lock()
	defer instanceOperationsLock.Unlock()

	require.Empty(t, snapshotChanges)
}

// TestCreateUnchanged checks that Create keeps reusing and refusing existing operations as before.
func TestCreateUnchanged(t *testing.T) {
	op, err := Create("p1", "c5", nil, ActionStop, true, false)
	require.NoError(t, err)
	t.Cleanup(func() { op.Done(nil) })

	reused, err := Create("p1", "c5", nil, ActionStop, false, true)
	require.NoError(t, err)
	require.Same(t, op, reused)

	_, err = Create("p1", "c5", nil, ActionStart, false, false)
	require.EqualError(t, err, `Instance is busy running a "stop" operation`)

	op.Done(nil)
	require.Nil(t, Get("p1", "c5"))
}

// TestBackupCreationAndMove checks that a move and stored backup creations of one instance refuse each other in both orders.
func TestBackupCreationAndMove(t *testing.T) {
	// A backup creation refuses a move until it ends.
	release := reserveBackup(t, "p1", "c6")

	_, err := CreateMove("p1", "c6", nil)
	require.EqualError(t, err, "Instance is busy creating backups")

	lock(t, "p1", "c7", ActionMove).Done(nil)
	lock(t, "p2", "c6", ActionMove).Done(nil)

	// Snapshot changes are reported first, and a backup creation doesn't refuse them.
	snapshotRelease := reserve(t, "p1", "c6")

	_, err = CreateMove("p1", "c6", nil)
	require.EqualError(t, err, "Instance is busy changing its snapshots")

	snapshotRelease()
	release()

	// A move refuses backup creations until it's done.
	move := lock(t, "p1", "c6", ActionMove)

	_, err = ReserveBackupCreation("p1", "c6")
	require.ErrorIs(t, err, ErrBackupsLocked)
	require.EqualError(t, err, `Instance backups can't be created while the instance is busy running a "move" operation`)

	reserveBackup(t, "p1", "c7")()
	reserveBackup(t, "p2", "c6")()

	move.Done(nil)

	reserveBackup(t, "p1", "c6")()
}

// TestBackupCreationDuringOtherOperations checks that a delete refuses backup creations and other operations don't.
func TestBackupCreationDuringOtherOperations(t *testing.T) {
	deleteOp := lock(t, "p1", "c8", ActionDelete)

	_, err := ReserveBackupCreation("p1", "c8")
	require.ErrorIs(t, err, ErrBackupsLocked)
	require.EqualError(t, err, `Instance backups can't be created while the instance is busy running a "delete" operation`)

	deleteOp.Done(nil)

	updateOp := lock(t, "p1", "c8", ActionUpdate)

	reserveBackup(t, "p1", "c8")()

	updateOp.Done(nil)
}

// TestBackupCreationRelease checks that a move waits for every backup creation and that a release counts once.
func TestBackupCreationRelease(t *testing.T) {
	first := reserveBackup(t, "p1", "c9")
	second := reserveBackup(t, "p1", "c9")

	first()
	first()

	_, err := CreateMove("p1", "c9", nil)
	require.EqualError(t, err, "Instance is busy creating backups")

	second()

	lock(t, "p1", "c9", ActionMove).Done(nil)

	instanceOperationsLock.Lock()
	defer instanceOperationsLock.Unlock()

	require.Empty(t, backupCreations)
}

// TestInvalidNames checks that the new functions refuse empty names like Create.
func TestInvalidNames(t *testing.T) {
	_, err := CreateMove("", "c1", nil)
	require.EqualError(t, err, "Invalid project or instance name")

	_, err = ReserveSnapshotChange("p1", "")
	require.EqualError(t, err, "Invalid project or instance name")

	_, err = ReserveBackupCreation("", "c1")
	require.EqualError(t, err, "Invalid project or instance name")

	_, err = ReserveBackupCreation("p1", "")
	require.EqualError(t, err, "Invalid project or instance name")
}
