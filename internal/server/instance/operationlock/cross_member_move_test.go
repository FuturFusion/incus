package operationlock

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// reserveCrossMemberMove reserves an instance for a move to another member and releases it at the end of the test at the latest.
func reserveCrossMemberMove(t *testing.T, projectName string, instanceName string) func() {
	t.Helper()

	release, err := ReserveCrossMemberMove(projectName, instanceName)
	require.NoError(t, err)
	t.Cleanup(release)

	return release
}

// reservePrune reserves an expired snapshot deletion and releases it at the end of the test at the latest.
func reservePrune(t *testing.T, projectName string, instanceName string) func() {
	t.Helper()

	release, err := ReserveSnapshotPrune(projectName, instanceName)
	require.NoError(t, err)
	t.Cleanup(release)

	return release
}

// refused returns the error of a reservation that should be refused, releasing it if it was granted so a failing check leaves no state behind.
func refused(release func(), err error) error {
	if release != nil {
		release()
	}

	return err
}

// TestCrossMemberMoveAndChanges checks that a move to another member and snapshot changes, prunes and backup creations refuse each other in both orders.
func TestCrossMemberMoveAndChanges(t *testing.T) {
	// Running changes refuse the move until they end.
	for _, change := range []struct {
		reserve func(*testing.T, string, string) func()
		refusal string
	}{
		{reserve: reserve, refusal: "Instance is busy changing its snapshots"},
		{reserve: reservePrune, refusal: "Instance is busy changing its snapshots"},
		{reserve: reserveBackup, refusal: "Instance is busy creating backups"},
	} {
		release := change.reserve(t, "pcm", "c1")

		err := refused(ReserveCrossMemberMove("pcm", "c1"))
		require.EqualError(t, err, change.refusal)

		release()
	}

	// The move refuses the changes until it's released.
	release := reserveCrossMemberMove(t, "pcm", "c1")

	err := refused(ReserveSnapshotChange("pcm", "c1"))
	require.ErrorIs(t, err, ErrSnapshotsLocked)
	require.EqualError(t, err, "Instance snapshots can't be changed while the instance is being moved to another cluster member")

	err = refused(ReserveSnapshotPrune("pcm", "c1"))
	require.ErrorIs(t, err, ErrSnapshotsLocked)

	err = refused(ReserveBackupCreation("pcm", "c1"))
	require.ErrorIs(t, err, ErrBackupsLocked)
	require.EqualError(t, err, "Instance backups can't be created while the instance is being moved to another cluster member")

	err = refused(ReserveCrossMemberMove("pcm", "c1"))
	require.EqualError(t, err, "Instance is already being moved to another cluster member")

	// Other instances are unaffected.
	reserve(t, "pcm", "c2")()
	reservePrune(t, "pcm2", "c1")()
	reserveBackup(t, "pcm", "c2")()

	release()
	release()

	reserve(t, "pcm", "c1")()
	reserveCrossMemberMove(t, "pcm", "c1")()

	instanceOperationsLock.Lock()
	defer instanceOperationsLock.Unlock()

	require.Empty(t, crossMemberMoves)
	require.Empty(t, snapshotPrunes)
}

// TestCrossMemberMoveKeepsOperations checks that the reservation leaves the transfer's and the delete's locks to them, and outlasts them.
func TestCrossMemberMoveKeepsOperations(t *testing.T) {
	// A running operation refuses the reservation.
	update := lock(t, "pcm", "c3", ActionUpdate)

	err := refused(ReserveCrossMemberMove("pcm", "c3"))
	require.EqualError(t, err, `Instance is busy running a "update" operation`)

	update.Done(nil)

	release := reserveCrossMemberMove(t, "pcm", "c3")

	// The transfer and the source delete take their own locks, and their end keeps the reservation.
	migrate, err := CreateWaitGet("pcm", "c3", nil, ActionMigrate, nil, false, true)
	require.NoError(t, err)
	migrate.Done(nil)

	deleteOp := lock(t, "pcm", "c3", ActionDelete)
	deleteOp.Done(nil)

	err = refused(ReserveSnapshotChange("pcm", "c3"))
	require.ErrorIs(t, err, ErrSnapshotsLocked)

	release()

	reserve(t, "pcm", "c3")()
}

// TestSnapshotPruneDuringSameMemberOperations checks that same-member moves and deletes neither refuse nor wait for a prune.
func TestSnapshotPruneDuringSameMemberOperations(t *testing.T) {
	for _, action := range []Action{ActionMove, ActionDelete} {
		op := lock(t, "pcm", "c4", action)
		reservePrune(t, "pcm", "c4")()
		op.Done(nil)
	}

	release := reservePrune(t, "pcm", "c4")
	lock(t, "pcm", "c4", ActionMove).Done(nil)
	release()

	err := refused(ReserveCrossMemberMove("", "c4"))
	require.EqualError(t, err, "Invalid project or instance name")

	err = refused(ReserveSnapshotPrune("pcm", ""))
	require.EqualError(t, err, "Invalid project or instance name")
}
