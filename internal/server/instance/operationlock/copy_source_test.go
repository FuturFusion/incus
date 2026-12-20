package operationlock

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// TestCopySourceExclusion checks that a copy of an instance's qcow2 layers and the changes of its snapshots refuse each other in both orders, while creations, backups and moves go on.
func TestCopySourceExclusion(t *testing.T) {
	changes := []struct {
		name    string
		reserve backupExclusionReservation
		refusal string
		copyErr string
	}{
		{name: "deletion", reserve: ReserveSnapshotDeletion, refusal: "Instance snapshots can't be changed while the instance is being copied", copyErr: "Instance can't be copied while the instance is busy deleting snapshots"},
		{name: "prune", reserve: ReserveSnapshotPrune, refusal: "Instance snapshots can't be changed while the instance is being copied", copyErr: "Instance can't be copied while the instance is busy deleting snapshots"},
		{name: "restore", reserve: ReserveSnapshotRestore, refusal: "Instance snapshots can't be restored while the instance is being copied", copyErr: "Instance can't be copied while the instance is being restored from a snapshot"},
		{name: "refresh", reserve: ReserveRefresh, refusal: "Instance can't be refreshed while the instance is being copied", copyErr: "Instance can't be copied while the instance is being refreshed"},
	}

	for _, change := range changes {
		t.Run(change.name+" during a copy", func(t *testing.T) {
			release := backupExclusionAcquire(t, ReserveCopySource, "default", t.Name())
			again := backupExclusionAcquire(t, ReserveCopySource, "default", t.Name())
			require.EqualError(t, refused(change.reserve("default", t.Name())), change.refusal)

			// Another instance isn't concerned.
			require.NoError(t, refused(change.reserve("default", t.Name()+"-other")))

			// Each copy must end, however often one of them is released.
			release()
			release()
			require.EqualError(t, refused(change.reserve("default", t.Name())), change.refusal)
			again()
			require.NoError(t, refused(change.reserve("default", t.Name())))
		})

		t.Run("copy during a "+change.name, func(t *testing.T) {
			release := backupExclusionAcquire(t, change.reserve, "default", t.Name())
			err := refused(ReserveCopySource("default", t.Name()))
			require.EqualError(t, err, change.copyErr)
			require.ErrorIs(t, err, ErrCopiesLocked)

			release()
			require.NoError(t, refused(ReserveCopySource("default", t.Name())))
		})
	}

	// A copy doesn't hinder what leaves the snapshots alone, nor the moves and migrations whose own transfer takes it.
	for _, other := range []struct {
		name    string
		reserve backupExclusionReservation
	}{
		{name: "creation", reserve: ReserveSnapshotChange},
		{name: "backup", reserve: ReserveBackupCreation},
		{name: "move", reserve: backupExclusionMove},
		{name: "cross-member move", reserve: ReserveCrossMemberMove},
		{name: "live migration", reserve: ReserveLiveMigration},
	} {
		t.Run(other.name, func(t *testing.T) {
			release := backupExclusionAcquire(t, other.reserve, "default", t.Name())
			require.NoError(t, refused(ReserveCopySource("default", t.Name())))
			release()

			releaseCopy := backupExclusionAcquire(t, ReserveCopySource, "default", t.Name())
			require.NoError(t, refused(other.reserve("default", t.Name())))
			releaseCopy()
		})
	}

	_, err := ReserveCopySource("", "c1")
	require.EqualError(t, err, "Invalid project or instance name")
}
