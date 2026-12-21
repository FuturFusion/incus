package operationlock

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/operations"
)

// backupExclusionReservation is a reservation function of this package.
type backupExclusionReservation func(string, string) (func(), error)

// backupExclusionAcquire takes a reservation and releases it at the end of the test at the latest.
func backupExclusionAcquire(t *testing.T, reserve backupExclusionReservation, projectName string, instanceName string) func() {
	t.Helper()

	release, err := reserve(projectName, instanceName)
	require.NoError(t, err)
	t.Cleanup(release)

	return release
}

// backupExclusionMove takes a same-member move lock as a reservation.
func backupExclusionMove(projectName string, instanceName string) (func(), error) {
	op, err := CreateMove(projectName, instanceName, nil)
	if err != nil {
		return nil, err
	}

	return func() { op.Done(nil) }, nil
}

// TestSnapshotPruneAndBackupExclusion checks that expired snapshot deletions and backup creations refuse each other in both orders.
func TestSnapshotPruneAndBackupExclusion(t *testing.T) {
	t.Run("backup first", func(t *testing.T) {
		release := backupExclusionAcquire(t, ReserveBackupCreation, "default", t.Name())
		err := refused(ReserveSnapshotPrune("default", t.Name()))
		require.EqualError(t, err, "Instance snapshots can't be changed while the instance is busy creating backups")
		require.ErrorIs(t, err, ErrSnapshotsLocked)

		release()
		require.NoError(t, refused(ReserveSnapshotPrune("default", t.Name())))
	})

	t.Run("prune first", func(t *testing.T) {
		release := backupExclusionAcquire(t, ReserveSnapshotPrune, "default", t.Name())
		err := refused(ReserveBackupCreation("default", t.Name()))
		require.EqualError(t, err, "Instance backups can't be created while the instance is busy deleting snapshots")
		require.ErrorIs(t, err, ErrBackupsLocked)

		release()
		require.NoError(t, refused(ReserveBackupCreation("default", t.Name())))
	})
}

// TestSnapshotDeletionAndBackups checks API snapshot deletions against backups, other snapshot changes, moves and migrations.
func TestSnapshotDeletionAndBackups(t *testing.T) {
	deletions := []struct {
		name    string
		reserve backupExclusionReservation
	}{
		{"API", ReserveSnapshotDeletion},
		{"prune", ReserveSnapshotPrune},
	}

	for _, deletion := range deletions {
		t.Run(deletion.name, func(t *testing.T) {
			release := backupExclusionAcquire(t, deletion.reserve, "default", t.Name())
			err := refused(ReserveBackupCreation("default", t.Name()))
			require.EqualError(t, err, "Instance backups can't be created while the instance is busy deleting snapshots")
			require.ErrorIs(t, err, ErrBackupsLocked)

			release()
			backup := backupExclusionAcquire(t, ReserveBackupCreation, "default", t.Name())
			err = refused(deletion.reserve("default", t.Name()))
			require.EqualError(t, err, "Instance snapshots can't be changed while the instance is busy creating backups")
			require.ErrorIs(t, err, ErrSnapshotsLocked)

			backup()
			require.NoError(t, refused(deletion.reserve("default", t.Name())))
		})
	}

	changes := []struct {
		name    string
		reserve backupExclusionReservation
	}{
		{"change", ReserveSnapshotChange},
		{"creation", func(projectName string, instanceName string) (func(), error) {
			return ReserveSnapshotCreation(projectName, instanceName, nil)
		}},
	}

	for _, change := range changes {
		t.Run(change.name, func(t *testing.T) {
			backup := backupExclusionAcquire(t, ReserveBackupCreation, "default", t.Name())
			snapshot := backupExclusionAcquire(t, change.reserve, "default", t.Name())
			snapshot()
			backup()

			snapshot = backupExclusionAcquire(t, change.reserve, "default", t.Name())
			backup = backupExclusionAcquire(t, ReserveBackupCreation, "default", t.Name())
			backup()
			snapshot()
		})
	}

	t.Run("independent keys", func(t *testing.T) {
		rows := []struct {
			name   string
			holder backupExclusionReservation
			other  backupExclusionReservation
		}{
			{"deletion", ReserveSnapshotDeletion, ReserveBackupCreation},
			{"backup", ReserveBackupCreation, ReserveSnapshotDeletion},
		}

		for _, row := range rows {
			t.Run(row.name, func(t *testing.T) {
				release := backupExclusionAcquire(t, row.holder, "default", "c1")
				require.NoError(t, refused(row.other("default", "c2")))
				require.NoError(t, refused(row.other("another", "c1")))
				release()
			})
		}
	})

	t.Run("counts and repeated release", func(t *testing.T) {
		rows := []struct {
			name     string
			holder   backupExclusionReservation
			other    backupExclusionReservation
			want     string
			sentinel error
		}{
			{"deletion", ReserveSnapshotDeletion, ReserveBackupCreation, "Instance backups can't be created while the instance is busy deleting snapshots", ErrBackupsLocked},
			{"prune", ReserveSnapshotPrune, ReserveBackupCreation, "Instance backups can't be created while the instance is busy deleting snapshots", ErrBackupsLocked},
			{"backup", ReserveBackupCreation, ReserveSnapshotDeletion, "Instance snapshots can't be changed while the instance is busy creating backups", ErrSnapshotsLocked},
		}

		for _, row := range rows {
			t.Run(row.name, func(t *testing.T) {
				first := backupExclusionAcquire(t, row.holder, "default", t.Name())
				second := backupExclusionAcquire(t, row.holder, "default", t.Name())
				first()
				first()

				err := refused(row.other("default", t.Name()))
				require.EqualError(t, err, row.want)
				require.ErrorIs(t, err, row.sentinel)

				second()
				require.NoError(t, refused(row.other("default", t.Name())))
			})
		}
	})

	t.Run("invalid names", func(t *testing.T) {
		names := [][2]string{{"", "c1"}, {"default", ""}, {"", ""}}
		for _, pair := range names {
			err := refused(ReserveSnapshotDeletion(pair[0], pair[1]))
			require.EqualError(t, err, "Invalid project or instance name")
		}
	})

	owner := &operations.Operation{}
	moves := []struct {
		name    string
		reserve backupExclusionReservation
		want    string
	}{
		{"move", backupExclusionMove, "Instance snapshots can't be changed while the instance is busy running a \"move\" operation"},
		{"cross-member", ReserveCrossMemberMove, "Instance snapshots can't be changed while the instance is being moved to another cluster member"},
		{"owned cross-member", func(projectName string, instanceName string) (func(), error) {
			return ReserveCrossMemberMoveForOperation(projectName, instanceName, owner)
		}, "Instance snapshots can't be changed while the instance is being moved to another cluster member"},
		{"live migration", ReserveLiveMigration, "Instance snapshots can't be changed while the instance is undergoing live migration"},
	}

	for _, move := range moves {
		t.Run(move.name, func(t *testing.T) {
			snapshot := backupExclusionAcquire(t, ReserveSnapshotDeletion, "default", t.Name())
			err := refused(move.reserve("default", t.Name()))
			require.EqualError(t, err, "Instance is busy changing its snapshots")
			snapshot()

			release := backupExclusionAcquire(t, move.reserve, "default", t.Name())
			err = refused(ReserveSnapshotDeletion("default", t.Name()))
			require.EqualError(t, err, move.want)
			require.ErrorIs(t, err, ErrSnapshotsLocked)

			if move.name == "owned cross-member" {
				require.NoError(t, refused(ReserveSnapshotCreation("default", t.Name(), owner)))
			}

			release()
			require.NoError(t, refused(ReserveSnapshotDeletion("default", t.Name())))
		})
	}

	t.Run("parent delete", func(t *testing.T) {
		op, err := Create("default", t.Name(), nil, ActionDelete, false, false)
		require.NoError(t, err)
		defer op.Done(nil)

		err = refused(ReserveSnapshotDeletion("default", t.Name()))
		require.EqualError(t, err, "Instance snapshots can't be changed while the instance is busy running a \"delete\" operation")
		require.ErrorIs(t, err, ErrSnapshotsLocked)
		op.Done(nil)
		require.NoError(t, refused(ReserveSnapshotDeletion("default", t.Name())))
	})

	t.Run("prune survives deletion release", func(t *testing.T) {
		deletion := backupExclusionAcquire(t, ReserveSnapshotDeletion, "default", t.Name())
		prune := backupExclusionAcquire(t, ReserveSnapshotPrune, "default", t.Name())
		deletion()

		err := refused(ReserveBackupCreation("default", t.Name()))
		require.EqualError(t, err, "Instance backups can't be created while the instance is busy deleting snapshots")
		require.ErrorIs(t, err, ErrBackupsLocked)
		require.EqualError(t, refused(ReserveLiveMigration("default", t.Name())), "Instance is busy changing its snapshots")
		require.NoError(t, refused(backupExclusionMove("default", t.Name())))

		prune()
		require.NoError(t, refused(ReserveBackupCreation("default", t.Name())))
	})
}

// TestRefreshExclusion checks that refreshes refuse backups and changes of the instance's snapshots until they end and the other way round, and that a restore refuses prunes.
func TestRefreshExclusion(t *testing.T) {
	create := func(projectName string, instanceName string) (func(), error) {
		return ReserveSnapshotCreation(projectName, instanceName, nil)
	}

	for _, tt := range []struct {
		name     string
		holder   backupExclusionReservation
		other    backupExclusionReservation
		want     string
		sentinel error
	}{
		{"creation during refresh", ReserveRefresh, create, "Instance snapshots can't be changed while the instance is being refreshed", ErrSnapshotsLocked},
		{"deletion during refresh", ReserveRefresh, ReserveSnapshotDeletion, "Instance snapshots can't be changed while the instance is being refreshed", ErrSnapshotsLocked},
		{"prune during refresh", ReserveRefresh, ReserveSnapshotPrune, "Instance snapshots can't be changed while the instance is being refreshed", ErrSnapshotsLocked},
		{"restore during refresh", ReserveRefresh, ReserveSnapshotRestore, "Instance snapshots can't be restored while the instance is being refreshed", ErrRestoresLocked},
		{"refresh during creation", create, ReserveRefresh, "Instance can't be refreshed while the instance is busy changing its snapshots", ErrRefreshesLocked},
		{"refresh during deletion", ReserveSnapshotDeletion, ReserveRefresh, "Instance can't be refreshed while the instance is busy deleting or renaming snapshots", ErrRefreshesLocked},
		{"refresh during prune", ReserveSnapshotPrune, ReserveRefresh, "Instance can't be refreshed while the instance is busy deleting snapshots", ErrRefreshesLocked},
		{"refresh during restore", ReserveSnapshotRestore, ReserveRefresh, "Instance can't be refreshed while the instance is being restored from a snapshot", ErrRefreshesLocked},
		{"backup first", ReserveBackupCreation, ReserveRefresh, "Instance can't be refreshed while the instance is busy creating backups", ErrRefreshesLocked},
		{"refresh first", ReserveRefresh, ReserveBackupCreation, "Instance backups can't be created while the instance is being refreshed", ErrBackupsLocked},
		{"restore and prune", ReserveSnapshotRestore, ReserveSnapshotPrune, "Instance snapshots can't be changed while the instance is being restored from a snapshot", ErrSnapshotsLocked},
	} {
		t.Run(tt.name, func(t *testing.T) {
			release := backupExclusionAcquire(t, tt.holder, "default", "c1")
			second := backupExclusionAcquire(t, tt.holder, "default", "c1")
			second()
			second()

			err := refused(tt.other("default", "c1"))
			require.EqualError(t, err, tt.want)
			require.ErrorIs(t, err, tt.sentinel)
			require.NoError(t, refused(tt.other("default", "c2")))
			require.NoError(t, refused(tt.other("another", "c1")))

			release()
			require.NoError(t, refused(tt.other("default", "c1")))
		})
	}

	// A change of a snapshot's properties is allowed during a refresh.
	releaseRefresh := backupExclusionAcquire(t, ReserveRefresh, "default", "c1")
	require.NoError(t, refused(ReserveSnapshotChange("default", "c1")))
	releaseRefresh()

	// The deletion of another snapshot can take long, so it doesn't refuse a restore.
	for _, deletion := range []backupExclusionReservation{ReserveSnapshotDeletion, ReserveSnapshotPrune} {
		release := backupExclusionAcquire(t, deletion, "default", "c1")
		require.NoError(t, refused(ReserveSnapshotRestore("default", "c1")))
		release()
	}
}
