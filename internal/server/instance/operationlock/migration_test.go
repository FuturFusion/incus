package operationlock

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/operations"
)

// TestMigrationReservations checks migration exclusion, snapshot ownership and reservation lifetimes.
func TestMigrationReservations(t *testing.T) {
	owner := &operations.Operation{}
	foreign := &operations.Operation{}
	migrations := []struct {
		name      string
		reserve   func(string, string) (func(), error)
		suffix    string
		duplicate string
		owned     bool
	}{
		{name: "cross-member", reserve: ReserveCrossMemberMove, suffix: "being moved to another cluster member", duplicate: "Instance is already being moved to another cluster member"},
		{
			name: "owned-cross-member",
			reserve: func(p string, n string) (func(), error) {
				return ReserveCrossMemberMoveForOperation(p, n, owner)
			},
			suffix:    "being moved to another cluster member",
			duplicate: "Instance is already being moved to another cluster member",
			owned:     true,
		},
		{name: "live", reserve: ReserveLiveMigration, suffix: "undergoing live migration", duplicate: "Instance is already undergoing live migration"},
	}

	changes := []struct {
		name    string
		reserve func(string, string) (func(), error)
		locked  error
		busy    string
		owner   bool
	}{
		{name: "snapshot", reserve: ReserveSnapshotChange, locked: ErrSnapshotsLocked, busy: "Instance is busy changing its snapshots"},
		{name: "prune", reserve: ReserveSnapshotPrune, locked: ErrSnapshotsLocked, busy: "Instance is busy changing its snapshots"},
		{name: "backup", reserve: ReserveBackupCreation, locked: ErrBackupsLocked, busy: "Instance is busy creating backups"},
		{
			name: "creation",
			reserve: func(p string, n string) (func(), error) {
				return ReserveSnapshotCreation(p, n, owner)
			},
			locked: ErrSnapshotsLocked,
			busy:   "Instance is busy changing its snapshots",
			owner:  true,
		},
		{
			name: "nil-creation",
			reserve: func(p string, n string) (func(), error) {
				return ReserveSnapshotCreation(p, n, nil)
			},
			locked: ErrSnapshotsLocked,
			busy:   "Instance is busy changing its snapshots",
		},
		{
			name: "foreign-creation",
			reserve: func(p string, n string) (func(), error) {
				return ReserveSnapshotCreation(p, n, foreign)
			},
			locked: ErrSnapshotsLocked,
			busy:   "Instance is busy changing its snapshots",
		},
	}

	for _, migration := range migrations {
		t.Run(migration.name, func(t *testing.T) {
			projectName := t.Name()
			instanceName := "c1"

			for _, invalid := range [][2]string{{"", instanceName}, {projectName, ""}} {
				require.EqualError(t, refused(migration.reserve(invalid[0], invalid[1])), "Invalid project or instance name")
				require.EqualError(t, refused(ReserveSnapshotCreation(invalid[0], invalid[1], owner)), "Invalid project or instance name")
			}

			for _, change := range changes {
				t.Run(change.name, func(t *testing.T) {
					first, err := change.reserve(projectName, instanceName)
					require.NoError(t, err)
					defer first()
					second, err := change.reserve(projectName, instanceName)
					require.NoError(t, err)
					defer second()

					require.EqualError(t, refused(migration.reserve(projectName, instanceName)), change.busy)
					first()
					first()
					require.EqualError(t, refused(migration.reserve(projectName, instanceName)), change.busy)
					second()
				})
			}

			for _, action := range []Action{ActionUpdate, ActionMigrate, ActionDelete, ActionMove} {
				running := lock(t, projectName, instanceName, action)
				require.EqualError(t, refused(migration.reserve(projectName, instanceName)), fmt.Sprintf("Instance is busy running a %q operation", action))
				running.Done(nil)
			}

			release, err := migration.reserve(projectName, instanceName)
			require.NoError(t, err)
			defer release()

			for _, other := range migrations {
				require.EqualError(t, refused(other.reserve(projectName, instanceName)), migration.duplicate)

				for _, key := range [][2]string{{projectName, "c2"}, {projectName + "-other", instanceName}} {
					require.NoError(t, refused(other.reserve(key[0], key[1])))
				}
			}

			for _, change := range changes {
				err = refused(change.reserve(projectName, instanceName))
				if migration.owned && change.owner {
					require.NoError(t, err)
				} else {
					require.ErrorIs(t, err, change.locked)
					require.EqualError(t, err, fmt.Sprintf("%s while the instance is %s", change.locked, migration.suffix))
				}

				for _, key := range [][2]string{{projectName, "c2"}, {projectName + "-other", instanceName}} {
					require.NoError(t, refused(change.reserve(key[0], key[1])))
				}
			}

			for _, action := range []Action{ActionMigrate, ActionDelete} {
				running, err := CreateWaitGet(projectName, instanceName, owner, action, nil, false, false)
				require.NoError(t, err)
				t.Cleanup(func() { running.Done(nil) })
				err = refused(ReserveSnapshotCreation(projectName, instanceName, owner))
				if migration.owned && action == ActionMigrate {
					require.NoError(t, err)
				} else {
					require.ErrorIs(t, err, ErrSnapshotsLocked)
					refusal := fmt.Sprintf("%s while the instance is %s", ErrSnapshotsLocked, migration.suffix)
					if migration.owned {
						refusal = fmt.Sprintf("%s while the instance is busy running a %q operation", ErrSnapshotsLocked, action)
					}

					require.EqualError(t, err, refusal)
				}

				running.Done(nil)
				require.ErrorIs(t, refused(ReserveSnapshotChange(projectName, instanceName)), ErrSnapshotsLocked)
			}

			release()
			release()
			for _, change := range changes {
				require.NoError(t, refused(change.reserve(projectName, instanceName)))
			}

			replacement, err := migration.reserve(projectName, instanceName)
			require.NoError(t, err)
			defer replacement()
			release()
			require.ErrorIs(t, refused(ReserveSnapshotChange(projectName, instanceName)), ErrSnapshotsLocked)
		})
	}
}
