package drivers

import (
	"fmt"

	"github.com/lxc/incus/v7/internal/server/instance/operationlock"
)

// recoverAdoptedMigrationSnapshots merges temporary migration snapshots adopted after a daemon restart.
func (d *qemu) recoverAdoptedMigrationSnapshots() error {
	// Keep stops, updates and new migrations out until the snapshots are merged back.
	op, err := operationlock.Create(d.Project().Name, d.Name(), nil, operationlock.ActionRecoverMigration, false, false)
	if err != nil {
		return err
	}

	defer op.Done(nil)

	monitor, err := d.qmpConnect()
	if err != nil {
		return err
	}

	snapshots, err := d.retainedEphemeralSnapshots(monitor)
	if err != nil {
		return err
	}

	if len(snapshots) == 0 {
		return nil
	}

	// A guest whose state went out may run on a migration target, leave it as it is.
	status, err := monitor.Status()
	if err != nil {
		return err
	}

	if status == qemuPostMigrate || status == "inmigrate" {
		return fmt.Errorf("Cannot recover migration snapshots in QEMU run state %q", status)
	}

	migration, err := monitor.QueryMigrate()
	if err != nil {
		return err
	}

	switch migration.Status {
	case "", "none", "completed", "cancelled", "failed":
		// No transfer in progress: the snapshots get merged before a hand-over, so a completed one was an earlier migration.
	case "setup", "active", "wait-unplug", "pre-switchover", "cancelling":
		// Nobody continues the abandoned transfer, cancelling it gives a guest it stopped its earlier run state back.
		outcome := d.settleOutgoingMigration(monitor, nil)
		if outcome != "cancelled" && outcome != "failed" {
			return fmt.Errorf("Cannot establish cancellation of the abandoned migration (status %q)", outcome)
		}

		// Cancellation can change the run state, so inspect it again before committing.
		status, err = monitor.Status()
		if err != nil {
			return err
		}

	default:
		return fmt.Errorf("Cannot recover migration snapshots with migration status %q", migration.Status)
	}

	if status == qemuPostMigrate || status == "inmigrate" || status == "finish-migrate" {
		return fmt.Errorf("Cannot recover migration snapshots in QEMU run state %q", status)
	}

	err = d.mergeRetainedEphemeralSnapshots(monitor)
	if err != nil {
		return err
	}

	// A guest poweroff may end QEMU again only once no snapshot holds the guest's writes.
	snapshots, err = d.retainedEphemeralSnapshots(monitor)
	if err != nil {
		return err
	}

	if len(snapshots) > 0 {
		return fmt.Errorf("Temporary migration snapshots remain after recovery: %v", snapshots)
	}

	return monitor.SetAction(map[string]string{"shutdown": "poweroff"})
}
