package drivers

import (
	"errors"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/instance/operationlock"
	"github.com/lxc/incus/v7/internal/server/sys"
	"github.com/lxc/incus/v7/shared/util"
)

// TestIssue179StatefulSnapshotRunState checks that a stateful snapshot gives the guest back the run state it had before the state save.
func TestIssue179StatefulSnapshotRunState(t *testing.T) {
	for _, status := range []string{"paused", "running"} {
		t.Run(status, func(t *testing.T) {
			d, model := newIssue63Fixture(t, false)
			d.dbType = instancetype.VM
			err := os.MkdirAll(d.Path(), 0o700)
			if err != nil {
				t.Fatal(err)
			}

			d.expandedConfig["migration.stateful"] = "true"
			d.localConfig["volatile.vm.definition"] = "pc"
			d.state.OS = &sys.OS{}

			monitor, err := d.qmpConnect()
			if err != nil {
				t.Fatal(err)
			}

			// End the clock resync before its retry would load the instance from the missing database.
			logs := &issue163Log{Logger: d.logger, resynced: make(chan struct{}), stop: func() {
				_ = os.Remove(d.monitorPath())
				monitor.Disconnect()
			}}
			d.logger = logs

			model.mu.Lock()
			model.status = status
			model.beforeReply = func(command bug107Command) bool {
				model.mu.Lock()
				defer model.mu.Unlock()

				switch command.Execute {
				case "migrate":
					model.migration = "completed"
					model.stateSaved()
				case "cont":
					model.status = "running"
				case "stop":
					model.status = "paused"
				}

				return true
			}

			model.mu.Unlock()

			// The move refuses snapshot changes, so snapshotCommon fails right after the completed state save.
			_, err = operationlock.CreateMove(d.Project().Name, d.Name(), nil)
			if err != nil {
				t.Fatal(err)
			}

			err = d.Snapshot("s1", time.Time{}, true)
			if !errors.Is(err, operationlock.ErrSnapshotsLocked) {
				t.Errorf("Expected the snapshot's own error, got %v", err)
			}

			if util.PathExists(d.StatePath()) {
				t.Error("The state file was left behind")
			}

			commands := issue63Commands(model)
			migrateAt := slices.IndexFunc(commands, func(c bug107Command) bool { return c.Execute == "migrate" })
			after := []string{}
			for _, command := range commands[migrateAt+1:] {
				if command.Execute == "cont" || command.Execute == "stop" {
					after = append(after, command.Execute)
				}
			}

			want := []string{"cont"}
			if status == "paused" {
				want = append(want, "stop")
			}

			if migrateAt < 0 || !slices.Equal(after, want) {
				t.Errorf("Run state commands after the save = %v, want %v", after, want)
			}

			model.mu.Lock()
			final := model.status
			inactive := []string{}
			for name, node := range model.nodes {
				if node.inactive {
					inactive = append(inactive, name)
				}
			}

			model.mu.Unlock()

			if final != status {
				t.Errorf("Run state after the snapshot = %q, want %q", final, status)
			}

			if len(inactive) != 0 {
				t.Errorf("Nodes still inactive after the snapshot: %v", inactive)
			}

			// Only a running guest gets its clock resynced, a paused one gets it at its resume.
			if status == "running" {
				select {
				case <-logs.resynced:
				case <-time.After(5 * time.Second):
					t.Error("The guest clock wasn't resynced after the resume")
				}
			} else {
				select {
				case <-logs.resynced:
					t.Error("The clock of a guest that stays paused was resynced")
				case <-time.After(100 * time.Millisecond):
				}
			}
		})
	}
}
