package drivers

import (
	"context"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/internal/server/instance/operationlock"
	"github.com/lxc/incus/v7/shared/util"
)

// issue287Marker is the error of the trigger that rejects storing the stateful flag.
const issue287Marker = "issue287 stateful update rejected"

// TestIssue287StatefulStopFlagFailure checks that a stateful stop that can't store its flag drops the saved state and gives the guest back.
func TestIssue287StatefulStopFlagFailure(t *testing.T) {
	for _, status := range []string{"running", "paused"} {
		t.Run(status, func(t *testing.T) {
			d, model := newIssue344QemuFixture(t, "issue287-"+status, false, map[string]string{
				"limits.memory":          "1GiB",
				"migration.stateful":     "true",
				"volatile.vm.definition": "pc",
			})

			d.expandedDevices["root"]["size.state"] = "2GiB"
			err := os.MkdirAll(d.Path(), 0o700)
			if err != nil {
				t.Fatal(err)
			}

			statement := fmt.Sprintf("CREATE TRIGGER issue287_reject_stateful BEFORE UPDATE OF stateful ON instances WHEN NEW.id = %d AND NEW.stateful = 1 BEGIN SELECT RAISE(ABORT, '%s'); END", d.id, issue287Marker)
			err = d.state.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
				_, err := tx.Tx().ExecContext(ctx, statement)
				return err
			})
			if err != nil {
				t.Fatal(err)
			}

			monitor, err := d.qmpConnect()
			if err != nil {
				t.Fatal(err)
			}

			// End the clock resync before its retry would reload the instance.
			logs := &issue163Log{Logger: d.logger, resynced: make(chan struct{}), stop: func() {
				_ = os.Remove(d.monitorPath())
				monitor.Disconnect()
			}}
			d.logger = logs

			savedFile := false
			model.mu.Lock()
			model.addDisk(d.blockNodeName("root"), "file")
			model.status = status
			model.beforeReply = func(command bug107Command) bool {
				model.mu.Lock()
				defer model.mu.Unlock()

				switch command.Execute {
				case "migrate":
					model.migration = "completed"
					model.stateSaved()
					savedFile = util.PathExists(d.StatePath())
				case "cont":
					model.status = "running"
				case "stop":
					model.status = "paused"
				}

				return true
			}

			model.mu.Unlock()

			done := make(chan error, 1)
			go func() { done <- d.Stop(true) }()

			select {
			case err = <-done:
			case <-time.After(20 * time.Second):
				t.Fatal("The stateful stop didn't return")
			}

			if err == nil || !strings.Contains(err.Error(), issue287Marker) {
				t.Errorf("Expected the database error, got %v", err)
			}

			var stored bool
			err = d.state.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
				return tx.Tx().QueryRowContext(ctx, "SELECT stateful FROM instances WHERE id = ?", d.id).Scan(&stored)
			})
			if err != nil {
				t.Fatal(err)
			}

			if stored || d.IsStateful() {
				t.Errorf("Stateful flag stored %v, in memory %v, want both false", stored, d.IsStateful())
			}

			model.mu.Lock()
			saved := savedFile
			final := model.status
			inactive := []string{}
			for name, node := range model.nodes {
				if node.inactive {
					inactive = append(inactive, name)
				}
			}

			model.mu.Unlock()

			if !saved {
				t.Error("The state save didn't write its file")
			}

			if util.PathExists(d.StatePath()) {
				t.Error("The state file was left behind")
			}

			commands := issue63Commands(model)
			migrateAt := slices.IndexFunc(commands, func(c bug107Command) bool { return c.Execute == "migrate" })
			after := []string{}
			for _, command := range commands[migrateAt+1:] {
				if slices.Contains([]string{"cont", "stop", "quit"}, command.Execute) {
					after = append(after, command.Execute)
				}
			}

			want := []string{"cont"}
			if status == "paused" {
				want = append(want, "stop")
			}

			if migrateAt < 0 || !slices.Equal(after, want) {
				t.Errorf("Commands after the save = %v, want %v", after, want)
			}

			if final != status || len(inactive) != 0 {
				t.Errorf("Run state %q with inactive nodes %v, want %q with all nodes active", final, inactive, status)
			}

			if operationlock.Get(d.Project().Name, d.Name()) != nil {
				t.Error("The failed stop leaked its operation lock")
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
