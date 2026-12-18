package drivers

import (
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/instance/operationlock"
	"github.com/lxc/incus/v7/internal/server/sys"
	"github.com/lxc/incus/v7/shared/logger"
	"github.com/lxc/incus/v7/shared/util"
)

const (
	// issue163ResyncMessage is logged by the clock resync after a resume while the guest agent is offline.
	issue163ResyncMessage = "Failed to advertise vsock address to instance agent"

	// issue163RemoveWarning is the warning of a state file that couldn't be removed.
	issue163RemoveWarning = "Failed removing state file after stateful snapshot"

	// issue163ResumeWarning is the warning of a guest that couldn't be resumed.
	issue163ResumeWarning = "Failed resuming instance after stateful snapshot"
)

// issue163Log records the cleanup warnings of a VM and ends its clock resync before the retry would need a database.
type issue163Log struct {
	logger.Logger

	mu       sync.Mutex
	warnings []string
	stop     func()
	resynced chan struct{}
	once     sync.Once
}

// Warn records the cleanup warnings.
func (l *issue163Log) Warn(message string, _ ...logger.Ctx) {
	if message != issue163RemoveWarning && message != issue163ResumeWarning {
		return
	}

	l.mu.Lock()
	defer l.mu.Unlock()

	l.warnings = append(l.warnings, message)
}

// Debug ends the monitor when the clock resync first fails, so its retry can't reconnect and load the instance.
func (l *issue163Log) Debug(message string, _ ...logger.Ctx) {
	if message != issue163ResyncMessage {
		return
	}

	l.once.Do(func() {
		l.stop()
		close(l.resynced)
	})
}

// logged returns the cleanup warnings recorded so far.
func (l *issue163Log) logged() []string {
	l.mu.Lock()
	defer l.mu.Unlock()

	return slices.Clone(l.warnings)
}

// TestIssue163FailedStatefulSnapshot checks that a failed stateful snapshot removes its state file and resumes only a guest its own completed save paused.
func TestIssue163FailedStatefulSnapshot(t *testing.T) {
	cases := []struct {
		name     string
		status   string   // Run state before the snapshot.
		outcome  string   // How the state save ends: completed, failed or refused.
		removal  bool     // A non-empty directory replaces the saved state file, so its removal fails.
		failCont bool     // QEMU refuses to resume the guest.
		warnings []string // Expected cleanup warnings.
	}{
		{name: "snapshot-fails", status: "running", outcome: "completed"},
		{name: "save-fails-running", status: "running", outcome: "failed"},
		{name: "save-fails-paused", status: "paused", outcome: "failed"},
		{name: "save-refused-postmigrate", status: "postmigrate", outcome: "refused"},
		{name: "removal-fails", status: "running", outcome: "completed", removal: true, warnings: []string{issue163RemoveWarning}},
		{name: "resume-fails", status: "running", outcome: "completed", failCont: true, warnings: []string{issue163ResumeWarning}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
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

			logs := &issue163Log{Logger: d.logger, resynced: make(chan struct{}), stop: func() {
				// With the socket gone, the resync's reconnect fails once the cached monitor is dropped.
				_ = os.Remove(d.monitorPath())
				monitor.Disconnect()
				if tc.outcome != "completed" || tc.failCont {
					t.Error("The guest clock was resynced without a successful resume")
				}
			}}
			d.logger = logs

			statePath := d.StatePath()
			savedFile := false
			fileAtResume := false

			model.mu.Lock()
			model.status = tc.status
			if tc.outcome == "refused" {
				// The guest's state already went out in an earlier migration.
				model.migration = "completed"
				model.stateSaved()
				model.fail["migrate"] = errors.New("Can't migrate the vm that was paused due to previous migration")
			}

			if tc.failCont {
				model.fail["cont"] = errors.New("Injected resume failure")
			}

			model.beforeReply = func(command bug107Command) bool {
				model.mu.Lock()
				defer model.mu.Unlock()

				switch command.Execute {
				case "migrate":
					switch tc.outcome {
					case "failed":
						// QEMU puts the guest back in its earlier run state when the migration fails.
						model.migration = "failed"
						model.status = tc.status
					case "completed":
						model.migration = "completed"
						model.stateSaved()
						savedFile = util.PathExists(statePath)
						if tc.removal {
							// Keep the written state aside and leave a path that can't be removed.
							err := os.Rename(statePath, statePath+".saved")
							if err == nil {
								err = os.MkdirAll(filepath.Join(statePath, "keep"), 0o700)
							}

							if err != nil {
								t.Error(err)
							}
						}
					}

				case "cont":
					fileAtResume = util.PathExists(statePath)
				}

				return true
			}

			model.mu.Unlock()

			_, err = operationlock.CreateMove(d.Project().Name, d.Name(), nil)
			if err != nil {
				t.Fatal(err)
			}

			// The move refuses snapshot changes, so snapshotCommon fails right after the state save.
			_, errLocked := operationlock.ReserveSnapshotChange(d.Project().Name, d.Name())
			if errLocked == nil {
				t.Fatal("Expected the move to refuse snapshot changes")
			}

			err = d.Snapshot("s1", time.Time{}, true)

			resumes := issue63Count(model, "cont")
			model.mu.Lock()
			status := model.status
			nodeCount := len(model.nodes)
			inactive := []string{}
			for name, node := range model.nodes {
				if node.inactive {
					inactive = append(inactive, name)
				}
			}

			saved := savedFile
			atResume := fileAtResume
			model.mu.Unlock()

			switch tc.outcome {
			case "completed":
				if !errors.Is(err, operationlock.ErrSnapshotsLocked) || err.Error() != errLocked.Error() {
					t.Errorf("Expected the snapshot's own error %q, got %v", errLocked, err)
				}

				if !saved {
					t.Error("The state file didn't exist once the save completed")
				}

				if resumes != 1 {
					t.Errorf("Expected exactly one resume after the completed save, got %d", resumes)
				}

				if tc.removal {
					if !util.PathExists(filepath.Join(statePath, "keep")) {
						t.Error("Expected the state file removal to fail")
					}
				} else if atResume || util.PathExists(statePath) {
					t.Errorf("State file present at the resume: %v, after the snapshot: %v", atResume, util.PathExists(statePath))
				}

				if tc.failCont {
					if len(inactive) != nodeCount {
						t.Errorf("Expected all %d nodes to remain inactive after the refused resume, got %v", nodeCount, inactive)
					}
				} else if len(inactive) != 0 {
					t.Errorf("Nodes still inactive after the resume: %v", inactive)
				}

			default:
				want := "Failed saving state"
				if tc.outcome == "refused" {
					want = "Failed initializing state save"
				}

				if err == nil || !strings.Contains(err.Error(), want) {
					t.Errorf("Expected %q, got %v", want, err)
				}

				if resumes != 0 || status != tc.status {
					t.Errorf("A failed save must leave the guest as it was: %d resumes, status %q, want %q", resumes, status, tc.status)
				}

				if util.PathExists(statePath) {
					t.Error("The partial state file was left behind")
				}

				commands := issue63Commands(model)
				migrateAt := slices.IndexFunc(commands, func(c bug107Command) bool { return c.Execute == "migrate" })
				if tc.outcome == "refused" && slices.ContainsFunc(commands[migrateAt+1:], func(c bug107Command) bool { return c.Execute == "query-migrate" }) {
					t.Error("Waited for a migration QEMU refused to start")
				}
			}

			warnings := logs.logged()
			if !slices.Equal(warnings, tc.warnings) {
				t.Errorf("Expected the cleanup warnings %v, got %v", tc.warnings, warnings)
			}

			// Only a sent resume starts a clock resync, so only then wait for it.
			if tc.outcome == "completed" && !tc.failCont && resumes == 1 {
				select {
				case <-logs.resynced:
				case <-time.After(5 * time.Second):
					t.Error("The guest clock wasn't resynced after the resume")
				}
			} else {
				select {
				case <-logs.resynced:
					t.Error("The guest clock was resynced without a resume")
				default:
				}
			}
		})
	}
}
