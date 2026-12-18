package drivers

import (
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/internal/server/instance/operationlock"
	"github.com/lxc/incus/v7/shared/logger"
)

var errIssue503Failure = errors.New("Issue 503 injected failure")

type issue503Logger struct {
	logger.Logger
	terminal chan error
}

// Info signals only the recovery's terminal success message.
func (l *issue503Logger) Info(msg string, _ ...logger.Ctx) {
	if msg == "Adopted temporary migration snapshot recovery finished" {
		l.terminal <- nil
	}
}

// Error signals only the recovery's terminal error message.
func (l *issue503Logger) Error(msg string, args ...logger.Ctx) {
	if msg == "Failed recovering adopted temporary migration snapshots" {
		l.terminal <- fmt.Errorf("%s: %v", msg, args)
	}
}

type issue503Recovery struct {
	model    *bug107Monitor
	terminal chan error
	release  func()
	finished bool
	stopped  bool
}

func issue503Observe(t *testing.T, d *qemu, model *bug107Monitor) *issue503Recovery {
	t.Helper()

	r := &issue503Recovery{model: model, terminal: make(chan error, 1)}
	d.logger = &issue503Logger{Logger: d.logger, terminal: r.terminal}
	t.Cleanup(r.stop)
	return r
}

// stop releases test gates and makes unfinished recovery leave before fixture cleanup.
func (r *issue503Recovery) stop() {
	if r.release != nil {
		r.release()
	}

	if r.finished || r.stopped {
		return
	}

	r.stopped = true
	r.model.mu.Lock()
	for _, command := range []string{"query-block", "query-migrate", "query-block-jobs", "query-status", "block-commit"} {
		r.model.fail[command] = errIssue503Failure
	}

	r.model.mu.Unlock()
	select {
	case err := <-r.terminal:
		// Its outcome doesn't matter any more, only that it ended.
		_ = err
		r.finished = true
	case <-time.After(5 * time.Second):
		// The unmodified tip never starts a worker or emits a terminal message.
	}
}

func (r *issue503Recovery) wait(t *testing.T) error {
	t.Helper()

	select {
	case err := <-r.terminal:
		r.finished = true
		return err
	case <-time.After(10 * time.Second):
		r.stop()
		t.Fatal("Adopted snapshot recovery did not finish")
		return nil
	}
}

func issue503Fixture(t *testing.T) (*qemu, *bug107Monitor, *issue503Recovery) {
	t.Helper()

	d, model := newIssue63Fixture(t, true)
	d.expandedDevices["root"] = deviceConfig.Device{"type": "disk", "path": "/data"}
	model.mu.Lock()
	model.status = "running"
	model.normalize()
	model.write("root", 503)
	model.mu.Unlock()
	return d, model, issue503Observe(t, d, model)
}

func issue503NoCommands(t *testing.T, model *bug107Monitor, names ...string) {
	t.Helper()

	for _, name := range names {
		if issue63Count(model, name) != 0 {
			t.Errorf("Recovery issued forbidden command %q", name)
		}
	}
}

func issue503Merged(t *testing.T, d *qemu, model *bug107Monitor, wantStatus string) {
	t.Helper()

	root := d.blockNodeName("root")
	overlay := ephemeralSnapshotName(root)
	target := migrationNBDTarget(root)
	model.mu.Lock()
	base := model.nodes[root]
	merged := base != nil && base.written[503]
	device := model.devices["root"]
	overlayLeft := model.nodes[overlay] != nil
	targetLeft := model.nodes[target] != nil
	jobsLeft := len(model.jobs)
	status := model.status
	model.mu.Unlock()
	if !merged || device != root || overlayLeft || targetLeft || jobsLeft != 0 {
		t.Errorf("Incomplete recovery: merged=%v device=%q overlay=%v target=%v jobs=%d", merged, device, overlayLeft, targetLeft, jobsLeft)
	}

	if status != wantStatus {
		t.Errorf("Unexpected run state %q, expected %q", status, wantStatus)
	}

	if operationlock.Get(d.Project().Name, d.Name()) != nil {
		t.Error("Recovery reported completion before releasing its operation lock")
	}

	issue503NoCommands(t, model, "stop", "cont", "quit")
	commands := issue63Commands(model)
	commits := bug107Commands(commands, "block-commit")
	if len(commits) != 1 || commits[0].Arguments.Device != overlay || commits[0].Arguments.Base != root {
		t.Errorf("Expected one commit of %q into %q, got %#v", overlay, root, commits)
	}

	actions := bug107Commands(commands, "set-action")
	if len(actions) != 2 || actions[0].Arguments.Shutdown != "pause" || actions[1].Arguments.Shutdown != "poweroff" {
		t.Errorf("Expected adoption followed by restored poweroff, got %#v", actions)
	}

	deleted, verified, poweroff, last := -1, -1, -1, -1
	for i, command := range commands {
		if command.Execute != "ringbuf-read" {
			last = i
		}

		if command.Execute == "blockdev-del" && command.Arguments.NodeName == overlay {
			deleted = i
		}

		if command.Execute == "query-block" {
			verified = i
		}

		if command.Execute == "set-action" && command.Arguments.Shutdown == "poweroff" {
			poweroff = i
		}
	}

	if deleted < 0 || verified <= deleted || poweroff <= verified || poweroff != last {
		t.Errorf("Poweroff must follow deletion and final verification: deleted=%d verified=%d poweroff=%d last=%d", deleted, verified, poweroff, last)
	}
}

func TestIssue503Recovery(t *testing.T) {
	for _, tc := range []struct {
		name      string
		status    string
		migration string
	}{
		{name: "storage-transfer", status: "running", migration: "none"},
		{name: "earlier-completed", status: "running", migration: "completed"},
		{name: "paused", status: "paused", migration: "none"},
		{name: "suspended", status: "suspended", migration: "none"},
		{name: "io-error", status: "running", migration: "none"},
		{name: "paused-active", status: "paused", migration: "active"},
		{name: "pre-switchover", status: "finish-migrate", migration: "pre-switchover"},
		{name: "pause-action-fails", status: "running", migration: "none"},
		{name: "ready-mirror", status: "running", migration: "none"},
		{name: "failed-mirror", status: "running", migration: "none"},
		{name: "ready-commit", status: "running", migration: "none"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d, model, recovery := issue503Fixture(t)
			root := d.blockNodeName("root")
			overlay := ephemeralSnapshotName(root)
			target := migrationNBDTarget(root)
			wantStatus := tc.status
			model.mu.Lock()
			model.status = tc.status
			model.migration = tc.migration
			switch tc.name {
			case "io-error":
				wantStatus = "io-error"
				model.beforeReply = func(command bug107Command) bool {
					if command.Execute == "set-action" && command.Arguments.Shutdown == "pause" {
						model.mu.Lock()
						model.status = "io-error"
						model.mu.Unlock()
					}

					return true
				}

			case "paused-active":
				model.statusCancel = "paused"
			case "pre-switchover":
				wantStatus = "running"
			case "pause-action-fails":
				model.fail["set-action"] = errIssue503Failure
				model.beforeReply = func(command bug107Command) bool {
					if command.Execute == "set-action" && command.Arguments.Shutdown == "pause" {
						model.mu.Lock()
						delete(model.fail, "set-action")
						model.mu.Unlock()
					}

					return true
				}

			case "ready-mirror", "failed-mirror", "ready-commit":
				model.addDisk(target, "nbd")
				job := &bug107Job{top: overlay, base: target, status: "ready", ready: true}
				switch tc.name {
				case "failed-mirror":
					job.status = "concluded"
					job.ready = false
					job.err = "Input/output error"
					model.fail["block-job-cancel"] = errIssue503Failure
				case "ready-commit":
					job.base = root
				}

				model.jobs[overlay] = job
			}

			model.mu.Unlock()
			d.RegisterDevices()
			err := recovery.wait(t)
			if err != nil {
				t.Fatal(err)
			}

			issue503Merged(t, d, model, wantStatus)
			if tc.name == "paused-active" || tc.name == "pre-switchover" {
				if issue63Count(model, "migrate_cancel") != 1 {
					t.Error("Recovery did not cancel the abandoned state transfer exactly once")
				}

				issue63Order(t, model, "migrate_cancel", "query-status", "block-commit")
			} else {
				issue503NoCommands(t, model, "migrate_cancel")
			}

			if tc.name == "ready-mirror" || tc.name == "failed-mirror" || tc.name == "ready-commit" {
				issue63Order(t, model, "block-job-cancel", "blockdev-del", "block-commit")
				deletions := bug107Commands(issue63Commands(model), "blockdev-del")
				if len(deletions) < 1 || deletions[0].Arguments.NodeName != target {
					t.Error("Recovery did not remove the NBD target before recommitting")
				}
			}

			if tc.name == "failed-mirror" {
				issue63Order(t, model, "block-job-cancel", "job-dismiss", "block-commit")
			}
		})
	}
}

func TestIssue503RecoveryRefusals(t *testing.T) {
	for _, tc := range []struct {
		name      string
		status    string
		migration string
	}{
		{name: "busy", status: "running", migration: "active"},
		{name: "postmigrate", status: "postmigrate", migration: "active"},
		{name: "inmigrate", status: "inmigrate", migration: "active"},
		{name: "unsupported-status/device", status: "running", migration: "device"},
		{name: "unsupported-status/postcopy", status: "running", migration: "postcopy-active"},
		{name: "unsupported-status/colo", status: "running", migration: "colo"},
		{name: "unsupported-status/unknown", status: "running", migration: "issue503-unknown"},
		{name: "cancel-unconfirmed", status: "finish-migrate", migration: "pre-switchover"},
		{name: "cancel-completed", status: "finish-migrate", migration: "pre-switchover"},
		{name: "commit-fails", status: "running", migration: "none"},
		{name: "final-discovery-fails", status: "running", migration: "none"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d, model, recovery := issue503Fixture(t)
			root := d.blockNodeName("root")
			overlay := ephemeralSnapshotName(root)
			var foreign *operationlock.InstanceOperation
			if tc.name == "busy" {
				var err error
				foreign, err = operationlock.Create(d.Project().Name, d.Name(), nil, operationlock.ActionMigrate, false, false)
				if err != nil {
					t.Fatal(err)
				}
			}

			model.mu.Lock()
			model.status = tc.status
			model.migration = tc.migration
			switch tc.name {
			case "cancel-unconfirmed":
				model.beforeReply = func(command bug107Command) bool {
					if command.Execute == "migrate_cancel" {
						model.mu.Lock()
						model.fail["query-migrate"] = errIssue503Failure
						model.mu.Unlock()
					}

					return true
				}

			case "cancel-completed":
				// A transfer that completes while being cancelled may have been handed over.
				model.migrationCancel = "completed"
			case "commit-fails":
				model.fail["block-commit"] = errIssue503Failure
			case "final-discovery-fails":
				model.beforeReply = func(command bug107Command) bool {
					if command.Execute == "blockdev-del" && command.Arguments.NodeName == overlay {
						model.mu.Lock()
						model.fail["query-block"] = errIssue503Failure
						model.mu.Unlock()
					}

					return true
				}
			}

			model.mu.Unlock()
			d.RegisterDevices()
			err := recovery.wait(t)
			if err == nil {
				t.Fatal("Recovery did not report its refusal")
			}

			if operationlock.Get(d.Project().Name, d.Name()) != foreign {
				t.Error("Recovery leaked its lock or changed the foreign lock")
			}

			actions := bug107Commands(issue63Commands(model), "set-action")
			if len(actions) != 1 || actions[0].Arguments.Shutdown != "pause" {
				t.Errorf("Refused recovery changed the shutdown protection: %#v", actions)
			}

			issue503NoCommands(t, model, "stop", "cont", "quit")
			if tc.name == "cancel-unconfirmed" || tc.name == "cancel-completed" {
				if issue63Count(model, "migrate_cancel") != 1 {
					t.Error("Test did not reach cancellation")
				}
			} else {
				issue503NoCommands(t, model, "migrate_cancel")
			}

			if tc.name != "commit-fails" && tc.name != "final-discovery-fails" {
				issue503NoCommands(t, model, "block-job-cancel", "block-commit", "blockdev-del")
			}

			model.mu.Lock()
			node := model.nodes[overlay]
			retained := node != nil && node.written[503] && model.devices["root"] == overlay
			base := model.nodes[root]
			merged := base != nil && base.written[503] && model.devices["root"] == root
			model.mu.Unlock()
			if tc.name == "final-discovery-fails" {
				if node != nil || !merged {
					t.Error("Test did not reach verification after the overlay was committed and removed")
				}
			} else if !retained {
				t.Error("Refused recovery discarded the overlay or its guest write")
			}

			if tc.name == "commit-fails" && issue63Count(model, "block-commit") == 0 {
				t.Error("Test did not reach the failing commit")
			}

			// The merge's own refusal names the disk whose guest writes stay in its snapshot.
			if tc.name == "commit-fails" && !strings.Contains(err.Error(), "Guest writes remain") {
				t.Errorf("Recovery didn't report the merge's refusal: %v", err)
			}
		})
	}
}

func TestIssue503RegisterDevicesReturns(t *testing.T) {
	d, model, recovery := issue503Fixture(t)
	held := make(chan struct{}, 1)
	release := make(chan struct{})
	var releaseOnce sync.Once
	recovery.release = func() { releaseOnce.Do(func() { close(release) }) }
	model.mu.Lock()
	model.beforeReply = func(command bug107Command) bool {
		if command.Execute == "block-commit" {
			select {
			case held <- struct{}{}:
			default:
			}

			<-release
		}

		return true
	}

	model.mu.Unlock()
	returned := make(chan struct{})
	go func() {
		d.RegisterDevices()
		close(returned)
	}()

	t.Cleanup(func() {
		recovery.stop()
		select {
		case <-returned:
		case <-time.After(5 * time.Second):
			t.Error("RegisterDevices did not return during cleanup")
		}
	})

	select {
	case <-held:
	case <-time.After(5 * time.Second):
		t.Fatal("Recovery did not reach the blocked commit")
	}

	select {
	case <-returned:
	case <-time.After(5 * time.Second):
		t.Fatal("RegisterDevices waited for the recovery")
	}

	op := operationlock.Get(d.Project().Name, d.Name())
	if op == nil || string(op.Action()) != "recover_migration" {
		t.Fatalf("Recovery did not hold its own operation lock: %v", op)
	}

	select {
	case err := <-recovery.terminal:
		recovery.finished = true
		t.Fatalf("Recovery reported completion while its commit reply was held: %v", err)
	default:
	}

	recovery.release()
	err := recovery.wait(t)
	if err != nil {
		t.Fatal(err)
	}

	issue503Merged(t, d, model, "running")
}
