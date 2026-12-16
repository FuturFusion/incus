package drivers

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	clusterConfig "github.com/lxc/incus/v7/internal/server/cluster/config"
	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/operationlock"
	localMigration "github.com/lxc/incus/v7/internal/server/migration"
	"github.com/lxc/incus/v7/internal/server/mirror"
	"github.com/lxc/incus/v7/internal/server/sys"
	"github.com/lxc/incus/v7/shared/revert"
)

var errBug109Primed = errors.New("BUG-109 migration send primed")

// bug109Discard stands in for the state connection to the target.
type bug109Discard struct{}

func (bug109Discard) Read([]byte) (int, error) { return 0, io.EOF }

func (bug109Discard) Write(p []byte) (int, error) { return len(p), nil }

func (bug109Discard) Close() error { return nil }

// newBug109Fixture returns a running live-migratable VM whose migration can go past the storage transfer.
func newBug109Fixture(t *testing.T) (*qemu, *bug107Monitor) {
	t.Helper()

	d, model := newIssue63Fixture(t, false)

	cluster, cleanup := db.NewTestCluster(t)
	t.Cleanup(cleanup)

	err := cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		config, err := clusterConfig.Load(ctx, tx)
		if err != nil {
			return err
		}

		d.state.GlobalConfig = config
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}

	d.state.DB = &db.DB{Cluster: cluster}
	d.state.OS = &sys.OS{}
	d.expandedConfig["migration.stateful"] = "true"
	d.localConfig["volatile.vm.definition"] = "pc-q35-10.0"

	model.mu.Lock()
	model.status = "running"
	model.mu.Unlock()

	return d, model
}

// bug109Prime runs MigrateSend with arguments decoded from JSON until its first connection wait.
func bug109Prime(t *testing.T, d *qemu, encoded string) (bool, error) {
	t.Helper()

	args := instance.MigrateSendArgs{}
	err := json.Unmarshal([]byte(encoded), &args)
	if err != nil {
		t.Fatal(err)
	}

	called := false
	args.FilesystemConn = func(context.Context) (io.ReadWriteCloser, error) {
		called = true
		return nil, errBug109Primed
	}

	err = d.MigrateSend(args)
	return called, err
}

// bug109Run runs fn and plays the QEMU exit and stop hook once fn quits QEMU.
func bug109Run(t *testing.T, d *qemu, model *bug107Monitor, fn func() error) error {
	t.Helper()

	monitor, err := d.qmpConnect()
	if err != nil {
		t.Fatal(err)
	}

	done := make(chan error, 1)
	go func() { done <- fn() }()

	deadline := time.After(20 * time.Second)
	for {
		select {
		case err = <-done:
			return err
		case <-model.quit:
			_ = os.Remove(d.monitorPath())
			_ = os.Remove(d.pidFilePath())
			monitor.Disconnect()
			op := operationlock.Get(d.Project().Name, d.Name())
			if op != nil {
				op.Done(nil)
			}

		case <-deadline:
			_ = os.Remove(d.monitorPath())
			monitor.Disconnect()
			t.Fatal("Timed out waiting for the code under test")
		}
	}
}

// bug109After returns the commands named name sent after the first command named after.
func bug109After(model *bug107Monitor, after string, name string) int {
	count := 0
	seen := false
	for _, command := range issue63Commands(model) {
		if command.Execute == after {
			seen = true
			continue
		}

		if seen && command.Execute == name {
			count++
		}
	}

	return count
}

// bug109LastShutdownAction returns the last shutdown action set.
func bug109LastShutdownAction(model *bug107Monitor) string {
	actions := bug107Commands(issue63Commands(model), "set-action")
	if len(actions) == 0 {
		return ""
	}

	return actions[len(actions)-1].Arguments.Shutdown
}

// bug109PausedMirror registers a local state mirror the migration paused and returns its persistent file.
func bug109PausedMirror(t *testing.T, d *qemu) string {
	t.Helper()

	local := filepath.Join(d.RunPath(), "bug109")
	persistent := t.TempDir()
	err := os.MkdirAll(local, 0o700)
	if err != nil {
		t.Fatal(err)
	}

	err = mirror.Start(local, persistent, func(string) bool { return true })
	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() { _ = mirror.Stop(local) })

	err = mirror.Pause(d.RunPath())
	if err != nil {
		t.Fatal(err)
	}

	err = os.WriteFile(filepath.Join(local, "state"), []byte("after pause"), 0o600)
	if err != nil {
		t.Fatal(err)
	}

	return filepath.Join(persistent, "state")
}

// TestBug109CrossServerHandOver checks what the source of a cross-server live migration does once its state went out.
func TestBug109CrossServerHandOver(t *testing.T) {
	bug107FakeQemuImg(t)

	for _, mode := range []string{"move", "move-ephemeral", "copy"} {
		t.Run(mode, func(t *testing.T) {
			d, model := newBug109Fixture(t)
			d.ephemeral = mode == "move-ephemeral"

			// The move intent comes as JSON so this test builds against code that predates it.
			// A move primed first must not leave its intent behind for a later copy.
			intent := `{"Live":true,"Move":true}`
			if mode == "copy" {
				intent = `{"Live":true,"Move":false}`
			}

			for _, encoded := range []string{`{"Live":true,"Move":true}`, intent} {
				called, err := bug109Prime(t, d, encoded)
				if !called || !errors.Is(err, errBug109Primed) {
					t.Fatalf("Priming the migration send returned %v (connection requested: %t)", err, called)
				}
			}

			// Every source has a paused state mirror, only one that stays alive here may resume it.
			mirrored := bug109PausedMirror(t, d)

			// A copied source must resume its state mirror before its guest, keep what it wrote by the guest resume.
			atResume := ""
			if mode == "copy" {
				model.mu.Lock()
				model.beforeReply = func(command bug107Command) bool {
					if command.Execute != "cont" {
						return true
					}

					data, err := os.ReadFile(mirrored)
					state := string(data)
					if err != nil {
						state = err.Error()
					}

					model.mu.Lock()
					atResume = state
					model.mu.Unlock()

					return true
				}

				model.mu.Unlock()
			}

			source, target := net.Pipe()
			t.Cleanup(func() {
				_ = source.Close()
				_ = target.Close()
			})

			err := target.SetWriteDeadline(time.Now().Add(10 * time.Second))
			if err != nil {
				t.Fatal(err)
			}

			go func() { _, _ = target.Write([]byte("NBDMAGIC")) }()

			pool := &bug107Pool{check: func() error { return nil }}
			committed := false
			err = bug109Run(t, d, model, func() error {
				return d.migrateSendLive(context.Background(), pool, "", "", 64*1024*1024, source, nil, bug109Discard{}, nil, &localMigration.VolumeSourceArgs{}, false, &committed)
			})
			if err != nil {
				t.Fatalf("Migration send failed: %v", err)
			}

			conts := bug109After(model, "migrate-continue", "cont")
			quits := bug109After(model, "migrate-continue", "quit")
			switch mode {
			case "move":
				if conts != 0 || quits != 1 || !committed {
					t.Errorf("Moved source: %d resumes, %d stops, committed %t; want it stopped and never resumed", conts, quits, committed)
				}

				// The fixture doesn't run the stop hook, so any write here came from a resume at the hand-over.
				_, err := os.ReadFile(mirrored)
				if !os.IsNotExist(err) {
					t.Errorf("Moved source resumed its state mirror at the hand-over: %v", err)
				}

			case "move-ephemeral":
				if conts != 0 || quits != 0 || !committed {
					t.Errorf("Moved ephemeral source: %d resumes, %d stops, committed %t; want it kept paused", conts, quits, committed)
				}

				if bug109LastShutdownAction(model) != "poweroff" {
					t.Errorf("Moved ephemeral source keeps shutdown action %q", bug109LastShutdownAction(model))
				}

				data, err := os.ReadFile(mirrored)
				if err != nil || string(data) != "after pause" {
					t.Errorf("Moved ephemeral source didn't resume its own state mirror: %q, %v", data, err)
				}

			case "copy":
				// The move intent stays false for every caller until the API sets it: a live copy still resumes its source.
				if conts != 1 || quits != 0 || committed {
					t.Errorf("Copied source: %d resumes, %d stops, committed %t; want it resumed", conts, quits, committed)
				}

				// The guest keeps running here, so its state must keep reaching its own volume.
				data, err := os.ReadFile(mirrored)
				if err != nil || string(data) != "after pause" {
					t.Errorf("Copied source didn't resume its own state mirror: %q, %v", data, err)
				}

				model.mu.Lock()
				state := atResume
				model.mu.Unlock()

				if state != "after pause" {
					t.Errorf("Copied source resumed its guest before its state mirror, which held %q then", state)
				}

				// Changes made after the hand-over must keep reaching the instance volume.
				err = os.WriteFile(filepath.Join(d.RunPath(), "bug109", "state"), []byte("after copy"), 0o600)
				if err != nil {
					t.Fatal(err)
				}

				deadline := time.Now().Add(10 * time.Second)
				for {
					data, err = os.ReadFile(mirrored)
					if err == nil && string(data) == "after copy" {
						break
					}

					if time.Now().After(deadline) {
						t.Fatalf("Copied source didn't mirror its later state: %q, %v", data, err)
					}

					time.Sleep(10 * time.Millisecond)
				}
			}
		})
	}
}

// TestIssue508StateSaveCapabilities checks that a state save never inherits the switchover pause of a live migration.
func TestIssue508StateSaveCapabilities(t *testing.T) {
	bug107FakeQemuImg(t)

	for _, mode := range []string{"fresh", "after-copy", "capability-rejected"} {
		t.Run(mode, func(t *testing.T) {
			d, model := newBug109Fixture(t)

			if mode == "after-copy" {
				called, err := bug109Prime(t, d, `{"Live":true,"Move":false}`)
				if !called || !errors.Is(err, errBug109Primed) {
					t.Fatalf("Priming the migration send returned %v (connection requested: %t)", err, called)
				}

				source, target := net.Pipe()
				t.Cleanup(func() {
					_ = source.Close()
					_ = target.Close()
				})

				err = target.SetWriteDeadline(time.Now().Add(10 * time.Second))
				if err != nil {
					t.Fatal(err)
				}

				go func() { _, _ = target.Write([]byte("NBDMAGIC")) }()

				pool := &bug107Pool{check: func() error { return nil }}
				committed := false
				err = bug109Run(t, d, model, func() error {
					return d.migrateSendLive(context.Background(), pool, "", "", 64*1024*1024, source, nil, bug109Discard{}, nil, &localMigration.VolumeSourceArgs{}, false, &committed)
				})
				if err != nil {
					t.Fatalf("Live copy failed: %v", err)
				}
			}

			// The fake completes the save whatever its capabilities, so an inherited pause fails a check rather than hanging.
			rejected := errors.New("Injected issue 508 capability rejection")
			model.mu.Lock()
			before := len(model.migrations)
			livePause := before > 0 && model.migrations[0].capabilities["pause-before-switchover"]
			model.migration = ""
			model.status = "running"
			if mode == "capability-rejected" {
				model.fail["migrate-set-capabilities"] = rejected
			}

			model.beforeReply = func(command bug107Command) bool {
				model.mu.Lock()
				defer model.mu.Unlock()

				switch command.Execute {
				case "migrate-set-capabilities":
					// Only the first capability change of the save is refused.
					delete(model.fail, "migrate-set-capabilities")
				case "migrate":
					model.migration = "completed"
					model.status = "postmigrate"
				}

				return true
			}

			model.mu.Unlock()

			// The live copy itself still needs the pause for its hand-over.
			if mode == "after-copy" && (before != 1 || !livePause) {
				t.Fatalf("Live copy ran %d migrations, the first with switchover pause %t; want one with the pause", before, livePause)
			}

			monitor, err := d.qmpConnect()
			if err != nil {
				t.Fatal(err)
			}

			saved := make(chan error, 1)
			go func() { saved <- d.saveState(monitor) }()

			select {
			case err = <-saved:
			case <-time.After(10 * time.Second):
				t.Error("The state save didn't return")

				// The monitor disconnect ends the wait.
				monitor.Disconnect()
				select {
				case err = <-saved:
				case <-time.After(10 * time.Second):
					t.Fatal("The state save didn't return after the monitor disconnect")
				}
			}

			model.mu.Lock()
			saves := len(model.migrations) - before
			savePause := saves > 0 && model.migrations[len(model.migrations)-1].capabilities["pause-before-switchover"]
			model.mu.Unlock()

			if mode == "capability-rejected" {
				if err == nil || !strings.Contains(err.Error(), rejected.Error()) || saves != 0 {
					t.Errorf("Save after a refused capability change returned %v with %d migrations; want the refusal and none", err, saves)
				}

				return
			}

			if err != nil || saves != 1 || savePause {
				t.Errorf("State save returned %v with %d migrations, switchover pause %t; want one completed save without the pause", err, saves, savePause)
			}
		})
	}
}

// TestBug109SettleAfterContinue checks a cluster move whose state transfer fails or gets cancelled after the final release.
func TestBug109SettleAfterContinue(t *testing.T) {
	for _, mode := range []string{"completed", "completed-on-cancel", "continue-error-completed", "cancelled", "unknown"} {
		t.Run(mode, func(t *testing.T) {
			d, model := newBug109Fixture(t)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			model.mu.Lock()
			switch mode {
			case "completed-on-cancel":
				model.migrationContinue = "device"
				model.migrationCancel = "completed"
				model.statusCancel = "postmigrate"
			case "continue-error-completed":
				// The continue reply gets lost while QEMU goes on and completes.
				model.fail["migrate-continue"] = errors.New("Injected lost reply")
				model.migrationCancel = "completed"
				model.statusCancel = "postmigrate"
			case "cancelled":
				model.migrationContinue = "device"
			case "unknown":
				model.migrationContinue = "device"
				model.migrationCancel = "cancelling"
				model.statusCancel = "paused"
			}

			model.beforeReply = func(command bug107Command) bool {
				switch command.Execute {
				case "migrate-continue":
					// The target's result or a dropped control connection ends the wait for completion.
					if mode != "completed" && mode != "continue-error-completed" {
						cancel()
					}

				case "migrate_cancel":
					if mode == "unknown" {
						model.mu.Lock()
						model.fail["query-migrate"] = errors.New("Injected monitor failure")
						model.mu.Unlock()
					}
				}

				return true
			}

			model.mu.Unlock()

			pool := &bug107Pool{check: func() error { return nil }}
			committed := false
			err := bug109Run(t, d, model, func() error {
				return d.migrateSendLive(ctx, pool, "source", "", 0, nil, nil, bug109Discard{}, nil, &localMigration.VolumeSourceArgs{}, false, &committed)
			})

			conts := bug109After(model, "migrate-continue", "cont")
			quits := bug109After(model, "migrate-continue", "quit")
			switch mode {
			case "completed", "completed-on-cancel", "continue-error-completed":
				if err != nil || !committed || quits != 1 || conts != 0 {
					t.Errorf("Handed-over cluster move: err %v, committed %t, %d stops, %d resumes; want it committed and stopped", err, committed, quits, conts)
				}

			case "cancelled":
				// QEMU resumed the guest itself, the rollback stays as it was.
				if err == nil || committed || quits != 0 {
					t.Errorf("Cancelled cluster move: err %v, committed %t, %d stops; want a failed migration", err, committed, quits)
				}

			case "unknown":
				if err == nil || committed || quits != 0 || conts != 0 {
					t.Errorf("Unknown cluster move: err %v, committed %t, %d stops, %d resumes; want it left as it is", err, committed, quits, conts)
				}

				if err != nil && !strings.Contains(err.Error(), "outcome unknown") {
					t.Errorf("Unknown outcome reported as %v", err)
				}
			}
		})
	}
}

// TestBug109MigrationSendResult checks that an unknown outcome wins over the first error and cancellation.
func TestBug109MigrationSendResult(t *testing.T) {
	controlErr := errors.New("Injected control failure")
	unknownErr := fmt.Errorf("%w: state transfer failed", errMigrationOutcomeUnknown)
	tests := []struct {
		name       string
		firstErr   error
		unknownErr error
		cancelled  bool
	}{
		{name: "control-first", firstErr: controlErr, unknownErr: unknownErr, cancelled: true},
		{name: "unknown-first", firstErr: unknownErr, unknownErr: unknownErr, cancelled: true},
		{name: "normal-failure", firstErr: controlErr},
		{name: "stopped", firstErr: controlErr, cancelled: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			d, _ := newIssue63Fixture(t, false)
			op, err := operationlock.Create(d.Project().Name, d.Name(), nil, operationlock.ActionMigrate, false, false)
			if err != nil {
				t.Fatal(err)
			}

			d.volatileSetPersistDisable = true
			reverted := false
			reverter := revert.New()
			reverter.Add(func() { reverted = true })

			err = d.finishMigrationSend(op, reverter, tt.firstErr, false, tt.unknownErr, tt.cancelled)
			reverter.Fail()

			wantReverted := tt.unknownErr == nil
			if reverted != wantReverted {
				t.Errorf("Outer rollback ran: %t, want %t", reverted, wantReverted)
			}

			if d.volatileSetPersistDisable {
				t.Error("Migration result left volatile persistence disabled")
			}

			if operationlock.Get(d.Project().Name, d.Name()) != nil {
				t.Error("Migration result leaked its operation lock")
			}

			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()

			opErr := op.Wait(ctx)
			if opErr != err {
				t.Errorf("Operation reported %v, want returned error %v", opErr, err)
			}

			switch {
			case tt.unknownErr != nil:
				if !errors.Is(err, errMigrationOutcomeUnknown) {
					t.Errorf("Unknown outcome lost its sentinel: %v", err)
				}

				want := "The live migration's outcome could not be established. The source instance was left as it is, and this migration will not automatically resume it. After ensuring that the target does not run the instance, use a forced stop if needed to end the source QEMU. Start the source only after its disk data has been verified or recovered; a forced stop deletes an ephemeral instance: " + unknownErr.Error()
				if err == nil || err.Error() != want {
					t.Errorf("Unknown outcome reported %v, want %q", err, want)
				}

			case tt.cancelled:
				if err == nil || err.Error() != "Instance stopped during the live migration" {
					t.Errorf("Stopped migration reported %v", err)
				}

			default:
				if err != tt.firstErr {
					t.Errorf("Migration failure changed from %v to %v", tt.firstErr, err)
				}
			}
		})
	}
}

// TestBug109SettleEndsStateStream checks that only an observed cancellation ends the local state stream.
func TestBug109SettleEndsStateStream(t *testing.T) {
	for _, job := range []string{"active", "completed"} {
		t.Run(job, func(t *testing.T) {
			d, model := newIssue63Fixture(t, false)
			model.mu.Lock()
			model.migration = job
			model.migrationCancel = "cancelling"
			model.statusCancel = "paused"
			queries := 0
			model.beforeReply = func(command bug107Command) bool {
				if command.Execute == "query-migrate" {
					model.mu.Lock()
					queries++
					if queries == 3 {
						// Fail promptly if the callback was omitted instead of waiting for the poll budget.
						model.fail["query-migrate"] = errors.New("State stream did not end")
					}

					model.mu.Unlock()
				}

				return true
			}

			model.mu.Unlock()

			monitor, err := d.qmpConnect()
			if err != nil {
				t.Fatal(err)
			}

			ended := 0
			outcome := ""
			err = bug109Run(t, d, model, func() error {
				outcome = d.settleOutgoingMigration(monitor, func() {
					ended++
					if issue63Count(model, "migrate_cancel") != 1 || issue63Count(model, "query-migrate") == 0 {
						t.Error("State stream ended before cancellation was requested and observed")
					}

					model.mu.Lock()
					if model.migration != "cancelling" {
						t.Errorf("State stream ended while migration was %q", model.migration)
					}

					model.migration = "cancelled"
					model.status = "running"
					model.mu.Unlock()
				})
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}

			wantOutcome := "cancelled"
			wantEnded := 1
			if job == "completed" {
				wantOutcome = "completed"
				wantEnded = 0
			}

			if outcome != wantOutcome || ended != wantEnded {
				t.Errorf("Settled to %q with %d stream closes, want %q with %d", outcome, ended, wantOutcome, wantEnded)
			}

			if issue63Count(model, "migrate_cancel") != 1 {
				t.Error("Settlement did not issue exactly one cancellation")
			}
		})
	}
}

// TestBug109ShutdownHandedOver checks that a guest whose state went out is stopped at once, without a powerdown.
func TestBug109ShutdownHandedOver(t *testing.T) {
	d, model := newBug109Fixture(t)
	model.mu.Lock()
	model.status = "postmigrate"
	model.mu.Unlock()

	err := bug109Run(t, d, model, func() error {
		return d.Shutdown(2 * time.Second)
	})
	if err != nil {
		t.Errorf("Shutdown failed: %v", err)
	}

	if issue63Count(model, "cont") != 0 || issue63Count(model, "system_powerdown") != 0 || issue63Count(model, "quit") != 1 {
		t.Errorf("Shutdown of a handed-over guest: %d resumes, %d powerdowns, %d stops; want a stop only", issue63Count(model, "cont"), issue63Count(model, "system_powerdown"), issue63Count(model, "quit"))
	}

	if operationlock.Get(d.Project().Name, d.Name()) != nil {
		t.Error("Shutdown leaked its operation lock")
	}
}

// TestBug109LiveSendHandedOver checks that only a guest whose state went out is refused another live migration.
func TestBug109LiveSendHandedOver(t *testing.T) {
	for _, status := range []string{"postmigrate", "paused", "running"} {
		t.Run(status, func(t *testing.T) {
			d, model := newBug109Fixture(t)
			model.mu.Lock()
			model.status = status
			model.mu.Unlock()

			called, err := bug109Prime(t, d, `{"Live":true}`)
			if status == "postmigrate" {
				if called || err == nil || !strings.Contains(err.Error(), "post-migration state") {
					t.Errorf("Live send of a handed-over guest returned %v (connection requested: %t); want a refusal", err, called)
				}
			} else if !called || !errors.Is(err, errBug109Primed) {
				t.Errorf("Live send of a %s guest returned %v (connection requested: %t); want it to go on", status, err, called)
			}

			if issue63Count(model, "cont") != 0 {
				t.Error("Live send resumed the guest")
			}

			if operationlock.Get(d.Project().Name, d.Name()) != nil {
				t.Error("Live send leaked its operation lock")
			}
		})
	}
}

// TestBug109ResumeHandedOver checks that the rollback's resume leaves a guest whose state went out paused.
func TestBug109ResumeHandedOver(t *testing.T) {
	d, model := newBug109Fixture(t)
	model.mu.Lock()
	model.status = "postmigrate"
	model.mu.Unlock()

	monitor, err := d.qmpConnect()
	if err != nil {
		t.Fatal(err)
	}

	err = d.resumeGuest(monitor)
	if err != nil || issue63Count(model, "cont") != 0 {
		t.Errorf("Rollback resume of a handed-over guest: err %v, %d resumes; want it left paused", err, issue63Count(model, "cont"))
	}
}
