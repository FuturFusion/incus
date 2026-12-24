package drivers

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	clusterConfig "github.com/lxc/incus/v7/internal/server/cluster/config"
	"github.com/lxc/incus/v7/internal/server/db"
	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/drivers/qmp"
	"github.com/lxc/incus/v7/internal/server/instance/operationlock"
	localMigration "github.com/lxc/incus/v7/internal/server/migration"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/project"
	"github.com/lxc/incus/v7/internal/server/sys"
	"github.com/lxc/incus/v7/shared/api"
)

var (
	issue63Sequence   atomic.Uint64
	errIssue63Reached = errors.New("Issue 63 boundary reached")
)

type issue63Pool struct {
	*bug107Pool
}

// UnmountInstance stops the hook before host cleanup and lifecycle handling.
func (*issue63Pool) UnmountInstance(instance.Instance, *operations.Operation) error {
	return errIssue63Reached
}

// Name returns the name of a pool the test database doesn't hold.
func (*issue63Pool) Name() string {
	return "test"
}

func newIssue63Fixture(t *testing.T, retained bool) (*qemu, *bug107Monitor) {
	t.Helper()

	d, model := newBug107Fixture(t, fmt.Sprintf("o%d", issue63Sequence.Add(1)))
	d.localConfig = map[string]string{}
	d.expandedConfig["migration.stateful"] = "true"
	d.volatileSetPersistDisable = true
	d.storagePool = &issue63Pool{&bug107Pool{}}
	d.expandedDevices["root"]["size.state"] = "2GiB"

	model.mu.Lock()
	root := d.blockNodeName("root")
	model.addDisk(root, "file")
	model.devices = map[string]string{"root": root}
	model.fail = map[string]error{}
	model.quit = make(chan struct{}, 1)
	if retained {
		overlay := ephemeralSnapshotName(root)
		model.addDisk(overlay, "file").backing = root
		model.devices["root"] = overlay
	}

	model.mu.Unlock()

	err := os.MkdirAll(d.Path(), 0o700)
	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() { operationlock.Get(d.Project().Name, d.Name()).Done(nil) })
	return d, model
}

func issue63Commands(model *bug107Monitor) []bug107Command {
	model.mu.Lock()
	defer model.mu.Unlock()
	return slices.Clone(model.commands)
}

func issue63Count(model *bug107Monitor, name string) int {
	return len(bug107Commands(issue63Commands(model), name))
}

func issue63Order(t *testing.T, model *bug107Monitor, names ...string) {
	t.Helper()

	next := 0
	for _, command := range issue63Commands(model) {
		if next < len(names) && command.Execute == names[next] {
			next++
		}
	}

	if next != len(names) {
		t.Errorf("Missing command sequence %v; matched %d commands", names, next)
	}
}

func issue63Locked(t *testing.T, err error) {
	t.Helper()

	if !api.StatusErrorCheck(err, http.StatusLocked) {
		t.Errorf("Expected HTTP 423, got %v", err)
	}
}

func issue63MigrationConfig(t *testing.T, d *qemu) {
	t.Helper()

	tx, cleanup := db.NewTestClusterTx(t)
	t.Cleanup(cleanup)
	config, err := clusterConfig.Load(context.Background(), tx)
	if err != nil {
		t.Fatal(err)
	}

	d.state.GlobalConfig = config
}

func issue63PID(t *testing.T, d *qemu) {
	t.Helper()

	d.localConfig["volatile.uuid"] = d.Name()
	cmd := exec.Command("sh", "-c", "read unused", "qemu-system-issue63", "-uuid", d.Name())
	input, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}

	err = cmd.Start()
	if err != nil {
		_ = input.Close()
		t.Fatal(err)
	}

	t.Cleanup(func() {
		_ = input.Close()
		_ = cmd.Wait()
	})

	err = os.WriteFile(d.pidFilePath(), []byte(fmt.Sprint(cmd.Process.Pid)), 0o600)
	if err != nil {
		t.Fatal(err)
	}

	// Until the child has executed the shell, its command line is the test binary's.
	deadline := time.Now().Add(5 * time.Second)
	for {
		pid, err := d.pid()
		if err == nil && pid > 0 {
			break
		}

		if time.Now().After(deadline) {
			t.Fatalf("Invalid live process fixture: pid=%d, err=%v", pid, err)
		}

		time.Sleep(time.Millisecond)
	}
}

func issue63Track(t *testing.T, d *qemu, handedOver bool) {
	t.Helper()

	key := project.Instance(d.Project().Name, d.Name())
	m := &qemuLiveMigration{handedOver: make(chan struct{}), done: make(chan struct{}), cancel: func() {}}
	if handedOver {
		close(m.handedOver)
	}

	qemuLiveMigrationsMu.Lock()
	qemuLiveMigrations[key] = m
	qemuLiveMigrationsMu.Unlock()
	t.Cleanup(func() {
		qemuLiveMigrationsMu.Lock()
		delete(qemuLiveMigrations, key)
		qemuLiveMigrationsMu.Unlock()
	})
}

func TestIssue63Stop(t *testing.T) {
	for _, mode := range []string{"merge", "refuse", "stateful", "timeout"} {
		t.Run(mode, func(t *testing.T) {
			d, model := newIssue63Fixture(t, mode != "timeout")
			monitor, err := d.qmpConnect()
			if err != nil {
				t.Fatal(err)
			}

			model.mu.Lock()
			if mode == "timeout" {
				model.beforeReply = func(command bug107Command) bool {
					return command.Execute != "query-block"
				}
			} else if mode != "merge" {
				model.fail["block-commit"] = errIssue63Reached
			}

			model.mu.Unlock()

			stateful := mode == "stateful"
			if stateful {
				d.localConfig["volatile.vm.definition"] = "pc"
				d.expandedConfig["migration.stateful"] = "true"
				err = os.MkdirAll(filepath.Join(d.StatePath(), "keep"), 0o700)
				if err != nil {
					t.Fatal(err)
				}
			}

			done := make(chan error, 1)
			go func() { done <- d.Stop(stateful) }()
			select {
			case err = <-done:
			case <-model.quit:
				_ = os.Remove(d.monitorPath())
				monitor.Disconnect()
				operationlock.Get(d.Project().Name, d.Name()).Done(nil)
				select {
				case err = <-done:
				case <-time.After(5 * time.Second):
					t.Fatal("Stop did not return after deliberate disconnect and lock completion")
				}

			case <-time.After(10 * time.Second):
				_ = os.Remove(d.monitorPath())
				monitor.Disconnect()
				operationlock.Get(d.Project().Name, d.Name()).Done(nil)
				t.Fatal("Stop neither refused nor reached quit")
			}

			if mode == "merge" || mode == "timeout" {
				if err != nil {
					t.Error(err)
				}

				issue63Order(t, model, "query-block", "quit")
				if mode == "merge" {
					issue63Order(t, model, "block-commit", "job-complete", "blockdev-del", "quit")
				}
			} else {
				issue63Locked(t, err)
				if issue63Count(model, "quit") != 0 || issue63Count(model, "migrate-set-capabilities") != 0 {
					t.Error("Refused stop issued quit or began saving state")
				}
			}

			if operationlock.Get(d.Project().Name, d.Name()) != nil {
				t.Error("Stop leaked its operation lock")
			}
		})
	}
}

func TestIssue63StopHook(t *testing.T) {
	cluster, cleanup := db.NewTestCluster(t)
	t.Cleanup(cleanup)

	for _, mode := range []string{"merge", "refuse", "refuse-reboot", "disconnect", "connect-failure", "no-overlay", "timeout", "timeout-reboot"} {
		t.Run(mode, func(t *testing.T) {
			d, model := newIssue63Fixture(t, mode != "no-overlay" && !strings.HasPrefix(mode, "timeout"))
			d.state.DB = &db.DB{Cluster: cluster}
			d.state.OS = &sys.OS{}
			monitor, err := d.qmpConnect()
			if err != nil {
				t.Fatal(err)
			}

			model.mu.Lock()
			model.beforeReply = func(command bug107Command) bool {
				if command.Execute != "query-block" {
					return true
				}

				if mode == "disconnect" {
					monitor.Disconnect()
					return false
				}

				return !strings.HasPrefix(mode, "timeout")
			}

			refuse := strings.HasPrefix(mode, "refuse")
			if refuse {
				model.fail["block-commit"] = errIssue63Reached
			}

			model.mu.Unlock()

			if mode == "connect-failure" {
				_ = os.Remove(d.monitorPath())
				monitor.Disconnect()
			}

			target := "stop"
			if strings.HasSuffix(mode, "-reboot") {
				target = "reboot"
			}

			err = d.onStop(target, qmp.EventVMShutdownReasonGuestShutdown)
			if refuse {
				issue63Locked(t, err)
				if issue63Count(model, "quit") != 0 || d.localConfig["volatile.last_state.power"] != "" {
					t.Error("Refused hook quit or recorded a stopped instance")
				}
			} else {
				if !errors.Is(err, errIssue63Reached) {
					t.Errorf("Expected unmount boundary, got %v", err)
				}

				if mode != "connect-failure" {
					issue63Order(t, model, "query-block")
				}
			}

			if mode == "merge" {
				issue63Order(t, model, "block-commit", "job-complete", "quit")
			}
		})
	}
}

func TestIssue63Shutdown(t *testing.T) {
	for _, mode := range []string{"running", "paused", "running-refuse", "paused-refuse"} {
		t.Run(mode, func(t *testing.T) {
			d, model := newIssue63Fixture(t, true)
			model.mu.Lock()
			model.status = strings.Split(mode, "-")[0]
			model.fail["cont"] = errIssue63Reached
			model.fail["system_powerdown"] = errIssue63Reached
			refuse := strings.HasSuffix(mode, "-refuse")
			if refuse {
				model.fail["block-commit"] = errIssue63Reached
			}

			model.mu.Unlock()

			op, err := operationlock.Create(d.Project().Name, d.Name(), nil, operationlock.ActionRestart, false, false)
			if err != nil {
				t.Fatal(err)
			}

			err = d.Shutdown(time.Millisecond)
			op.Done(nil)
			if refuse {
				issue63Locked(t, err)
				if issue63Count(model, "cont") != 0 || issue63Count(model, "system_powerdown") != 0 {
					t.Error("Refused shutdown resumed or powered down the guest")
				}
			} else {
				if err == nil || !strings.Contains(err.Error(), errIssue63Reached.Error()) {
					t.Errorf("Expected shutdown command boundary, got %v", err)
				}

				command := "system_powerdown"
				if strings.HasPrefix(mode, "paused") {
					command = "cont"
				}

				issue63Order(t, model, "query-block", "block-commit", "job-complete", command)
			}
		})
	}
}

func TestIssue63SharedMove(t *testing.T) {
	for _, mode := range []string{"merge", "refuse", "cleanup", "frozen", "layers", "empty-chain"} {
		t.Run(mode, func(t *testing.T) {
			d, model := newIssue63Fixture(t, true)
			issue63MigrationConfig(t, d)
			root := d.blockNodeName("root")
			base := root
			overlay := ephemeralSnapshotName(root)

			model.mu.Lock()
			switch mode {
			case "refuse":
				model.fail["block-commit"] = errIssue63Reached
			case "cleanup":
				model.fail["blockdev-del"] = errIssue63Reached
			case "frozen":
				model.status = "paused"
			case "layers":
				base = qcow2OverlayName(root, 1)
				model.addDisk(base, "file").backing = root
				model.nodes[overlay].backing = base
			case "empty-chain":
				delete(model.nodes, root)
			}

			model.addDisk(migrationNBDTarget(root), "file")
			model.mu.Unlock()

			called := false
			pool := &bug107Pool{check: func() error {
				called = true
				model.mu.Lock()
				defer model.mu.Unlock()
				if model.devices["root"] != base {
					return errors.New("Storage transfer preceded the retained snapshot merge")
				}

				return errIssue63Reached
			}}
			committed := false
			err := d.migrateSendLive(context.Background(), pool, "source", "", 0, nil, nil, nil, []io.ReadWriteCloser{nil}, &localMigration.VolumeSourceArgs{}, true, &committed)
			if mode == "refuse" || mode == "empty-chain" {
				issue63Locked(t, err)
				if called || issue63Count(model, "migrate-set-parameters") != 0 {
					t.Error("Refused migration changed parameters or reached storage transfer")
				}
			} else {
				if !called || !errors.Is(err, errIssue63Reached) {
					t.Errorf("Expected storage boundary after merge, called=%t, err=%v", called, err)
				}

				issue63Order(t, model, "block-job-cancel", "blockdev-del", "block-commit", "job-complete")
			}

			if issue63Count(model, "cont") != 0 {
				t.Error("Retained snapshot recovery resumed the guest")
			}
		})
	}
}

func TestIssue63FailedMove(t *testing.T) {
	bug107FakeQemuImg(t)
	for _, mode := range []string{"merged", "retained", "discovery"} {
		t.Run(mode, func(t *testing.T) {
			d, model := newIssue63Fixture(t, false)
			issue63MigrationConfig(t, d)
			pool := &bug107Pool{check: func() error {
				model.mu.Lock()
				defer model.mu.Unlock()
				switch mode {
				case "retained":
					model.fail["block-commit"] = errIssue63Reached
				case "discovery":
					model.fail["query-block"] = errIssue63Reached
				}

				return errIssue63Reached
			}}
			committed := false
			err := d.migrateSendLive(context.Background(), pool, "source", "other", 64*1024*1024, nil, nil, nil, []io.ReadWriteCloser{nil}, &localMigration.VolumeSourceArgs{}, true, &committed)
			if !errors.Is(err, errIssue63Reached) {
				t.Errorf("Expected storage boundary, got %v", err)
			}

			actions := bug107Commands(issue63Commands(model), "set-action")
			want := []string{"pause"}
			if mode == "merged" {
				want = append(want, "poweroff")
			}

			got := []string{}
			for _, command := range actions {
				got = append(got, command.Arguments.Shutdown)
			}

			if !slices.Equal(got, want) {
				t.Errorf("Shutdown actions = %v, want %v", got, want)
			}

			issue63Order(t, model, "query-block", "set-action", "blockdev-snapshot", "block-commit", "query-block")
		})
	}
}

func TestIssue63NBD(t *testing.T) {
	bug107FakeQemuImg(t)
	for _, mode := range []string{"merge", "legacy", "refuse", "copy-before-write", "active", "handed-over", "collision", "none", "single"} {
		t.Run(mode, func(t *testing.T) {
			retained := mode != "copy-before-write" && mode != "collision" && mode != "none"
			d, model := newIssue63Fixture(t, retained)
			root := d.blockNodeName("root")
			overlay := ephemeralSnapshotName(root)
			model.mu.Lock()
			switch mode {
			case "legacy":
				delete(model.nodes, overlay)
				overlay = root + "_snap"
				model.addDisk(overlay, "file").backing = root
				model.devices["root"] = overlay
			case "refuse":
				model.fail["block-commit"] = errIssue63Reached
			case "copy-before-write":
				model.addDisk(overlay, "file").backing = root
			case "collision":
				d.expandedDevices["root_snap"] = deviceConfig.Device{"type": "disk", "path": "/other"}
				model.addDisk(root+"_snap", "file")
				model.devices["other"] = root + "_snap"
			}

			model.mu.Unlock()
			if mode == "active" || mode == "handed-over" {
				issue63Track(t, d, mode == "handed-over")
			}

			var cleanup func()
			var err error
			if mode == "single" {
				_, cleanup, err = d.ConnectNBD("root", 64*1024*1024, true)
			} else {
				_, cleanup, err = d.ConnectNBDAllDisks(false)
			}

			if cleanup != nil {
				defer cleanup()
			}

			issue63Order(t, model, "query-block")
			if mode == "refuse" {
				issue63Locked(t, err)
				if issue63Count(model, "nbd-server-start") != 0 {
					t.Error("Refused recovery started an NBD server")
				}

				return
			}

			if mode == "active" {
				if err == nil || issue63Count(model, "block-commit") != 0 {
					t.Errorf("Active migration was recovered or unexpectedly exported: %v", err)
				}

				return
			}

			if err != nil {
				t.Fatal(err)
			}

			issue63Order(t, model, "nbd-server-start", "block-export-add")
			if retained {
				issue63Order(t, model, "block-commit", "job-complete", "nbd-server-start", "block-export-add")
			} else if issue63Count(model, "block-commit") != 0 {
				t.Error("Committed a node that was not a retained guest overlay")
			}

			if mode == "copy-before-write" {
				issue63Order(t, model, "block-job-cancel", "blockdev-del", "nbd-server-start", "transaction", "block-export-add")
			}

			if issue63Count(model, "cont") != 0 {
				t.Error("NBD recovery resumed the guest")
			}
		})
	}
}

func TestIssue63DestructiveOperations(t *testing.T) {
	for _, entry := range []string{"delete", "move", "rename"} {
		t.Run(entry, func(t *testing.T) {
			for _, mode := range []string{"retained", "discovery", "no-pid", "no-overlay", "disconnected"} {
				t.Run(mode, func(t *testing.T) {
					d, model := newIssue63Fixture(t, mode != "no-overlay")
					d.expandedConfig["security.protection.delete"] = "true"

					// A rename goes on to the pool, which an empty database doesn't hold.
					cluster, cleanup := db.NewTestCluster(t)
					t.Cleanup(cleanup)
					d.state.DB = &db.DB{Cluster: cluster}
					d.state.OS = &sys.OS{}
					if mode != "no-pid" {
						issue63PID(t, d)
					}

					if mode == "discovery" {
						model.mu.Lock()
						model.fail["query-block"] = errIssue63Reached
						model.mu.Unlock()
					}

					if mode == "disconnected" {
						monitor, err := d.qmpConnect()
						if err != nil {
							t.Fatal(err)
						}

						_ = os.Remove(d.monitorPath())
						monitor.Disconnect()
					}

					called := false
					var err error
					switch entry {
					case "delete":
						err = d.Delete(false, false)
					case "move":
						err = d.MigrateSend(instance.MigrateSendArgs{MigrateArgs: instance.MigrateArgs{
							ClusterMoveSourceName: "source",
							FilesystemConn: func(context.Context) (io.ReadWriteCloser, error) {
								called = true
								return nil, errIssue63Reached
							},
						}})
					case "rename":
						err = d.Rename(d.Name()+"-renamed", false)
					}

					refused := mode == "retained" || mode == "discovery"
					switch {
					case refused:
						issue63Locked(t, err)
						if called {
							t.Error("Refused move requested a filesystem connection")
						}

					case entry == "move":
						if !called || !errors.Is(err, errIssue63Reached) {
							t.Errorf("Expected connection boundary, called=%t, err=%v", called, err)
						}

					case entry == "rename":
						if err == nil || err.Error() != "Renaming of running instance not allowed" {
							t.Errorf("Expected the running instance refusal, got %v", err)
						}

					case err == nil || err.Error() != "Instance is running":
						t.Errorf("Expected the running instance refusal, got %v", err)
					}

					queries := issue63Count(model, "query-block")
					if mode == "no-pid" || mode == "disconnected" {
						if queries != 0 {
							t.Error("Queried overlays without a live connected monitor")
						}
					} else if queries == 0 {
						t.Error("Did not inspect the live process's guest block devices")
					}

					if operationlock.Get(d.Project().Name, d.Name()) != nil {
						t.Error("Destructive operation leaked its lock")
					}
				})
			}
		})
	}
}

func TestIssue63RegisterDevices(t *testing.T) {
	for _, mode := range []string{"adopt", "none", "discovery"} {
		t.Run(mode, func(t *testing.T) {
			d, model := newIssue63Fixture(t, mode != "none")
			d.expandedDevices["root"] = deviceConfig.Device{"type": "disk", "path": "/data"}
			model.mu.Lock()
			model.status = "running"
			if mode == "discovery" {
				model.fail["query-block"] = errIssue63Reached
			}

			model.mu.Unlock()

			var recovery *issue503Recovery
			if mode == "adopt" {
				recovery = issue503Observe(t, d, model)
			}

			d.RegisterDevices()
			if recovery != nil {
				err := recovery.wait(t)
				if err != nil {
					t.Fatal(err)
				}
			}

			issue63Order(t, model, "query-block")
			actions := bug107Commands(issue63Commands(model), "set-action")
			if mode == "adopt" {
				if len(actions) != 2 || actions[0].Arguments.Shutdown != "pause" || actions[1].Arguments.Shutdown != "poweroff" {
					t.Errorf("Expected adoption and completed recovery: %#v", actions)
				}

				if operationlock.Get(d.Project().Name, d.Name()) != nil {
					t.Error("Recovery reported completion before releasing its operation lock")
				}

				return
			}

			if len(actions) != 0 {
				t.Error("Changed shutdown action without discovering a retained overlay")
			}

			for _, name := range []string{"block-job-cancel", "block-commit", "blockdev-del", "stop", "cont", "quit"} {
				if issue63Count(model, name) != 0 {
					t.Errorf("Device registration issued %s", name)
				}
			}
		})
	}
}

func TestIssue63Snapshot(t *testing.T) {
	t.Run("shutdown", func(t *testing.T) {
		d, model := newIssue63Fixture(t, true)
		issue63PID(t, d)
		d.localConfig["volatile.vm.definition"] = "pc"

		// QEMU still merges the overlay, but the state of a guest that shut down isn't saved.
		err := d.snapshot("s", time.Time{}, true)
		if err == nil || !strings.Contains(err.Error(), "The instance isn't running") {
			t.Errorf("Expected the refusal of a guest that doesn't run, got %v", err)
		}

		issue63Order(t, model, "query-block", "block-commit", "job-complete")
		if issue63Count(model, "migrate") != 0 {
			t.Error("Began saving the state of a guest that doesn't run")
		}
	})

	for _, refuse := range []bool{false, true} {
		t.Run(fmt.Sprint(refuse), func(t *testing.T) {
			d, model := newIssue63Fixture(t, true)
			model.mu.Lock()
			model.status = "paused"
			if refuse {
				model.fail["block-commit"] = errIssue63Reached
			}

			model.mu.Unlock()

			err := d.snapshot("s", time.Time{}, true)
			if refuse {
				issue63Locked(t, err)
			} else {
				if err == nil || !strings.Contains(err.Error(), "Stateful snapshot requires") {
					t.Errorf("Expected stateful eligibility boundary, got %v", err)
				}

				issue63Order(t, model, "query-block", "block-commit", "job-complete")
			}

			if issue63Count(model, "cont") != 0 || issue63Count(model, "migrate-set-capabilities") != 0 {
				t.Error("Snapshot recovery resumed the guest or began saving state")
			}
		})
	}
}
