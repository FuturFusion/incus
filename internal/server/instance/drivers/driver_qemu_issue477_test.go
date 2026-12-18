package drivers

import (
	"errors"
	"fmt"
	"math"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lxc/incus/v7/internal/linux"
	internalUtil "github.com/lxc/incus/v7/internal/util"
)

// issue477Available measures space without depending on the new production helper.
func issue477Available(t *testing.T, path string) int64 {
	t.Helper()

	fsStat, err := linux.StatVFS(path)
	if err != nil {
		t.Fatal(err)
	}

	return int64(min(fsStat.Bavail*uint64(fsStat.Bsize), math.MaxInt64))
}

// issue477Fixture requires enough ordinary filesystem space for the export tests.
func issue477Fixture(t *testing.T) (*qemu, *bug107Monitor) {
	t.Helper()

	d, model := newIssue160Fixture(t)
	if issue477Available(t, internalUtil.VarPath()) < 256*1024*1024 {
		t.Fatal("The NBD tests require at least 256 MiB of available temporary space")
	}

	return d, model
}

// issue477Wait bounds asynchronous assertions without relying on a fixed scheduling delay.
func issue477Wait(t *testing.T, timeout time.Duration, ready func() bool) {
	t.Helper()

	deadline := time.Now().Add(timeout)
	for !ready() {
		if time.Now().After(deadline) {
			t.Fatal("Timed out waiting for NBD overlay watch")
		}

		time.Sleep(10 * time.Millisecond)
	}
}

// issue477Watches counts the snapshot watches running in the test binary.
func issue477Watches() int {
	stack := make([]byte, 1<<22)
	n := runtime.Stack(stack, true)
	return strings.Count(string(stack[:n]), ".(*qemuOverlayWatch).run(")
}

// issue477Joined checks watcher exit only after export cleanup or failed setup, against the count before the export.
func issue477Joined(t *testing.T, before int) {
	t.Helper()

	issue477Wait(t, 2*time.Second, func() bool { return issue477Watches() <= before })
}

// issue477WatchCommands returns the commands a snapshot watch sends, leaving out the monitor's own ring buffer reads and the test's status queries.
func issue477WatchCommands(commands []bug107Command) []bug107Command {
	result := []bug107Command{}
	for _, command := range commands {
		if slices.Contains([]string{"query-blockstats", "block-set-write-threshold", "block-job-cancel", "query-block-jobs", "job-dismiss", "blockdev-del"}, command.Execute) {
			result = append(result, command)
		}
	}

	return result
}

// issue477Export arranges cleanup even when an assertion fails before the client disconnects.
func issue477Export(t *testing.T, d *qemu, model *bug107Monitor, all bool) (net.Conn, func()) {
	t.Helper()

	before := issue477Watches()
	conn, cleanup, err := issue469Export(d, all)
	if err != nil {
		if cleanup != nil {
			cleanup()
		}

		t.Fatal(err)
	}

	stop := sync.OnceFunc(cleanup)
	t.Cleanup(func() {
		stop()
		issue469Released(t, d, model, all)
		issue477Joined(t, before)
	})

	return conn, stop
}

// issue477Event sends an event through the fake's command handler, never through a concurrent writer.
func issue477Event(t *testing.T, d *qemu, model *bug107Monitor, event map[string]any) {
	t.Helper()

	monitor, err := d.qmpConnect()
	if err != nil {
		t.Fatal(err)
	}

	issue460InjectEvent(t, model, "query-status", event)
	_, err = monitor.Status()
	model.mu.Lock()
	model.beforeReply = nil
	model.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
}

// issue477Proc asserts that the zero-space redirection also permits Go's directory setup.
func issue477Proc(t *testing.T, path string) {
	t.Helper()

	err := os.Symlink("/proc/self", path)
	if err != nil {
		t.Fatal(err)
	}

	err = os.MkdirAll(path, 0o700)
	if err != nil {
		t.Fatalf("MkdirAll through the proc symlink failed: %v", err)
	}

	if issue477Available(t, path) != 0 {
		t.Fatal("StatVFS through the proc symlink must report zero available bytes")
	}
}

// issue477Grow exhausts the aggregate budget and names an unrelated node in the triggering event.
func issue477Grow(t *testing.T, d *qemu, model *bug107Monitor, all bool, available int64) {
	t.Helper()

	model.mu.Lock()
	model.writeOffsets = map[string]uint64{}
	for _, disk := range issue469Disks(all) {
		model.writeOffsets[ephemeralSnapshotFileName(d.blockNodeName(disk))] = uint64(available / int64(len(issue469Disks(all))))
	}

	model.mu.Unlock()
	issue477Event(t, d, model, map[string]any{
		"event": "BLOCK_WRITE_THRESHOLD",
		"data":  map[string]any{"node-name": "unrelated-node"},
	})
}

// issue477Broken checks reclamation and retained export state before any client cleanup.
func issue477Broken(t *testing.T, d *qemu, model *bug107Monitor, all bool, boundary int, timeout time.Duration) {
	t.Helper()

	issue477Wait(t, timeout, func() bool {
		model.mu.Lock()
		defer model.mu.Unlock()

		for _, disk := range issue469Disks(all) {
			node := d.blockNodeName(disk)
			_, job := model.jobs[ephemeralSnapshotName(node)]
			_, overlay := model.nodes[ephemeralSnapshotName(node)]
			_, file := model.fileNodes[ephemeralSnapshotFileName(node)]
			if job || overlay || file {
				return false
			}
		}

		return true
	})

	commands := issue469Since(model, boundary)
	lastCancel := -1
	firstDelete := len(commands)
	for _, disk := range issue469Disks(all) {
		node := d.blockNodeName(disk)
		overlay := ephemeralSnapshotName(node)
		cancel := issue469Index(commands, "block-job-cancel", overlay)
		deleted := issue469Index(commands, "blockdev-del", overlay)
		if cancel < 0 || deleted <= cancel {
			t.Fatalf("Disk %q cancellation %d and reclamation %d are out of order", disk, cancel, deleted)
		}

		settled := issue469Index(commands[cancel+1:deleted], "query-block-jobs", "")
		if settled < 0 {
			t.Errorf("Disk %q was reclaimed without waiting for its job to settle", disk)
		}

		lastCancel = max(lastCancel, cancel)
		firstDelete = min(firstDelete, deleted)
		model.mu.Lock()
		_, access := model.nodes[derivedBlockNodeName(overlay, "access")]
		model.mu.Unlock()
		if !access {
			t.Errorf("Disk %q lost its snapshot-access node before client cleanup", disk)
		}
	}

	if lastCancel >= firstDelete {
		t.Error("A snapshot was reclaimed before every cancellation was attempted")
	}

	if len(bug107Commands(commands, "block-job-cancel")) != len(issue469Disks(all)) {
		t.Error("Backup jobs were not cancelled exactly once")
	}

	for _, name := range []string{"stop", "cont", "block-commit", "nbd-server-stop", "block-export-del"} {
		if len(bug107Commands(commands, name)) != 0 {
			t.Errorf("Breaking the export sent forbidden command %q", name)
		}
	}

	if all {
		nbdSessionsMu.Lock()
		session := nbdSessions[d.id]
		nbdSessionsMu.Unlock()
		if session == nil {
			t.Error("Breaking an export released its session")
		}
	}
}

// TestIssue477Admission checks the exact low-space refusal before any image or backup transaction.
func TestIssue477Admission(t *testing.T) {
	for _, mode := range issue469Modes {
		t.Run(mode.name, func(t *testing.T) {
			d, model := issue477Fixture(t)
			before := issue477Watches()
			overlayDir := filepath.Join(d.localImageMetadataDir(), "nbd")
			err := os.MkdirAll(filepath.Dir(overlayDir), 0o700)
			if err != nil {
				t.Fatal(err)
			}

			issue477Proc(t, overlayDir)
			imgLog := filepath.Join(t.TempDir(), "qemu-img.log")
			t.Setenv("INCUS_TEST_QEMU_IMG_LOG", imgLog)
			boundary := issue160Boundary(model)
			conn, cleanup, err := issue469Export(d, mode.all)
			if cleanup != nil {
				cleanup()
			}

			if conn != nil {
				_ = conn.Close()
			}

			want := fmt.Sprintf("Read-only NBD export refused: insufficient free space for temporary backup snapshots in %q on this member (at least 64 MiB of snapshot budget is required); free space and retry", overlayDir)
			if err == nil || err.Error() != want || conn != nil || cleanup != nil {
				t.Fatalf("Admission returned connection %v, cleanup %t and error %v; want %q", conn, cleanup != nil, err, want)
			}

			data, err := os.ReadFile(imgLog)
			if err != nil && !errors.Is(err, os.ErrNotExist) {
				t.Fatal(err)
			}

			if slices.Contains(strings.Split(string(data), "\x00"), "create") {
				t.Error("Admission created an image before refusing the export")
			}

			commands := issue469Since(model, boundary)
			if len(bug107Commands(commands, "blockdev-add")) != 0 || len(bug107Commands(commands, "transaction")) != 0 {
				t.Error("Admission added a snapshot or started a backup transaction")
			}

			issue469Released(t, d, model, mode.all)
			issue477Joined(t, before)
		})
	}
}

// TestIssue477BudgetBreak checks registration, aggregate exhaustion, retirement and silence after cleanup.
func TestIssue477BudgetBreak(t *testing.T) {
	for _, mode := range issue469Modes {
		t.Run(mode.name, func(t *testing.T) {
			d, model := issue477Fixture(t)
			available := issue477Available(t, internalUtil.VarPath())
			before := issue477Watches()
			boundary := issue160Boundary(model)
			conn, cleanup := issue477Export(t, d, model, mode.all)
			commands := issue469Since(model, boundary)
			transaction := issue469Index(commands, "transaction", "")
			if transaction < 0 {
				t.Fatal("The export did not start its backup transaction")
			}

			for _, disk := range issue469Disks(mode.all) {
				file := ephemeralSnapshotFileName(d.blockNodeName(disk))
				threshold := issue469Index(commands, "block-set-write-threshold", file)
				if threshold < 0 || threshold >= transaction {
					t.Fatalf("Disk %q file threshold %d must precede transaction %d", disk, threshold, transaction)
				}
			}

			boundary = issue160Boundary(model)
			issue477Grow(t, d, model, mode.all, available)
			issue477Broken(t, d, model, mode.all, boundary, 2*time.Second)
			err := conn.SetDeadline(time.Time{})
			if err != nil {
				t.Fatalf("Breaking the export closed the client's connection: %v", err)
			}

			boundary = issue160Boundary(model)
			issue477Event(t, d, model, issue460Threshold)
			time.Sleep(50 * time.Millisecond)
			if len(issue477WatchCommands(issue469Since(model, boundary))) != 0 {
				t.Error("Retired watch sent commands for a later event")
			}

			cleanup()
			issue469Released(t, d, model, mode.all)
			issue477Joined(t, before)
			boundary = issue160Boundary(model)
			issue477Event(t, d, model, issue460Threshold)
			time.Sleep(5200 * time.Millisecond)
			if len(issue477WatchCommands(issue469Since(model, boundary))) != 0 {
				t.Error("Overlay watch sent commands after cleanup")
			}
		})
	}
}

// TestIssue477ReclaimedOverlayNames keeps a later migration's nodes and jobs when the old export disconnects.
func TestIssue477ReclaimedOverlayNames(t *testing.T) {
	for _, mode := range issue469Modes {
		t.Run(mode.name, func(t *testing.T) {
			d, model := issue477Fixture(t)
			available := issue477Available(t, internalUtil.VarPath())
			_, cleanup := issue477Export(t, d, model, mode.all)
			boundary := issue160Boundary(model)
			issue477Grow(t, d, model, mode.all, available)
			issue477Broken(t, d, model, mode.all, boundary, 2*time.Second)

			overlays := []string{}
			model.mu.Lock()
			for _, disk := range issue469Disks(mode.all) {
				overlay := ephemeralSnapshotName(d.blockNodeName(disk))
				overlays = append(overlays, overlay)
				model.nodes[overlay] = &bug107Node{name: overlay}
				model.jobs[overlay] = &bug107Job{status: "ready", ready: true}
			}

			model.mu.Unlock()
			t.Cleanup(func() {
				model.mu.Lock()
				defer model.mu.Unlock()

				for _, overlay := range overlays {
					delete(model.jobs, overlay)
					delete(model.nodes, overlay)
				}
			})

			boundary = issue160Boundary(model)
			cleanup()
			commands := issue469Since(model, boundary)
			for _, overlay := range overlays {
				if issue469Index(commands, "block-job-cancel", overlay) >= 0 {
					t.Errorf("Export cleanup cancelled the migration job %q", overlay)
				}

				if issue469Index(commands, "blockdev-del", overlay) >= 0 {
					t.Errorf("Export cleanup tried to delete the migration node %q", overlay)
				}

				model.mu.Lock()
				_, job := model.jobs[overlay]
				_, node := model.nodes[overlay]
				_, access := model.nodes[ephemeralSnapshotAccessName(overlay)]
				model.mu.Unlock()
				if !job || !node {
					t.Errorf("Migration name %q lost its job or node after export cleanup: job=%t node=%t", overlay, job, node)
				}

				if access {
					t.Errorf("Export cleanup left the old snapshot access node for %q", overlay)
				}
			}
		})
	}
}

// TestIssue477AggregateRearm checks initial image sizes and a single margin shared across both disks.
func TestIssue477AggregateRearm(t *testing.T) {
	d, model := issue477Fixture(t)
	const initial = uint64(8 * 1024 * 1024)
	binDir := t.TempDir()
	script := "#!/bin/sh\n" +
		"if [ \"$1\" = create ]; then truncate -s 8388608 \"$4\"; exit $?; fi\n" +
		"echo '{\"virtual-size\": 67108864, \"cluster-size\": 65536, \"format\": \"qcow2\", \"format-specific\": {\"type\": \"qcow2\", \"data\": {\"extended-l2\": false}}}'\n"
	err := os.WriteFile(filepath.Join(binDir, "qemu-img"), []byte(script), 0o755)
	if err != nil {
		t.Fatal(err)
	}

	t.Setenv("PATH", binDir+":"+os.Getenv("PATH"))
	boundary := issue160Boundary(model)
	issue477Export(t, d, model, true)
	thresholds := issue160Commands(model, boundary, "block-set-write-threshold")
	if len(thresholds) != 5 {
		t.Fatalf("Armed %d thresholds, want three during registration and two at activation", len(thresholds))
	}

	margin := thresholds[0].Arguments.WriteThreshold - initial
	if thresholds[0].Arguments.WriteThreshold <= initial {
		t.Fatal("Initial image size was not charged")
	}

	share := margin / 2
	for _, command := range thresholds[3:] {
		if command.Arguments.WriteThreshold != initial+share {
			t.Fatalf("Threshold %d, want initial size plus half the first margin: %d", command.Arguments.WriteThreshold, initial+share)
		}
	}

	dataFile := ephemeralSnapshotFileName(d.blockNodeName("data"))
	rootFile := ephemeralSnapshotFileName(d.blockNodeName("root"))
	model.mu.Lock()
	model.writeOffsets = map[string]uint64{dataFile: initial + 4096, rootFile: 4096}
	model.mu.Unlock()
	boundary = issue160Boundary(model)
	issue477Event(t, d, model, map[string]any{
		"event": "BLOCK_WRITE_THRESHOLD",
		"data":  map[string]any{"node-name": "unrelated-node"},
	})
	issue477Wait(t, 2*time.Second, func() bool {
		return len(issue160Commands(model, boundary, "block-set-write-threshold")) >= 2
	})

	thresholds = issue160Commands(model, boundary, "block-set-write-threshold")
	want := map[string]uint64{dataFile: initial + 4096 + share, rootFile: initial + share}
	for _, command := range thresholds {
		if command.Arguments.WriteThreshold != want[command.Arguments.NodeName] {
			t.Errorf("Rearmed %q at %d, want %d", command.Arguments.NodeName, command.Arguments.WriteThreshold, want[command.Arguments.NodeName])
		}
	}
}

// TestIssue477HeadroomTick changes only the stable filesystem path and sends no threshold event.
func TestIssue477HeadroomTick(t *testing.T) {
	for _, mode := range issue469Modes {
		for _, failed := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s-failed-%t", mode.name, failed), func(t *testing.T) {
				d, model := issue477Fixture(t)
				stable := internalUtil.VarPath("virtual-machines-bitmaps")
				err := os.Symlink(t.TempDir(), stable)
				if err != nil {
					t.Fatal(err)
				}

				if issue477Available(t, stable) < 256*1024*1024 {
					t.Fatal("The redirected temporary directory needs at least 256 MiB available")
				}

				replacement := stable + ".next"
				if failed {
					err = os.Symlink(filepath.Join(t.TempDir(), "missing"), replacement)
					if err != nil {
						t.Fatal(err)
					}

					_, err = linux.StatVFS(replacement)
					if err == nil {
						t.Fatal("Expected a dangling symlink to fail StatVFS")
					}
				} else {
					issue477Proc(t, replacement)
				}

				issue477Export(t, d, model, mode.all)
				boundary := issue160Boundary(model)
				err = os.Rename(replacement, stable)
				if err != nil {
					t.Fatal(err)
				}

				issue477Broken(t, d, model, mode.all, boundary, 15*time.Second)
				commands := issue469Since(model, boundary)
				if len(bug107Commands(commands, "query-blockstats")) != 0 || len(bug107Commands(commands, "block-set-write-threshold")) != 0 {
					t.Error("Headroom tick queried QMP statistics or rearmed thresholds")
				}
			})
		}
	}
}

// TestIssue477HeadroomOnGrowth checks that a growth event checks the file system's free space too, before the next tick.
func TestIssue477HeadroomOnGrowth(t *testing.T) {
	d, model := issue477Fixture(t)
	stable := internalUtil.VarPath("virtual-machines-bitmaps")
	err := os.Symlink(t.TempDir(), stable)
	if err != nil {
		t.Fatal(err)
	}

	replacement := stable + ".next"
	issue477Proc(t, replacement)
	issue477Export(t, d, model, true)
	boundary := issue160Boundary(model)
	err = os.Rename(replacement, stable)
	if err != nil {
		t.Fatal(err)
	}

	// The first tick comes five seconds after the export was set up.
	issue477Event(t, d, model, map[string]any{
		"event": "BLOCK_WRITE_THRESHOLD",
		"data":  map[string]any{"node-name": "unrelated-node"},
	})
	issue477Broken(t, d, model, true, boundary, 2*time.Second)
}

// TestIssue477SetupFailures checks registration and activation rollback without querying removed nodes.
func TestIssue477SetupFailures(t *testing.T) {
	for _, mode := range issue469Modes {
		for _, execute := range []string{"query-blockstats", "block-set-write-threshold"} {
			for _, activation := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s-%s-activation-%t", mode.name, execute, activation), func(t *testing.T) {
					d, model := issue477Fixture(t)
					before := issue477Watches()
					model.mu.Lock()
					model.fail = map[string]error{}
					failure := errors.New("Injected NBD watch failure")
					if activation {
						model.beforeReply = func(command bug107Command) bool {
							model.mu.Lock()
							defer model.mu.Unlock()

							if command.Execute == "block-export-add" {
								model.fail[execute] = failure
							}

							return true
						}
					} else {
						model.fail[execute] = failure
					}

					model.mu.Unlock()
					boundary := issue160Boundary(model)
					conn, cleanup, err := issue469Export(d, mode.all)
					if cleanup != nil {
						cleanup()
					}

					if conn != nil {
						_ = conn.Close()
					}

					if err == nil || !strings.HasPrefix(err.Error(), "Read-only NBD export refused: ") || !strings.Contains(err.Error(), failure.Error()) || conn != nil || cleanup != nil {
						t.Fatalf("Setup returned connection %v, cleanup %t and error %v; want the injected refusal", conn, cleanup != nil, err)
					}

					commands := issue469Since(model, boundary)
					if !activation && len(bug107Commands(commands, "transaction")) != 0 {
						t.Error("Registration failure started a backup transaction")
					}

					if !activation && len(bug107Commands(commands, "block-job-cancel")) != 0 {
						t.Error("Registration failure broke an export whose backup jobs never started")
					}

					deleted := issue469Index(commands, "blockdev-del", ephemeralSnapshotName(d.blockNodeName(issue469Disks(mode.all)[0])))
					if deleted < 0 {
						t.Fatal("Setup rollback did not remove its snapshot")
					}

					for _, command := range commands[deleted+1:] {
						if command.Execute == "query-blockstats" || command.Execute == "block-set-write-threshold" {
							t.Error("Watch queried a removed snapshot during rollback")
						}
					}

					issue469Released(t, d, model, mode.all)
					issue477Joined(t, before)
				})
			}
		}
	}
}

// TestIssue477ExportGuards preserves exports despite a small size.state or a guest disk error.
func TestIssue477ExportGuards(t *testing.T) {
	for _, mode := range issue469Modes {
		t.Run(mode.name, func(t *testing.T) {
			d, model := issue477Fixture(t)
			d.expandedDevices["root"]["size.state"] = "1MiB"
			issue477Export(t, d, model, mode.all)
			boundary := issue160Boundary(model)
			issue477Event(t, d, model, issue460Quota)
			time.Sleep(100 * time.Millisecond)
			commands := issue469Since(model, boundary)
			for _, execute := range []string{"block-job-cancel", "blockdev-del", "stop", "cont", "block-commit"} {
				if len(bug107Commands(commands, execute)) != 0 {
					t.Errorf("Guest disk error caused export command %q", execute)
				}
			}
		})
	}
}

// TestIssue477ReuseLifetime keeps the watch until the last connection releases the shared session.
func TestIssue477ReuseLifetime(t *testing.T) {
	d, model := issue477Fixture(t)
	before := issue477Watches()
	available := issue477Available(t, internalUtil.VarPath())
	_, firstCleanup := issue477Export(t, d, model, true)

	// The fake retains no listening FD after setup, so provide the socket used by the second connection.
	err := os.Remove(d.nbdPath())
	if err != nil {
		t.Fatal(err)
	}

	listener, err := net.Listen("unix", d.nbdPath())
	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() { _ = listener.Close() })
	second, secondCleanup, err := d.ConnectNBDAllDisks(true)
	if err != nil {
		t.Fatal(err)
	}

	stopSecond := sync.OnceFunc(secondCleanup)
	t.Cleanup(stopSecond)
	nbdSessionsMu.Lock()
	connections := nbdSessions[d.id].connections
	nbdSessionsMu.Unlock()
	if connections != 2 {
		t.Fatalf("Session has %d connections, want two", connections)
	}

	boundary := issue160Boundary(model)
	firstCleanup()
	if len(issue477WatchCommands(issue469Since(model, boundary))) != 0 || len(bug107Commands(issue469Since(model, boundary), "nbd-server-stop")) != 0 {
		t.Fatal("Releasing the first connection stopped the shared export")
	}

	issue477Grow(t, d, model, true, available)
	issue477Broken(t, d, model, true, boundary, 2*time.Second)
	err = second.SetDeadline(time.Time{})
	if err != nil {
		t.Fatalf("Breaking the export closed the reused connection: %v", err)
	}

	stopSecond()
	issue469Released(t, d, model, true)
	issue477Joined(t, before)
}
