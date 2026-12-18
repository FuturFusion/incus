package drivers

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	localMigration "github.com/lxc/incus/v7/internal/server/migration"
	"github.com/lxc/incus/v7/internal/server/project"
	internalUtil "github.com/lxc/incus/v7/internal/util"
	"github.com/lxc/incus/v7/shared/logger"
)

// TestQemuOverlayBudget checks the room live migration snapshots get and when their migration starts to abort.
func TestQemuOverlayBudget(t *testing.T) {
	const mib = int64(1024 * 1024)
	const gib = 1024 * mib

	cases := []struct {
		name      string
		available int64
		limit     int64
		budget    int64
		margin    int64
		refused   bool
	}{
		// Without a limit, a tenth of the free space stays free and the margin is half of that, at most an eighth of the budget.
		{name: "no-limit", available: 100 * gib, budget: 90 * gib, margin: 5 * gib},
		// The state size of the root disk caps the budget, the margin then follows the budget.
		{name: "state-size-cap", available: 100 * gib, limit: 500 * mib, budget: 500 * mib, margin: 500 * mib / 8},
		// A small file system keeps at least 32 MiB free.
		{name: "small-file-system", available: 200 * mib, budget: 168 * mib, margin: 16 * mib},
		// A zero limit means no cap.
		{name: "zero-limit", available: 10 * gib, limit: 0, budget: 9 * gib, margin: 512 * mib},
		// Budgets below 64 MiB are refused, and the boundary is admitted.
		{name: "too-small", available: 95 * mib, refused: true},
		{name: "tiny-limit", available: 100 * gib, limit: 63 * mib, refused: true},
		{name: "minimum-limit", available: 100 * gib, limit: 64 * mib, budget: 64 * mib, margin: 8 * mib},
		{name: "minimum-space", available: 96 * mib, budget: 64 * mib, margin: 8 * mib},
		{name: "above-minimum", available: 100 * mib, budget: 68 * mib, margin: 68 * mib / 8},
		{name: "nothing-free", available: 0, refused: true},
	}

	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			budget, margin, err := qemuOverlayBudget(test.available, test.limit)
			if test.refused {
				if err == nil {
					t.Fatalf("Expected a refusal, got budget %d and margin %d", budget, margin)
				}

				return
			}

			if err != nil {
				t.Fatalf("Unexpected refusal: %v", err)
			}

			if budget != test.budget || margin != test.margin {
				t.Errorf("Got budget %d and margin %d, want %d and %d", budget, margin, test.budget, test.margin)
			}

			if budget < qemuOverlayBudgetMinimum {
				t.Errorf("Budget %d below the minimum", budget)
			}
		})
	}
}

// TestQemuOverlayReserve checks the free space temporary snapshots leave to other writers of their file system.
func TestQemuOverlayReserve(t *testing.T) {
	const mib = int64(1024 * 1024)
	const gib = 1024 * mib

	for available, reserve := range map[int64]int64{100 * gib: 10 * gib, 200 * mib: 32 * mib, 0: 32 * mib} {
		if qemuOverlayReserve(available) != reserve {
			t.Errorf("Reserve of %d available bytes is %d, want %d", available, qemuOverlayReserve(available), reserve)
		}
	}
}

// TestQemuOverlayAbort checks that only the first cause of an abort is kept and how its recovery is reported.
func TestQemuOverlayAbort(t *testing.T) {
	abort := &qemuOverlayAbort{}
	if abort.err() != nil || !abort.recovered() {
		t.Fatal("A fresh abort record must be clear")
	}

	first := errOverlayBudgetExceeded
	if !abort.set(first) || abort.set(errOverlayBudgetExceeded) {
		t.Fatal("Only the first cause may be set")
	}

	if abort.err() != first {
		t.Errorf("Got cause %v, want %v", abort.err(), first)
	}

	abort.fail()
	if abort.recovered() {
		t.Error("A failed merge must be reported")
	}
}

// TestEphemeralSnapshotFileName checks that the file node of a snapshot fits QEMU's node names and differs from the snapshot's.
func TestEphemeralSnapshotFileName(t *testing.T) {
	for _, disk := range []string{"incus_root", "incus_a-very-long-device-name-for-a-disk"} {
		file := ephemeralSnapshotFileName(disk)
		if len(file) > 31 || file == ephemeralSnapshotName(disk) || file == disk {
			t.Errorf("Bad snapshot file node name %q for disk %q", file, disk)
		}
	}
}

// TestQemuOverlayRegistrationAbort checks that registration failures invoke the migration abort callback.
func TestQemuOverlayRegistrationAbort(t *testing.T) {
	for _, command := range []string{"query-blockstats", "block-set-write-threshold"} {
		t.Run(command, func(t *testing.T) {
			d, model := newBug107Fixture(t)
			monitor, err := d.qmpConnect()
			if err != nil {
				t.Fatal(err)
			}

			model.mu.Lock()
			model.addDisk("incus_root-snap", "file")
			model.fileNodes = map[string]string{"incus_root-snapf": "incus_root-snap"}
			model.fail = map[string]error{command: errors.New("Injected watch failure")}
			model.mu.Unlock()

			// The snapshots' file system has room, only the injected command fails.
			err = os.MkdirAll(internalUtil.VarPath("virtual-machines-bitmaps"), 0o700)
			if err != nil {
				t.Fatal(err)
			}

			aborted := make(chan error, 1)
			watch := d.watchMigrationOverlays(monitor, 1024*1024*1024, 64*1024*1024, qemuOverlayReserveMinimum, "free space", func(cause error) {
				aborted <- cause
			})
			defer watch.stop()

			err = watch.add(qemuWatchedOverlay{
				node:    "incus_root-snap",
				file:    "incus_root-snapf",
				initial: 4096,
			})
			if err == nil {
				t.Fatal("Expected registration to fail")
			}

			watch.stop()

			select {
			case cause := <-aborted:
				if !strings.Contains(cause.Error(), "Injected watch failure") {
					t.Fatalf("Unexpected abort cause: %v", cause)
				}

			default:
				t.Fatal("Registration failed without aborting the migration")
			}
		})
	}
}

// TestQemuOverlayWatchShutdown checks that shutdown preserves queued errors and ignores subsequent events.
func TestQemuOverlayWatchShutdown(t *testing.T) {
	var cause error
	watch := &qemuOverlayWatch{
		logger: logger.AddContext(logger.Ctx{}),
		path:   t.TempDir(),
		abort: func(err error) {
			cause = err
		},
		overlays: []qemuWatchedOverlay{{node: "incus_root-snap"}},
		unlisten: func() {},
		chDone:   make(chan struct{}),
		finished: make(chan struct{}),
	}

	chThreshold := make(chan map[string]any, 1)
	chIOError := make(chan map[string]any, 1)
	data := map[string]any{
		"node-name": "incus_root-snap",
		"action":    "report",
		"reason":    "Disk quota exceeded",
	}

	chIOError <- data

	go watch.run(chThreshold, chIOError)
	watch.stop()

	if cause == nil || !strings.Contains(cause.Error(), "Disk quota exceeded") {
		t.Fatalf("Shutdown lost the queued overlay error: %v", cause)
	}

	first := cause
	chIOError <- data
	watch.stop()

	if cause != first {
		t.Fatal("An event after shutdown changed the abort cause")
	}

	err := watch.ioError(data)
	if err != nil {
		t.Fatalf("The stopped watcher accepted a late event: %v", err)
	}

	// A stopped watch no longer checks the free space, its file system may be gone.
	watch.path = filepath.Join(t.TempDir(), "missing")
	err = watch.checkHeadroom()
	if err != nil {
		t.Fatalf("The stopped watcher checked the free space: %v", err)
	}
}

// TestQemuOverlayInitialSizeCharged checks that a snapshot file's own size counts before QEMU wrote to it.
func TestQemuOverlayInitialSizeCharged(t *testing.T) {
	d, model := newBug107Fixture(t)
	monitor, err := d.qmpConnect()
	if err != nil {
		t.Fatal(err)
	}

	model.mu.Lock()
	model.addDisk("incus_root-snap", "file")
	model.fileNodes = map[string]string{"incus_root-snapf": "incus_root-snap"}
	model.mu.Unlock()

	err = os.MkdirAll(internalUtil.VarPath("virtual-machines-bitmaps"), 0o700)
	if err != nil {
		t.Fatal(err)
	}

	aborted := make(chan error, 1)
	watch := d.watchMigrationOverlays(monitor, 100*1024*1024, 10*1024*1024, qemuOverlayReserveMinimum, "free space", func(cause error) {
		aborted <- cause
	})
	defer watch.stop()

	err = watch.add(qemuWatchedOverlay{node: "incus_root-snap", file: "incus_root-snapf", initial: 95 * 1024 * 1024})
	if err == nil || !errors.Is(err, errOverlayBudgetExceeded) {
		t.Fatalf("Expected the snapshot's initial size to exhaust the budget, got: %v", err)
	}

	select {
	case cause := <-aborted:
		if !errors.Is(cause, errOverlayBudgetExceeded) {
			t.Fatalf("Unexpected abort cause: %v", cause)
		}

	default:
		t.Fatal("The exhausted budget didn't abort the migration")
	}
}

// issue460BarrierConn models a migration stream whose Close only ends the current message, like the websocket wrapper.
type issue460BarrierConn struct {
	net.Conn
	barriers atomic.Int32
}

// Close records a barrier without closing the transport.
func (c *issue460BarrierConn) Close() error {
	c.barriers.Add(1)
	return nil
}

// issue460InjectEvent emits an event after the fake handles the selected command.
func issue460InjectEvent(t *testing.T, model *bug107Monitor, commandName string, event map[string]any) {
	t.Helper()

	model.mu.Lock()
	defer model.mu.Unlock()

	model.beforeReply = func(command bug107Command) bool {
		if command.Execute != commandName {
			return true
		}

		model.mu.Lock()
		conn := model.conn
		model.mu.Unlock()

		err := json.NewEncoder(conn).Encode(event)
		if err != nil {
			t.Errorf("Failed sending migration test event: %v", err)
		}

		return true
	}
}

// issue460MigrationRun runs the live send with the supplied stream and storage transfer.
func issue460MigrationRun(t *testing.T, d *qemu, model *bug107Monitor, conn io.ReadWriteCloser, pool *bug107Pool) issue460Run {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	committed := false
	run := issue460Run{d: d, model: model}
	run.err = bug109Run(t, d, model, func() error {
		return d.migrateSendLive(ctx, pool, "", "", 64*1024*1024, conn, bug109Discard{}, nil, &localMigration.VolumeSourceArgs{}, false, &committed)
	})

	for _, command := range issue63Commands(model) {
		run.commands = append(run.commands, command.Execute)
	}

	return run
}

// TestIssue460AbortDisconnectsStorage checks that an abort for the snapshots closes the migration's connections,
// so a storage transfer blocked on its stream ends, as closing the stream would only end its current message.
func TestIssue460AbortDisconnectsStorage(t *testing.T) {
	bug107FakeQemuImg(t)
	d, model := newBug109Fixture(t)

	source, target := net.Pipe()
	t.Cleanup(func() {
		_ = source.Close()
		_ = target.Close()
	})

	stream := &issue460BarrierConn{Conn: source}

	var disconnects atomic.Int32
	key := project.Instance(d.Project().Name, d.Name())
	qemuLiveMigrationsMu.Lock()
	qemuLiveMigrations[key] = &qemuLiveMigration{
		cancel: func() {},
		disconnect: sync.OnceFunc(func() {
			disconnects.Add(1)
			_ = source.Close()
		}),
		handedOver: make(chan struct{}),
		done:       make(chan struct{}),
	}

	qemuLiveMigrationsMu.Unlock()

	t.Cleanup(func() {
		qemuLiveMigrationsMu.Lock()
		delete(qemuLiveMigrations, key)
		qemuLiveMigrationsMu.Unlock()
	})

	issue460InjectEvent(t, model, "blockdev-snapshot", issue460Quota)

	entered := false
	pool := &bug107Pool{check: func() error {
		entered = true
		_ = source.SetReadDeadline(time.Now().Add(5 * time.Second))

		_, err := stream.Read(make([]byte, 1))
		return err
	}}

	run := issue460MigrationRun(t, d, model, stream, pool)
	if !entered {
		t.Fatal("The storage transfer was not exercised")
	}

	if run.err == nil || !strings.Contains(run.err.Error(), "Disk quota exceeded") {
		t.Fatalf("Expected the overlay cause after transport disconnection, got: %v", run.err)
	}

	if errors.Is(run.err, os.ErrDeadlineExceeded) {
		t.Error("Storage transfer reached its deadline instead of being disconnected")
	}

	if disconnects.Load() != 1 {
		t.Errorf("Transport disconnects = %d, want 1", disconnects.Load())
	}

	if stream.barriers.Load() != 0 {
		t.Errorf("Stream barriers = %d, want none: a barrier doesn't end the transfer", stream.barriers.Load())
	}

	issue460Recovered(t, run)
}

// TestIssue460MirroredGuestIO checks that a guest error reported through the mirror filter aborts, unlike a block job error.
func TestIssue460MirroredGuestIO(t *testing.T) {
	cases := []struct {
		name  string
		event string
		abort bool
	}{
		{name: "guest-report", event: "BLOCK_IO_ERROR", abort: true},
		{name: "block-job-error", event: "BLOCK_JOB_ERROR"},
	}

	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			bug107FakeQemuImg(t)
			d, model := newBug109Fixture(t)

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

			issue460InjectEvent(t, model, "blockdev-mirror", map[string]any{
				"event": test.event,
				"data": map[string]any{
					"device":    "",
					"node-name": "#block212",
					"operation": "write",
					"action":    "report",
					"reason":    "Injected mirrored I/O error",
				},
				"timestamp": map[string]any{"seconds": 1, "microseconds": 0},
			})

			pool := &bug107Pool{check: func() error { return nil }}
			run := issue460MigrationRun(t, d, model, source, pool)
			if issue460Index(run.commands, "blockdev-mirror", 0) < 0 {
				t.Fatal("The root mirror was not exercised")
			}

			if test.abort {
				if run.err == nil || !strings.Contains(run.err.Error(), "Injected mirrored I/O error") || !strings.Contains(run.err.Error(), "#block212") {
					t.Fatalf("Expected the mirrored guest error to abort the migration, got: %v", run.err)
				}

				issue460Recovered(t, run)
				return
			}

			if run.err != nil {
				t.Fatalf("A block-job event was treated as a guest I/O error: %v", run.err)
			}

			if issue460Index(run.commands, "migrate-continue", 0) < 0 {
				t.Fatal("The block-job event control never reached handover")
			}
		})
	}
}
