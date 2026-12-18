package drivers

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"io"
	"math"
	"net"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/lxc/incus/v7/internal/linux"
	localMigration "github.com/lxc/incus/v7/internal/server/migration"
	internalUtil "github.com/lxc/incus/v7/internal/util"
)

// issue504Options describe a live send whose snapshots' file system changes once the root snapshot takes guest writes.
type issue504Options struct {
	limit  string        // The root disk's size.state, the fixture's when empty.
	swap   string        // "zero" redirects the bitmap parent to a file system without free space, "failed" to a missing one.
	vacate bool          // Removes the empty migration scratch directory, the bitmap parent stays.
	fill   int64         // Bytes of incompressible data another writer puts on the snapshots' file system.
	offset uint64        // The root snapshot's write offset from then on.
	event  bool          // Sends a write threshold event for the root snapshot.
	wait   time.Duration // How long the storage transfer waits for the guest to be paused.
}

// issue504Run is the outcome of a live send of the issue 504 fixture.
type issue504Run struct {
	issue460Run

	paused     time.Duration // From entering the send to the first stop command, zero without one.
	boundary   int           // The commands sent before the root snapshot took guest writes.
	thresholds []uint64      // The root snapshot's write thresholds set from then on.
	fillErr    error         // Why the other writer failed, nil when it wrote everything.
	consumed   int64         // The free space the other writer took, measured.
	left       int64         // The free space measured after the other writer.
	available  int64         // The free space measured right before the send.
}

// issue504Available measures the bytes unprivileged writers can still use on the file system holding path.
func issue504Available(path string) (int64, error) {
	fsStat, err := linux.StatVFS(path)
	if err != nil {
		return 0, err
	}

	return int64(min(fsStat.Bavail*uint64(fsStat.Bsize), math.MaxInt64)), nil
}

// issue504Reserve returns the free space an abort reports as kept for other writers, -1 when it reports none.
func issue504Reserve(err error) float64 {
	kept := regexp.MustCompile(`, ([0-9.]+)([kMGTPE]?B) kept for other writers`).FindStringSubmatch(err.Error())
	if kept == nil {
		return -1
	}

	value, parseErr := strconv.ParseFloat(kept[1], 64)
	if parseErr != nil {
		return -1
	}

	// The sizes in the message are decimal, as units.GetByteSizeString writes them.
	return value * map[string]float64{"B": 1, "kB": 1e3, "MB": 1e6, "GB": 1e9, "TB": 1e12, "PB": 1e15, "EB": 1e18}[kept[2]]
}

// issue504Fill writes size bytes of incompressible data into dir, and returns the free space it took and the free space left.
func issue504Fill(dir string, size int64) (int64, int64, error) {
	before, err := issue504Available(dir)
	if err != nil {
		return 0, 0, err
	}

	file, err := os.Create(filepath.Join(dir, "issue504-writer"))
	if err != nil {
		return 0, 0, err
	}

	defer func() { _ = file.Close() }()

	_, err = io.CopyN(file, rand.Reader, size)
	if err != nil {
		return 0, 0, err
	}

	err = file.Sync()
	if err != nil {
		return 0, 0, err
	}

	after, err := issue504Available(dir)
	if err != nil {
		return 0, 0, err
	}

	return before - after, after, nil
}

// issue504Send runs a cross-server live copy of the fixture, its bitmap parent redirected to a temporary directory.
func issue504Send(t *testing.T, opts issue504Options) issue504Run {
	t.Helper()

	bug107FakeQemuImg(t)
	d, model := newBug109Fixture(t)
	if opts.limit != "" {
		d.expandedDevices["root"]["size.state"] = opts.limit
	}

	stable := internalUtil.VarPath("virtual-machines-bitmaps")
	err := os.Symlink(t.TempDir(), stable)
	if err != nil {
		t.Fatal(err)
	}

	available, err := issue504Available(stable)
	if err != nil {
		t.Fatal(err)
	}

	if available < 1024*1024*1024 {
		t.Fatalf("The issue 504 tests need at least 1 GiB available in the temporary directory, got %d bytes", available)
	}

	replacement := stable + ".next"
	switch opts.swap {
	case "zero":
		issue477Proc(t, replacement)
	case "failed":
		err = os.Symlink(filepath.Join(t.TempDir(), "missing"), replacement)
		if err != nil {
			t.Fatal(err)
		}

		_, err = linux.StatVFS(replacement)
		if err == nil {
			t.Fatal("Expected a dangling symlink to fail StatVFS")
		}
	}

	run := issue504Run{boundary: -1, available: available}
	root := ephemeralSnapshotFileName(d.blockNodeName("root"))

	var start time.Time
	var pausedAt time.Time

	model.mu.Lock()
	model.beforeReply = func(command bug107Command) bool {
		if command.Execute == "stop" {
			model.mu.Lock()
			if pausedAt.IsZero() {
				pausedAt = time.Now()
			}

			model.mu.Unlock()
			return true
		}

		if command.Execute != "blockdev-snapshot" {
			return true
		}

		if opts.swap != "" {
			err := os.Rename(replacement, stable)
			if err != nil {
				t.Error(err)
			}
		}

		if opts.vacate {
			err := os.Remove(filepath.Join(d.localImageMetadataDir(), "migration"))
			if err != nil {
				t.Error(err)
			}
		}

		if opts.fill > 0 {
			consumed, left, err := issue504Fill(stable, opts.fill)
			run.fillErr = err
			run.consumed = consumed
			run.left = left
		}

		model.mu.Lock()
		run.boundary = len(model.commands)
		if opts.offset > 0 {
			model.writeOffsets = map[string]uint64{root: opts.offset}
		}

		encoder := json.NewEncoder(model.conn)
		model.mu.Unlock()

		if opts.event {
			err := encoder.Encode(map[string]any{
				"event":     "BLOCK_WRITE_THRESHOLD",
				"data":      map[string]any{"node-name": root, "amount-exceeded": 65536, "write-threshold": 1024},
				"timestamp": map[string]any{"seconds": 1, "microseconds": 0},
			})
			if err != nil {
				t.Error(err)
			}
		}

		return true
	}

	model.mu.Unlock()

	source, target := net.Pipe()
	t.Cleanup(func() {
		_ = source.Close()
		_ = target.Close()
	})

	err = target.SetWriteDeadline(time.Now().Add(20 * time.Second))
	if err != nil {
		t.Fatal(err)
	}

	go func() { _, _ = target.Write([]byte("NBDMAGIC")) }()

	// The root snapshot's thresholds set since it took guest writes.
	rearmed := func() []uint64 {
		model.mu.Lock()
		defer model.mu.Unlock()

		thresholds := []uint64{}
		if run.boundary < 0 {
			return thresholds
		}

		for _, command := range model.commands[run.boundary:] {
			if command.Execute == "block-set-write-threshold" && command.Arguments.NodeName == root {
				thresholds = append(thresholds, command.Arguments.WriteThreshold)
			}
		}

		return thresholds
	}

	pool := &bug107Pool{check: func() error {
		// The transfer ends once the guest is paused, or once a sent event was acted on.
		deadline := time.Now().Add(opts.wait)
		for time.Now().Before(deadline) {
			model.mu.Lock()
			stopped := len(bug107Commands(model.commands, "stop")) > 0
			model.mu.Unlock()

			if stopped {
				return errors.New("Storage transfer connection closed")
			}

			if opts.event && len(rearmed()) > 0 {
				return nil
			}

			time.Sleep(10 * time.Millisecond)
		}

		return nil
	}}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	committed := false
	run.d = d
	run.model = model
	run.err = bug109Run(t, d, model, func() error {
		start = time.Now()
		return d.migrateSendLive(ctx, pool, "", "", 64*1024*1024, source, bug109Discard{}, nil, &localMigration.VolumeSourceArgs{}, false, &committed)
	})

	model.mu.Lock()
	for _, command := range model.commands {
		run.commands = append(run.commands, command.Execute)
	}

	if !pausedAt.IsZero() {
		run.paused = pausedAt.Sub(start)
	}

	model.mu.Unlock()

	run.thresholds = rearmed()
	t.Logf("Send ended after %s, paused after %s: %v", time.Since(start).Round(time.Millisecond), run.paused.Round(time.Millisecond), run.err)

	return run
}

// TestIssue504FreeSpace checks live migration aborts and paused recovery when filesystem headroom is low or cannot be checked.
func TestIssue504FreeSpace(t *testing.T) {
	const mib = 1024 * 1024

	// The guest stays paused until the snapshot is merged back, and the migration isn't handed over.
	aborted := func(want string) func(t *testing.T, run issue504Run) {
		return func(t *testing.T, run issue504Run) {
			if run.err == nil || !strings.Contains(run.err.Error(), want) {
				t.Fatalf("Expected the send to abort with %q, got: %v", want, run.err)
			}

			issue460Recovered(t, run.issue460Run)
		}
	}

	// The send is handed over after its snapshot's growth was checked.
	completed := func(t *testing.T, run issue504Run) {
		if run.err != nil {
			t.Fatalf("Send failed: %v", run.err)
		}

		if !slices.Contains(run.commands, "migrate-continue") {
			t.Errorf("The send wasn't handed over: %v", run.commands)
		}

		if len(run.thresholds) == 0 {
			t.Errorf("The root snapshot's growth wasn't checked after it took guest writes: %v", run.commands)
		}
	}

	cases := []struct {
		name  string
		opts  issue504Options
		check func(t *testing.T, run issue504Run)
	}{
		{
			// A snapshot within its budget on a file system with room keeps migrating.
			name:  "ample-event",
			opts:  issue504Options{offset: 100 * mib, event: true, wait: 4 * time.Second},
			check: completed,
		},
		{
			// Other writers took the free space, the snapshot's growth event finds it gone. The capped budget makes the
			// reserve tell a tenth of the admission sample from all of it but the budget.
			name: "zero-event",
			opts: issue504Options{limit: "64MiB", swap: "zero", offset: 4 * mib, event: true, wait: 4 * time.Second},
			check: func(t *testing.T, run issue504Run) {
				aborted("fell below what other writers need")(t, run)

				// The migration passes its watch a tenth of the free space it saw, rather than all of it but the budget
				// or a fixed minimum; a band from a twentieth to half of the free space measured before the send
				// leaves room for other activity.
				reserve := issue504Reserve(run.err)
				if reserve <= float64(run.available)/20 || reserve >= float64(run.available)/2 {
					t.Errorf("The abort must report a reserve between a twentieth and half of the %d bytes available before the send: %v", run.available, run.err)
				}

				// The event aborted the send, before any periodic check could.
				if run.paused <= 0 || run.paused >= 5*time.Second {
					t.Errorf("The send was paused %s after it started, the growth event wasn't acted on", run.paused)
				}
			},
		},
		{
			// A free space check that fails aborts too.
			name: "failed-event",
			opts: issue504Options{swap: "failed", offset: 100 * mib, event: true, wait: 4 * time.Second},
			check: func(t *testing.T, run issue504Run) {
				aborted("failed checking free space")(t, run)

				if run.paused <= 0 || run.paused >= 5*time.Second {
					t.Errorf("The send was paused %s after it started, the growth event wasn't acted on", run.paused)
				}
			},
		},
		{
			// A guest writing nothing still notices other writers taking the free space.
			name:  "zero-tick",
			opts:  issue504Options{swap: "zero", wait: 8 * time.Second},
			check: aborted("fell below what other writers need"),
		},
		{
			// Another writer takes more than the snapshots' budget: the free space kept for other writers is a tenth
			// of what was available at admission, not all of it but the budget. Writing four budgets leaves room for
			// other activity on the file system.
			name: "capped-other-writer",
			opts: issue504Options{limit: "64MiB", fill: 256 * mib, offset: 4 * mib, event: true, wait: 4 * time.Second},
			check: func(t *testing.T, run issue504Run) {
				// This row requires the other writer's data, measured consumption beyond the capped budget and
				// sufficient remaining headroom.
				if run.fillErr != nil || run.consumed <= 56*mib || run.left-max(run.available/10, 32*mib) < 8*mib {
					t.Skipf("Filesystem conditions invalidated the pressure fixture: %v, %d bytes consumed, %d left, %d available before the send", run.fillErr, run.consumed, run.left, run.available)
				}

				completed(t, run)
			},
		},
		{
			// The scratch directory may go while the snapshot is open, and thresholds stay one margin beyond observed growth.
			name: "margin-stable-parent",
			opts: issue504Options{limit: "64MiB", vacate: true, offset: 4 * mib, event: true, wait: 4 * time.Second},
			check: func(t *testing.T, run issue504Run) {
				completed(t, run)

				// A 64 MiB budget has an 8 MiB margin.
				if len(run.thresholds) > 0 && run.thresholds[len(run.thresholds)-1] != 12*mib {
					t.Errorf("Root snapshot rearmed at %v, want %d after 4 MiB of growth", run.thresholds, 12*mib)
				}
			},
		},
	}

	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			test.check(t, issue504Send(t, test.opts))
		})
	}
}
