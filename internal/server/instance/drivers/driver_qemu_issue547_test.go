package drivers

import (
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"

	localMigration "github.com/lxc/incus/v7/internal/server/migration"
	internalUtil "github.com/lxc/incus/v7/internal/util"
)

// issue547Available measures the snapshot filesystem and checks the growth fixtures have enough room.
func issue547Available(t *testing.T) int64 {
	t.Helper()

	path := internalUtil.VarPath("virtual-machines-bitmaps")
	err := os.MkdirAll(path, 0o700)
	if err != nil {
		t.Fatal(err)
	}

	available, err := qemuOverlayAvailable(path)
	if err != nil {
		t.Fatal(err)
	}

	if available < 3*1024*1024*1024 {
		t.Fatalf("The issue 547 tests need at least 3 GiB available, got %d bytes", available)
	}

	return available
}

// issue547Allowed reads the decimal snapshot budget from a budget-exhaustion error.
func issue547Allowed(t *testing.T, err error) float64 {
	t.Helper()

	match := regexp.MustCompile(`\([0-9.]+[kMGTPE]?B in use, ([0-9.]+)([kMGTPE]?B) allowed\)`).FindStringSubmatch(err.Error())
	if match == nil {
		t.Fatalf("Missing snapshot usage and budget in error: %v", err)
	}

	value, parseErr := strconv.ParseFloat(match[1], 64)
	if parseErr != nil {
		t.Fatal(parseErr)
	}

	return value * map[string]float64{"B": 1, "kB": 1e3, "MB": 1e6, "GB": 1e9, "TB": 1e12, "PB": 1e15, "EB": 1e18}[match[2]]
}

// TestIssue547MigrationBudget checks large roots, explicit state sizes and shared-root dependents.
func TestIssue547MigrationBudget(t *testing.T) {
	const mib = int64(1024 * 1024)
	const gib = 1024 * mib
	const rootSize = 2 * 1024 * gib

	cases := []struct {
		name      string
		stateSize string
		growth    int64
		shared    bool
		abort     bool
	}{
		{name: "two-tib-default", growth: gib},
		{name: "budget-abort", abort: true},
		{name: "explicit-state-size", stateSize: "64MiB", growth: 256 * mib},
		{name: "shared-root-dependent", shared: true, abort: true},
	}

	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			var available int64
			grown := map[string]uint64{}
			event := map[string]any{
				"event":     "BLOCK_WRITE_THRESHOLD",
				"timestamp": map[string]any{"seconds": 1, "microseconds": 0},
			}

			opts := issue460Options{
				rootSize: rootSize,
				events:   []map[string]any{event},
				grown:    grown,
			}

			opts.setup = func(d *qemu, model *bug107Monitor) {
				delete(d.expandedDevices["root"], "size.state")
				if test.stateSize != "" {
					d.expandedDevices["root"]["size.state"] = test.stateSize
				}

				available = issue547Available(t)
				growth := test.growth
				if test.abort {
					growth = available
				} else {
					reserve := qemuOverlayReserve(available)
					budget := (available - reserve) / 2
					margin := min(max(reserve/2, qemuOverlayMarginMinimum), budget/8)
					if growth >= budget-margin {
						t.Fatalf("Growth fixture %d does not fit below budget %d minus margin %d", growth, budget, margin)
					}
				}

				disk := d.blockNodeName("root")
				if test.shared {
					d.expandedDevices["data"] = map[string]string{"type": "disk", "pool": "test", "source": "data", "path": "/data"}
					disk = d.blockNodeName("data")
					model.mu.Lock()
					model.addDisk(disk, "file").written = map[int]bool{}
					model.devices["data"] = disk
					model.mu.Unlock()
				}

				file := ephemeralSnapshotFileName(disk)
				grown[file] = uint64(growth)
				event["data"] = map[string]any{"node-name": file, "amount-exceeded": 65536, "write-threshold": 1024}
			}

			if test.shared {
				opts.clusterMove = "source"
				opts.volumes = &localMigration.VolumeSourceArgs{
					DependentVolumes: []localMigration.DependentVolumeArgs{{Name: "data", DeviceName: "data", VolumeSize: 64 * mib}},
				}
			}

			run := issue460Send(t, opts)
			root := run.d.blockNodeName("root")
			if test.shared {
				for _, command := range issue63Commands(run.model) {
					if command.Execute == "blockdev-snapshot" && command.Arguments.Node == root {
						t.Fatal("The shared-root fixture transferred the root disk")
					}
				}
			} else {
				path := filepath.Join(run.d.localImageMetadataDir(), "migration", ephemeralSnapshotName(root)+".qcow2")
				found := false
				for i, arg := range run.qemuImg {
					if arg == "create" && i+4 < len(run.qemuImg) && run.qemuImg[i+3] == path {
						found = true
						if run.qemuImg[i+4] != strconv.FormatInt(rootSize, 10) {
							t.Fatalf("Root snapshot virtual size = %q, want %d", run.qemuImg[i+4], rootSize)
						}
					}
				}

				if !found {
					t.Fatalf("Missing root snapshot creation in qemu-img arguments: %v", run.qemuImg)
				}
			}

			if test.abort {
				if run.err == nil {
					t.Fatal("Expected the snapshot budget to abort the migration")
				}

				allowed := issue547Allowed(t, run.err)
				if allowed < 0.4*float64(available) || allowed > 0.5*float64(available) {
					t.Fatalf("Allowed %.0f bytes, want 40-50%% of %d: %v", allowed, available, run.err)
				}

				if !strings.Contains(run.err.Error(), "free space in") || strings.Contains(run.err.Error(), "size.state") {
					t.Fatalf("Unexpected budget advice: %v", run.err)
				}

				issue460Recovered(t, run)
				return
			}

			if run.err != nil {
				t.Fatalf("Snapshot growth within the filesystem budget aborted the send: %v", run.err)
			}

			commit := issue460Index(run.commands, "block-commit", 0)
			if commit < 0 || issue460Index(run.commands, "migrate-continue", commit) < 0 {
				t.Fatalf("The root snapshot was not finalized before handover: %v", run.commands)
			}

			// One threshold when the snapshot was added, one more after its growth was checked.
			thresholds := 0
			for _, command := range run.commands {
				if command == "block-set-write-threshold" {
					thresholds++
				}
			}

			if thresholds < 2 {
				t.Errorf("The snapshot's growth wasn't checked and rearmed: %v", run.commands)
			}
		})
	}
}

// TestIssue547RecoveryHeadroom checks migration recovery room and the NBD exclusion.
func TestIssue547RecoveryHeadroom(t *testing.T) {
	const mib = int64(1024 * 1024)

	for _, name := range []string{"migration", "migration-room-left", "nbd-control"} {
		t.Run(name, func(t *testing.T) {
			d, model := newBug107Fixture(t)
			available := issue547Available(t)
			monitor, err := d.qmpConnect()
			if err != nil {
				t.Fatal(err)
			}

			// The snapshot is as large as the free space, or a third of it when there's room left to merge it back.
			usage := uint64(available)
			if name == "migration-room-left" {
				usage = uint64(available / 3)
			}

			model.mu.Lock()
			model.addDisk("incus_root-snap", "file")
			model.fileNodes = map[string]string{"incus_root-snapf": "incus_root-snap"}
			model.writeOffsets = map[string]uint64{"incus_root-snapf": usage}
			model.mu.Unlock()

			aborted := make(chan error, 1)
			var watch *qemuOverlayWatch
			if name == "nbd-control" {
				watch, err = d.watchNBDOverlays(monitor, internalUtil.VarPath("virtual-machines-bitmaps"), internalUtil.VarPath("virtual-machines-bitmaps"))
				if err != nil {
					t.Fatal(err)
				}

				admitted := watch.budget + watch.reserve
				if watch.budget != admitted-qemuOverlayReserve(admitted) {
					watch.stop()
					t.Fatalf("NBD budget %d does not retain its admission formula for %d available bytes", watch.budget, admitted)
				}

				// Let this control reach headroom instead of failing its ordinary NBD budget first.
				watch.mu.Lock()
				watch.budget = 2 * available
				watch.mu.Unlock()
			} else {
				watch = d.watchMigrationOverlays(monitor, internalUtil.VarPath("virtual-machines-bitmaps"), 2*available, 64*mib, qemuOverlayReserveMinimum, "free space", func(cause error) {
					aborted <- cause
				})
			}

			defer watch.stop()

			err = watch.add(qemuWatchedOverlay{node: "incus_root-snap", file: "incus_root-snapf", initial: 4096})
			if name == "migration-room-left" {
				// Only the snapshots' current size is kept for merging them back, not their whole budget.
				if err != nil {
					t.Fatalf("A snapshot that can still be merged back aborted the migration: %v", err)
				}

				err = watch.checkHeadroom()
				if err != nil {
					t.Fatalf("The headroom tick aborted a migration that can still merge its snapshot back: %v", err)
				}

				return
			}

			if name == "nbd-control" {
				if err != nil {
					t.Fatalf("NBD snapshots were charged merge-back room: %v", err)
				}

				err = watch.checkHeadroom()
				if err != nil {
					t.Fatalf("NBD headroom tick was charged merge-back room: %v", err)
				}

				return
			}

			if err == nil || !strings.Contains(err.Error(), "for merging the snapshots back") {
				t.Fatalf("Expected the merge-back headroom check to fail, got: %v", err)
			}

			select {
			case cause := <-aborted:
				if !strings.Contains(cause.Error(), "for merging the snapshots back") {
					t.Fatalf("Unexpected abort: %v", cause)
				}

			default:
				t.Fatal("Insufficient merge-back headroom did not abort the migration")
			}

			// The timer must use the complete rescan's cached usage without querying the monitor again.
			model.mu.Lock()
			model.writeOffsets["incus_root-snapf"] = 0
			model.mu.Unlock()
			err = watch.checkHeadroom()
			if err == nil || !strings.Contains(err.Error(), "for merging the snapshots back") {
				t.Fatalf("The headroom tick lost the cached snapshot usage: %v", err)
			}
		})
	}
}

// TestIssue547WatchMargin preserves the exact small-budget threshold control without a size.state cap.
func TestIssue547WatchMargin(t *testing.T) {
	const mib = int64(1024 * 1024)

	d, model := newBug107Fixture(t)
	issue547Available(t)
	monitor, err := d.qmpConnect()
	if err != nil {
		t.Fatal(err)
	}

	model.mu.Lock()
	model.addDisk("incus_root-snap", "file")
	model.fileNodes = map[string]string{"incus_root-snapf": "incus_root-snap"}
	model.mu.Unlock()

	aborted := make(chan error, 1)
	watch := d.watchMigrationOverlays(monitor, internalUtil.VarPath("virtual-machines-bitmaps"), 64*mib, 8*mib, qemuOverlayReserveMinimum, "free space", func(cause error) {
		aborted <- cause
	})
	defer watch.stop()

	err = watch.add(qemuWatchedOverlay{node: "incus_root-snap", file: "incus_root-snapf", initial: 4096})
	if err != nil {
		t.Fatal(err)
	}

	model.mu.Lock()
	model.writeOffsets = map[string]uint64{"incus_root-snapf": uint64(4 * mib)}
	model.mu.Unlock()
	err = watch.rearm()
	if err != nil {
		t.Fatal(err)
	}

	var threshold uint64
	for _, command := range issue63Commands(model) {
		if command.Execute == "block-set-write-threshold" && command.Arguments.NodeName == "incus_root-snapf" {
			threshold = command.Arguments.WriteThreshold
		}
	}

	if threshold != uint64(12*mib) {
		t.Fatalf("Threshold = %d, want 4 MiB usage plus 8 MiB margin", threshold)
	}

	select {
	case cause := <-aborted:
		t.Fatalf("The small-budget control aborted: %v", cause)
	default:
	}
}
