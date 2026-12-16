package drivers

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	localMigration "github.com/lxc/incus/v7/internal/server/migration"
	"github.com/lxc/incus/v7/shared/util"
)

// issue460Quota is the failed write a full ZFS quota hands to the guest: QEMU reports it instead of pausing.
var issue460Quota = map[string]any{
	"event": "BLOCK_IO_ERROR",
	"data": map[string]any{
		"device":    "",
		"node-name": "incus_root-snap",
		"operation": "write",
		"action":    "report",
		"nospace":   false,
		"reason":    "Disk quota exceeded",
	},
	"timestamp": map[string]any{"seconds": 1, "microseconds": 0},
}

// issue460Threshold is the event QEMU sends once the root snapshot's file grew past its write threshold.
var issue460Threshold = map[string]any{
	"event":     "BLOCK_WRITE_THRESHOLD",
	"data":      map[string]any{"node-name": "incus_root-snapf", "amount-exceeded": 65536, "write-threshold": 1024},
	"timestamp": map[string]any{"seconds": 1, "microseconds": 0},
}

// issue460FilterIOError is a failed guest write while the root snapshot is mirrored: QEMU names the unnamed mirror filter.
var issue460FilterIOError = map[string]any{
	"event": "BLOCK_IO_ERROR",
	"data": map[string]any{
		"device":    "",
		"node-name": "#block212",
		"operation": "write",
		"action":    "report",
		"reason":    "Input/output error",
	},
	"timestamp": map[string]any{"seconds": 1, "microseconds": 0},
}

// issue460Options describe a cross-server live copy of the issue 460 fixture.
type issue460Options struct {
	setup       func(d *qemu, model *bug107Monitor) // Changes the fixture before the copy.
	events      []map[string]any                    // Sent once a snapshot takes guest writes.
	grown       map[string]uint64                   // Write offsets reported from then on.
	volumes     *localMigration.VolumeSourceArgs    // The volumes to send, none when nil.
	rootSize    int64                               // The root disk's virtual size, 64 MiB when zero.
	clusterMove string                              // The source member, empty for a copy.
}

// issue460Run is the outcome of a cross-server live copy of the issue 460 fixture.
type issue460Run struct {
	d        *qemu
	model    *bug107Monitor
	err      error
	commands []string
	qemuImg  []string
}

// issue460Send runs a cross-server live copy of the fixture.
// With events, the storage transfer waits up to two seconds for the migration to pause the guest, then fails like a cut transfer.
func issue460Send(t *testing.T, opts issue460Options) issue460Run {
	t.Helper()

	bug107FakeQemuImg(t)
	logPath := filepath.Join(t.TempDir(), "qemu-img.log")
	t.Setenv("INCUS_TEST_QEMU_IMG_LOG", logPath)

	d, model := newBug109Fixture(t)
	if opts.setup != nil {
		opts.setup(d, model)
	}

	model.mu.Lock()
	model.beforeReply = func(command bug107Command) bool {
		if command.Execute != "blockdev-snapshot" {
			return true
		}

		model.mu.Lock()
		encoder := json.NewEncoder(model.conn)
		if opts.grown != nil {
			model.writeOffsets = opts.grown
		}

		model.mu.Unlock()

		for _, event := range opts.events {
			err := encoder.Encode(event)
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

	err := target.SetWriteDeadline(time.Now().Add(10 * time.Second))
	if err != nil {
		t.Fatal(err)
	}

	go func() { _, _ = target.Write([]byte("NBDMAGIC")) }()

	stopped := func() bool {
		model.mu.Lock()
		defer model.mu.Unlock()

		return len(bug107Commands(model.commands, "stop")) > 0
	}

	pool := &bug107Pool{check: func() error {
		if len(opts.events) == 0 {
			return nil
		}

		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			if stopped() {
				return errors.New("Storage transfer connection closed")
			}

			time.Sleep(10 * time.Millisecond)
		}

		return nil
	}}

	volumes := opts.volumes
	if volumes == nil {
		volumes = &localMigration.VolumeSourceArgs{}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	rootSize := opts.rootSize
	if rootSize == 0 {
		rootSize = 64 * 1024 * 1024
	}

	committed := false
	err = bug109Run(t, d, model, func() error {
		return d.migrateSendLive(ctx, pool, opts.clusterMove, "", rootSize, source, nil, bug109Discard{}, nil, volumes, false, &committed)
	})

	run := issue460Run{d: d, model: model, err: err}

	model.mu.Lock()
	for _, command := range model.commands {
		run.commands = append(run.commands, command.Execute)
	}

	model.mu.Unlock()

	content, err := os.ReadFile(logPath)
	if err == nil {
		run.qemuImg = strings.Split(string(content), "\x00")
	}

	return run
}

// issue460Index returns the position of the first command named name at or after start, -1 if there is none.
func issue460Index(commands []string, name string, start int) int {
	for i := max(start, 0); i < len(commands); i++ {
		if commands[i] == name {
			return i
		}
	}

	return -1
}

// issue460Recovered checks that the guest was paused, the root snapshot merged back, then the guest resumed.
func issue460Recovered(t *testing.T, run issue460Run) {
	t.Helper()

	if slices.Contains(run.commands, "migrate-continue") {
		t.Errorf("The migration was handed over after the abort: %v", run.commands)
	}

	stop := issue460Index(run.commands, "stop", 0)
	commit := issue460Index(run.commands, "block-commit", stop)
	resume := issue460Index(run.commands, "cont", commit)
	if stop < 0 || commit < 0 || resume < 0 || slices.Contains(run.commands[stop:commit], "cont") {
		t.Errorf("Expected the guest paused, the snapshot merged back, then the guest resumed: %v", run.commands)
	}
}

// TestIssue460SnapshotPlacement checks that live migration snapshots are created on this member, off the config volume.
func TestIssue460SnapshotPlacement(t *testing.T) {
	var metadataDir string
	var collision string

	run := issue460Send(t, issue460Options{setup: func(d *qemu, _ *bug107Monitor) {
		// A metadata image of a disk named like the root snapshot must survive the migration.
		metadataDir = d.localImageMetadataDir()
		err := os.MkdirAll(metadataDir, 0o700)
		if err != nil {
			t.Fatal(err)
		}

		collision = filepath.Join(metadataDir, "incus_root-snap.qcow2")
		err = os.WriteFile(collision, []byte("metadata"), 0o600)
		if err != nil {
			t.Fatal(err)
		}
	}})
	if run.err != nil {
		t.Fatalf("Migration send failed: %v", run.err)
	}

	created := ""
	for i, arg := range run.qemuImg {
		if arg == "create" && i+3 < len(run.qemuImg) {
			created = run.qemuImg[i+3]
		}
	}

	want := filepath.Join(metadataDir, "migration", "incus_root-snap.qcow2")
	if created != want {
		t.Errorf("Root snapshot created at %q, want %q (config volume %q)", created, want, run.d.Path())
	}

	content, err := os.ReadFile(collision)
	if err != nil || string(content) != "metadata" {
		t.Errorf("The metadata image named like the root snapshot was touched: %q, %v", content, err)
	}

	if util.PathExists(filepath.Join(metadataDir, "migration")) {
		t.Error("The migration snapshot directory was left behind")
	}
}

// TestIssue460SnapshotDirectoryLeftAbsent checks that a migration doesn't leave a metadata directory that wasn't there.
func TestIssue460SnapshotDirectoryLeftAbsent(t *testing.T) {
	var metadataDir string

	run := issue460Send(t, issue460Options{setup: func(d *qemu, _ *bug107Monitor) {
		metadataDir = d.localImageMetadataDir()
		_ = os.RemoveAll(metadataDir)
	}})
	if run.err != nil {
		t.Fatalf("Migration send failed: %v", run.err)
	}

	if util.PathExists(metadataDir) {
		t.Errorf("The migration left %q, which tells older QEMU processes apart", metadataDir)
	}
}

// TestIssue460OverlayFailureAborts checks that a snapshot failing guest writes aborts the migration, merging back while paused.
func TestIssue460OverlayFailureAborts(t *testing.T) {
	cases := []struct {
		name   string
		events []map[string]any
		want   string
	}{
		{name: "quota-report", events: []map[string]any{issue460Quota}, want: "Disk quota exceeded"},
		{name: "nospace-stop", events: []map[string]any{issue36Pause, issue36Stop}, want: "No space left on device"},
		{name: "mirror-filter-report", events: []map[string]any{issue460FilterIOError}, want: "Input/output error"},
	}

	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			run := issue460Send(t, issue460Options{events: test.events})
			if run.err == nil || !strings.Contains(run.err.Error(), test.want) {
				t.Fatalf("Expected the migration to abort for its snapshot (%q), got: %v", test.want, run.err)
			}

			if slices.Contains(run.commands, "migrate") {
				t.Errorf("The state transfer started after the abort: %v", run.commands)
			}

			issue460Recovered(t, run)
		})
	}
}

// TestIssue460BudgetAborts checks that snapshots growing beyond their room abort the migration before they fill it.
func TestIssue460BudgetAborts(t *testing.T) {
	grown := map[string]uint64{}
	run := issue460Send(t, issue460Options{
		setup: func(d *qemu, _ *bug107Monitor) {
			delete(d.expandedDevices["root"], "size.state")
			err := os.MkdirAll(d.localImageMetadataDir(), 0o700)
			if err != nil {
				t.Fatal(err)
			}

			available, err := qemuOverlayAvailable(d.localImageMetadataDir())
			if err != nil {
				t.Fatal(err)
			}

			grown[ephemeralSnapshotFileName(d.blockNodeName("root"))] = uint64(available)
		},
		events: []map[string]any{issue460Threshold},
		grown:  grown,
	})
	if run.err == nil || !errors.Is(run.err, errOverlayBudgetExceeded) || !strings.Contains(run.err.Error(), "free space in") {
		t.Fatalf("Expected the migration to abort for the snapshots' room, got: %v", run.err)
	}

	issue460Recovered(t, run)
}

// TestIssue460BudgetRearms checks that snapshots within their room keep migrating, their thresholds moved on.
func TestIssue460BudgetRearms(t *testing.T) {
	run := issue460Send(t, issue460Options{
		setup:  func(d *qemu, _ *bug107Monitor) { delete(d.expandedDevices["root"], "size.state") },
		events: []map[string]any{issue460Threshold},
		grown:  map[string]uint64{"incus_root-snapf": 100 * 1024 * 1024},
	})
	if run.err != nil {
		t.Fatalf("Migration send failed: %v", run.err)
	}

	thresholds := 0
	for _, command := range run.commands {
		if command == "block-set-write-threshold" {
			thresholds++
		}
	}

	// One threshold when the snapshot was added, one more after its growth was checked.
	if thresholds < 2 {
		t.Errorf("The root snapshot's growth wasn't watched and rearmed: %v", run.commands)
	}
}

// TestIssue460SmallBudgetRefused checks that a migration whose snapshots get too little room is refused before any snapshot.
func TestIssue460SmallBudgetRefused(t *testing.T) {
	run := issue460Send(t, issue460Options{setup: func(d *qemu, _ *bug107Monitor) {
		delete(d.expandedDevices["root"], "size.state")
		err := os.MkdirAll(d.localImageMetadataDir(), 0o700)
		if err != nil {
			t.Fatal(err)
		}

		issue477Proc(t, filepath.Join(d.localImageMetadataDir(), "migration"))
	}})
	if run.err == nil || !strings.Contains(run.err.Error(), "Not enough free space") {
		t.Fatalf("Expected the migration to be refused for too little snapshot room, got: %v", run.err)
	}

	if slices.Contains(run.commands, "blockdev-snapshot") {
		t.Errorf("A snapshot was taken before the refusal: %v", run.commands)
	}
}

// TestIssue460IOStatusGate checks that a failed guest request recorded by a device stops the hand-over of its snapshot.
func TestIssue460IOStatusGate(t *testing.T) {
	run := issue460Send(t, issue460Options{setup: func(_ *qemu, model *bug107Monitor) {
		model.ioStatus = map[string]string{"root": "failed"}
	}})
	if run.err == nil || !strings.Contains(run.err.Error(), "recorded a failed request") {
		t.Fatalf("Expected the migration to abort for the failed device, got: %v", run.err)
	}

	issue460Recovered(t, run)

	cancel := issue460Index(run.commands, "migrate_cancel", 0)
	stop := issue460Index(run.commands, "stop", cancel)
	mirrorCancel := issue460Index(run.commands, "block-job-cancel", cancel)
	if cancel < 0 || stop < 0 || mirrorCancel < 0 || stop > mirrorCancel {
		t.Fatalf("Expected cancellation, a new pause, then mirror cancellation: %v", run.commands)
	}
}

// TestIssue460RecoveryFailureKeepsPaused checks that a snapshot that can't be merged back keeps the guest paused.
func TestIssue460RecoveryFailureKeepsPaused(t *testing.T) {
	run := issue460Send(t, issue460Options{
		setup: func(_ *qemu, model *bug107Monitor) {
			model.fail = map[string]error{"block-commit": errors.New("Injected commit failure")}
		},
		events: []map[string]any{issue460Quota},
	})
	if run.err == nil || !strings.Contains(run.err.Error(), "stays paused") || !strings.Contains(run.err.Error(), "Injected commit failure") {
		t.Fatalf("Expected the migration to report the recovery failure and guest kept paused, got: %v", run.err)
	}

	run.model.mu.Lock()
	_, retained := run.model.nodes["incus_root-snap"]
	run.model.mu.Unlock()

	if !retained {
		t.Fatal("The failed recovery discarded the root snapshot")
	}

	stop := issue460Index(run.commands, "stop", 0)
	if stop < 0 || slices.Contains(run.commands[stop:], "cont") {
		t.Errorf("Expected the guest paused and never resumed: %v", run.commands)
	}
}

// TestIssue460NVMeRefused checks that disks on an NVMe bus are refused a live storage migration before any snapshot.
func TestIssue460NVMeRefused(t *testing.T) {
	cases := []struct {
		name    string
		setup   func(d *qemu, model *bug107Monitor)
		volumes *localMigration.VolumeSourceArgs
	}{
		{name: "root", setup: func(d *qemu, _ *bug107Monitor) { d.expandedDevices["root"]["io.bus"] = "nvme" }},
		{
			name: "dependent",
			setup: func(d *qemu, _ *bug107Monitor) {
				d.expandedDevices["data"] = map[string]string{"type": "disk", "pool": "test", "source": "data", "path": "/data", "io.bus": "nvme"}
			},
			volumes: &localMigration.VolumeSourceArgs{DependentVolumes: []localMigration.DependentVolumeArgs{{Name: "data", DeviceName: "data"}}},
		},
	}

	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			run := issue460Send(t, issue460Options{setup: test.setup, volumes: test.volumes})
			if run.err == nil || !strings.Contains(run.err.Error(), "NVMe") {
				t.Fatalf("Expected the live migration of an NVMe disk to be refused, got: %v", run.err)
			}

			if slices.Contains(run.commands, "blockdev-snapshot") {
				t.Errorf("A snapshot was taken before the refusal: %v", run.commands)
			}
		})
	}
}

// TestIssue460VirtioBlkAdmitted checks that a disk on a bus that pauses the guest keeps migrating live.
func TestIssue460VirtioBlkAdmitted(t *testing.T) {
	run := issue460Send(t, issue460Options{setup: func(d *qemu, _ *bug107Monitor) {
		d.expandedDevices["root"]["io.bus"] = "virtio-blk"
	}})
	if run.err != nil {
		t.Fatalf("Migration send failed: %v", run.err)
	}
}
