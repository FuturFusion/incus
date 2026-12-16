package drivers

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"os"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	localMigration "github.com/lxc/incus/v7/internal/server/migration"
	"github.com/lxc/incus/v7/internal/server/sys"
	"github.com/lxc/incus/v7/shared/logger"
)

// issue159Logger records the warnings logged through an instance's logger.
type issue159Logger struct {
	logger.Logger

	mu       sync.Mutex
	warnings []string
}

// Warn records the message with its context.
func (l *issue159Logger) Warn(msg string, args ...logger.Ctx) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.warnings = append(l.warnings, fmt.Sprint(msg, args))
}

// matching returns the recorded warnings containing text.
func (l *issue159Logger) matching(text string) []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.DeleteFunc(slices.Clone(l.warnings), func(warning string) bool { return !strings.Contains(warning, text) })
}

// issue159Route is a live migration path: shared storage or a storage transfer, over one or several connections.
type issue159Route struct {
	transfer bool
	multifd  bool
}

// newIssue159Fixture returns a running VM whose root disk runs on a running-snapshot overlay, and the two root nodes.
func newIssue159Fixture(t *testing.T, route issue159Route) (*qemu, *bug107Monitor, *issue159Logger, *bug107Node, *bug107Node) {
	t.Helper()

	d, model := newBug109Fixture(t)
	if route.multifd {
		issue63PID(t, d)
	}

	log := &issue159Logger{Logger: d.logger}
	d.logger = log

	root := d.blockNodeName("root")
	top := qcow2OverlayName(root, 1)

	model.mu.Lock()
	defer model.mu.Unlock()

	overlay := model.addDisk(top, "host_device")
	overlay.backing = root
	model.devices["root"] = top
	model.normalize()

	return d, model, log, model.nodes[root], overlay
}

// issue159Send runs a live migration send whose target accepted or declined the dirty bitmaps.
func issue159Send(ctx context.Context, t *testing.T, d *qemu, model *bug107Monitor, route issue159Route, dirtyBitmaps bool) (bool, error) {
	t.Helper()

	clusterMoveSourceName := "source"
	var filesystemConn io.ReadWriteCloser
	if route.transfer {
		// A cross-server copy transfers the storage through the migration snapshot.
		bug107FakeQemuImg(t)
		clusterMoveSourceName = ""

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
		filesystemConn = source
	}

	var extra []io.ReadWriteCloser
	if route.multifd {
		extra = []io.ReadWriteCloser{bug109Discard{}}
	}

	pool := &bug107Pool{check: func() error { return nil }}
	committed := false
	err := bug109Run(t, d, model, func() error {
		return d.migrateSendLive(ctx, pool, clusterMoveSourceName, "", 64*1024*1024, filesystemConn, nil, bug109Discard{}, extra, &localMigration.VolumeSourceArgs{}, dirtyBitmaps, &committed)
	})

	return committed, err
}

// issue159Started returns the migration setup in force at the first migrate.
func issue159Started(t *testing.T, model *bug107Monitor) issue159Migration {
	t.Helper()

	model.mu.Lock()
	defer model.mu.Unlock()

	if len(model.migrations) == 0 {
		t.Fatal("No migration was started")
	}

	return model.migrations[0]
}

// TestIssue62LiveBitmapCapability checks that the dirty bitmaps the target accepted travel on every live migration path.
func TestIssue62LiveBitmapCapability(t *testing.T) {
	cases := []struct {
		name         string
		route        issue159Route
		dirtyBitmaps bool
	}{
		{name: "shared_single", route: issue159Route{}, dirtyBitmaps: true},
		{name: "transfer_single", route: issue159Route{transfer: true}, dirtyBitmaps: true},
		{name: "shared_multifd", route: issue159Route{multifd: true}, dirtyBitmaps: true},
		{name: "transfer_multifd", route: issue159Route{transfer: true, multifd: true}, dirtyBitmaps: true},
		{name: "declined", route: issue159Route{}, dirtyBitmaps: false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			d, model, _, _, top := newIssue159Fixture(t, tc.route)

			model.mu.Lock()
			issue61Bitmap(top, "B", 65536, true, true, 1)
			model.mu.Unlock()

			_, err := issue159Send(context.Background(), t, d, model, tc.route, tc.dirtyBitmaps)
			if err != nil {
				t.Fatalf("Migration send failed: %v", err)
			}

			started := issue159Started(t, model)
			if started.capabilities["dirty-bitmaps"] != tc.dirtyBitmaps {
				t.Errorf("dirty-bitmaps in force at migrate is %t, want %t", started.capabilities["dirty-bitmaps"], tc.dirtyBitmaps)
			}

			if !tc.dirtyBitmaps && started.mapping != nil {
				t.Errorf("A declined bitmap migration set a bitmap mapping: %+v", *started.mapping)
			}
		})
	}
}

// TestIssue62StateFileKeepsBitmapsOff checks that a state file never gets the dirty bitmaps, even after a live migration enabled them.
func TestIssue62StateFileKeepsBitmapsOff(t *testing.T) {
	d, model := newIssue63Fixture(t, false)
	d.dbType = instancetype.VM
	d.expandedConfig["migration.stateful"] = "true"
	d.localConfig["volatile.vm.definition"] = "pc"
	d.state.OS = &sys.OS{}

	err := os.MkdirAll(d.Path(), 0o700)
	if err != nil {
		t.Fatal(err)
	}

	monitor, err := d.qmpConnect()
	if err != nil {
		t.Fatal(err)
	}

	err = monitor.MigrateSetCapabilities(map[string]bool{"dirty-bitmaps": true})
	if err != nil {
		t.Fatal(err)
	}

	model.mu.Lock()
	model.status = "running"
	model.beforeReply = func(command bug107Command) bool {
		if command.Execute == "migrate" {
			// End the save at once, only the setup in force matters here.
			model.mu.Lock()
			model.migration = "failed"
			model.mu.Unlock()
		}

		return true
	}

	model.mu.Unlock()

	_ = d.saveState(monitor)

	started := issue159Started(t, model)
	if started.capabilities["dirty-bitmaps"] {
		t.Error("The state file save ran with dirty-bitmaps on")
	}
}

// TestIssue159LiveBitmapMapping checks that each disk's top bitmaps go to the node the target opens as that disk's top.
func TestIssue159LiveBitmapMapping(t *testing.T) {
	for name, route := range map[string]issue159Route{
		"shared_single":    {},
		"shared_multifd":   {multifd: true},
		"transfer_multifd": {transfer: true, multifd: true},
	} {
		t.Run(name, func(t *testing.T) {
			d, model, _, root, top := newIssue159Fixture(t, route)
			data := d.blockNodeName("data")
			d.expandedDevices["data"] = deviceConfig.Device{"type": "disk"}
			d.expandedDevices["share"] = deviceConfig.Device{"type": "disk", "path": "/mnt/share", "source": "/srv/share"}

			model.mu.Lock()
			model.addDisk(data, "host_device")
			model.devices["data"] = data
			model.normalize()

			// A bitmap a snapshot left below the top before bitmaps moved with it, and the top's own bitmaps.
			issue61Bitmap(root, "S", 65536, true, true, 1)
			issue61Bitmap(top, "B", 65536, true, true, 1, 2)
			issue61Bitmap(top, "T", 131072, false, true, 2)
			model.mu.Unlock()

			_, err := issue159Send(context.Background(), t, d, model, route, true)
			if err != nil {
				t.Fatalf("Migration send failed: %v", err)
			}

			started := issue159Started(t, model)
			if started.mapping == nil {
				t.Fatal("No dirty bitmap mapping was in force at migrate")
			}

			want := []issue159MappedNode{
				{NodeName: top.name, Alias: root.name, Bitmaps: []issue159MappedBitmap{{Name: "B", Alias: "B"}, {Name: "T", Alias: "T"}}},
				{NodeName: data, Alias: data, Bitmaps: []issue159MappedBitmap{}},
			}

			if !reflect.DeepEqual(*started.mapping, want) {
				t.Errorf("Bitmap mapping at migrate = %+v, want %+v", *started.mapping, want)
			}
		})
	}
}

// TestIssue159InconsistentTopBitmap checks that an unusable top bitmap can't fail the migration, and that a busy one refuses it before any change.
func TestIssue159InconsistentTopBitmap(t *testing.T) {
	for _, mode := range []string{"inconsistent_single", "inconsistent_multifd", "busy_single", "busy_multifd"} {
		t.Run(mode, func(t *testing.T) {
			route := issue159Route{multifd: strings.HasSuffix(mode, "_multifd")}
			mode, _, _ := strings.Cut(mode, "_")
			d, model, log, root, top := newIssue159Fixture(t, route)

			model.mu.Lock()
			issue61Bitmap(top, "C", 65536, true, true, 1)
			issue61Bitmap(root, "L", 65536, true, false).inconsistent = true
			switch mode {
			case "inconsistent":
				issue61Bitmap(top, "I", 65536, true, false).inconsistent = true
			case "busy":
				issue61Bitmap(top, "I", 65536, true, false).inconsistent = true
				issue61Bitmap(top, "X", 65536, true, false).busy = true
			}

			model.beforeReply = func(command bug107Command) bool {
				if command.Execute == "migrate" && mode == "inconsistent" && len(log.matching("Dropped inconsistent dirty bitmap before migration")) != 1 {
					t.Error("Expected the inconsistent bitmap warning before migrate")
				}

				return true
			}

			model.mu.Unlock()

			committed, err := issue159Send(context.Background(), t, d, model, route, true)

			model.mu.Lock()
			defer model.mu.Unlock()

			if mode == "busy" {
				if err == nil || !strings.Contains(err.Error(), fmt.Sprintf("Dirty bitmap %q of %q is in use", "X", top.name)) {
					t.Errorf("Expected the busy bitmap to refuse the migration, got %v", err)
				}

				if len(bug107Commands(model.commands, "migrate")) != 0 || len(bug107Commands(model.commands, "transaction")) != 0 {
					t.Error("The refused migration changed bitmaps or started")
				}

				return
			}

			if err != nil || !committed {
				t.Fatalf("Migration with an inconsistent top bitmap failed: %v (committed %t)", err, committed)
			}

			// The removal came before the migration started.
			removed := false
			for _, command := range model.commands {
				if command.Execute == "migrate" {
					break
				}

				for _, action := range command.Arguments.Actions {
					if command.Execute == "transaction" && action.Type == "block-dirty-bitmap-remove" && action.Data.Node == top.name && action.Data.Name == "I" {
						removed = true
					}
				}
			}

			if !removed {
				t.Error("The inconsistent top bitmap wasn't removed before the migration")
			}

			want := []issue159MappedNode{{NodeName: top.name, Alias: root.name, Bitmaps: []issue159MappedBitmap{{Name: "C", Alias: "C"}}}}
			if len(model.migrations) == 0 || model.migrations[0].mapping == nil || !reflect.DeepEqual(*model.migrations[0].mapping, want) {
				t.Errorf("Expected only the consistent top bitmap in the mapping, want %+v", want)
			}

			if len(log.matching("Dropped inconsistent dirty bitmap before migration")) != 1 {
				t.Errorf("Expected one warning about the dropped bitmap, got %v", log.matching("inconsistent"))
			}

			lower, exists := root.bitmaps["L"]
			if !exists || !lower.inconsistent {
				t.Error("The inconsistent bitmap below the top was changed")
			}
		})
	}
}

// TestIssue159CancelledMigrationKeepsBitmapsStored checks that a failed migration leaves the persistent bitmaps stored at the next stop.
func TestIssue159CancelledMigrationKeepsBitmapsStored(t *testing.T) {
	for _, mode := range []string{"cancelled", "cancelled_early", "scratch_taken", "completed_move", "completed_copy"} {
		t.Run(mode, func(t *testing.T) {
			route := issue159Route{multifd: true, transfer: mode == "completed_copy"}
			d, model, _, _, top := newIssue159Fixture(t, route)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			model.mu.Lock()
			model.storeOnQuit = true
			issue61Bitmap(top, "B", 65536, true, true, 1)
			issue61Bitmap(top, "D", 131072, true, false, 1)
			transient := issue61Bitmap(top, "T", 65536, false, true, 1)
			if mode == "scratch_taken" {
				issue61Bitmap(top, "B.migrating", 65536, false, false, 3)
				issue61Bitmap(top, "migration-0", 65536, false, false, 3)
			}

			cancelled := false
			wrote := false
			if mode == "cancelled" || mode == "scratch_taken" {
				model.fail["migrate-continue"] = errors.New("Injected continue failure")
			}

			model.beforeReply = func(command bug107Command) bool {
				model.mu.Lock()
				defer model.mu.Unlock()

				switch command.Execute {
				case "migrate":
					// The operation ends before the continue, while QEMU's migration is still running.
					if mode == "cancelled_early" {
						cancel()
					}

				case "migrate_cancel":
					cancelled = true
				case "transaction":
					// A guest write between the two transactions re-creating the bitmaps.
					if cancelled && !wrote {
						model.write("root", 7)
						wrote = true
					}
				}

				return true
			}

			model.mu.Unlock()

			_, err := issue159Send(ctx, t, d, model, route, true)
			switch mode {
			case "cancelled", "cancelled_early", "scratch_taken":
				if err == nil {
					t.Fatal("Expected the injected failure to fail the migration")
				}

			default:
				if err != nil {
					t.Fatalf("Migration send failed: %v", err)
				}
			}

			model.mu.Lock()
			transactions := 0
			started := false
			for _, command := range model.commands {
				switch command.Execute {
				case "migrate":
					started = true
				case "transaction":
					if started {
						transactions++
					}
				}
			}

			running := slices.Sorted(maps.Keys(top.bitmaps))
			quit := len(bug107Commands(model.commands, "quit")) > 0
			wantT := []int{1}
			if wrote {
				wantT = append(wantT, 7)
			}

			if (!quit && top.bitmaps["T"] != transient) || transient.persistent || !transient.recording || transient.granularity != 65536 || !slices.Equal(issue61Blocks(transient), wantT) {
				t.Error("The migration repair changed the transient bitmap or lost its guest writes")
			}

			if mode == "scratch_taken" {
				for _, name := range []string{"B.migrating", "migration-0"} {
					taken, exists := top.bitmaps[name]
					if !exists || taken.persistent || taken.recording || taken.granularity != 65536 || !slices.Equal(issue61Blocks(taken), []int{3}) {
						t.Errorf("The repair changed existing bitmap %q", name)
					}
				}
			}

			model.mu.Unlock()

			if strings.HasPrefix(mode, "completed") {
				if transactions != 0 {
					t.Errorf("A completed migration re-created bitmaps (%d transactions)", transactions)
				}
			} else {
				want := []string{"B", "D", "T"}
				if mode == "scratch_taken" {
					want = []string{"B", "B.migrating", "D", "T", "migration-0"}
				}

				if !slices.Equal(running, want) {
					t.Errorf("Bitmaps after the failed migration = %v, want %v", running, want)
				}
			}

			// Stop the instance the way an operator does, unless the move already stopped it.
			if !quit {
				_ = bug109Run(t, d, model, func() error { return d.Stop(false) })
			}

			model.mu.Lock()
			defer model.mu.Unlock()

			if model.stored == nil {
				t.Fatal("QEMU was never stopped")
			}

			stored := model.stored[top.name]
			names := slices.Sorted(maps.Keys(stored))
			if !slices.Equal(names, []string{"B", "D"}) {
				t.Fatalf("Bitmaps stored at the stop = %v, want [B D]", names)
			}

			wantB := []int{1}
			if !strings.HasPrefix(mode, "completed") {
				wantB = []int{1, 7}
			}

			b := stored["B"]
			if !slices.Equal(issue61Blocks(&b), wantB) || b.granularity != 65536 || !b.recording {
				t.Errorf("Stored B = blocks %v, granularity %d, recording %t; want %v, 65536, true", issue61Blocks(&b), b.granularity, b.recording, wantB)
			}

			disabled := stored["D"]
			if !slices.Equal(issue61Blocks(&disabled), []int{1}) || disabled.granularity != 131072 || disabled.recording {
				t.Errorf("Stored D = blocks %v, granularity %d, recording %t; want [1], 131072, false", issue61Blocks(&disabled), disabled.granularity, disabled.recording)
			}
		})
	}
}
