package drivers

import (
	"maps"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/internal/server/instance/drivers/qmp"
	storagePools "github.com/lxc/incus/v7/internal/server/storage"
)

// issue770Leftover puts what a session of the version left into the running VM's QEMU, with the node names spelled out as those versions
// write them: since a09702121b the export reads the view through "-access" and the filter is "-cbw"; at e361524aa2 the export is the overlay
// itself, whose file node is "-file" and whose filter QEMU names itself.
func issue770Leftover(model *bug107Monitor, version string) {
	file := "incus_root-snap-file"
	model.nodes["incus_root-snap"] = &bug107Node{name: "incus_root-snap", driver: "qcow2", backing: "incus_root", file: "/dev/fdset/9"}
	model.jobs["incus_root-snap"] = &bug107Job{top: "incus_root-snap", base: "incus_root", status: "running", backup: true}
	model.exports = []qmp.BlockExport{{NodeName: "incus_root-snap", Type: "nbd"}}
	if version == "a09702121b" {
		file = "incus_root-snapf"
		model.jobs["incus_root-snap"].filter = "incus_root-snap-cbw"
		model.nodes["incus_root-snap-cbw"] = &bug107Node{name: "incus_root-snap-cbw", driver: "copy-before-write"}
		model.nodes["incus_root-snap-access"] = &bug107Node{name: "incus_root-snap-access", driver: "snapshot-access", file: "incus_root-snap-cbw"}
		model.exports = []qmp.BlockExport{{NodeName: "incus_root-snap-access", Type: "nbd"}}
	}

	model.nodes[file] = &bug107Node{name: file, driver: "file"}
	model.fileNodes = map[string]string{file: "incus_root-snap"}
}

// issue770Changes returns the commands that change QEMU's state, as "command node".
func issue770Changes(model *bug107Monitor) []string {
	model.mu.Lock()
	defer model.mu.Unlock()

	var changes []string
	for _, command := range model.commands {
		switch command.Execute {
		case "nbd-server-stop", "block-export-del":
			changes = append(changes, command.Execute)
		case "blockdev-del":
			changes = append(changes, command.Execute+" "+command.Arguments.NodeName)
		case "block-job-cancel", "block-commit", "blockdev-snapshot", "transaction", "job-complete", "set-action":
			changes = append(changes, command.Execute+" "+command.Arguments.Device)
		}
	}

	return changes
}

// TestIssue770EndLeftNBDSessions checks what the start of the daemon removes of what an earlier one left in a running VM's QEMU, and that it
// leaves everything alone that a migration, a snapshot merge or an unknown export may still need.
func TestIssue770EndLeftNBDSessions(t *testing.T) {
	tests := []struct {
		name   string
		setup  func(model *bug107Monitor)
		locked bool     // A session of this daemon holds the NBD lock.
		want   []string // The changes, none means everything stays.
	}{
		{name: "view_now", setup: func(m *bug107Monitor) { issue770Leftover(m, "a09702121b") }, want: []string{"nbd-server-stop", "blockdev-del incus_root-snap-access", "block-job-cancel incus_root-snap", "blockdev-del incus_root-snap"}},
		{name: "view_e361524aa2", setup: func(m *bug107Monitor) { issue770Leftover(m, "e361524aa2") }, want: []string{"nbd-server-stop", "block-job-cancel incus_root-snap", "blockdev-del incus_root-snap"}},
		{name: "broken_view_export_only", setup: func(m *bug107Monitor) {
			m.nodes["incus_root-snap-access"] = &bug107Node{name: "incus_root-snap-access", driver: "snapshot-access"}
			m.exports = []qmp.BlockExport{{NodeName: "incus_root-snap-access", Type: "nbd"}}
		}, want: []string{"nbd-server-stop", "blockdev-del incus_root-snap-access"}},
		{name: "view_before_its_export", setup: func(m *bug107Monitor) {
			issue770Leftover(m, "a09702121b")
			m.exports = []qmp.BlockExport{}
		}, want: []string{"blockdev-del incus_root-snap-access", "block-job-cancel incus_root-snap", "blockdev-del incus_root-snap"}},
		{name: "concluded_merge", setup: func(m *bug107Monitor) {
			issue770Leftover(m, "a09702121b")
			m.jobs["incus_root"] = &bug107Job{top: "incus_root", base: "incus_root", status: "concluded"}
		}, want: []string{"nbd-server-stop", "blockdev-del incus_root-snap-access", "block-job-cancel incus_root-snap", "blockdev-del incus_root-snap"}},
		{name: "nothing_left", setup: func(m *bug107Monitor) {}},
		{name: "two_disks", setup: func(m *bug107Monitor) {
			issue770Leftover(m, "a09702121b")
			m.addDisk("incus_data", "host_device")
			m.devices["dev-data"] = "incus_data"
			m.nodes["incus_data-snap"] = &bug107Node{name: "incus_data-snap", driver: "qcow2", backing: "incus_data"}
			m.nodes["incus_data-snapf"] = &bug107Node{name: "incus_data-snapf", driver: "file"}
			m.nodes["incus_data-snap-cbw"] = &bug107Node{name: "incus_data-snap-cbw", driver: "copy-before-write"}
			m.nodes["incus_data-snap-access"] = &bug107Node{name: "incus_data-snap-access", driver: "snapshot-access"}
			m.fileNodes["incus_data-snapf"] = "incus_data-snap"
			m.jobs["incus_data-snap"] = &bug107Job{top: "incus_data-snap", base: "incus_data", status: "running", backup: true, filter: "incus_data-snap-cbw"}
			m.exports = append(m.exports, qmp.BlockExport{NodeName: "incus_data-snap-access", Type: "nbd"})
		}, want: []string{"nbd-server-stop", "blockdev-del incus_root-snap-access", "blockdev-del incus_data-snap-access", "block-job-cancel incus_root-snap", "blockdev-del incus_root-snap", "block-job-cancel incus_data-snap", "blockdev-del incus_data-snap"}},
		{name: "migration_snapshot_holds_guest_writes", setup: func(m *bug107Monitor) {
			issue770Leftover(m, "a09702121b")
			m.devices["dev-root"] = "incus_root-snap"
		}},
		{name: "mirror_job_named_like_the_snapshot", setup: func(m *bug107Monitor) {
			issue770Leftover(m, "a09702121b")
			m.jobs["incus_root-snap"] = &bug107Job{status: "ready", ready: true}
		}},
		{name: "running_merge", setup: func(m *bug107Monitor) {
			issue770Leftover(m, "a09702121b")
			m.jobs["incus_root"] = &bug107Job{top: "incus_root", base: "incus_root", status: "running"}
		}},
		{name: "file_node_of_both_versions", setup: func(m *bug107Monitor) {
			issue770Leftover(m, "a09702121b")
			m.nodes["incus_root-snap-file"] = &bug107Node{name: "incus_root-snap-file", driver: "file"}
		}},
		{name: "view_without_its_filter", setup: func(m *bug107Monitor) {
			issue770Leftover(m, "a09702121b")
			delete(m.nodes, "incus_root-snap-cbw")
		}},
		{name: "snapshot_without_job", setup: func(m *bug107Monitor) {
			issue770Leftover(m, "a09702121b")
			delete(m.jobs, "incus_root-snap")
		}},
		{name: "export_of_the_disk", setup: func(m *bug107Monitor) {
			issue770Leftover(m, "a09702121b")
			m.exports = append(m.exports, qmp.BlockExport{NodeName: "incus_root", Type: "nbd"})
		}},
		{name: "incoming_migration", setup: func(m *bug107Monitor) {
			issue770Leftover(m, "a09702121b")
			m.status = "inmigrate"
		}},
		{name: "outgoing_migration", setup: func(m *bug107Monitor) {
			issue770Leftover(m, "a09702121b")
			m.migration = "active"
		}},
		{name: "migration_nbd_node", setup: func(m *bug107Monitor) {
			issue770Leftover(m, "a09702121b")
			m.nodes["incus_root-nbd"] = &bug107Node{name: "incus_root-nbd", driver: "nbd"}
		}},
		{name: "session_running", setup: func(m *bug107Monitor) { issue770Leftover(m, "a09702121b") }, locked: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			d, model, root := newIssue61Fixture(t)
			if tt.name == "two_disks" {
				d.expandedDevices["data"] = deviceConfig.Device{"type": "disk", "pool": "test", "source": "data", "dependent": "true"}
			}

			monitor, err := d.qmpConnect()
			require.NoError(t, err)

			model.mu.Lock()
			model.status = "running"
			tt.setup(model)
			model.normalize()
			bitmap := issue61Bitmap(model.nodes[root], "inc0", 65536, true, true, 3, 7)
			before := maps.Clone(model.nodes)
			model.mu.Unlock()

			if tt.locked {
				unlock, err := storagePools.NBDOperationLock(d.Project().Name, d.Name(), 0)
				require.NoError(t, err)
				defer unlock()
			}

			d.endLeftNBDSessions(monitor)
			require.Equal(t, tt.want, issue770Changes(model))

			// The tool's bitmaps on the disk are untouched, and nothing is removed that wasn't asked for.
			model.mu.Lock()
			require.Same(t, bitmap, model.nodes[root].bitmaps["inc0"])
			require.Equal(t, []int{3, 7}, slices.Sorted(maps.Keys(bitmap.blocks)))
			if tt.want == nil {
				require.Equal(t, slices.Sorted(maps.Keys(before)), slices.Sorted(maps.Keys(model.nodes)))
			} else {
				// Nothing of a view is left: no export, no job or node named after a temporary snapshot.
				require.Empty(t, model.exports)
				for _, names := range [][]string{slices.Collect(maps.Keys(model.jobs)), slices.Collect(maps.Keys(model.nodes))} {
					require.False(t, slices.ContainsFunc(names, func(name string) bool { return strings.Contains(name, "-snap") }), names)
				}
			}

			model.mu.Unlock()

			// A second start finds nothing more to do.
			changes := len(issue770Changes(model))
			d.endLeftNBDSessions(monitor)
			if tt.want != nil {
				require.Len(t, issue770Changes(model), changes)
			}
		})
	}
}
