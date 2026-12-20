package drivers

import (
	"maps"
	"os"
	"slices"
	"testing"

	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
)

// newIssue160Fixture returns a running VM with the root disk and the dependent block disk data, each on its own node.
func newIssue160Fixture(t *testing.T) (*qemu, *bug107Monitor) {
	t.Helper()

	d, model, _ := newIssue61Fixture(t)
	d.expandedDevices["data"] = deviceConfig.Device{"type": "disk", "pool": "test", "source": "data", "dependent": "true"}

	// The instance's directory, where the temporary export overlays were created before issue 469.
	err := os.MkdirAll(d.Path(), 0o700)
	if err != nil {
		t.Fatal(err)
	}

	data := d.blockNodeName("data")

	model.mu.Lock()
	model.addDisk(data, "host_device")
	model.devices["dev-data"] = data
	model.normalize()
	model.mu.Unlock()

	return d, model
}

// issue160Boundary returns the number of commands the model received so far.
func issue160Boundary(model *bug107Monitor) int {
	model.mu.Lock()
	defer model.mu.Unlock()

	return len(model.commands)
}

// issue160Commands returns the named commands the model received since the boundary.
func issue160Commands(model *bug107Monitor, boundary int, name string) []bug107Command {
	model.mu.Lock()
	defer model.mu.Unlock()

	return bug107Commands(model.commands[boundary:], name)
}

// issue160CheckExports checks that exactly the given disks were exported, each through an overlay on its given top.
func issue160CheckExports(t *testing.T, d *qemu, model *bug107Monitor, boundary int, tops map[string]string) {
	t.Helper()

	names := []string{}
	for _, command := range issue160Commands(model, boundary, "block-export-add") {
		names = append(names, command.Arguments.Name)

		// The export reads the overlay's frozen view through its backup job's filter (issue 469).
		overlay := ephemeralSnapshotName(d.blockNodeName(command.Arguments.Name))
		access := derivedBlockNodeName(overlay, "access")
		if command.Arguments.NodeName != access {
			t.Errorf("Disk %q exported from node %q, want %q", command.Arguments.Name, command.Arguments.NodeName, access)
		}

		filter := derivedBlockNodeName(overlay, "cbw")
		accessAdds := 0
		for _, add := range issue160Commands(model, boundary, "blockdev-add") {
			if add.Arguments.NodeName == access {
				accessAdds++
				if add.Arguments.Driver != "snapshot-access" || add.Arguments.File != filter {
					t.Errorf("Disk %q export node %q added as %+v, want a snapshot-access node over filter %q", command.Arguments.Name, access, add.Arguments, filter)
				}
			}
		}

		if accessAdds != 1 {
			t.Errorf("Disk %q export node %q added %d times, want once", command.Arguments.Name, access, accessAdds)
		}
	}

	want := slices.Sorted(maps.Keys(tops))
	if !slices.Equal(names, want) {
		t.Errorf("Exported disks = %q, want %q", names, want)
	}

	for name, top := range tops {
		overlay := ephemeralSnapshotName(d.blockNodeName(name))

		backings := []any{}
		for _, command := range issue160Commands(model, boundary, "blockdev-add") {
			if command.Arguments.NodeName == overlay {
				backings = append(backings, command.Arguments.Backing)
			}
		}

		if len(backings) != 1 || backings[0] != top {
			t.Errorf("Overlay %q of disk %q backed by %v, want %q", overlay, name, backings, top)
		}
	}
}

// TestIssue160ExportAllDisksAfterSnapshotDelete checks that the all-disks NBD export keeps a disk whose own node a snapshot delete removed.
func TestIssue160ExportAllDisksAfterSnapshotDelete(t *testing.T) {
	tests := []struct {
		name    string
		disk    string // The disk whose oldest snapshot gets deleted.
		started bool   // The instance was started with a snapshot of the disk.
		running bool   // A snapshot of the disk was taken while the instance ran.
	}{
		{name: "active", disk: "root", started: true},
		{name: "intermediate", disk: "root", started: true, running: true},
		{name: "dependent", disk: "data", started: true, running: true},
		{name: "started-without-snapshots", disk: "root", running: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			d, model := newIssue160Fixture(t)
			node := d.blockNodeName(tt.disk)

			// An instance started with a snapshot has the disk node on the snapshot's layer.
			if tt.started {
				model.mu.Lock()
				model.addDisk(qcow2BackingName(node, 0), "host_device")
				model.nodes[node].backing = qcow2BackingName(node, 0)
				model.normalize()
				model.mu.Unlock()
			}

			if tt.running {
				err := d.CreateQcow2Snapshot(issue61Image(t), tt.disk, "snap1", "backing.qcow2", false)
				if err != nil {
					t.Fatal(err)
				}
			}

			backingFilename := ""
			if tt.started && tt.running {
				backingFilename = "backing.qcow2"
			}

			err := d.DeleteQcow2Snapshot(tt.disk, 0, backingFilename, nil)
			if err != nil {
				t.Fatal(err)
			}

			// The delete commits the disk node away whenever the instance was started with the deleted snapshot.
			want := map[string]string{"root": d.blockNodeName("root"), "data": d.blockNodeName("data")}
			if tt.started && tt.running {
				want[tt.disk] = qcow2OverlayName(node, 0)
			} else if tt.started {
				want[tt.disk] = qcow2BackingName(node, 0)
			}

			model.mu.Lock()
			_, exists := model.nodes[node]
			tops := map[string]string{"root": model.devices["dev-root"], "data": model.devices["dev-data"]}
			model.mu.Unlock()

			if exists == tt.started || !maps.Equal(tops, want) {
				t.Fatalf("Invalid fixture: disk node %q exists: %t, tops %v, want %v", node, exists, tops, want)
			}

			boundary := issue160Boundary(model)
			conn, cleanup, err := d.ConnectNBDAllDisks(false)
			if cleanup != nil {
				defer cleanup()
			}

			if err != nil {
				t.Fatal(err)
			}

			if conn == nil || cleanup == nil {
				t.Fatal("Export returned no connection or cleanup")
			}

			issue160CheckExports(t, d, model, boundary, want)
		})
	}
}

// TestIssue160ExportAllDisksRootMissing checks that the export doesn't go on without the root disk.
func TestIssue160ExportAllDisksRootMissing(t *testing.T) {
	d, model := newIssue160Fixture(t)

	model.mu.Lock()
	delete(model.nodes, d.blockNodeName("root"))
	delete(model.devices, "dev-root")
	model.mu.Unlock()

	boundary := issue160Boundary(model)
	conn, cleanup, err := d.ConnectNBDAllDisks(false)
	if cleanup != nil {
		defer cleanup()
	}

	if err == nil || err.Error() != `No block device found for root disk "root"` {
		t.Errorf("Export error = %v, want the missing root disk", err)
	}

	if conn != nil || cleanup != nil {
		t.Error("Refused export returned a connection or a cleanup")
	}

	for _, name := range []string{"nbd-server-start", "transaction", "block-export-add"} {
		if len(issue160Commands(model, boundary, name)) != 0 {
			t.Errorf("Refused export ran %q", name)
		}
	}
}

// TestIssue160ExportAllDisksSkipsDisksWithoutBlockNode checks that dependent disks without any block node stay out of the export.
func TestIssue160ExportAllDisksSkipsDisksWithoutBlockNode(t *testing.T) {
	d, model := newIssue160Fixture(t)
	d.expandedDevices["data"]["required"] = "false"
	d.expandedDevices["share"] = deviceConfig.Device{"type": "disk", "pool": "test", "source": "share", "dependent": "true", "path": "/mnt/share"}
	d.expandedDevices["iso"] = deviceConfig.Device{"type": "disk", "pool": "test", "source": "iso", "dependent": "true", "attached": "false"}
	d.expandedDevices["optional"] = deviceConfig.Device{"type": "disk", "pool": "test", "source": "optional", "dependent": "true", "required": "false"}

	boundary := issue160Boundary(model)
	conn, cleanup, err := d.ConnectNBDAllDisks(false)
	if cleanup != nil {
		defer cleanup()
	}

	if err != nil {
		t.Fatal(err)
	}

	if conn == nil || cleanup == nil {
		t.Fatal("Export returned no connection or cleanup")
	}

	issue160CheckExports(t, d, model, boundary, map[string]string{"root": d.blockNodeName("root"), "data": d.blockNodeName("data")})
}
