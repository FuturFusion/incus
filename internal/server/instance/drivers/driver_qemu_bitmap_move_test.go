package drivers

import (
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/shared/api"
)

// newIssue61Fixture returns a VM whose root disk node holds the guest's device, with a fake qemu-img on PATH.
func newIssue61Fixture(t *testing.T) (*qemu, *bug107Monitor, string) {
	t.Helper()

	bug107FakeQemuImg(t)
	d, model := newBug107Fixture(t)
	root := d.blockNodeName("root")

	model.mu.Lock()
	model.addDisk(root, "host_device")
	model.devices = map[string]string{"dev-root": root}
	model.normalize()
	model.mu.Unlock()

	return d, model, root
}

// issue61Bitmap gives a fake node a dirty bitmap holding the given blocks.
func issue61Bitmap(node *bug107Node, name string, granularity int, persistent bool, recording bool, blocks ...int) *bug107Bitmap {
	bitmap := &bug107Bitmap{granularity: granularity, persistent: persistent, recording: recording, blocks: map[int]bool{}}
	for _, block := range blocks {
		bitmap.blocks[block] = true
	}

	node.bitmaps[name] = bitmap
	return bitmap
}

// issue61Image returns an empty file standing for a new overlay image.
func issue61Image(t *testing.T) string {
	t.Helper()

	path := filepath.Join(t.TempDir(), "overlay.qcow2")
	err := os.WriteFile(path, nil, 0o600)
	if err != nil {
		t.Fatal(err)
	}

	return path
}

// issue61Blocks returns the sorted blocks of a bitmap.
func issue61Blocks(bitmap *bug107Bitmap) []int {
	return slices.Sorted(maps.Keys(bitmap.blocks))
}

// issue61Names returns the sorted names of a node's bitmaps.
func issue61Names(node *bug107Node) []string {
	return slices.Sorted(maps.Keys(node.bitmaps))
}

// issue61Chain adds the snapshot layer root under a top overlay holding the guest's device.
func issue61Chain(t *testing.T) (*qemu, *bug107Monitor, *bug107Node, *bug107Node) {
	t.Helper()

	d, model, root := newIssue61Fixture(t)
	top := qcow2OverlayName(root, 0)

	model.mu.Lock()
	defer model.mu.Unlock()

	overlay := model.addDisk(top, "host_device")
	overlay.backing = root
	model.devices["dev-root"] = top
	model.normalize()

	return d, model, model.nodes[root], overlay
}

// TestIssue61SnapshotBitmapContinuity checks that a running snapshot moves the disk's dirty bitmaps to its new top.
func TestIssue61SnapshotBitmapContinuity(t *testing.T) {
	for _, mode := range []string{"single", "stateful", "batched"} {
		t.Run(mode, func(t *testing.T) {
			d, model, root := newIssue61Fixture(t)
			data := d.blockNodeName("data")
			d.expandedDevices["data"] = deviceConfig.Device{"type": "disk", "pool": "test", "source": "data"}

			model.mu.Lock()
			model.addDisk(data, "host_device")
			model.devices["dev-data"] = data
			model.normalize()
			rootNode := model.nodes[root]
			issue61Bitmap(rootNode, "enabled", 65536, true, true)
			issue61Bitmap(rootNode, "transient", 131072, false, true)
			issue61Bitmap(rootNode, "disabled", 65536, true, false, 7)
			broken := issue61Bitmap(rootNode, "broken", 65536, true, false)
			broken.inconsistent = true
			issue61Bitmap(model.nodes[data], "data", 65536, true, true)
			model.write("dev-root", 1)
			model.write("dev-data", 1)
			model.mu.Unlock()

			var err error
			if mode == "batched" {
				var rootSwitch, dataSwitch instance.Qcow2SnapshotSwitch
				rootSwitch, _, err = d.PrepareQcow2Snapshot(issue61Image(t), "root")
				if err != nil {
					t.Fatal(err)
				}

				dataSwitch, _, err = d.PrepareQcow2Snapshot(issue61Image(t), "data")
				if err != nil {
					t.Fatal(err)
				}

				err = d.SwitchQcow2Snapshots([]instance.Qcow2SnapshotSwitch{rootSwitch, dataSwitch})
			} else {
				err = d.CreateQcow2Snapshot(issue61Image(t), "root", "snap1", "backing.qcow2", mode == "stateful")
			}

			if err != nil {
				t.Fatal(err)
			}

			model.mu.Lock()
			model.write("dev-root", 2)
			model.write("dev-data", 2)
			oldTop := issue61Names(model.nodes[root])
			model.mu.Unlock()

			if len(oldTop) != 0 {
				t.Errorf("Old top still holds bitmaps %q", oldTop)
			}

			bitmaps, err := d.GetBitmaps("root")
			if err != nil {
				t.Fatal(err)
			}

			want := []api.StorageVolumeBitmap{
				{Name: "disabled", Count: 1, Granularity: 65536, Persistent: true},
				{Name: "enabled", Count: 2, Granularity: 65536, Recording: true, Persistent: true},
				{Name: "transient", Count: 2, Granularity: 131072, Recording: true},
			}

			if !reflect.DeepEqual(bitmaps, want) {
				t.Errorf("Root disk bitmaps = %+v, want %+v", bitmaps, want)
			}

			bitmaps, err = d.GetBitmaps("data")
			if err != nil {
				t.Fatal(err)
			}

			if len(bitmaps) != 1 || bitmaps[0].Name != "data" || bitmaps[0].Count != 2 {
				t.Errorf("Data disk bitmaps = %+v, want data with 2 blocks", bitmaps)
			}
		})
	}

	t.Run("busy", func(t *testing.T) {
		d, model, root := newIssue61Fixture(t)

		model.mu.Lock()
		issue61Bitmap(model.nodes[root], "exported", 65536, true, true, 1).busy = true
		model.mu.Unlock()

		err := d.CreateQcow2Snapshot(issue61Image(t), "root", "snap1", "backing.qcow2", false)
		if err == nil || !strings.Contains(err.Error(), "in use") {
			t.Fatalf("Snapshot error = %v, want a busy bitmap error", err)
		}

		model.mu.Lock()
		defer model.mu.Unlock()

		if model.devices["dev-root"] != root || !reflect.DeepEqual(issue61Names(model.nodes[root]), []string{"exported"}) {
			t.Errorf("Refused snapshot changed the disk: device on %q, root bitmaps %q", model.devices["dev-root"], issue61Names(model.nodes[root]))
		}

		if len(bug107Commands(model.commands, "transaction"))+len(bug107Commands(model.commands, "blockdev-snapshot")) != 0 {
			t.Error("Refused snapshot was issued")
		}
	})

	t.Run("second-disk-fails", func(t *testing.T) {
		d, model, root := newIssue61Fixture(t)
		data := d.blockNodeName("data")

		model.mu.Lock()
		issue61Bitmap(model.nodes[root], "enabled", 65536, true, true, 1)
		model.addDisk(data, "host_device")
		model.normalize()
		model.mu.Unlock()

		rootSwitch, _, err := d.PrepareQcow2Snapshot(issue61Image(t), "root")
		if err != nil {
			t.Fatal(err)
		}

		err = d.SwitchQcow2Snapshots([]instance.Qcow2SnapshotSwitch{rootSwitch, {Node: data, Overlay: "missing"}})
		if err == nil {
			t.Fatal("Expected the transaction to fail")
		}

		model.mu.Lock()
		defer model.mu.Unlock()

		if model.devices["dev-root"] != root || !reflect.DeepEqual(issue61Names(model.nodes[root]), []string{"enabled"}) || len(issue61Names(model.nodes[rootSwitch.Overlay])) != 0 {
			t.Errorf("Failed transaction changed the disk: device on %q, root bitmaps %q", model.devices["dev-root"], issue61Names(model.nodes[root]))
		}
	})
}

// TestIssue61DeleteSnapshotBitmapContinuity checks that deleting the snapshot under the top keeps the top's dirty bitmaps.
func TestIssue61DeleteSnapshotBitmapContinuity(t *testing.T) {
	t.Run("active", func(t *testing.T) {
		d, model, base, top := issue61Chain(t)

		model.mu.Lock()
		issue61Bitmap(base, "same", 131072, true, true, 9)
		issue61Bitmap(base, "disabled", 65536, true, false, 9)
		issue61Bitmap(base, "broken", 65536, true, false).inconsistent = true
		issue61Bitmap(base, "old", 65536, true, true, 9)
		base.damaged = true
		issue61Bitmap(top, "same", 65536, true, true, 1)
		issue61Bitmap(top, "disabled", 65536, true, true, 2)
		issue61Bitmap(top, "broken", 65536, true, true, 3)
		issue61Bitmap(top, "new", 65536, false, true, 4)
		issue61Bitmap(top, "dropped", 65536, true, false).inconsistent = true
		model.mu.Unlock()

		err := d.DeleteQcow2Snapshot("root", 0, "", nil)
		if err != nil {
			t.Fatal(err)
		}

		model.mu.Lock()
		_, exists := model.nodes[top.name]
		model.mu.Unlock()
		if exists {
			t.Error("Committed top was not removed")
		}

		bitmaps, err := d.GetBitmaps("root")
		if err != nil {
			t.Fatal(err)
		}

		want := []api.StorageVolumeBitmap{
			{Name: "broken", Count: 1, Granularity: 65536, Recording: true, Persistent: true},
			{Name: "disabled", Count: 1, Granularity: 65536, Recording: true, Persistent: true},
			{Name: "new", Count: 1, Granularity: 65536, Recording: true},
			{Name: "same", Count: 1, Granularity: 65536, Recording: true, Persistent: true},
		}

		if !reflect.DeepEqual(bitmaps, want) {
			t.Errorf("Bitmaps after the delete = %+v, want %+v", bitmaps, want)
		}
	})

	t.Run("grown", func(t *testing.T) {
		d, model, base, top := issue61Chain(t)
		log := &issue159Logger{Logger: d.logger}
		d.logger = log

		model.mu.Lock()
		top.size = 128 * 1024 * 1024
		issue61Bitmap(base, "old", 65536, true, true, 9)
		issue61Bitmap(base, "same", 65536, true, true, 9)
		issue61Bitmap(top, "new", 65536, false, true, 1)
		issue61Bitmap(top, "same", 65536, true, true, 1)
		model.mu.Unlock()

		err := d.DeleteQcow2Snapshot("root", 0, "", nil)
		if err != nil {
			t.Fatal(err)
		}

		bitmaps, err := d.GetBitmaps("root")
		if err != nil {
			t.Fatal(err)
		}

		warnings := log.matching("the next backup using this bitmap must be full")
		if len(warnings) != 2 {
			t.Errorf("Warnings = %q, want one for each dropped bitmap", warnings)
		}

		// A bitmap of the base would miss everything written since the snapshot.
		if len(bitmaps) != 0 {
			t.Errorf("Bitmaps after the delete = %+v, want none", bitmaps)
		}

		model.mu.Lock()
		defer model.mu.Unlock()
		if len(bug107Commands(model.commands, "block-commit")) != 1 {
			t.Error("Snapshot was not merged")
		}
	})

	t.Run("commit-fails", func(t *testing.T) {
		d, model, base, top := issue61Chain(t)

		model.mu.Lock()
		issue61Bitmap(top, "keep", 65536, true, true, 1)
		model.fail = map[string]error{"block-commit": errors.New("Injected commit failure")}
		model.mu.Unlock()

		err := d.DeleteQcow2Snapshot("root", 0, "", nil)
		if err == nil || !strings.Contains(err.Error(), "Injected commit failure") {
			t.Fatalf("Delete error = %v, want the injected commit failure", err)
		}

		model.mu.Lock()
		defer model.mu.Unlock()

		if len(base.bitmaps) != 0 || !reflect.DeepEqual(issue61Names(top), []string{"keep"}) {
			t.Errorf("Failed commit left base bitmaps %q and top bitmaps %q", issue61Names(base), issue61Names(top))
		}
	})

	t.Run("carry-fails", func(t *testing.T) {
		d, model, base, top := issue61Chain(t)

		model.mu.Lock()
		issue61Bitmap(base, "old", 65536, true, true)
		issue61Bitmap(top, "keep", 65536, true, true, 1)
		model.fail = map[string]error{"transaction": errors.New("Injected transaction failure")}
		model.mu.Unlock()

		err := d.DeleteQcow2Snapshot("root", 0, "", nil)
		if err == nil || !strings.Contains(err.Error(), "Injected transaction failure") {
			t.Fatalf("Delete error = %v, want the injected transaction failure", err)
		}

		model.mu.Lock()
		defer model.mu.Unlock()

		if len(bug107Commands(model.commands, "block-commit")) != 0 {
			t.Error("Committed after the bitmaps failed to move")
		}

		if !reflect.DeepEqual(issue61Names(top), []string{"keep"}) {
			t.Errorf("Top bitmaps = %q, want keep", issue61Names(top))
		}
	})

	for _, busyBase := range []bool{false, true} {
		t.Run(fmt.Sprintf("busy-base-%t", busyBase), func(t *testing.T) {
			d, model, base, top := issue61Chain(t)

			model.mu.Lock()
			issue61Bitmap(base, "old", 65536, true, true).busy = busyBase
			issue61Bitmap(top, "exported", 65536, true, true, 1).busy = !busyBase
			model.mu.Unlock()

			err := d.DeleteQcow2Snapshot("root", 0, "", nil)
			if err == nil || !strings.Contains(err.Error(), "in use") {
				t.Fatalf("Delete error = %v, want a busy bitmap error", err)
			}

			model.mu.Lock()
			defer model.mu.Unlock()

			if len(bug107Commands(model.commands, "block-commit"))+len(bug107Commands(model.commands, "transaction")) != 0 {
				t.Error("Changed bitmaps or committed despite a busy bitmap")
			}

			if !reflect.DeepEqual(issue61Names(base), []string{"old"}) || !reflect.DeepEqual(issue61Names(top), []string{"exported"}) {
				t.Errorf("Bitmaps changed: base %q, top %q", issue61Names(base), issue61Names(top))
			}
		})
	}

	t.Run("intermediate", func(t *testing.T) {
		d, model, base, middle := issue61Chain(t)
		topName := qcow2OverlayName(base.name, 1)

		model.mu.Lock()
		top := model.addDisk(topName, "host_device")
		top.backing = middle.name
		model.devices["dev-root"] = topName
		model.normalize()
		issue61Bitmap(top, "keep", 65536, true, true, 1)
		model.mu.Unlock()

		err := d.DeleteQcow2Snapshot("root", 0, "backing.qcow2", nil)
		if err != nil {
			t.Fatal(err)
		}

		bitmaps, err := d.GetBitmaps("root")
		if err != nil {
			t.Fatal(err)
		}

		if len(bitmaps) != 1 || bitmaps[0].Name != "keep" || bitmaps[0].Count != 1 {
			t.Errorf("Top bitmaps after an intermediate delete = %+v, want keep with 1 block", bitmaps)
		}

		model.mu.Lock()
		defer model.mu.Unlock()

		if len(base.bitmaps) != 0 {
			t.Errorf("Intermediate delete gave the base bitmaps %q", issue61Names(base))
		}
	})
}

// TestIssue61DeletedBitmapDoesNotReturn checks that deleting a snapshot shows neither a deleted bitmap's older copy nor loses a new one.
func TestIssue61DeletedBitmapDoesNotReturn(t *testing.T) {
	d, model, base, top := issue61Chain(t)

	model.mu.Lock()
	issue61Bitmap(base, "backup", 65536, true, true, 9)
	base.damaged = true
	issue61Bitmap(top, "backup", 65536, true, true, 1)
	model.mu.Unlock()

	err := d.DeleteBitmap("root", "backup")
	if err != nil {
		t.Fatal(err)
	}

	err = d.CreateBitmap([]string{"root"}, api.StorageVolumeBitmapsPost{Name: "fresh", Persistent: true})
	if err != nil {
		t.Fatal(err)
	}

	err = d.DeleteQcow2Snapshot("root", 0, "", nil)
	if err != nil {
		t.Fatal(err)
	}

	bitmaps, err := d.GetBitmaps("root")
	if err != nil {
		t.Fatal(err)
	}

	names := []string{}
	for _, bitmap := range bitmaps {
		names = append(names, bitmap.Name)
	}

	if !reflect.DeepEqual(names, []string{"fresh"}) {
		t.Errorf("Bitmaps after the delete = %q, want only fresh", names)
	}
}

// TestIssue61SnapshotRollbackPreservesBitmaps checks that undoing a failed running snapshot brings the moved bitmaps back.
func TestIssue61SnapshotRollbackPreservesBitmaps(t *testing.T) {
	d, model, root := newIssue61Fixture(t)
	overlay := qcow2OverlayName(root, 0)
	moved := false

	model.mu.Lock()
	issue61Bitmap(model.nodes[root], "backup", 65536, true, true, 1)
	model.failBackingFile = true
	model.beforeReply = func(command bug107Command) bool {
		if command.Execute != "change-backing-file" {
			return true
		}

		// A guest write lands on the new top before the snapshot fails.
		model.mu.Lock()
		defer model.mu.Unlock()
		moved = model.nodes[overlay].bitmaps["backup"] != nil && model.nodes[root].bitmaps["backup"] == nil
		model.write("dev-root", 5)
		return true
	}

	model.mu.Unlock()

	err := d.CreateQcow2Snapshot(issue61Image(t), "root", "snap1", "backing.qcow2", false)
	if err == nil || !strings.Contains(err.Error(), "Injected backing file failure") {
		t.Fatalf("Snapshot error = %v, want the injected backing file failure", err)
	}

	model.mu.Lock()
	defer model.mu.Unlock()

	if !moved {
		t.Error("The bitmap was not on the new top before the snapshot failed")
	}

	commits := bug107Commands(model.commands, "block-commit")
	if len(commits) != 1 || commits[0].Arguments.Base != root {
		t.Fatalf("Commits = %#v, want one into %q", commits, root)
	}

	bitmap := model.nodes[root].bitmaps["backup"]
	if bitmap == nil || !reflect.DeepEqual(issue61Blocks(bitmap), []int{1, 5}) {
		t.Errorf("Root bitmap after the rollback = %+v, want blocks 1 and 5", bitmap)
	}

	_, exists := model.nodes[overlay]
	if exists {
		t.Error("Rolled back overlay was not removed")
	}
}
