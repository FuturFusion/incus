package drivers

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/internal/server/instance/drivers/qmp"
	"github.com/lxc/incus/v7/shared/api"
)

// issue162FallbackWarning is the warning of a stateful snapshot on a QEMU that cannot activate block nodes.
const issue162FallbackWarning = "Persistent dirty bitmaps, if present, remain on the snapshot and miss subsequent guest writes, QEMU 10.0 or later is required for bitmap continuity"

// issue162Fixture is a VM with a fake QMP monitor, a qemu-img call log and a record of the warnings.
type issue162Fixture struct {
	d        *qemu
	model    *bug107Monitor
	base     string
	root     string
	head     string
	logPath  string
	logAtAdd map[string]string
	messages chan string
}

// newIssue162Fixture returns a VM whose root disk has a snapshot layer, logging its warnings and qemu-img calls.
func newIssue162Fixture(t *testing.T) *issue162Fixture {
	t.Helper()

	d, model, base, root := issue61Chain(t)
	messages := make(chan string, 128)
	d.logger = &bug128AgentLog{Logger: d.logger, messages: messages}
	f := &issue162Fixture{
		d:        d,
		model:    model,
		base:     base.name,
		root:     root.name,
		head:     qcow2OverlayName(base.name, 1),
		logPath:  filepath.Join(t.TempDir(), "qemu-img.log"),
		logAtAdd: map[string]string{},
		messages: messages,
	}

	t.Setenv("INCUS_TEST_QEMU_IMG_LOG", f.logPath)
	t.Setenv("INCUS_TEST_QEMU_IMG_FAIL_REBASE", "")

	model.mu.Lock()
	model.beforeReply = func(command bug107Command) bool {
		if command.Execute == "blockdev-add" {
			contents, err := os.ReadFile(f.logPath)
			if err != nil && !errors.Is(err, os.ErrNotExist) {
				t.Error(err)
			}

			model.mu.Lock()
			f.logAtAdd[command.Arguments.NodeName] = string(contents)
			model.mu.Unlock()
		}

		return true
	}

	model.mu.Unlock()

	t.Cleanup(func() {
		model.mu.Lock()
		defer model.mu.Unlock()

		if model.aborted {
			t.Error("An inactive header write would have aborted QEMU")
		}

		if len(bug107Commands(model.commands, "change-backing-file")) != 0 {
			t.Error("Stateful snapshot issued a QMP header write")
		}
	})

	return f
}

// addDataDisk adds a dependent data disk and returns its node.
func (f *issue162Fixture) addDataDisk() string {
	name := f.d.blockNodeName("data")
	f.d.expandedDevices["data"] = deviceConfig.Device{"type": "disk", "pool": "test", "source": "data"}

	f.model.mu.Lock()
	defer f.model.mu.Unlock()

	f.model.addDisk(name, "host_device")
	f.model.devices["dev-data"] = name
	f.model.normalize()
	return name
}

// checkPaused checks that the guest is still paused after its state save.
func (f *issue162Fixture) checkPaused(t *testing.T) {
	t.Helper()
	f.model.mu.Lock()
	defer f.model.mu.Unlock()

	if f.model.status != "postmigrate" || len(bug107Commands(f.model.commands, "cont")) != 0 {
		t.Error("Snapshot changed postmigrate state or resumed the guest")
	}
}

// start resumes the guest, as the stateful snapshot does once the disks are done.
func (f *issue162Fixture) start(t *testing.T) {
	t.Helper()
	f.checkPaused(t)

	monitor, err := f.d.qmpConnect()
	if err != nil {
		t.Fatal(err)
	}

	err = monitor.Start()
	if err != nil {
		t.Fatal(err)
	}
}

// write writes a guest block through a device, which must be on an active node.
func (f *issue162Fixture) write(t *testing.T, device string, block int) {
	t.Helper()
	f.model.mu.Lock()
	defer f.model.mu.Unlock()

	if f.model.nodes[f.model.devices[device]].inactive {
		t.Fatal("Attempted a guest write through an inactive head")
	}

	f.model.write(device, block)
}

// checkRebase checks that qemu-img rewrote the backing path of an image with the given status, before QEMU opened it.
func (f *issue162Fixture) checkRebase(t *testing.T, node string, path string, backing string, status int) {
	t.Helper()
	contents, err := os.ReadFile(f.logPath)
	if err != nil {
		t.Fatal(err)
	}

	record := strings.Join([]string{"rebase", "-u", "-b", backing, "-F", "qcow2", path, fmt.Sprintf("exit=%d", status)}, "\x00") + "\x00"
	if !strings.Contains(string(contents), record) {
		t.Errorf("Missing rebase arguments and exit status %d for %q", status, path)
	}

	if status == 0 {
		f.model.mu.Lock()
		beforeAdd := f.logAtAdd[node]
		f.model.mu.Unlock()

		if !strings.Contains(beforeAdd, record) {
			t.Errorf("Successful rebase of %q did not precede blockdev-add of %q", path, node)
		}
	}
}

// warnings returns the warnings logged since the last call.
func (f *issue162Fixture) warnings() []string {
	var warnings []string
	for {
		select {
		case message := <-f.messages:
			if strings.HasPrefix(message, "warn: ") {
				warnings = append(warnings, strings.TrimPrefix(message, "warn: "))
			}

		default:
			return warnings
		}
	}
}

// issue162CheckBitmap checks exact contents and flags while the model lock is held.
func issue162CheckBitmap(t *testing.T, node *bug107Node, name string, granularity int, persistent bool, recording bool, blocks ...int) {
	t.Helper()
	bitmap := node.bitmaps[name]
	if bitmap == nil {
		t.Errorf("Node %q has no bitmap %q", node.name, name)
		return
	}

	if bitmap.granularity != granularity || bitmap.persistent != persistent || bitmap.recording != recording || bitmap.inconsistent || bitmap.busy || bitmap.removed {
		t.Errorf("Unexpected flags for %q on %q: %+v", name, node.name, bitmap)
	}

	if !slices.Equal(issue61Blocks(bitmap), blocks) {
		t.Errorf("Bitmap %q on %q has blocks %v, want %v", name, node.name, issue61Blocks(bitmap), blocks)
	}
}

// TestIssue162StatefulBitmapContinuity checks that a stateful snapshot moves the disks' dirty bitmaps to their new heads.
func TestIssue162StatefulBitmapContinuity(t *testing.T) {
	f := newIssue162Fixture(t)
	data := f.addDataDisk()
	dataHead := qcow2OverlayName(data, 0)
	rootPath := issue61Image(t)
	dataPath := issue61Image(t)

	f.model.mu.Lock()
	root := f.model.nodes[f.root]
	issue61Bitmap(root, "enabled", 65536, true, true)
	issue61Bitmap(root, "disabled", 65536, true, false, 7)
	issue61Bitmap(root, "transient", 131072, false, true)
	issue61Bitmap(root, "broken", 65536, true, false).inconsistent = true
	issue61Bitmap(f.model.nodes[data], "data", 65536, true, true)
	f.model.write("dev-root", 1)
	f.model.write("dev-data", 1)
	f.model.stateSaved()
	f.model.mu.Unlock()

	err := f.d.CreateQcow2Snapshot(rootPath, "root", "snap1", "root backing.qcow2", true)
	if err != nil {
		t.Fatal(err)
	}

	f.checkPaused(t)
	f.model.mu.Lock()
	if !f.model.nodes[data].inactive || !f.model.nodes[f.model.nodes[data].protocol].inactive {
		t.Error("Root snapshot activated the data disk")
	}

	for _, name := range []string{f.base, f.root, f.head, f.model.nodes[f.base].protocol, f.model.nodes[f.root].protocol} {
		if f.model.nodes[name].inactive {
			t.Errorf("Root chain node %q was not activated", name)
		}
	}

	f.model.mu.Unlock()

	err = f.d.CreateQcow2Snapshot(dataPath, "data", "snap1", "data backing.qcow2", true)
	if err != nil {
		t.Fatal(err)
	}

	f.checkRebase(t, f.head, rootPath, "root backing.qcow2", 0)
	f.checkRebase(t, dataHead, dataPath, "data backing.qcow2", 0)
	f.start(t)
	f.write(t, "dev-root", 2)
	f.write(t, "dev-data", 2)

	bitmaps, err := f.d.GetBitmaps("root")
	if err != nil {
		t.Fatal(err)
	}

	want := []api.StorageVolumeBitmap{
		{Name: "disabled", Count: 1, Granularity: 65536, Persistent: true},
		{Name: "enabled", Count: 2, Granularity: 65536, Recording: true, Persistent: true},
		{Name: "transient", Count: 2, Granularity: 131072, Recording: true},
	}

	if !reflect.DeepEqual(bitmaps, want) {
		t.Errorf("Head bitmap API = %+v, want %+v", bitmaps, want)
	}

	if !slices.Equal(f.warnings(), []string{"Dropped inconsistent dirty bitmap"}) {
		t.Error("Expected exactly the inconsistent bitmap warning")
	}

	f.model.mu.Lock()
	defer f.model.mu.Unlock()

	activations := bug107Commands(f.model.commands, "blockdev-set-active")
	if len(activations) != 2 || activations[0].Arguments.NodeName != f.root || activations[1].Arguments.NodeName != data || !activations[0].Arguments.Active || !activations[1].Arguments.Active {
		t.Errorf("Unexpected scoped activations: %+v", activations)
	}

	if f.model.devices["dev-root"] != f.head || f.model.devices["dev-data"] != dataHead {
		t.Error("Guest devices do not use the new heads")
	}

	issue162CheckBitmap(t, f.model.nodes[f.head], "enabled", 65536, true, true, 1, 2)
	issue162CheckBitmap(t, f.model.nodes[f.head], "disabled", 65536, true, false, 7)
	issue162CheckBitmap(t, f.model.nodes[f.head], "transient", 131072, false, true, 1, 2)
	issue162CheckBitmap(t, f.model.nodes[dataHead], "data", 65536, true, true, 1, 2)
	if len(f.model.nodes[f.head].bitmaps) != 3 || len(f.model.nodes[dataHead].bitmaps) != 1 {
		t.Error("Unexpected bitmaps on the new heads")
	}

	for _, name := range []string{f.root, data} {
		node := f.model.nodes[name]
		if len(node.bitmaps)+len(node.storedBitmaps) != 0 {
			t.Errorf("Old top %q still holds bitmaps", name)
		}
	}
}

// TestIssue162RebaseFailure checks that a failed backing path write stops a stateful snapshot before the new head is attached.
func TestIssue162RebaseFailure(t *testing.T) {
	f := newIssue162Fixture(t)
	path := issue61Image(t)
	t.Setenv("INCUS_TEST_QEMU_IMG_FAIL_REBASE", path)

	f.model.mu.Lock()
	f.model.stateSaved()
	f.model.mu.Unlock()

	err := f.d.CreateQcow2Snapshot(path, "root", "snap1", "root backing.qcow2", true)
	if err == nil || !strings.Contains(err.Error(), "Injected rebase failure") {
		t.Fatalf("Snapshot error = %v, want the rebase failure", err)
	}

	f.checkRebase(t, f.head, path, "root backing.qcow2", 1)
	f.checkPaused(t)
	f.model.mu.Lock()
	defer f.model.mu.Unlock()

	for _, name := range []string{"add-fd", "blockdev-add", "blockdev-set-active", "transaction", "blockdev-snapshot"} {
		if len(bug107Commands(f.model.commands, name)) != 0 {
			t.Errorf("Failed rebase was followed or preceded by %q", name)
		}
	}

	if f.model.devices["dev-root"] != f.root {
		t.Error("Failed rebase changed the guest's head")
	}
}

// TestIssue162ActivationErrors checks that only a QEMU without block node activation falls back to the old stateful snapshot.
func TestIssue162ActivationErrors(t *testing.T) {
	cases := []struct {
		name       string
		commandErr error
		disconnect bool
		success    bool
	}{
		{name: "unsupported", commandErr: &bug107QMPError{class: "CommandNotFound", desc: "Unsupported activation"}, success: true},
		{name: "generic", commandErr: errors.New("CommandNotFound is only diagnostic text")},
		{name: "disconnect", disconnect: true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newIssue162Fixture(t)
			path := issue61Image(t)
			monitor, err := f.d.qmpConnect()
			if err != nil {
				t.Fatal(err)
			}

			f.model.mu.Lock()
			issue61Bitmap(f.model.nodes[f.root], "enabled", 65536, true, true, 1)
			issue61Bitmap(f.model.nodes[f.root], "transient", 131072, false, true, 1)
			f.model.stateSaved()
			f.model.fail = map[string]error{"blockdev-set-active": tc.commandErr}
			if tc.disconnect {
				beforeReply := f.model.beforeReply
				f.model.beforeReply = func(command bug107Command) bool {
					if command.Execute == "blockdev-set-active" {
						monitor.Disconnect()
						return false
					}

					return beforeReply(command)
				}
			}

			f.model.mu.Unlock()

			err = f.d.CreateQcow2Snapshot(path, "root", "snap1", "root backing.qcow2", true)
			if (err == nil) != tc.success {
				t.Fatalf("Snapshot error = %v, want success=%t", err, tc.success)
			}

			if tc.disconnect && !errors.Is(err, qmp.ErrMonitorDisconnect) {
				t.Errorf("Snapshot error = %v, want monitor disconnect", err)
			}

			if !tc.success && tc.commandErr != nil && !strings.Contains(err.Error(), tc.commandErr.Error()) {
				t.Errorf("Snapshot error lost QEMU's diagnostic: %v", err)
			}

			f.checkRebase(t, f.head, path, "root backing.qcow2", 0)
			f.checkPaused(t)
			var wantWarnings []string
			if tc.success {
				wantWarnings = []string{issue162FallbackWarning}
				f.start(t)
				f.write(t, "dev-root", 2)
			}

			if !slices.Equal(f.warnings(), wantWarnings) {
				t.Errorf("Unexpected warnings, want %q", wantWarnings)
			}

			f.model.mu.Lock()
			defer f.model.mu.Unlock()

			activations := bug107Commands(f.model.commands, "blockdev-set-active")
			if len(activations) != 1 || activations[0].Arguments.NodeName != f.root || !activations[0].Arguments.Active {
				t.Errorf("Expected one scoped activation, got %+v", activations)
			}

			if tc.success {
				if f.model.devices["dev-root"] != f.head {
					t.Error("Fallback did not switch the disk")
				}

				issue162CheckBitmap(t, f.model.nodes[f.root], "enabled", 65536, true, true, 1)
				issue162CheckBitmap(t, f.model.nodes[f.head], "transient", 131072, false, true, 1, 2)
				if !slices.Equal(issue61Names(f.model.nodes[f.head]), []string{"transient"}) || !slices.Equal(issue61Names(f.model.nodes[f.root]), []string{"enabled"}) {
					t.Error("Fallback did not preserve the legacy bitmap placement")
				}

				return
			}

			if f.model.devices["dev-root"] != f.root || len(bug107Commands(f.model.commands, "transaction")) != 0 || len(bug107Commands(f.model.commands, "blockdev-snapshot")) != 0 {
				t.Error("Activation failure switched the disk")
			}

			_, exists := f.model.nodes[f.head]
			if !tc.disconnect && exists {
				t.Error("Connected activation failure did not remove the overlay")
			}
		})
	}
}

// TestIssue162OuterRollback checks that a stateful snapshot undone by a later disk's failure can be deleted while the guest is paused, keeping the bitmaps.
func TestIssue162OuterRollback(t *testing.T) {
	f := newIssue162Fixture(t)
	data := f.addDataDisk()
	rootPath := issue61Image(t)
	dataPath := issue61Image(t)
	t.Setenv("INCUS_TEST_QEMU_IMG_FAIL_REBASE", dataPath)

	f.model.mu.Lock()
	root := f.model.nodes[f.root]
	issue61Bitmap(root, "enabled", 65536, true, true)
	issue61Bitmap(root, "disabled", 65536, true, false, 7)
	issue61Bitmap(root, "transient", 131072, false, true)
	f.model.write("dev-root", 1)
	f.model.stateSaved()
	f.model.mu.Unlock()

	err := f.d.CreateQcow2Snapshot(rootPath, "root", "snap1", "root backing.qcow2", true)
	if err != nil {
		t.Fatal(err)
	}

	err = f.d.CreateQcow2Snapshot(dataPath, "data", "snap1", "data backing.qcow2", true)
	if err == nil || !strings.Contains(err.Error(), "Injected rebase failure") {
		t.Fatalf("Data snapshot error = %v, want the rebase failure", err)
	}

	f.checkPaused(t)
	err = f.d.DeleteQcow2Snapshot("root", 1, "", nil)
	if err != nil {
		t.Fatal(err)
	}

	f.checkRebase(t, f.head, rootPath, "root backing.qcow2", 0)
	f.checkRebase(t, qcow2OverlayName(data, 0), dataPath, "data backing.qcow2", 1)
	f.checkPaused(t)

	f.model.mu.Lock()
	if f.model.devices["dev-root"] != f.root || f.model.devices["dev-data"] != data || f.model.nodes[f.root].backing != f.base {
		t.Error("Outer rollback did not restore the original disk chains")
	}

	_, exists := f.model.nodes[f.head]
	if exists {
		t.Error("Outer rollback left the root overlay attached")
	}

	commits := bug107Commands(f.model.commands, "block-commit")
	if len(commits) != 1 || commits[0].Arguments.Top != f.head || commits[0].Arguments.Base != f.root {
		t.Errorf("Unexpected rollback commits: %+v", commits)
	}

	issue162CheckBitmap(t, f.model.nodes[f.root], "enabled", 65536, true, true, 1)
	issue162CheckBitmap(t, f.model.nodes[f.root], "disabled", 65536, true, false, 7)
	issue162CheckBitmap(t, f.model.nodes[f.root], "transient", 131072, false, true, 1)
	if !reflect.DeepEqual(f.model.nodes[f.root].written, map[int]bool{1: true}) {
		t.Error("Outer rollback lost the original guest data")
	}

	f.model.mu.Unlock()
	f.start(t)
	f.write(t, "dev-root", 2)

	f.model.mu.Lock()
	defer f.model.mu.Unlock()

	issue162CheckBitmap(t, f.model.nodes[f.root], "enabled", 65536, true, true, 1, 2)
	issue162CheckBitmap(t, f.model.nodes[f.root], "disabled", 65536, true, false, 7)
	issue162CheckBitmap(t, f.model.nodes[f.root], "transient", 131072, false, true, 1, 2)
}
