package drivers

import (
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	storagePools "github.com/lxc/incus/v7/internal/server/storage"
)

// TestIssue765BackupView checks that a backup's frozen view covers only its disks, gives the frozen top and the snapshot layers from one server, and is nobody else's.
func TestIssue765BackupView(t *testing.T) {
	d, model := newIssue160Fixture(t)
	root := d.blockNodeName("root")
	layer := qcow2BackingName(root, 0)
	model.mu.Lock()
	model.addDisk(layer, "host_device")
	model.normalize()
	model.mu.Unlock()

	previous := nbdAllDisksLockTimeout
	nbdAllDisksLockTimeout = 200 * time.Millisecond
	t.Cleanup(func() { nbdAllDisksLockTimeout = previous })

	// A disk without a block device fails the backup instead of being left out.
	_, err := d.OpenBackupNBD(&storagePools.BackupNBD{Devices: []string{"root", "missing"}, Failed: make(chan error, 1)})
	if err == nil || !strings.Contains(err.Error(), `No block device found for disk "missing"`) {
		t.Errorf("A missing disk gave %v", err)
	}

	boundary := issue160Boundary(model)
	view := &storagePools.BackupNBD{Devices: []string{"root"}, Failed: make(chan error, 1)}
	opened, err := d.OpenBackupNBD(view)
	if err != nil {
		t.Fatal(err)
	}

	var once sync.Once
	stop := func() { once.Do(opened) }
	t.Cleanup(stop)

	transactions := issue160Commands(model, boundary, "transaction")
	if len(transactions) != 1 || len(transactions[0].Arguments.Actions) != 1 || transactions[0].Arguments.Actions[0].Data.Device != root {
		t.Fatalf("Froze %+v, want one transaction for the root disk only", transactions)
	}

	// The frozen top and a snapshot's layer, which gets its own export on the same server, reached by a short path.
	socket := fmt.Sprintf("?socket=/proc/%d/fd/", os.Getpid())
	top, err := view.Path("root", 1, false)
	if err != nil || !strings.HasPrefix(top, "nbd+unix:///root"+socket) || !strings.HasSuffix(top, "/qemu.nbd") {
		t.Fatalf("Top at %q (%v)", top, err)
	}

	snapshot, err := view.Path("root", 0, true)
	exports := issue160Commands(model, boundary, "block-export-add")
	if err != nil || snapshot != "nbd+unix:///"+layer+strings.TrimPrefix(top, "nbd+unix:///root") || len(exports) == 0 || exports[len(exports)-1].Arguments.NodeName != layer {
		t.Errorf("Snapshot layer at %q (%v), exports %+v", snapshot, err, exports)
	}

	info, err := os.Stat(top[strings.Index(top, "=")+1:])
	if err != nil || info.Mode()&os.ModeSocket == 0 {
		t.Errorf("The short path doesn't reach the view's socket: %v", err)
	}

	// Layers outside the frozen chain, disks outside the view, the frozen top as a snapshot (one created after the freeze) and a snapshot as the top aren't given.
	for _, bad := range []struct {
		device   string
		layer    int
		snapshot bool
	}{{"root", 2, false}, {"root", -1, true}, {"data", 0, true}, {"missing", 0, false}, {"root", 1, true}, {"root", 0, false}} {
		_, err = view.Path(bad.device, bad.layer, bad.snapshot)
		if err == nil {
			t.Errorf("Layer %d of %q (snapshot %v) was given", bad.layer, bad.device, bad.snapshot)
		}
	}

	if len(issue160Commands(model, boundary, "nbd-server-start")) != 1 {
		t.Error("A second NBD server was started")
	}

	// A backup tool can neither join the view nor start its own session meanwhile.
	_, _, err = d.ConnectNBDAllDisks(true)
	if err == nil || !strings.Contains(err.Error(), "No NBD session is currently active") {
		t.Errorf("A tool joined the backup's view: %v", err)
	}

	_, _, err = d.ConnectNBDAllDisks(false)
	if err == nil || !strings.Contains(err.Error(), "already in progress") {
		t.Errorf("A tool's session started during the backup: %v", err)
	}

	stop()
	issue469Released(t, d, model, false)

	// The lock is free again; a backup doesn't wait for it, unlike a tool.
	unlock, err := storagePools.NBDOperationLock(d.Project().Name, d.Name(), 0)
	if err != nil {
		t.Fatal(err)
	}

	nbdAllDisksLockTimeout = 10 * time.Second
	started := time.Now()
	_, err = d.OpenBackupNBD(&storagePools.BackupNBD{Devices: []string{"root"}, Failed: make(chan error, 1)})
	unlock()
	if err == nil || time.Since(started) > 5*time.Second {
		t.Errorf("A backup during another NBD session got %v after %s", err, time.Since(started))
	}
}
