package drivers

import (
	"net/http"
	"testing"

	"github.com/lxc/incus/v7/shared/api"
)

// TestIssue97AllDisksExportDuringLiveMigration checks that an all-disk NBD export leaves a running live migration's overlay and mirror alone.
func TestIssue97AllDisksExportDuringLiveMigration(t *testing.T) {
	bug107FakeQemuImg(t)
	d, model := newIssue63Fixture(t, true)
	root := d.blockNodeName("root")
	overlay := ephemeralSnapshotName(root)

	// The migration mirrors its overlay, the guest writes into the overlay.
	model.mu.Lock()
	model.jobs[overlay] = &bug107Job{status: "ready", ready: true}
	model.mu.Unlock()

	issue63Track(t, d, false)

	_, cleanup, err := d.ConnectNBDAllDisks(false)
	if cleanup != nil {
		cleanup()
	}

	if !api.StatusErrorCheck(err, http.StatusLocked) || err.Error() != "Cannot export all disks while a live migration is in progress" {
		t.Errorf("Expected the live migration refusal, got %v", err)
	}

	for _, command := range []string{"block-job-cancel", "blockdev-del", "block-commit", "nbd-server-start", "transaction"} {
		count := issue63Count(model, command)
		if count != 0 {
			t.Errorf("The export sent %q %d times during the live migration", command, count)
		}
	}

	model.mu.Lock()
	job := model.jobs[overlay]
	_, overlayKept := model.nodes[overlay]
	device := model.devices["root"]
	model.mu.Unlock()

	if job == nil || job.status != "ready" {
		t.Errorf("The migration mirror was touched: %+v", job)
	}

	if !overlayKept || device != overlay {
		t.Errorf("The migration overlay was touched: kept %v, guest device on %q", overlayKept, device)
	}
}

// TestIssue97AllDisksExportDuringLiveMigrationWithoutOverlay checks that a live migration without a temporary snapshot, as on shared storage, doesn't refuse the export.
func TestIssue97AllDisksExportDuringLiveMigrationWithoutOverlay(t *testing.T) {
	bug107FakeQemuImg(t)
	d, model := newIssue63Fixture(t, false)
	issue63Track(t, d, false)

	_, cleanup, err := d.ConnectNBDAllDisks(false)
	if cleanup != nil {
		defer cleanup()
	}

	if err != nil {
		t.Fatalf("The export was refused during a live migration without a temporary snapshot: %v", err)
	}

	issue63Order(t, model, "nbd-server-start", "transaction", "block-export-add")
}
