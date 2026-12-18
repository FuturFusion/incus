package drivers

import (
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/lxc/incus/v7/shared/util"
)

// issue469Modes are the two read-only exports of a running VM: all its disks, or one volume.
var issue469Modes = []struct {
	name string
	all  bool
}{
	{name: "instance", all: true},
	{name: "volume", all: false},
}

// issue469Export starts a read-only export of the fixture.
func issue469Export(d *qemu, all bool) (net.Conn, func(), error) {
	if all {
		return d.ConnectNBDAllDisks(false)
	}

	return d.ConnectNBD("root", 64*1024*1024, false)
}

// issue469Disks returns the disks an export covers, in the order it handles them.
func issue469Disks(all bool) []string {
	if all {
		return []string{"data", "root"}
	}

	return []string{"root"}
}

// issue469Since returns the commands the model received since the boundary.
func issue469Since(model *bug107Monitor, boundary int) []bug107Command {
	model.mu.Lock()
	defer model.mu.Unlock()

	return slices.Clone(model.commands[boundary:])
}

// issue469Index returns the position of the first command of the given name whose node argument is the given node, or -1.
func issue469Index(commands []bug107Command, execute string, node string) int {
	return slices.IndexFunc(commands, func(command bug107Command) bool {
		args := command.Arguments
		return command.Execute == execute && (args.NodeName == node || args.Device == node)
	})
}

// issue469Fail arms a failure of the given command when the trigger command is seen, and disarms it once it failed.
func issue469Fail(model *bug107Monitor, trigger string, execute string, failed *[]string) {
	model.mu.Lock()
	defer model.mu.Unlock()

	if model.fail == nil {
		model.fail = map[string]error{}
	}

	model.beforeReply = func(command bug107Command) bool {
		model.mu.Lock()
		defer model.mu.Unlock()

		if command.Execute == trigger && len(*failed) == 0 {
			model.fail[execute] = fmt.Errorf("Injected %s failure", execute)
		} else if command.Execute == execute && model.fail[execute] != nil {
			delete(model.fail, execute)
			*failed = append(*failed, command.Arguments.NodeName)
		}

		return true
	}
}

// issue469Released checks that nothing of the export is left: no overlay, export node, backup job or NBD session.
func issue469Released(t *testing.T, d *qemu, model *bug107Monitor, all bool) {
	t.Helper()

	model.mu.Lock()
	for _, disk := range issue469Disks(all) {
		overlay := ephemeralSnapshotName(d.blockNodeName(disk))
		for _, node := range []string{overlay, derivedBlockNodeName(overlay, "access")} {
			_, exists := model.nodes[node]
			if exists {
				t.Errorf("Node %q of disk %q left behind", node, disk)
			}
		}

		_, exists := model.jobs[overlay]
		if exists {
			t.Errorf("Backup job of disk %q left running", disk)
		}
	}

	model.mu.Unlock()

	nbdSessionsMu.Lock()
	session := nbdSessions[d.id]
	nbdSessionsMu.Unlock()

	if session != nil {
		t.Error("A failed export registered an NBD session")
	}
}

// TestIssue469ExportGraph checks that an export's copy-before-write jobs spare the guest's writes, and that it reads through a node that fails once a snapshot broke.
func TestIssue469ExportGraph(t *testing.T) {
	for _, mode := range issue469Modes {
		t.Run(mode.name, func(t *testing.T) {
			d, model := newIssue160Fixture(t)

			// Incremental backups read each exported disk's dirty bitmap.
			model.mu.Lock()
			for _, disk := range issue469Disks(mode.all) {
				issue61Bitmap(model.nodes[d.blockNodeName(disk)], "inc0", 65536, true, true)
			}

			model.mu.Unlock()

			boundary := issue160Boundary(model)
			_, cleanup, err := issue469Export(d, mode.all)
			if cleanup != nil {
				defer cleanup()
			}

			if err != nil {
				t.Fatal(err)
			}

			transactions := issue160Commands(model, boundary, "transaction")
			exports := issue160Commands(model, boundary, "block-export-add")
			adds := issue160Commands(model, boundary, "blockdev-add")
			disks := issue469Disks(mode.all)
			if len(transactions) != 1 || len(transactions[0].Arguments.Actions) != len(disks) || len(exports) != len(disks) {
				t.Fatalf("Sent %d transactions and %d exports, want one transaction of %d backup jobs and %d exports", len(transactions), len(exports), len(disks), len(disks))
			}

			for i, disk := range disks {
				node := d.blockNodeName(disk)
				overlay := ephemeralSnapshotName(node)
				filter := derivedBlockNodeName(overlay, "cbw")
				access := derivedBlockNodeName(overlay, "access")
				if len(filter) > 31 || len(access) > 31 {
					t.Errorf("Node names %q and %q exceed QEMU's 31 characters", filter, access)
				}

				action := transactions[0].Arguments.Actions[i].Data
				if transactions[0].Arguments.Actions[i].Type != "blockdev-backup" || action.Device != node || action.Target != overlay || action.JobID != overlay || action.Sync != "none" {
					t.Errorf("Disk %q backup action %+v, want device %q, target and job %q, sync none", disk, action, node, overlay)
				}

				if action.OnCbwError != "break-snapshot" {
					t.Errorf("Disk %q backup job has on-cbw-error %q, want break-snapshot: a full overlay fails the guest's writes", disk, action.OnCbwError)
				}

				if action.FilterNodeName != filter {
					t.Errorf("Disk %q backup job filter %q, want %q", disk, action.FilterNodeName, filter)
				}

				accessAdded := slices.ContainsFunc(adds, func(add bug107Command) bool {
					return add.Arguments.NodeName == access && add.Arguments.Driver == "snapshot-access" && add.Arguments.File == filter
				})

				if !accessAdded {
					t.Errorf("Disk %q has no snapshot-access node %q over filter %q", disk, access, filter)
				}

				export := exports[i].Arguments
				if export.NodeName != access || export.Writable {
					t.Errorf("Disk %q exported from node %q (writable %t), want read-only %q: the overlay alone serves a broken snapshot as guest data", disk, export.NodeName, export.Writable, access)
				}

				// The dirty bitmaps stay exported from the disk itself.
				if len(export.Bitmaps) != 1 || export.Bitmaps[0].Node != node || export.Bitmaps[0].Name != "inc0" {
					t.Errorf("Disk %q exports bitmaps %+v, want inc0 from node %q", disk, export.Bitmaps, node)
				}
			}
		})
	}
}

// TestIssue469SnapshotPlacement checks that an export's overlays are created on this member, off the size-limited config volume.
func TestIssue469SnapshotPlacement(t *testing.T) {
	for _, mode := range issue469Modes {
		for _, existed := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s-metadata-%t", mode.name, existed), func(t *testing.T) {
				d, _ := newIssue160Fixture(t)
				imgLog := filepath.Join(t.TempDir(), "qemu-img.log")
				t.Setenv("INCUS_TEST_QEMU_IMG_LOG", imgLog)

				metadataDir := d.localImageMetadataDir()
				marker := filepath.Join(metadataDir, "root.qcow2")
				if existed {
					err := os.MkdirAll(metadataDir, 0o700)
					if err != nil {
						t.Fatal(err)
					}

					err = os.WriteFile(marker, nil, 0o600)
					if err != nil {
						t.Fatal(err)
					}
				}

				_, cleanup, err := issue469Export(d, mode.all)
				if cleanup != nil {
					defer cleanup()
				}

				if err != nil {
					t.Fatal(err)
				}

				data, err := os.ReadFile(imgLog)
				if err != nil {
					t.Fatal(err)
				}

				args := strings.Split(string(data), "\x00")
				created := []string{}
				for i, arg := range args {
					if arg == "create" && i+3 < len(args) {
						created = append(created, args[i+3])
					}
				}

				want := []string{}
				for _, disk := range issue469Disks(mode.all) {
					want = append(want, filepath.Join(metadataDir, "nbd", ephemeralSnapshotName(d.blockNodeName(disk))+".qcow2"))
				}

				if !slices.Equal(created, want) {
					t.Errorf("Overlays created at %q, want %q", created, want)
				}

				// The export is still open: the overlays are held open by QEMU, their directory is gone.
				if util.PathExists(filepath.Join(metadataDir, "nbd")) {
					t.Error("The export left its overlay directory behind")
				}

				if existed && !util.PathExists(marker) {
					t.Error("The export removed the existing metadata directory's content")
				}

				if !existed && util.PathExists(metadataDir) {
					t.Error("The export left a metadata directory behind, older QEMU processes are told apart by its absence")
				}
			})
		}
	}
}

// TestIssue469Teardown checks that an export's teardown drops each export node before cancelling its job and deleting its overlay.
func TestIssue469Teardown(t *testing.T) {
	for _, mode := range issue469Modes {
		t.Run(mode.name, func(t *testing.T) {
			d, model := newIssue160Fixture(t)
			_, cleanup, err := issue469Export(d, mode.all)
			if err != nil {
				if cleanup != nil {
					cleanup()
				}

				t.Fatal(err)
			}

			boundary := issue160Boundary(model)
			cleanup()

			commands := issue469Since(model, boundary)
			stop := issue469Index(commands, "nbd-server-stop", "")
			for _, disk := range issue469Disks(mode.all) {
				overlay := ephemeralSnapshotName(d.blockNodeName(disk))
				access := issue469Index(commands, "blockdev-del", derivedBlockNodeName(overlay, "access"))
				cancel := issue469Index(commands, "block-job-cancel", overlay)
				deleted := issue469Index(commands, "blockdev-del", overlay)
				if stop < 0 || access < stop || cancel < access || deleted < cancel {
					t.Errorf("Disk %q teardown at server stop %d, export node delete %d, job cancel %d, overlay delete %d; want them in that order", disk, stop, access, cancel, deleted)
				}
			}

			issue469Released(t, d, model, mode.all)
		})
	}
}

// TestIssue469TeardownContinuesAfterAccessDeleteFailure checks that a failed export node delete doesn't keep a backup job running.
func TestIssue469TeardownContinuesAfterAccessDeleteFailure(t *testing.T) {
	d, model := newIssue160Fixture(t)
	_, cleanup, err := d.ConnectNBDAllDisks(false)
	if err != nil {
		if cleanup != nil {
			cleanup()
		}

		t.Fatal(err)
	}

	failed := []string{}
	issue469Fail(model, "nbd-server-stop", "blockdev-del", &failed)
	cleanup()

	data := ephemeralSnapshotName(d.blockNodeName("data"))
	access := derivedBlockNodeName(data, "access")
	if !slices.Equal(failed, []string{access}) {
		t.Fatalf("Failed deletes %q, want only the first export node %q", failed, access)
	}

	model.mu.Lock()
	_, accessLeft := model.nodes[access]
	_, overlayLeft := model.nodes[data]
	_, jobLeft := model.jobs[data]
	model.mu.Unlock()

	if !accessLeft {
		t.Error("The export node whose delete failed is gone from the model")
	}

	if overlayLeft || jobLeft {
		t.Errorf("Disk data kept its overlay (%t) or backup job (%t) after its export node failed to delete", overlayLeft, jobLeft)
	}

	root := ephemeralSnapshotName(d.blockNodeName("root"))
	model.mu.Lock()
	_, rootAccessLeft := model.nodes[derivedBlockNodeName(root, "access")]
	_, rootOverlayLeft := model.nodes[root]
	_, rootJobLeft := model.jobs[root]
	model.mu.Unlock()

	if rootAccessLeft || rootOverlayLeft || rootJobLeft {
		t.Error("Disk root was not torn down after another disk's export node failed to delete")
	}
}

// TestIssue469SetupFailures checks that a failed export undoes everything it started, and names QEMU 10.1 when QEMU refuses the error policy.
func TestIssue469SetupFailures(t *testing.T) {
	for _, mode := range issue469Modes {
		for _, row := range []string{"access-add", "old-qemu", "other-error"} {
			t.Run(mode.name+"-"+row, func(t *testing.T) {
				d, model := newIssue160Fixture(t)
				failed := []string{}
				wantErrs := []string{}
				switch row {
				case "access-add":
					issue469Fail(model, "transaction", "blockdev-add", &failed)
					wantErrs = []string{"Failed adding temporary snapshot access node"}
				case "old-qemu":
					// Refusing the root disk's action puts it at index 1 of the instance's transaction.
					model.mu.Lock()
					model.cbwErrorRefused = d.blockNodeName("root")
					model.mu.Unlock()

					index := 0
					if mode.all {
						index = 1
					}

					wantErrs = []string{"blockdev-backup with on-cbw-error requires QEMU 10.1 or newer: ", fmt.Sprintf("Parameter 'actions[%d].data.on-cbw-error' is unexpected", index)}
				case "other-error":
					model.mu.Lock()
					model.fail = map[string]error{"transaction": errors.New("Injected on-cbw-error validation failure")}
					model.mu.Unlock()

					wantErrs = []string{"Injected on-cbw-error validation failure"}
				}

				boundary := issue160Boundary(model)
				conn, cleanup, err := issue469Export(d, mode.all)
				if cleanup != nil {
					cleanup()
					t.Fatalf("Export succeeded, want an error containing %q", wantErrs)
				}

				if conn != nil {
					_ = conn.Close()
					t.Fatal("Failed setup returned an NBD connection")
				}

				for _, wantErr := range wantErrs {
					if err == nil || !strings.Contains(err.Error(), wantErr) {
						t.Fatalf("Error %v, want one containing %q", err, wantErr)
					}
				}

				if row != "old-qemu" && strings.Contains(err.Error(), "QEMU 10.1") {
					t.Errorf("Error %q blames the QEMU version", err)
				}

				if len(issue160Commands(model, boundary, "block-export-add")) != 0 {
					t.Error("A failed export added an NBD export")
				}

				if len(issue160Commands(model, boundary, "nbd-server-stop")) == 0 {
					t.Error("A failed export left its NBD server running")
				}

				issue469Released(t, d, model, mode.all)
			})
		}
	}
}

// TestIssue469LeftoverRecovery checks that an all-disk export removes a failed teardown's export node with its overlay and job.
func TestIssue469LeftoverRecovery(t *testing.T) {
	d, model := newIssue160Fixture(t)
	root := d.blockNodeName("root")
	overlay := ephemeralSnapshotName(root)
	filter := derivedBlockNodeName(overlay, "cbw")
	access := derivedBlockNodeName(overlay, "access")

	// An earlier export of the root disk whose teardown failed.
	model.mu.Lock()
	model.addDisk(overlay, "file").backing = root
	model.jobs[overlay] = &bug107Job{top: overlay, base: root, status: "running", backup: true, filter: filter}
	model.nodes[access] = &bug107Node{name: access, driver: "snapshot-access", file: filter}
	model.normalize()
	model.mu.Unlock()

	boundary := issue160Boundary(model)
	_, cleanup, err := d.ConnectNBDAllDisks(false)
	if cleanup != nil {
		defer cleanup()
	}

	if err != nil {
		t.Fatal(err)
	}

	commands := issue469Since(model, boundary)
	accessDeleted := issue469Index(commands, "blockdev-del", access)
	cancel := issue469Index(commands, "block-job-cancel", overlay)
	deleted := issue469Index(commands, "blockdev-del", overlay)
	start := issue469Index(commands, "nbd-server-start", "")
	if accessDeleted < 0 || cancel < accessDeleted || deleted < cancel || start < deleted {
		t.Errorf("Recovery at export node delete %d, job cancel %d, overlay delete %d, server start %d; want them in that order", accessDeleted, cancel, deleted, start)
	}

	if len(issue160Commands(model, boundary, "block-commit")) != 0 {
		t.Error("The recovery committed a copy-before-write overlay, it holds old data")
	}

	issue160CheckExports(t, d, model, boundary, map[string]string{"root": root, "data": d.blockNodeName("data")})
}
