package drivers

import (
	"context"
	"fmt"
	"maps"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/internal/server/sys"
)

// newIssue60CommitFixture returns a root disk chain of a snapshot layer, the disk node and a running snapshot's overlay, each holding a persistent dirty bitmap.
func newIssue60CommitFixture(t *testing.T) (*qemu, *bug107Monitor, []*bug107Node) {
	t.Helper()

	bug107FakeQemuImg(t)
	d, model := newBug107Fixture(t)
	root := d.blockNodeName("root")
	names := []string{qcow2BackingName(root, 0), root, qcow2OverlayName(root, 0)}

	model.mu.Lock()
	defer model.mu.Unlock()

	chain := []*bug107Node{}
	for i, name := range names {
		node := model.addDisk(name, "host_device")
		node.bitmap = true
		node.persistent = true
		if i > 0 {
			node.backing = chain[i-1].name
		}

		chain = append(chain, node)
	}

	return d, model, chain
}

// assertIssue60Commit checks the single repair (none for nil options), commit, completion and removal of an overlay merged into base.
func assertIssue60Commit(t *testing.T, model *bug107Monitor, overlay string, base string, options []map[string]any, before string) {
	t.Helper()

	model.mu.Lock()
	defer model.mu.Unlock()

	commits := bug107Commands(model.commands, "block-commit")
	if len(commits) != 1 {
		t.Fatalf("Commits = %#v, want exactly one commit", commits)
	}

	args := commits[0].Arguments
	if args.Device != overlay || args.Top != "" || args.Base != base {
		t.Errorf("Commit = %#v, want device %q, empty top and base %q", args, overlay, base)
	}

	reopens := bug107Commands(model.commands, "blockdev-reopen")
	if options == nil && len(reopens) != 0 {
		t.Fatalf("Reopens = %#v, want none", reopens)
	}

	if options != nil && (len(reopens) != 1 || !reflect.DeepEqual(reopens[0].Arguments.Options, options)) {
		t.Fatalf("Reopens = %#v, want one reopen with %#v", reopens, options)
	}

	completes := bug107Commands(model.commands, "job-complete")
	if len(completes) != 1 || completes[0].Arguments.ID != overlay {
		t.Fatalf("Completions = %#v, want one completion of %q", completes, overlay)
	}

	reopenIndex, beforeIndex, commitIndex, completeIndex, deleteIndex := -1, -1, -1, -1, -1
	for i, command := range model.commands {
		if command.Execute == before {
			beforeIndex = i
		}

		switch command.Execute {
		case "blockdev-reopen":
			reopenIndex = i
		case "block-commit":
			commitIndex = i
		case "job-complete":
			completeIndex = i
		case "blockdev-del":
			if command.Arguments.NodeName == overlay {
				deleteIndex = i
			}
		}
	}

	if beforeIndex < 0 || reopenIndex >= beforeIndex {
		t.Errorf("Reopen at %d must precede %s at %d", reopenIndex, before, beforeIndex)
	}

	if options == nil && reopenIndex >= 0 {
		t.Errorf("Unexpected reopen at %d", reopenIndex)
	}

	if completeIndex <= commitIndex || deleteIndex <= completeIndex {
		t.Errorf("Invalid commit/completion/removal order: %d, %d, %d", commitIndex, completeIndex, deleteIndex)
	}

	_, exists := model.nodes[overlay]
	if exists {
		t.Error("Successfully committed overlay was retained")
	}

	_, exists = model.jobs[overlay]
	if exists {
		t.Error("Completed commit job was not dismissed")
	}
}

// TestIssue60MergeEphemeralSnapshotCommitBase checks that a failed migration's snapshot merge keeps the disk's snapshot layers.
func TestIssue60MergeEphemeralSnapshotCommitBase(t *testing.T) {
	for _, configured := range []bool{true, false} {
		t.Run(fmt.Sprintf("configured-%t", configured), func(t *testing.T) {
			d, model, chain := newIssue60CommitFixture(t)
			root := chain[1].name
			base := chain[2]
			overlay := ephemeralSnapshotName(root)

			cleanup, err := d.createEphemeralSnapshot(root, 64*1024*1024, t.TempDir())
			if err != nil {
				t.Fatal(err)
			}

			if !configured {
				delete(d.expandedDevices, "root")
			}

			cleanup()

			options := bug107Options(base.name, base.protocol, "")
			options["backing"] = root
			assertIssue60Commit(t, model, overlay, base.name, []map[string]any{options}, "block-commit")
		})
	}
}

// TestIssue60CommitRepairSkipsAmbiguousNames checks that ambiguous disk names skip repair but still allow commit attempts.
func TestIssue60CommitRepairSkipsAmbiguousNames(t *testing.T) {
	for _, otherDevice := range []string{"root_backing0", "root_overlay0"} {
		t.Run(otherDevice, func(t *testing.T) {
			bug107FakeQemuImg(t)
			d, model := newBug107Fixture(t)
			d.expandedDevices[otherDevice] = deviceConfig.Device{"type": "disk", "path": "/other", "pool": "test"}
			root := d.blockNodeName("root")
			other := d.blockNodeName(otherDevice)
			overlay := ephemeralSnapshotName(root)
			snapshotOnOther := otherDevice == "root_overlay0"

			wantBase := root
			wantChain := []string{other, root}
			wantCommits := 3
			wantCompletions := 0
			if snapshotOnOther {
				wantBase = other
				wantChain = []string{root, other}
				wantCommits = 1
				wantCompletions = 1
			}

			chain := filterAndSortQcow2Blockdevs([]string{root, other}, root)
			if !slices.Equal(chain, wantChain) {
				t.Fatalf("Chain = %q, want %q", chain, wantChain)
			}

			model.mu.Lock()
			rootNode := model.addDisk(root, "host_device")
			rootNode.bitmap = !snapshotOnOther
			rootNode.persistent = !snapshotOnOther
			model.addDisk(other, "host_device")
			model.mu.Unlock()

			cleanup, err := d.createEphemeralSnapshot(root, 64*1024*1024, t.TempDir())
			if err != nil {
				t.Fatal(err)
			}

			cleanup()

			model.mu.Lock()
			defer model.mu.Unlock()

			reopens := bug107Commands(model.commands, "blockdev-reopen")
			if len(reopens) != 0 {
				t.Errorf("Reopens = %#v, want none for ambiguous names", reopens)
			}

			commits := bug107Commands(model.commands, "block-commit")
			if len(commits) != wantCommits {
				t.Errorf("Commits = %#v, want %d", commits, wantCommits)
			}

			for _, commit := range commits {
				args := commit.Arguments
				if args.Device != overlay || args.Top != "" || args.Base != wantBase {
					t.Errorf("Commit = %#v, want device %q, empty top and base %q", args, overlay, wantBase)
				}
			}

			completes := bug107Commands(model.commands, "job-complete")
			if len(completes) != wantCompletions {
				t.Errorf("Completions = %#v, want %d", completes, wantCompletions)
			}

			for _, complete := range completes {
				if complete.Arguments.ID != overlay {
					t.Errorf("Completed job = %q, want %q", complete.Arguments.ID, overlay)
				}
			}

			_, retained := model.nodes[overlay]
			wantRetained := !snapshotOnOther
			if retained != wantRetained {
				t.Errorf("Overlay retained = %t, want %t", retained, wantRetained)
			}
		})
	}
}

// TestIssue60MigrationSnapshotCommitBase checks that finalizing a migration snapshot keeps the disk's snapshot layers.
func TestIssue60MigrationSnapshotCommitBase(t *testing.T) {
	d, model, chain := newIssue60CommitFixture(t)
	d.state.OS = &sys.OS{}
	root := chain[1].name
	base := chain[2]
	overlay := ephemeralSnapshotName(root)

	monitor, err := d.qmpConnect()
	if err != nil {
		t.Fatal(err)
	}

	repairs, err := d.planBitmapRepairs(monitor, []string{root})
	if err != nil {
		t.Fatal(err)
	}

	_, err = d.createEphemeralSnapshot(root, 64*1024*1024, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	err = d.repairPlannedBitmaps(monitor, repairs)
	if err != nil {
		t.Fatal(err)
	}

	source, target := net.Pipe()
	t.Cleanup(func() {
		_ = source.Close()
		_ = target.Close()
	})

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	err = target.SetWriteDeadline(time.Now().Add(10 * time.Second))
	if err != nil {
		t.Fatal(err)
	}

	greetingDone := make(chan error, 1)
	go func() {
		_, err := target.Write([]byte("NBDMAGIC"))
		greetingDone <- err
	}()

	finalize, err := d.sendMigrationSnapshot(ctx, root, source, false, true)
	if err != nil {
		t.Fatal(err)
	}

	select {
	case err = <-greetingDone:
		if err != nil {
			t.Fatal(err)
		}

	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}

	err = finalize()
	if err != nil {
		t.Fatal(err)
	}

	wantByName := map[string]map[string]any{}
	for i, node := range chain {
		options := bug107Options(node.name, node.protocol, "")
		if i > 0 {
			options["backing"] = chain[i-1].name
		}

		wantByName[node.name] = options
	}

	options := []map[string]any{}
	for _, name := range slices.Sorted(maps.Keys(wantByName)) {
		options = append(options, wantByName[name])
	}

	assertIssue60Commit(t, model, overlay, base.name, options, "blockdev-mirror")
}

// TestIssue60SnapshotRollbackCommitBase checks that undoing a failed running snapshot keeps the earlier snapshot layers.
func TestIssue60SnapshotRollbackCommitBase(t *testing.T) {
	d, model, chain := newIssue60CommitFixture(t)
	root := chain[1].name
	base := chain[2]
	overlay := qcow2OverlayName(root, 1)
	devPath := filepath.Join(t.TempDir(), "overlay.qcow2")

	err := os.WriteFile(devPath, nil, 0o600)
	if err != nil {
		t.Fatal(err)
	}

	model.mu.Lock()
	model.failBackingFile = true
	model.mu.Unlock()

	err = d.CreateQcow2Snapshot(devPath, "root", "snap1", "backing.qcow2", false)
	if err == nil || !strings.Contains(err.Error(), "Injected backing file failure") {
		t.Fatalf("Snapshot error = %v, want injected backing file failure", err)
	}

	// The snapshot moved the old top's bitmap to the overlay, so there is nothing to repair before merging it back.
	assertIssue60Commit(t, model, overlay, base.name, nil, "block-commit")
}
