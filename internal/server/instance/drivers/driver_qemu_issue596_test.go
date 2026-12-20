package drivers

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/instance/drivers/qmp"
)

// issue596Disk returns a running disk with three snapshots, one of them older than the start of the instance, and its nodes, oldest first.
func issue596Disk(t *testing.T) (*qemu, *bug107Monitor, []string) {
	t.Helper()

	d, model := newBug107Fixture(t)
	root := d.blockNodeName("root")
	nodes := []string{qcow2BackingName(root, 0), root, qcow2OverlayName(root, 0), qcow2OverlayName(root, 1)}

	model.mu.Lock()
	defer model.mu.Unlock()

	for i, name := range nodes {
		node := model.addDisk(name, "host_device")
		if i > 0 {
			node.backing = nodes[i-1]
		}

		model.fdsets = append(model.fdsets, qmp.FdsetInfo{ID: i, FDs: []qmp.FdsetFdInfo{{FD: 10 + i, Opaque: "rdwr:" + name}}})
	}

	model.devices = map[string]string{"dev-root": nodes[3]}
	model.fail = map[string]error{}

	return d, model, nodes
}

// issue596Changes returns the commands sent that can change something.
func issue596Changes(model *bug107Monitor) []string {
	changes := []string{}
	for _, command := range model.commands {
		if !strings.HasPrefix(command.Execute, "query-") && !slices.Contains([]string{"qmp_capabilities", "ringbuf-read"}, command.Execute) {
			changes = append(changes, command.Execute)
		}
	}

	return changes
}

// TestIssue596DeleteSnapshotCleanupFailure checks that a merged layer is never brought back by a failed cleanup, as the guest may write into the merge already.
func TestIssue596DeleteSnapshotCleanupFailure(t *testing.T) {
	for _, command := range []string{"blockdev-del", "query-fdsets", "remove-fd"} {
		for _, newest := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/newest-%t", command, newest), func(t *testing.T) {
				d, model, nodes := issue596Disk(t)
				index, backingFile, disk := 1, "/dev/vg/snap2", nodes[3]
				if newest {
					index, backingFile, disk = 2, "", nodes[2]
				}

				model.mu.Lock()
				model.fail[command] = errors.New("Injected cleanup failure")
				model.mu.Unlock()

				err := d.DeleteQcow2Snapshot("root", index, backingFile, nil)
				require.NoError(t, err, "The replaced layer would get its name back")

				model.mu.Lock()
				defer model.mu.Unlock()
				require.Equal(t, disk, model.devices["dev-root"])
				require.Len(t, bug107Commands(model.commands, "block-commit"), 1)

				// A step that fails doesn't keep the other one from being done.
				if command == "blockdev-del" {
					require.Len(t, model.fdsets, len(nodes)-1)
					require.False(t, slices.ContainsFunc(model.fdsets, func(set qmp.FdsetInfo) bool { return set.ID == index+1 }), "The volume stays open")
				} else {
					require.NotContains(t, model.nodes, nodes[index+1])
				}
			})
		}
	}
}

// TestIssue596DeleteSnapshotRetry checks that a merge not confirmed as written out keeps the replaced layer, and that the deletion can be retried live.
func TestIssue596DeleteSnapshotRetry(t *testing.T) {
	tests := []struct {
		name    string
		index   int
		failing string
		newer   bool // A snapshot is created before the retry.
	}{
		{name: "oldest", index: 0, failing: "blockdev-reopen"},
		{name: "middle", index: 1, failing: "blockdev-reopen"},
		{name: "query", index: 1, failing: "query-named-block-nodes"},
		{name: "newer-snapshot", index: 0, failing: "blockdev-reopen", newer: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			d, model, nodes := issue596Disk(t)
			snap, child, above := nodes[tt.index], nodes[tt.index+1], nodes[tt.index+2]
			backingFile := fmt.Sprintf("/dev/vg/snap%d", tt.index+1)

			model.mu.Lock()

			// A persistent bitmap makes the first attempt reopen the node before the merge too.
			model.nodes[snap].bitmap = true
			model.nodes[snap].persistent = true
			model.beforeReply = func(command bug107Command) bool {
				if command.Execute == "block-commit" {
					model.mu.Lock()
					model.fail[tt.failing] = errors.New("Injected flush failure")
					model.mu.Unlock()
				}

				return true
			}

			model.mu.Unlock()

			err := d.DeleteQcow2Snapshot("root", tt.index, backingFile, nil)
			require.EqualError(t, err, "Snapshot merged but not confirmed as written out, retry the deletion: GenericError: Injected flush failure")

			model.mu.Lock()
			require.Contains(t, model.nodes, child, "The replaced layer is the only complete copy")
			require.Equal(t, snap, model.nodes[above].backing)
			model.beforeReply = nil
			clear(model.fail)
			reopens := len(bug107Commands(model.commands, "blockdev-reopen"))
			if tt.newer {
				overlay := qcow2OverlayName(d.blockNodeName("root"), 2)
				model.addDisk(overlay, "host_device").backing = nodes[3]
				model.devices["dev-root"] = overlay
			}

			model.mu.Unlock()

			// Merging the layer two others sit on would fork the chain.
			if tt.index > 0 {
				model.mu.Lock()
				before := len(issue596Changes(model))
				model.mu.Unlock()

				err = d.DeleteQcow2Snapshot("root", tt.index-1, fmt.Sprintf("/dev/vg/snap%d", tt.index), nil)
				require.EqualError(t, err, "Snapshot not deleted as the deletion of the next snapshot is unfinished, retry that one first")

				model.mu.Lock()
				require.Len(t, issue596Changes(model), before, "The refused deletion must change nothing")
				model.mu.Unlock()
			}

			err = d.DeleteQcow2Snapshot("root", tt.index, backingFile, nil)
			require.NoError(t, err)

			model.mu.Lock()
			defer model.mu.Unlock()
			require.Len(t, bug107Commands(model.commands, "block-commit"), 1, "The layer was merged already")
			reopened := bug107Commands(model.commands, "blockdev-reopen")
			require.Len(t, reopened, reopens+1, "The merge must be written out, and nothing else is left to repair")
			require.Equal(t, snap, reopened[reopens].Arguments.Options[0]["node-name"])
			if tt.index > 0 {
				require.Equal(t, nodes[tt.index-1], reopened[reopens].Arguments.Options[0]["backing"], "The flush must keep the chain below")
			}

			require.NotContains(t, model.nodes, child)
			require.Equal(t, snap, model.nodes[above].backing)
		})
	}
}

// TestIssue596MergedLayerProof checks that a layer is only taken as merged when it and the one above both sit on the snapshot.
func TestIssue596MergedLayerProof(t *testing.T) {
	tests := []struct {
		name       string
		noChildren bool
		child      int // The node the layer to merge sits on.
		above      int // The node the layer above it sits on.
		refused    int // The node QEMU doesn't find in the chain of the disk.
	}{
		{name: "unknown", noChildren: true, child: 1, above: 1, refused: 2},
		{name: "child-elsewhere", child: 0, above: 1, refused: 2},
		{name: "above-elsewhere", child: 1, above: 0, refused: 2},
		{name: "both-elsewhere", child: 0, above: 0, refused: 2},
		{name: "snapshot-elsewhere", child: 0, above: 2, refused: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			d, model, nodes := issue596Disk(t)
			model.mu.Lock()
			model.noChildren = tt.noChildren
			model.nodes[nodes[2]].backing = nodes[tt.child]
			model.nodes[nodes[3]].backing = nodes[tt.above]
			model.mu.Unlock()

			err := d.DeleteQcow2Snapshot("root", 1, "/dev/vg/snap2", nil)
			require.ErrorContains(t, err, fmt.Sprintf("'%s' is not in this backing file chain", nodes[tt.refused]))

			model.mu.Lock()
			defer model.mu.Unlock()
			require.Len(t, bug107Commands(model.commands, "block-commit"), 1)
			require.Contains(t, model.nodes, nodes[2])
		})
	}
}
