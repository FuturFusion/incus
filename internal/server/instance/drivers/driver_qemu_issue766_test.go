package drivers

import (
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// TestIssue766SlowSwitch checks that deleting an older snapshot tolerates a slow switch.
func TestIssue766SlowSwitch(t *testing.T) {
	d, model, nodes := issue596Disk(t)
	snap, child, top := nodes[1], nodes[2], nodes[3]

	model.mu.Lock()
	model.normalize()
	model.nodes[snap].written[1] = true
	model.nodes[child].written[2] = true
	model.write("dev-root", 3)
	model.beforeReply = func(command bug107Command) bool {
		if command.Execute == "job-finalize" {
			time.Sleep(2500 * time.Millisecond)
		}

		return true
	}

	model.mu.Unlock()

	err := d.DeleteQcow2Snapshot("root", 1, "/dev/vg/snap2", func() error { return nil })
	require.NoError(t, err)

	model.mu.Lock()
	defer model.mu.Unlock()
	require.Len(t, bug107Commands(model.commands, "block-commit"), 1)
	require.Len(t, bug107Commands(model.commands, "job-finalize"), 1)
	require.Empty(t, bug107Commands(model.commands, "block-job-cancel"))
	require.Empty(t, model.jobs)
	require.Equal(t, top, model.devices["dev-root"])
	require.Equal(t, snap, model.nodes[top].backing)
	require.NotContains(t, model.nodes, child)
	for _, block := range []int{1, 2, 3} {
		require.True(t, issue608Holds(model, block), "Lost block %d", block)
	}
}

// TestIssue766SwitchUnanswered checks recovery when the model reports the switched backing links.
func TestIssue766SwitchUnanswered(t *testing.T) {
	d, model, nodes := issue596Disk(t)
	snap, child, top := nodes[1], nodes[2], nodes[3]
	failure := errors.New("Lost finalization reply")

	model.mu.Lock()
	model.normalize()
	model.nodes[snap].written[1] = true
	model.nodes[child].written[2] = true
	model.write("dev-root", 3)
	model.lost = map[string]error{"job-finalize": failure}
	model.mu.Unlock()

	calls := 0
	beforeSwitch := func() error {
		calls++
		return nil
	}

	err := d.DeleteQcow2Snapshot("root", 1, "/dev/vg/snap2", beforeSwitch)
	require.ErrorContains(t, err, failure.Error())
	require.Equal(t, 1, calls)

	model.mu.Lock()
	model.lost = nil
	switched := model.clone()
	model.mu.Unlock()

	require.Empty(t, switched.jobs)
	require.Equal(t, top, switched.devices["dev-root"])
	require.Equal(t, snap, switched.nodes[top].backing)
	require.Contains(t, switched.nodes, child)
	require.Equal(t, snap, switched.nodes[child].backing)
	for _, block := range []int{1, 2, 3} {
		require.True(t, issue608Holds(switched, block), "Lost block %d", block)
	}

	// The guest keeps writing while the merged child is still open.
	model.mu.Lock()
	model.write("dev-root", 4)
	before := model.clone()
	fdsets := slices.Clone(model.fdsets)
	model.mu.Unlock()
	require.Len(t, fdsets, len(nodes))
	require.True(t, issue608Holds(before, 4))

	unchanged := func() {
		t.Helper()
		model.mu.Lock()
		defer model.mu.Unlock()
		require.Equal(t, 1, calls)
		require.Equal(t, before, model.clone())
		require.Equal(t, fdsets, model.fdsets)
	}

	// Both the child and the guest's layer now refer to the snapshot.
	err = d.DeleteQcow2Snapshot("root", 0, "/dev/vg/snap1", beforeSwitch)
	require.ErrorContains(t, err, "deletion of the next snapshot is unfinished")
	unchanged()

	// The model rejects the attempted commit because its base has left the guest's chain.
	err = d.DeleteQcow2Snapshot("root", 2, "", beforeSwitch)
	require.ErrorContains(t, err, "'"+child+"' is not in this backing file chain")
	unchanged()

	model.mu.Lock()
	commits := len(bug107Commands(model.commands, "block-commit"))
	model.mu.Unlock()

	err = d.DeleteQcow2Snapshot("root", 1, "/dev/vg/snap2", beforeSwitch)
	require.NoError(t, err)
	require.Equal(t, 2, calls)

	model.mu.Lock()
	defer model.mu.Unlock()
	require.Len(t, bug107Commands(model.commands, "block-commit"), commits)
	require.Len(t, bug107Commands(model.commands, "job-finalize"), 1)
	require.Empty(t, model.jobs)
	require.Equal(t, top, model.devices["dev-root"])
	require.Equal(t, snap, model.nodes[top].backing)
	require.NotContains(t, model.nodes, child)
	for _, block := range []int{1, 2, 3, 4} {
		require.True(t, issue608Holds(model, block), "Lost block %d", block)
	}
}
