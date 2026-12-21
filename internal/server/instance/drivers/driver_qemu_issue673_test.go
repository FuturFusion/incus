//go:build linux

package drivers

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// TestIssue673MergeOutcome checks how the settled layers of a disk tell whether an interrupted snapshot deletion switched it.
func TestIssue673MergeOutcome(t *testing.T) {
	tests := []struct {
		name     string
		nodes    []string
		inserted []string
		backings map[string]string
		index    int
		count    int
		finish   bool
		retire   string
		err      bool
	}{
		{name: "newest-unswitched", nodes: []string{"b", "c"}, inserted: []string{"c"}, backings: map[string]string{"c": "b"}, index: 0, count: 1},
		{name: "newest-switched-old-top-left", nodes: []string{"b", "c"}, inserted: []string{"b"}, backings: map[string]string{"c": "b"}, index: 0, count: 1, finish: true, retire: "c"},
		{name: "newest-switched", nodes: []string{"b"}, inserted: []string{"b"}, index: 0, count: 1, finish: true},
		{name: "newest-guest-on-neither", nodes: []string{"b", "c"}, inserted: []string{"x"}, backings: map[string]string{"c": "b"}, index: 0, count: 1, err: true},
		{name: "newest-guest-on-both", nodes: []string{"b", "c"}, inserted: []string{"b", "c"}, backings: map[string]string{"c": "b"}, index: 0, count: 1, err: true},
		{name: "older-unswitched", nodes: []string{"b", "c", "n"}, inserted: []string{"n"}, backings: map[string]string{"c": "b", "n": "c"}, index: 0, count: 2},
		{name: "older-switched-old-layer-left", nodes: []string{"b", "c", "n"}, inserted: []string{"n"}, backings: map[string]string{"c": "b", "n": "b"}, index: 0, count: 2},
		{name: "older-switched", nodes: []string{"b", "n"}, inserted: []string{"n"}, backings: map[string]string{"n": "b"}, index: 0, count: 2, finish: true},
		{name: "older-switched-elsewhere", nodes: []string{"b", "n"}, inserted: []string{"n"}, backings: map[string]string{"n": "x"}, index: 0, count: 2, err: true},
		{name: "older-foreign-chain", nodes: []string{"b", "c", "n"}, inserted: []string{"n"}, backings: map[string]string{"c": "x", "n": "c"}, index: 0, count: 2, err: true},
		{name: "older-disconnected-top", nodes: []string{"b", "n", "h"}, inserted: []string{"h"}, backings: map[string]string{"n": "b"}, index: 0, count: 3, err: true},
		{name: "middle-unswitched", nodes: []string{"a", "b", "c", "h"}, inserted: []string{"h"}, backings: map[string]string{"b": "a", "c": "b", "h": "c"}, index: 1, count: 3},
		{name: "middle-switched", nodes: []string{"a", "b", "h"}, inserted: []string{"h"}, backings: map[string]string{"b": "a", "h": "b"}, index: 1, count: 3, finish: true},
		{name: "layers-missing", nodes: []string{"b"}, inserted: []string{"n"}, index: 0, count: 2, err: true},
		{name: "bad-index", nodes: []string{"b", "c"}, inserted: []string{"c"}, index: 1, count: 1, err: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			finish, retire, err := qcow2LeftMergeDecision(tt.nodes, tt.inserted, tt.backings, tt.index, tt.count)
			if tt.err {
				require.Error(t, err)
				require.False(t, finish)
				require.Empty(t, retire)
				return
			}

			require.NoError(t, err)
			require.Equal(t, tt.finish, finish)
			require.Equal(t, tt.retire, retire)
		})
	}
}

// TestIssue673LeftMergeSwitched checks the answer QEMU's settled graph gives, and what it ends or removes on the way.
func TestIssue673LeftMergeSwitched(t *testing.T) {
	tests := []struct {
		name    string
		index   int
		job     string // Status of a merge left on the disk.
		foreign bool   // The job is another kind of job.
		stuck   bool   // The left merge doesn't end when cancelled.
		removed bool   // The replaced layer's node is gone.
		onBase  bool   // The guest went over to the merged layer.
		finish  bool
		retired bool
		err     bool
	}{
		{name: "older-pending", index: 0, job: "pending"},
		{name: "older-switched", index: 0, removed: true, finish: true},
		{name: "older-stuck", index: 0, job: "running", stuck: true, err: true},
		{name: "newest-ready", index: 2, job: "ready"},
		{name: "newest-pivoted", index: 2, onBase: true, finish: true, retired: true},
		{name: "newest-pivoted-removed", index: 2, removed: true, onBase: true, finish: true},
		{name: "newest-pivoted-undismissed", index: 2, job: "concluded", onBase: true, finish: true, retired: true},
		{name: "older-foreign-job", index: 0, job: "running", foreign: true, err: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			d, model, nodes := issue596Disk(t)
			base, child := nodes[tt.index], nodes[tt.index+1]

			model.mu.Lock()
			model.status = "running"
			if tt.job != "" {
				model.jobs[nodes[3]] = &bug107Job{top: child, base: base, status: tt.job, ready: tt.job == "ready", merged: tt.onBase, backup: tt.foreign}
			}

			if tt.stuck {
				model.beforeReply = func(command bug107Command) bool {
					model.mu.Lock()
					defer model.mu.Unlock()

					if command.Execute == "block-job-cancel" {
						model.jobs[command.Arguments.Device].status, model.jobs[command.Arguments.Device].err = "running", ""
					}

					return true
				}
			}

			if tt.onBase {
				model.devices["dev-root"] = base
			}

			if tt.removed {
				delete(model.nodes, child)
				if tt.index+2 < len(nodes) {
					model.nodes[nodes[tt.index+2]].backing = base
				}
			}

			model.mu.Unlock()

			finish, err := d.Qcow2LeftMergeSwitched("root", tt.index, 3)
			if tt.err {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
				require.Equal(t, tt.finish, finish)
			}

			model.mu.Lock()
			defer model.mu.Unlock()

			if tt.foreign {
				require.ErrorContains(t, err, "Unexpected block job")
				require.Empty(t, bug107Commands(model.commands, "block-job-cancel"), "Another job was cancelled")
				require.Contains(t, model.jobs, nodes[3])
			} else if tt.job != "" {
				cancels := bug107Commands(model.commands, "block-job-cancel")
				require.NotEmpty(t, cancels, "The left merge was not cancelled")
				require.Equal(t, nodes[3], cancels[0].Arguments.Device)
				if tt.stuck {
					require.ErrorContains(t, err, "didn't end")
					require.Contains(t, model.jobs, nodes[3])
				} else {
					require.NotContains(t, model.jobs, nodes[3], "The left merge was not ended")
				}
			}

			deleted := bug107Commands(model.commands, "blockdev-del")
			if tt.retired {
				require.Len(t, deleted, 1)
				require.Equal(t, child, deleted[0].Arguments.NodeName)
				require.NotEmpty(t, bug107Commands(model.commands, "remove-fd"), "The old top's file descriptor was kept")
			} else {
				require.Empty(t, deleted, "A layer was removed")
			}
		})
	}
}
