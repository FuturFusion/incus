//go:build linux && cgo && !agent

package storage

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/shared/api"
)

// issue735Instance is a running VM whose QEMU reports a fixed number of block nodes for the disk.
type issue735Instance struct {
	*issue153Instance
	nodes int
}

// Qcow2BlockCount returns the fixed node count.
func (i *issue735Instance) Qcow2BlockCount(string) (int, error) {
	return i.nodes, nil
}

// TestIssue735CountCheckNamesInterruptedCreation checks that a running chain one layer short is refused with its likely cause and the remedy (issue 735).
func TestIssue735CountCheckNamesInterruptedCreation(t *testing.T) {
	rows := []struct {
		nodes   int
		missing int
		wantErr string
	}{
		{nodes: 4},
		{nodes: 3, wantErr: "its running chain has one layer less than expected, as when a snapshot creation was interrupted before the instance switched to its new layer: stop and start the instance"},
		{nodes: 2, wantErr: "running block chain has 2 nodes, expected 4 for 3 snapshots"},
		{nodes: 3, missing: 1},
		{nodes: 5, wantErr: "running block chain has 5 nodes, expected 4 for 3 snapshots"},
	}

	for _, row := range rows {
		t.Run(fmt.Sprintf("nodes=%d,missing=%d", row.nodes, row.missing), func(t *testing.T) {
			inst := &issue735Instance{issue153Instance: &issue153Instance{name: "i735"}, nodes: row.nodes}
			unfinished := func() (int, error) { return row.missing, nil }
			err := qcow2CheckBlockCount(inst, "root", "vol", 3, unfinished)
			if row.wantErr == "" {
				require.NoError(t, err)
				return
			}

			require.ErrorContains(t, err, row.wantErr)
		})
	}

	// A live deletion on such a chain changes nothing.
	f := issue609Fixture(t, map[string]string{"disk": "snap2", "snap2": "snap1", "snap1": "snap0"})
	inst := &issue735Instance{issue153Instance: &issue153Instance{name: "i735d"}, nodes: 3}
	err := f.b.qcow2DeleteSnapshot(issue609Volume(f, ""), issue609Volume(f, "snap0"), api.ProjectDefaultName, inst, "", nil)
	require.ErrorContains(t, err, "as when a snapshot creation was interrupted before the instance switched to its new layer")
	require.Empty(t, f.d.readTrace(t))
}
