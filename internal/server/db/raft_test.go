//go:build linux && cgo && !agent

package db_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/internal/server/db/query"
	"github.com/lxc/incus/v7/internal/server/response"
)

// Fetch all raft nodes.
func TestRaftNodes(t *testing.T) {
	tx, cleanup := db.NewTestNodeTx(t)
	defer cleanup()

	id1, err := tx.CreateRaftNode("1.2.3.4:666", "test")
	require.NoError(t, err)

	id2, err := tx.CreateRaftNode("5.6.7.8:666", "test")
	require.NoError(t, err)

	nodes, err := tx.GetRaftNodes(context.Background())
	require.NoError(t, err)

	assert.Equal(t, uint64(id1), nodes[0].ID)
	assert.Equal(t, uint64(id2), nodes[1].ID)
	assert.Equal(t, "1.2.3.4:666", nodes[0].Address)
	assert.Equal(t, "5.6.7.8:666", nodes[1].Address)
}

// Fetch the addresses of all raft nodes.
func TestGetRaftNodeAddresses(t *testing.T) {
	tx, cleanup := db.NewTestNodeTx(t)
	defer cleanup()

	_, err := tx.CreateRaftNode("1.2.3.4:666", "test")
	require.NoError(t, err)

	_, err = tx.CreateRaftNode("5.6.7.8:666", "test")
	require.NoError(t, err)

	addresses, err := tx.GetRaftNodeAddresses(context.Background())
	require.NoError(t, err)

	assert.Equal(t, []string{"1.2.3.4:666", "5.6.7.8:666"}, addresses)
}

// Fetch the address of the raft node with the given ID.
func TestGetRaftNodeAddress(t *testing.T) {
	tx, cleanup := db.NewTestNodeTx(t)
	defer cleanup()

	_, err := tx.CreateRaftNode("1.2.3.4:666", "test")
	require.NoError(t, err)

	id, err := tx.CreateRaftNode("5.6.7.8:666", "test")
	require.NoError(t, err)

	address, err := tx.GetRaftNodeAddress(context.Background(), id)
	require.NoError(t, err)
	assert.Equal(t, "5.6.7.8:666", address)
}

// Add the first raft node.
func TestCreateFirstRaftNode(t *testing.T) {
	tx, cleanup := db.NewTestNodeTx(t)
	defer cleanup()

	err := tx.CreateFirstRaftNode("1.2.3.4:666", "test")
	assert.NoError(t, err)

	err = tx.RemoveRaftNode(1)
	assert.NoError(t, err)

	err = tx.CreateFirstRaftNode("5.6.7.8:666", "test")
	assert.NoError(t, err)

	address, err := tx.GetRaftNodeAddress(context.Background(), 1)
	require.NoError(t, err)
	assert.Equal(t, "5.6.7.8:666", address)
}

// Add a new raft node.
func TestCreateRaftNode(t *testing.T) {
	tx, cleanup := db.NewTestNodeTx(t)
	defer cleanup()

	id, err := tx.CreateRaftNode("1.2.3.4:666", "test")
	assert.Equal(t, int64(1), id)
	assert.NoError(t, err)
}

// Delete an existing raft node.
func TestRemoveRaftNode(t *testing.T) {
	tx, cleanup := db.NewTestNodeTx(t)
	defer cleanup()

	id, err := tx.CreateRaftNode("1.2.3.4:666", "test")
	require.NoError(t, err)

	err = tx.RemoveRaftNode(id)
	assert.NoError(t, err)
}

// Delete a non-existing raft node returns an error.
func TestRemoveRaftNode_NonExisting(t *testing.T) {
	tx, cleanup := db.NewTestNodeTx(t)
	defer cleanup()

	err := tx.RemoveRaftNode(1)
	assert.True(t, response.IsNotFoundError(err))
}

// TestReplaceRaftNodesWrites checks that only membership changes write to the node database.
func TestReplaceRaftNodesWrites(t *testing.T) {
	first := db.RaftNode{ID: 1, Address: "10.0.0.1:8443", Role: db.RaftVoter, Name: "one"}
	second := db.RaftNode{ID: 2, Address: "10.0.0.2:8443", Role: db.RaftStandBy, Name: "two"}
	third := db.RaftNode{ID: 3, Address: "10.0.0.3:8443", Role: db.RaftSpare, Name: "three"}
	seed := []db.RaftNode{first, second}

	promoted := second
	promoted.Role = db.RaftVoter
	renamed := second
	renamed.Name = "other"
	moved := second
	moved.Address = "10.0.0.9:8443"
	renumbered := second
	renumbered.ID = 5

	tests := []struct {
		name  string
		next  []db.RaftNode
		write bool
	}{
		{"identical", seed, false},
		{"reordered", []db.RaftNode{second, first}, false},
		{"role", []db.RaftNode{first, promoted}, true},
		{"name", []db.RaftNode{first, renamed}, true},
		{"address", []db.RaftNode{first, moved}, true},
		{"id", []db.RaftNode{first, renumbered}, true},
		{"added", []db.RaftNode{first, second, third}, true},
		{"removed", []db.RaftNode{first}, true},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			ctx := context.Background()
			tx, cleanup := db.NewTestNodeTx(t)
			defer cleanup()

			totalChanges := func() int {
				t.Helper()
				values, err := query.SelectIntegers(ctx, tx.Tx, "SELECT total_changes()")
				require.NoError(t, err)
				require.Len(t, values, 1)
				return values[0]
			}

			require.NoError(t, tx.ReplaceRaftNodes(seed))
			before := totalChanges()
			require.NoError(t, tx.ReplaceRaftNodes(test.next))
			delta := totalChanges() - before

			want := seed
			if test.write {
				assert.Positive(t, delta)
				want = test.next
			} else {
				assert.Zero(t, delta)
			}

			nodes, err := tx.GetRaftNodes(ctx)
			require.NoError(t, err)
			assert.Equal(t, want, nodes)
		})
	}
}

// Replace all existing raft nodes.
func TestReplaceRaftNodes(t *testing.T) {
	tx, cleanup := db.NewTestNodeTx(t)
	defer cleanup()

	_, err := tx.CreateRaftNode("1.2.3.4:666", "test")
	require.NoError(t, err)

	nodes := []db.RaftNode{
		{ID: 2, Address: "2.2.2.2:666"},
		{ID: 3, Address: "3.3.3.3:666"},
	}

	err = tx.ReplaceRaftNodes(nodes)
	assert.NoError(t, err)

	newNodes, err := tx.GetRaftNodes(context.Background())
	require.NoError(t, err)

	assert.Equal(t, nodes, newNodes)
}
