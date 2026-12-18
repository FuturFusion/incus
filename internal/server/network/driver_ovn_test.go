//go:build linux && cgo && !agent

package network

import (
	"context"
	"errors"
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/db"
	networkOVN "github.com/lxc/incus/v7/internal/server/network/ovn"
	"github.com/lxc/incus/v7/internal/server/state"
	"github.com/lxc/incus/v7/internal/server/sys"
	"github.com/lxc/incus/v7/shared/api"
)

// ovnChildFixture holds a test cluster database with a parent OVN network and two children.
type ovnChildFixture struct {
	cluster  *db.Cluster
	state    *state.State
	parent   *ovn
	child1ID int64
	child2ID int64
}

// newOVNChildFixture creates OVN networks parent and other-parent (no parent) and child1 and child2 (parent=parent).
func newOVNChildFixture(t *testing.T) *ovnChildFixture {
	t.Helper()

	c, cleanup := db.NewTestCluster(t)
	t.Cleanup(cleanup)

	ids := map[string]int64{}
	err := c.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		networks := []struct {
			name   string
			config map[string]string
		}{
			{name: "parent", config: map[string]string{"network": "none"}},
			{name: "other-parent", config: map[string]string{"network": "none"}},
			{name: "child1", config: map[string]string{"parent": "parent"}},
			{name: "child2", config: map[string]string{"parent": "parent"}},
		}

		for _, network := range networks {
			id, err := tx.CreateNetwork(ctx, api.ProjectDefaultName, network.name, "", db.NetworkTypeOVN, network.config)
			if err != nil {
				return err
			}

			ids[network.name] = id
		}

		return nil
	})
	require.NoError(t, err)

	s := &state.State{
		DB:  &db.DB{Cluster: c},
		OS:  &sys.OS{},
		OVN: func() (*networkOVN.NB, *networkOVN.SB, error) { return nil, nil, nil },
	}

	parentNet, err := LoadByName(s, api.ProjectDefaultName, "parent")
	require.NoError(t, err)

	parent, ok := parentNet.(*ovn)
	require.True(t, ok)
	require.Equal(t, ids["parent"], parent.ID())
	require.Zero(t, parent.parentID)

	return &ovnChildFixture{cluster: c, state: s, parent: parent, child1ID: ids["child1"], child2ID: ids["child2"]}
}

// requireOVNChildren checks a successful scan against the expected ID to name map.
func requireOVNChildren(t *testing.T, f *ovnChildFixture, children []*ovn, scanErr error, expected map[int64]string) {
	t.Helper()

	require.NoError(t, scanErr)

	got := map[int64]string{}
	for _, child := range children {
		_, duplicate := got[child.ID()]
		require.False(t, duplicate, "Child network %d returned twice", child.ID())

		got[child.ID()] = child.Name()
	}

	require.Equal(t, expected, got)

	for _, child := range children {
		require.Equal(t, api.ProjectDefaultName, child.Project())
		require.Equal(t, "ovn", child.Type())
		require.Equal(t, "parent", child.Config()["parent"])
		require.Equal(t, f.parent.ID(), child.parentID)
	}
}

// TestOVNChildNetworks checks childNetworks against children changed between its list and its reloads.
func TestOVNChildNetworks(t *testing.T) {
	t.Run("quiet", func(t *testing.T) {
		f := newOVNChildFixture(t)

		children, err := f.parent.childNetworks()
		requireOVNChildren(t, f, children, err, map[int64]string{f.child1ID: "child1", f.child2ID: "child2"})
	})

	tests := []struct {
		name     string
		change   func(ctx context.Context, tx *db.ClusterTx, f *ovnChildFixture) error
		expected func(f *ovnChildFixture) map[int64]string
	}{
		{
			name: "delete",
			change: func(ctx context.Context, tx *db.ClusterTx, f *ovnChildFixture) error {
				return tx.DeleteNetwork(ctx, api.ProjectDefaultName, "child2")
			},
			expected: func(f *ovnChildFixture) map[int64]string {
				return map[int64]string{f.child1ID: "child1"}
			},
		},
		{
			name: "rename",
			change: func(ctx context.Context, tx *db.ClusterTx, f *ovnChildFixture) error {
				return tx.RenameNetwork(ctx, api.ProjectDefaultName, "child2", "child2-renamed")
			},
			expected: func(f *ovnChildFixture) map[int64]string {
				return map[int64]string{f.child1ID: "child1", f.child2ID: "child2-renamed"}
			},
		},
		{
			name: "reparent-away",
			change: func(ctx context.Context, tx *db.ClusterTx, f *ovnChildFixture) error {
				return tx.UpdateNetwork(ctx, api.ProjectDefaultName, "child2", "", map[string]string{"parent": "other-parent"})
			},
			expected: func(f *ovnChildFixture) map[int64]string {
				return map[int64]string{f.child1ID: "child1"}
			},
		},
		{
			name: "delete-and-recreate",
			change: func(ctx context.Context, tx *db.ClusterTx, f *ovnChildFixture) error {
				err := tx.DeleteNetwork(ctx, api.ProjectDefaultName, "child2")
				if err != nil {
					return err
				}

				id, err := tx.CreateNetwork(ctx, api.ProjectDefaultName, "child2", "", db.NetworkTypeOVN, map[string]string{"parent": "parent"})
				if err != nil {
					return err
				}

				if id == f.child2ID {
					return errors.New("Recreated network reused the deleted network's ID")
				}

				return nil
			},
			expected: func(f *ovnChildFixture) map[int64]string {
				return map[int64]string{f.child1ID: "child1"}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newOVNChildFixture(t)

			var children []*ovn
			var scanErr error
			scan := func() {
				children, scanErr = f.parent.childNetworks()
			}

			change := func(ctx context.Context, tx *db.ClusterTx) error {
				return tt.change(ctx, tx, f)
			}

			changeBetweenTransactions(t, f.cluster, scan, change)
			requireOVNChildren(t, f, children, scanErr, tt.expected(f))
		})
	}

	t.Run("init-error", func(t *testing.T) {
		f := newOVNChildFixture(t)
		f.state.OVN = func() (*networkOVN.NB, *networkOVN.SB, error) {
			return nil, nil, api.StatusErrorf(http.StatusNotFound, "init failure")
		}

		children, err := f.parent.childNetworks()
		require.Nil(t, children)
		require.Error(t, err)
		require.True(t, api.StatusErrorCheck(err, http.StatusNotFound))
		require.ErrorContains(t, err, "Failed loading child network")
		require.ErrorContains(t, err, "init failure")
	})
}
