//go:build linux && cgo && !agent

package addressset

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/db"
	dbCluster "github.com/lxc/incus/v7/internal/server/db/cluster"
	"github.com/lxc/incus/v7/internal/server/state"
	"github.com/lxc/incus/v7/shared/api"
)

// newTestState returns a state backed only by a test cluster database.
func newTestState(t *testing.T) *state.State {
	t.Helper()

	c, cleanup := db.NewTestCluster(t)
	t.Cleanup(cleanup)
	return &state.State{DB: &db.DB{Cluster: c}}
}

// An ACL deleted or renamed during the scan must not fail it; the listed ACLs are reported.
func TestAddressSetUsedByACLSnapshot(t *testing.T) {
	tests := []struct {
		name   string
		rename bool
	}{
		{name: "delete"},
		{name: "rename", rename: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := newTestState(t)
			var aID, bID int64

			err := s.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
				_, err := dbCluster.CreateNetworkAddressSet(ctx, tx.Tx(), dbCluster.NetworkAddressSet{
					Project:   api.ProjectDefaultName,
					Name:      "set1",
					Addresses: []string{"192.0.2.1"},
				})
				if err != nil {
					return err
				}

				aID, err = dbCluster.CreateNetworkACL(ctx, tx.Tx(), dbCluster.NetworkACL{
					Project: api.ProjectDefaultName,
					Name:    "acl-first",
					Ingress: []api.NetworkACLRule{
						{Action: "allow", Source: "$set1", State: "enabled"},
					},
				})
				if err != nil {
					return err
				}

				bID, err = dbCluster.CreateNetworkACL(ctx, tx.Tx(), dbCluster.NetworkACL{
					Project: api.ProjectDefaultName,
					Name:    "acl-other",
					Egress: []api.NetworkACLRule{
						{Action: "allow", Destination: "$set1", State: "enabled"},
					},
				})
				return err
			})
			require.NoError(t, err)
			require.Less(t, aID, bID)

			var names []string
			cb := func(aclName string) error {
				names = append(names, aclName)
				if aclName != "acl-first" {
					return nil
				}

				return s.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
					if tt.rename {
						return dbCluster.RenameNetworkACL(ctx, tx.Tx(), api.ProjectDefaultName, "acl-other", "acl-renamed")
					}

					return dbCluster.DeleteNetworkACL(ctx, tx.Tx(), int(bID))
				})
			}

			err = AddressSetUsedBy(s, api.ProjectDefaultName, cb, "set1")
			require.NoError(t, err)
			require.Equal(t, []string{"acl-first", "acl-other"}, names)
		})
	}
}

// A failed ACL scan keeps its cause.
func TestGetAddressSetsForACLsPreservesCause(t *testing.T) {
	s := newTestState(t)

	err := s.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		_, err := dbCluster.CreateNetworkAddressSet(ctx, tx.Tx(), dbCluster.NetworkAddressSet{
			Project:   api.ProjectDefaultName,
			Name:      "set1",
			Addresses: []string{"192.0.2.1"},
		})
		if err != nil {
			return err
		}

		aclID, err := dbCluster.CreateNetworkACL(ctx, tx.Tx(), dbCluster.NetworkACL{
			Project: api.ProjectDefaultName,
			Name:    "acl-requested",
			Ingress: []api.NetworkACLRule{
				{Action: "allow", Source: "$set1", State: "enabled"},
			},
		})
		if err != nil {
			return err
		}

		_, err = tx.Tx().ExecContext(ctx, "UPDATE networks_acls SET ingress = ? WHERE id = ?", "[", aclID)
		return err
	})
	require.NoError(t, err)

	sets, err := GetAddressSetsForACLs(s, api.ProjectDefaultName, []string{"acl-requested"})
	require.Nil(t, sets)

	var syntaxErr *json.SyntaxError
	require.ErrorAs(t, err, &syntaxErr)
}
