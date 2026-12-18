//go:build linux && cgo && !agent

package network

import (
	"context"
	"database/sql"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/bgp"
	"github.com/lxc/incus/v7/internal/server/db"
	dbCluster "github.com/lxc/incus/v7/internal/server/db/cluster"
	"github.com/lxc/incus/v7/internal/server/network/acl"
	networkOVN "github.com/lxc/incus/v7/internal/server/network/ovn"
	"github.com/lxc/incus/v7/internal/server/state"
	"github.com/lxc/incus/v7/internal/server/sys"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/logger"
)

// TestOVNPeerDeleteACLUsage checks that a peering can't be deleted while an ACL selects it, by source or destination and from either side.
func TestOVNPeerDeleteACLUsage(t *testing.T) {
	internalRule := api.NetworkACLRule{Action: "allow", Source: "@internal", Protocol: "tcp", DestinationPort: "22", State: "enabled"}
	sourceRule := api.NetworkACLRule{Action: "allow", Source: "@net1/to-2", State: "enabled"}
	destinationRule := api.NetworkACLRule{Action: "allow", Destination: "@net1/to-2", State: "enabled"}

	tests := []struct {
		name          string
		ingress       []api.NetworkACLRule
		egress        []api.NetworkACLRule
		deleteProject string
		deleteNetwork string
		deletePeer    string
		expectedErr   string
	}{
		{
			name:          "own-egress-destination",
			ingress:       []api.NetworkACLRule{internalRule},
			egress:        []api.NetworkACLRule{destinationRule},
			deleteProject: "p2",
			deleteNetwork: "net1",
			deletePeer:    "to-2",
			expectedErr:   `Cannot delete a peer that is in use by network ACL "acl1" in project "p2"`,
		},
		{
			name:          "mutual-ingress-source",
			ingress:       []api.NetworkACLRule{sourceRule, internalRule},
			deleteProject: api.ProjectDefaultName,
			deleteNetwork: "net2",
			deletePeer:    "to-1",
			expectedErr:   `Cannot delete a peer that is in use: mutual peer "to-2" of network "net1" in project "p2" is used by network ACL "acl1"`,
		},
		{
			name:          "mutual-egress-destination",
			ingress:       []api.NetworkACLRule{internalRule},
			egress:        []api.NetworkACLRule{destinationRule},
			deleteProject: api.ProjectDefaultName,
			deleteNetwork: "net2",
			deletePeer:    "to-1",
			expectedErr:   `Cannot delete a peer that is in use: mutual peer "to-2" of network "net1" in project "p2" is used by network ACL "acl1"`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Keep any network state out of the real INCUS_DIR, as the other OVN network tests do.
			t.Setenv("INCUS_DIR", t.TempDir())

			c, cleanup := db.NewTestCluster(t)
			t.Cleanup(cleanup)

			ctx := context.Background()

			// net1 and the ACL live in another project than net2, so each side's ACLs are looked up in their own project.
			ids := map[string]int64{}
			var aclID int64
			err := c.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
				projectID, err := dbCluster.CreateProject(ctx, tx.Tx(), dbCluster.Project{Name: "p2"})
				if err != nil {
					return err
				}

				err = dbCluster.CreateProjectConfig(ctx, tx.Tx(), projectID, map[string]string{"features.networks": "true"})
				if err != nil {
					return err
				}

				for _, network := range []struct {
					project string
					name    string
					subnet  string
					hwaddr  string
					acls    string
				}{
					{"p2", "net1", "10.222.1.1/24", "00:16:3e:22:20:01", "acl1"},
					{api.ProjectDefaultName, "net2", "10.222.2.1/24", "00:16:3e:22:20:02", ""},
				} {
					config := map[string]string{"ipv4.address": network.subnet, "ipv6.address": "none", "bridge.mtu": "1442", "bridge.hwaddr": network.hwaddr, "network": "none"}
					if network.acls != "" {
						config["security.acls"] = network.acls
					}

					id, err := tx.CreateNetwork(ctx, network.project, network.name, "", db.NetworkTypeOVN, config)
					if err != nil {
						return err
					}

					ids[network.name] = id
				}

				for _, link := range [][3]string{{"net1", "to-2", "net2"}, {"net2", "to-1", "net1"}} {
					_, err := dbCluster.CreateNetworkPeer(ctx, tx.Tx(), dbCluster.NetworkPeer{NetworkID: ids[link[0]], Name: link[1], Type: dbCluster.NetworkPeerTypeLocal, TargetNetworkID: sql.NullInt64{Int64: ids[link[2]], Valid: true}})
					if err != nil {
						return err
					}
				}

				aclID, err = dbCluster.CreateNetworkACL(ctx, tx.Tx(), dbCluster.NetworkACL{Project: "p2", Name: "acl1", Ingress: tt.ingress, Egress: tt.egress})
				if err != nil {
					return err
				}

				// The same selector in the default project names a net1 of that project, so it must not block.
				_, err = dbCluster.CreateNetworkACL(ctx, tx.Tx(), dbCluster.NetworkACL{Project: api.ProjectDefaultName, Name: "acl-decoy", Ingress: []api.NetworkACLRule{sourceRule}})

				return err
			})
			require.NoError(t, err)
			require.Equal(t, map[string]int64{"net1": 1, "net2": 2}, ids)

			nb, endpoint := newOVNTestNB(t)
			s := &state.State{DB: &db.DB{Cluster: c}, OS: &sys.OS{}, BGP: bgp.NewServer(), OVN: func() (*networkOVN.NB, *networkOVN.SB, error) { return nb, nil, nil }}

			load := func(project string, name string) *ovn {
				loadedNet, err := LoadByName(s, project, name)
				require.NoError(t, err)

				ovnNet, ok := loadedNet.(*ovn)
				require.True(t, ok)

				return ovnNet
			}

			err = load("p2", "net1").setup(false)
			require.NoError(t, err)

			err = load(api.ProjectDefaultName, "net2").setup(false)
			require.NoError(t, err)

			err = load("p2", "net1").localPeerCreate(api.NetworkPeersPost{Name: "to-2", TargetProject: api.ProjectDefaultName, TargetNetwork: "net2"})
			require.NoError(t, err)

			compile := func() error {
				usage := map[string]acl.NetworkACLUsage{}
				err := acl.NetworkUsage(s, "p2", []string{"acl1"}, usage)
				if err != nil {
					return err
				}

				_, err = acl.OVNEnsureACLs(s, logger.AddContext(logger.Ctx{}), nb, "p2", map[string]int64{"acl1": aclID}, usage, []string{"acl1"}, true)

				return err
			}

			// targets returns the target network ID of both peers, 0 once deactivated.
			targets := func() map[string]int64 {
				result := map[string]int64{}
				err := c.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
					for _, peer := range [][2]string{{"net1", "to-2"}, {"net2", "to-1"}} {
						dbPeer, err := dbCluster.GetNetworkPeer(ctx, tx.Tx(), ids[peer[0]], peer[1])
						if err != nil {
							return err
						}

						result[peer[0]+"/"+peer[1]] = dbPeer.TargetNetworkID.Int64
					}

					return nil
				})
				require.NoError(t, err)

				return result
			}

			peerRoutes := func() [][]string {
				return [][]string{ovnTestPeerRoutesList(t, endpoint, "incus-net1-lr"), ovnTestPeerRoutesList(t, endpoint, "incus-net2-lr")}
			}

			linkedRoutes := [][]string{{"10.222.2.0/24 10.222.2.1 incus-net1-lr-lrp-peer-net2"}, {"10.222.1.0/24 10.222.1.1 incus-net2-lr-lrp-peer-net1"}}

			err = compile()
			require.NoError(t, err)

			// The ACL selects the peering, so the delete is refused before it changes anything.
			err = load(tt.deleteProject, tt.deleteNetwork).PeerDelete(tt.deletePeer)
			require.EqualError(t, err, tt.expectedErr)

			require.Equal(t, map[string]int64{"net1/to-2": ids["net2"], "net2/to-1": ids["net1"]}, targets())
			require.Equal(t, linkedRoutes, peerRoutes())

			usedBy, err := load("p2", "net1").PeerUsedBy("to-2")
			require.NoError(t, err)
			require.Equal(t, []string{"/1.0/network-acls/acl1?project=p2"}, usedBy)

			usedBy, err = load(api.ProjectDefaultName, "net2").PeerUsedBy("to-1")
			require.NoError(t, err)
			require.Empty(t, usedBy)

			err = compile()
			require.NoError(t, err)

			// Once the ACL no longer selects the peering, both sides can be deleted.
			err = c.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
				return dbCluster.UpdateNetworkACL(ctx, tx.Tx(), "p2", "acl1", dbCluster.NetworkACL{Project: "p2", Name: "acl1", Ingress: []api.NetworkACLRule{internalRule}})
			})
			require.NoError(t, err)

			usedBy, err = load("p2", "net1").PeerUsedBy("to-2")
			require.NoError(t, err)
			require.Empty(t, usedBy)

			err = load(tt.deleteProject, tt.deleteNetwork).PeerDelete(tt.deletePeer)
			require.NoError(t, err)
			require.Equal(t, [][]string{{}, {}}, peerRoutes())

			// The delete deactivated the other side, which can then be deleted too.
			survivorProject, survivorNetwork, survivorPeer := "p2", "net1", "to-2"
			if tt.deleteNetwork == "net1" {
				survivorProject, survivorNetwork, survivorPeer = api.ProjectDefaultName, "net2", "to-1"
			}

			var survivorTarget sql.NullInt64
			err = c.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
				dbPeer, err := dbCluster.GetNetworkPeer(ctx, tx.Tx(), ids[survivorNetwork], survivorPeer)
				if err != nil {
					return err
				}

				survivorTarget = dbPeer.TargetNetworkID

				return nil
			})
			require.NoError(t, err)
			require.False(t, survivorTarget.Valid)

			err = load(survivorProject, survivorNetwork).PeerDelete(survivorPeer)
			require.NoError(t, err)
		})
	}
}
