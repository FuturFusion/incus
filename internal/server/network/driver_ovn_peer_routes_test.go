//go:build linux && cgo && !agent

package network

import (
	"context"
	"database/sql"
	"fmt"
	"slices"
	"testing"
	"time"

	ovsClient "github.com/ovn-kubernetes/libovsdb/client"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/bgp"
	"github.com/lxc/incus/v7/internal/server/cluster/request"
	"github.com/lxc/incus/v7/internal/server/db"
	dbCluster "github.com/lxc/incus/v7/internal/server/db/cluster"
	networkOVN "github.com/lxc/incus/v7/internal/server/network/ovn"
	ovnNB "github.com/lxc/incus/v7/internal/server/network/ovn/schema/ovn-nb"
	"github.com/lxc/incus/v7/internal/server/state"
	"github.com/lxc/incus/v7/internal/server/sys"
	"github.com/lxc/incus/v7/shared/api"
)

// ovnTestPeerRoutesList returns the static routes of a logical router as sorted "<prefix> <nexthop> <output port>" strings.
func ovnTestPeerRoutesList(t *testing.T, endpoint string, routerName networkOVN.OVNRouter) []string {
	t.Helper()

	clientModel, err := ovnNB.FullDatabaseModel()
	require.NoError(t, err)

	reader, err := ovsClient.NewOVSDBClient(clientModel, ovsClient.WithEndpoint(endpoint))
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	err = reader.Connect(ctx)
	require.NoError(t, err)

	defer reader.Close()

	_, err = reader.MonitorAll(ctx)
	require.NoError(t, err)

	routers := []ovnNB.LogicalRouter{}
	err = reader.List(ctx, &routers)
	require.NoError(t, err)

	routes := []ovnNB.LogicalRouterStaticRoute{}
	err = reader.List(ctx, &routes)
	require.NoError(t, err)

	routeStrings := make(map[string]string, len(routes))
	for _, route := range routes {
		outputPort := ""
		if route.OutputPort != nil {
			outputPort = *route.OutputPort
		}

		routeStrings[route.UUID] = fmt.Sprintf("%s %s %s", route.IPPrefix, route.Nexthop, outputPort)
	}

	routerIndex := slices.IndexFunc(routers, func(router ovnNB.LogicalRouter) bool { return router.Name == string(routerName) })
	require.NotEqual(t, -1, routerIndex, "Router %q not found", routerName)

	result := []string{}
	for _, routeUUID := range routers[routerIndex].StaticRoutes {
		route, ok := routeStrings[routeUUID]
		require.True(t, ok, "Router %q references missing static route %q", routerName, routeUUID)

		result = append(result, route)
	}

	slices.Sort(result)

	return result
}

// TestOVNChildCreatePeerRoutes checks that the peer routers route to a new child network and filter its addresses, in the standalone and the cluster create order.
func TestOVNChildCreatePeerRoutes(t *testing.T) {
	expectedRoutes := map[string][]string{
		"incus-net1-lr": {
			"10.221.2.0/24 10.221.2.1 incus-net1-lr-lrp-peer-net2",
			"10.221.21.0/24 10.221.2.1 incus-net1-lr-lrp-peer-net2",
			"10.221.23.0/24 10.221.2.1 incus-net1-lr-lrp-peer-net2",
			"10.221.3.0/24 10.221.3.1 incus-net1-lr-lrp-peer-net3",
		},
		"incus-net2-lr": {
			"10.221.1.0/24 10.221.1.1 incus-net2-lr-lrp-peer-net1",
			"10.221.3.0/24 10.221.3.1 incus-net2-lr-lrp-peer-net3",
		},
		"incus-net3-lr": {
			"10.221.1.0/24 10.221.1.1 incus-net3-lr-lrp-peer-net1",
			"10.221.2.0/24 10.221.2.1 incus-net3-lr-lrp-peer-net2",
			"10.221.21.0/24 10.221.2.1 incus-net3-lr-lrp-peer-net2",
			"10.221.23.0/24 10.221.2.1 incus-net3-lr-lrp-peer-net2",
		},
	}

	expectedPolicies := map[string][]string{
		"incus-net1-lr": {
			`500 drop (inport == "incus-net1-lr-lrp-ext" && ip4 && ip4.src == $incus_net1_routes_ip4)`,
			`500 drop (inport == "incus-net1-lr-lrp-ext" && ip6 && ip6.src == $incus_net1_routes_ip6)`,
			`500 drop (inport == "incus-net1-lr-lrp-ext" && ip4 && ip4.src == $incus_net2_routes_ip4) // incus-net1-lr-lrp-peer-net2`,
			`500 drop (inport == "incus-net1-lr-lrp-ext" && ip6 && ip6.src == $incus_net2_routes_ip6) // incus-net1-lr-lrp-peer-net2`,
			`500 drop (inport == "incus-net1-lr-lrp-ext" && ip4 && ip4.src == $incus_net4_routes_ip4) // incus-net1-lr-lrp-peer-net2`,
			`500 drop (inport == "incus-net1-lr-lrp-ext" && ip6 && ip6.src == $incus_net4_routes_ip6) // incus-net1-lr-lrp-peer-net2`,
			`500 drop (inport == "incus-net1-lr-lrp-ext" && ip4 && ip4.src == $incus_net6_routes_ip4) // incus-net1-lr-lrp-peer-net2`,
			`500 drop (inport == "incus-net1-lr-lrp-ext" && ip6 && ip6.src == $incus_net6_routes_ip6) // incus-net1-lr-lrp-peer-net2`,
			`500 drop (inport == "incus-net1-lr-lrp-ext" && ip4 && ip4.src == $incus_net3_routes_ip4) // incus-net1-lr-lrp-peer-net3`,
			`500 drop (inport == "incus-net1-lr-lrp-ext" && ip6 && ip6.src == $incus_net3_routes_ip6) // incus-net1-lr-lrp-peer-net3`,
			`500 drop (inport == "incus-net1-lr-lrp-int")`,
			`600 allow (inport == "incus-net1-lr-lrp-int" && ip4 && ip4.src == $incus_net1_routes_ip4)`,
			`600 allow (inport == "incus-net1-lr-lrp-int" && ip6 && ip6.src == $incus_net1_routes_ip6)`,
		},
		"incus-net2-lr": {
			`500 drop (inport == "incus-net2-lr-lrp-ext" && ip4 && ip4.src == $incus_net2_routes_ip4)`,
			`500 drop (inport == "incus-net2-lr-lrp-ext" && ip6 && ip6.src == $incus_net2_routes_ip6)`,
			`500 drop (inport == "incus-net2-lr-lrp-ext" && ip4 && ip4.src == $incus_net4_routes_ip4)`,
			`500 drop (inport == "incus-net2-lr-lrp-ext" && ip6 && ip6.src == $incus_net4_routes_ip6)`,
			`500 drop (inport == "incus-net2-lr-lrp-ext" && ip4 && ip4.src == $incus_net6_routes_ip4)`,
			`500 drop (inport == "incus-net2-lr-lrp-ext" && ip6 && ip6.src == $incus_net6_routes_ip6)`,
			`500 drop (inport == "incus-net2-lr-lrp-ext" && ip4 && ip4.src == $incus_net1_routes_ip4) // incus-net2-lr-lrp-peer-net1`,
			`500 drop (inport == "incus-net2-lr-lrp-ext" && ip6 && ip6.src == $incus_net1_routes_ip6) // incus-net2-lr-lrp-peer-net1`,
			`500 drop (inport == "incus-net2-lr-lrp-ext" && ip4 && ip4.src == $incus_net3_routes_ip4) // incus-net2-lr-lrp-peer-net3`,
			`500 drop (inport == "incus-net2-lr-lrp-ext" && ip6 && ip6.src == $incus_net3_routes_ip6) // incus-net2-lr-lrp-peer-net3`,
			`500 drop (inport == "incus-net2-lr-lrp-int")`,
			`600 allow (inport == "incus-net2-lr-lrp-int" && ip4 && ip4.src == $incus_net2_routes_ip4)`,
			`600 allow (inport == "incus-net2-lr-lrp-int" && ip6 && ip6.src == $incus_net2_routes_ip6)`,
			`500 drop (inport == "incus-net2-lr-lrp-int-net4")`,
			`600 allow (inport == "incus-net2-lr-lrp-int-net4" && ip4 && ip4.src == $incus_net4_routes_ip4)`,
			`600 allow (inport == "incus-net2-lr-lrp-int-net4" && ip6 && ip6.src == $incus_net4_routes_ip6)`,
			`500 drop (inport == "incus-net2-lr-lrp-int-net6")`,
			`600 allow (inport == "incus-net2-lr-lrp-int-net6" && ip4 && ip4.src == $incus_net6_routes_ip4)`,
			`600 allow (inport == "incus-net2-lr-lrp-int-net6" && ip6 && ip6.src == $incus_net6_routes_ip6)`,
		},
		"incus-net3-lr": {
			`500 drop (inport == "incus-net3-lr-lrp-ext" && ip4 && ip4.src == $incus_net3_routes_ip4)`,
			`500 drop (inport == "incus-net3-lr-lrp-ext" && ip6 && ip6.src == $incus_net3_routes_ip6)`,
			`500 drop (inport == "incus-net3-lr-lrp-ext" && ip4 && ip4.src == $incus_net1_routes_ip4) // incus-net3-lr-lrp-peer-net1`,
			`500 drop (inport == "incus-net3-lr-lrp-ext" && ip6 && ip6.src == $incus_net1_routes_ip6) // incus-net3-lr-lrp-peer-net1`,
			`500 drop (inport == "incus-net3-lr-lrp-ext" && ip4 && ip4.src == $incus_net2_routes_ip4) // incus-net3-lr-lrp-peer-net2`,
			`500 drop (inport == "incus-net3-lr-lrp-ext" && ip6 && ip6.src == $incus_net2_routes_ip6) // incus-net3-lr-lrp-peer-net2`,
			`500 drop (inport == "incus-net3-lr-lrp-ext" && ip4 && ip4.src == $incus_net4_routes_ip4) // incus-net3-lr-lrp-peer-net2`,
			`500 drop (inport == "incus-net3-lr-lrp-ext" && ip6 && ip6.src == $incus_net4_routes_ip6) // incus-net3-lr-lrp-peer-net2`,
			`500 drop (inport == "incus-net3-lr-lrp-ext" && ip4 && ip4.src == $incus_net6_routes_ip4) // incus-net3-lr-lrp-peer-net2`,
			`500 drop (inport == "incus-net3-lr-lrp-ext" && ip6 && ip6.src == $incus_net6_routes_ip6) // incus-net3-lr-lrp-peer-net2`,
			`500 drop (inport == "incus-net3-lr-lrp-int")`,
			`600 allow (inport == "incus-net3-lr-lrp-int" && ip4 && ip4.src == $incus_net3_routes_ip4)`,
			`600 allow (inport == "incus-net3-lr-lrp-int" && ip6 && ip6.src == $incus_net3_routes_ip6)`,
		},
	}

	for _, clustered := range []bool{false, true} {
		name := "standalone"
		if clustered {
			name = "cluster"
		}

		t.Run(name, func(t *testing.T) {
			t.Setenv("INCUS_DIR", t.TempDir())

			c, cleanup := db.NewTestCluster(t)
			t.Cleanup(cleanup)

			ctx := context.Background()
			config := func(subnet string, hwaddr string, key string, value string) map[string]string {
				return map[string]string{"ipv4.address": subnet, "ipv6.address": "none", "bridge.mtu": "1442", "bridge.hwaddr": hwaddr, key: value}
			}

			// Three peered owners; the expected lists above use their IDs 1-3 and the children's IDs 4-6.
			ids := map[string]int64{}
			err := c.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
				for _, owner := range []struct {
					name   string
					subnet string
					hwaddr string
				}{
					{"netA", "10.221.1.1/24", "00:16:3e:22:10:01"},
					{"netB", "10.221.2.1/24", "00:16:3e:22:10:02"},
					{"netC", "10.221.3.1/24", "00:16:3e:22:10:03"},
				} {
					id, err := tx.CreateNetwork(ctx, api.ProjectDefaultName, owner.name, "", db.NetworkTypeOVN, config(owner.subnet, owner.hwaddr, "network", "none"))
					if err != nil {
						return err
					}

					ids[owner.name] = id
				}

				for _, link := range [][3]string{{"netA", "to-b", "netB"}, {"netB", "to-a", "netA"}, {"netA", "to-c", "netC"}, {"netC", "to-a", "netA"}, {"netB", "to-c", "netC"}, {"netC", "to-b", "netB"}} {
					_, err := dbCluster.CreateNetworkPeer(ctx, tx.Tx(), dbCluster.NetworkPeer{NetworkID: ids[link[0]], Name: link[1], Type: dbCluster.NetworkPeerTypeLocal, TargetNetworkID: sql.NullInt64{Int64: ids[link[2]], Valid: true}})
					if err != nil {
						return err
					}
				}

				return nil
			})
			require.NoError(t, err)
			require.Equal(t, map[string]int64{"netA": 1, "netB": 2, "netC": 3}, ids)

			nb, endpoint := newOVNTestNB(t)
			s := &state.State{DB: &db.DB{Cluster: c}, OS: &sys.OS{}, BGP: bgp.NewServer(), OVN: func() (*networkOVN.NB, *networkOVN.SB, error) { return nb, nil, nil }}

			load := func(name string) *ovn {
				loadedNet, err := LoadByName(s, api.ProjectDefaultName, name)
				require.NoError(t, err)

				ovnNet, ok := loadedNet.(*ovn)
				require.True(t, ok)

				return ovnNet
			}

			for _, owner := range []string{"netA", "netB", "netC"} {
				err = load(owner).setup(false)
				require.NoError(t, err)
			}

			for _, link := range [][3]string{{"netA", "to-b", "netB"}, {"netA", "to-c", "netC"}, {"netB", "to-c", "netC"}} {
				err = load(link[0]).localPeerCreate(api.NetworkPeersPost{Name: link[1], TargetProject: api.ProjectDefaultName, TargetNetwork: link[2]})
				require.NoError(t, err)
			}

			// Children of netB: sibling is created, childE failed before its OVN setup, childD is the network under test.
			for _, child := range []struct {
				name    string
				subnet  string
				hwaddr  string
				errored bool
				create  bool
			}{
				{"sibling", "10.221.21.1/24", "00:16:3e:22:10:21", false, true},
				{"childE", "10.221.22.1/24", "00:16:3e:22:10:22", true, false},
				{"childD", "10.221.23.1/24", "00:16:3e:22:10:23", clustered, true},
			} {
				err = c.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
					id, err := tx.CreateNetwork(ctx, api.ProjectDefaultName, child.name, "", db.NetworkTypeOVN, config(child.subnet, child.hwaddr, "parent", "netB"))
					if err != nil {
						return err
					}

					ids[child.name] = id

					// A clustered create marks the network errored until all members created it.
					if child.errored {
						return tx.NetworkErrored(api.ProjectDefaultName, child.name)
					}

					return nil
				})
				require.NoError(t, err)

				if child.create {
					err = load(child.name).Create(request.ClientTypeNormal)
					require.NoError(t, err)
				}
			}

			require.Equal(t, map[string]int64{"netA": 1, "netB": 2, "netC": 3, "sibling": 4, "childE": 5, "childD": 6}, ids)

			var created []string
			err = c.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
				networks, err := tx.GetCreatedNetworksByProject(ctx, api.ProjectDefaultName)
				if err != nil {
					return err
				}

				names := make([]string, 0, len(networks))
				for _, network := range networks {
					names = append(names, network.Name)
				}

				created = names

				return nil
			})
			require.NoError(t, err)

			expectedCreated := []string{"netA", "netB", "netC", "sibling", "childD"}
			if clustered {
				expectedCreated = []string{"netA", "netB", "netC", "sibling"}
			}

			assert.ElementsMatch(t, expectedCreated, created)

			for routerName, routes := range expectedRoutes {
				assert.ElementsMatch(t, routes, ovnTestPeerRoutesList(t, endpoint, networkOVN.OVNRouter(routerName)), "Static routes of %q", routerName)
			}

			for routerName, policies := range expectedPolicies {
				assert.ElementsMatch(t, policies, ovnTestRouterPolicies(t, endpoint, networkOVN.OVNRouter(routerName)), "Policies of %q", routerName)
			}
		})
	}
}
