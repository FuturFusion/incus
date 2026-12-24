package main

import (
	"context"
	"fmt"
	"maps"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/go-logr/logr"
	ovsClient "github.com/ovn-kubernetes/libovsdb/client"
	"github.com/ovn-kubernetes/libovsdb/database/inmemory"
	ovsdbModel "github.com/ovn-kubernetes/libovsdb/model"
	ovsdbServer "github.com/ovn-kubernetes/libovsdb/server"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/bgp"
	clusterConfig "github.com/lxc/incus/v7/internal/server/cluster/config"
	clusterRequest "github.com/lxc/incus/v7/internal/server/cluster/request"
	"github.com/lxc/incus/v7/internal/server/db"
	dbCluster "github.com/lxc/incus/v7/internal/server/db/cluster"
	"github.com/lxc/incus/v7/internal/server/endpoints"
	"github.com/lxc/incus/v7/internal/server/network"
	"github.com/lxc/incus/v7/internal/server/network/acl"
	networkOVN "github.com/lxc/incus/v7/internal/server/network/ovn"
	ovnNB "github.com/lxc/incus/v7/internal/server/network/ovn/schema/ovn-nb"
	"github.com/lxc/incus/v7/internal/server/state"
	"github.com/lxc/incus/v7/internal/server/sys"
	"github.com/lxc/incus/v7/shared/api"
	localtls "github.com/lxc/incus/v7/shared/tls"
)

// TestNetworksPostClusterOVNChildRetry verifies child family state is restored before a retried create is finalized.
func TestNetworksPostClusterOVNChildRetry(t *testing.T) {
	expectedRoutes := map[string][]string{
		"incus-net1-lr": {
			"10.232.13.0/24 10.232.2.1 incus-net1-lr-lrp-peer-net2",
			"10.232.14.0/24 10.232.2.1 incus-net1-lr-lrp-peer-net2",
			"10.232.2.0/24 10.232.2.1 incus-net1-lr-lrp-peer-net2",
		},
		"incus-net2-lr": {
			"10.232.1.0/24 10.232.1.1 incus-net2-lr-lrp-peer-net1",
		},
	}

	expectedPolicies := map[string][]string{
		"incus-net1-lr": {
			`500 drop (inport == "incus-net1-lr-lrp-ext" && ip4 && ip4.src == $incus_net1_routes_ip4)`,
			`500 drop (inport == "incus-net1-lr-lrp-ext" && ip4 && ip4.src == $incus_net2_routes_ip4) // incus-net1-lr-lrp-peer-net2`,
			`500 drop (inport == "incus-net1-lr-lrp-ext" && ip4 && ip4.src == $incus_net4_routes_ip4) // incus-net1-lr-lrp-peer-net2`,
			`500 drop (inport == "incus-net1-lr-lrp-ext" && ip4 && ip4.src == $incus_net5_routes_ip4) // incus-net1-lr-lrp-peer-net2`,
			`500 drop (inport == "incus-net1-lr-lrp-ext" && ip6 && ip6.src == $incus_net1_routes_ip6)`,
			`500 drop (inport == "incus-net1-lr-lrp-ext" && ip6 && ip6.src == $incus_net2_routes_ip6) // incus-net1-lr-lrp-peer-net2`,
			`500 drop (inport == "incus-net1-lr-lrp-ext" && ip6 && ip6.src == $incus_net4_routes_ip6) // incus-net1-lr-lrp-peer-net2`,
			`500 drop (inport == "incus-net1-lr-lrp-ext" && ip6 && ip6.src == $incus_net5_routes_ip6) // incus-net1-lr-lrp-peer-net2`,
			`500 drop (inport == "incus-net1-lr-lrp-int")`,
			`600 allow (inport == "incus-net1-lr-lrp-int" && ip4 && ip4.src == $incus_net1_routes_ip4)`,
			`600 allow (inport == "incus-net1-lr-lrp-int" && ip6 && ip6.src == $incus_net1_routes_ip6)`,
		},
		"incus-net2-lr": {
			`500 drop (inport == "incus-net2-lr-lrp-ext" && ip4 && ip4.src == $incus_net1_routes_ip4) // incus-net2-lr-lrp-peer-net1`,
			`500 drop (inport == "incus-net2-lr-lrp-ext" && ip4 && ip4.src == $incus_net2_routes_ip4)`,
			`500 drop (inport == "incus-net2-lr-lrp-ext" && ip4 && ip4.src == $incus_net4_routes_ip4)`,
			`500 drop (inport == "incus-net2-lr-lrp-ext" && ip4 && ip4.src == $incus_net5_routes_ip4)`,
			`500 drop (inport == "incus-net2-lr-lrp-ext" && ip6 && ip6.src == $incus_net1_routes_ip6) // incus-net2-lr-lrp-peer-net1`,
			`500 drop (inport == "incus-net2-lr-lrp-ext" && ip6 && ip6.src == $incus_net2_routes_ip6)`,
			`500 drop (inport == "incus-net2-lr-lrp-ext" && ip6 && ip6.src == $incus_net4_routes_ip6)`,
			`500 drop (inport == "incus-net2-lr-lrp-ext" && ip6 && ip6.src == $incus_net5_routes_ip6)`,
			`500 drop (inport == "incus-net2-lr-lrp-int")`,
			`500 drop (inport == "incus-net2-lr-lrp-int-net4")`,
			`500 drop (inport == "incus-net2-lr-lrp-int-net5")`,
			`600 allow (inport == "incus-net2-lr-lrp-int" && ip4 && ip4.src == $incus_net2_routes_ip4)`,
			`600 allow (inport == "incus-net2-lr-lrp-int" && ip6 && ip6.src == $incus_net2_routes_ip6)`,
			`600 allow (inport == "incus-net2-lr-lrp-int-net4" && ip4 && ip4.src == $incus_net4_routes_ip4)`,
			`600 allow (inport == "incus-net2-lr-lrp-int-net4" && ip6 && ip6.src == $incus_net4_routes_ip6)`,
			`600 allow (inport == "incus-net2-lr-lrp-int-net5" && ip4 && ip4.src == $incus_net5_routes_ip4)`,
			`600 allow (inport == "incus-net2-lr-lrp-int-net5" && ip6 && ip6.src == $incus_net5_routes_ip6)`,
		},
	}

	expectedACLRows := []string{
		"incus_acl1_ingress internal [1]",
		"incus_acl1_ingress peer [2 4 5]",
		"incus_acl1_ingress_reversed internal [1]",
		"incus_acl1_ingress_reversed peer [2 4 5]",
	}

	for _, variant := range []string{"sibling-create", "mandatory-error"} {
		t.Run(variant, func(t *testing.T) {
			t.Setenv("INCUS_DIR", t.TempDir())

			c, cleanup := db.NewTestCluster(t)
			t.Cleanup(cleanup)

			ctx := context.Background()

			clientModel, err := ovnNB.FullDatabaseModel()
			require.NoError(t, err)

			schema := ovnNB.Schema()
			dbModel, errs := ovsdbModel.NewDatabaseModel(schema, clientModel)
			require.Empty(t, errs)

			discard := logr.Discard()
			database := inmemory.NewDatabase(map[string]ovsdbModel.ClientDBModel{schema.Name: clientModel}, &discard)

			nbServer, err := ovsdbServer.NewOvsdbServer(database, &discard, dbModel)
			require.NoError(t, err)

			socketPath := filepath.Join(t.TempDir(), "ovnnb.sock")
			go func() { _ = nbServer.Serve("unix", socketPath) }()

			t.Cleanup(nbServer.Close)
			require.Eventually(t, nbServer.Ready, 5*time.Second, 10*time.Millisecond)

			endpoint := "unix:" + socketPath
			nb, err := networkOVN.NewNB(endpoint, "", "", "")
			require.NoError(t, err)

			s := &state.State{
				DB:         &db.DB{Cluster: c},
				OS:         &sys.OS{VarDir: t.TempDir()},
				BGP:        bgp.NewServer(),
				OVN:        func() (*networkOVN.NB, *networkOVN.SB, error) { return nb, nil, nil },
				Endpoints:  &endpoints.Endpoints{},
				ServerCert: func() *localtls.CertInfo { return nil },
			}

			err = c.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
				globalConfig, err := clusterConfig.Load(ctx, tx)
				s.GlobalConfig = globalConfig

				return err
			})
			require.NoError(t, err)

			load := func(name string) network.Network {
				t.Helper()

				n, err := network.LoadByName(s, api.ProjectDefaultName, name)
				require.NoError(t, err)

				return n
			}

			ovnType, err := network.LoadByType("ovn")
			require.NoError(t, err)

			ids := map[string]int64{}

			for _, owner := range []struct {
				name   string
				subnet string
				hwaddr string
			}{
				{"netA", "10.232.1.1/24", "00:16:3e:23:20:01"},
				{"netB", "10.232.2.1/24", "00:16:3e:23:20:02"},
			} {
				err = c.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
					id, err := tx.CreateNetwork(ctx, api.ProjectDefaultName, owner.name, "", db.NetworkTypeOVN, map[string]string{"network": "none", "ipv4.address": owner.subnet, "ipv6.address": "none", "bridge.mtu": "1442", "bridge.hwaddr": owner.hwaddr})
					ids[owner.name] = id

					return err
				})
				require.NoError(t, err)

				err = load(owner.name).Create(clusterRequest.ClientTypeNormal)
				require.NoError(t, err)

				err = c.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
					return tx.NetworkNodeCreated(ids[owner.name])
				})
				require.NoError(t, err)
			}

			err = load("netA").PeerCreate(api.NetworkPeersPost{Name: "to-b", Type: "local", TargetProject: api.ProjectDefaultName, TargetNetwork: "netB"})
			require.NoError(t, err)

			err = load("netB").PeerCreate(api.NetworkPeersPost{Name: "to-a", Type: "local", TargetProject: api.ProjectDefaultName, TargetNetwork: "netA"})
			require.NoError(t, err)

			var aclID int64
			err = c.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
				id, err := dbCluster.CreateNetworkACL(ctx, tx.Tx(), dbCluster.NetworkACL{
					Project: api.ProjectDefaultName,
					Name:    "aclB",
					Ingress: []api.NetworkACLRule{
						{Action: "allow", Source: "@netA/to-b", State: "enabled"},
						{Action: "allow", Source: "@internal", Protocol: "tcp", DestinationPort: "22", State: "enabled"},
					},
				})
				aclID = int64(id)

				return err
			})
			require.NoError(t, err)
			require.Equal(t, int64(1), aclID)

			netA := load("netA")
			newConfig := maps.Clone(netA.Config())
			newConfig["security.acls"] = "aclB"
			err = netA.Update(api.NetworkPut{Config: newConfig}, "", clusterRequest.ClientTypeNormal)
			require.NoError(t, err)

			// Keep an unrelated errored child without OVN objects.
			err = c.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
				id, err := tx.CreateNetwork(ctx, api.ProjectDefaultName, "childE", "", db.NetworkTypeOVN, map[string]string{"parent": "netB", "ipv4.address": "10.232.12.1/24", "ipv6.address": "none", "bridge.mtu": "1442"})
				if err != nil {
					return err
				}

				ids["childE"] = id

				return tx.NetworkErrored(api.ProjectDefaultName, "childE")
			})
			require.NoError(t, err)

			clusterCreate := func(name string, config map[string]string) error {
				t.Helper()

				var netInfo *api.Network
				err := c.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
					_, info, _, err := tx.GetNetworkInAnyState(ctx, api.ProjectDefaultName, name)
					if err != nil && !api.StatusErrorCheck(err, 404) {
						return err
					}

					netInfo = info
					if netInfo == nil {
						return tx.CreatePendingNetwork(ctx, "none", api.ProjectDefaultName, name, "", db.NetworkTypeOVN, nil)
					}

					return nil
				})
				require.NoError(t, err)

				return networksPostCluster(ctx, s, api.ProjectDefaultName, netInfo, api.NetworksPost{Name: name, Type: "ovn", NetworkPut: api.NetworkPut{Config: config}}, clusterRequest.ClientTypeNormal, ovnType)
			}

			execSQL := func(stmt string) {
				t.Helper()

				err := c.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
					_, err := tx.Tx().ExecContext(ctx, stmt)
					return err
				})
				require.NoError(t, err)
			}

			childConfig := func(subnet string) map[string]string {
				return map[string]string{"parent": "netB", "ipv4.address": subnet, "ipv6.address": "none", "bridge.mtu": "1442"}
			}

			setPattern := regexp.MustCompile(`\$incus_net(\d+)_routes_ip([46])`)
			groupPattern := regexp.MustCompile(`outport == @(\S+)\)`)
			readState := func() (map[string][]string, map[string][]string, []string) {
				t.Helper()

				excluded := load("childE")
				require.Equal(t, api.NetworkStatusErrored, excluded.Status())
				require.Equal(t, api.NetworkStatusPending, excluded.LocalStatus())

				_, err := nb.GetLogicalSwitch(ctx, acl.OVNIntSwitchName(ids["childE"]))
				require.ErrorIs(t, err, networkOVN.ErrNotFound)

				reader, err := ovsClient.NewOVSDBClient(clientModel, ovsClient.WithEndpoint(endpoint))
				require.NoError(t, err)

				rctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()

				require.NoError(t, reader.Connect(rctx))
				defer reader.Close()

				_, err = reader.MonitorAll(rctx)
				require.NoError(t, err)

				routers := []ovnNB.LogicalRouter{}
				require.NoError(t, reader.List(rctx, &routers))

				staticRoutes := []ovnNB.LogicalRouterStaticRoute{}
				require.NoError(t, reader.List(rctx, &staticRoutes))

				routerPolicies := []ovnNB.LogicalRouterPolicy{}
				require.NoError(t, reader.List(rctx, &routerPolicies))

				acls := []ovnNB.ACL{}
				require.NoError(t, reader.List(rctx, &acls))

				routeByUUID := map[string]string{}
				for _, route := range staticRoutes {
					assert.NotEqual(t, "10.232.12.0/24", route.IPPrefix)
					port := ""
					if route.OutputPort != nil {
						port = *route.OutputPort
					}

					routeByUUID[route.UUID] = fmt.Sprintf("%s %s %s", route.IPPrefix, route.Nexthop, port)
				}

				policyByUUID := map[string]string{}
				for _, policy := range routerPolicies {
					assert.NotContains(t, policy.Match, "$incus_net3_routes_ip")
					assert.NotContains(t, policy.Match, `lrp-int-net3"`)
					policyByUUID[policy.UUID] = fmt.Sprintf("%d %s %s", policy.Priority, policy.Action, policy.Match)
				}

				routes := map[string][]string{}
				policies := map[string][]string{}
				for _, router := range routers {
					routes[router.Name] = []string{}
					for _, id := range router.StaticRoutes {
						routes[router.Name] = append(routes[router.Name], routeByUUID[id])
					}

					policies[router.Name] = []string{}
					for _, id := range router.Policies {
						policies[router.Name] = append(policies[router.Name], policyByUUID[id])
					}

					slices.Sort(routes[router.Name])
					slices.Sort(policies[router.Name])
				}

				aclRows := []string{}
				for _, rule := range acls {
					refs := setPattern.FindAllStringSubmatch(rule.Match, -1)
					if len(refs) == 0 {
						continue
					}

					netIDs := []int64{}
					for _, ref := range refs {
						id, err := strconv.ParseInt(ref[1], 10, 64)
						require.NoError(t, err)
						assert.NotEqual(t, ids["childE"], id)
						if !slices.Contains(netIDs, id) {
							netIDs = append(netIDs, id)
						}
					}

					slices.Sort(netIDs)
					group := ""
					groupMatch := groupPattern.FindStringSubmatch(rule.Match)
					if len(groupMatch) > 1 {
						group = groupMatch[1]
					}

					kind := "peer"
					if strings.Contains(rule.Match, "tcp.dst == 22") {
						kind = "internal"
					}

					aclRows = append(aclRows, fmt.Sprintf("%s %s %v", group, kind, netIDs))
				}

				slices.Sort(aclRows)

				return routes, policies, aclRows
			}

			checkChild := func(routes map[string][]string, policies map[string][]string, childID int64, subnet string, present bool) {
				t.Helper()

				check := require.Contains
				if !present {
					check = require.NotContains
				}

				check(t, routes["incus-net1-lr"], fmt.Sprintf("%s 10.232.2.1 incus-net1-lr-lrp-peer-net2", subnet))
				for _, family := range []string{"ip4", "ip6"} {
					check(t, policies["incus-net1-lr"], fmt.Sprintf(`500 drop (inport == "incus-net1-lr-lrp-ext" && %s && %s.src == $incus_net%d_routes_%s) // incus-net1-lr-lrp-peer-net2`, family, family, childID, family))
					check(t, policies["incus-net2-lr"], fmt.Sprintf(`600 allow (inport == "incus-net2-lr-lrp-int-net%d" && %s && %s.src == $incus_net%d_routes_%s)`, childID, family, family, childID, family))
				}

				check(t, policies["incus-net2-lr"], fmt.Sprintf(`500 drop (inport == "incus-net2-lr-lrp-int-net%d")`, childID))
			}

			// Fail only the global transition after local creation succeeds.
			execSQL("CREATE TRIGGER issue232_member_down BEFORE UPDATE OF state ON networks WHEN NEW.name = 'childD' AND NEW.state = 1 BEGIN SELECT RAISE(ABORT, 'member down'); END")
			err = clusterCreate("childD", childConfig("10.232.13.1/24"))
			require.ErrorContains(t, err, "member down")

			childD := load("childD")
			ids["childD"] = childD.ID()
			require.Equal(t, map[string]int64{"netA": 1, "netB": 2, "childE": 3, "childD": 4}, ids)
			require.Equal(t, api.NetworkStatusErrored, childD.Status())
			require.Equal(t, api.NetworkStatusCreated, childD.LocalStatus())

			routes, policies, aclRows := readState()
			checkChild(routes, policies, ids["childD"], "10.232.13.0/24", true)
			require.Equal(t, []string{
				"incus_acl1_ingress internal [1]",
				"incus_acl1_ingress peer [2 4]",
				"incus_acl1_ingress_reversed internal [1]",
				"incus_acl1_ingress_reversed peer [2 4]",
			}, aclRows)

			execSQL("DROP TRIGGER issue232_member_down")

			if variant == "mandatory-error" {
				err = nb.DeleteLogicalSwitch(ctx, acl.OVNIntSwitchName(ids["childD"]))
				require.NoError(t, err)

				err = clusterCreate("childD", nil)
				assert.ErrorContains(t, err, "Failed getting active NIC ports")
				childD = load("childD")
				assert.Equal(t, api.NetworkStatusErrored, childD.Status())
				assert.Equal(t, api.NetworkStatusCreated, childD.LocalStatus())
				readState()
				return
			}

			err = clusterCreate("sibling", childConfig("10.232.14.1/24"))
			require.NoError(t, err)
			ids["sibling"] = load("sibling").ID()
			require.Equal(t, map[string]int64{"netA": 1, "netB": 2, "childE": 3, "childD": 4, "sibling": 5}, ids)

			childD = load("childD")
			require.Equal(t, api.NetworkStatusErrored, childD.Status())
			require.Equal(t, api.NetworkStatusCreated, childD.LocalStatus())
			routes, policies, aclRows = readState()
			checkChild(routes, policies, ids["childD"], "10.232.13.0/24", false)
			checkChild(routes, policies, ids["sibling"], "10.232.14.0/24", true)
			require.Equal(t, []string{
				"incus_acl1_ingress internal [1]",
				"incus_acl1_ingress peer [2 5]",
				"incus_acl1_ingress_reversed internal [1]",
				"incus_acl1_ingress_reversed peer [2 5]",
			}, aclRows)

			err = clusterCreate("childD", nil)
			require.NoError(t, err)

			childD = load("childD")
			require.Equal(t, api.NetworkStatusCreated, childD.Status())
			require.Equal(t, api.NetworkStatusCreated, childD.LocalStatus())
			routes, policies, aclRows = readState()
			for _, router := range []string{"incus-net1-lr", "incus-net2-lr"} {
				assert.Equal(t, expectedRoutes[router], routes[router], "Routes on %s", router)
				assert.Equal(t, expectedPolicies[router], policies[router], "Policies on %s", router)
			}

			assert.Equal(t, expectedACLRows, aclRows)
		})
	}
}
