package main

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net/http"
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
	"github.com/ovn-kubernetes/libovsdb/ovsdb"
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
	"github.com/lxc/incus/v7/internal/server/network/ovs"
	ovsSwitch "github.com/lxc/incus/v7/internal/server/network/ovs/schema/ovs"
	"github.com/lxc/incus/v7/internal/server/state"
	"github.com/lxc/incus/v7/internal/server/sys"
	"github.com/lxc/incus/v7/shared/api"
	localtls "github.com/lxc/incus/v7/shared/tls"
)

// TestNetworksPostClusterOVNRecovery verifies a retried clustered OVN create completes on members that have not created it yet.
func TestNetworksPostClusterOVNRecovery(t *testing.T) {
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
			"500 drop (inport == \"incus-net1-lr-lrp-ext\" && ip4 && ip4.src == $incus_net1_routes_ip4)",
			"500 drop (inport == \"incus-net1-lr-lrp-ext\" && ip4 && ip4.src == $incus_net2_routes_ip4) // incus-net1-lr-lrp-peer-net2",
			"500 drop (inport == \"incus-net1-lr-lrp-ext\" && ip4 && ip4.src == $incus_net4_routes_ip4) // incus-net1-lr-lrp-peer-net2",
			"500 drop (inport == \"incus-net1-lr-lrp-ext\" && ip4 && ip4.src == $incus_net5_routes_ip4) // incus-net1-lr-lrp-peer-net2",
			"500 drop (inport == \"incus-net1-lr-lrp-ext\" && ip6 && ip6.src == $incus_net1_routes_ip6)",
			"500 drop (inport == \"incus-net1-lr-lrp-ext\" && ip6 && ip6.src == $incus_net2_routes_ip6) // incus-net1-lr-lrp-peer-net2",
			"500 drop (inport == \"incus-net1-lr-lrp-ext\" && ip6 && ip6.src == $incus_net4_routes_ip6) // incus-net1-lr-lrp-peer-net2",
			"500 drop (inport == \"incus-net1-lr-lrp-ext\" && ip6 && ip6.src == $incus_net5_routes_ip6) // incus-net1-lr-lrp-peer-net2",
			"500 drop (inport == \"incus-net1-lr-lrp-int\")",
			"600 allow (inport == \"incus-net1-lr-lrp-int\" && ip4 && ip4.src == $incus_net1_routes_ip4)",
			"600 allow (inport == \"incus-net1-lr-lrp-int\" && ip6 && ip6.src == $incus_net1_routes_ip6)",
		},
		"incus-net2-lr": {
			"500 drop (inport == \"incus-net2-lr-lrp-ext\" && ip4 && ip4.src == $incus_net1_routes_ip4) // incus-net2-lr-lrp-peer-net1",
			"500 drop (inport == \"incus-net2-lr-lrp-ext\" && ip4 && ip4.src == $incus_net2_routes_ip4)",
			"500 drop (inport == \"incus-net2-lr-lrp-ext\" && ip4 && ip4.src == $incus_net4_routes_ip4)",
			"500 drop (inport == \"incus-net2-lr-lrp-ext\" && ip4 && ip4.src == $incus_net5_routes_ip4)",
			"500 drop (inport == \"incus-net2-lr-lrp-ext\" && ip6 && ip6.src == $incus_net1_routes_ip6) // incus-net2-lr-lrp-peer-net1",
			"500 drop (inport == \"incus-net2-lr-lrp-ext\" && ip6 && ip6.src == $incus_net2_routes_ip6)",
			"500 drop (inport == \"incus-net2-lr-lrp-ext\" && ip6 && ip6.src == $incus_net4_routes_ip6)",
			"500 drop (inport == \"incus-net2-lr-lrp-ext\" && ip6 && ip6.src == $incus_net5_routes_ip6)",
			"500 drop (inport == \"incus-net2-lr-lrp-int\")",
			"500 drop (inport == \"incus-net2-lr-lrp-int-net4\")",
			"500 drop (inport == \"incus-net2-lr-lrp-int-net5\")",
			"600 allow (inport == \"incus-net2-lr-lrp-int\" && ip4 && ip4.src == $incus_net2_routes_ip4)",
			"600 allow (inport == \"incus-net2-lr-lrp-int\" && ip6 && ip6.src == $incus_net2_routes_ip6)",
			"600 allow (inport == \"incus-net2-lr-lrp-int-net4\" && ip4 && ip4.src == $incus_net4_routes_ip4)",
			"600 allow (inport == \"incus-net2-lr-lrp-int-net4\" && ip6 && ip6.src == $incus_net4_routes_ip6)",
			"600 allow (inport == \"incus-net2-lr-lrp-int-net5\" && ip4 && ip4.src == $incus_net5_routes_ip4)",
			"600 allow (inport == \"incus-net2-lr-lrp-int-net5\" && ip6 && ip6.src == $incus_net5_routes_ip6)",
		},
	}

	expectedACLRows := []string{
		"incus_acl1_ingress internal [1]",
		"incus_acl1_ingress peer [2 4 5]",
		"incus_acl1_ingress_reversed internal [1]",
		"incus_acl1_ingress_reversed peer [2 4 5]",
	}

	for _, variant := range []string{
		"pending-child",
		"pending-toplevel",
		"joined-child",
		"joined-notified",
		"pending-start-fails",
		"joined-member-write-fails",
		"leftover",
		"fresh-strict",
		"fresh-start-fails",
		"retry-fresh-start-fails",
		"errored-retry-fresh",
	} {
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

			vsModel, err := ovsSwitch.FullDatabaseModel()
			require.NoError(t, err)

			vsSchema := ovsSwitch.Schema()
			vsDBModel, errs := ovsdbModel.NewDatabaseModel(vsSchema, vsModel)
			require.Empty(t, errs)

			vsDatabase := inmemory.NewDatabase(map[string]ovsdbModel.ClientDBModel{vsSchema.Name: vsModel}, &discard)
			vsServer, err := ovsdbServer.NewOvsdbServer(vsDatabase, &discard, vsDBModel)
			require.NoError(t, err)

			vsSocket := filepath.Join(t.TempDir(), "ovs.sock")
			go func() { _ = vsServer.Serve("unix", vsSocket) }()

			t.Cleanup(vsServer.Close)
			require.Eventually(t, vsServer.Ready, 5*time.Second, 10*time.Millisecond)

			func() {
				writer, err := ovsClient.NewOVSDBClient(vsModel, ovsClient.WithEndpoint("unix:"+vsSocket))
				require.NoError(t, err)

				wctx, cancel := context.WithTimeout(ctx, 10*time.Second)
				defer cancel()

				require.NoError(t, writer.Connect(wctx))
				defer writer.Close()

				ops, err := writer.Create(&ovsSwitch.OpenvSwitch{UUID: "root", ExternalIDs: map[string]string{"system-id": "chassis-local"}})
				require.NoError(t, err)

				results, err := writer.Transact(wctx, ops...)
				require.NoError(t, err)

				_, err = ovsdb.CheckOperationResults(results, ops)
				require.NoError(t, err)
			}()

			vswitch, err := ovs.NewVSwitch("unix:" + vsSocket)
			require.NoError(t, err)

			workingOVS := func() (*ovs.VSwitch, error) { return vswitch, nil }
			failingOVS := func() (*ovs.VSwitch, error) { return nil, errors.New("ovs down on B") }
			s := &state.State{
				DB:         &db.DB{Cluster: c},
				OS:         &sys.OS{VarDir: t.TempDir()},
				BGP:        bgp.NewServer(),
				OVN:        func() (*networkOVN.NB, *networkOVN.SB, error) { return nb, nil, nil },
				OVS:        workingOVS,
				Endpoints:  &endpoints.Endpoints{},
				ServerCert: func() *localtls.CertInfo { return nil },
			}

			err = c.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
				globalConfig, err := clusterConfig.Load(ctx, tx)
				s.GlobalConfig = globalConfig

				return err
			})
			require.NoError(t, err)

			addMember := func(name string, address string) int64 {
				t.Helper()

				var memberID int64
				err := c.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
					var err error
					memberID, err = tx.CreateNode(name, address)
					return err
				})
				require.NoError(t, err)

				return memberID
			}

			require.Equal(t, int64(2), addMember("B", "192.0.2.2:8443"))

			load := func(name string) network.Network {
				t.Helper()

				n, err := network.LoadByName(s, api.ProjectDefaultName, name)
				require.NoError(t, err)

				return n
			}

			ids := map[string]int64{}
			createOwner := func(name string, subnet string, hwaddr string) {
				t.Helper()

				err := c.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
					id, err := tx.CreateNetwork(ctx, api.ProjectDefaultName, name, "", db.NetworkTypeOVN, map[string]string{
						"network": "none", "ipv4.address": subnet, "ipv6.address": "none", "bridge.mtu": "1442", "bridge.hwaddr": hwaddr,
					})
					ids[name] = id

					return err
				})
				require.NoError(t, err)
				require.NoError(t, load(name).Create(clusterRequest.ClientTypeNormal))

				err = c.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
					return tx.NetworkNodeCreated(ids[name])
				})
				require.NoError(t, err)
			}

			createOwner("netA", "10.232.1.1/24", "00:16:3e:23:20:01")
			createOwner("netB", "10.232.2.1/24", "00:16:3e:23:20:02")
			require.NoError(t, load("netA").PeerCreate(api.NetworkPeersPost{Name: "to-b", Type: "local", TargetProject: api.ProjectDefaultName, TargetNetwork: "netB"}))
			require.NoError(t, load("netB").PeerCreate(api.NetworkPeersPost{Name: "to-a", Type: "local", TargetProject: api.ProjectDefaultName, TargetNetwork: "netA"}))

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
			require.NoError(t, netA.Update(api.NetworkPut{Config: newConfig}, "", clusterRequest.ClientTypeNormal))

			err = c.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
				id, err := tx.CreateNetwork(ctx, api.ProjectDefaultName, "childE", "", db.NetworkTypeOVN, map[string]string{
					"parent": "netB", "ipv4.address": "10.232.12.1/24", "ipv6.address": "none", "bridge.mtu": "1442",
				})
				if err != nil {
					return err
				}

				ids["childE"] = id

				return tx.NetworkErrored(api.ProjectDefaultName, "childE")
			})
			require.NoError(t, err)
			require.Equal(t, map[string]int64{"netA": 1, "netB": 2, "childE": 3}, ids)

			ovnType, err := network.LoadByType("ovn")
			require.NoError(t, err)

			clusterCreate := func(name string, config map[string]string) error {
				t.Helper()

				var netInfo *api.Network
				err := c.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
					_, info, _, err := tx.GetNetworkInAnyState(ctx, api.ProjectDefaultName, name)
					if err != nil && !api.StatusErrorCheck(err, http.StatusNotFound) {
						return err
					}

					netInfo = info
					if netInfo != nil {
						return nil
					}

					members, err := tx.GetNodes(ctx)
					if err != nil {
						return err
					}

					for _, member := range members {
						err = tx.CreatePendingNetwork(ctx, member.Name, api.ProjectDefaultName, name, "", db.NetworkTypeOVN, nil)
						if err != nil {
							return err
						}
					}

					return nil
				})
				require.NoError(t, err)

				return networksPostCluster(ctx, s, api.ProjectDefaultName, netInfo, api.NetworksPost{
					Name: name, Type: "ovn", NetworkPut: api.NetworkPut{Config: config},
				}, clusterRequest.ClientTypeNormal, ovnType)
			}

			execSQL := func(stmt string) {
				t.Helper()

				err := c.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
					_, err := tx.Tx().ExecContext(ctx, stmt)
					return err
				})
				require.NoError(t, err)
			}

			readNodes := func(networkID int64) map[int64]db.NetworkNode {
				t.Helper()

				var nodes map[int64]db.NetworkNode
				err := c.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
					var err error
					nodes, err = tx.NetworkNodes(ctx, networkID)
					return err
				})
				require.NoError(t, err)

				return nodes
			}

			checkMemberCreated := func(networkID int64, memberID int64) {
				t.Helper()

				node, ok := readNodes(networkID)[memberID]
				require.True(t, ok)
				assert.Equal(t, api.NetworkStatusCreated, db.NetworkStateToAPIStatus(node.State))

				var count int
				err := c.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
					return tx.Tx().QueryRowContext(ctx, "SELECT COUNT(*) FROM networks_nodes WHERE network_id = ? AND node_id = ? AND state = 1", networkID, memberID).Scan(&count)
				})
				require.NoError(t, err)
				assert.Equal(t, 1, count)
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

				rctx, cancel := context.WithTimeout(ctx, 10*time.Second)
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
					assert.NotContains(t, policy.Match, "lrp-int-net3\"")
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
					check(t, policies["incus-net1-lr"], fmt.Sprintf("500 drop (inport == \"incus-net1-lr-lrp-ext\" && %s && %s.src == $incus_net%d_routes_%s) // incus-net1-lr-lrp-peer-net2", family, family, childID, family))
					check(t, policies["incus-net2-lr"], fmt.Sprintf("600 allow (inport == \"incus-net2-lr-lrp-int-net%d\" && %s && %s.src == $incus_net%d_routes_%s)", childID, family, family, childID, family))
				}

				check(t, policies["incus-net2-lr"], fmt.Sprintf("500 drop (inport == \"incus-net2-lr-lrp-int-net%d\")", childID))
			}

			name := "childD"
			config := childConfig("10.232.13.1/24")
			topLevel := slices.Contains([]string{"pending-toplevel", "pending-start-fails", "fresh-start-fails", "retry-fresh-start-fails"}, variant)
			if topLevel {
				name = "netT"
				config = map[string]string{"network": "none", "ipv4.address": "10.29.3.1/24", "ipv6.address": "none", "bridge.mtu": "1442"}
			}

			switch variant {
			case "fresh-strict":
				require.NoError(t, nb.CreateLogicalSwitch(ctx, acl.OVNIntSwitchName(4), false))
				before, err := nb.GetLogicalSwitch(ctx, acl.OVNIntSwitchName(4))
				require.NoError(t, err)

				err = clusterCreate(name, config)
				require.ErrorContains(t, err, "Failed adding internal switch: object already exists")

				n := load(name)
				assert.Equal(t, int64(4), n.ID())
				assert.Equal(t, api.NetworkStatusErrored, n.Status())
				assert.Equal(t, api.NetworkStatusPending, n.LocalStatus())

				after, err := nb.GetLogicalSwitch(ctx, acl.OVNIntSwitchName(n.ID()))
				require.NoError(t, err)
				assert.Equal(t, before.UUID, after.UUID)
				return

			case "fresh-start-fails", "retry-fresh-start-fails":
				s.OVS = failingOVS
				err = clusterCreate(name, config)
				require.ErrorContains(t, err, "Failed to connect to OVS: ovs down on B")

				n := load(name)
				assert.Equal(t, api.NetworkStatusErrored, n.Status())
				_, err = nb.GetLogicalRouter(ctx, networkOVN.OVNRouter(fmt.Sprintf("incus-net%d-lr", n.ID())))
				require.ErrorIs(t, err, networkOVN.ErrNotFound)
				_, err = nb.GetLogicalSwitch(ctx, acl.OVNIntSwitchName(n.ID()))
				require.ErrorIs(t, err, networkOVN.ErrNotFound)

				if variant == "retry-fresh-start-fails" {
					err = clusterCreate(name, nil)
					require.ErrorContains(t, err, "Failed to connect to OVS: ovs down on B")

					n = load(name)
					assert.Equal(t, api.NetworkStatusErrored, n.Status())

					node, ok := readNodes(n.ID())[1]
					require.True(t, ok)
					assert.Equal(t, api.NetworkStatusPending, db.NetworkStateToAPIStatus(node.State))

					_, err = nb.GetLogicalRouter(ctx, networkOVN.OVNRouter(fmt.Sprintf("incus-net%d-lr", n.ID())))
					require.ErrorIs(t, err, networkOVN.ErrNotFound)
					_, err = nb.GetLogicalSwitch(ctx, acl.OVNIntSwitchName(n.ID()))
					require.ErrorIs(t, err, networkOVN.ErrNotFound)
				}

				s.OVS = workingOVS
				require.NoError(t, clusterCreate(name, nil))
				n = load(name)
				assert.Equal(t, api.NetworkStatusCreated, n.Status())
				assert.Equal(t, api.NetworkStatusCreated, n.LocalStatus())
				checkMemberCreated(n.ID(), 1)
				_, err = nb.GetLogicalRouter(ctx, networkOVN.OVNRouter(fmt.Sprintf("incus-net%d-lr", n.ID())))
				assert.NoError(t, err)
				_, err = nb.GetLogicalSwitch(ctx, acl.OVNIntSwitchName(n.ID()))
				assert.NoError(t, err)
				return

			case "errored-retry-fresh":
				config["parent"] = "netP"
				err = clusterCreate(name, config)
				require.ErrorContains(t, err, "Failed loading parent network \"netP\"")

				var networkID int64
				err = c.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
					var err error
					networkID, err = tx.GetNetworkID(ctx, api.ProjectDefaultName, name)
					return err
				})
				require.NoError(t, err)

				_, err = nb.GetLogicalSwitch(ctx, acl.OVNIntSwitchName(networkID))
				require.ErrorIs(t, err, networkOVN.ErrNotFound)

				createOwner("netP", "10.29.7.1/24", "00:16:3e:29:30:07")
				require.NoError(t, clusterCreate(name, nil))

				n := load(name)
				assert.Equal(t, api.NetworkStatusCreated, n.Status())
				assert.Equal(t, api.NetworkStatusCreated, n.LocalStatus())
				checkMemberCreated(n.ID(), 1)
				_, err = nb.GetLogicalSwitch(ctx, acl.OVNIntSwitchName(n.ID()))
				assert.NoError(t, err)
				return
			}

			execSQL(fmt.Sprintf("CREATE TRIGGER ovn_recovery_member_down BEFORE UPDATE OF state ON networks WHEN NEW.name = '%s' AND NEW.state = 1 BEGIN SELECT RAISE(ABORT, 'member down'); END", name))
			require.ErrorContains(t, clusterCreate(name, config), "member down")

			n := load(name)
			networkID := n.ID()
			require.Equal(t, int64(4), networkID)
			require.Equal(t, api.NetworkStatusErrored, n.Status())
			require.Equal(t, api.NetworkStatusCreated, n.LocalStatus())

			routerID := ids["netB"]
			if topLevel {
				routerID = networkID
			}

			routerName := networkOVN.OVNRouter(fmt.Sprintf("incus-net%d-lr", routerID))
			beforeRouter, err := nb.GetLogicalRouter(ctx, routerName)
			require.NoError(t, err)

			beforeSwitch, err := nb.GetLogicalSwitch(ctx, acl.OVNIntSwitchName(networkID))
			require.NoError(t, err)

			checkTopology := func() {
				t.Helper()

				router, err := nb.GetLogicalRouter(ctx, routerName)
				require.NoError(t, err)
				assert.Equal(t, beforeRouter.UUID, router.UUID)

				logicalSwitch, err := nb.GetLogicalSwitch(ctx, acl.OVNIntSwitchName(networkID))
				require.NoError(t, err)
				assert.Equal(t, beforeSwitch.UUID, logicalSwitch.UUID)
			}

			execSQL("DROP TRIGGER ovn_recovery_member_down")

			switch variant {
			case "pending-child":
				routes, policies, aclRows := readState()
				checkChild(routes, policies, networkID, "10.232.13.0/24", true)
				require.Equal(t, []string{
					"incus_acl1_ingress internal [1]",
					"incus_acl1_ingress peer [2 4]",
					"incus_acl1_ingress_reversed internal [1]",
					"incus_acl1_ingress_reversed peer [2 4]",
				}, aclRows)

				require.NoError(t, clusterCreate("sibling", childConfig("10.232.14.1/24")))
				require.Equal(t, int64(5), load("sibling").ID())

				routes, policies, aclRows = readState()
				checkChild(routes, policies, networkID, "10.232.13.0/24", false)
				checkChild(routes, policies, 5, "10.232.14.0/24", true)
				require.Equal(t, []string{
					"incus_acl1_ingress internal [1]",
					"incus_acl1_ingress peer [2 5]",
					"incus_acl1_ingress_reversed internal [1]",
					"incus_acl1_ingress_reversed peer [2 5]",
				}, aclRows)

				c.NodeID(2)
				require.Equal(t, api.NetworkStatusPending, load(name).LocalStatus())

			case "pending-toplevel", "pending-start-fails":
				c.NodeID(2)
				require.Equal(t, api.NetworkStatusPending, load(name).LocalStatus())

				if variant == "pending-start-fails" {
					s.OVS = failingOVS
					err = clusterCreate(name, nil)
					require.ErrorContains(t, err, "Failed to connect to OVS: ovs down on B")

					n = load(name)
					assert.Equal(t, api.NetworkStatusErrored, n.Status())
					assert.Equal(t, api.NetworkStatusUnavailable, n.LocalStatus())

					node, ok := readNodes(networkID)[2]
					require.True(t, ok)
					assert.Equal(t, api.NetworkStatusPending, db.NetworkStateToAPIStatus(node.State))
					checkTopology()
					s.OVS = workingOVS
				}

			case "joined-child", "joined-notified", "joined-member-write-fails":
				memberID := addMember("J", "192.0.2.3:8443")
				require.Equal(t, int64(3), memberID)
				c.NodeID(memberID)
				require.NotContains(t, readNodes(networkID), memberID)
				require.Equal(t, api.NetworkStatusUnknown, load(name).LocalStatus())

				if variant == "joined-notified" {
					err = doNetworksCreate(ctx, s, load(name), clusterRequest.ClientTypeJoiner)
					require.True(t, api.StatusErrorCheck(err, http.StatusNotFound))
					assert.ErrorContains(t, err, "Network not found")
					assert.NotContains(t, readNodes(networkID), memberID)
					assert.Equal(t, api.NetworkStatusErrored, load(name).Status())
					checkTopology()

					require.NoError(t, doNetworksCreate(ctx, s, load(name), clusterRequest.ClientTypeNotifier))
					n = load(name)
					assert.Equal(t, api.NetworkStatusErrored, n.Status())
					assert.Equal(t, api.NetworkStatusCreated, n.LocalStatus())
					checkMemberCreated(networkID, memberID)
					checkTopology()
					return
				}

				if variant == "joined-member-write-fails" {
					execSQL(fmt.Sprintf("CREATE TRIGGER ovn_recovery_member_write BEFORE INSERT ON networks_nodes WHEN NEW.network_id = %d AND NEW.node_id = %d AND NEW.state = 1 BEGIN SELECT RAISE(ABORT, 'member state write failed'); END", networkID, memberID))
					err = clusterCreate(name, nil)
					require.ErrorContains(t, err, "member state write failed")
					assert.Equal(t, api.NetworkStatusErrored, load(name).Status())
					assert.NotContains(t, readNodes(networkID), memberID)
					checkTopology()
					execSQL("DROP TRIGGER ovn_recovery_member_write")
				}

			case "leftover":
				execSQL(fmt.Sprintf("UPDATE networks_nodes SET state = 0 WHERE network_id = %d", networkID))
				for _, node := range readNodes(networkID) {
					require.Equal(t, api.NetworkStatusPending, db.NetworkStateToAPIStatus(node.State))
				}

				require.Equal(t, api.NetworkStatusPending, load(name).LocalStatus())
			}

			require.NoError(t, clusterCreate(name, nil))
			n = load(name)
			assert.Equal(t, api.NetworkStatusCreated, n.Status())
			assert.Equal(t, api.NetworkStatusCreated, n.LocalStatus())
			checkMemberCreated(networkID, c.GetNodeID())
			checkTopology()

			if variant == "pending-child" {
				c.NodeID(1)
				routes, policies, aclRows := readState()
				for _, router := range []string{"incus-net1-lr", "incus-net2-lr"} {
					assert.Equal(t, expectedRoutes[router], routes[router], "Routes on %s", router)
					assert.Equal(t, expectedPolicies[router], policies[router], "Policies on %s", router)
				}

				assert.Equal(t, expectedACLRows, aclRows)
			}
		})
	}
}
