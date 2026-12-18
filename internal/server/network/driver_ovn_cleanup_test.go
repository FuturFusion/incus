//go:build linux && cgo && !agent

package network

import (
	"context"
	"database/sql"
	"fmt"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"slices"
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
	"github.com/lxc/incus/v7/internal/server/cluster/request"
	"github.com/lxc/incus/v7/internal/server/db"
	dbCluster "github.com/lxc/incus/v7/internal/server/db/cluster"
	"github.com/lxc/incus/v7/internal/server/endpoints"
	networkOVN "github.com/lxc/incus/v7/internal/server/network/ovn"
	ovnNB "github.com/lxc/incus/v7/internal/server/network/ovn/schema/ovn-nb"
	"github.com/lxc/incus/v7/internal/server/network/ovs"
	ovsSwitch "github.com/lxc/incus/v7/internal/server/network/ovs/schema/ovs"
	"github.com/lxc/incus/v7/internal/server/state"
	"github.com/lxc/incus/v7/internal/server/sys"
	"github.com/lxc/incus/v7/shared/api"
	localtls "github.com/lxc/incus/v7/shared/tls"
)

// ovnCleanupFixture holds a test database, an in-memory OVN northbound and Open_vSwitch database and the state using them.
type ovnCleanupFixture struct {
	t          *testing.T
	c          *db.Cluster
	nb         *networkOVN.NB
	nbEndpoint string
	ovsSocket  string
	s          *state.State
}

// ovnCleanupNewFixture starts the databases; the Open_vSwitch one has the br-int integration bridge.
func ovnCleanupNewFixture(t *testing.T) *ovnCleanupFixture {
	t.Helper()

	// Network deletes remove their directory under INCUS_DIR.
	t.Setenv("INCUS_DIR", t.TempDir())

	c, cleanup := db.NewTestCluster(t)
	t.Cleanup(cleanup)

	f := &ovnCleanupFixture{t: t, c: c}
	f.nb, f.nbEndpoint = newOVNTestNB(t)

	vsModel, err := ovsSwitch.FullDatabaseModel()
	require.NoError(t, err)

	vsSchema := ovsSwitch.Schema()
	vsDBModel, errs := ovsdbModel.NewDatabaseModel(vsSchema, vsModel)
	require.Empty(t, errs)

	discard := logr.Discard()
	vsDatabase := inmemory.NewDatabase(map[string]ovsdbModel.ClientDBModel{vsSchema.Name: vsModel}, &discard)
	vsServer, err := ovsdbServer.NewOvsdbServer(vsDatabase, &discard, vsDBModel)
	require.NoError(t, err)

	f.ovsSocket = filepath.Join(t.TempDir(), "ovs.sock")
	go func() { _ = vsServer.Serve("unix", f.ovsSocket) }()

	t.Cleanup(vsServer.Close)
	require.Eventually(t, vsServer.Ready, 5*time.Second, 10*time.Millisecond)

	f.ovsWrite(func(writer ovsClient.Client) []ovsdb.Operation {
		bridgeOps, err := writer.Create(&ovsSwitch.Bridge{UUID: "bridge", Name: "br-int"})
		require.NoError(t, err)

		rootOps, err := writer.Create(&ovsSwitch.OpenvSwitch{UUID: "root", ExternalIDs: map[string]string{"system-id": "chassis-local"}, Bridges: []string{"bridge"}})
		require.NoError(t, err)

		return append(bridgeOps, rootOps...)
	})

	vswitch, err := ovs.NewVSwitch("unix:" + f.ovsSocket)
	require.NoError(t, err)

	f.s = &state.State{
		DB:         &db.DB{Cluster: c},
		OS:         &sys.OS{VarDir: t.TempDir()},
		BGP:        bgp.NewServer(),
		OVN:        func() (*networkOVN.NB, *networkOVN.SB, error) { return f.nb, nil, nil },
		OVS:        func() (*ovs.VSwitch, error) { return vswitch, nil },
		Endpoints:  &endpoints.Endpoints{},
		ServerCert: func() *localtls.CertInfo { return nil },
	}

	err = c.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		globalConfig, err := clusterConfig.Load(ctx, tx)
		f.s.GlobalConfig = globalConfig

		return err
	})
	require.NoError(t, err)

	return f
}

// ovsWrite runs fn with a fresh Open_vSwitch client and applies the operations it returns, if any.
func (f *ovnCleanupFixture) ovsWrite(fn func(writer ovsClient.Client) []ovsdb.Operation) {
	f.t.Helper()

	clientModel, err := ovsSwitch.FullDatabaseModel()
	require.NoError(f.t, err)

	writer, err := ovsClient.NewOVSDBClient(clientModel, ovsClient.WithEndpoint("unix:"+f.ovsSocket))
	require.NoError(f.t, err)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	require.NoError(f.t, writer.Connect(ctx))
	defer writer.Close()

	_, err = writer.MonitorAll(ctx)
	require.NoError(f.t, err)

	ops := fn(writer)
	if len(ops) == 0 {
		return
	}

	results, err := writer.Transact(ctx, ops...)
	require.NoError(f.t, err)

	_, err = ovsdb.CheckOperationResults(results, ops)
	require.NoError(f.t, err)
}

// create adds a network record and returns its ID.
func (f *ovnCleanupFixture) create(name string, netType db.NetworkType, config map[string]string) int64 {
	f.t.Helper()

	var id int64
	err := f.c.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		var err error
		id, err = tx.CreateNetwork(ctx, api.ProjectDefaultName, name, "", netType, config)

		return err
	})
	require.NoError(f.t, err)

	return id
}

// created marks a network created on the local member.
func (f *ovnCleanupFixture) created(id int64) {
	f.t.Helper()

	err := f.c.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		return tx.NetworkNodeCreated(id)
	})
	require.NoError(f.t, err)
}

// load loads an OVN network of the default project.
func (f *ovnCleanupFixture) load(name string) *ovn {
	f.t.Helper()

	loaded, err := LoadByName(f.s, api.ProjectDefaultName, name)
	require.NoError(f.t, err)

	n, ok := loaded.(*ovn)
	require.True(f.t, ok)

	return n
}

// createOVN creates an OVN network through its driver and marks it created.
func (f *ovnCleanupFixture) createOVN(name string, config map[string]string) int64 {
	f.t.Helper()

	id := f.create(name, db.NetworkTypeOVN, config)
	require.NoError(f.t, f.load(name).Create(request.ClientTypeNormal))
	f.created(id)

	return id
}

// ovnCleanupAttachment is what the NB and OVS databases hold for one attached external interface.
type ovnCleanupAttachment struct {
	switchPort string
	port       string
	iface      string
	ifaceID    string
}

// attachment returns the NB port and OVS port and interface records of an external interface, empty when absent.
func (f *ovnCleanupFixture) attachment(lspName networkOVN.OVNSwitchPort, ifaceName string) ovnCleanupAttachment {
	f.t.Helper()

	result := ovnCleanupAttachment{}

	portUUID, err := f.nb.GetLogicalSwitchPortUUID(context.Background(), lspName)
	if err == nil {
		result.switchPort = string(portUUID)
	} else {
		require.ErrorIs(f.t, err, networkOVN.ErrNotFound)
	}

	f.ovsWrite(func(reader ovsClient.Client) []ovsdb.Operation {
		ports := []ovsSwitch.Port{}
		require.NoError(f.t, reader.List(context.Background(), &ports))

		for _, port := range ports {
			if port.Name == ifaceName {
				result.port = port.UUID
			}
		}

		ifaces := []ovsSwitch.Interface{}
		require.NoError(f.t, reader.List(context.Background(), &ifaces))

		for _, iface := range ifaces {
			if iface.Name == ifaceName {
				result.iface = iface.UUID
				result.ifaceID = iface.ExternalIDs["iface-id"]
			}
		}

		return nil
	})

	return result
}

// setIfaceID sets or, with an empty value, removes the OVN port association of an OVS interface.
func (f *ovnCleanupFixture) setIfaceID(ifaceName string, value string) {
	f.t.Helper()

	f.ovsWrite(func(writer ovsClient.Client) []ovsdb.Operation {
		iface := &ovsSwitch.Interface{Name: ifaceName}
		require.NoError(f.t, writer.Get(context.Background(), iface))

		externalIDs := maps.Clone(iface.ExternalIDs)
		if value == "" {
			delete(externalIDs, "iface-id")
		} else {
			externalIDs["iface-id"] = value
		}

		iface.ExternalIDs = externalIDs
		ops, err := writer.Where(iface).Update(iface, &iface.ExternalIDs)
		require.NoError(f.t, err)

		return ops
	})
}

// routerState returns the router's NAT rules, routes and load balancer links plus all load balancer names.
func (f *ovnCleanupFixture) routerState(routerName networkOVN.OVNRouter) []string {
	f.t.Helper()

	clientModel, err := ovnNB.FullDatabaseModel()
	require.NoError(f.t, err)

	reader, err := ovsClient.NewOVSDBClient(clientModel, ovsClient.WithEndpoint(f.nbEndpoint))
	require.NoError(f.t, err)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	require.NoError(f.t, reader.Connect(ctx))
	defer reader.Close()

	_, err = reader.MonitorAll(ctx)
	require.NoError(f.t, err)

	routers := []ovnNB.LogicalRouter{}
	require.NoError(f.t, reader.List(ctx, &routers))

	index := slices.IndexFunc(routers, func(router ovnNB.LogicalRouter) bool { return router.Name == string(routerName) })
	require.NotEqual(f.t, -1, index, "Router %q not found", routerName)

	router := routers[index]
	result := []string{}
	for _, natUUID := range router.Nat {
		nat := &ovnNB.NAT{UUID: natUUID}
		require.NoError(f.t, reader.Get(ctx, nat))
		result = append(result, fmt.Sprintf("nat %s %s %s", nat.Type, nat.ExternalIP, nat.LogicalIP))
	}

	for _, routeUUID := range router.StaticRoutes {
		route := &ovnNB.LogicalRouterStaticRoute{UUID: routeUUID}
		require.NoError(f.t, reader.Get(ctx, route))
		result = append(result, fmt.Sprintf("route %s %s", route.IPPrefix, route.Nexthop))
	}

	loadBalancers := []ovnNB.LoadBalancer{}
	require.NoError(f.t, reader.List(ctx, &loadBalancers))

	for _, loadBalancer := range loadBalancers {
		result = append(result, "lb "+loadBalancer.Name)

		if slices.Contains(router.LoadBalancer, loadBalancer.UUID) {
			result = append(result, "router-lb "+loadBalancer.Name)
		}
	}

	slices.Sort(result)

	return result
}

// TestOVNExternalInterfaceRefresh checks that a repeated setup keeps an attached external interface and only reverts new attachments.
func TestOVNExternalInterfaceRefresh(t *testing.T) {
	if os.Geteuid() != 0 {
		t.Skip("Attaching the lo interface needs root")
	}

	const lspName = networkOVN.OVNSwitchPort("incus-net1-external-n1-lo")

	tests := []struct {
		name        string
		attached    bool
		repeat      func(t *testing.T, f *ovnCleanupFixture)
		expectedErr string
	}{
		{
			name:     "update",
			attached: true,
			repeat: func(t *testing.T, f *ovnCleanupFixture) {
				config := maps.Clone(f.load("ext").Config())
				config["ipv4.dhcp"] = "false"

				err := f.load("ext").Update(api.NetworkPut{Config: config}, "", request.ClientTypeNormal)
				require.NoError(t, err)
				assert.Equal(t, "false", f.load("ext").Config()["ipv4.dhcp"])
			},
		},
		{
			name:     "recover",
			attached: true,
			repeat: func(t *testing.T, f *ovnCleanupFixture) {
				created, err := f.load("ext").RecoverCreate()
				require.NoError(t, err)
				assert.False(t, created)
			},
		},
		{
			name:     "setup-twice",
			attached: true,
			repeat: func(t *testing.T, f *ovnCleanupFixture) {
				require.NoError(t, f.load("ext").setup(true))
				require.NoError(t, f.load("ext").setup(true))
			},
		},
		{
			name:     "association-cleared",
			attached: true,
			repeat: func(t *testing.T, f *ovnCleanupFixture) {
				f.setIfaceID("lo", "")
				require.NoError(t, f.load("ext").setup(true))
			},
		},
		{
			name:     "association-other",
			attached: true,
			repeat: func(t *testing.T, f *ovnCleanupFixture) {
				f.setIfaceID("lo", "incus-net9-external-n1-lo")
				require.NoError(t, f.load("ext").setup(true))
			},
		},
		{
			name:        "failed-refresh-reused",
			attached:    true,
			expectedErr: `External interface "lo" already in use`,
		},
		{
			name:        "failed-refresh-new",
			expectedErr: `External interface "lo" already in use`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := ovnCleanupNewFixture(t)

			config := map[string]string{"network": "none", "ipv4.address": "10.32.5.1/24", "ipv6.address": "none", "bridge.mtu": "1442", "bridge.hwaddr": "00:16:3e:32:50:01"}
			if tt.attached {
				config["bridge.external_interfaces"] = "lo"
			}

			id := f.create("ext", db.NetworkTypeOVN, config)
			require.Equal(t, int64(1), id)
			f.created(id)
			require.NoError(t, f.load("ext").setup(false))

			before := f.attachment(lspName, "lo")
			if tt.attached {
				require.NotEmpty(t, before.switchPort)
				require.NotEmpty(t, before.port)
				require.NotEmpty(t, before.iface)
				require.Equal(t, string(lspName), before.ifaceID)
			} else {
				require.Equal(t, ovnCleanupAttachment{}, before)
			}

			if tt.expectedErr != "" {
				// A second entry that fails its checks makes the refresh fail after lo was handled.
				n := f.load("ext")
				n.config["bridge.external_interfaces"] = "lo,lo/lo/1"
				require.EqualError(t, n.setup(true), tt.expectedErr)
			} else {
				tt.repeat(t, f)
			}

			// A reused attachment is kept as it was, a new one is reverted.
			assert.Equal(t, before, f.attachment(lspName, "lo"))
		})
	}
}

// TestOVNChildDeleteListenerState checks that deleting a child network removes its listeners' state from its parent's router.
func TestOVNChildDeleteListenerState(t *testing.T) {
	f := ovnCleanupNewFixture(t)

	uplinkID := f.create("uplink", db.NetworkTypePhysical, map[string]string{"parent": "none", "ipv4.gateway": "198.51.100.1/24", "ipv4.ovn.ranges": "198.51.100.10-198.51.100.20", "ipv4.routes": "203.0.113.0/24", "ipv6.gateway": "none"})
	f.created(uplinkID)

	parentID := f.createOVN("parent", map[string]string{"network": "uplink", "ipv4.address": "10.20.4.1/24", "ipv4.nat": "true", "ipv6.address": "none", "bridge.mtu": "1442", "bridge.hwaddr": "00:16:3e:20:40:01"})
	require.Equal(t, int64(2), parentID)

	routerName := f.load("parent").getRouterName()

	forward := func(networkName string, listenAddress string, targetAddress string, portTarget string) {
		err := f.load(networkName).ForwardCreate(api.NetworkForwardsPost{ListenAddress: listenAddress, NetworkForwardPut: api.NetworkForwardPut{Config: map[string]string{"target_address": targetAddress}, Ports: []api.NetworkForwardPort{{Protocol: "tcp", ListenPort: "80", TargetAddress: portTarget}}}}, request.ClientTypeNormal)
		require.NoError(t, err)
	}

	loadBalancer := func(networkName string, listenAddress string, backendAddress string) {
		err := f.load(networkName).LoadBalancerCreate(api.NetworkLoadBalancersPost{ListenAddress: listenAddress, NetworkLoadBalancerPut: api.NetworkLoadBalancerPut{Backends: []api.NetworkLoadBalancerBackend{{Name: "b1", TargetAddress: backendAddress}}, Ports: []api.NetworkLoadBalancerPort{{Protocol: "tcp", ListenPort: "80", TargetBackend: []string{"b1"}}}}}, request.ClientTypeNormal)
		require.NoError(t, err)
	}

	// The parent's own listeners must survive the child's delete.
	forward("parent", "203.0.113.20", "10.20.4.5", "10.20.4.6")
	loadBalancer("parent", "203.0.113.21", "10.20.4.7")

	expected := f.routerState(routerName)
	require.Contains(t, expected, "nat dnat 203.0.113.20 10.20.4.5")
	require.Contains(t, expected, "route 203.0.113.20/32 10.20.4.1")
	require.Contains(t, expected, "route 203.0.113.21/32 10.20.4.1")
	require.Contains(t, expected, "router-lb incus-net2-lb-203.0.113.20-tcp")
	require.Contains(t, expected, "router-lb incus-net2-lb-203.0.113.21-tcp")

	childID := f.createOVN("child", map[string]string{"parent": "parent", "ipv4.address": "10.20.5.1/24", "ipv6.address": "none", "bridge.mtu": "1442"})
	require.Equal(t, int64(3), childID)

	forward("child", "203.0.113.10", "10.20.5.5", "10.20.5.6")
	loadBalancer("child", "203.0.113.11", "10.20.5.7")

	withChild := f.routerState(routerName)
	for _, entry := range []string{"nat dnat 203.0.113.10 10.20.5.5", "route 203.0.113.10/32 10.20.5.1", "route 203.0.113.11/32 10.20.5.1", "lb incus-net3-lb-203.0.113.10-tcp", "lb incus-net3-lb-203.0.113.11-tcp"} {
		require.Contains(t, withChild, entry)
	}

	require.NoError(t, f.load("child").Delete(request.ClientTypeNormal))
	assert.Equal(t, expected, f.routerState(routerName))
}

// ovnCleanupPeeringNetworks creates net1 with a logical router and either the router-less iso or, with routedPeer, net2 with a router.
func ovnCleanupPeeringNetworks(f *ovnCleanupFixture, routedPeer bool, isoRouter bool) map[string]int64 {
	f.t.Helper()

	ids := map[string]int64{}
	ids["net1"] = f.createOVN("net1", map[string]string{"network": "none", "ipv4.address": "10.20.6.1/24", "ipv6.address": "none", "bridge.mtu": "1442", "bridge.hwaddr": "00:16:3e:20:60:01"})

	if routedPeer {
		ids["net2"] = f.createOVN("net2", map[string]string{"network": "none", "ipv4.address": "10.20.8.1/24", "ipv6.address": "none", "bridge.mtu": "1442", "bridge.hwaddr": "00:16:3e:20:60:03"})

		return ids
	}

	ids["iso"] = f.create("iso", db.NetworkTypeOVN, map[string]string{"network": "none", "ipv4.address": "none", "ipv6.address": "none", "bridge.mtu": "1442", "bridge.hwaddr": "00:16:3e:20:60:02"})

	// The in-memory NB refuses the empty transaction of a router-less create, so start from the switch it leaves.
	iso := f.load("iso")
	require.NoError(f.t, f.nb.CreateLogicalSwitch(context.Background(), iso.getIntSwitchName(), false))
	require.NoError(f.t, f.nb.CreateLogicalSwitchPort(context.Background(), iso.getIntSwitchName(), iso.getIntSwitchRouterPortName(), nil, false))
	require.NoError(f.t, iso.setup(true))
	f.created(ids["iso"])

	if isoRouter {
		// A router without port addresses lets both policy writes succeed and the peering create fail.
		require.NoError(f.t, f.nb.CreateLogicalRouter(context.Background(), iso.getRouterName(), false))
		require.NoError(f.t, f.load("iso").logicalRouterPolicySetup(f.nb))
	}

	return ids
}

// peer returns a peering record, or nil when it does not exist.
func (f *ovnCleanupFixture) peer(networkID int64, name string) *dbCluster.NetworkPeer {
	f.t.Helper()

	var record *dbCluster.NetworkPeer
	var lookupErr error

	err := f.c.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		record, lookupErr = dbCluster.GetNetworkPeer(ctx, tx.Tx(), networkID, name)

		return nil
	})
	require.NoError(f.t, err)

	if lookupErr != nil {
		require.True(f.t, api.StatusErrorCheck(lookupErr, http.StatusNotFound), "Unexpected lookup error: %v", lookupErr)

		return nil
	}

	return record
}

// TestOVNPeerCreateRollback checks that a failed mutual peering create leaves both sides as they were.
func TestOVNPeerCreateRollback(t *testing.T) {
	tests := []struct {
		name        string
		first       string
		second      string
		routedPeer  bool
		isoRouter   bool
		expectedErr string
	}{
		{name: "router-first", first: "net1", second: "iso", expectedErr: "Failed applying local router security policy: object not found"},
		{name: "routerless-first", first: "iso", second: "net1", expectedErr: "Failed applying target router security policy: object not found"},
		{name: "late-failure", first: "iso", second: "net1", isoRouter: true, expectedErr: "Failed applying OVN network peering: IPs not populated for both router ports"},
		{name: "routed-pair", first: "net1", second: "net2", routedPeer: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := ovnCleanupNewFixture(t)
			ids := ovnCleanupPeeringNetworks(f, tt.routedPeer, tt.isoRouter)

			routers := []string{"net1"}
			if tt.routedPeer {
				routers = append(routers, "net2")
			} else if tt.isoRouter {
				routers = append(routers, "iso")
			}

			err := f.load(tt.first).PeerCreate(api.NetworkPeersPost{Name: "to-" + tt.second, TargetNetwork: tt.second, Type: "local"})
			require.NoError(t, err)

			pending := f.peer(ids[tt.first], "to-"+tt.second)
			require.NotNil(t, pending)
			require.False(t, pending.TargetNetworkID.Valid)
			require.Equal(t, tt.second, pending.TargetNetworkName.String)

			policies := map[string][]string{}
			for _, name := range routers {
				policies[name] = ovnTestRouterPolicies(t, f.nbEndpoint, f.load(name).getRouterName())
			}

			err = f.load(tt.second).PeerCreate(api.NetworkPeersPost{Name: "to-" + tt.first, TargetNetwork: tt.first, Type: "local"})
			if tt.expectedErr == "" {
				require.NoError(t, err)

				expectedRoutes := map[string]string{
					"net1": "10.20.8.0/24 10.20.8.1 incus-net1-lr-lrp-peer-net2",
					"net2": "10.20.6.0/24 10.20.6.1 incus-net2-lr-lrp-peer-net1",
				}

				for _, link := range [][2]string{{tt.first, tt.second}, {tt.second, tt.first}} {
					record := f.peer(ids[link[0]], "to-"+link[1])
					require.NotNil(t, record)
					assert.Equal(t, sql.NullInt64{Int64: ids[link[1]], Valid: true}, record.TargetNetworkID)
					assert.Equal(t, sql.NullString{}, record.TargetNetworkProject)
					assert.Equal(t, sql.NullString{}, record.TargetNetworkName)
					assert.Contains(t, ovnTestPeerRoutesList(t, f.nbEndpoint, f.load(link[0]).getRouterName()), expectedRoutes[link[0]])
				}

				return
			}

			require.EqualError(t, err, tt.expectedErr)
			assert.Nil(t, f.peer(ids[tt.second], "to-"+tt.first))
			assert.Equal(t, pending, f.peer(ids[tt.first], "to-"+tt.second))

			for _, name := range routers {
				assert.Equal(t, policies[name], ovnTestRouterPolicies(t, f.nbEndpoint, f.load(name).getRouterName()), "Policies of %q", name)
			}

			for _, name := range []string{"net1", "iso"} {
				used, err := f.load(name).IsUsed(false)
				require.NoError(t, err)
				assert.False(t, used, "Network %q in use", name)
			}

			// Our peers' routers get our routes, so a child create walks the peerings of net1.
			kidID := f.create("kid", db.NetworkTypeOVN, map[string]string{"parent": "net1", "ipv4.address": "10.20.7.1/24", "ipv6.address": "none", "bridge.mtu": "1442"})
			require.NoError(t, f.load("kid").Create(request.ClientTypeNormal))
			f.created(kidID)
		})
	}
}

// TestOVNPeerDeleteLeftover checks that a peering linked to a network without a logical router can be deleted from either side.
func TestOVNPeerDeleteLeftover(t *testing.T) {
	for _, link := range [][2]string{{"net1", "iso"}, {"iso", "net1"}} {
		t.Run(link[0], func(t *testing.T) {
			f := ovnCleanupNewFixture(t)
			ids := ovnCleanupPeeringNetworks(f, false, false)

			// The half-linked row a failed mutual create used to leave.
			err := f.c.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
				_, err := dbCluster.CreateNetworkPeer(ctx, tx.Tx(), dbCluster.NetworkPeer{NetworkID: ids[link[0]], Name: "to-" + link[1], Type: dbCluster.NetworkPeerTypeLocal, TargetNetworkID: sql.NullInt64{Int64: ids[link[1]], Valid: true}})

				return err
			})
			require.NoError(t, err)

			used, err := f.load(link[0]).IsUsed(false)
			require.NoError(t, err)
			require.True(t, used)

			require.NoError(t, f.load(link[0]).PeerDelete("to-"+link[1]))
			assert.Nil(t, f.peer(ids[link[0]], "to-"+link[1]))

			used, err = f.load(link[0]).IsUsed(false)
			require.NoError(t, err)
			assert.False(t, used)
		})
	}
}
