//go:build linux && cgo && !agent

package network

import (
	"context"
	"database/sql"
	"fmt"
	"net"
	"path/filepath"
	"slices"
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
	"github.com/lxc/incus/v7/internal/server/cluster/request"
	"github.com/lxc/incus/v7/internal/server/db"
	dbCluster "github.com/lxc/incus/v7/internal/server/db/cluster"
	"github.com/lxc/incus/v7/internal/server/network/acl"
	networkOVN "github.com/lxc/incus/v7/internal/server/network/ovn"
	ovnNB "github.com/lxc/incus/v7/internal/server/network/ovn/schema/ovn-nb"
	"github.com/lxc/incus/v7/internal/server/state"
	"github.com/lxc/incus/v7/internal/server/sys"
	"github.com/lxc/incus/v7/shared/api"
)

// newOVNTestNB starts an in-memory OVN northbound database and returns a client for it and its endpoint.
func newOVNTestNB(t *testing.T) (*networkOVN.NB, string) {
	t.Helper()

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

	return nb, endpoint
}

// ovnTestRouterPolicies returns the policies of a logical router as sorted "<priority> <action> <match>" strings.
func ovnTestRouterPolicies(t *testing.T, endpoint string, routerName networkOVN.OVNRouter) []string {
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

	policies := []ovnNB.LogicalRouterPolicy{}
	err = reader.List(ctx, &policies)
	require.NoError(t, err)

	policyStrings := make(map[string]string, len(policies))
	for _, policy := range policies {
		policyStrings[policy.UUID] = fmt.Sprintf("%d %s %s", policy.Priority, policy.Action, policy.Match)
	}

	found := false
	result := []string{}
	for _, router := range routers {
		if router.Name != string(routerName) {
			continue
		}

		found = true
		for _, policyUUID := range router.Policies {
			policy, ok := policyStrings[policyUUID]
			require.True(t, ok, "Router %q references missing policy %q", routerName, policyUUID)

			result = append(result, policy)
		}
	}

	require.True(t, found, "Router %q not found", routerName)
	slices.Sort(result)

	return result
}

// TestOVNChildDeleteRouterPolicies checks that a deleted child network leaves no policies on its parent's or the peers' routers.
func TestOVNChildDeleteRouterPolicies(t *testing.T) {
	// The delete removes the network's directory under INCUS_DIR.
	t.Setenv("INCUS_DIR", t.TempDir())

	c, cleanup := db.NewTestCluster(t)
	t.Cleanup(cleanup)

	ctx := context.Background()

	networks := []struct {
		name   string
		config map[string]string
	}{
		{name: "parent", config: map[string]string{"network": "none", "ipv4.address": "10.119.0.1/24", "ipv6.address": "none"}},
		{name: "child", config: map[string]string{"parent": "parent", "ipv4.address": "10.119.1.1/24", "ipv6.address": "none"}},
		{name: "sibling", config: map[string]string{"parent": "parent", "ipv4.address": "10.119.2.1/24", "ipv6.address": "none"}},
		{name: "peer1", config: map[string]string{"network": "none", "ipv4.address": "10.119.3.1/24", "ipv6.address": "none"}},
		{name: "peer2", config: map[string]string{"network": "none", "ipv4.address": "10.119.4.1/24", "ipv6.address": "none"}},
		{name: "peer3", config: map[string]string{"network": "none", "ipv4.address": "none", "ipv6.address": "none"}},
	}

	ids := map[string]int64{}
	err := c.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
		for _, network := range networks {
			id, err := tx.CreateNetwork(ctx, api.ProjectDefaultName, network.name, "", db.NetworkTypeOVN, network.config)
			if err != nil {
				return err
			}

			ids[network.name] = id
		}

		// Link peer1 and peer2 mutually; peer3 has no router and is linked only from the parent.
		for _, link := range [][2]string{{"parent", "peer1"}, {"peer1", "parent"}, {"parent", "peer2"}, {"peer2", "parent"}, {"parent", "peer3"}} {
			_, err := dbCluster.CreateNetworkPeer(ctx, tx.Tx(), dbCluster.NetworkPeer{
				NetworkID:       ids[link[0]],
				Name:            "to-" + link[1],
				Type:            dbCluster.NetworkPeerTypeLocal,
				TargetNetworkID: sql.NullInt64{Int64: ids[link[1]], Valid: true},
			})
			if err != nil {
				return err
			}
		}

		return nil
	})
	require.NoError(t, err)

	nb, endpoint := newOVNTestNB(t)

	s := &state.State{
		DB:  &db.DB{Cluster: c},
		OS:  &sys.OS{},
		BGP: &bgp.Server{},
		OVN: func() (*networkOVN.NB, *networkOVN.SB, error) { return nb, nil, nil },
	}

	loaded := map[string]*ovn{}
	for _, network := range networks {
		loadedNet, err := LoadByName(s, api.ProjectDefaultName, network.name)
		require.NoError(t, err)

		ovnNet, ok := loadedNet.(*ovn)
		require.True(t, ok)

		loaded[network.name] = ovnNet
	}

	child := loaded["child"]
	require.Equal(t, loaded["parent"].ID(), child.parentID)

	routers := []networkOVN.OVNRouter{loaded["parent"].getRouterName(), loaded["peer1"].getRouterName(), loaded["peer2"].getRouterName()}

	// The objects that the child's setup and the peerings leave, which its delete removes again.
	childRouterIP, childSubnet, err := net.ParseCIDR(child.Config()["ipv4.address"])
	require.NoError(t, err)

	childMAC, err := net.ParseMAC("00:16:3e:11:90:01")
	require.NoError(t, err)

	for _, router := range routers {
		err = nb.CreateLogicalRouter(ctx, router, false)
		require.NoError(t, err)

		err = nb.CreateLogicalRouterRoute(ctx, router, false, networkOVN.OVNRouterRoute{Prefix: *childSubnet, NextHop: childRouterIP})
		require.NoError(t, err)
	}

	err = nb.CreateLogicalRouterPort(ctx, routers[0], child.getRouterIntPortName(), childMAC, 1500, []*net.IPNet{{IP: childRouterIP, Mask: childSubnet.Mask}}, "", false)
	require.NoError(t, err)

	err = nb.CreateLogicalSwitch(ctx, child.getIntSwitchName(), false)
	require.NoError(t, err)

	childAddrSetPrefix := acl.OVNIntSwitchPortGroupAddressSetPrefix(child.ID())
	err = nb.CreateAddressSet(ctx, childAddrSetPrefix, *childSubnet)
	require.NoError(t, err)

	for _, name := range []string{"parent", "peer1", "peer2"} {
		err = loaded[name].logicalRouterPolicySetup(nb)
		require.NoError(t, err)
	}

	// A policy belongs to the child if it names the child's router port or one of its address sets.
	childTokens := []string{fmt.Sprintf("%q", child.getRouterIntPortName()), fmt.Sprintf("$%s_ip4", childAddrSetPrefix), fmt.Sprintf("$%s_ip6", childAddrSetPrefix)}
	namesChild := func(policy string) bool {
		return slices.ContainsFunc(childTokens, func(token string) bool { return strings.Contains(policy, token) })
	}

	checks := []struct {
		router        networkOVN.OVNRouter
		total         int
		childPolicies int
	}{
		{router: routers[0], total: 21, childPolicies: 5},
		{router: routers[1], total: 11, childPolicies: 2},
		{router: routers[2], total: 11, childPolicies: 2},
	}

	expected := map[networkOVN.OVNRouter][]string{}
	for _, check := range checks {
		before := ovnTestRouterPolicies(t, endpoint, check.router)
		require.Len(t, before, check.total, "Policies of router %q before the child's delete", check.router)

		expected[check.router] = slices.DeleteFunc(slices.Clone(before), namesChild)
		require.Len(t, expected[check.router], check.total-check.childPolicies, "Policies not naming the child on router %q before its delete", check.router)
	}

	err = child.Delete(request.ClientTypeNormal)
	require.NoError(t, err)

	for _, check := range checks {
		after := ovnTestRouterPolicies(t, endpoint, check.router)
		assert.Equal(t, expected[check.router], after, "Policies of router %q after the child's delete", check.router)
	}
}
