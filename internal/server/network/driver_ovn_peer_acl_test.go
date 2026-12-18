//go:build linux && cgo && !agent

package network

import (
	"context"
	"database/sql"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	ovsClient "github.com/ovn-kubernetes/libovsdb/client"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/bgp"
	"github.com/lxc/incus/v7/internal/server/cluster/request"
	"github.com/lxc/incus/v7/internal/server/db"
	dbCluster "github.com/lxc/incus/v7/internal/server/db/cluster"
	"github.com/lxc/incus/v7/internal/server/endpoints"
	"github.com/lxc/incus/v7/internal/server/network/acl"
	networkOVN "github.com/lxc/incus/v7/internal/server/network/ovn"
	ovnNB "github.com/lxc/incus/v7/internal/server/network/ovn/schema/ovn-nb"
	"github.com/lxc/incus/v7/internal/server/state"
	"github.com/lxc/incus/v7/internal/server/sys"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/logger"
	localtls "github.com/lxc/incus/v7/shared/tls"
)

// ovnTestRouteSetPattern matches a network's route address set reference in an ACL match.
var ovnTestRouteSetPattern = regexp.MustCompile(`\$incus_net(\d+)_routes_ip([46])`)

// ovnTestACLMatches returns the ACL matches of every port group and the names of all address sets.
func ovnTestACLMatches(t *testing.T, endpoint string) (map[string][]string, []string) {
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

	portGroups := []ovnNB.PortGroup{}
	err = reader.List(ctx, &portGroups)
	require.NoError(t, err)

	acls := []ovnNB.ACL{}
	err = reader.List(ctx, &acls)
	require.NoError(t, err)

	addressSets := []ovnNB.AddressSet{}
	err = reader.List(ctx, &addressSets)
	require.NoError(t, err)

	aclMatches := make(map[string]string, len(acls))
	for _, ovnACL := range acls {
		aclMatches[ovnACL.UUID] = ovnACL.Match
	}

	matches := make(map[string][]string, len(portGroups))
	for _, portGroup := range portGroups {
		matches[portGroup.Name] = []string{}
		for _, aclUUID := range portGroup.ACLs {
			match, ok := aclMatches[aclUUID]
			require.True(t, ok, "Port group %q references missing ACL %q", portGroup.Name, aclUUID)

			matches[portGroup.Name] = append(matches[portGroup.Name], match)
		}
	}

	setNames := make([]string, 0, len(addressSets))
	for _, addressSet := range addressSets {
		setNames = append(setNames, addressSet.Name)
	}

	return matches, setNames
}

// TestOVNPeerACLRouterMembers checks that ACLs selecting a peer follow networks joining and leaving the peer's router.
func TestOVNPeerACLRouterMembers(t *testing.T) {
	// The delete removes the network's directory under INCUS_DIR.
	t.Setenv("INCUS_DIR", t.TempDir())

	c, cleanup := db.NewTestCluster(t)
	t.Cleanup(cleanup)

	ctx := context.Background()

	netConfig := func(subnet string, hwaddr string, extra map[string]string) map[string]string {
		config := map[string]string{"ipv4.address": subnet, "ipv6.address": "none", "bridge.mtu": "1442", "bridge.hwaddr": hwaddr}
		maps.Copy(config, extra)

		return config
	}

	ownerConfig := map[string]string{"network": "none"}
	childOfB := map[string]string{"parent": "netB"}

	// The peers' own networks live in another project than the owners they target.
	networks := []struct {
		project string
		name    string
		config  map[string]string
	}{
		{project: "p2", name: "netA", config: netConfig("10.203.1.1/24", "00:16:3e:20:30:01", map[string]string{"network": "none", "security.acls": "aaa-broken,aclB,aclC"})},
		{project: "p2", name: "netA2", config: netConfig("10.203.2.1/24", "00:16:3e:20:30:02", map[string]string{"network": "none", "security.acls": "aclB2"})},
		{project: api.ProjectDefaultName, name: "netB", config: netConfig("10.203.10.1/24", "00:16:3e:20:30:10", ownerConfig)},
		{project: api.ProjectDefaultName, name: "netC", config: netConfig("10.203.20.1/24", "00:16:3e:20:30:20", ownerConfig)},
		{project: api.ProjectDefaultName, name: "netX", config: netConfig("10.203.30.1/24", "00:16:3e:20:30:30", ownerConfig)},
	}

	internalRule := api.NetworkACLRule{Action: "allow", Source: "@internal", Protocol: "tcp", DestinationPort: "22", State: "enabled"}
	peerRule := func(subject string) api.NetworkACLRule {
		return api.NetworkACLRule{Action: "allow", Source: subject, State: "enabled"}
	}

	// Every ACL has a network-specific rule, as the in-memory server refuses an empty port group update.
	acls := []dbCluster.NetworkACL{
		{Project: "p2", Name: "aaa-broken", Ingress: []api.NetworkACLRule{peerRule("@netA/to-b"), peerRule("@netA/to-x"), internalRule}},
		{Project: "p2", Name: "aclB", Ingress: []api.NetworkACLRule{peerRule("@netA/to-b"), peerRule("@netA/to-c"), internalRule}},
		{Project: "p2", Name: "aclB2", Ingress: []api.NetworkACLRule{internalRule}, Egress: []api.NetworkACLRule{{Action: "allow", Destination: "@netA2/to-b", State: "enabled"}}},
		{Project: "p2", Name: "aclC", Ingress: []api.NetworkACLRule{peerRule("@netA/to-c"), internalRule}},
		{Project: "p2", Name: "aclUnused", Ingress: []api.NetworkACLRule{peerRule("@netA/to-b"), internalRule}},
	}

	// The broken ACL is processed first, so a stop at its failure would leave the healthy ones stale.
	require.Less(t, "aaa-broken", "aclB")

	var ids map[string]int64
	var aclIDs map[string]int64
	err := c.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
		attemptIDs := map[string]int64{}
		attemptACLIDs := map[string]int64{}

		projectID, err := dbCluster.CreateProject(ctx, tx.Tx(), dbCluster.Project{Name: "p2"})
		if err != nil {
			return err
		}

		err = dbCluster.CreateProjectConfig(ctx, tx.Tx(), projectID, map[string]string{"features.networks": "true"})
		if err != nil {
			return err
		}

		for _, network := range networks {
			id, err := tx.CreateNetwork(ctx, network.project, network.name, "", db.NetworkTypeOVN, network.config)
			if err != nil {
				return err
			}

			attemptIDs[network.name] = id
		}

		for _, link := range [][3]string{{"netA", "to-b", "netB"}, {"netA", "to-c", "netC"}, {"netA", "to-x", "netX"}, {"netA2", "to-b", "netB"}, {"netB", "to-a", "netA"}, {"netB", "to-a2", "netA2"}, {"netC", "to-a", "netA"}, {"netX", "to-a", "netA"}} {
			_, err := dbCluster.CreateNetworkPeer(ctx, tx.Tx(), dbCluster.NetworkPeer{
				NetworkID:       attemptIDs[link[0]],
				Name:            link[1],
				Type:            dbCluster.NetworkPeerTypeLocal,
				TargetNetworkID: sql.NullInt64{Int64: attemptIDs[link[2]], Valid: true},
			})
			if err != nil {
				return err
			}
		}

		for _, networkACL := range acls {
			id, err := dbCluster.CreateNetworkACL(ctx, tx.Tx(), networkACL)
			if err != nil {
				return err
			}

			attemptACLIDs[networkACL.Name] = id
		}

		ids = attemptIDs
		aclIDs = attemptACLIDs

		return nil
	})
	require.NoError(t, err)

	nb, endpoint := newOVNTestNB(t)

	// Empty endpoints, no server certificate and no cluster give the update a null notifier.
	s := &state.State{
		DB:         &db.DB{Cluster: c},
		OS:         &sys.OS{},
		BGP:        bgp.NewServer(),
		OVN:        func() (*networkOVN.NB, *networkOVN.SB, error) { return nb, nil, nil },
		Endpoints:  &endpoints.Endpoints{},
		ServerCert: func() *localtls.CertInfo { return nil },
	}

	load := func(project string, name string) *ovn {
		loadedNet, err := LoadByName(s, project, name)
		require.NoError(t, err)

		ovnNet, ok := loadedNet.(*ovn)
		require.True(t, ok)

		return ovnNet
	}

	createNetwork := func(name string, config map[string]string) {
		var networkID int64
		err := c.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
			id, err := tx.CreateNetwork(ctx, api.ProjectDefaultName, name, "", db.NetworkTypeOVN, config)
			if err != nil {
				return err
			}

			networkID = id

			return nil
		})
		require.NoError(t, err)

		ids[name] = networkID
	}

	// created reports whether a network is listed as created, the view the ACL compilation reads.
	created := func(name string) bool {
		var found bool
		err := c.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
			networks, err := tx.GetCreatedNetworksByProject(ctx, api.ProjectDefaultName)
			if err != nil {
				return err
			}

			_, found = networks[ids[name]]

			return nil
		})
		require.NoError(t, err)

		return found
	}

	// The owners' setup applies netA's and netA2's ACLs.
	for _, network := range networks {
		err = load(network.project, network.name).setup(false)
		require.NoError(t, err)
	}

	// A child's row is created only before its own creation, as a created sibling always has its switch.
	createNetwork("childOld", netConfig("10.203.11.1/24", "00:16:3e:20:30:11", childOfB))
	err = load(api.ProjectDefaultName, "childOld").Create(request.ClientTypeNormal)
	require.NoError(t, err)

	createNetwork("childMove", netConfig("10.203.12.1/24", "00:16:3e:20:30:12", childOfB))
	err = load(api.ProjectDefaultName, "childMove").Create(request.ClientTypeNormal)
	require.NoError(t, err)

	// The baseline compilation of the used ACLs, with both children in the database.
	for _, aclName := range []string{"aaa-broken", "aclB", "aclB2", "aclC"} {
		usage := map[string]acl.NetworkACLUsage{}
		err = acl.NetworkUsage(s, "p2", []string{aclName}, usage)
		require.NoError(t, err)

		_, err = acl.OVNEnsureACLs(s, logger.AddContext(logger.Ctx{}), nb, "p2", aclIDs, usage, []string{aclName}, true)
		require.NoError(t, err)
	}

	// The broken ACL can no longer compile once its other peer lost its target.
	err = c.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
		peer, err := dbCluster.GetNetworkPeer(ctx, tx.Tx(), ids["netA"], "to-x")
		if err != nil {
			return err
		}

		peer.TargetNetworkID = sql.NullInt64{}

		return dbCluster.UpdateNetworkPeer(ctx, tx.Tx(), ids["netA"], "to-x", *peer)
	})
	require.NoError(t, err)

	members := map[string][]string{"netB": {"netB", "childOld", "childMove"}, "netC": {"netC"}}
	targets := func(owner string) string {
		netIDs := []int64{}
		for _, name := range members[owner] {
			netIDs = append(netIDs, ids[name])
		}

		slices.Sort(netIDs)

		return fmt.Sprint(netIDs)
	}

	// peerTargets returns the network IDs named by each peer rule of an ACL's port group, one sorted list per rule.
	peerTargets := func(label string, matches map[string][]string, sets []string, aclName string, direction string) []string {
		result := []string{}
		for _, match := range matches[fmt.Sprintf("incus_acl%d_%s", aclIDs[aclName], direction)] {
			references := ovnTestRouteSetPattern.FindAllStringSubmatch(match, -1)
			if len(references) == 0 {
				continue
			}

			families := map[string][]int64{"4": {}, "6": {}}
			for _, reference := range references {
				assert.Contains(t, sets, strings.TrimPrefix(reference[0], "$"), "%s: ACL %q names a missing address set", label, aclName)

				netID, err := strconv.ParseInt(reference[1], 10, 64)
				require.NoError(t, err)

				families[reference[2]] = append(families[reference[2]], netID)
			}

			slices.Sort(families["4"])
			slices.Sort(families["6"])
			assert.Equal(t, families["4"], families["6"], "%s: ACL %q names different networks per family", label, aclName)

			result = append(result, fmt.Sprint(families["4"]))
		}

		slices.Sort(result)

		return result
	}

	check := func(label string) {
		matches, sets := ovnTestACLMatches(t, endpoint)

		aclBTargets := []string{targets("netB"), targets("netC")}
		slices.Sort(aclBTargets)

		assert.Equal(t, aclBTargets, peerTargets(label, matches, sets, "aclB", "ingress"), "%s: aclB", label)
		assert.Equal(t, []string{targets("netB")}, peerTargets(label, matches, sets, "aclB2", "egress"), "%s: aclB2", label)
		assert.Equal(t, []string{targets("netC")}, peerTargets(label, matches, sets, "aclC", "ingress"), "%s: aclC", label)

		for portGroup := range matches {
			assert.False(t, strings.HasPrefix(portGroup, fmt.Sprintf("incus_acl%d_", aclIDs["aclUnused"])), "%s: unused ACL has port group %q", label, portGroup)
		}
	}

	check("baseline")
	require.False(t, t.Failed(), "Baseline compilation")

	// A child joins on a standalone server, where its row is already created.
	createNetwork("childNew", netConfig("10.203.13.1/24", "00:16:3e:20:30:13", childOfB))
	err = load(api.ProjectDefaultName, "childNew").Create(request.ClientTypeNormal)
	require.NoError(t, err)

	members["netB"] = append(members["netB"], "childNew")
	check("create")

	// A child joins on a cluster, where its row is marked created only after every member created it.
	createNetwork("childClu", netConfig("10.203.14.1/24", "00:16:3e:20:30:14", childOfB))
	err = c.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
		return tx.NetworkErrored(api.ProjectDefaultName, "childClu")
	})
	require.NoError(t, err)

	err = load(api.ProjectDefaultName, "childClu").Create(request.ClientTypeNormal)
	require.NoError(t, err)
	require.False(t, created("childClu"), "The clustered child must not be listed as created yet")

	members["netB"] = append(members["netB"], "childClu")
	check("clustered create")

	err = c.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
		return tx.NetworkCreated(api.ProjectDefaultName, "childClu")
	})
	require.NoError(t, err)

	// A child leaves while its row still exists, as the handler removes it after the driver.
	err = load(api.ProjectDefaultName, "childOld").Delete(request.ClientTypeNormal)
	require.NoError(t, err)
	require.True(t, created("childOld"), "The deleted child's row must still exist")

	members["netB"] = slices.DeleteFunc(members["netB"], func(name string) bool { return name == "childOld" })
	check("delete")

	err = c.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
		return tx.DeleteNetwork(ctx, api.ProjectDefaultName, "childOld")
	})
	require.NoError(t, err)

	// A child moves to another peered owner; its local status must be created for the update to apply.
	err = c.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
		return tx.NetworkNodeCreated(ids["childMove"])
	})
	require.NoError(t, err)

	childMove := load(api.ProjectDefaultName, "childMove")
	newConfig := maps.Clone(childMove.Config())
	newConfig["parent"] = "netC"

	err = childMove.Update(api.NetworkPut{Config: newConfig}, "", request.ClientTypeNormal)
	require.NoError(t, err)

	members["netB"] = slices.DeleteFunc(members["netB"], func(name string) bool { return name == "childMove" })
	members["netC"] = append(members["netC"], "childMove")
	check("re-parent")
}
