//go:build linux && cgo && !agent

package network

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/bgp"
	"github.com/lxc/incus/v7/internal/server/cluster/request"
	"github.com/lxc/incus/v7/internal/server/db"
	dbCluster "github.com/lxc/incus/v7/internal/server/db/cluster"
	"github.com/lxc/incus/v7/internal/server/endpoints"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/network/acl"
	networkOVN "github.com/lxc/incus/v7/internal/server/network/ovn"
	"github.com/lxc/incus/v7/internal/server/network/ovs"
	"github.com/lxc/incus/v7/internal/server/state"
	"github.com/lxc/incus/v7/internal/server/sys"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/logger"
	localtls "github.com/lxc/incus/v7/shared/tls"
)

// ovnAddressSetTestUUID is the volatile.uuid of the test instance c1.
const ovnAddressSetTestUUID = "6767aaaa-0000-4000-8000-000000000067"

// ovnAddressSetTest is an OVN test bed whose ACLs acl-a, acl-b and acl-c all reference the address set "web".
type ovnAddressSetTest struct {
	t        *testing.T
	c        *db.Cluster
	s        *state.State
	nb       *networkOVN.NB
	endpoint string
	setID    int64
	aclIDs   map[string]int64
	port     networkOVN.OVNSwitchPort
}

// newOVNAddressSetTest sets up the networks (name, security.acls) and, on nicNetwork, instance c1 with a running NIC eth0.
func newOVNAddressSetTest(t *testing.T, networks [][2]string, nicNetwork string, nicACLs string) *ovnAddressSetTest {
	t.Helper()

	// The delete removes the network's directory under INCUS_DIR.
	t.Setenv("INCUS_DIR", t.TempDir())

	c, cleanup := db.NewTestCluster(t)
	t.Cleanup(cleanup)

	ctx := context.Background()

	// Every ACL needs a network-specific rule too, as the in-memory server refuses an empty port group update.
	rules := []api.NetworkACLRule{
		{Action: "allow", Source: "$web", State: "enabled"},
		{Action: "allow", Source: "@internal", Protocol: "tcp", DestinationPort: "22", State: "enabled"},
	}

	var setID int64
	var aclIDs map[string]int64
	err := c.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
		ids := map[string]int64{}

		id, err := dbCluster.CreateNetworkAddressSet(ctx, tx.Tx(), dbCluster.NetworkAddressSet{Project: api.ProjectDefaultName, Name: "web", Addresses: []string{"10.67.1.20"}})
		if err != nil {
			return err
		}

		for _, name := range []string{"acl-a", "acl-b", "acl-c"} {
			ids[name], err = dbCluster.CreateNetworkACL(ctx, tx.Tx(), dbCluster.NetworkACL{Project: api.ProjectDefaultName, Name: name, Ingress: rules})
			if err != nil {
				return err
			}
		}

		for i, network := range networks {
			config := map[string]string{"network": "none", "ipv4.address": fmt.Sprintf("10.67.%d.1/24", i+1), "ipv6.address": "none", "bridge.mtu": "1442", "bridge.hwaddr": fmt.Sprintf("00:16:3e:67:00:%02x", i+1)}
			if network[1] != "" {
				config["security.acls"] = network[1]
			}

			netID, err := tx.CreateNetwork(ctx, api.ProjectDefaultName, network[0], "", db.NetworkTypeOVN, config)
			if err != nil {
				return err
			}

			err = tx.NetworkNodeCreated(netID)
			if err != nil {
				return err
			}
		}

		setID = id
		aclIDs = ids

		if nicNetwork == "" {
			return nil
		}

		instID, err := dbCluster.CreateInstance(ctx, tx.Tx(), dbCluster.Instance{Project: api.ProjectDefaultName, Name: "c1", Node: "none", Type: instancetype.Container, Architecture: 1, CreationDate: time.Now()})
		if err != nil {
			return err
		}

		err = dbCluster.CreateInstanceConfig(ctx, tx.Tx(), instID, map[string]string{"volatile.uuid": ovnAddressSetTestUUID})
		if err != nil {
			return err
		}

		nicConfig := map[string]string{"network": nicNetwork}
		if nicACLs != "" {
			nicConfig["security.acls"] = nicACLs
		}

		return dbCluster.CreateInstanceDevices(ctx, tx.Tx(), instID, map[string]dbCluster.Device{"eth0": {Name: "eth0", Type: dbCluster.TypeNIC, Config: nicConfig}})
	})
	require.NoError(t, err)

	nb, endpoint := newOVNTestNB(t)

	// Without OVS, Stop fails and Delete goes on; empty endpoints and no certificate give Update a null notifier.
	f := &ovnAddressSetTest{t: t, c: c, nb: nb, endpoint: endpoint, setID: setID, aclIDs: aclIDs}
	f.s = &state.State{
		DB:         &db.DB{Cluster: c},
		OS:         &sys.OS{},
		BGP:        bgp.NewServer(),
		OVN:        func() (*networkOVN.NB, *networkOVN.SB, error) { return nb, nil, nil },
		OVS:        func() (*ovs.VSwitch, error) { return nil, errors.New("No OVS in this test") },
		Endpoints:  &endpoints.Endpoints{},
		ServerCert: func() *localtls.CertInfo { return nil },
	}

	for _, network := range networks {
		require.NoError(t, f.load(network[0]).setup(false))
	}

	if nicNetwork != "" {
		// The running NIC: a port named and set up as InstanceDevicePortStart does it.
		n := f.load(nicNetwork)
		hwaddr, err := net.ParseMAC("00:16:3e:67:01:10")
		require.NoError(t, err)

		f.port = n.getInstanceDevicePortName(ovnAddressSetTestUUID, "eth0")
		require.NoError(t, nb.CreateLogicalSwitchPort(ctx, n.getIntSwitchName(), f.port, &networkOVN.OVNSwitchPortOpts{MAC: hwaddr, IPV4: "10.67.1.10"}, false))

		portUUID, err := nb.GetLogicalSwitchPortUUID(ctx, f.port)
		require.NoError(t, err)

		require.NoError(t, nb.UpdatePortGroupMembers(ctx, map[networkOVN.OVNPortGroup][]networkOVN.OVNSwitchPortUUID{acl.OVNIntSwitchPortGroupName(n.ID()): {portUUID}}, nil))
		require.NoError(t, acl.OVNApplyInstanceNICDefaultRules(nb, acl.OVNIntSwitchPortGroupName(n.ID()), "c1-eth0", f.port, "reject", false, "reject", false))
	}

	require.Equal(t, f.allSetRows(), f.setRows(), "Address set rows after the setup")

	return f
}

// load returns the named OVN network.
func (f *ovnAddressSetTest) load(name string) *ovn {
	f.t.Helper()

	loadedNet, err := LoadByName(f.s, api.ProjectDefaultName, name)
	require.NoError(f.t, err)

	ovnNet, ok := loadedNet.(*ovn)
	require.True(f.t, ok)

	return ovnNet
}

// allSetRows returns the names of both OVN rows of the address set "web".
func (f *ovnAddressSetTest) allSetRows() []string {
	return []string{fmt.Sprintf("incus_set%d_ip4", f.setID), fmt.Sprintf("incus_set%d_ip6", f.setID)}
}

// setRows returns the OVN rows of the address set "web" that exist.
func (f *ovnAddressSetTest) setRows() []string {
	_, setNames := ovnTestACLMatches(f.t, f.endpoint)
	rows := slices.DeleteFunc(setNames, func(name string) bool { return !slices.Contains(f.allSetRows(), name) })
	slices.Sort(rows)

	return rows
}

// ruleNamesSet reports whether an ingress rule of the ACL names the address set "web".
func (f *ovnAddressSetTest) ruleNamesSet(aclName string) bool {
	matches, _ := ovnTestACLMatches(f.t, f.endpoint)
	setNames := f.allSetRows()

	return slices.ContainsFunc(matches[string(acl.OVNACLDirectionalPortGroups(f.aclIDs[aclName]).Ingress)], func(match string) bool {
		return strings.Contains(match, "$"+setNames[0]) && strings.Contains(match, "$"+setNames[1])
	})
}

// deleteNetwork deletes the network the way the API handler does.
func (f *ovnAddressSetTest) deleteNetwork(name string) error {
	err := f.load(name).Delete(request.ClientTypeNormal)
	if err != nil {
		return err
	}

	return f.c.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		return tx.DeleteNetwork(ctx, api.ProjectDefaultName, name)
	})
}

// updateACLs sets the network's security.acls through its Update.
func (f *ovnAddressSetTest) updateACLs(name string, acls string) error {
	n := f.load(name)
	config := maps.Clone(n.Config())
	delete(config, "security.acls")
	if acls != "" {
		config["security.acls"] = acls
	}

	return n.Update(api.NetworkPut{Config: config}, "", request.ClientTypeNormal)
}

// TestOVNDeleteAddressSetsUsage checks that a network delete keeps the address sets other OVN users still need.
func TestOVNDeleteAddressSetsUsage(t *testing.T) {
	tests := []struct {
		name         string
		netA         string
		netB         string
		nicACLs      string
		survivingACL string // the ACL whose rule must still name the kept address set, if any
		thenDeleteB  bool
	}{
		{name: "shared_acl", netA: "acl-a", netB: "acl-a", survivingACL: "acl-a", thenDeleteB: true},
		{name: "other_acl_same_set", netA: "acl-a", netB: "acl-b", survivingACL: "acl-b"},
		{name: "instance_nic", netA: "acl-a", nicACLs: "acl-a", survivingACL: "acl-a"},
		{name: "last_user_duplicate_candidates", netA: "acl-a,acl-c"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			nicNetwork := ""
			if tc.nicACLs != "" {
				nicNetwork = "netB"
			}

			f := newOVNAddressSetTest(t, [][2]string{{"netA", tc.netA}, {"netB", tc.netB}}, nicNetwork, tc.nicACLs)
			assert.NoError(t, f.deleteNetwork("netA"))

			if tc.survivingACL == "" {
				assert.Empty(t, f.setRows(), "Address set rows after deleting its last user")
				return
			}

			assert.Equal(t, f.allSetRows(), f.setRows(), "Address set rows after deleting one of its users")
			assert.True(t, f.ruleNamesSet(tc.survivingACL), "The remaining user's ACL rule must still name the address set")

			if tc.thenDeleteB {
				assert.NoError(t, f.deleteNetwork("netB"))
				assert.Empty(t, f.setRows(), "Address set rows after deleting its last user")
			}
		})
	}
}

// TestOVNUpdateAddressSetsUsage checks that a network ACL change keeps the address sets its running NIC still needs.
func TestOVNUpdateAddressSetsUsage(t *testing.T) {
	t.Run("replacement", func(t *testing.T) {
		f := newOVNAddressSetTest(t, [][2]string{{"netA", "acl-a"}}, "netA", "")
		assert.NoError(t, f.updateACLs("netA", "acl-b"))

		assert.Equal(t, f.allSetRows(), f.setRows(), "Address set rows after replacing acl-a by acl-b")
		assert.True(t, f.ruleNamesSet("acl-b"), "acl-b's rule must name the address set")

		reader, err := networkOVN.NewNB(f.endpoint, "", "", "")
		require.NoError(t, err)

		portUUID, err := reader.GetLogicalSwitchPortUUID(context.Background(), f.port)
		assert.NoError(t, err)

		portGroups, err := reader.GetPortGroupsByPort(context.Background(), portUUID)
		assert.NoError(t, err)
		assert.Contains(t, portGroups, acl.OVNACLDirectionalPortGroups(f.aclIDs["acl-b"]).Ingress, "The NIC must be in acl-b's ingress port group")

		assert.NoError(t, f.updateACLs("netA", ""))
		assert.Empty(t, f.setRows(), "Address set rows after removing its last user")
	})

	t.Run("same_network_nic", func(t *testing.T) {
		f := newOVNAddressSetTest(t, [][2]string{{"netA", "acl-a"}}, "netA", "acl-b")
		ctx := context.Background()

		// Apply the NIC's own acl-b as its port start does.
		aclNets := map[string]acl.NetworkACLUsage{}
		require.NoError(t, acl.NetworkUsage(f.s, api.ProjectDefaultName, []string{"acl-b"}, aclNets))

		_, err := acl.OVNEnsureACLs(f.s, logger.AddContext(logger.Ctx{}), f.nb, api.ProjectDefaultName, f.aclIDs, aclNets, []string{"acl-b"}, false)
		require.NoError(t, err)

		portUUID, err := f.nb.GetLogicalSwitchPortUUID(ctx, f.port)
		require.NoError(t, err)

		portGroups := acl.OVNACLDirectionalPortGroups(f.aclIDs["acl-b"])
		require.NoError(t, f.nb.UpdatePortGroupMembers(ctx, map[networkOVN.OVNPortGroup][]networkOVN.OVNSwitchPortUUID{portGroups.Ingress: {portUUID}, portGroups.Egress: {portUUID}, portGroups.All: {portUUID}}, nil))

		assert.NoError(t, f.updateACLs("netA", ""))

		assert.Equal(t, f.allSetRows(), f.setRows(), "Address set rows after removing acl-a from the network")
		assert.True(t, f.ruleNamesSet("acl-b"), "The NIC's acl-b rule must still name the address set")
	})
}
