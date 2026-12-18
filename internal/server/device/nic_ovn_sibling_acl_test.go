//go:build linux && cgo && !agent

package device

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net"
	"path/filepath"
	"slices"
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
	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/internal/server/endpoints"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/network"
	"github.com/lxc/incus/v7/internal/server/network/acl"
	networkOVN "github.com/lxc/incus/v7/internal/server/network/ovn"
	ovnNB "github.com/lxc/incus/v7/internal/server/network/ovn/schema/ovn-nb"
	"github.com/lxc/incus/v7/internal/server/network/ovs"
	"github.com/lxc/incus/v7/internal/server/state"
	"github.com/lxc/incus/v7/internal/server/sys"
	"github.com/lxc/incus/v7/shared/api"
	localtls "github.com/lxc/incus/v7/shared/tls"
)

// ovnSiblingUUID is the volatile.uuid of the test instance c1.
const ovnSiblingUUID = "23923900-0000-4000-8000-000000000239"

// ovnSiblingInstance is instance c1 during an edit: its in-memory devices are the proposed ones, its record the old ones.
type ovnSiblingInstance struct {
	instance.Instance

	id      int
	devices deviceConfig.Devices
}

// Name returns the instance name.
func (i *ovnSiblingInstance) Name() string { return "c1" }

// ID returns the instance ID.
func (i *ovnSiblingInstance) ID() int { return i.id }

// Project returns the instance project.
func (i *ovnSiblingInstance) Project() api.Project { return api.Project{Name: api.ProjectDefaultName} }

// Type returns the instance type.
func (i *ovnSiblingInstance) Type() instancetype.Type { return instancetype.Container }

// LocalConfig returns the instance config.
func (i *ovnSiblingInstance) LocalConfig() map[string]string {
	return map[string]string{"volatile.uuid": ovnSiblingUUID}
}

// ExpandedConfig returns the expanded instance config.
func (i *ovnSiblingInstance) ExpandedConfig() map[string]string { return map[string]string{} }

// ExpandedDevices returns the devices being applied.
func (i *ovnSiblingInstance) ExpandedDevices() deviceConfig.Devices { return i.devices }

// LocalDevices returns the devices being applied.
func (i *ovnSiblingInstance) LocalDevices() deviceConfig.Devices { return i.devices }

// DeviceEventHandler accepts the NIC link events of a running instance.
func (i *ovnSiblingInstance) DeviceEventHandler(*deviceConfig.RunConfig) error { return nil }

// ovnSiblingNIC is a NIC of the test instance: its network and, when set, its ACLs.
type ovnSiblingNIC struct {
	network  string
	acls     string
	priority string
}

// ovnSiblingTest is the test bed: the database, the in-memory OVN northbound database and the instance.
type ovnSiblingTest struct {
	t        *testing.T
	s        *state.State
	nb       *networkOVN.NB
	endpoint string
	inst     *ovnSiblingInstance
	netIDs   map[string]int64
	aclIDs   map[string]int64
	setIDs   map[string]int64
	ports    map[string]networkOVN.OVNSwitchPort
}

// ovnSiblingAddresses holds the static addresses of each NIC (dynamic ones need ovn-northd).
var ovnSiblingAddresses = map[string][3]string{
	"eth0": {"00:16:3e:23:90:10", "10.239.1.10", "fd42:239:1::10"},
	"eth1": {"00:16:3e:23:90:11", "10.239.2.11", "fd42:239:2::11"},
	"eth2": {"00:16:3e:23:90:12", "10.239.3.12", "fd42:239:3::12"},
}

// ovnSiblingDevices returns the NIC devices for the given NICs.
func ovnSiblingDevices(nics map[string]ovnSiblingNIC) deviceConfig.Devices {
	devices := deviceConfig.Devices{}
	for name, nic := range nics {
		addresses := ovnSiblingAddresses[name]

		// Every NIC has a QoS limit: the in-memory server refuses the empty QoS transaction of a NIC without one.
		config := deviceConfig.Device{"type": "nic", "network": nic.network, "hwaddr": addresses[0], "ipv4.address": addresses[1], "ipv6.address": addresses[2], "limits.egress": "10Mbit"}
		if nic.acls != "" {
			config["security.acls"] = nic.acls
		}

		if nic.priority != "" {
			config["limits.priority"] = nic.priority
		}

		devices[name] = config
	}

	return devices
}

// newOVNSiblingTest creates the networks, ACLs and address sets, and instance c1 running with the old NICs.
func newOVNSiblingTest(t *testing.T, old map[string]ovnSiblingNIC) *ovnSiblingTest {
	t.Helper()

	t.Setenv("INCUS_DIR", t.TempDir())

	c, cleanup := db.NewTestCluster(t)
	t.Cleanup(cleanup)

	ctx := context.Background()
	oldDevices := ovnSiblingDevices(old)

	// Every ACL has a rule without a set too, as the in-memory server refuses an empty port group update.
	aclRules := map[string][]api.NetworkACLRule{
		"acl-new":   {{Action: "allow", Source: "$web", State: "enabled"}, {Action: "allow", Source: "@internal", Protocol: "tcp", DestinationPort: "22", State: "enabled"}, {Action: "allow", Source: "acl-peer", Protocol: "tcp", DestinationPort: "25", State: "enabled"}},
		"acl-peer":  {{Action: "allow", Source: "@internal", Protocol: "tcp", DestinationPort: "26", State: "enabled"}},
		"acl-old":   {{Action: "allow", Source: "$web,$legacy", State: "enabled"}, {Action: "allow", Source: "@internal", Protocol: "tcp", DestinationPort: "22", State: "enabled"}},
		"acl-other": {{Action: "allow", Source: "@internal", Protocol: "tcp", DestinationPort: "23", State: "enabled"}},
		"acl-b":     {{Action: "drop", Source: "$bset", State: "enabled"}, {Action: "allow", Source: "@internal", Protocol: "tcp", DestinationPort: "24", State: "enabled"}},
	}

	f := &ovnSiblingTest{t: t, netIDs: map[string]int64{}, aclIDs: map[string]int64{}, setIDs: map[string]int64{}, ports: map[string]networkOVN.OVNSwitchPort{}}

	var instID int64
	err := c.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
		for i, name := range []string{"web", "legacy", "bset"} {
			id, err := dbCluster.CreateNetworkAddressSet(ctx, tx.Tx(), dbCluster.NetworkAddressSet{Project: api.ProjectDefaultName, Name: name, Addresses: []string{fmt.Sprintf("10.239.9.%d", i+1)}})
			if err != nil {
				return err
			}

			f.setIDs[name] = id
		}

		for name, rules := range aclRules {
			id, err := dbCluster.CreateNetworkACL(ctx, tx.Tx(), dbCluster.NetworkACL{Project: api.ProjectDefaultName, Name: name, Ingress: rules})
			if err != nil {
				return err
			}

			f.aclIDs[name] = id
		}

		for i, name := range []string{"ovn1", "ovn2", "ovn3"} {
			netID, err := tx.CreateNetwork(ctx, api.ProjectDefaultName, name, "", db.NetworkTypeOVN, map[string]string{"network": "none", "ipv4.address": fmt.Sprintf("10.239.%d.1/24", i+1), "ipv6.address": fmt.Sprintf("fd42:239:%d::1/64", i+1), "bridge.mtu": "1442", "bridge.hwaddr": fmt.Sprintf("00:16:3e:23:90:0%d", i+1)})
			if err != nil {
				return err
			}

			err = tx.NetworkNodeCreated(netID)
			if err != nil {
				return err
			}
		}

		// A bridge network: ACLs of its NICs do not use OVN.
		netID, err := tx.CreateNetwork(ctx, api.ProjectDefaultName, "br0", "", db.NetworkTypeBridge, map[string]string{"ipv4.address": "10.239.4.1/24", "ipv6.address": "none"})
		if err != nil {
			return err
		}

		err = tx.NetworkNodeCreated(netID)
		if err != nil {
			return err
		}

		instID, err = dbCluster.CreateInstance(ctx, tx.Tx(), dbCluster.Instance{Project: api.ProjectDefaultName, Name: "c1", Node: "none", Type: instancetype.Container, Architecture: 1, CreationDate: time.Now()})
		if err != nil {
			return err
		}

		err = dbCluster.CreateInstanceConfig(ctx, tx.Tx(), instID, map[string]string{"volatile.uuid": ovnSiblingUUID})
		if err != nil {
			return err
		}

		rows := map[string]dbCluster.Device{}
		for name, config := range oldDevices {
			rowConfig := config.Clone()
			delete(rowConfig, "type")
			rows[name] = dbCluster.Device{Name: name, Type: dbCluster.TypeNIC, Config: rowConfig}
		}

		return dbCluster.CreateInstanceDevices(ctx, tx.Tx(), instID, rows)
	})
	require.NoError(t, err)

	f.nb, f.endpoint = newOVNSiblingNB(t)

	// Without OVS, nothing reaches the host; empty endpoints and no certificate keep the network calls local.
	f.s = &state.State{
		DB:         &db.DB{Cluster: c},
		OS:         &sys.OS{},
		BGP:        bgp.NewServer(),
		OVN:        func() (*networkOVN.NB, *networkOVN.SB, error) { return f.nb, nil, nil },
		OVS:        func() (*ovs.VSwitch, error) { return nil, errors.New("No OVS in this test") },
		Endpoints:  &endpoints.Endpoints{},
		ServerCert: func() *localtls.CertInfo { return nil },
	}

	for _, name := range []string{"ovn1", "ovn2", "ovn3"} {
		n, err := network.LoadByName(f.s, api.ProjectDefaultName, name)
		require.NoError(t, err)
		require.NoError(t, n.Create(request.ClientTypeNormal))
		f.netIDs[name] = n.ID()
	}

	// The instance runs: each OVN NIC's port is started with its old config, as nicOVN.Start does.
	f.inst = &ovnSiblingInstance{id: int(instID), devices: oldDevices}
	for _, entry := range oldDevices.Sorted() {
		f.startPort(entry.Name, entry.Config)
	}

	return f
}

// newOVNSiblingNB starts an in-memory OVN northbound database and returns a client for it and its endpoint.
func newOVNSiblingNB(t *testing.T) (*networkOVN.NB, string) {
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

// load returns the NIC device of the instance, validated as for the edit.
func (f *ovnSiblingTest) load(name string, config deviceConfig.Device) *nicOVN {
	f.t.Helper()

	dev, err := New(f.inst, f.s, name, config.Clone(), false, func() map[string]string { return map[string]string{} }, func(map[string]string) error { return nil })
	require.NoError(f.t, err)

	ovnDev, ok := dev.(*nicOVN)
	require.True(f.t, ok)

	return ovnDev
}

// primeACLFree gives an ACL-free NIC default rules to clear: the in-memory server refuses the empty transaction of
// clearing absent ones (a real ovsdb-server accepts it).
func (f *ovnSiblingTest) primeACLFree(name string, config deviceConfig.Device) {
	f.t.Helper()

	if config["security.acls"] != "" {
		return
	}

	netID := f.netIDs[config["network"]]
	portName := networkOVN.OVNSwitchPort(fmt.Sprintf("incus-net%d-instance-%s-%s", netID, ovnSiblingUUID, name))
	require.NoError(f.t, acl.OVNApplyInstanceNICDefaultRules(f.nb, acl.OVNIntSwitchPortGroupName(netID), "test", portName, "reject", false, "reject", false))
}

// startPort starts an OVN NIC's port the way nicOVN.Start does.
func (f *ovnSiblingTest) startPort(name string, config deviceConfig.Device) {
	f.t.Helper()

	if config["network"] == "br0" {
		return
	}

	dev := f.load(name, config)
	f.primeACLFree(name, config)

	port, _, err := dev.network.InstanceDevicePortStart(&network.OVNInstanceNICSetupOpts{
		InstanceUUID: ovnSiblingUUID,
		DNSName:      f.inst.Name(),
		DeviceName:   name,
		DeviceConfig: nicNormalizedAddressConfig(dev.config),
	}, nil)
	require.NoError(f.t, err)

	f.ports[name] = port
}

// update applies the proposed NICs as devicesUpdate's update loop does: in-memory first, then each changed OVN NIC in
// order. With only set, it stops after updating those NICs.
func (f *ovnSiblingTest) update(proposed map[string]ovnSiblingNIC, running bool, only ...string) {
	f.t.Helper()

	oldDevices := f.inst.devices
	f.inst.devices = ovnSiblingDevices(proposed)

	for _, entry := range f.inst.devices.Sorted() {
		// A bridge NIC's update does not touch OVN.
		if entry.Config["network"] == "br0" || oldDevices[entry.Name] == nil || maps.Equal(oldDevices[entry.Name], entry.Config) {
			continue
		}

		if len(only) > 0 && !slices.Contains(only, entry.Name) {
			continue
		}

		dev := f.load(entry.Name, entry.Config)
		f.primeACLFree(entry.Name, entry.Config)
		require.NoError(f.t, dev.Update(oldDevices, running), "Update of %s", entry.Name)
	}
}

// state reads the OVN port groups (name -> member port UUIDs) and address sets with a fresh client.
func (f *ovnSiblingTest) state() (map[string][]string, []string) {
	f.t.Helper()

	clientModel, err := ovnNB.FullDatabaseModel()
	require.NoError(f.t, err)

	reader, err := ovsClient.NewOVSDBClient(clientModel, ovsClient.WithEndpoint(f.endpoint))
	require.NoError(f.t, err)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	require.NoError(f.t, reader.Connect(ctx))
	defer reader.Close()

	_, err = reader.MonitorAll(ctx)
	require.NoError(f.t, err)

	portGroups := []ovnNB.PortGroup{}
	require.NoError(f.t, reader.List(ctx, &portGroups))

	addressSets := []ovnNB.AddressSet{}
	require.NoError(f.t, reader.List(ctx, &addressSets))

	groups := map[string][]string{}
	for _, portGroup := range portGroups {
		groups[portGroup.Name] = portGroup.Ports
	}

	sets := []string{}
	for _, addressSet := range addressSets {
		sets = append(sets, addressSet.Name)
	}

	return groups, sets
}

// requireACL checks whether the ACL's port groups exist, and that the NIC's port (if any) is in the applied ones.
func (f *ovnSiblingTest) requireACL(aclName string, present bool, nicName string, networkName string) {
	f.t.Helper()

	groups, _ := f.state()
	aclID := f.aclIDs[aclName]
	directional := acl.OVNACLDirectionalPortGroups(aclID)
	names := []networkOVN.OVNPortGroup{directional.Ingress, directional.Egress, directional.All}
	if networkName != "" {
		names = append(names, acl.OVNACLNetworkPortGroupName(aclID, f.netIDs[networkName]))
	}

	for i, name := range names {
		ports, found := groups[string(name)]
		if !present {
			assert.False(f.t, found, "Port group %s of %s should be deleted", name, aclName)
			continue
		}

		// The NIC's port is a member of the directional groups (default reject both ways), not of the network one.
		if !assert.True(f.t, found, "Port group %s of %s is gone", name, aclName) || nicName == "" || i > 2 {
			continue
		}

		portUUID, err := f.nb.GetLogicalSwitchPortUUID(context.Background(), f.ports[nicName])
		require.NoError(f.t, err)
		assert.Contains(f.t, ports, string(portUUID), "Port group %s of %s should hold %s's port", name, aclName, nicName)
	}
}

// requireNetworkGroup checks whether the ACL's port group for the network exists.
func (f *ovnSiblingTest) requireNetworkGroup(aclName string, networkName string, present bool) {
	f.t.Helper()

	groups, _ := f.state()
	name := acl.OVNACLNetworkPortGroupName(f.aclIDs[aclName], f.netIDs[networkName])
	_, found := groups[string(name)]
	assert.Equal(f.t, present, found, "Port group %s of %s for %s present", name, aclName, networkName)
}

// requireSet checks whether both OVN rows of the address set exist.
func (f *ovnSiblingTest) requireSet(setName string, present bool) {
	f.t.Helper()

	_, sets := f.state()
	for _, family := range []string{"ip4", "ip6"} {
		row := fmt.Sprintf("incus_set%d_%s", f.setIDs[setName], family)
		if present {
			assert.Contains(f.t, sets, row, "Address set %s is gone", setName)
		} else {
			assert.NotContains(f.t, sets, row, "Address set %s should be deleted", setName)
		}
	}
}

// TestOVNNICSiblingACLCleanup checks that one NIC's OVN cleanups keep what another NIC of the same edit uses.
func TestOVNNICSiblingACLCleanup(t *testing.T) {
	t.Run("eth1-drops-acl", func(t *testing.T) {
		f := newOVNSiblingTest(t, map[string]ovnSiblingNIC{"eth0": {network: "ovn1"}, "eth1": {network: "ovn2", acls: "acl-old"}})
		f.update(map[string]ovnSiblingNIC{"eth0": {network: "ovn1", acls: "acl-new"}, "eth1": {network: "ovn2"}}, true)

		f.requireACL("acl-new", true, "eth0", "ovn1")
		f.requireSet("web", true)

		// acl-new's rules name acl-peer: its groups stay too.
		f.requireACL("acl-peer", true, "", "")

		// What only eth1 used is still deleted.
		f.requireACL("acl-old", false, "", "ovn2")
		f.requireSet("legacy", false)
	})

	t.Run("eth1-swaps-acl", func(t *testing.T) {
		f := newOVNSiblingTest(t, map[string]ovnSiblingNIC{"eth0": {network: "ovn1"}, "eth1": {network: "ovn2", acls: "acl-old"}})
		f.update(map[string]ovnSiblingNIC{"eth0": {network: "ovn1", acls: "acl-new"}, "eth1": {network: "ovn2", acls: "acl-other"}}, true)

		f.requireACL("acl-new", true, "eth0", "ovn1")
		f.requireSet("web", true)
		f.requireACL("acl-other", true, "eth1", "ovn2")
		f.requireACL("acl-old", false, "", "ovn2")
		f.requireSet("legacy", false)
	})

	t.Run("eth1-acl-free-change", func(t *testing.T) {
		f := newOVNSiblingTest(t, map[string]ovnSiblingNIC{"eth0": {network: "ovn1"}, "eth1": {network: "ovn2"}})

		// A set no ACL in use names, left in OVN: the sweep still removes it.
		_, ipNet, err := net.ParseCIDR("10.239.9.2/32")
		require.NoError(t, err)
		require.NoError(t, f.nb.CreateAddressSet(context.Background(), networkOVN.OVNAddressSet(fmt.Sprintf("incus_set%d", f.setIDs["legacy"])), *ipNet))
		f.requireSet("legacy", true)

		f.update(map[string]ovnSiblingNIC{"eth0": {network: "ovn1", acls: "acl-new"}, "eth1": {network: "ovn2", priority: "10"}}, true)

		f.requireACL("acl-new", true, "eth0", "ovn1")
		f.requireSet("web", true)
		f.requireSet("legacy", false)
	})

	t.Run("stopped-swap", func(t *testing.T) {
		f := newOVNSiblingTest(t, map[string]ovnSiblingNIC{"eth0": {network: "ovn1"}, "eth1": {network: "ovn2", acls: "acl-old"}})
		f.update(map[string]ovnSiblingNIC{"eth0": {network: "ovn1", acls: "acl-new"}, "eth1": {network: "ovn2", acls: "acl-other"}}, false)

		f.requireSet("web", true)
	})

	t.Run("acl-moves-between-networks", func(t *testing.T) {
		f := newOVNSiblingTest(t, map[string]ovnSiblingNIC{"eth0": {network: "ovn1"}, "eth1": {network: "ovn2", acls: "acl-new"}})
		f.requireNetworkGroup("acl-new", "ovn2", true)
		f.update(map[string]ovnSiblingNIC{"eth0": {network: "ovn1", acls: "acl-new"}, "eth1": {network: "ovn2"}}, true)

		f.requireACL("acl-new", true, "eth0", "ovn1")
		f.requireSet("web", true)

		// No NIC on ovn2 uses acl-new any more: its ovn2 rules must not stay.
		f.requireNetworkGroup("acl-new", "ovn2", false)
	})

	t.Run("invalid-proposed-sibling", func(t *testing.T) {
		f := newOVNSiblingTest(t, map[string]ovnSiblingNIC{"eth0": {network: "ovn1", acls: "acl-other"}})

		// A restore may carry a NIC whose network is gone; it is skipped, and eth0's update must still succeed.
		f.update(map[string]ovnSiblingNIC{"eth0": {network: "ovn1", acls: "acl-new"}, "eth2": {network: "gone", acls: "acl-other"}}, false)
		f.requireSet("web", true)
	})

	t.Run("unprocessed-sibling-keeps-old", func(t *testing.T) {
		f := newOVNSiblingTest(t, map[string]ovnSiblingNIC{"eth0": {network: "ovn1", acls: "acl-other"}, "eth1": {network: "ovn2", acls: "acl-old"}})

		// eth0's cleanup runs while eth1 still has its old ACL applied.
		f.update(map[string]ovnSiblingNIC{"eth0": {network: "ovn1"}, "eth1": {network: "ovn2"}}, true, "eth0")

		f.requireACL("acl-old", true, "eth1", "ovn2")
		f.requireSet("legacy", true)
		f.requireACL("acl-other", false, "", "ovn1")
	})

	t.Run("later-nic-gains", func(t *testing.T) {
		f := newOVNSiblingTest(t, map[string]ovnSiblingNIC{"eth0": {network: "ovn1", acls: "acl-old"}, "eth1": {network: "ovn2"}})
		f.update(map[string]ovnSiblingNIC{"eth0": {network: "ovn1"}, "eth1": {network: "ovn2", acls: "acl-new"}}, true)

		f.requireACL("acl-new", true, "eth1", "ovn2")
		f.requireSet("web", true)
		f.requireACL("acl-old", false, "", "ovn1")
		f.requireSet("legacy", false)
	})

	t.Run("bridge-nic-gains-acl", func(t *testing.T) {
		f := newOVNSiblingTest(t, map[string]ovnSiblingNIC{"eth1": {network: "ovn2", acls: "acl-b"}, "eth2": {network: "br0"}})
		f.update(map[string]ovnSiblingNIC{"eth1": {network: "ovn2"}, "eth2": {network: "br0", acls: "acl-b"}}, true)

		// A bridge NIC's ACL keeps nothing in OVN.
		f.requireACL("acl-b", false, "", "ovn2")
		f.requireSet("bset", false)
	})

	t.Run("unwind-remove", func(t *testing.T) {
		f := newOVNSiblingTest(t, map[string]ovnSiblingNIC{"eth0": {network: "ovn1"}, "eth1": {network: "ovn2"}})

		// The edit adds eth2 and gives eth0 acl-new; a later device fails and the add loop's reverter removes eth2.
		proposed := map[string]ovnSiblingNIC{"eth0": {network: "ovn1", acls: "acl-new"}, "eth1": {network: "ovn2"}, "eth2": {network: "ovn3", acls: "acl-other"}}
		f.inst.devices = ovnSiblingDevices(proposed)
		f.startPort("eth2", f.inst.devices["eth2"])

		oldDevices := ovnSiblingDevices(map[string]ovnSiblingNIC{"eth0": {network: "ovn1"}, "eth1": {network: "ovn2"}})
		require.NoError(t, f.load("eth0", f.inst.devices["eth0"]).Update(oldDevices, true))
		require.NoError(t, f.load("eth2", f.inst.devices["eth2"]).Remove(true))

		f.requireACL("acl-new", true, "eth0", "ovn1")
		f.requireSet("web", true)

		// The removed NIC's own ACL has no other user.
		f.requireACL("acl-other", false, "", "ovn3")
	})
}
