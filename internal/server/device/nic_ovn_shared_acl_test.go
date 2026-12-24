//go:build linux && cgo && !agent

package device

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	ovsClient "github.com/ovn-kubernetes/libovsdb/client"
	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/bgp"
	clusterConfig "github.com/lxc/incus/v7/internal/server/cluster/config"
	"github.com/lxc/incus/v7/internal/server/cluster/request"
	"github.com/lxc/incus/v7/internal/server/db"
	dbCluster "github.com/lxc/incus/v7/internal/server/db/cluster"
	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/internal/server/endpoints"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/network"
	"github.com/lxc/incus/v7/internal/server/network/acl"
	addressset "github.com/lxc/incus/v7/internal/server/network/address-set"
	networkOVN "github.com/lxc/incus/v7/internal/server/network/ovn"
	ovnNB "github.com/lxc/incus/v7/internal/server/network/ovn/schema/ovn-nb"
	"github.com/lxc/incus/v7/internal/server/network/ovs"
	"github.com/lxc/incus/v7/internal/server/state"
	"github.com/lxc/incus/v7/internal/server/sys"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/logger"
	localtls "github.com/lxc/incus/v7/shared/tls"
)

// ovnSharedACLInstance supplies the instance identity and devices used by real NIC validation and updates.
type ovnSharedACLInstance struct {
	instance.Instance

	id      int
	name    string
	project api.Project
	uuid    string
	devices deviceConfig.Devices

	// hostName replaces the interface that all NICs of the instance have on the host.
	hostName string
}

func (i *ovnSharedACLInstance) ID() int { return i.id }

func (i *ovnSharedACLInstance) Name() string { return i.name }

func (i *ovnSharedACLInstance) Project() api.Project { return i.project }

func (i *ovnSharedACLInstance) Type() instancetype.Type { return instancetype.Container }

func (i *ovnSharedACLInstance) LocalConfig() map[string]string {
	hostName := i.hostName
	if hostName == "" {
		hostName = "lo"
	}

	config := map[string]string{"volatile.uuid": i.uuid}
	for name := range i.devices {
		config[fmt.Sprintf("volatile.%s.host_name", name)] = hostName
	}

	return config
}

func (i *ovnSharedACLInstance) ExpandedConfig() map[string]string { return map[string]string{} }

func (i *ovnSharedACLInstance) LocalDevices() deviceConfig.Devices { return i.devices }

func (i *ovnSharedACLInstance) ExpandedDevices() deviceConfig.Devices { return i.devices }

func (i *ovnSharedACLInstance) DeviceEventHandler(*deviceConfig.RunConfig) error { return nil }

type ovnSharedACLFixture struct {
	s         *state.State
	nb        *networkOVN.NB
	endpoint  string
	instances map[string]*ovnSharedACLInstance
	netIDs    map[string]int64
	aclIDs    map[string]int64
	setIDs    map[string]int64
	ports     map[string]networkOVN.OVNSwitchPort
}

// ovnSharedACLNIC adds static addresses only to NICs whose ports the fixture starts.
func ovnSharedACLNIC(networkName string, aclNames string, subnet int) deviceConfig.Device {
	config := deviceConfig.Device{"type": "nic", "network": networkName, "security.acls": aclNames, "limits.egress": "10Mbit"}
	if subnet > 0 {
		config["hwaddr"] = fmt.Sprintf("00:16:3e:27:%02x:10", subnet)
		config["ipv4.address"] = fmt.Sprintf("10.27.%d.10", subnet)
		config["ipv6.address"] = fmt.Sprintf("fd42:271:%d::10", subnet)
	}

	return config
}

func ovnSharedACLDeviceRows(devices deviceConfig.Devices) map[string]dbCluster.Device {
	rows := map[string]dbCluster.Device{}
	for name, config := range devices {
		rowConfig := config.Clone()
		delete(rowConfig, "type")
		rows[name] = dbCluster.Device{Name: name, Type: dbCluster.TypeNIC, Config: rowConfig}
	}

	return rows
}

// newOVNSharedACLFixture creates isolated users without network-level ACL assignments or cross-ACL references.
func newOVNSharedACLFixture(t *testing.T, sharedACLNames string) *ovnSharedACLFixture {
	t.Helper()
	t.Setenv("INCUS_DIR", t.TempDir())

	c, cleanup := db.NewTestCluster(t)
	t.Cleanup(cleanup)

	f := &ovnSharedACLFixture{
		instances: map[string]*ovnSharedACLInstance{},
		netIDs:    map[string]int64{},
		aclIDs:    map[string]int64{},
		setIDs:    map[string]int64{},
		ports:     map[string]networkOVN.OVNSwitchPort{},
	}

	projectConfigs := map[string]map[string]string{
		"tenant":  {"features.networks": "true", "features.profiles": "true", "restricted": "true", "restricted.networks.access": "ovn1,br0,gone"},
		"tenant2": {"features.networks": "true"},
		"tenant3": {"features.networks": "false"},
	}

	ctx := context.Background()
	err := c.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
		for name, config := range projectConfigs {
			id, err := dbCluster.CreateProject(ctx, tx.Tx(), dbCluster.Project{Name: name})
			if err != nil {
				return err
			}

			err = dbCluster.CreateProjectConfig(ctx, tx.Tx(), id, config)
			if err != nil {
				return err
			}
		}

		for i, name := range []string{"web", "db"} {
			id, err := dbCluster.CreateNetworkAddressSet(ctx, tx.Tx(), dbCluster.NetworkAddressSet{Project: api.ProjectDefaultName, Name: name, Addresses: []string{fmt.Sprintf("10.27.9.%d", i+1)}})
			if err != nil {
				return err
			}

			f.setIDs[name] = id
		}

		for projectName, names := range map[string][]string{
			api.ProjectDefaultName: {"acl-x", "acl-z", "acl-y", "acl-t", "acl-m", "acl-g", "acl-v"},
			"tenant":               {"acl-x", "acl-t", "acl-m", "acl-g"},
			"tenant2":              {"acl-x"},
		} {
			for _, name := range names {
				rules := []api.NetworkACLRule{{Action: "allow", Protocol: "tcp", DestinationPort: "22", State: "enabled"}}
				if projectName == api.ProjectDefaultName && (name == "acl-x" || name == "acl-z") {
					setName := "web"
					if name == "acl-z" {
						setName = "db"
					}

					// The non-set rule avoids empty port-group updates in the in-memory server.
					rules = []api.NetworkACLRule{
						{Action: "allow", Source: "$" + setName, State: "enabled"},
						{Action: "allow", Source: "@internal", Protocol: "tcp", DestinationPort: "22", State: "enabled"},
					}
				}

				id, err := dbCluster.CreateNetworkACL(ctx, tx.Tx(), dbCluster.NetworkACL{Project: projectName, Name: name, Ingress: rules})
				if err != nil {
					return err
				}

				if projectName == api.ProjectDefaultName {
					f.aclIDs[name] = id
				}
			}
		}

		for i, entry := range []struct {
			project string
			name    string
		}{
			{api.ProjectDefaultName, "ovn1"},
			{api.ProjectDefaultName, "ovn2"},
			{"tenant", "own1"},
			{"tenant2", "ovn1"},
		} {
			id, err := tx.CreateNetwork(ctx, entry.project, entry.name, "", db.NetworkTypeOVN, map[string]string{
				"network":       "none",
				"ipv4.address":  fmt.Sprintf("10.27.%d.1/24", i+1),
				"ipv6.address":  fmt.Sprintf("fd42:271:%d::1/64", i+1),
				"bridge.mtu":    "1442",
				"bridge.hwaddr": fmt.Sprintf("00:16:3e:27:00:%02x", i+1),
			})
			if err != nil {
				return err
			}

			err = tx.NetworkNodeCreated(id)
			if err != nil {
				return err
			}

			if entry.project == api.ProjectDefaultName {
				f.netIDs[entry.name] = id
			}
		}

		id, err := tx.CreateNetwork(ctx, api.ProjectDefaultName, "br0", "", db.NetworkTypeBridge, map[string]string{"ipv4.address": "10.27.5.1/24", "ipv6.address": "none"})
		if err != nil {
			return err
		}

		err = tx.NetworkNodeCreated(id)
		if err != nil {
			return err
		}

		for i, entry := range []struct {
			project string
			name    string
			devices deviceConfig.Devices
		}{
			{"tenant", "t1", deviceConfig.Devices{"eth0": ovnSharedACLNIC("ovn1", sharedACLNames, 1), "eth1": ovnSharedACLNIC("br0", "acl-t", 0)}},
			{api.ProjectDefaultName, "c1", deviceConfig.Devices{"eth0": ovnSharedACLNIC("ovn2", "acl-x", 2)}},
			{"tenant", "t3", deviceConfig.Devices{"eth0": ovnSharedACLNIC("gone", "acl-g", 0)}},
			{"tenant", "t4", deviceConfig.Devices{"eth0": ovnSharedACLNIC("ovn1", "acl-m", 0), "eth1": ovnSharedACLNIC("own1", "acl-m", 0)}},
			{"tenant2", "u1", deviceConfig.Devices{"eth0": ovnSharedACLNIC("ovn1", "acl-x", 0)}},
			{"tenant3", "v1", deviceConfig.Devices{"eth0": ovnSharedACLNIC("ovn1", "acl-v", 0)}},
		} {
			id, err := dbCluster.CreateInstance(ctx, tx.Tx(), dbCluster.Instance{Project: entry.project, Name: entry.name, Node: "none", Type: instancetype.Container, Architecture: 1, CreationDate: time.Now()})
			if err != nil {
				return err
			}

			uuid := fmt.Sprintf("27127100-0000-4000-8000-%012d", i+1)
			err = dbCluster.CreateInstanceConfig(ctx, tx.Tx(), id, map[string]string{"volatile.uuid": uuid})
			if err != nil {
				return err
			}

			err = dbCluster.CreateInstanceDevices(ctx, tx.Tx(), id, ovnSharedACLDeviceRows(entry.devices))
			if err != nil {
				return err
			}

			p := api.Project{Name: entry.project}
			p.Config = projectConfigs[entry.project]
			f.instances[entry.project+"/"+entry.name] = &ovnSharedACLInstance{id: int(id), name: entry.name, project: p, uuid: uuid, devices: entry.devices}
		}

		profileID, err := dbCluster.CreateProfile(ctx, tx.Tx(), dbCluster.Profile{Project: "tenant", Name: "p1"})
		if err != nil {
			return err
		}

		return dbCluster.CreateProfileDevices(ctx, tx.Tx(), profileID, ovnSharedACLDeviceRows(deviceConfig.Devices{"eth0": ovnSharedACLNIC("ovn1", "acl-y", 0)}))
	})
	require.NoError(t, err)

	f.nb, f.endpoint = newOVNSiblingNB(t)

	// The networks of a restricted project get a generated MAC address on the uplink.
	var globalConfig *clusterConfig.Config
	err = c.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		var err error
		globalConfig, err = clusterConfig.Load(ctx, tx)
		return err
	})
	require.NoError(t, err)

	f.s = &state.State{
		DB:         &db.DB{Cluster: c},
		OS:         &sys.OS{},
		BGP:        bgp.NewServer(),
		OVN:        func() (*networkOVN.NB, *networkOVN.SB, error) { return f.nb, nil, nil },
		OVS:        func() (*ovs.VSwitch, error) { return nil, errors.New("No OVS in this test") },
		Endpoints:  &endpoints.Endpoints{},
		ServerCert: func() *localtls.CertInfo { return nil },

		GlobalConfig: globalConfig,
	}

	for _, name := range []string{"ovn1", "ovn2"} {
		n, err := network.LoadByName(f.s, api.ProjectDefaultName, name)
		require.NoError(t, err)
		require.NoError(t, n.Create(request.ClientTypeNormal))
	}

	for _, key := range []string{"tenant/t1", "default/c1"} {
		inst := f.instances[key]
		dev := f.load(t, inst, "eth0")
		require.Equal(t, api.ProjectDefaultName, dev.network.Project())
		port, _, err := dev.network.InstanceDevicePortStart(&network.OVNInstanceNICSetupOpts{
			InstanceUUID: inst.uuid,
			DNSName:      inst.Name(),
			DeviceName:   "eth0",
			DeviceConfig: nicNormalizedAddressConfig(dev.config),
		}, nil)
		require.NoError(t, err)
		f.ports[key+"/eth0"] = port
	}

	return f
}

func (f *ovnSharedACLFixture) load(t *testing.T, inst *ovnSharedACLInstance, name string) *nicOVN {
	t.Helper()
	dev, err := New(inst, f.s, name, inst.devices[name].Clone(), false, func() map[string]string { return map[string]string{} }, func(map[string]string) error { return nil })
	require.NoError(t, err)
	ovnDev, ok := dev.(*nicOVN)
	require.True(t, ok)
	return ovnDev
}

// dropControlACL keeps the old database record while applying c1's new in-memory NIC configuration.
func (f *ovnSharedACLFixture) dropControlACL(t *testing.T) {
	t.Helper()
	inst := f.instances["default/c1"]
	oldDevices := inst.devices.Clone()
	inst.devices = inst.devices.Clone()
	delete(inst.devices["eth0"], "security.acls")
	dev := f.load(t, inst, "eth0")

	netID := f.netIDs["ovn2"]
	port := networkOVN.OVNSwitchPort(fmt.Sprintf("incus-net%d-instance-%s-eth0", netID, inst.uuid))
	require.NoError(t, acl.OVNApplyInstanceNICDefaultRules(f.nb, acl.OVNIntSwitchPortGroupName(netID), "test", port, "reject", false, "reject", false))
	require.NoError(t, dev.Update(oldDevices, true))
}

type ovnSharedACLScan func(*state.State, string, func(context.Context, *db.ClusterTx, []string, any, string, map[string]string) error, ...string) error

func (f *ovnSharedACLFixture) users(t *testing.T, projectName string, aclName string) map[string][]string {
	t.Helper()
	results := map[string][]string{}
	for name, scan := range map[string]ovnSharedACLScan{"acl": acl.UsedBy, "address-set": addressset.ACLUsedBy} {
		users := []string{}
		err := scan(f.s, projectName, func(_ context.Context, _ *db.ClusterTx, _ []string, usage any, nicName string, _ map[string]string) error {
			switch u := usage.(type) {
			case db.InstanceArgs:
				users = append(users, fmt.Sprintf("instance:%s/%s/%s", u.Project, u.Name, nicName))
			case dbCluster.Profile:
				users = append(users, fmt.Sprintf("profile:%s/%s/%s", u.Project, u.Name, nicName))
			default:
				return fmt.Errorf("Unexpected ACL usage type %T", usage)
			}

			return nil
		}, aclName)
		require.NoError(t, err, "%s scan", name)
		results[name] = users
	}

	return results
}

func (f *ovnSharedACLFixture) requireUsers(t *testing.T, projectName string, aclName string, expected ...string) {
	t.Helper()
	for name, users := range f.users(t, projectName, aclName) {
		require.ElementsMatch(t, expected, users, "%s scan", name)
	}
}

type ovnSharedACLState struct {
	groups map[string]ovnNB.PortGroup
	rules  map[string]ovnNB.ACL
	sets   map[string]ovnNB.AddressSet
	ports  map[string]string
}

// snapshot observes completed writes through a fresh northbound client.
func (f *ovnSharedACLFixture) snapshot(t *testing.T) ovnSharedACLState {
	t.Helper()
	clientModel, err := ovnNB.FullDatabaseModel()
	require.NoError(t, err)
	reader, err := ovsClient.NewOVSDBClient(clientModel, ovsClient.WithEndpoint(f.endpoint))
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	require.NoError(t, reader.Connect(ctx))
	defer reader.Close()
	_, err = reader.MonitorAll(ctx)
	require.NoError(t, err)

	var groups []ovnNB.PortGroup
	var rules []ovnNB.ACL
	var sets []ovnNB.AddressSet
	var ports []ovnNB.LogicalSwitchPort
	require.NoError(t, reader.List(ctx, &groups))
	require.NoError(t, reader.List(ctx, &rules))
	require.NoError(t, reader.List(ctx, &sets))
	require.NoError(t, reader.List(ctx, &ports))

	result := ovnSharedACLState{
		groups: map[string]ovnNB.PortGroup{},
		rules:  map[string]ovnNB.ACL{},
		sets:   map[string]ovnNB.AddressSet{},
		ports:  map[string]string{},
	}

	for _, group := range groups {
		result.groups[group.Name] = group
	}

	for _, rule := range rules {
		result.rules[rule.UUID] = rule
	}

	for _, set := range sets {
		result.sets[set.Name] = set
	}

	for _, port := range ports {
		result.ports[port.Name] = port.UUID
	}

	return result
}

func (f *ovnSharedACLFixture) requireGroups(t *testing.T, snapshot ovnSharedACLState, aclName string, present bool, portKey string, networkNames ...string) {
	t.Helper()
	directional := acl.OVNACLDirectionalPortGroups(f.aclIDs[aclName])
	names := []networkOVN.OVNPortGroup{directional.Ingress, directional.Egress, directional.All}
	for _, name := range networkNames {
		names = append(names, acl.OVNACLNetworkPortGroupName(f.aclIDs[aclName], f.netIDs[name]))
	}

	for i, name := range names {
		group, found := snapshot.groups[string(name)]
		require.Equal(t, present, found, "Port group %s", name)
		if present && portKey != "" && i < 3 {
			portUUID, found := snapshot.ports[string(f.ports[portKey])]
			require.True(t, found, "Port %s", portKey)
			require.Contains(t, group.Ports, portUUID, "Port group %s", name)
		}
	}
}

func (f *ovnSharedACLFixture) requireSet(t *testing.T, snapshot ovnSharedACLState, name string, present bool) {
	t.Helper()
	for _, family := range []string{"ip4", "ip6"} {
		row := fmt.Sprintf("incus_set%d_%s", f.setIDs[name], family)
		_, found := snapshot.sets[row]
		require.Equal(t, present, found, "Address set %s", row)
	}
}

func (s ovnSharedACLState) matches(t *testing.T, name networkOVN.OVNPortGroup) string {
	t.Helper()
	group, found := s.groups[string(name)]
	require.True(t, found, "Port group %s", name)
	matches := []string{}
	for _, id := range group.ACLs {
		rule, found := s.rules[id]
		require.True(t, found, "ACL row %s", id)
		matches = append(matches, rule.Match)
	}

	return strings.Join(matches, "\n")
}

func TestOVNSharedNetworkACLUsage(t *testing.T) {
	t.Run("default-scans-count-shared-nic", func(t *testing.T) {
		f := newOVNSharedACLFixture(t, "acl-x,acl-z")
		f.requireUsers(t, api.ProjectDefaultName, "acl-x", "instance:default/c1/eth0", "instance:tenant/t1/eth0")
		entry, err := acl.LoadByName(f.s, api.ProjectDefaultName, "acl-x")
		require.NoError(t, err)
		users, err := entry.UsedBy()
		require.NoError(t, err)
		require.Contains(t, users, "/1.0/instances/t1?project=tenant")
	})

	t.Run("tenant-same-named-acl", func(t *testing.T) {
		f := newOVNSharedACLFixture(t, "acl-x,acl-z")
		f.requireUsers(t, "tenant", "acl-x")
		entry, err := acl.LoadByName(f.s, "tenant", "acl-x")
		require.NoError(t, err)
		users, err := entry.UsedBy()
		require.NoError(t, err)
		require.Empty(t, users)
		require.NoError(t, acl.NetworkUsage(f.s, "tenant", []string{"acl-x"}, map[string]acl.NetworkACLUsage{}))
		require.NoError(t, addressset.ACLNetworkUsage(f.s, "tenant", []string{"acl-x"}, map[string]addressset.NetworkACLUsage{}))
	})

	t.Run("delete-and-rename-refused", func(t *testing.T) {
		for _, operation := range []string{"delete", "rename"} {
			t.Run(operation, func(t *testing.T) {
				f := newOVNSharedACLFixture(t, "acl-x,acl-z")
				entry, err := acl.LoadByName(f.s, api.ProjectDefaultName, "acl-z")
				require.NoError(t, err)
				if operation == "delete" {
					err = entry.Delete()
				} else {
					err = entry.Rename("acl-z-renamed")
				}

				require.Error(t, err)
				require.Contains(t, err.Error(), "in use")
			})
		}
	})

	t.Run("cleanup-keeps-shared-nic-acl", func(t *testing.T) {
		f := newOVNSharedACLFixture(t, "acl-x,acl-z")
		before := f.snapshot(t)
		f.requireGroups(t, before, "acl-x", true, "tenant/t1/eth0", "ovn1")
		f.requireSet(t, before, "web", true)
		f.dropControlACL(t)
		after := f.snapshot(t)
		f.requireGroups(t, after, "acl-x", true, "tenant/t1/eth0", "ovn1")
		f.requireSet(t, after, "web", true)
	})

	t.Run("sweep-keeps-shared-nic-set", func(t *testing.T) {
		f := newOVNSharedACLFixture(t, "acl-x,acl-z")
		f.requireSet(t, f.snapshot(t), "db", true)
		require.NoError(t, addressset.OVNAddressSetsDeleteIfUnused(f.s, logger.AddContext(logger.Ctx{}), f.nb, api.ProjectDefaultName))
		f.requireSet(t, f.snapshot(t), "db", true)
	})

	t.Run("acl-edit-reaches-ovn", func(t *testing.T) {
		f := newOVNSharedACLFixture(t, "acl-x,acl-z")
		entry, err := acl.LoadByName(f.s, api.ProjectDefaultName, "acl-z")
		require.NoError(t, err)
		put := entry.Info().NetworkACLPut
		put.Ingress = append(slices.Clone(put.Ingress),
			api.NetworkACLRule{Action: "allow", Protocol: "tcp", DestinationPort: "2323", State: "enabled"},
			api.NetworkACLRule{Action: "allow", Source: "@internal", Protocol: "tcp", DestinationPort: "2424", State: "enabled"},
		)
		require.NoError(t, entry.Update(&put, request.ClientTypeNormal))
		snapshot := f.snapshot(t)
		require.Contains(t, snapshot.matches(t, acl.OVNACLDirectionalPortGroups(f.aclIDs["acl-z"]).Ingress), "tcp.dst == 2323")
		require.Contains(t, snapshot.matches(t, acl.OVNACLNetworkPortGroupName(f.aclIDs["acl-z"], f.netIDs["ovn1"])), "tcp.dst == 2424")
	})

	t.Run("address-set-edit-reaches-ovn", func(t *testing.T) {
		f := newOVNSharedACLFixture(t, "acl-x,acl-z")
		row := fmt.Sprintf("incus_set%d_ip4", f.setIDs["db"])
		require.Equal(t, []string{"10.27.9.2/32"}, f.snapshot(t).sets[row].Addresses)
		entry, err := addressset.LoadByName(f.s, api.ProjectDefaultName, "db")
		require.NoError(t, err)
		require.NoError(t, entry.Update(&api.NetworkAddressSetPut{Addresses: []string{"10.27.9.77"}}, request.ClientTypeNormal))
		require.Equal(t, []string{"10.27.9.77/32"}, f.snapshot(t).sets[row].Addresses)
	})

	t.Run("profile-only-reference", func(t *testing.T) {
		f := newOVNSharedACLFixture(t, "acl-x,acl-z")
		f.requireUsers(t, api.ProjectDefaultName, "acl-y", "profile:tenant/p1/eth0")
		f.requireUsers(t, "tenant", "acl-y")
		entry, err := acl.LoadByName(f.s, api.ProjectDefaultName, "acl-y")
		require.NoError(t, err)
		users, err := entry.UsedBy()
		require.NoError(t, err)
		require.Contains(t, users, "/1.0/profiles/p1?project=tenant")
		err = entry.Delete()
		require.Error(t, err)
		require.Contains(t, err.Error(), "in use")
	})

	t.Run("mixed-instance", func(t *testing.T) {
		f := newOVNSharedACLFixture(t, "acl-x,acl-z")
		f.requireUsers(t, api.ProjectDefaultName, "acl-m", "instance:tenant/t4/eth0")
		f.requireUsers(t, "tenant", "acl-m", "instance:tenant/t4/eth1")
	})

	t.Run("missing-shared-network-skipped", func(t *testing.T) {
		f := newOVNSharedACLFixture(t, "acl-x,acl-z")
		f.requireUsers(t, api.ProjectDefaultName, "acl-g")
		f.requireUsers(t, "tenant", "acl-g")
	})

	t.Run("bridged-nic-stays-tenant", func(t *testing.T) {
		f := newOVNSharedACLFixture(t, "acl-x,acl-z")
		f.requireUsers(t, "tenant", "acl-t", "instance:tenant/t1/eth1")
		f.requireUsers(t, api.ProjectDefaultName, "acl-t")
	})

	t.Run("own-networks-stay", func(t *testing.T) {
		f := newOVNSharedACLFixture(t, "acl-x,acl-z")
		f.requireUsers(t, "tenant2", "acl-x", "instance:tenant2/u1/eth0")
		for name, users := range f.users(t, api.ProjectDefaultName, "acl-x") {
			require.NotContains(t, users, "instance:tenant2/u1/eth0", "%s scan", name)
		}

		f.requireUsers(t, api.ProjectDefaultName, "acl-v", "instance:tenant3/v1/eth0")
	})

	t.Run("last-reference-gone", func(t *testing.T) {
		f := newOVNSharedACLFixture(t, "acl-z")
		before := f.snapshot(t)
		f.requireGroups(t, before, "acl-x", true, "default/c1/eth0", "ovn2")
		f.requireSet(t, before, "web", true)
		f.dropControlACL(t)
		after := f.snapshot(t)
		f.requireGroups(t, after, "acl-x", false, "", "ovn1", "ovn2")
		f.requireSet(t, after, "web", false)
	})
}
