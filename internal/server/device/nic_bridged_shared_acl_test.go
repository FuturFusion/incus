//go:build linux && cgo && !agent

package device

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/cluster/request"
	"github.com/lxc/incus/v7/internal/server/db"
	dbCluster "github.com/lxc/incus/v7/internal/server/db/cluster"
	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/internal/server/firewall"
	firewallDrivers "github.com/lxc/incus/v7/internal/server/firewall/drivers"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/network"
	"github.com/lxc/incus/v7/internal/server/network/acl"
	addressset "github.com/lxc/incus/v7/internal/server/network/address-set"
	"github.com/lxc/incus/v7/internal/server/state"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/logger"
)

type bridgedSharedACLRuleCall struct {
	network string
	rules   []firewallDrivers.ACLRule
}

type bridgedSharedACLSetCall struct {
	table string
	sets  []firewallDrivers.AddressSet
}

type bridgedSharedACLFirewall struct {
	firewall.Firewall

	rules   []bridgedSharedACLRuleCall
	sets    []bridgedSharedACLSetCall
	reloads []string
}

func (f *bridgedSharedACLFirewall) String() string { return "nftables" }

func (f *bridgedSharedACLFirewall) NetworkApplyACLRules(name string, rules []firewallDrivers.ACLRule) error {
	f.rules = append(f.rules, bridgedSharedACLRuleCall{network: name, rules: slices.Clone(rules)})
	return nil
}

func (f *bridgedSharedACLFirewall) NetworkApplyAddressSets(sets []firewallDrivers.AddressSet, table string) error {
	f.sets = append(f.sets, bridgedSharedACLSetCall{table: table, sets: slices.Clone(sets)})
	return nil
}

type bridgedSharedACLInstance struct {
	*ovnSharedACLInstance

	record *bridgedSharedACLFirewall
}

func (i *bridgedSharedACLInstance) Location() string { return "" }

func (i *bridgedSharedACLInstance) IsRunning() bool { return true }

func (i *bridgedSharedACLInstance) ReloadDevice(name string) error {
	i.record.reloads = append(i.record.reloads, i.Project().Name+"/"+i.Name()+"/"+name)
	return nil
}

func bridgedSharedACLSetup(t *testing.T) (*ovnSharedACLFixture, *bridgedSharedACLFirewall) {
	t.Helper()
	f := newOVNSharedACLFixture(t, "acl-x,acl-z")
	record := &bridgedSharedACLFirewall{}
	f.s.Firewall = record

	oldLoad := instance.Load
	t.Cleanup(func() { instance.Load = oldLoad })
	instance.Load = func(_ *state.State, args db.InstanceArgs, _ api.Project) (instance.Instance, error) {
		inst, found := f.instances[args.Project+"/"+args.Name]
		if !found {
			return nil, fmt.Errorf("Unexpected instance %q in project %q", args.Name, args.Project)
		}

		return &bridgedSharedACLInstance{ovnSharedACLInstance: inst, record: record}, nil
	}

	return f, record
}

func bridgedSharedACLRule(port string) api.NetworkACLRule {
	return api.NetworkACLRule{Action: "allow", Protocol: "tcp", DestinationPort: port, State: "enabled"}
}

func bridgedSharedACLAddACL(t *testing.T, f *ovnSharedACLFixture, projectName string, name string, rules ...api.NetworkACLRule) {
	t.Helper()
	err := f.s.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		_, err := dbCluster.CreateNetworkACL(ctx, tx.Tx(), dbCluster.NetworkACL{Project: projectName, Name: name, Ingress: rules})
		return err
	})
	require.NoError(t, err)
}

func bridgedSharedACLAddProfile(t *testing.T, f *ovnSharedACLFixture, name string, aclName string) {
	t.Helper()
	err := f.s.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		id, err := dbCluster.CreateProfile(ctx, tx.Tx(), dbCluster.Profile{Project: "tenant", Name: name})
		if err != nil {
			return err
		}

		return dbCluster.CreateProfileDevices(ctx, tx.Tx(), id, ovnSharedACLDeviceRows(deviceConfig.Devices{
			"eth0": ovnSharedACLNIC("br0", aclName, 0),
		}))
	})
	require.NoError(t, err)
}

func bridgedSharedACLAddInstance(t *testing.T, f *ovnSharedACLFixture, name string, devices deviceConfig.Devices) *ovnSharedACLInstance {
	t.Helper()
	var inst *ovnSharedACLInstance
	err := f.s.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		id, err := dbCluster.CreateInstance(ctx, tx.Tx(), dbCluster.Instance{
			Project: "tenant", Name: name, Node: "none", Type: instancetype.Container, Architecture: 1, CreationDate: time.Now(),
		})
		if err != nil {
			return err
		}

		uuid := fmt.Sprintf("28828800-0000-4000-8000-%012d", id)
		err = dbCluster.CreateInstanceConfig(ctx, tx.Tx(), id, map[string]string{"volatile.uuid": uuid})
		if err != nil {
			return err
		}

		err = dbCluster.CreateInstanceDevices(ctx, tx.Tx(), id, ovnSharedACLDeviceRows(devices))
		if err != nil {
			return err
		}

		inst = &ovnSharedACLInstance{
			id: int(id), name: name, project: f.instances["tenant/t1"].project, uuid: uuid, devices: devices,
		}

		return nil
	})
	require.NoError(t, err)
	f.instances["tenant/"+name] = inst
	return inst
}

func bridgedSharedACLBridgeProfile(t *testing.T, f *ovnSharedACLFixture) {
	t.Helper()
	bridgedSharedACLAddACL(t, f, api.ProjectDefaultName, "acl-bp", bridgedSharedACLRule("8080"))
	bridgedSharedACLAddACL(t, f, "tenant", "acl-bp", bridgedSharedACLRule("9090"))
	bridgedSharedACLAddProfile(t, f, "pb", "acl-bp")
	f.requireUsers(t, "tenant", "acl-bp", "profile:tenant/pb/eth0")

	err := f.s.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		_, bridge, _, err := tx.GetNetworkInAnyState(ctx, api.ProjectDefaultName, "br0")
		if err != nil {
			return err
		}

		bridge.Config["security.acls"] = "acl-bp"
		return tx.UpdateNetwork(ctx, api.ProjectDefaultName, "br0", bridge.Description, bridge.Config)
	})
	require.NoError(t, err)
}

func bridgedSharedACLAddressSet(t *testing.T, f *ovnSharedACLFixture, usage string) {
	t.Helper()
	err := f.s.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		id, err := dbCluster.CreateNetworkAddressSet(ctx, tx.Tx(), dbCluster.NetworkAddressSet{
			Project: "tenant", Name: "tset", Addresses: []string{"10.27.9.2"},
		})
		if err != nil {
			return err
		}

		f.setIDs["tset"] = id
		return nil
	})
	require.NoError(t, err)
	bridgedSharedACLAddACL(t, f, "tenant", "acl-s", api.NetworkACLRule{Action: "allow", Source: "$tset", State: "enabled"})

	var users []string
	if usage == "instance" || usage == "both" {
		bridgedSharedACLAddInstance(t, f, "t6", deviceConfig.Devices{"eth0": ovnSharedACLNIC("br0", "acl-s", 0)})
		users = append(users, "instance:tenant/t6/eth0")
	}

	if usage == "profile" || usage == "both" {
		bridgedSharedACLAddProfile(t, f, "pb2", "acl-s")
		users = append(users, "profile:tenant/pb2/eth0")
	}

	f.requireUsers(t, "tenant", "acl-s", users...)
}

func bridgedSharedACLSeedAddressSet(t *testing.T, f *ovnSharedACLFixture) {
	t.Helper()
	_, err := addressset.OVNEnsureAddressSets(f.s, logger.AddContext(logger.Ctx{}), f.nb, "tenant", []string{"tset"})
	require.NoError(t, err)
	snapshot := f.snapshot(t)
	f.requireSet(t, snapshot, "tset", true)
	row := fmt.Sprintf("incus_set%d_ip4", f.setIDs["tset"])
	require.Equal(t, []string{"10.27.9.2/32"}, snapshot.sets[row].Addresses)
}

func TestBridgedSharedNetworkACLUsage(t *testing.T) {
	t.Run("tenant-acl-update", func(t *testing.T) {
		f, record := bridgedSharedACLSetup(t)
		entry, err := acl.LoadByName(f.s, "tenant", "acl-t")
		require.NoError(t, err)
		rule := bridgedSharedACLRule("2323")
		put := entry.Info().NetworkACLPut
		put.Ingress = append(slices.Clone(put.Ingress), rule)
		require.NoError(t, entry.Update(&put, request.ClientTypeNormal))

		stored, err := acl.LoadByName(f.s, "tenant", "acl-t")
		require.NoError(t, err)
		require.Contains(t, stored.Info().Ingress, rule)
		require.Equal(t, []string{"tenant/t1/eth1"}, record.reloads)
		require.Len(t, record.sets, 1)
		require.Equal(t, "bridge", record.sets[0].table)
		require.Empty(t, record.rules)
	})

	// An instance can remove its own interface, that must not block the update for the others.
	t.Run("missing-host-interface", func(t *testing.T) {
		f, record := bridgedSharedACLSetup(t)
		f.instances["tenant/t1"].hostName = "gone0"
		entry, err := acl.LoadByName(f.s, "tenant", "acl-t")
		require.NoError(t, err)
		rule := bridgedSharedACLRule("2324")
		put := entry.Info().NetworkACLPut
		put.Ingress = append(slices.Clone(put.Ingress), rule)
		require.NoError(t, entry.Update(&put, request.ClientTypeNormal))

		stored, err := acl.LoadByName(f.s, "tenant", "acl-t")
		require.NoError(t, err)
		require.Contains(t, stored.Info().Ingress, rule)
		require.Empty(t, record.reloads)
	})

	for _, usage := range []string{"instance", "profile"} {
		t.Run("unsupported-action-refused/"+usage, func(t *testing.T) {
			f, _ := bridgedSharedACLSetup(t)
			aclName := "acl-t"
			message := "ACL is used by a bridged NIC:"
			if usage == "profile" {
				aclName = "acl-bp"
				bridgedSharedACLAddACL(t, f, "tenant", aclName, bridgedSharedACLRule("22"))
				bridgedSharedACLAddProfile(t, f, "pb", aclName)
				f.requireUsers(t, "tenant", aclName, "profile:tenant/pb/eth0")
				message = "ACL is used by a bridge network:"
			}

			entry, err := acl.LoadByName(f.s, "tenant", aclName)
			require.NoError(t, err)
			before := entry.Info().NetworkACLPut
			put := before
			rule := bridgedSharedACLRule("2323")
			rule.Action = "allow-stateless"
			put.Ingress = append(slices.Clone(put.Ingress), rule)
			err = entry.Update(&put, request.ClientTypeNormal)
			require.ErrorContains(t, err, message)
			require.ErrorContains(t, err, "Action \"allow-stateless\" is only supported on OVN networks")

			stored, err := acl.LoadByName(f.s, "tenant", aclName)
			require.NoError(t, err)
			require.Equal(t, before, stored.Info().NetworkACLPut)
		})
	}

	for _, row := range []struct {
		name    string
		project string
	}{
		{name: "profile-keeps-shared-bridge-filter", project: "tenant"},
		{name: "default-acl-applies-to-bridge", project: api.ProjectDefaultName},
	} {
		t.Run(row.name, func(t *testing.T) {
			f, record := bridgedSharedACLSetup(t)
			bridgedSharedACLBridgeProfile(t, f)
			entry, err := acl.LoadByName(f.s, row.project, "acl-bp")
			require.NoError(t, err)
			put := entry.Info().NetworkACLPut
			put.Ingress = append(slices.Clone(put.Ingress), bridgedSharedACLRule("8443"))
			require.NoError(t, entry.Update(&put, request.ClientTypeNormal))
			if row.project == "tenant" {
				require.Empty(t, record.rules)
				return
			}

			require.Len(t, record.rules, 1)
			require.Equal(t, "br0", record.rules[0].network)
			var ports []string
			for _, rule := range record.rules[0].rules {
				if rule.Direction == "ingress" && rule.Action == "allow" && rule.Protocol == "tcp" {
					ports = append(ports, rule.DestinationPort)
				}
			}

			require.ElementsMatch(t, []string{"8080", "8443"}, ports)
		})
	}

	t.Run("address-set-update", func(t *testing.T) {
		f, record := bridgedSharedACLSetup(t)
		bridgedSharedACLAddressSet(t, f, "both")
		entry, err := addressset.LoadByName(f.s, "tenant", "tset")
		require.NoError(t, err)
		require.NoError(t, entry.Update(&api.NetworkAddressSetPut{Addresses: []string{"10.27.9.77"}}, request.ClientTypeNormal))

		found := false
		for _, call := range record.sets {
			if call.table != "bridge" {
				continue
			}

			for _, set := range call.sets {
				if set.Name == "tset" {
					require.Equal(t, []string{"10.27.9.77"}, set.Addresses)
					found = true
				}
			}
		}

		require.True(t, found, "Updated tenant set was not applied to the bridge table")
	})

	t.Run("port-group-cleanup", func(t *testing.T) {
		f, _ := bridgedSharedACLSetup(t)
		bridgedSharedACLAddACL(t, f, "tenant", "acl-bp", bridgedSharedACLRule("22"))
		bridgedSharedACLAddProfile(t, f, "pb", "acl-bp")
		f.requireUsers(t, "tenant", "acl-bp", "profile:tenant/pb/eth0")
		entry, err := acl.LoadByName(f.s, "tenant", "acl-bp")
		require.NoError(t, err)

		var projectID int64
		err = f.s.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
			var err error
			projectID, err = dbCluster.GetProjectID(ctx, tx.Tx(), "tenant")
			return err
		})
		require.NoError(t, err)
		group := acl.OVNACLDirectionalPortGroups(entry.ID()).All
		require.NoError(t, f.nb.CreatePortGroup(context.Background(), projectID, group, nil, ""))
		require.Contains(t, f.snapshot(t).groups, string(group))

		require.NoError(t, acl.OVNPortGroupDeleteIfUnused(f.s, logger.AddContext(logger.Ctx{}), f.nb, "tenant", nil, ""))
		require.NotContains(t, f.snapshot(t).groups, string(group))
	})

	t.Run("ovn-nic-remove", func(t *testing.T) {
		f, _ := bridgedSharedACLSetup(t)
		// The @internal rule avoids an empty per-network port group update in the in-memory server.
		internal := api.NetworkACLRule{Action: "allow", Source: "@internal", Protocol: "tcp", DestinationPort: "22", State: "enabled"}
		bridgedSharedACLAddACL(t, f, "tenant", "acl-o", bridgedSharedACLRule("22"), internal)
		inst := bridgedSharedACLAddInstance(t, f, "t7", deviceConfig.Devices{"eth0": ovnSharedACLNIC("own1", "acl-o", 3)})
		n, err := network.LoadByName(f.s, "tenant", "own1")
		require.NoError(t, err)
		require.NoError(t, n.Create(request.ClientTypeNormal))
		dev := f.load(t, inst, "eth0")
		require.Equal(t, "tenant", dev.network.Project())
		port, _, err := dev.network.InstanceDevicePortStart(&network.OVNInstanceNICSetupOpts{
			InstanceUUID: inst.uuid,
			DNSName:      inst.Name(),
			DeviceName:   "eth0",
			DeviceConfig: nicNormalizedAddressConfig(dev.config),
		}, nil)
		require.NoError(t, err)
		require.Contains(t, f.snapshot(t).ports, string(port))

		require.NoError(t, dev.Remove(false))
		require.NotContains(t, f.snapshot(t).ports, string(port))
	})

	for _, usage := range []string{"instance", "profile"} {
		t.Run("address-set-cleanup/"+usage, func(t *testing.T) {
			f, _ := bridgedSharedACLSetup(t)
			bridgedSharedACLAddressSet(t, f, usage)
			bridgedSharedACLSeedAddressSet(t, f)

			require.NoError(t, addressset.OVNDeleteAddressSetsViaACLs(f.s, logger.AddContext(logger.Ctx{}), f.nb, "tenant", []string{"acl-s"}, nil, ""))
			f.requireSet(t, f.snapshot(t), "tset", false)
		})
	}

	t.Run("address-set-sweep", func(t *testing.T) {
		f, _ := bridgedSharedACLSetup(t)
		bridgedSharedACLAddressSet(t, f, "instance")
		bridgedSharedACLSeedAddressSet(t, f)

		require.NoError(t, addressset.OVNAddressSetsDeleteIfUnused(f.s, logger.AddContext(logger.Ctx{}), f.nb, "tenant"))
		f.requireSet(t, f.snapshot(t), "tset", false)
	})
}
