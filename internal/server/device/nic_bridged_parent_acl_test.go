//go:build linux && cgo && !agent

package device

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	cowsqlCluster "github.com/cowsql/go-cowsql/cluster"
	cowsqlTLS "github.com/cowsql/go-cowsql/cluster/tls"
	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/cluster/request"
	"github.com/lxc/incus/v7/internal/server/db"
	dbCluster "github.com/lxc/incus/v7/internal/server/db/cluster"
	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/network/acl"
	addressset "github.com/lxc/incus/v7/internal/server/network/address-set"
	networkOVN "github.com/lxc/incus/v7/internal/server/network/ovn"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/logger"
)

type parentACLGateway struct {
	policies []cowsqlCluster.NotifierPolicy
	sends    int
	err      error
}

func (g *parentACLGateway) LeaderAddress() (string, error) { return "", nil }

func (g *parentACLGateway) IsLeader(context.Context) (bool, error) { return true, nil }

func (g *parentACLGateway) NewNotifier(_ context.Context, _ cowsqlTLS.CertInfo, _ cowsqlTLS.CertInfo, policy cowsqlCluster.NotifierPolicy) (cowsqlCluster.Notifier, error) {
	g.policies = append(g.policies, policy)
	if g.err != nil {
		return nil, g.err
	}

	return func(_ func(context.Context, string, cowsqlTLS.CertInfo, cowsqlTLS.CertInfo) error) []error {
		g.sends++
		return nil
	}, nil
}

func parentACLNIC(parent string, aclName string) deviceConfig.Device {
	return deviceConfig.Device{
		"type":          "nic",
		"nictype":       "bridged",
		"parent":        parent,
		"security.acls": aclName,
		"hwaddr":        "00:16:3e:30:01:01",
	}
}

func parentACLAddInstance(t *testing.T, f *ovnSharedACLFixture, p api.Project, name string, parent string, aclName string) {
	t.Helper()
	devices := deviceConfig.Devices{"eth0": parentACLNIC(parent, aclName)}
	var inst *ovnSharedACLInstance
	err := f.s.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		id, err := dbCluster.CreateInstance(ctx, tx.Tx(), dbCluster.Instance{
			Project: p.Name, Name: name, Node: "none", Type: instancetype.Container, Architecture: 1, CreationDate: time.Now(),
		})
		if err != nil {
			return err
		}

		uuid := fmt.Sprintf("30230200-0000-4000-8000-%012d", id)
		err = dbCluster.CreateInstanceConfig(ctx, tx.Tx(), id, map[string]string{"volatile.uuid": uuid})
		if err != nil {
			return err
		}

		err = dbCluster.CreateInstanceDevices(ctx, tx.Tx(), id, ovnSharedACLDeviceRows(devices))
		if err != nil {
			return err
		}

		inst = &ovnSharedACLInstance{id: int(id), name: name, project: p, uuid: uuid, devices: devices}
		return nil
	})
	require.NoError(t, err)
	f.instances[p.Name+"/"+name] = inst
}

func parentACLAddProfile(t *testing.T, f *ovnSharedACLFixture, name string, parent string, aclName string) {
	t.Helper()
	err := f.s.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		id, err := dbCluster.CreateProfile(ctx, tx.Tx(), dbCluster.Profile{Project: api.ProjectDefaultName, Name: name})
		if err != nil {
			return err
		}

		return dbCluster.CreateProfileDevices(ctx, tx.Tx(), id, ovnSharedACLDeviceRows(deviceConfig.Devices{"eth0": parentACLNIC(parent, aclName)}))
	})
	require.NoError(t, err)
}

func parentACLSetup(t *testing.T, parent string) (*ovnSharedACLFixture, *bridgedSharedACLFirewall, *parentACLGateway) {
	t.Helper()
	f, record := bridgedSharedACLSetup(t)
	gateway := &parentACLGateway{}
	f.s.Cluster = gateway
	bridgedSharedACLAddACL(t, f, api.ProjectDefaultName, "acl-p", bridgedSharedACLRule("3000"))
	bridgedSharedACLAddACL(t, f, api.ProjectDefaultName, "acl-pp", bridgedSharedACLRule("3000"))
	parentACLAddInstance(t, f, api.Project{Name: api.ProjectDefaultName}, "c9", parent, "acl-p")
	parentACLAddInstance(t, f, f.instances["tenant3/v1"].Project(), "c9", parent, "acl-p")
	parentACLAddProfile(t, f, "pp", parent, "acl-pp")
	return f, record, gateway
}

func parentACLLoad(t *testing.T, f *ovnSharedACLFixture, projectName string, name string) acl.NetworkACL {
	t.Helper()
	entry, err := acl.LoadByName(f.s, projectName, name)
	require.NoError(t, err)
	return entry
}

func parentACLAddSet(t *testing.T, f *ovnSharedACLFixture, name string) {
	t.Helper()
	err := f.s.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		id, err := dbCluster.CreateNetworkAddressSet(ctx, tx.Tx(), dbCluster.NetworkAddressSet{
			Project: api.ProjectDefaultName, Name: name, Addresses: []string{"10.30.1.1"},
		})
		if err != nil {
			return err
		}

		f.setIDs[name] = id
		return nil
	})
	require.NoError(t, err)
}

func parentACLSeedGroup(t *testing.T, f *ovnSharedACLFixture, aclName string) networkOVN.OVNPortGroup {
	t.Helper()
	entry := parentACLLoad(t, f, api.ProjectDefaultName, aclName)
	var projectID int64
	err := f.s.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		var err error
		projectID, err = dbCluster.GetProjectID(ctx, tx.Tx(), api.ProjectDefaultName)
		return err
	})
	require.NoError(t, err)
	group := acl.OVNACLDirectionalPortGroups(entry.ID()).All
	require.NoError(t, f.nb.CreatePortGroup(context.Background(), projectID, group, nil, ""))
	return group
}

func TestBridgedParentNICACLUsers(t *testing.T) {
	t.Run("instance-only-notification", func(t *testing.T) {
		f, record := bridgedSharedACLSetup(t)
		gateway := &parentACLGateway{}
		f.s.Cluster = gateway
		entry := parentACLLoad(t, f, "tenant", "acl-t")
		put := entry.Info().NetworkACLPut
		put.Ingress = append(slices.Clone(put.Ingress), bridgedSharedACLRule("3001"))
		require.NoError(t, entry.Update(&put, request.ClientTypeNormal))
		require.ElementsMatch(t, []string{"tenant/t1/eth1"}, record.reloads)
		require.Equal(t, []cowsqlCluster.NotifierPolicy{cowsqlCluster.NotifyAll}, gateway.policies)
		require.Equal(t, 1, gateway.sends)
	})

	t.Run("notification-boundaries", func(t *testing.T) {
		for _, notifierRequest := range []bool{true, false} {
			f, record := bridgedSharedACLSetup(t)
			gateway := &parentACLGateway{}
			f.s.Cluster = gateway
			projectName, aclName, clientType := "tenant", "acl-t", request.ClientTypeNotifier
			rule := bridgedSharedACLRule("3002")
			if !notifierRequest {
				projectName, aclName, clientType = api.ProjectDefaultName, "acl-z", request.ClientTypeNormal
				rule.Source = "@internal"
			}

			entry := parentACLLoad(t, f, projectName, aclName)
			put := entry.Info().NetworkACLPut
			put.Ingress = append(slices.Clone(put.Ingress), rule)
			require.NoError(t, entry.Update(&put, clientType))
			if notifierRequest {
				require.ElementsMatch(t, []string{"tenant/t1/eth1"}, record.reloads)
			}

			require.Empty(t, gateway.policies)
			require.Zero(t, gateway.sends)
		}
	})

	t.Run("notification-failure-before-application", func(t *testing.T) {
		f, record := bridgedSharedACLSetup(t)
		gateway := &parentACLGateway{err: errors.New("peer node 192.0.2.9:8443 is down")}
		f.s.Cluster = gateway
		entry := parentACLLoad(t, f, "tenant", "acl-t")
		before := entry.Info().NetworkACLPut
		put := before
		put.Ingress = append(slices.Clone(put.Ingress), bridgedSharedACLRule("3003"))
		require.EqualError(t, entry.Update(&put, request.ClientTypeNormal), gateway.err.Error())
		require.Equal(t, before, parentACLLoad(t, f, "tenant", "acl-t").Info().NetworkACLPut)
		require.Equal(t, []cowsqlCluster.NotifierPolicy{cowsqlCluster.NotifyAll}, gateway.policies)
		require.Zero(t, gateway.sends)
		require.Empty(t, record.reloads)
		require.Empty(t, record.rules)
		require.Empty(t, record.sets)
	})

	t.Run("parent-discovery-and-protection", func(t *testing.T) {
		for _, parent := range []string{"hostbr0", "br0"} {
			f, record, _ := parentACLSetup(t, parent)
			inst := f.instances["default/c9"]
			dev, err := New(&bridgedSharedACLInstance{ovnSharedACLInstance: inst, record: record}, f.s, "eth0", inst.devices["eth0"].Clone(), false, func() map[string]string { return map[string]string{} }, func(map[string]string) error { return nil })
			require.NoError(t, err)
			_, ok := dev.(*nicBridged)
			require.True(t, ok)
			f.requireUsers(t, api.ProjectDefaultName, "acl-p", "instance:default/c9/eth0", "instance:tenant3/c9/eth0")
			f.requireUsers(t, api.ProjectDefaultName, "acl-pp", "profile:default/pp/eth0")

			for name, expected := range map[string][]string{
				"acl-p":  {"/1.0/instances/c9", "/1.0/instances/c9?project=tenant3"},
				"acl-pp": {"/1.0/profiles/pp"},
			} {
				entry := parentACLLoad(t, f, api.ProjectDefaultName, name)
				users, err := entry.UsedBy()
				require.NoError(t, err)
				require.ElementsMatch(t, expected, users)
				require.EqualError(t, entry.Delete(), "Cannot delete an ACL that is in use")
				require.EqualError(t, entry.Rename(name+"-renamed"), "Cannot rename an ACL that is in use")
			}
		}
	})

	t.Run("parent-acl-update", func(t *testing.T) {
		for _, parent := range []string{"hostbr0", "br0"} {
			f, record, gateway := parentACLSetup(t, parent)
			entry := parentACLLoad(t, f, api.ProjectDefaultName, "acl-p")
			put := entry.Info().NetworkACLPut
			put.Ingress = append(slices.Clone(put.Ingress), bridgedSharedACLRule("3005"))
			require.NoError(t, entry.Update(&put, request.ClientTypeNormal))
			require.ElementsMatch(t, []string{"default/c9/eth0", "tenant3/c9/eth0"}, record.reloads)
			require.Equal(t, []cowsqlCluster.NotifierPolicy{cowsqlCluster.NotifyAll}, gateway.policies)
			require.Equal(t, 1, gateway.sends)
			require.Empty(t, record.rules)

			*record = bridgedSharedACLFirewall{}
			*gateway = parentACLGateway{}
			entry = parentACLLoad(t, f, api.ProjectDefaultName, "acl-pp")
			put = entry.Info().NetworkACLPut
			put.Ingress = append(slices.Clone(put.Ingress), bridgedSharedACLRule("3005"))
			require.NoError(t, entry.Update(&put, request.ClientTypeNormal))
			require.Empty(t, record.reloads)
			require.Empty(t, record.rules)
			require.Empty(t, record.sets)
			require.Empty(t, gateway.policies)
			require.Zero(t, gateway.sends)
		}
	})

	t.Run("parent-firewall-action-refused", func(t *testing.T) {
		for _, parent := range []string{"hostbr0", "br0"} {
			f, _, _ := parentACLSetup(t, parent)
			for _, name := range []string{"acl-p", "acl-pp"} {
				entry := parentACLLoad(t, f, api.ProjectDefaultName, name)
				before := entry.Info().NetworkACLPut
				put := before
				rule := bridgedSharedACLRule("3006")
				rule.Action = "allow-stateless"
				put.Ingress = append(slices.Clone(put.Ingress), rule)
				err := entry.Update(&put, request.ClientTypeNormal)
				require.Error(t, err)
				message := "ACL is used by device \"eth0\" of instance"
				if name == "acl-pp" {
					message = "ACL is used by device \"eth0\" of profile \"pp\""
				}

				require.Contains(t, err.Error(), message)
				require.Contains(t, err.Error(), "only supported on OVN networks")
				require.Equal(t, before, parentACLLoad(t, f, api.ProjectDefaultName, name).Info().NetworkACLPut)
			}
		}
	})

	t.Run("parent-address-set-update", func(t *testing.T) {
		for _, parent := range []string{"hostbr0", "br0"} {
			f, record := bridgedSharedACLSetup(t)
			gateway := &parentACLGateway{}
			f.s.Cluster = gateway
			parentACLAddSet(t, f, "pset")
			parentACLAddSet(t, f, "qset")
			bridgedSharedACLAddACL(t, f, api.ProjectDefaultName, "acl-ps", api.NetworkACLRule{Action: "allow", Source: "$pset", State: "enabled"})
			bridgedSharedACLAddACL(t, f, api.ProjectDefaultName, "acl-qs", api.NetworkACLRule{Action: "allow", Source: "$qset", State: "enabled"})
			parentACLAddInstance(t, f, api.Project{Name: api.ProjectDefaultName}, "c10", parent, "acl-ps")
			parentACLAddProfile(t, f, "pq", parent, "acl-qs")
			entry, err := addressset.LoadByName(f.s, api.ProjectDefaultName, "pset")
			require.NoError(t, err)
			require.NoError(t, entry.Update(&api.NetworkAddressSetPut{Addresses: []string{"10.30.1.2"}}, request.ClientTypeNormal))

			found := false
			for _, call := range record.sets {
				for _, set := range call.sets {
					if call.table == "bridge" && set.Name == "pset" {
						require.Equal(t, []string{"10.30.1.2"}, set.Addresses)
						found = true
					}
				}
			}

			require.True(t, found, "Updated parent NIC set was not applied to the bridge table")
			*record = bridgedSharedACLFirewall{}
			*gateway = parentACLGateway{}
			entry, err = addressset.LoadByName(f.s, api.ProjectDefaultName, "qset")
			require.NoError(t, err)
			require.NoError(t, entry.Update(&api.NetworkAddressSetPut{Addresses: []string{"10.30.1.3"}}, request.ClientTypeNormal))
			require.Empty(t, record.sets)
			require.Empty(t, record.rules)
			require.Empty(t, gateway.policies)
			require.Zero(t, gateway.sends)
		}
	})

	t.Run("parent-project-with-empty-access-item", func(t *testing.T) {
		f, _ := bridgedSharedACLSetup(t)
		config := map[string]string{
			"features.networks":          "true",
			"restricted":                 "true",
			"restricted.devices.nic":     "allow",
			"restricted.networks.access": "br0,",
		}

		err := f.s.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
			id, err := dbCluster.CreateProject(ctx, tx.Tx(), dbCluster.Project{Name: "tenant4"})
			if err != nil {
				return err
			}

			return dbCluster.CreateProjectConfig(ctx, tx.Tx(), id, config)
		})
		require.NoError(t, err)
		bridgedSharedACLAddACL(t, f, "tenant4", "acl-q", bridgedSharedACLRule("3008"))
		bridgedSharedACLAddACL(t, f, api.ProjectDefaultName, "acl-q", bridgedSharedACLRule("3008"))
		p := api.Project{Name: "tenant4", ProjectPut: api.ProjectPut{Config: config}}
		parentACLAddInstance(t, f, p, "q1", "br0", "acl-q")
		f.requireUsers(t, "tenant4", "acl-q", "instance:tenant4/q1/eth0")
		f.requireUsers(t, api.ProjectDefaultName, "acl-q")
	})

	t.Run("parent-ovn-cleanup-consumers", func(t *testing.T) {
		f, _ := bridgedSharedACLSetup(t)
		parentACLAddSet(t, f, "pset")
		bridgedSharedACLAddACL(t, f, api.ProjectDefaultName, "acl-ps", api.NetworkACLRule{Action: "allow", Source: "$pset", State: "enabled"})
		parentACLAddInstance(t, f, api.Project{Name: api.ProjectDefaultName}, "c10", "hostbr0", "acl-ps")
		parentACLAddProfile(t, f, "ps", "hostbr0", "acl-ps")
		f.requireUsers(t, api.ProjectDefaultName, "acl-ps", "instance:default/c10/eth0", "profile:default/ps/eth0")
		parentGroup := parentACLSeedGroup(t, f, "acl-ps")
		profileGroup := parentACLSeedGroup(t, f, "acl-y")
		l := logger.AddContext(logger.Ctx{})
		_, err := addressset.OVNEnsureAddressSets(f.s, l, f.nb, api.ProjectDefaultName, []string{"pset"})
		require.NoError(t, err)
		before := f.snapshot(t)
		f.requireSet(t, before, "pset", true)
		require.Contains(t, before.groups, string(parentGroup))
		require.Contains(t, before.groups, string(profileGroup))
		f.requireGroups(t, before, "acl-z", true, "tenant/t1/eth0", "ovn1")

		require.NoError(t, acl.OVNPortGroupDeleteIfUnused(f.s, l, f.nb, api.ProjectDefaultName, nil, ""))
		after := f.snapshot(t)
		require.NotContains(t, after.groups, string(parentGroup))
		require.Contains(t, after.groups, string(profileGroup))
		f.requireGroups(t, after, "acl-z", true, "tenant/t1/eth0", "ovn1")

		require.NoError(t, addressset.OVNDeleteAddressSetsViaACLs(f.s, l, f.nb, api.ProjectDefaultName, []string{"acl-ps"}, nil, ""))
		f.requireSet(t, f.snapshot(t), "pset", false)
		require.NoError(t, addressset.OVNDeleteAddressSetsViaACLs(f.s, l, f.nb, api.ProjectDefaultName, []string{"acl-z"}, nil, ""))
		f.requireSet(t, f.snapshot(t), "db", true)

		_, err = addressset.OVNEnsureAddressSets(f.s, l, f.nb, api.ProjectDefaultName, []string{"pset"})
		require.NoError(t, err)
		f.requireSet(t, f.snapshot(t), "pset", true)
		require.NoError(t, addressset.OVNAddressSetsDeleteIfUnused(f.s, l, f.nb, api.ProjectDefaultName))
		after = f.snapshot(t)
		f.requireSet(t, after, "pset", false)
		f.requireSet(t, after, "web", true)
	})
}
