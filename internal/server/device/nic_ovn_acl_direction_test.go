//go:build linux && cgo && !agent

package device

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	ovsClient "github.com/ovn-kubernetes/libovsdb/client"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/db"
	dbCluster "github.com/lxc/incus/v7/internal/server/db/cluster"
	"github.com/lxc/incus/v7/internal/server/network/acl"
	ovnNB "github.com/lxc/incus/v7/internal/server/network/ovn/schema/ovn-nb"
	"github.com/lxc/incus/v7/shared/api"
)

// aclRows returns the ACL rows of a port group or logical switch.
func (f *ovnSiblingTest) aclRows(owner string) []ovnNB.ACL {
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

	switches := []ovnNB.LogicalSwitch{}
	require.NoError(f.t, reader.List(ctx, &switches))

	uuids := map[string][]string{}
	for _, portGroup := range portGroups {
		uuids[portGroup.Name] = portGroup.ACLs
	}

	for _, ls := range switches {
		uuids[ls.Name] = ls.ACLs
	}

	rows := make([]ovnNB.ACL, 0, len(uuids[owner]))
	for _, uuid := range uuids[owner] {
		row := ovnNB.ACL{UUID: uuid}
		require.NoError(f.t, reader.Get(ctx, &row))
		rows = append(rows, row)
	}

	return rows
}

// TestOVNACLDirections checks that traffic between two NICs has to pass both the sender's egress and the receiver's
// ingress rules: egress rules are from-lport ones on the sending port and ingress rules to-lport ones on the receiving port.
func TestOVNACLDirections(t *testing.T) {
	f := newOVNSiblingTest(t, map[string]ovnSiblingNIC{"eth0": {network: "ovn1", acls: "acl-old"}})

	err := f.s.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		id, err := dbCluster.CreateNetworkACL(ctx, tx.Tx(), dbCluster.NetworkACL{
			Project: api.ProjectDefaultName,
			Name:    "acl-both",
			Ingress: []api.NetworkACLRule{{Action: "allow", Source: "10.0.0.1", Protocol: "tcp", DestinationPort: "22", State: "enabled"}},
			Egress:  []api.NetworkACLRule{{Action: "allow", Destination: "10.0.0.2", Protocol: "tcp", DestinationPort: "23", State: "enabled"}, {Action: "allow", Destination: "@internal", Protocol: "tcp", DestinationPort: "24", State: "enabled"}},
		})
		f.aclIDs["acl-both"] = id

		return err
	})
	require.NoError(t, err)

	f.update(map[string]ovnSiblingNIC{"eth0": {network: "ovn1", acls: "acl-both"}}, true)

	aclID := f.aclIDs["acl-both"]
	netID := f.netIDs["ovn1"]
	portGroups := acl.OVNACLDirectionalPortGroups(aclID)

	// find returns the row whose match contains all the given parts.
	find := func(rows []ovnNB.ACL, parts ...string) *ovnNB.ACL {
		for i, row := range rows {
			found := true
			for _, part := range parts {
				found = found && strings.Contains(row.Match, part)
			}

			if found {
				return &rows[i]
			}
		}

		return nil
	}

	// requireSide checks that the row is a sender or receiver one with the given action.
	requireSide := func(name string, row *ovnNB.ACL, sender bool, port string, action string) {
		t.Helper()

		if !assert.NotNil(t, row, "%s: no such rule", name) {
			return
		}

		assert.Equal(t, action, row.Action, name)

		if sender {
			assert.Equal(t, "from-lport", row.Direction, name)
			assert.Contains(t, row.Match, "inport == "+port, name)
			assert.NotContains(t, row.Match, "outport", name)
			assert.Equal(t, "true", row.Options["apply-after-lb"], name)
		} else {
			assert.Equal(t, "to-lport", row.Direction, name)
			assert.Contains(t, row.Match, "outport == "+port, name)
			assert.Empty(t, row.Options, name)
		}
	}

	// The rules of the ACL.
	egress := f.aclRows(string(portGroups.Egress))
	requireSide("egress rule", find(egress, "10.0.0.2", "tcp.dst == 23"), true, "@"+string(portGroups.Egress), "allow-related")
	requireSide("ingress rule", find(f.aclRows(string(portGroups.Ingress)), "10.0.0.1", "tcp.dst == 22"), false, "@"+string(portGroups.Ingress), "allow-related")
	requireSide("network specific egress rule", find(f.aclRows(string(acl.OVNACLNetworkPortGroupName(aclID, netID))), "tcp.dst == 24"), true, "@"+string(portGroups.Egress), "allow-related")

	// OVN's own answers to DHCP and neighbor discovery requests have to get past the sender's rules.
	requireSide("DHCP requests", find(egress, "udp.dst == 67"), true, "@"+string(portGroups.Egress), "allow")
	requireSide("neighbor discovery", find(egress, "nd_rs"), true, "@"+string(portGroups.Egress), "allow")

	// Each directional port group drops unmatched traffic on both sides.
	for _, portGroup := range []string{string(portGroups.All), string(portGroups.Ingress), string(portGroups.Egress), string(portGroups.IngressReversed), string(portGroups.EgressReversed)} {
		directions := []string{}
		for _, row := range f.aclRows(portGroup) {
			// A single sender rule before the load balancers would get evaluated ahead of all others.
			assert.Equal(t, row.Direction == "from-lport", row.Options["apply-after-lb"] == "true", "options of %q", row.Match)

			if row.Action == "drop" && row.Priority == 0 {
				directions = append(directions, row.Direction)
			}
		}

		assert.ElementsMatch(t, []string{"from-lport", "to-lport"}, directions, "default rules of %s", portGroup)
	}

	// The NIC's default rules.
	port := fmt.Sprintf("%q", string(f.ports["eth0"]))
	defaults := f.aclRows(string(acl.OVNIntSwitchPortGroupName(netID)))
	requireSide("egress default", find(defaults, "inport == "+port), true, port, "reject")
	requireSide("ingress default", find(defaults, "outport == "+port), false, port, "reject")

	// Every baseline rule for traffic sent by a NIC exists on both sides.
	baseline := f.aclRows(string(acl.OVNIntSwitchName(netID)))
	router := fmt.Sprintf("outport == %q && ", string(acl.OVNIntSwitchRouterPortName(netID)))
	checked := 0
	for _, row := range baseline {
		if row.Direction != "to-lport" || strings.HasPrefix(row.Match, "inport == ") {
			continue
		}

		checked++
		match := strings.TrimPrefix(row.Match, router)
		found := false
		for _, other := range baseline {
			found = found || other.Direction == "from-lport" && other.Match == match && other.Action == row.Action && other.Priority == row.Priority && other.Options["apply-after-lb"] == "true"
		}

		assert.True(t, found, "baseline rule %q has no sender side", row.Match)
	}

	assert.GreaterOrEqual(t, checked, 8)
}
