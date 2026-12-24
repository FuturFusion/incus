//go:build linux && cgo && !agent

package device

import (
	"context"
	"maps"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/db"
	dbCluster "github.com/lxc/incus/v7/internal/server/db/cluster"
	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/network/acl"
	"github.com/lxc/incus/v7/shared/api"
)

// issue583OVN is instance c1, stored with the static NIC eth0 on network ovn1, during an edit.
type issue583OVN struct {
	*ovnSiblingTest
}

// issue583NewOVN creates the networks and instance c1 with eth0 started on ovn1.
func issue583NewOVN(t *testing.T) issue583OVN {
	t.Helper()

	return issue583OVN{newOVNSiblingTest(t, map[string]ovnSiblingNIC{"eth0": {network: "ovn1"}})}
}

// issue583NIC returns a NIC on ovn1 with the given MAC address ending and static IPv4 address (none when empty).
func issue583NIC(mac string, ipv4 string) deviceConfig.Device {
	dev := deviceConfig.Device{"type": "nic", "network": "ovn1", "hwaddr": "00:16:3e:05:83:" + mac, "limits.egress": "10Mbit"}
	if ipv4 != "" {
		dev["ipv4.address"] = ipv4
	}

	return dev
}

// device returns a NIC of the instance and the result of its validation.
func (f issue583OVN) device(name string, config deviceConfig.Device) (Device, error) {
	return New(f.inst, f.s, name, config.Clone(), false, func() map[string]string { return map[string]string{} }, func(map[string]string) error { return nil })
}

// reserved returns whether ovn1 has a DHCPv4 reservation for the address.
func (f issue583OVN) reserved(ipv4 string) bool {
	f.t.Helper()

	reservations, err := f.nb.GetLogicalSwitchDHCPv4Revervations(context.Background(), acl.OVNIntSwitchName(f.netIDs["ovn1"]))
	require.NoError(f.t, err)

	for _, reservation := range reservations {
		if reservation.Start.String() == ipv4 {
			return true
		}
	}

	return false
}

// TestIssue583OVNReplace checks that a NIC can take the network of a removed NIC, and that each DHCPv4 reservation follows its NIC.
func TestIssue583OVNReplace(t *testing.T) {
	for _, ipv4 := range []string{"10.239.1.11", "10.239.1.10"} {
		t.Run(ipv4, func(t *testing.T) {
			f := issue583NewOVN(t)
			old := f.inst.devices["eth0"]
			eth1 := issue583NIC("11", ipv4)
			f.inst.devices = deviceConfig.Devices{"eth0": {"type": "nic", "nictype": "p2p"}, "eth1": eth1}

			// The removal's validation finds the conflict with eth1, but the removal goes on.
			require.True(t, f.reserved("10.239.1.10"))
			dev, err := f.device("eth0", old)
			require.ErrorContains(t, err, `conflict between "eth0" and "eth1"`)
			require.NoError(t, dev.Remove(true))
			require.Equal(t, ipv4 == "10.239.1.10", f.reserved("10.239.1.10"), "Only a replacement using the same address must keep its reservation")

			dev, err = f.device("eth1", eth1)
			require.NoError(t, err)
			require.NoError(t, dev.Add())
			assert.True(t, f.reserved(ipv4))

			// A failed start removes the new NIC again while the database still holds the old one.
			require.NoError(t, dev.Remove(true))
			assert.False(t, f.reserved(ipv4), "The reservation must not outlive the reverted NIC")
		})
	}
}

// TestIssue583OVNConflict checks which NICs of the resulting configuration conflict on one network.
func TestIssue583OVNConflict(t *testing.T) {
	f := issue583NewOVN(t)
	static := f.inst.devices["eth0"]
	nested := issue583NIC("11", "10.239.1.11")
	maps.Copy(nested, deviceConfig.Device{"nested": "eth0", "vlan": "5"})
	nestedSameIP := nested.Clone()
	nestedSameIP["ipv4.address"] = "10.239.1.10"
	dnsConflict := `conflict between "eth1" and "eth0"`

	rows := []struct {
		name string
		eth0 deviceConfig.Device
		eth1 deviceConfig.Device
		err  string
	}{
		{"static-next-to-static", static, issue583NIC("11", "10.239.1.11"), dnsConflict},
		{"dynamic-next-to-static", static, issue583NIC("11", ""), `conflict between "eth0" and "eth1"`},
		{"static-next-to-dynamic", issue583NIC("10", ""), issue583NIC("11", "10.239.1.11"), dnsConflict},
		{"dynamic-next-to-dynamic", issue583NIC("10", ""), issue583NIC("11", ""), ""},
		{"nested", static, nested, ""},
		{"nested-same-address", static, nestedSameIP, `IP address "10.239.1.10" already defined on another NIC`},
	}

	for _, row := range rows {
		f.inst.devices = deviceConfig.Devices{"eth0": row.eth0, "eth1": row.eth1}

		// An update validates every NIC, and one refusal is enough.
		_, err := f.device("eth1", row.eth1)
		if err == nil {
			_, err = f.device("eth0", row.eth0)
		}

		if row.err != "" {
			assert.ErrorContains(t, err, row.err, row.name)
		} else {
			assert.NoError(t, err, row.name)
		}
	}
}

// TestIssue583OVNKeepsReservation checks that a removed NIC leaves the reservation of an address that another NIC uses.
func TestIssue583OVNKeepsReservation(t *testing.T) {
	t.Run("own-nic", func(t *testing.T) {
		f := issue583NewOVN(t)

		// Stored by an update that skipped the conflicting eth1, so eth1 has no port.
		dev, err := f.device("eth1", issue583NIC("11", "10.239.1.10"))
		require.Error(t, err)
		require.True(t, f.reserved("10.239.1.10"))

		// The in-memory server refuses the empty transaction for the missing port, after the reservation step.
		err = dev.Remove(true)
		if err != nil {
			require.ErrorContains(t, err, "not enough args")
		}

		assert.True(t, f.reserved("10.239.1.10"))
	})

	t.Run("other-instance", func(t *testing.T) {
		f := issue583NewOVN(t)
		err := f.s.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
			id, err := dbCluster.CreateInstance(ctx, tx.Tx(), dbCluster.Instance{Project: api.ProjectDefaultName, Name: "c2", Node: "none", Type: instancetype.Container, Architecture: 1, CreationDate: time.Now()})
			if err != nil {
				return err
			}

			return dbCluster.CreateInstanceDevices(ctx, tx.Tx(), id, map[string]dbCluster.Device{"eth0": {Name: "eth0", Type: dbCluster.TypeNIC, Config: map[string]string{"network": "ovn1", "ipv4.address": "10.239.1.10"}}})
		})
		require.NoError(t, err)

		old := f.inst.devices["eth0"]
		f.inst.devices = deviceConfig.Devices{}
		dev, err := f.device("eth0", old)
		require.Error(t, err)
		require.True(t, f.reserved("10.239.1.10"))
		require.NoError(t, dev.Remove(true))
		assert.True(t, f.reserved("10.239.1.10"))
	})
}
