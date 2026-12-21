package main

import (
	"context"
	"maps"
	"net"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/suite"

	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/internal/server/dnsmasq/dhcpalloc"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/network"
	"github.com/lxc/incus/v7/shared/api"
)

// issue714Suite checks the rebuild of all DHCP entries of a bridge.
type issue714Suite struct {
	daemonTestSuite
}

// TestIssue714Rebuild runs the issue 714, 715 and 716 tests of the rebuild.
func TestIssue714Rebuild(t *testing.T) {
	suite.Run(t, &issue714Suite{})
}

// network creates the bridge with stateful DHCPv6.
func (s *issue714Suite) network() {
	issue641CreateNetwork(&s.daemonTestSuite, issue641Network, map[string]string{"ipv4.address": "10.84.0.1/24", "ipv6.address": "fd42:84::1/64", "ipv6.dhcp.stateful": "true"})
}

// rebuild rebuilds the entries of the bridge.
func (s *issue714Suite) rebuild() {
	s.Require().NoError(network.UpdateDNSMasqStatic(s.d.State(), issue641Network))
}

// TestHolderKeepsAddress checks that a rebuild leaves a static address with the instance that has it, not with its copy.
func (s *issue714Suite) TestHolderKeepsAddress() {
	s.network()

	nic := issue641NIC("ipv4.address", "10.84.0.9", "ipv6.address", "fd42:84::9")
	for _, name := range []string{"vm1", "vm2"} {
		_, err := issue641Create(&s.daemonTestSuite, instancetype.VM, name, nic)
		s.Require().NoError(err)
	}

	// The order of the instances is random.
	for range 30 {
		s.rebuild()
		s.Require().Equal("10.84.0.9,[fd42:84::9],vm1", issue641Entry(&s.daemonTestSuite, "vm1"))
		s.Require().Equal("vm2", issue641Entry(&s.daemonTestSuite, "vm2"))
	}

	// Without any entry, one of them gets the whole address pair and keeps it.
	for _, name := range []string{"vm1", "vm2"} {
		s.Require().NoError(os.Remove(issue641EntryPath(&s.daemonTestSuite, name)))
	}

	s.rebuild()
	entries := []string{issue641Entry(&s.daemonTestSuite, "vm1"), issue641Entry(&s.daemonTestSuite, "vm2")}
	s.Contains([][]string{{"10.84.0.9,[fd42:84::9],vm1", "vm2"}, {"vm1", "10.84.0.9,[fd42:84::9],vm2"}}, entries)
	for range 30 {
		s.rebuild()
		s.Require().Equal(entries, []string{issue641Entry(&s.daemonTestSuite, "vm1"), issue641Entry(&s.daemonTestSuite, "vm2")})
	}
}

// TestTwoHolders checks that an address in the entries of two instances, as older versions wrote it, stays with the
// running one.
func (s *issue714Suite) TestTwoHolders() {
	s.network()

	instances := map[string]instance.Instance{}
	for _, name := range []string{"vm1", "vm2"} {
		inst, err := issue641Create(&s.daemonTestSuite, instancetype.VM, name, issue641NIC("ipv4.address", "10.84.0.9", "ipv6.address", "fd42:84::9"))
		s.Require().NoError(err)
		instances[name] = inst
	}

	for running, stopped := range map[string]string{"vm1": "vm2", "vm2": "vm1"} {
		s.Require().NoError(instances[running].VolatileSet(map[string]string{"volatile.last_state.power": instance.PowerStateRunning}))
		s.Require().NoError(instances[stopped].VolatileSet(map[string]string{"volatile.last_state.power": instance.PowerStateStopped}))

		// The order of the instances is random.
		for range 30 {
			for name, inst := range instances {
				line := inst.LocalConfig()["volatile.eth0.hwaddr"] + ",10.84.0.9,[fd42:84::9]," + name + "\n"
				s.Require().NoError(os.WriteFile(issue641EntryPath(&s.daemonTestSuite, name), []byte(line), 0o644))
			}

			s.rebuild()
			s.Require().Equal("10.84.0.9,[fd42:84::9],"+running, issue641Entry(&s.daemonTestSuite, running))
			s.Require().Equal(stopped, issue641Entry(&s.daemonTestSuite, stopped))
		}
	}
}

// TestOneSharedAddress checks two NICs that share only an IPv6 address, in two notations (issue 716).
func (s *issue714Suite) TestOneSharedAddress() {
	s.network()

	_, err := issue641Create(&s.daemonTestSuite, instancetype.VM, "vm1", issue641NIC("ipv6.address", "fd42:84:0:0:0:0:0:7"))
	s.Require().NoError(err)
	vm2, err := issue641Create(&s.daemonTestSuite, instancetype.VM, "vm2", issue641NIC("ipv4.address", "10.84.0.9", "ipv6.address", "fd42:84::7"))
	s.Require().NoError(err)

	for range 10 {
		s.rebuild()
		s.Require().Equal("[fd42:84::7],vm1", issue641Entry(&s.daemonTestSuite, "vm1"))
		s.Require().Equal("10.84.0.9,vm2", issue641Entry(&s.daemonTestSuite, "vm2"))
	}

	s.ErrorContains(issue641PreStart(&s.daemonTestSuite, vm2, vm2.ExpandedDevices()["eth0"]), `IP address "fd42:84::7" already allocated to another NIC`)
}

// TestAllocatedAddressWins checks that an address that IP filtering allocated stays with its NIC when another one is
// configured with it.
func (s *issue714Suite) TestAllocatedAddressWins() {
	s.network()

	vm1, err := issue641Create(&s.daemonTestSuite, instancetype.VM, "vm1", issue641NIC("security.ipv4_filtering", "true"))
	s.Require().NoError(err)
	_, err = issue641Create(&s.daemonTestSuite, instancetype.VM, "vm2", issue641NIC("ipv4.address", "10.84.0.50"))
	s.Require().NoError(err)

	line := vm1.LocalConfig()["volatile.eth0.hwaddr"] + ",10.84.0.50,vm1\n"
	s.Require().NoError(os.WriteFile(issue641EntryPath(&s.daemonTestSuite, "vm1"), []byte(line), 0o644))
	for range 30 {
		s.rebuild()
		s.Require().Equal("10.84.0.50,vm1", issue641Entry(&s.daemonTestSuite, "vm1"))
		s.Require().Equal("vm2", issue641Entry(&s.daemonTestSuite, "vm2"))
	}
}

// TestUnreadableEntry checks that an entry that can't be read holds no address and doesn't stop the rebuild.
func (s *issue714Suite) TestUnreadableEntry() {
	s.network()

	vm1, err := issue641Create(&s.daemonTestSuite, instancetype.VM, "vm1", issue641NIC("security.ipv4_filtering", "true"))
	s.Require().NoError(err)

	line := vm1.LocalConfig()["volatile.eth0.hwaddr"] + ",10.84.0.50,[1.2.3.x],vm1\n"
	s.Require().NoError(os.WriteFile(issue641EntryPath(&s.daemonTestSuite, "vm1"), []byte(line), 0o644))
	s.rebuild()
	s.Equal("vm1", issue641Entry(&s.daemonTestSuite, "vm1"))
}

// TestInvalidMACAddress checks that a bad MAC address in an existing record harms nothing but its own NIC (issue 715).
func (s *issue714Suite) TestInvalidMACAddress() {
	s.network()
	s.Require().NoError(os.WriteFile(filepath.Join(s.tmpdir, "networks", issue641Network, "dnsmasq.leases"), nil, 0o644))

	_, err := issue641Create(&s.daemonTestSuite, instancetype.VM, "vm1", issue641NIC("ipv4.address", "10.84.0.9"))
	s.Require().NoError(err)
	bad, err := issue641Create(&s.daemonTestSuite, instancetype.VM, "bad", issue641NIC("security.ipv4_filtering", "true"))
	s.Require().NoError(err)

	for _, value := range []string{"a:b:c:d:e:zz", "10:66:6a:00:00:01\n10:66:6a:00:00:02,10.84.0.99,other"} {
		// A user can't set it.
		config := maps.Clone(bad.LocalConfig())
		config["volatile.eth0.hwaddr"] = value
		err = bad.Update(db.InstanceArgs{Type: bad.Type(), Architecture: bad.Architecture(), Profiles: bad.Profiles(), Config: config, Devices: bad.LocalDevices(), Name: bad.Name(), Project: api.ProjectDefaultName}, true)
		s.Require().ErrorContains(err, "invalid MAC address", value)

		// An older version accepted it and wrote it into the entry.
		s.Require().NoError(s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
			return tx.UpdateInstanceConfig(bad.ID(), map[string]string{"volatile.eth0.hwaddr": value})
		}))
		s.Require().NoError(os.WriteFile(issue641EntryPath(&s.daemonTestSuite, "bad"), []byte(value+",10.84.0.50,bad\n"), 0o644))

		for range 2 {
			s.rebuild()
			s.Equal("missing", issue641Entry(&s.daemonTestSuite, "bad"), value)
			s.Equal("10.84.0.9,vm1", issue641Entry(&s.daemonTestSuite, "vm1"), value)
		}

		// Other NICs still get an address from IP filtering.
		n, err := network.LoadByName(s.d.State(), api.ProjectDefaultName, issue641Network)
		s.Require().NoError(err)
		opts := &dhcpalloc.Options{ProjectName: api.ProjectDefaultName, HostName: "vm3", DeviceName: "eth0", HostMAC: net.HardwareAddr{0x10, 0x66, 0x6a, 0, 0, 3}, Network: n}
		s.NoError(dhcpalloc.AllocateTask(opts, func(t *dhcpalloc.Transaction) error {
			_, err := t.AllocateIPv4()
			return err
		}), value)
	}
}
