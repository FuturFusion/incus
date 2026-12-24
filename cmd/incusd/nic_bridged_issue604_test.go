package main

import (
	"context"
	"fmt"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/suite"

	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/internal/server/device"
	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/network"
	"github.com/lxc/incus/v7/shared/api"
)

const (
	issue604Network = "issue604br"
	issue604Host    = "issue604h"
	issue604V4      = "10.83.0.9"
	issue604V6      = "[fd42:83::9]"
)

// issue604Suite checks which addresses a bridged NIC with IP filtering keeps in its DHCP entry.
type issue604Suite struct {
	daemonTestSuite
}

// TestIssue604FilteredAddress runs the issue 604 tests.
func TestIssue604FilteredAddress(t *testing.T) {
	suite.Run(t, &issue604Suite{})
}

// SetupTest creates the managed bridge.
func (s *issue604Suite) SetupTest() {
	s.daemonTestSuite.SetupTest()

	err := s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		id, err := tx.CreateNetwork(ctx, api.ProjectDefaultName, issue604Network, "", db.NetworkTypeBridge, nil)
		if err != nil {
			return err
		}

		return tx.NetworkNodeCreated(id)
	})
	s.Req.NoError(err)
	s.Req.NoError(os.MkdirAll(filepath.Join(s.tmpdir, "networks", issue604Network, "dnsmasq.hosts"), 0o755))
}

// setNetwork configures the bridge, changing the given keys of its default config.
func (s *issue604Suite) setNetwork(keys map[string]string) {
	config := map[string]string{"ipv4.address": "10.83.0.1/24", "ipv6.address": "fd42:83::1/64", "ipv6.dhcp.stateful": "true"}
	for k, v := range keys {
		config[k] = v
	}

	err := s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		return tx.UpdateNetwork(ctx, api.ProjectDefaultName, issue604Network, "", config)
	})
	s.Require().NoError(err)
}

// nic returns a NIC on the bridge.
func (s *issue604Suite) nic(keys map[string]string) deviceConfig.Device {
	nic := deviceConfig.Device{"type": "nic", "network": issue604Network}
	for k, v := range keys {
		nic[k] = v
	}

	return nic
}

// create creates a stopped VM with the NIC.
func (s *issue604Suite) create(name string, nic deviceConfig.Device) instance.Instance {
	st := s.d.State()
	st.InstanceTypes = map[instancetype.Type]error{instancetype.Container: nil, instancetype.VM: nil}

	devices := deviceConfig.Devices{"root": {"type": "disk", "path": "/", "pool": daemonTestSuiteDefaultStoragePool}, "eth0": nic}
	inst, op, _, err := instance.CreateInternal(st, db.InstanceArgs{Type: instancetype.VM, Name: name, Devices: devices}, nil, true, true, false)
	s.Require().NoError(err)
	op.Done(nil)

	return inst
}

// update changes the NIC of the stopped VM.
func (s *issue604Suite) update(inst instance.Instance, nic deviceConfig.Device) {
	devices := inst.LocalDevices().Clone()
	devices["eth0"] = nic
	err := inst.Update(db.InstanceArgs{Type: inst.Type(), Architecture: inst.Architecture(), Profiles: inst.Profiles(), Config: inst.LocalConfig(), Devices: devices, Name: inst.Name(), Project: api.ProjectDefaultName}, true)
	s.Require().NoError(err)
}

// entry returns the DHCP entry of the VM's NIC without the MAC address.
func (s *issue604Suite) entry(name string) string {
	content, err := os.ReadFile(s.entryPath(name))
	s.Require().NoError(err)

	_, fields, _ := strings.Cut(strings.TrimSpace(string(content)), ",")

	return fields
}

// allocate writes addresses into the VM's DHCP entry, like the IP filtering does when the NIC starts.
func (s *issue604Suite) allocate(name string, addresses string) {
	content, err := os.ReadFile(s.entryPath(name))
	s.Require().NoError(err)

	mac, _, _ := strings.Cut(string(content), ",")
	s.Require().NoError(os.WriteFile(s.entryPath(name), []byte(fmt.Sprintf("%s,%s,%s\n", mac, addresses, name)), 0o644))
}

// entryPath returns the path of the DHCP entry of the VM's NIC.
func (s *issue604Suite) entryPath(name string) string {
	return filepath.Join(s.tmpdir, "networks", issue604Network, "dnsmasq.hosts", name+".eth0")
}

// TestStopped checks the DHCP entry after an edit of a stopped NIC.
func (s *issue604Suite) TestStopped() {
	filter := func(keys map[string]string) map[string]string {
		filtered := map[string]string{"security.ipv4_filtering": "true", "security.ipv6_filtering": "true"}
		for k, v := range keys {
			filtered[k] = v
		}

		return filtered
	}

	static := map[string]string{"ipv4.address": issue604V4, "ipv6.address": "fd42:83::9"}
	auto := "10.83.0.50,[fd42:83::50]"

	rows := []struct {
		name     string
		network  map[string]string
		before   map[string]string
		allocate string // Addresses that the IP filtering allocated.
		after    map[string]string
		want     string
	}{
		// An address that was configured until now.
		{name: "unset-ipv4", before: filter(static), after: filter(map[string]string{"ipv6.address": "fd42:83::9"}), want: issue604V6 + ",vm1"},
		{name: "unset-ipv6", before: filter(static), after: filter(map[string]string{"ipv4.address": issue604V4}), want: issue604V4 + ",vm1"},
		{name: "unset-both", before: filter(static), after: filter(nil), want: "vm1"},
		{name: "unset-and-enable-filtering", before: static, after: filter(nil), want: "vm1"},
		{name: "change", before: filter(static), after: filter(map[string]string{"ipv4.address": "10.83.0.20", "ipv6.address": "fd42:83::9"}), want: "10.83.0.20," + issue604V6 + ",vm1"},
		{name: "unset-ipv4-keep-allocated-ipv6", before: filter(map[string]string{"ipv4.address": issue604V4}), allocate: issue604V4 + ",[fd42:83::50]", after: filter(nil), want: "[fd42:83::50],vm1"},

		// Addresses that the IP filtering allocated.
		{name: "other-key", before: filter(nil), allocate: auto, after: filter(map[string]string{"limits.ingress": "10Mbit"}), want: auto + ",vm1"},
		{name: "ipv4-none", before: filter(nil), allocate: auto, after: filter(map[string]string{"ipv4.address": "none"}), want: "[fd42:83::50],vm1"},
		{name: "ipv6-none", before: filter(nil), allocate: auto, after: filter(map[string]string{"ipv6.address": "none"}), want: "10.83.0.50,vm1"},
		{name: "ipv4-in-instance", before: filter(nil), allocate: auto, after: filter(map[string]string{"ipv4.address": "10.83.0.9/24"}), want: issue604V4 + ",[fd42:83::50],vm1"},
		{name: "ipv6-in-instance", before: filter(nil), allocate: auto, after: filter(map[string]string{"ipv6.address": "fd42:83::9/64"}), want: "10.83.0.50," + issue604V6 + ",vm1"},
		{name: "ipv4-filtering-off", before: filter(nil), allocate: auto, after: map[string]string{"security.ipv6_filtering": "true"}, want: "[fd42:83::50],vm1"},
		{name: "ipv6-filtering-off", before: filter(nil), allocate: auto, after: map[string]string{"security.ipv4_filtering": "true"}, want: "10.83.0.50,vm1"},
		{name: "no-dhcpv4", network: map[string]string{"ipv4.dhcp": "false"}, before: filter(nil), allocate: auto, after: filter(map[string]string{"limits.ingress": "10Mbit"}), want: "[fd42:83::50],vm1"},
		{name: "no-dhcpv6", network: map[string]string{"ipv6.dhcp": "false"}, before: filter(nil), allocate: auto, after: filter(map[string]string{"limits.ingress": "10Mbit"}), want: "10.83.0.50,vm1"},
	}

	for _, row := range rows {
		s.Run(row.name, func() {
			s.setNetwork(row.network)
			inst := s.create("vm1", s.nic(row.before))
			defer func() { s.NoError(inst.Delete(true, true)) }()

			if row.allocate != "" {
				s.allocate("vm1", row.allocate)
			}

			s.update(inst, s.nic(row.after))
			s.Equal(row.want, s.entry("vm1"))

			// Starting the network rebuilds all entries from the existing ones.
			s.Require().NoError(network.UpdateDNSMasqStatic(s.d.State(), issue604Network))
			s.Equal(row.want, s.entry("vm1"))

			// The removed address can go to another instance, which is then the only one with it.
			if row.name == "unset-ipv4" {
				other := s.create("vm2", s.nic(map[string]string{"ipv4.address": issue604V4}))
				defer func() { s.NoError(other.Delete(true, true)) }()

				s.Equal(issue604V4+",vm2", s.entry("vm2"))
				s.Equal(issue604V6+",vm1", s.entry("vm1"))
			}
		})
	}
}

// TestStoppedWithoutDNSMasq checks that an address removed while the network doesn't use dnsmasq doesn't come back later.
func (s *issue604Suite) TestStoppedWithoutDNSMasq() {
	ipv4Only := map[string]string{"ipv6.address": "none", "ipv6.dhcp.stateful": "", "dns.mode": "none"}
	s.setNetwork(ipv4Only)
	inst := s.create("vm1", s.nic(map[string]string{"ipv4.address": issue604V4, "security.ipv4_filtering": "true"}))
	s.Equal(issue604V4, s.entry("vm1"))

	noDNSMasq := maps.Clone(ipv4Only)
	noDNSMasq["ipv4.dhcp"] = "false"
	s.setNetwork(noDNSMasq)
	s.update(inst, s.nic(map[string]string{"security.ipv4_filtering": "true"}))

	s.setNetwork(ipv4Only)
	s.Require().NoError(network.UpdateDNSMasqStatic(s.d.State(), issue604Network))
	s.NoFileExists(s.entryPath("vm1"))
}

// TestRunning checks that the filter and the DHCP entry of a running NIC hold the same address after an edit.
// It runs itself again in a network namespace of its own, so it needs root.
func (s *issue604Suite) TestRunning() {
	if os.Getenv("ISSUE604_NETNS") == "" {
		for _, tool := range []string{"unshare", "ip", "nft", "tc"} {
			_, err := exec.LookPath(tool)
			if err != nil {
				s.T().Skipf("Missing tool %q", tool)
			}
		}

		setup := fmt.Sprintf("mount -t sysfs sysfs /sys && ip link add %s type bridge && ip link set %s up && ip link add %s type dummy && nft list tables", issue604Network, issue604Network, issue604Host)
		unshare := []string{"--net", "--mount", "sh", "-c"}
		output, err := exec.Command("unshare", append(unshare, setup)...).CombinedOutput()
		if err != nil {
			s.T().Skipf("Can't set up a network namespace: %v (%s)", err, output)
		}

		cmd := exec.Command("unshare", append(unshare, setup+` && exec "$0" "$@"`, os.Args[0], "-test.v", "-test.run=^TestIssue604FilteredAddress$/^TestRunning$")...)
		cmd.Env = append(os.Environ(), "ISSUE604_NETNS=1")
		output, err = cmd.CombinedOutput()
		s.Require().NoError(err, string(output))
		s.Require().Contains(string(output), "--- PASS: TestIssue604FilteredAddress/TestRunning/no-dhcpv4", string(output))

		return
	}

	const (
		onlyOldAddress = "ip saddr != " + issue604V4 + " drop"
		blocked        = "meta protocol ip drop"
	)

	rows := []struct {
		name     string
		network  map[string]string
		address  string // The address the running NIC is changed to.
		wantRule string // The IPv4 rule of the filter.
		want     string
	}{
		{name: "unset", wantRule: onlyOldAddress, want: issue604V4 + ",vm1"},
		{name: "none", address: "none", wantRule: blocked, want: "vm1"},
		{name: "no-dhcpv4", network: map[string]string{"ipv4.dhcp": "false"}, wantRule: blocked, want: "vm1"},
	}

	for _, row := range rows {
		s.Run(row.name, func() {
			s.setNetwork(row.network)
			s.Require().NoError(os.WriteFile(filepath.Join(s.tmpdir, "networks", issue604Network, "dnsmasq.leases"), nil, 0o644))

			static := s.nic(map[string]string{"ipv4.address": issue604V4, "security.ipv4_filtering": "true"})
			inst := s.create("vm1", static)
			defer func() { s.NoError(inst.Delete(true, true)) }()

			volatile := map[string]string{"host_name": issue604Host, "hwaddr": inst.LocalConfig()["volatile.eth0.hwaddr"]}
			update := func(old deviceConfig.Device, changed deviceConfig.Device) {
				dev, err := device.New(inst, s.d.State(), "eth0", changed.Clone(), false, func() map[string]string { return volatile }, func(map[string]string) error { return nil })
				s.Require().NoError(err)
				s.Require().NoError(dev.Update(deviceConfig.Devices{"eth0": old.Clone()}, true))
			}

			requireRule := func(want string) {
				output, err := exec.Command("nft", "list", "table", "bridge", "incus").CombinedOutput()
				s.Require().NoError(err, string(output))

				for _, rule := range []string{onlyOldAddress, blocked} {
					s.Require().Equal(rule == want, strings.Contains(string(output), rule), "%q in %s", rule, output)
				}
			}

			// Set up the filter for the configured address.
			update(s.nic(nil), static)
			requireRule(onlyOldAddress)
			s.Require().Equal(issue604V4+",vm1", s.entry("vm1"))

			changed := s.nic(map[string]string{"security.ipv4_filtering": "true"})
			if row.address != "" {
				changed["ipv4.address"] = row.address
			}

			update(static, changed)
			requireRule(row.wantRule)
			s.Equal(row.want, s.entry("vm1"))
		})
	}
}
