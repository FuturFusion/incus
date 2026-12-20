package main

import (
	"context"
	"maps"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/suite"

	"github.com/lxc/incus/v7/internal/server/db"
	dbCluster "github.com/lxc/incus/v7/internal/server/db/cluster"
	"github.com/lxc/incus/v7/internal/server/device"
	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/internal/server/fsmonitor"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/drivers/qmp"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/shared/api"
)

// issue583MAC is a MAC address that a test gives to a NIC explicitly.
const issue583MAC = "00:16:3e:05:83:01"

type issue583Suite struct {
	daemonTestSuite
}

// issue583Monitor is the device monitor that the validation of unix devices asks for its prefix.
type issue583Monitor struct {
	fsmonitor.FSMonitor
}

// PrefixPath returns the monitored path.
func (issue583Monitor) PrefixPath() string { return "/dev" }

// TestInstanceUpdateNICIssue583 runs the tests of requested updates that replace several NICs.
func TestInstanceUpdateNICIssue583(t *testing.T) {
	suite.Run(t, &issue583Suite{})
}

// issue583NIC returns a NIC on a managed network with the given extra config.
func issue583NIC(network string, config ...string) deviceConfig.Device {
	dev := deviceConfig.Device{"type": "nic", "network": network}
	for i := 0; i < len(config); i += 2 {
		dev[config[i]] = config[i+1]
	}

	return dev
}

// issue583Physical returns a NIC on an unmanaged parent, which a stopped instance does not need to exist.
func issue583Physical() deviceConfig.Device {
	return deviceConfig.Device{"type": "nic", "nictype": "physical", "parent": "ens583"}
}

// createNetworks creates the bridges br0 and br1 (with DNS) and brn (without DNS), and the physical network vlan2103.
func (s *issue583Suite) createNetworks() {
	for _, network := range []struct {
		name    string
		netType db.NetworkType
		config  map[string]string
	}{
		{"br0", db.NetworkTypeBridge, map[string]string{"ipv4.address": "10.83.0.1/24", "ipv6.address": "none"}},
		{"br1", db.NetworkTypeBridge, map[string]string{"ipv4.address": "10.83.1.1/24", "ipv6.address": "none"}},
		{"brn", db.NetworkTypeBridge, map[string]string{"ipv4.address": "10.83.2.1/24", "ipv6.address": "fd42:583::1/64", "ipv6.dhcp.stateful": "true", "dns.mode": "none"}},
		{"vlan2103", db.NetworkTypePhysical, map[string]string{"parent": "ens583"}},
	} {
		err := s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
			id, err := tx.CreateNetwork(ctx, api.ProjectDefaultName, network.name, "", network.netType, network.config)
			if err != nil {
				return err
			}

			return tx.NetworkNodeCreated(id)
		})
		s.Require().NoError(err)
		s.Require().NoError(os.MkdirAll(filepath.Join(s.tmpdir, "networks", network.name, "dnsmasq.hosts"), 0o700))
	}
}

// create creates a stopped instance with the given NICs and profiles and its volume record.
func (s *issue583Suite) create(projectName string, name string, instType instancetype.Type, devices deviceConfig.Devices, profiles ...api.Profile) instance.Instance {
	st := s.d.State()
	st.InstanceTypes = map[instancetype.Type]error{instancetype.Container: nil, instancetype.VM: nil}

	volType, contentType := db.StoragePoolVolumeTypeContainer, db.StoragePoolVolumeContentTypeFS
	if instType == instancetype.VM {
		volType, contentType = db.StoragePoolVolumeTypeVM, db.StoragePoolVolumeContentTypeBlock
	}

	err := st.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		poolID, err := tx.GetStoragePoolID(ctx, daemonTestSuiteDefaultStoragePool)
		if err != nil {
			return err
		}

		_, err = tx.CreateStoragePoolVolume(ctx, projectName, name, "", volType, poolID, nil, contentType, time.Now().UTC())

		return err
	})
	s.Require().NoError(err)

	devices = devices.Clone()
	devices["root"] = deviceConfig.Device{"type": "disk", "path": "/", "pool": daemonTestSuiteDefaultStoragePool}
	_, op, _, err := instance.CreateInternal(st, db.InstanceArgs{Type: instType, Project: projectName, Name: name, Devices: devices, Profiles: profiles}, nil, true, true, false)
	s.Require().NoError(err)
	op.Done(nil)

	return s.load(projectName, name)
}

// createProfile creates a profile with one device.
func (s *issue583Suite) createProfile(devName string, dev deviceConfig.Device) []api.Profile {
	var profiles []api.Profile
	err := s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		id, err := dbCluster.CreateProfile(ctx, tx.Tx(), dbCluster.Profile{Project: api.ProjectDefaultName, Name: "issue583"})
		if err != nil {
			return err
		}

		devices, err := dbCluster.APIToDevices(map[string]map[string]string{devName: dev})
		if err != nil {
			return err
		}

		err = dbCluster.CreateProfileDevices(ctx, tx.Tx(), id, devices)
		if err != nil {
			return err
		}

		profiles, err = tx.GetProfiles(ctx, api.ProjectDefaultName, []string{"issue583"})

		return err
	})
	s.Require().NoError(err)

	return profiles
}

// load reloads an instance from the database.
func (s *issue583Suite) load(projectName string, name string) instance.Instance {
	inst, err := instance.LoadByProjectAndName(s.d.State(), projectName, name)
	s.Require().NoError(err)

	return inst
}

// update replaces the local devices of an instance, its root disk aside, and its profiles when given.
func (s *issue583Suite) update(inst instance.Instance, devices deviceConfig.Devices, userRequested bool, profiles ...api.Profile) error {
	devices = devices.Clone()
	devices["root"] = inst.LocalDevices()["root"]
	if profiles == nil {
		profiles = inst.Profiles()
	}

	return inst.Update(db.InstanceArgs{
		Type:         inst.Type(),
		Architecture: inst.Architecture(),
		Profiles:     profiles,
		Config:       maps.Clone(inst.LocalConfig()),
		Devices:      devices,
		Name:         inst.Name(),
		Project:      inst.Project().Name,
	}, userRequested)
}

// hosts returns the dnsmasq entries of an instance by network and device, such as "br0/eth0".
func (s *issue583Suite) hosts(name string) map[string]string {
	files, err := filepath.Glob(filepath.Join(s.tmpdir, "networks", "*", "dnsmasq.hosts", name+".*"))
	s.Require().NoError(err)

	entries := map[string]string{}
	for _, file := range files {
		content, err := os.ReadFile(file)
		s.Require().NoError(err)

		network := filepath.Base(filepath.Dir(filepath.Dir(file)))
		entries[network+"/"+strings.TrimPrefix(filepath.Base(file), name+".")] = strings.TrimSpace(string(content))
	}

	return entries
}

// TestAccepted checks edits whose resulting NICs do not conflict, although a new NIC conflicts with a replaced one.
func (s *issue583Suite) TestAccepted() {
	s.createNetworks()

	rows := []struct {
		name     string
		instType instancetype.Type
		old      deviceConfig.Devices
		edit     deviceConfig.Devices
		oldHosts int
		hosts    map[string]string // Without the generated MAC address.
		keepMAC  []string
	}{
		{
			name:     "reported-edit-vm",
			instType: instancetype.VM,
			old:      deviceConfig.Devices{"eth0": issue583NIC("br0")},
			edit:     deviceConfig.Devices{"eth0": issue583NIC("vlan2103"), "eth1": issue583NIC("br0")},
			oldHosts: 1,
			hosts:    map[string]string{"br0/eth1": "NAME"},
		},
		{
			name:     "reported-edit-container",
			instType: instancetype.Container,
			old:      deviceConfig.Devices{"eth0": issue583NIC("br0")},
			edit:     deviceConfig.Devices{"eth0": issue583NIC("vlan2103"), "eth1": issue583NIC("br0")},
			oldHosts: 1,
			hosts:    map[string]string{"br0/eth1": "NAME"},
		},
		{
			name:     "swap-networks",
			instType: instancetype.VM,
			old:      deviceConfig.Devices{"eth0": issue583NIC("br0"), "eth1": issue583NIC("br1")},
			edit:     deviceConfig.Devices{"eth0": issue583NIC("br1"), "eth1": issue583NIC("br0")},
			oldHosts: 2,
			hosts:    map[string]string{"br1/eth0": "NAME", "br0/eth1": "NAME"},
			keepMAC:  []string{"eth0", "eth1"},
		},
		{
			name:     "move-mac",
			instType: instancetype.VM,
			old:      deviceConfig.Devices{"eth0": issue583NIC("brn", "hwaddr", issue583MAC, "ipv4.address", "10.83.2.5")},
			edit:     deviceConfig.Devices{"eth0": issue583NIC("br1"), "eth1": issue583NIC("brn", "hwaddr", issue583MAC, "ipv4.address", "10.83.2.6")},
			oldHosts: 1,
			hosts:    map[string]string{"br1/eth0": "NAME", "brn/eth1": "10.83.2.6"},
		},
		{
			name:     "move-addresses",
			instType: instancetype.VM,
			old:      deviceConfig.Devices{"eth0": issue583NIC("brn", "ipv4.address", "10.83.2.9", "ipv6.address", "fd42:583::9")},
			edit:     deviceConfig.Devices{"eth0": issue583NIC("br1"), "eth1": issue583NIC("brn", "ipv4.address", "10.83.2.9", "ipv6.address", "fd42:583::9")},
			oldHosts: 1,
			hosts:    map[string]string{"br1/eth0": "NAME", "brn/eth1": "10.83.2.9,[fd42:583::9]"},
			keepMAC:  []string{"eth0"},
		},
		{
			// The NIC that gives its address away must not keep its DHCP reservation.
			name:     "move-address-in-place",
			instType: instancetype.VM,
			old:      deviceConfig.Devices{"eth0": issue583NIC("brn", "ipv4.address", "10.83.2.7"), "eth1": issue583NIC("brn")},
			edit:     deviceConfig.Devices{"eth0": issue583NIC("brn"), "eth1": issue583NIC("brn", "ipv4.address", "10.83.2.7")},
			oldHosts: 1,
			hosts:    map[string]string{"brn/eth1": "10.83.2.7"},
			keepMAC:  []string{"eth0", "eth1"},
		},
		{
			name:     "two-vlans",
			instType: instancetype.VM,
			old:      deviceConfig.Devices{},
			edit:     deviceConfig.Devices{"eth0": issue583NIC("br0", "vlan", "10"), "eth1": issue583NIC("br0", "vlan", "20")},
			hosts:    map[string]string{"br0/eth0": "NAME", "br0/eth1": "NAME"},
		},
	}

	for _, row := range rows {
		s.Run(row.name, func() {
			inst := s.create(api.ProjectDefaultName, row.name, row.instType, row.old)
			before := maps.Clone(inst.LocalConfig())
			s.Require().Len(s.hosts(row.name), row.oldHosts)
			s.Require().NoError(s.update(inst, row.edit, true))

			inst = s.load(api.ProjectDefaultName, row.name)
			config := inst.LocalConfig()
			devices := inst.LocalDevices().Clone()
			delete(devices, "root")
			s.Equal(row.edit, devices)

			hosts := map[string]string{}
			for key, entry := range row.hosts {
				_, devName, _ := strings.Cut(key, "/")
				mac := devices[devName]["hwaddr"]
				if mac == "" {
					mac = config["volatile."+devName+".hwaddr"]
				}

				hosts[key] = mac + "," + strings.ReplaceAll(entry, "NAME", row.name)
			}

			s.Equal(hosts, s.hosts(row.name))
			for _, devName := range row.keepMAC {
				s.NotEmpty(config["volatile."+devName+".hwaddr"])
				s.Equal(before["volatile."+devName+".hwaddr"], config["volatile."+devName+".hwaddr"], "%s must keep its MAC address", devName)
			}
		})
	}
}

// TestRename checks that a container NIC that replaces another gets its network and its interface name.
func (s *issue583Suite) TestRename() {
	s.createNetworks()
	inst := s.create(api.ProjectDefaultName, "c1", instancetype.Container, deviceConfig.Devices{"nic0": issue583NIC("br0")})
	s.Require().Equal("eth0", inst.LocalConfig()["volatile.nic0.name"])

	s.Require().NoError(s.update(inst, deviceConfig.Devices{"nic1": issue583NIC("br0")}, true))

	config := s.load(api.ProjectDefaultName, "c1").LocalConfig()
	s.Equal("eth0", config["volatile.nic1.name"])
	s.NotContains(config, "volatile.nic0.name")
	s.Equal(map[string]string{"br0/nic1": config["volatile.nic1.hwaddr"] + ",c1"}, s.hosts("c1"))
}

// TestTypeChangeIgnoresOldMAC checks that a NIC that changes its type is not refused for the generated MAC it loses.
func (s *issue583Suite) TestTypeChangeIgnoresOldMAC() {
	s.createNetworks()
	p2p := deviceConfig.Device{"type": "nic", "nictype": "p2p"}
	inst := s.create(api.ProjectDefaultName, "c1", instancetype.Container, deviceConfig.Devices{"eth0": p2p})
	oldMAC := inst.LocalConfig()["volatile.eth0.hwaddr"]
	s.Require().NotEmpty(oldMAC)
	s.create(api.ProjectDefaultName, "c2", instancetype.Container, deviceConfig.Devices{"eth0": issue583NIC("br0", "hwaddr", oldMAC)})

	s.Require().NoError(s.update(inst, deviceConfig.Devices{"eth0": issue583NIC("br0")}, true))
	s.NotEqual(oldMAC, s.load(api.ProjectDefaultName, "c1").LocalConfig()["volatile.eth0.hwaddr"])

	// A NIC that keeps its type keeps its MAC address, so there the conflict is real.
	inst = s.create(api.ProjectDefaultName, "c3", instancetype.Container, deviceConfig.Devices{"eth0": issue583NIC("br1")})
	config, hosts := maps.Clone(inst.LocalConfig()), s.hosts("c3")
	s.create(api.ProjectDefaultName, "c4", instancetype.Container, deviceConfig.Devices{"eth0": issue583NIC("br0", "hwaddr", config["volatile.eth0.hwaddr"])})

	s.EqualError(s.update(inst, deviceConfig.Devices{"eth0": issue583NIC("br0")}, true), `Failed add validation for device "eth0": MAC address "`+config["volatile.eth0.hwaddr"]+`" already defined on another NIC`)
	s.Equal(config, s.load(api.ProjectDefaultName, "c3").LocalConfig())
	s.Equal(hosts, s.hosts("c3"))
}

// TestRefused checks that an edit refused in validation leaves the instance as it was.
func (s *issue583Suite) TestRefused() {
	s.createNetworks()
	s.create(api.ProjectDefaultName, "other", instancetype.Container, deviceConfig.Devices{"eth0": issue583NIC("br1", "ipv4.address", "10.83.1.9"), "eth1": issue583NIC("brn", "ipv4.address", "10.83.2.9")})

	missing := filepath.Join(s.tmpdir, "missing")
	rows := []struct {
		name string
		old  deviceConfig.Devices
		edit deviceConfig.Devices
		err  string
	}{
		{
			name: "address-of-other-instance",
			old:  deviceConfig.Devices{"eth0": issue583NIC("br0")},
			edit: deviceConfig.Devices{"eth0": issue583NIC("br1", "ipv4.address", "10.83.1.9")},
			err:  `Failed add validation for device "eth0": IP address "10.83.1.9" already defined on another NIC`,
		},
		{
			name: "invalid-disk",
			old:  deviceConfig.Devices{"eth0": issue583NIC("br0")},
			edit: deviceConfig.Devices{"data": {"type": "disk", "source": missing, "path": "/mnt"}},
			err:  `Failed add validation for device "data": Missing source path "` + missing + `" for disk "data"`,
		},
		{
			name: "invalid-second-update",
			old:  deviceConfig.Devices{"eth0": issue583NIC("brn", "ipv4.address", "10.83.2.5"), "eth1": issue583NIC("brn")},
			edit: deviceConfig.Devices{"eth0": issue583NIC("brn", "ipv4.address", "10.83.2.6"), "eth1": issue583NIC("brn", "ipv4.address", "10.83.2.9")},
			err:  `Failed update validation for device "eth1": IP address "10.83.2.9" already defined on another NIC`,
		},
		{
			name: "two-new-nics-same-network",
			old:  deviceConfig.Devices{},
			edit: deviceConfig.Devices{"eth0": issue583NIC("br0"), "eth1": issue583NIC("br0")},
			err:  `Failed add validation for device "eth0": Instance DNS name "two-new-nics-same-network" conflict between "eth0" and "eth1" because both are connected to same network`,
		},
		{
			name: "two-new-nics-same-mac",
			old:  deviceConfig.Devices{},
			edit: deviceConfig.Devices{"eth0": issue583NIC("brn", "hwaddr", issue583MAC), "eth1": issue583NIC("brn", "hwaddr", issue583MAC)},
			err:  `Failed add validation for device "eth0": MAC address "` + issue583MAC + `" already defined on another NIC`,
		},
		{
			name: "new-nic-next-to-existing",
			old:  deviceConfig.Devices{"eth0": issue583NIC("br0")},
			edit: deviceConfig.Devices{"eth0": issue583NIC("br0"), "eth1": issue583NIC("br0")},
			err:  `Failed add validation for device "eth1": Instance DNS name "new-nic-next-to-existing" conflict between "eth1" and "eth0" because both are connected to same network`,
		},
	}

	for _, row := range rows {
		s.Run(row.name, func() {
			inst := s.create(api.ProjectDefaultName, row.name, instancetype.Container, row.old)
			config, devices, hosts := maps.Clone(inst.LocalConfig()), inst.LocalDevices().Clone(), s.hosts(row.name)

			s.EqualError(s.update(inst, row.edit, true), row.err)

			inst = s.load(api.ProjectDefaultName, row.name)
			s.Equal(config, inst.LocalConfig())
			s.Equal(devices, inst.LocalDevices())
			s.Equal(hosts, s.hosts(row.name))
		})
	}
}

// TestRefusedForSuppliedMAC checks that a MAC address given to a new NIC in its volatile key is checked before the removal.
func (s *issue583Suite) TestRefusedForSuppliedMAC() {
	s.createNetworks()
	s.create(api.ProjectDefaultName, "c2", instancetype.Container, deviceConfig.Devices{"eth0": issue583NIC("br1", "hwaddr", issue583MAC)})
	inst := s.create(api.ProjectDefaultName, "c1", instancetype.Container, deviceConfig.Devices{"eth0": issue583NIC("br0")})
	config, hosts := maps.Clone(inst.LocalConfig()), s.hosts("c1")

	inst.LocalConfig()["volatile.nic1.hwaddr"] = issue583MAC
	s.EqualError(s.update(inst, deviceConfig.Devices{"nic1": issue583NIC("br1")}, true), `Failed add validation for device "nic1": MAC address "`+issue583MAC+`" already defined on another NIC`)
	s.Equal(config, s.load(api.ProjectDefaultName, "c1").LocalConfig())
	s.Equal(hosts, s.hosts("c1"))
}

// TestLateRefusalKeepsMAC checks that a refusal after the removal does not delete the MAC address of the replaced NIC.
func (s *issue583Suite) TestLateRefusalKeepsMAC() {
	s.createNetworks()
	inst := s.create(api.ProjectDefaultName, "c1", instancetype.Container, deviceConfig.Devices{"eth0": issue583NIC("br1")})
	mac := inst.LocalConfig()["volatile.eth0.hwaddr"]
	s.Require().NotEmpty(mac)
	s.create(api.ProjectDefaultName, "c2", instancetype.Container, deviceConfig.Devices{"eth0": issue583NIC("br0", "hwaddr", mac)})

	// A request without the key hides the conflict until the MAC address is read from the database.
	delete(inst.LocalConfig(), "volatile.eth0.hwaddr")
	s.ErrorContains(s.update(inst, deviceConfig.Devices{"eth0": issue583NIC("br0")}, true), `MAC address "`+mac+`" already defined on another NIC`)
	s.Equal(mac, s.load(api.ProjectDefaultName, "c1").LocalConfig()["volatile.eth0.hwaddr"])
}

// TestRefusedNextToProfileNIC checks that a new NIC is compared with the NICs that come from a profile.
func (s *issue583Suite) TestRefusedNextToProfileNIC() {
	s.createNetworks()
	profiles := s.createProfile("eth0", issue583NIC("br0"))
	inst := s.create(api.ProjectDefaultName, "c1", instancetype.Container, deviceConfig.Devices{}, profiles...)
	s.ErrorContains(s.update(inst, deviceConfig.Devices{"eth1": issue583NIC("br0")}, true), `conflict between "eth1" and "eth0"`)
}

// TestRunningVM checks that a running VM refuses a device it cannot hot-plug before it removes another, and skips a device that VMs do not support.
func (s *issue583Suite) TestRunningVM() {
	s.createNetworks()
	profiles := s.createProfile("char0", deviceConfig.Device{"type": "unix-char", "source": "/dev/null"})
	s.d.devmonitor = issue583Monitor{}
	inst := s.create(api.ProjectDefaultName, "v1", instancetype.VM, deviceConfig.Devices{"eth0": issue583NIC("br0")})

	// A fake QEMU monitor makes the VM report running.
	monitorPath := filepath.Join(inst.RunPath(), "qemu.monitor")
	s.Require().NoError(os.MkdirAll(inst.RunPath(), 0o700))
	listener, err := net.Listen("unix", monitorPath)
	s.Require().NoError(err)
	defer func() { _ = listener.Close() }()

	go serveRunningQMP(listener)
	defer func() {
		monitor, err := qmp.Connect(monitorPath, "", nil, "", nil)
		if err == nil {
			monitor.Disconnect()
		}
	}()

	inst = s.load(api.ProjectDefaultName, "v1")
	s.Require().True(inst.IsRunning())

	hosts := s.hosts("v1")
	err = s.update(inst, deviceConfig.Devices{"tpm": {"type": "tpm"}}, true)
	s.EqualError(err, `Failed to add device "tpm": Device cannot be added when instance is running`)
	s.Equal(hosts, s.hosts("v1"))
	s.Contains(s.load(api.ProjectDefaultName, "v1").LocalDevices(), "eth0")

	s.NoError(s.update(s.load(api.ProjectDefaultName, "v1"), deviceConfig.Devices{"eth0": issue583NIC("br0")}, true, profiles...))
}

// TestNotUserRequested checks that an update nobody requested is stored, with the valid NICs added and the others skipped.
func (s *issue583Suite) TestNotUserRequested() {
	s.createNetworks()
	s.create(api.ProjectDefaultName, "other", instancetype.Container, deviceConfig.Devices{"eth0": issue583NIC("br1", "ipv4.address", "10.83.1.9")})
	inst := s.create(api.ProjectDefaultName, "c1", instancetype.Container, deviceConfig.Devices{"eth0": issue583NIC("br0")})

	edit := deviceConfig.Devices{"eth0": issue583Physical(), "eth1": issue583NIC("br0"), "eth2": issue583NIC("br1", "ipv4.address", "10.83.1.9")}
	s.Require().NoError(s.update(inst, edit, false))

	inst = s.load(api.ProjectDefaultName, "c1")
	s.Equal(map[string]string{"br0/eth1": inst.LocalConfig()["volatile.eth1.hwaddr"] + ",c1"}, s.hosts("c1"))
	s.Contains(inst.LocalDevices(), "eth2")
}

// TestOtherNetworkProject checks that NICs on a default project bridge do not conflict in a project with its own networks.
func (s *issue583Suite) TestOtherNetworkProject() {
	s.createNetworks()
	err := s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		id, err := dbCluster.CreateProject(ctx, tx.Tx(), dbCluster.Project{Name: "p1"})
		if err != nil {
			return err
		}

		return dbCluster.CreateProjectConfig(ctx, tx.Tx(), id, map[string]string{"features.networks": "true"})
	})
	s.Require().NoError(err)

	nic := deviceConfig.Device{"type": "nic", "nictype": "bridged", "parent": "br0"}
	inst := s.create("p1", "c1", instancetype.Container, deviceConfig.Devices{"eth0": nic, "eth1": nic.Clone()})
	for _, entry := range inst.ExpandedDevices().Sorted() {
		_, err := device.New(inst, s.d.State(), entry.Name, entry.Config.Clone(), false, func() map[string]string { return nil }, nil)
		s.NoError(err, "%s must pass the validation of a start", entry.Name)
	}
}

// TestReplacedDevices checks that validation with the old device in place refuses no replacement, whatever the device type.
func (s *issue583Suite) TestReplacedDevices() {
	s.d.devmonitor = issue583Monitor{}
	source := s.T().TempDir()
	err := s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		poolID, err := tx.GetStoragePoolID(ctx, daemonTestSuiteDefaultStoragePool)
		if err != nil {
			return err
		}

		for name, contentType := range map[string]int{"vol": db.StoragePoolVolumeContentTypeFS, "dependent": db.StoragePoolVolumeContentTypeFS, "block": db.StoragePoolVolumeContentTypeBlock} {
			_, err = tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, name, "", db.StoragePoolVolumeTypeCustom, poolID, map[string]string{}, contentType, time.Now().UTC())
			if err != nil {
				return err
			}
		}

		return nil
	})
	s.Require().NoError(err)

	container, vm := instancetype.Container, instancetype.VM
	rows := []struct {
		name     string
		instType instancetype.Type
		dev      deviceConfig.Device
		key      string // Changed to recreate the device under the same name.
		value    string
	}{
		{"disk-host-path", container, deviceConfig.Device{"type": "disk", "source": source, "path": "/mnt"}, "readonly", "true"},
		{"disk-volume", container, deviceConfig.Device{"type": "disk", "pool": daemonTestSuiteDefaultStoragePool, "source": "vol", "path": "/mnt"}, "readonly", "true"},
		{"disk-dependent-volume", container, deviceConfig.Device{"type": "disk", "pool": daemonTestSuiteDefaultStoragePool, "source": "dependent", "path": "/mnt", "dependent": "true"}, "readonly", "true"},
		{"disk-block-volume", vm, deviceConfig.Device{"type": "disk", "pool": daemonTestSuiteDefaultStoragePool, "source": "block"}, "io.cache", "none"},
		{"proxy", container, deviceConfig.Device{"type": "proxy", "listen": "tcp:127.0.0.1:5830", "connect": "tcp:127.0.0.1:80"}, "connect", "tcp:127.0.0.1:81"},
		{"tpm", container, deviceConfig.Device{"type": "tpm", "path": "/dev/tpm0", "pathrm": "/dev/tpmrm0"}, "path", "/dev/tpm1"},
		{"unix-char", container, deviceConfig.Device{"type": "unix-char", "source": "/dev/null", "path": "/dev/issue583"}, "mode", "0600"},
		{"unix-block", container, deviceConfig.Device{"type": "unix-block", "source": "/dev/issue583", "path": "/dev/issue583"}, "mode", "0600"},
		{"unix-hotplug", container, deviceConfig.Device{"type": "unix-hotplug", "vendorid": "0583"}, "productid", "0001"},
		{"usb", vm, deviceConfig.Device{"type": "usb", "vendorid": "0583"}, "productid", "0001"},
		{"gpu", vm, deviceConfig.Device{"type": "gpu", "pci": "0000:05:83.0"}, "pci", "0000:05:84.0"},
		{"pci", vm, deviceConfig.Device{"type": "pci", "address": "0000:05:83.0"}, "firmware", "false"},
		{"nic-physical", container, issue583Physical(), "mtu", "1400"},
		{"nic-macvlan", container, deviceConfig.Device{"type": "nic", "nictype": "macvlan", "parent": "ens583", "hwaddr": issue583MAC}, "mtu", "1400"},
		{"nic-sriov", vm, deviceConfig.Device{"type": "nic", "nictype": "sriov", "parent": "ens583", "hwaddr": issue583MAC}, "vlan", "5"},
		{"nic-routed", container, deviceConfig.Device{"type": "nic", "nictype": "routed", "parent": "ens583", "ipv4.address": "10.83.9.9"}, "mtu", "1400"},
		{"infiniband", container, deviceConfig.Device{"type": "infiniband", "nictype": "physical", "parent": "ib583"}, "mtu", "1400"},
	}

	for _, row := range rows {
		s.Run(row.name, func() {
			if row.name == "usb" && runtime.GOARCH == "s390x" {
				s.T().Skip("USB devices are not supported on s390x")
			}

			inst := s.create(api.ProjectDefaultName, row.name, row.instType, deviceConfig.Devices{})
			s.Require().NoError(s.update(inst, deviceConfig.Devices{"a": row.dev}, true))
			s.NoError(s.update(s.load(api.ProjectDefaultName, row.name), deviceConfig.Devices{"b": row.dev}, true), "under another name")

			changed := row.dev.Clone()
			changed[row.key] = row.value
			s.NoError(s.update(s.load(api.ProjectDefaultName, row.name), deviceConfig.Devices{"b": changed}, true), "under the same name")
			s.Equal(changed, s.load(api.ProjectDefaultName, row.name).LocalDevices()["b"])
		})
	}
}
