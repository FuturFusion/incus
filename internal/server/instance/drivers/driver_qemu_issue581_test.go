package drivers

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/internal/server/device"
	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/drivers/cfg"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/state"
	storagePools "github.com/lxc/incus/v7/internal/server/storage"
	"github.com/lxc/incus/v7/internal/server/sys"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/logger"
	"github.com/lxc/incus/v7/shared/osarch"
)

// issue581Device is a device with the address QEMU holds it at.
type issue581Device struct {
	driver  string
	bus     string
	addr    string
	scsiID  int
	usbPort int
}

// issue581QEMU answers QMP and gives out device addresses the way QEMU does.
type issue581QEMU struct {
	mu         sync.Mutex
	rootPorts  int
	enumerated bool // The guest's firmware has set up the root ports.
	devices    map[string]issue581Device
	adds       []map[string]any // Arguments of each device_add.
	commands   []string

	// memory answers the commands about the VM's memory when set.
	memory func(command string, args map[string]any) (result any, handled bool, err error)
}

// load takes over the devices of a QEMU configuration file.
func (m *issue581QEMU) load(conf []cfg.Section) {
	m.mu.Lock()
	defer m.mu.Unlock()

	for _, section := range conf {
		name, ok := strings.CutPrefix(section.Name, `device "`)
		if !ok {
			continue
		}

		if strings.HasPrefix(name, busDevicePortPrefix) {
			m.rootPorts++
			continue
		}

		m.devices[strings.TrimSuffix(name, `"`)] = issue581Device{driver: section.Entries["driver"], bus: section.Entries["bus"], addr: section.Entries["addr"]}
	}
}

// issue581Arg returns a string argument of a QMP command.
func issue581Arg(args map[string]any, key string) string {
	value, ok := args[key].(string)
	if !ok {
		return ""
	}

	return value
}

// add plugs a device in, with the first free SCSI ID or USB port when none is given.
func (m *issue581QEMU) add(args map[string]any) error {
	id := issue581Arg(args, "id")
	dev := issue581Device{driver: issue581Arg(args, "driver"), bus: issue581Arg(args, "bus"), addr: issue581Arg(args, "addr"), scsiID: -1}

	free := func(first int, used func(other issue581Device) int) int {
		for address := first; ; address++ {
			taken := slices.ContainsFunc(m.sorted(), func(other string) bool {
				return m.devices[other].bus == dev.bus && used(m.devices[other]) == address
			})
			if !taken {
				return address
			}
		}
	}

	switch dev.bus {
	case "qemu_scsi.0":
		dev.scsiID = free(0, func(other issue581Device) int { return other.scsiID })
		scsiID, ok := args["scsi-id"].(float64)
		if ok {
			dev.scsiID = int(scsiID)
		}

	case "qemu_usb.0":
		dev.usbPort = free(1, func(other issue581Device) int { return other.usbPort })
		port, ok := args["port"].(string)
		if ok {
			dev.usbPort, _ = strconv.Atoi(port)
		}

	default:
		index, err := strconv.Atoi(strings.TrimPrefix(dev.bus, busDevicePortPrefix))
		if strings.HasPrefix(dev.bus, busDevicePortPrefix) && (err != nil || index >= m.rootPorts) {
			return fmt.Errorf("Bus %q not found", dev.bus)
		}
	}

	for other, taken := range m.devices {
		if other == id || (taken.bus == dev.bus && taken.addr == dev.addr && taken.scsiID == dev.scsiID && taken.usbPort == dev.usbPort) {
			return fmt.Errorf("Address of %q is in use by %q", id, other)
		}
	}

	m.devices[id] = dev
	m.adds = append(m.adds, args)

	return nil
}

func (m *issue581QEMU) sorted() []string {
	ids := make([]string, 0, len(m.devices))
	for id := range m.devices {
		ids = append(ids, id)
	}

	slices.Sort(ids)

	return ids
}

// reply returns the answer to a QMP command.
func (m *issue581QEMU) reply(command string, args map[string]any) (any, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.commands = append(m.commands, command)

	if m.memory != nil {
		result, handled, err := m.memory(command, args)
		if handled {
			return result, err
		}
	}

	switch command {
	case "query-status":
		return map[string]any{"status": "running", "running": true}, nil
	case "ringbuf-read":
		return "", nil
	case "add-fd":
		return map[string]int{"fdset-id": 1, "fd": 7}, nil
	case "query-named-block-nodes", "query-iothreads", "query-fdsets":
		return []any{}, nil
	case "device_add":
		return map[string]any{}, m.add(args)
	case "device_del":
		delete(m.devices, issue581Arg(args, "id"))
		return map[string]any{}, nil
	case "query-pci":
		ports := []map[string]any{{"qdev_id": ""}}
		for index := range m.rootPorts {
			port := fmt.Sprintf("%s%d", busDevicePortPrefix, index)
			children := []map[string]any{}
			for _, id := range m.sorted() {
				if m.enumerated && m.devices[id].bus == port {
					children = append(children, map[string]any{"qdev_id": id})
				}
			}

			ports = append(ports, map[string]any{"qdev_id": port, "pci_bridge": map[string]any{"devices": children}})
		}

		return []map[string]any{{"bus": 0, "devices": ports}}, nil
	case "qom-list":
		entries := []map[string]string{{"name": "type", "type": "string"}}
		for _, id := range m.sorted() {
			entries = append(entries, map[string]string{"name": id, "type": "child<" + m.devices[id].driver + ">"})
		}

		for index := range m.rootPorts {
			entries = append(entries, map[string]string{"name": fmt.Sprintf("%s%d", busDevicePortPrefix, index), "type": "child<pcie-root-port>"})
		}

		return entries, nil
	case "qom-get":
		dev, ok := m.devices[filepath.Base(issue581Arg(args, "path"))]
		property := issue581Arg(args, "property")
		if ok && property == "parent_bus" {
			return "/machine/peripheral/" + strings.TrimSuffix(dev.bus, ".0") + "/" + dev.bus, nil
		} else if ok && property == "scsi-id" && dev.scsiID >= 0 {
			return dev.scsiID, nil
		} else if ok && property == "addr" && dev.addr != "" {
			return strconv.Atoi(strings.TrimPrefix(dev.addr, "00."))
		}

		return nil, fmt.Errorf("Property %q not found", property)
	case "x-query-usb":
		text := "  Device 0.0, Port 1, Speed 480 Mb/s, Product QEMU USB Redirection\n"
		for _, id := range m.sorted() {
			if m.devices[id].bus == "qemu_usb.0" {
				text += fmt.Sprintf("  Device 0.1, Port %d, Speed 5000 Mb/s, Product QEMU USB MSD, ID: %s\n", m.devices[id].usbPort, id)
			}
		}

		return map[string]string{"human-readable-text": text}, nil
	}

	return map[string]any{}, nil
}

// serve answers the connection of the instance's monitor.
func (m *issue581QEMU) serve(conn net.Conn) {
	defer func() { _ = conn.Close() }()

	encoder := json.NewEncoder(conn)
	decoder := json.NewDecoder(conn)
	err := encoder.Encode(map[string]any{"QMP": map[string]any{"version": map[string]any{}, "capabilities": []string{"oob"}}})
	for err == nil {
		var request struct {
			Execute   string         `json:"execute"`
			Arguments map[string]any `json:"arguments"`
			ID        any            `json:"id"`
		}

		err = decoder.Decode(&request)
		if err != nil {
			return
		}

		response := map[string]any{"id": request.ID}
		result, commandErr := m.reply(request.Execute, request.Arguments)
		if commandErr != nil {
			response["error"] = map[string]string{"class": "GenericError", "desc": commandErr.Error()}
		} else {
			response["return"] = result
		}

		err = encoder.Encode(response)
	}
}

// issue581FreePorts returns the number of root ports without a device.
func issue581FreePorts(m *issue581QEMU) int {
	used := map[string]bool{}
	for _, dev := range m.devices {
		used[dev.bus] = true
	}

	free := 0
	for index := range m.rootPorts {
		if !used[fmt.Sprintf("%s%d", busDevicePortPrefix, index)] {
			free++
		}
	}

	return free
}

// newIssue581VM returns a VM connected to a QEMU model without devices.
func newIssue581VM(t *testing.T, name string, config map[string]string) (*qemu, *issue581QEMU) {
	t.Helper()

	d := &qemu{common: common{
		name:            name,
		project:         api.Project{Name: api.ProjectDefaultName},
		logger:          logger.AddContext(logger.Ctx{}),
		architecture:    osarch.ARCH_64BIT_INTEL_X86,
		dbType:          instancetype.VM,
		localConfig:     map[string]string{"volatile.vsock_id": "42", "volatile.uuid.generation": "2c2f8b3e-6f0e-4e43-9d55-3b8a0a1c3d11"},
		expandedConfig:  map[string]string{"migration.stateful": "true", "raw.qemu": "-bios none"},
		expandedDevices: deviceConfig.Devices{},
		state:           &state.State{OS: &sys.OS{}, DB: issue780TestDB(t)},

		// The records only have to reach the local config.
		volatileSetPersistDisable: true,
	}}
	for key, value := range config {
		d.expandedConfig[key] = value
	}

	require.NoError(t, os.MkdirAll(d.RunPath(), 0o700))
	require.NoError(t, os.MkdirAll(filepath.Join(d.Path(), "config"), 0o700))

	model := &issue581QEMU{devices: map[string]issue581Device{}}
	listener, err := net.Listen("unix", d.monitorPath())
	require.NoError(t, err)
	go func() {
		conn, err := listener.Accept()
		if err == nil {
			model.serve(conn)
		}
	}()

	monitor, err := d.qmpConnect()
	require.NoError(t, err)
	t.Cleanup(func() {
		// Disconnect on purpose, so no shutdown event gets handled.
		monitor.Disconnect()
		_ = listener.Close()
	})

	// The monitor's own ring buffer read must not race the disconnect.
	require.Eventually(t, func() bool {
		model.mu.Lock()
		defer model.mu.Unlock()
		return slices.Contains(model.commands, "ringbuf-read")
	}, 10*time.Second, time.Millisecond)
	_, err = monitor.Status()
	require.NoError(t, err)

	return d, model
}

// issue581RunConf returns what starting a device gives the driver.
func issue581RunConf(t *testing.T, name string, dev deviceConfig.Device) *deviceConfig.RunConfig {
	t.Helper()

	if dev["type"] == "nic" {
		nic := func(name string) []deviceConfig.RunConfigItem {
			return []deviceConfig.RunConfigItem{{Key: "devName", Value: name}, {Key: "link", Value: "issue581-none"}, {Key: "pciSlotName", Value: "0000:00:00.0"}}
		}

		runConf := &deviceConfig.RunConfig{NetworkInterface: nic(name)}
		if dev["acceleration"] != "" {
			runConf.FailoverNetworkInterface = nic(name + "/failover")
		}

		return runConf
	}

	image, err := os.OpenFile(filepath.Join(t.TempDir(), "disk.img"), os.O_CREATE|os.O_RDWR, 0o600)
	require.NoError(t, err)
	t.Cleanup(func() { _ = image.Close() })

	mount := deviceConfig.MountEntryItem{DevName: name, DevPath: fmt.Sprintf("%s:%d:%s", device.DiskFileDescriptorMountPrefix, image.Fd(), image.Name())}
	if dev["io.bus"] != "" {
		mount.Opts = []string{"bus=" + dev["io.bus"]}
	}

	// A root disk is file-backed here, any other path is a share.
	if dev["path"] != "" && dev["path"] != "/" {
		mount.FSType = "9p"
		mount.TargetPath = dev["path"]
	}

	// The agent disk is an ISO image, which QEMU gets as a CD.
	if dev["source"] == "agent:config" {
		mount.FSType = "iso9660"
	}

	return &deviceConfig.RunConfig{Mounts: []deviceConfig.MountEntryItem{mount}}
}

// issue581Boot generates the configuration of the VM and starts its QEMU model with it.
func issue581Boot(t *testing.T, d *qemu, model *issue581QEMU, bootState string, devices deviceConfig.Devices) error {
	t.Helper()

	d.localConfig["volatile.vm.boot_state"] = bootState
	bs, err := d.getBootState()
	require.NoError(t, err)

	devConfs := []*deviceConfig.RunConfig{}
	for _, entry := range devices.Sorted() {
		devConfs = append(devConfs, issue581RunConf(t, entry.Name, entry.Config))
	}

	fdFiles := []*os.File{}
	hooks, err := d.generateQemuConfig(bs, &storagePools.MountInfo{}, "pcie", 3, devConfs, &fdFiles)
	for _, file := range fdFiles {
		_ = file.Close()
	}

	if err != nil {
		return err
	}

	model.load(d.conf)

	monitor, err := d.qmpConnect()
	require.NoError(t, err)
	for _, hook := range hooks {
		err = hook(monitor)
		if err != nil {
			return err
		}
	}

	// A restarted daemon reads back what the running QEMU has, as the end of a start does.
	d.RegisterDevices()

	return nil
}

const issue581BootState = `{"version":1,"machine_type":"pc-q35-11.1","cpu_topology":{"sockets":1,"cores":1,"threads":1,"explicit":false},"memory_topology":{"base":1073741824,"max":1073741824,"extra":null}}`

func newIssue581Env(t *testing.T) {
	t.Helper()

	// A short runtime directory keeps the monitor socket path within its limit.
	dir, err := os.MkdirTemp("", "i581")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	t.Setenv("INCUS_DIR", dir)

	bin := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(bin, "qemu-img"), []byte("#!/bin/sh\necho '{\"format\":\"raw\"}'\n"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(bin, "qemu-system-x86_64"), []byte("#!/bin/sh\nexit 1\n"), 0o755))
	t.Setenv("PATH", bin+":"+os.Getenv("PATH"))
}

// TestIssue581SavedStateKeepsAddresses checks that a QEMU continuing a saved guest state has its devices at the addresses of the running one.
func TestIssue581SavedStateKeepsAddresses(t *testing.T) {
	nic := deviceConfig.Device{"type": "nic"}
	disk := func(bus string) deviceConfig.Device { return deviceConfig.Device{"type": "disk", "io.bus": bus} }
	share := deviceConfig.Device{"type": "disk", "io.bus": "9p", "path": "/mnt"}

	for _, tc := range []struct {
		name   string
		config map[string]string
		boot   deviceConfig.Devices
		remove []string
		add    deviceConfig.Devices
	}{
		{name: "unchanged", boot: deviceConfig.Devices{"eth0": nic, "a": disk(""), "b": disk("nvme"), "c": disk("usb")}},
		{name: "nic-added-last", boot: deviceConfig.Devices{"eth0": nic}, add: deviceConfig.Devices{"extra": nic}},
		{name: "nic-added-first", boot: deviceConfig.Devices{"eth0": nic}, add: deviceConfig.Devices{"backup": nic}},
		{name: "nic-removed", boot: deviceConfig.Devices{"eth0": nic, "eth1": nic, "eth2": nic}, remove: []string{"eth1"}},
		{name: "last-nic-removed", boot: deviceConfig.Devices{"eth0": nic, "eth1": nic}, remove: []string{"eth1"}},
		{name: "failover", boot: deviceConfig.Devices{"eth0": nic}, add: deviceConfig.Devices{"a": {"type": "nic", "acceleration": "sriov"}}},
		{name: "low-csm-port", config: map[string]string{"security.csm": "true"}, boot: deviceConfig.Devices{"eth0": nic}, add: deviceConfig.Devices{"extra": nic}},
		{name: "virtio-scsi", boot: deviceConfig.Devices{"disk2": disk("")}, add: deviceConfig.Devices{"disk10": disk("")}},
		{name: "virtio-scsi-removed", boot: deviceConfig.Devices{"a": disk(""), "b": disk(""), "c": disk("")}, remove: []string{"a"}},
		{name: "virtio-blk", boot: deviceConfig.Devices{"disk2": disk("virtio-blk")}, add: deviceConfig.Devices{"disk10": disk("virtio-blk")}},
		{name: "nvme", boot: deviceConfig.Devices{"disk2": disk("nvme")}, add: deviceConfig.Devices{"disk10": disk("nvme")}},
		{name: "usb", boot: deviceConfig.Devices{"disk2": disk("usb")}, add: deviceConfig.Devices{"disk10": disk("usb")}},
		{name: "share-behind-removed-nic", boot: deviceConfig.Devices{"eth0": nic, "eth1": nic, "share": share, "share2": share}, remove: []string{"eth1"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			newIssue581Env(t)

			source, running := newIssue581VM(t, "a", tc.config)
			require.NoError(t, issue581Boot(t, source, running, issue581BootState, tc.boot))

			running.mu.Lock()
			running.enumerated = true
			running.mu.Unlock()

			monitor, err := source.qmpConnect()
			require.NoError(t, err)
			devices := tc.boot.Clone()
			for _, name := range tc.remove {
				require.NoError(t, monitor.RemoveDevice(qemuDeviceIDPrefix+name))
				delete(devices, name)
			}

			for name, dev := range tc.add {
				devices[name] = dev
				runConf := issue581RunConf(t, name, dev)
				if dev["type"] == "nic" {
					err = source.deviceAttachNIC(name, runConf)
				} else {
					err = source.deviceAttachBlockDevice(name, dev, runConf.Mounts[0])
				}

				require.NoError(t, err)
			}

			source.RegisterDevices()

			target, restored := newIssue581VM(t, "b", tc.config)
			target.stateful = true
			require.NoError(t, issue581Boot(t, target, restored, source.localConfig["volatile.vm.boot_state"], devices))

			require.Equal(t, running.rootPorts, restored.rootPorts, "Root ports")
			require.Equal(t, running.devices, restored.devices)
			require.Equal(t, source.localConfig["volatile.vm.boot_state"], target.localConfig["volatile.vm.boot_state"])
		})
	}
}

// TestIssue581DeviceAddedWithoutRunning checks that a VM without any device change while running keeps its addresses when one is added next to its saved state.
func TestIssue581DeviceAddedWithoutRunning(t *testing.T) {
	newIssue581Env(t)

	devices := deviceConfig.Devices{"eth0": {"type": "nic"}, "data": {"type": "disk"}, "v": {"type": "disk", "io.bus": "virtio-blk"}}
	source, running := newIssue581VM(t, "a", nil)
	require.NoError(t, issue581Boot(t, source, running, issue581BootState, devices))

	devices["a"] = deviceConfig.Device{"type": "nic"}
	devices["backup"] = deviceConfig.Device{"type": "disk"}
	target, restored := newIssue581VM(t, "b", nil)
	target.stateful = true
	require.NoError(t, issue581Boot(t, target, restored, source.localConfig["volatile.vm.boot_state"], devices))

	require.Equal(t, running.rootPorts, restored.rootPorts)
	for id, dev := range running.devices {
		require.Equal(t, dev, restored.devices[id], id)
	}
}

// TestIssue581FreshStart checks that only a VM with saved state gets recorded addresses.
func TestIssue581FreshStart(t *testing.T) {
	newIssue581Env(t)

	devices := deviceConfig.Devices{"eth0": {"type": "nic"}, "a": {"type": "disk"}, "b": {"type": "disk", "io.bus": "usb"}}
	fresh, freshModel := newIssue581VM(t, "a", nil)
	require.NoError(t, issue581Boot(t, fresh, freshModel, issue581BootState, devices))

	require.Equal(t, 8, issue581FreePorts(freshModel), "Spare root ports")
	for _, args := range freshModel.adds {
		require.NotContains(t, args, "scsi-id")
		require.NotContains(t, args, "port")
	}

	// A record left from an earlier run doesn't matter without a saved state.
	var record map[string]any
	require.NoError(t, json.Unmarshal([]byte(issue581BootState), &record))
	record["devices"] = map[string]any{"root_ports": 30, "pcie": map[string]int{"dev-incus_eth0": 20}, "scsi": map[string]int{"dev-incus_a": 9}, "usb": map[string]int{"dev-incus_b": 7}}
	encoded, err := json.Marshal(record)
	require.NoError(t, err)

	again, againModel := newIssue581VM(t, "b", nil)
	require.NoError(t, issue581Boot(t, again, againModel, string(encoded), devices))
	require.Equal(t, freshModel.rootPorts, againModel.rootPorts)
	require.Equal(t, freshModel.devices, againModel.devices)
}

// issue581Receive begins a live receive that ends at its first connection, for the start that would follow to be done by hand.
func issue581Receive(t *testing.T, d *qemu, refresh bool) {
	t.Helper()

	err := d.MigrateReceive(instance.MigrateReceiveArgs{
		AllowDependentVolumes: true,
		MigrateArgs: instance.MigrateArgs{
			Live:           true,
			FilesystemConn: func(context.Context) (io.ReadWriteCloser, error) { return nil, io.ErrUnexpectedEOF },
		},
		Refresh: refresh,
	})
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
}

// TestIssue581LiveRefresh checks that a guest received into an existing instance doesn't get the addresses of that instance's own last run.
func TestIssue581LiveRefresh(t *testing.T) {
	newIssue581Env(t)

	devices := deviceConfig.Devices{"a": {"type": "disk"}, "b": {"type": "disk"}}
	record := strings.TrimSuffix(issue581BootState, "}") + `,"devices":{"root_ports":20,"scsi":{"dev-incus_a":1,"dev-incus_b":0}}}`
	for refresh, want := range map[bool]int{false: 1, true: 0} {
		d, model := newIssue581VM(t, strconv.FormatBool(refresh), nil)

		issue581Receive(t, d, refresh)
		d.stateful = true
		require.NoError(t, issue581Boot(t, d, model, record, devices))
		require.Equal(t, want, model.devices[qemuDeviceIDPrefix+"a"].scsiID, "refresh %t", refresh)
		require.Equal(t, refresh, model.rootPorts != 20, "refresh %t", refresh)
	}
}

// TestIssue581DevicesMissingFromRecord checks that devices added to a VM with saved state get addresses no recorded device has.
func TestIssue581DevicesMissingFromRecord(t *testing.T) {
	newIssue581Env(t)

	// The number of root ports taken by the devices every VM has depends on the features of the local QEMU.
	empty, emptyModel := newIssue581VM(t, "a", nil)
	require.NoError(t, issue581Boot(t, empty, emptyModel, issue581BootState, nil))
	fixed := emptyModel.rootPorts - 8

	nic := deviceConfig.Device{"type": "nic"}
	record := strings.TrimSuffix(issue581BootState, "}") + fmt.Sprintf(`,"devices":{"root_ports":%d,"pcie":{"dev-incus_eth0":%d,"dev-incus_v":%d}`, fixed+3, fixed, fixed+2)
	devices := deviceConfig.Devices{
		"eth0": nic, "v": {"type": "disk", "io.bus": "virtio-blk"}, "s": {"type": "disk"}, "u": {"type": "disk", "io.bus": "usb"},
		"anic": nic, "ascsi": {"type": "disk"}, "bscsi": {"type": "disk"}, "ausb": {"type": "disk", "io.bus": "usb"},
	}

	for _, tc := range []struct {
		name   string
		record string
		scsi   map[string]int
		usb    map[string]int
	}{
		{name: "b", record: record + `,"scsi":{"dev-incus_s":1},"usb":{"dev-incus_u":1}}}`, scsi: map[string]int{"s": 1, "ascsi": 0, "bscsi": 2}, usb: map[string]int{"u": 1, "ausb": 5}},
		{name: "c", record: record + "}}", scsi: map[string]int{"ascsi": 0, "bscsi": 1, "s": 2}, usb: map[string]int{"ausb": 5, "u": 6}},
	} {
		d, model := newIssue581VM(t, tc.name, nil)
		d.stateful = true
		require.NoError(t, issue581Boot(t, d, model, tc.record, devices))
		require.Equal(t, fixed+3, model.rootPorts, "The guest knows no more root ports than these")
		for name, port := range map[string]int{"eth0": fixed, "v": fixed + 2, "anic": fixed + 1} {
			require.Equal(t, fmt.Sprintf("%s%d", busDevicePortPrefix, port), model.devices[qemuDeviceIDPrefix+name].bus, name)
		}

		for name, want := range tc.scsi {
			require.Equal(t, want, model.devices[qemuDeviceIDPrefix+name].scsiID, name)
		}

		for name, want := range tc.usb {
			require.Equal(t, want, model.devices["usb_"+qemuDeviceIDPrefix+name].usbPort, name)
		}
	}

	// No root port is left for another one.
	devices["bnic"] = nic
	full, fullModel := newIssue581VM(t, "d", nil)
	full.stateful = true
	require.ErrorContains(t, issue581Boot(t, full, fullModel, record+"}}", devices), "dev-incus_bnic")
}

// TestIssue581RootPortBounds checks that a boot state can't ask for any number of root ports.
func TestIssue581RootPortBounds(t *testing.T) {
	for ports, valid := range map[int]bool{-1: false, 0: true, 256: true, 257: false} {
		t.Run(strconv.Itoa(ports), func(t *testing.T) {
			d := &qemu{common: common{localConfig: map[string]string{"volatile.vm.boot_state": fmt.Sprintf(`{"version":1,"devices":{"root_ports":%d}}`, ports)}}}
			_, err := d.getBootState()
			if valid {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, "root ports")
			}
		})
	}
}

// TestIssue581StartForgetsBootState checks that only a start from the instance's own saved state keeps the boot state of the earlier run until QEMU runs.
func TestIssue581StartForgetsBootState(t *testing.T) {
	if os.Geteuid() != 0 {
		t.Skip("Mounting requires root")
	}

	_, err := os.Stat("/dev/vhost-vsock")
	if err != nil {
		t.Skip("Starting a VM requires /dev/vhost-vsock")
	}

	for _, tc := range []struct {
		name     string
		stateful bool
		receive  bool
		refresh  bool
		kept     int
	}{
		{name: "fresh"},
		{name: "saved-state", stateful: true, kept: 1},
		{name: "live-receive", stateful: true, receive: true, kept: 1},
		{name: "live-refresh", stateful: true, receive: true, refresh: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d, s := issue323QemuFixture(t, false)
			require.NoError(t, d.VolatileSet(map[string]string{"volatile.vm.boot_state": issue581BootState}))
			d.expandedConfig["raw.qemu"] = "-bios none"
			if tc.receive {
				issue581Receive(t, d, tc.refresh)
			}

			// All write the configuration of the QEMU that the fixture can't launch.
			d.stateful = tc.stateful
			require.Error(t, d.start(tc.stateful, nil, nil))
			require.FileExists(t, filepath.Join(d.RunPath(), "qemu.conf"))

			var count int
			err := s.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
				return tx.Tx().QueryRowContext(ctx, "SELECT count(*) FROM instances_config WHERE key = 'volatile.vm.boot_state'").Scan(&count)
			})
			require.NoError(t, err)
			require.Equal(t, tc.kept, count)
		})
	}
}

// TestIssue761AgentDiskWithHotpluggedDisks checks the recording and replay of disk addresses for a VM with the agent disk at its start and disks added while it runs: a QEMU
// continuing its saved state, as a live move or a restore with memory starts it, gets every disk at its recorded address (issue 761). The guest's agent setup ejects the agent
// disk, which takes it out of the running QEMU but not out of the VM's configuration, so the first disk added after it takes its SCSI target.
// It doesn't cover the update that adds the disks, only the device changes and the records they make.
func TestIssue761AgentDiskWithHotpluggedDisks(t *testing.T) {
	for _, tc := range []struct {
		name     string
		eject    bool
		recorded map[string]int
	}{
		{name: "ejected", eject: true, recorded: map[string]int{"root": 0, "d1": 1, "d2": 2, "d3": 3}},
		{name: "kept", recorded: map[string]int{"root": 0, "agent": 1, "d1": 2, "d2": 3, "d3": 4}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			newIssue581Env(t)
			agentID := qemuDeviceIDPrefix + "agent"

			boot := deviceConfig.Devices{
				"agent": {"type": "disk", "source": "agent:config"},
				"eth0":  {"type": "nic"},
				"root":  {"type": "disk", "path": "/"},
			}

			source, running := newIssue581VM(t, "a", nil)
			require.NoError(t, issue581Boot(t, source, running, issue581BootState, boot))
			require.Equal(t, "scsi-cd", running.devices[agentID].driver)

			running.mu.Lock()
			running.enumerated = true
			running.mu.Unlock()

			// On the guest's eject QEMU's tray event makes the monitor take the device out and record the layout again (detachDisk), the configuration keeps it.
			if tc.eject {
				monitor, err := source.qmpConnect()
				require.NoError(t, err)
				require.NoError(t, monitor.RemoveDevice(agentID))
				require.NoError(t, source.saveDeviceLayout())
			}

			// The disks are added while the VM runs, and recorded as an update does after it changed devices.
			devices := boot.Clone()
			for _, name := range []string{"d1", "d2", "d3"} {
				dev := deviceConfig.Device{"type": "disk", "dependent": "true"}
				devices[name] = dev
				require.NoError(t, source.deviceAttachBlockDevice(name, dev, issue581RunConf(t, name, dev).Mounts[0]))
			}

			require.NoError(t, source.saveDeviceLayout())

			// Every disk QEMU holds is recorded at the address the guest sees it at, also where a start would happen to give it the same one.
			recorded := map[string]int{}
			for name, scsiID := range tc.recorded {
				id := qemuDeviceIDPrefix + name
				require.Contains(t, running.devices, id, name)
				require.Equal(t, scsiID, running.devices[id].scsiID, name)
				recorded[id] = scsiID
			}

			bs, err := source.getBootState()
			require.NoError(t, err)
			require.NotNil(t, bs.Devices)
			require.Equal(t, recorded, bs.Devices.SCSI)

			// A live move or a restore with memory starts QEMU on the saved state with all of the configured devices, and hands it each recorded address.
			target, restored := newIssue581VM(t, "b", nil)
			target.stateful = true
			require.NoError(t, issue581Boot(t, target, restored, source.localConfig["volatile.vm.boot_state"], devices))

			given := map[string]any{}
			for _, args := range restored.adds {
				if issue581Arg(args, "bus") == "qemu_scsi.0" {
					given[issue581Arg(args, "id")] = args["scsi-id"]
				}
			}

			for id, scsiID := range recorded {
				require.Equal(t, float64(scsiID), given[id], id)
			}

			for id := range running.devices {
				require.Equal(t, running.devices[id], restored.devices[id], id)
			}

			require.Equal(t, running.rootPorts, restored.rootPorts, "Root ports")

			if !tc.eject {
				require.Equal(t, running.devices, restored.devices)
				return
			}

			// The ejected agent disk comes back as a CD at the first target no other disk has.
			require.Len(t, restored.devices, len(running.devices)+1)
			require.Equal(t, "scsi-cd", restored.devices[agentID].driver)
			require.Equal(t, 4, restored.devices[agentID].scsiID)

			// Without the record a start takes the configured disks in its own order, the shift measured before issue 581: the guest's d1 is then the agent disk,
			// its d2 holds d1 and its d3 holds d2.
			fresh, started := newIssue581VM(t, "c", nil)
			require.NoError(t, issue581Boot(t, fresh, started, issue581BootState, devices))

			addresses := map[string]int{}
			for _, name := range []string{"root", "agent", "d1", "d2", "d3"} {
				id := qemuDeviceIDPrefix + name
				require.Contains(t, started.devices, id, name)
				addresses[name] = started.devices[id].scsiID
			}

			require.Equal(t, map[string]int{"root": 0, "agent": 1, "d1": 2, "d2": 3, "d3": 4}, addresses)
		})
	}
}
