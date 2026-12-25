package drivers

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"path"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"

	internalInstance "github.com/lxc/incus/v7/internal/instance"
	"github.com/lxc/incus/v7/internal/server/db"
	dbCluster "github.com/lxc/incus/v7/internal/server/db/cluster"
	"github.com/lxc/incus/v7/internal/server/instance/drivers/qmp"
	"github.com/lxc/incus/v7/shared/logger"
	"github.com/lxc/incus/v7/shared/osarch"
	"github.com/lxc/incus/v7/shared/units"
	"github.com/lxc/incus/v7/shared/util"
)

// qemuMachineTypeRegex matches the plain machine type names QEMU uses, keeping options out of the boot state.
var qemuMachineTypeRegex = regexp.MustCompile(`^[a-z0-9][a-z0-9.-]*$`)

// qemuCPUTokenRegex matches one model or feature flag of a QEMU CPU type.
var qemuCPUTokenRegex = regexp.MustCompile(`^[A-Za-z0-9_.+-]+(=[A-Za-z0-9_.-]+)?$`)

type qemuBootState struct {
	Version int `json:"version"`

	CPUType     string           `json:"cpu_type"`
	CPUTopology *qemuCPUTopology `json:"cpu_topology"`
	MaxCPUs     int              `json:"max_cpus,omitempty"`

	// CPUCount is the number of plugged vCPUs when live changes made it differ from the topology.
	CPUCount int `json:"cpu_count,omitempty"`

	MachineType string `json:"machine_type"`

	MemoryTopology *qemuMemoryTopology `json:"memory_topology"`

	IOThreads int `json:"io_threads,omitempty"`

	// Devices is missing when an older version started the VM or last changed its devices.
	Devices *qemuDeviceLayout `json:"devices,omitempty"`

	// Config has the value the machine was built with of each of qemuMachineConfigKeys.
	Config map[string]string `json:"config,omitempty"`
}

// qemuMachineConfigKeys are the keys a running VM accepts for its next start, when they change its machine.
var qemuMachineConfigKeys = []string{"image.os", "image.release", "security.csm", "security.secureboot"}

// qemuDeviceLayout records the bus addresses of a running VM's devices by QEMU device ID.
type qemuDeviceLayout struct {
	RootPorts int            `json:"root_ports"`     // Number of PCIe root ports.
	PCIe      map[string]int `json:"pcie,omitempty"` // Index of the root port holding each device.
	SCSI      map[string]int `json:"scsi,omitempty"` // Target ID of each disk on the virtio-scsi controller.
	USB       map[string]int `json:"usb,omitempty"`  // Port of each USB disk.
}

var qemuBootStateVersion = 1

// qemuMaxRootPorts is the highest number of PCIe root ports accepted from a recorded device layout.
const qemuMaxRootPorts = 256

// qemuSCSITargets is the number of targets of the virtio-scsi controller.
const qemuSCSITargets = 256

// qemuBootStateMaxCPUs is the highest value accepted for each level of a boot state CPU topology.
const qemuBootStateMaxCPUs = 4096

func (bs *qemuBootState) getSCSIQueues() int {
	if bs.Version < 1 {
		return 1
	}

	if bs.CPUTopology != nil {
		return bs.CPUTopology.Sockets * bs.CPUTopology.Cores
	}

	return 1
}

func (d *qemu) getBootState() (*qemuBootState, error) {
	// Prepare a new state struct.
	bs := qemuBootState{
		Version: -1,
	}

	// Check if modern tracking is available.
	if d.localConfig["volatile.vm.boot_state"] != "" {
		err := json.Unmarshal([]byte(d.localConfig["volatile.vm.boot_state"]), &bs)
		if err != nil {
			return nil, err
		}
	} else {
		// Import legacy values if available.
		if d.localConfig["volatile.vm.definition"] != "" {
			bs.MachineType = d.localConfig["volatile.vm.definition"]
		}

		if d.localConfig["volatile.vm.hotplug.memory"] != "" {
			err := json.Unmarshal([]byte(d.localConfig["volatile.vm.hotplug.memory"]), bs.MemoryTopology)
			if err != nil {
				return nil, err
			}
		}
	}

	// Check if dealing with newer state than current.
	if bs.Version > qemuBootStateVersion {
		return nil, errors.New("Received VM state is newer than what this server supports")
	}

	if bs.Devices != nil {
		if bs.Devices.RootPorts < 0 || bs.Devices.RootPorts > qemuMaxRootPorts {
			return nil, fmt.Errorf("Invalid number of PCIe root ports %d in the boot state", bs.Devices.RootPorts)
		}

		for _, addresses := range []*map[string]int{&bs.Devices.PCIe, &bs.Devices.SCSI, &bs.Devices.USB} {
			if *addresses == nil {
				*addresses = map[string]int{}
			}
		}
	}

	// Refuse values that no start records and that the QEMU configuration can't be generated from.
	if bs.IOThreads < 0 || bs.CPUCount < 0 || bs.MaxCPUs < 0 {
		return nil, errors.New("Invalid CPU or I/O thread count in the boot state")
	}

	if bs.CPUTopology != nil {
		// The upper bound keeps the vCPU count from wrapping around.
		for _, value := range []int{bs.CPUTopology.Sockets, bs.CPUTopology.Cores, bs.CPUTopology.Threads} {
			if value <= 0 || value > qemuBootStateMaxCPUs {
				return nil, errors.New("Invalid CPU topology in the boot state")
			}
		}

		// Pins are always recorded along with their NUMA nodes.
		if bs.CPUTopology.VCPUs != nil && len(bs.CPUTopology.Nodes) == 0 {
			return nil, errors.New("Invalid CPU pinning in the boot state")
		}
	}

	return &bs, nil
}

// qemuDeviceAddress returns the recorded address of a device, or records the first one from first up to end that no other device has.
func qemuDeviceAddress(recorded map[string]int, deviceID string, first int, end int) (int, error) {
	address, ok := recorded[deviceID]
	if ok {
		return address, nil
	}

	used := slices.Collect(maps.Values(recorded))
	for address = first; address < end; address++ {
		if !slices.Contains(used, address) {
			recorded[deviceID] = address
			return address, nil
		}
	}

	return -1, fmt.Errorf("No free address left for device %q next to the saved guest state", deviceID)
}

// qemuRootPortIndex returns the index of a PCIe root port and whether the name is that of one.
func qemuRootPortIndex(name string) (int, bool) {
	suffix, ok := strings.CutPrefix(name, busDevicePortPrefix)
	if !ok {
		return -1, false
	}

	index, err := strconv.Atoi(suffix)

	return index, err == nil
}

// deviceLayout returns the bus addresses QEMU holds the instance's devices at.
func (d *qemu) deviceLayout(monitor *qmp.Monitor) (*qemuDeviceLayout, error) {
	layout := &qemuDeviceLayout{PCIe: map[string]int{}, SCSI: map[string]int{}, USB: map[string]int{}}

	// QEMU's PCI query misses the devices behind ports the guest's firmware hasn't set up yet.
	deviceIDs, err := monitor.GetDeviceIDs()
	if err != nil {
		return nil, err
	}

	var usbPorts map[string]int
	for _, deviceID := range deviceIDs {
		index, isRootPort := qemuRootPortIndex(deviceID)
		if isRootPort {
			layout.RootPorts = max(layout.RootPorts, index+1)
			continue
		}

		if !strings.HasPrefix(deviceID, qemuDeviceIDPrefix) {
			continue
		}

		var bus string
		err = monitor.GetDeviceProperty(deviceID, "parent_bus", &bus)
		if err != nil {
			return nil, err
		}

		bus = path.Base(bus)
		index, isRootPort = qemuRootPortIndex(bus)
		if isRootPort {
			var function int
			err = monitor.GetDeviceProperty(deviceID, "addr", &function)
			if err != nil {
				return nil, err
			}

			// Further functions follow the first one of their port.
			if function == 0 {
				layout.PCIe[deviceID] = index
			}
		} else if bus == "qemu_scsi.0" {
			var scsiID int
			err = monitor.GetDeviceProperty(deviceID, "scsi-id", &scsiID)
			if err != nil {
				return nil, err
			}

			layout.SCSI[deviceID] = scsiID
		} else if bus == qmp.USBDeviceID(deviceID)+".0" {
			if usbPorts == nil {
				usbPorts, err = monitor.GetUSBPorts()
				if err != nil {
					return nil, err
				}
			}

			port, ok := usbPorts[qmp.USBDeviceID(deviceID)]
			if !ok {
				return nil, fmt.Errorf("Failed finding the USB port of device %q", deviceID)
			}

			layout.USB[deviceID] = port
		}
	}

	return layout, nil
}

// machineConfig returns the value to build the machine with of one of qemuMachineConfigKeys.
func (d *qemu) machineConfig(key string) string {
	value, ok := d.savedMachineConfig[key]
	if ok {
		return value
	}

	return d.expandedConfig[key]
}

// recordDIMMs records the memory that was added to the running VM.
func (bs *qemuBootState) recordDIMMs(monitor *qmp.Monitor) error {
	devices, err := monitor.GetDimmDevices()
	if err != nil {
		return err
	}

	slices.SortFunc(devices, func(a qmp.PCDimmDevice, b qmp.PCDimmDevice) int { return a.Slot - b.Slot })

	bs.MemoryTopology.Extra = []int64{}
	bs.MemoryTopology.DIMMs = []qemuDIMM{}
	for _, device := range devices {
		index, err := extractTrailingNumber(path.Base(device.Memdev), "mem")
		if err != nil || !device.Hotplugged {
			continue // It comes with the configuration.
		}

		bs.MemoryTopology.DIMMs = append(bs.MemoryTopology.DIMMs, qemuDIMM{Mem: index, Size: device.Size, Node: device.Node, Slot: device.Slot, Addr: device.Addr})

		// Older versions would put it elsewhere on several NUMA nodes, without a size QEMU refuses the guest there.
		if bs.CPUTopology != nil && len(bs.CPUTopology.Nodes) < 2 {
			bs.MemoryTopology.Extra = append(bs.MemoryTopology.Extra, device.Size)
		}
	}

	return nil
}

// saveDeviceLayout records the bus addresses of the running VM's devices in the boot state.
func (d *qemu) saveDeviceLayout() error {
	if !util.IsTrue(d.expandedConfig["migration.stateful"]) {
		return nil
	}

	bs, err := d.getBootState()
	if err != nil {
		return err
	}

	// Without a machine type the VM was started before migration.stateful was set, so its state can't be saved.
	if bs.MachineType == "" {
		return nil
	}

	monitor, err := d.qmpConnect()
	if err != nil {
		return err
	}

	layout, err := d.deviceLayout(monitor)
	if err != nil {
		return err
	}

	// Older versions didn't record where they added memory.
	incomplete := func(m *qemuMemoryTopology) bool {
		return m != nil && m.DIMMs == nil && len(m.Extra) > 0
	}

	repaired := incomplete(bs.MemoryTopology)
	if repaired {
		err = bs.recordDIMMs(monitor)
		if err != nil {
			d.logger.Warn("Failed recording memory added by an older version", logger.Ctx{"err": err})
			repaired = false
		}
	}

	return d.saveBootStatePart(bs, func(stored *qemuBootState) bool {
		if repaired && (stored == bs || incomplete(stored.MemoryTopology)) {
			stored.MemoryTopology.Extra, stored.MemoryTopology.DIMMs = bs.MemoryTopology.Extra, bs.MemoryTopology.DIMMs
		} else if reflect.DeepEqual(stored.Devices, layout) {
			return false
		}

		stored.Devices = layout

		return true
	})
}

// checkBootStateLimits refuses a received boot state giving the VM more than its configured limits.
// Restricted projects can't edit the key, but a stateful transfer brings it in from an untrusted source.
func (d *qemu) checkBootStateLimits(bs *qemuBootState) error {
	if !util.IsTrue(d.project.Config["restricted"]) || d.project.Config["restricted.virtual-machines.lowlevel"] == "allow" {
		return nil
	}

	if bs.MachineType != "" && !qemuMachineTypeRegex.MatchString(bs.MachineType) {
		return fmt.Errorf("Invalid machine type %q in the boot state", bs.MachineType)
	}

	if bs.CPUType != "" {
		// Track the last mention of each flag.
		flags := map[string]string{}
		for _, token := range strings.Split(bs.CPUType, ",") {
			if !qemuCPUTokenRegex.MatchString(token) {
				return fmt.Errorf("Invalid CPU type %q in the boot state", bs.CPUType)
			}

			name, _, _ := strings.Cut(strings.TrimLeft(token, "+-"), "=")
			flags[name] = token
		}

		// Nested virtualization must be left turned off the way cpuType does it.
		if d.architecture == osarch.ARCH_64BIT_INTEL_X86 && util.IsFalse(d.expandedConfig["security.nesting"]) && (flags["svm"] != "-svm" || flags["vmx"] != "-vmx") {
			return fmt.Errorf("Boot state CPU type %q doesn't turn off nested virtualization", bs.CPUType)
		}
	}

	topology, err := d.cpuTopology()
	if err != nil {
		return err
	}

	cpuLimit := topology.Sockets * topology.Cores * topology.Threads
	cpuCount := cpuLimit
	cpuHotplug := d.architectureSupportsCPUHotplug()

	if bs.CPUTopology != nil {
		// Pins are host specific, they can only be used once start has re-computed them from the configuration.
		if bs.CPUTopology.VCPUs != nil && (bs.CPUTopology.Explicit || topology.VCPUs == nil) {
			return errors.New("Boot state CPU pinning doesn't match the configuration")
		}

		cpuCount = bs.CPUTopology.Sockets * bs.CPUTopology.Cores * bs.CPUTopology.Threads
		cpuHotplug = cpuHotplug && !bs.CPUTopology.Explicit && bs.CPUTopology.VCPUs == nil
	}

	// The recorded vCPU count only replaces the topology where the vCPUs get hotplugged.
	if cpuHotplug && bs.CPUCount > 0 {
		cpuCount = bs.CPUCount
	}

	if cpuCount != cpuLimit {
		return fmt.Errorf("Boot state CPU count %d doesn't match the limit of %d", cpuCount, cpuLimit)
	}

	if bs.MemoryTopology != nil {
		// Lowering or rounding leaves more installed than limits.memory, so the project's own limit is the cap.
		limit := int64(math.MaxInt64)
		if d.project.Config["limits.memory"] != "" {
			var err error

			limit, err = units.ParseByteSizeString(d.project.Config["limits.memory"])
			if err != nil {
				return err
			}
		}

		sizes := []int64{}
		if bs.MemoryTopology.DIMMs != nil {
			for _, dimm := range bs.MemoryTopology.DIMMs {
				sizes = append(sizes, dimm.Size)
			}
		} else {
			// Memory without a recorded place is rounded up when it's added back.
			for _, size := range bs.MemoryTopology.Extra {
				if size > math.MaxInt64-memoryBlockSize {
					return errors.New("Invalid hotplugged memory size in the boot state")
				}

				sizes = append(sizes, roundUpToBlockSize(size/1024/1024*1024*1024, memoryBlockSize))
			}
		}

		total := bs.MemoryTopology.Base
		for _, extra := range sizes {
			if extra <= 0 {
				return errors.New("Invalid hotplugged memory size in the boot state")
			}

			// Keep the sum from overflowing.
			if extra > limit || total > limit-extra {
				return fmt.Errorf("Boot state memory exceeds the limit of %d bytes", limit)
			}

			total += extra
		}

		if bs.MemoryTopology.Base <= 0 || total > limit {
			return fmt.Errorf("Boot state memory of %d bytes exceeds the limit of %d bytes", total, limit)
		}
	}

	if bs.IOThreads > qemuIOThreadCount {
		return fmt.Errorf("Boot state I/O thread count %d exceeds the limit of %d", bs.IOThreads, qemuIOThreadCount)
	}

	return nil
}

// clearBootState drops the recorded boot state.
func (d *qemu) clearBootState() error {
	changes := map[string]string{}
	for _, key := range internalInstance.VMBootStateKeys() {
		if d.localConfig[key] != "" {
			changes[key] = ""
		}
	}

	if len(changes) == 0 {
		return nil
	}

	return d.VolatileSet(changes)
}

// saveBootStatePart has change set one writer's part on the stored boot state in one transaction, and gives the instance the stored record.
func (d *qemu) saveBootStatePart(bs *qemuBootState, change func(stored *qemuBootState) bool) error {
	// A move source keeps its records in memory, and without migration.stateful the record is dropped.
	if d.volatileSetPersistDisable || !util.IsTrue(d.expandedConfig["migration.stateful"]) {
		if !change(bs) {
			return nil
		}

		return d.saveBootState(*bs)
	}

	var changes map[string]string
	err := d.state.DB.Cluster.Transaction(context.TODO(), func(ctx context.Context, tx *db.ClusterTx) error {
		changes = nil
		config, err := dbCluster.GetInstanceConfig(ctx, tx.Tx(), d.id)
		if err != nil {
			return err
		}

		d.setLocalBootState(config)

		// A cleared record isn't brought back.
		stored, err := d.getBootState()
		if err != nil || stored.MachineType == "" || !change(stored) {
			return err
		}

		encoded, err := json.Marshal(stored)
		if err != nil {
			return err
		}

		changes = map[string]string{"volatile.vm.boot_state": string(encoded), "volatile.vm.definition": "", "volatile.vm.hotplug.memory": ""}

		return tx.UpdateInstanceConfig(d.id, changes)
	})
	if err != nil || changes == nil {
		return err
	}

	d.setLocalBootState(changes)

	return nil
}

// setLocalBootState puts the boot state keys of config into the instance's config, changing only those that differ.
func (d *qemu) setLocalBootState(config map[string]string) {
	for _, key := range internalInstance.VMBootStateKeys() {
		value := config[key]
		if d.localConfig[key] == value && d.expandedConfig[key] == value {
			continue
		}

		if value == "" {
			delete(d.localConfig, key)
			delete(d.expandedConfig, key)
		} else {
			d.localConfig[key] = value
			d.expandedConfig[key] = value
		}
	}
}

func (d *qemu) saveBootState(bs qemuBootState) error {
	// Build a list of volatile changes.
	volatileSet := make(map[string]string)

	// Clear all keys.
	volatileSet["volatile.vm.boot_state"] = ""

	volatileSet["volatile.vm.definition"] = ""
	volatileSet["volatile.vm.hotplug.memory"] = ""

	// If stateful isn't enabled, we're done.
	// NOTE: Can't use CanLiveMigrate here as it itself checks the boot state.
	if !util.IsTrue(d.expandedConfig["migration.stateful"]) {
		return d.VolatileSet(volatileSet)
	}

	// Serialize and save the boot state struct.
	encoded, err := json.Marshal(bs)
	if err != nil {
		return err
	}

	volatileSet["volatile.vm.boot_state"] = string(encoded)

	// Save the changes.
	return d.VolatileSet(volatileSet)
}
