package instance

import (
	"strings"

	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
)

// DiskVolume identifies the custom volume that a disk device uses by its pool and volume name.
type DiskVolume struct {
	Pool string
	Name string
}

// DiskVolumeMap maps volumes to the volumes replacing them, such as the copies made for a new instance.
type DiskVolumeMap struct {
	targets   map[DiskVolume]DiskVolume
	ambiguous map[DiskVolume]bool
}

// Add records that the source volume is replaced by the target, a source with two different targets stays unmapped.
func (m *DiskVolumeMap) Add(source DiskVolume, target DiskVolume) {
	if m.targets == nil {
		m.targets = map[DiskVolume]DiskVolume{}
		m.ambiguous = map[DiskVolume]bool{}
	}

	if m.ambiguous[source] {
		return
	}

	existing, ok := m.targets[source]
	if ok && existing != target {
		delete(m.targets, source)
		m.ambiguous[source] = true

		return
	}

	m.targets[source] = target
}

// Remap points the disks using a mapped volume at its target, and returns whether any changed.
func (m *DiskVolumeMap) Remap(devices deviceConfig.Devices) bool {
	return RemapDiskVolumes(devices, m.targets)
}

// RemapDiskVolumes points the disks using one of the mapped volumes at its new pool and name, and returns whether any changed.
func RemapDiskVolumes(devices deviceConfig.Devices, volumes map[DiskVolume]DiskVolume) bool {
	changed := false

	for name, dev := range devices {
		if dev["type"] != "disk" || dev["path"] == "/" || dev["pool"] == "" || dev["source"] == "" {
			continue
		}

		// Only the volume name is replaced, a subpath after it is kept.
		fields := strings.SplitN(dev["source"], "/", 2)
		current := DiskVolume{Pool: dev["pool"], Name: fields[0]}

		target, ok := volumes[current]
		if !ok || target == current {
			continue
		}

		fields[0] = target.Name

		// Replace the device rather than changing it, as device maps can share their entries.
		newDev := dev.Clone()
		newDev["pool"] = target.Pool
		newDev["source"] = strings.Join(fields, "/")
		devices[name] = newDev
		changed = true
	}

	return changed
}
