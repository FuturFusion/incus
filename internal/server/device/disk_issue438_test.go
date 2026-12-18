package device

import (
	"fmt"
	"maps"
	"os"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/cgroup"
	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/state"
	"github.com/lxc/incus/v7/internal/server/sys"
	"github.com/lxc/incus/v7/shared/api"
)

// issue438Instance is a container that records the io.max rules of its device events and keeps their effect like the kernel does.
type issue438Instance struct {
	instance.Instance

	running     bool
	devices     deviceConfig.Devices
	devicesPath string
	events      int

	// Assignments of the last device event, per block and operation.
	last map[string]map[string]string

	// Applied io.max values, an operation that a rule doesn't name keeps its value.
	ioMax map[string]map[string]string
}

// Name returns the instance name.
func (i *issue438Instance) Name() string {
	return "c1"
}

// Project returns the default project.
func (i *issue438Instance) Project() api.Project {
	return api.Project{Name: api.ProjectDefaultName}
}

// Type returns the container type.
func (i *issue438Instance) Type() instancetype.Type {
	return instancetype.Container
}

// IsRunning returns the configured running state.
func (i *issue438Instance) IsRunning() bool {
	return i.running
}

// ExpandedDevices returns the current devices.
func (i *issue438Instance) ExpandedDevices() deviceConfig.Devices {
	return i.devices
}

// DevicesPath returns the directory holding the disk mounts.
func (i *issue438Instance) DevicesPath() string {
	return i.devicesPath
}

// RootfsPath returns the root filesystem path.
func (i *issue438Instance) RootfsPath() string {
	return i.devicesPath
}

// DeviceEventHandler records the io.max assignments of the event and applies them.
func (i *issue438Instance) DeviceEventHandler(runConf *deviceConfig.RunConfig) error {
	i.events++
	i.last = map[string]map[string]string{}

	for _, rule := range runConf.CGroups {
		if rule.Key != "io.max" {
			return fmt.Errorf("Unexpected cgroup key %q", rule.Key)
		}

		fields := strings.Fields(rule.Value)
		for _, field := range fields[1:] {
			op, value, _ := strings.Cut(field, "=")
			for _, target := range []map[string]map[string]string{i.last, i.ioMax} {
				if target[fields[0]] == nil {
					target[fields[0]] = map[string]string{}
				}

				target[fields[0]][op] = value
			}
		}
	}

	return nil
}

// throttled returns the operations of the block that are still limited.
func (i *issue438Instance) throttled(block string) map[string]string {
	result := map[string]string{}
	for op, value := range i.ioMax[block] {
		if value != "max" {
			result[op] = value
		}
	}

	return result
}

// issue438Disk returns the config of a pool-less disk with the given limits.
func issue438Disk(name string, limits map[string]string) deviceConfig.Device {
	// An unstatable source keeps these fixtures on the staging-path fallback.
	config := deviceConfig.Device{"type": "disk", "source": "/dev/null/" + name, "path": "/mnt/" + name}
	maps.Copy(config, limits)

	return config
}

// issue438NewDisk returns the disk device of the instance.
func issue438NewDisk(inst *issue438Instance, name string, config deviceConfig.Device) *disk {
	return &disk{deviceCommon: deviceCommon{inst: inst, name: name, config: config, state: &state.State{OS: &sys.OS{}}}}
}

// issue438Block creates the mounts of the disks in a directory that resolves to one block device and returns that block.
func issue438Block(t *testing.T, inst *issue438Instance, names ...string) string {
	t.Helper()

	cgroup.Init()
	if !cgroup.Supports(cgroup.IO) {
		t.Skip("The IO cgroup controller is missing")
	}

	// A temporary directory can be in memory, so also try one under the cache directory.
	dirs := []string{t.TempDir()}
	cacheDir, err := os.UserCacheDir()
	if err == nil {
		err = os.MkdirAll(cacheDir, 0o700)
	}

	var cacheTemp string
	if err == nil {
		cacheTemp, err = os.MkdirTemp(cacheDir, "incus-test-")
	}

	if err == nil {
		t.Cleanup(func() { _ = os.RemoveAll(cacheTemp) })
		dirs = append(dirs, cacheTemp)
	}

	for _, dir := range dirs {
		inst.devicesPath = dir
		inst.devices = deviceConfig.Devices{}
		for _, name := range names {
			config := issue438Disk(name, map[string]string{"limits.read": "1MB"})
			inst.devices[name] = config
			require.NoError(t, os.MkdirAll(issue438NewDisk(inst, name, config).getDevicePath(name, config), 0o700))
		}

		blocks, err := issue438NewDisk(inst, names[0], inst.devices[names[0]]).getDiskLimits()
		if err == nil && len(blocks) == 1 {
			for block := range blocks {
				return block
			}
		}

		t.Logf("Directory %q doesn't resolve to one block device: %v %v", dir, blocks, err)
	}

	t.Skip("No test directory resolves to one block device")

	return ""
}

// issue438Update applies new limits to one disk of the running container.
func issue438Update(t *testing.T, inst *issue438Instance, name string, limits map[string]string) error {
	t.Helper()

	old := inst.devices.Clone()
	config := issue438Disk(name, limits)
	inst.devices[name] = config

	return issue438NewDisk(inst, name, config).Update(old, inst.running)
}

// TestIssue438DiskUpdateLimitRemoval checks that a live update of a running container's disk limits clears the throttles it removes.
func TestIssue438DiskUpdateLimitRemoval(t *testing.T) {
	type step struct {
		disk   string
		limits map[string]string
	}

	tests := []struct {
		name     string
		steps    []step
		wantLast map[string]string
		want     map[string]string
	}{
		{
			name:     "remove_read",
			steps:    []step{{"data", map[string]string{"limits.read": "10MB"}}, {"data", nil}},
			wantLast: map[string]string{"rbps": "max"},
			want:     map[string]string{},
		},
		{
			name:     "remove_all_components",
			steps:    []step{{"data", map[string]string{"limits.max": "10MB,100iops"}}, {"data", nil}},
			wantLast: map[string]string{"rbps": "max", "riops": "max", "wbps": "max", "wiops": "max"},
			want:     map[string]string{},
		},
		{
			name:     "max_to_read",
			steps:    []step{{"data", map[string]string{"limits.max": "10MB"}}, {"data", map[string]string{"limits.read": "10MB"}}},
			wantLast: map[string]string{"rbps": "10000000", "wbps": "max"},
			want:     map[string]string{"rbps": "10000000"},
		},
		{
			name:     "remove_iops_only",
			steps:    []step{{"data", map[string]string{"limits.write": "10MB,100iops"}}, {"data", map[string]string{"limits.write": "10MB"}}},
			wantLast: map[string]string{"wbps": "10000000", "wiops": "max"},
			want:     map[string]string{"wbps": "10000000"},
		},
		{
			name:     "remove_bps_only",
			steps:    []step{{"data", map[string]string{"limits.write": "10MB,100iops"}}, {"data", map[string]string{"limits.write": "100iops"}}},
			wantLast: map[string]string{"wbps": "max", "wiops": "100"},
			want:     map[string]string{"wiops": "100"},
		},
		{
			name:     "shared_block_survivor",
			steps:    []step{{"data", map[string]string{"limits.read": "10MB"}}, {"data2", map[string]string{"limits.read": "30MB"}}, {"data", nil}},
			wantLast: map[string]string{"rbps": "30000000"},
			want:     map[string]string{"rbps": "30000000"},
		},
		{
			name:     "shared_block_partial_survivor",
			steps:    []step{{"data", map[string]string{"limits.max": "10MB"}}, {"data2", map[string]string{"limits.read": "30MB"}}, {"data", nil}},
			wantLast: map[string]string{"rbps": "30000000", "wbps": "max"},
			want:     map[string]string{"rbps": "30000000"},
		},
		{
			name:     "shared_block_last",
			steps:    []step{{"data", map[string]string{"limits.read": "10MB"}}, {"data2", map[string]string{"limits.read": "30MB"}}, {"data", nil}, {"data2", nil}},
			wantLast: map[string]string{"rbps": "max"},
			want:     map[string]string{},
		},
		{
			name:     "set_and_change",
			steps:    []step{{"data", map[string]string{"limits.read": "10MB"}}, {"data", map[string]string{"limits.read": "20MB"}}},
			wantLast: map[string]string{"rbps": "20000000"},
			want:     map[string]string{"rbps": "20000000"},
		},
		{
			name:     "equivalent_components",
			steps:    []step{{"data", map[string]string{"limits.max": "10MB"}}, {"data", map[string]string{"limits.read": "10MB", "limits.write": "10MB"}}},
			wantLast: map[string]string{"rbps": "10000000", "wbps": "10000000"},
			want:     map[string]string{"rbps": "10000000", "wbps": "10000000"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			inst := &issue438Instance{running: true, ioMax: map[string]map[string]string{}}
			block := issue438Block(t, inst, "data", "data2")
			inst.devices = deviceConfig.Devices{"data": issue438Disk("data", nil), "data2": issue438Disk("data2", nil)}

			for _, step := range tt.steps {
				require.NoError(t, issue438Update(t, inst, step.disk, step.limits))
			}

			require.Equal(t, len(tt.steps), inst.events)
			require.Equal(t, map[string]map[string]string{block: tt.wantLast}, inst.last)
			require.Equal(t, tt.want, inst.throttled(block))
		})
	}
}

// TestIssue438DiskUpdateLimitGuards checks the updates that must not look up or clear any throttle.
func TestIssue438DiskUpdateLimitGuards(t *testing.T) {
	t.Run("never_limited", func(t *testing.T) {
		// The required root path is missing, so an accidental lookup fails.
		inst := &issue438Instance{running: true, devicesPath: t.TempDir() + "/missing", ioMax: map[string]map[string]string{}}
		inst.devices = deviceConfig.Devices{
			"root": {"type": "disk", "path": "/", "pool": "default", "required": "true"},
			"data": issue438Disk("data", map[string]string{"boot.priority": "1"}),
		}

		require.NoError(t, issue438Update(t, inst, "data", map[string]string{"boot.priority": "2"}))
		require.Equal(t, 1, inst.events)
		require.Empty(t, inst.last)
	})

	t.Run("unchanged_limits", func(t *testing.T) {
		inst := &issue438Instance{running: true, ioMax: map[string]map[string]string{}}
		block := issue438Block(t, inst, "data")
		inst.devices = deviceConfig.Devices{"data": issue438Disk("data", map[string]string{"limits.read": "10MB", "boot.priority": "1"})}

		require.NoError(t, issue438Update(t, inst, "data", map[string]string{"limits.read": "10MB", "boot.priority": "2"}))
		require.Equal(t, map[string]map[string]string{block: {"rbps": "10000000"}}, inst.last)
	})

	t.Run("stopped", func(t *testing.T) {
		inst := &issue438Instance{devicesPath: t.TempDir(), ioMax: map[string]map[string]string{}}
		inst.devices = deviceConfig.Devices{"data": issue438Disk("data", map[string]string{"limits.read": "10MB"})}

		require.NoError(t, issue438Update(t, inst, "data", nil))
		require.Equal(t, 0, inst.events)
	})

	t.Run("io_controller_missing", func(t *testing.T) {
		cgroup.Init()
		if cgroup.Supports(cgroup.IO) {
			t.Skip("The IO cgroup controller is present")
		}

		inst := &issue438Instance{running: true, devicesPath: t.TempDir(), ioMax: map[string]map[string]string{}}
		inst.devices = deviceConfig.Devices{"data": issue438Disk("data", map[string]string{"limits.read": "10MB"})}

		require.NoError(t, issue438Update(t, inst, "data", nil))
		require.EqualError(t, issue438Update(t, inst, "data", map[string]string{"limits.read": "10MB"}), "Cannot apply disk limits as IO cgroup controller is missing")
	})
}
