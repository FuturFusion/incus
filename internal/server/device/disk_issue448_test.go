package device

import (
	"fmt"
	"maps"
	"os"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/internal/server/state"
	"github.com/lxc/incus/v7/internal/server/sys"
	"github.com/lxc/incus/v7/shared/logger"
)

// issue448Instance keeps the root filesystem separate from non-root staging placeholders.
type issue448Instance struct {
	issue438Instance
	rootfsPath string
}

// RootfsPath returns the root filesystem's block-backed directory.
func (i *issue448Instance) RootfsPath() string {
	return i.rootfsPath
}

// issue448Logger records removal warnings and their error context.
type issue448Logger struct {
	logger.Logger
	messages []string
	contexts []logger.Ctx
}

// Warn records a warning without requiring a daemon logger.
func (l *issue448Logger) Warn(message string, contexts ...logger.Ctx) {
	l.messages = append(l.messages, message)
	l.contexts = append(l.contexts, contexts...)
}

// issue448NewDisk builds a disk with the recording logger.
func issue448NewDisk(inst *issue448Instance, name string, config deviceConfig.Device, recorder *issue448Logger) *disk {
	return &disk{deviceCommon: deviceCommon{
		logger: recorder,
		inst:   inst,
		name:   name,
		config: config,
		state:  &state.State{OS: &sys.OS{}},
	}}
}

// issue448Fixture discovers the root block independently of the tmpfs staging directory.
func issue448Fixture(t *testing.T, topology bool) (*issue448Instance, string) {
	t.Helper()

	inst := &issue448Instance{
		issue438Instance: issue438Instance{
			running:     true,
			devices:     deviceConfig.Devices{"root": {"type": "disk", "path": "/", "pool": "default"}},
			devicesPath: t.TempDir(),
			ioMax:       map[string]map[string]string{},
		},
	}

	if !topology {
		return inst, ""
	}

	probe := &issue438Instance{}
	block := issue438Block(t, probe, "probe")
	inst.rootfsPath = probe.devicesPath
	dev := issue448NewDisk(inst, "data", issue438Disk("data", nil), &issue448Logger{})
	_, err := dev.getParentBlocks(inst.devicesPath)
	if err == nil || err.Error() != "Invalid block device \"tmpfs\"" {
		t.Skipf("Staging directory does not provide the tmpfs placeholder failure: %v", err)
	}

	return inst, block
}

// issue448Placeholder creates the directory left after the host staging mount is detached.
func issue448Placeholder(t *testing.T, dev *disk) {
	t.Helper()

	err := os.MkdirAll(dev.getDevicePath(dev.name, dev.config), 0o700)
	require.NoError(t, err)
}

// issue448Stop checks the common stop contract before any returned rules are applied.
func issue448Stop(t *testing.T, inst *issue448Instance, dev *disk) *deviceConfig.RunConfig {
	t.Helper()

	oldConfig := dev.config.Clone()
	currentDevices := inst.devices.Clone()
	runConf, err := dev.Stop()
	require.NoError(t, err)
	require.Zero(t, inst.events)
	require.Equal(t, oldConfig, dev.config)
	require.Equal(t, currentDevices, inst.devices)
	if runConf != nil {
		require.Equal(t, []deviceConfig.MountEntryItem{{TargetPath: strings.TrimPrefix(dev.config["path"], "/")}}, runConf.Mounts)
		require.Len(t, runConf.PostHooks, 1)
		require.NotNil(t, runConf.PostHooks[0])
	}

	return runConf
}

// TestIssue448DiskStopLimits checks removal rules and their effect on existing throttles.
func TestIssue448DiskStopLimits(t *testing.T) {
	tests := []struct {
		name        string
		limits      map[string]string
		rootLimits  map[string]string
		replacement bool
		before      map[string]string
		wantRules   []string
		want        map[string]string
	}{
		{
			name:      "read",
			limits:    map[string]string{"limits.read": "10MB"},
			before:    map[string]string{"rbps": "10000000"},
			wantRules: []string{"rbps=max"},
			want:      map[string]string{},
		},
		{
			name:      "write_iops",
			limits:    map[string]string{"limits.write": "100iops"},
			before:    map[string]string{"wiops": "100"},
			wantRules: []string{"wiops=max"},
			want:      map[string]string{},
		},
		{
			name:      "max_all_components",
			limits:    map[string]string{"limits.max": "10MB,100iops"},
			before:    map[string]string{"rbps": "10000000", "riops": "100", "wbps": "10000000", "wiops": "100"},
			wantRules: []string{"rbps=max riops=max wbps=max wiops=max"},
			want:      map[string]string{},
		},
		{
			name:       "surviving_read",
			limits:     map[string]string{"limits.read": "10MB"},
			rootLimits: map[string]string{"limits.read": "30MB"},
			before:     map[string]string{"rbps": "20000000"},
			wantRules:  []string{"rbps=30000000"},
			want:       map[string]string{"rbps": "30000000"},
		},
		{
			name:       "surviving_read_clear_others",
			limits:     map[string]string{"limits.max": "10MB,100iops"},
			rootLimits: map[string]string{"limits.read": "30MB"},
			before:     map[string]string{"rbps": "20000000", "riops": "100", "wbps": "10000000", "wiops": "100"},
			wantRules:  []string{"rbps=30000000", "riops=max wbps=max wiops=max"},
			want:       map[string]string{"rbps": "30000000"},
		},
		{
			name:        "replacement_without_limits",
			limits:      map[string]string{"limits.max": "10MB,100iops"},
			replacement: true,
			before:      map[string]string{"rbps": "10000000", "riops": "100", "wbps": "10000000", "wiops": "100"},
			wantRules:   []string{"rbps=max riops=max wbps=max wiops=max"},
			want:        map[string]string{},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			inst, block := issue448Fixture(t, true)
			recorder := &issue448Logger{}
			dev := issue448NewDisk(inst, "data", issue438Disk("data", tt.limits), recorder)
			issue448Placeholder(t, dev)
			maps.Copy(inst.devices["root"], tt.rootLimits)
			if tt.replacement {
				inst.devices["data"] = issue438Disk("data", map[string]string{"readonly": "true"})
			}

			inst.ioMax[block] = maps.Clone(tt.before)
			runConf := issue448Stop(t, inst, dev)
			require.NotNil(t, runConf)
			require.Empty(t, recorder.messages)
			require.Empty(t, recorder.contexts)

			wantRules := make([]deviceConfig.RunConfigItem, len(tt.wantRules))
			for index, value := range tt.wantRules {
				wantRules[index] = deviceConfig.RunConfigItem{Key: "io.max", Value: block + " " + value}
			}

			require.Equal(t, wantRules, runConf.CGroups)
			require.NoError(t, inst.DeviceEventHandler(runConf))
			require.Equal(t, tt.want, inst.throttled(block))
		})
	}
}

// TestIssue448DiskStopNoRecompute checks stops that must not resolve block devices.
func TestIssue448DiskStopNoRecompute(t *testing.T) {
	tests := []struct {
		name        string
		limits      map[string]string
		current     deviceConfig.Device
		before      map[string]string
		missingPath bool
	}{
		{
			name:    "same_config",
			limits:  map[string]string{"limits.read": "10MB"},
			current: issue438Disk("data", map[string]string{"limits.read": "10MB"}),
			before:  map[string]string{"rbps": "10000000", "wbps": "20000000"},
		},
		{
			name:   "unlimited_removed",
			before: map[string]string{"wbps": "20000000"},
		},
		{
			name:    "replacement_keeps_limits",
			limits:  map[string]string{"limits.read": "10MB"},
			current: issue438Disk("data", map[string]string{"limits.read": "10MB", "readonly": "true"}),
			before:  map[string]string{"rbps": "10000000", "wbps": "20000000"},
		},
		{
			name:        "missing_device_path",
			limits:      map[string]string{"limits.read": "10MB"},
			missingPath: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			inst, block := issue448Fixture(t, !tt.missingPath)
			recorder := &issue448Logger{}
			dev := issue448NewDisk(inst, "data", issue438Disk("data", tt.limits), recorder)
			if tt.current != nil {
				inst.devices["data"] = tt.current.Clone()
			}

			if !tt.missingPath {
				issue448Placeholder(t, dev)
				other := issue438Disk("other", map[string]string{"limits.write": "20MB"})
				inst.devices["other"] = other
				issue448Placeholder(t, issue448NewDisk(inst, "other", other, recorder))
				inst.ioMax[block] = maps.Clone(tt.before)
			}

			runConf := issue448Stop(t, inst, dev)
			require.Empty(t, recorder.messages)
			require.Empty(t, recorder.contexts)
			if tt.missingPath {
				require.Nil(t, runConf)
				return
			}

			require.NotNil(t, runConf)
			require.Equal(t, []deviceConfig.RunConfigItem(nil), runConf.CGroups)
			require.NoError(t, inst.DeviceEventHandler(runConf))
			require.Equal(t, tt.before, inst.ioMax[block])
		})
	}
}

// TestIssue448DiskStopComputationFails checks that calculation errors preserve detach.
func TestIssue448DiskStopComputationFails(t *testing.T) {
	tests := []struct {
		name        string
		oldRead     string
		current     deviceConfig.Devices
		mounted     []string
		missingName string
		before      map[string]string
		wantError   string
	}{
		{
			name:      "remaining_limited_placeholder",
			oldRead:   "10MB",
			current:   deviceConfig.Devices{"other": issue438Disk("other", map[string]string{"limits.write": "20MB"})},
			mounted:   []string{"other"},
			before:    map[string]string{"rbps": "10000000", "wbps": "20000000"},
			wantError: "Invalid block device \"tmpfs\"",
		},
		{
			name:        "required_added_disk_missing",
			oldRead:     "10MB",
			current:     deviceConfig.Devices{"added": issue438Disk("added", nil)},
			missingName: "added",
			before:      map[string]string{"rbps": "10000000"},
		},
		{
			name:        "replacement_changed_path",
			oldRead:     "10MB",
			current:     deviceConfig.Devices{"data": issue438Disk("data", map[string]string{"path": "/mnt/other", "required": "true"})},
			missingName: "data",
			before:      map[string]string{"rbps": "10000000"},
		},
		{
			name:      "malformed_removed_limits",
			oldRead:   "bogus",
			before:    map[string]string{"rbps": "10000000"},
			wantError: "Invalid value: bogus",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			inst, block := issue448Fixture(t, true)
			recorder := &issue448Logger{}
			dev := issue448NewDisk(inst, "data", issue438Disk("data", map[string]string{"limits.read": tt.oldRead}), recorder)
			issue448Placeholder(t, dev)
			for name, config := range tt.current {
				inst.devices[name] = config.Clone()
			}

			for _, name := range tt.mounted {
				issue448Placeholder(t, issue448NewDisk(inst, name, inst.devices[name], recorder))
			}

			wantError := tt.wantError
			if tt.missingName != "" {
				missingPath := dev.getDevicePath(tt.missingName, inst.devices[tt.missingName])
				wantError = fmt.Sprintf("Block device path doesn't exist %q", missingPath)
			}

			inst.ioMax[block] = maps.Clone(tt.before)
			runConf := issue448Stop(t, inst, dev)
			require.NotNil(t, runConf)
			require.Equal(t, []deviceConfig.RunConfigItem(nil), runConf.CGroups)
			require.NoError(t, inst.DeviceEventHandler(runConf))
			require.Equal(t, tt.before, inst.ioMax[block])
			require.Equal(t, []string{"Failed to recompute disk I/O limits after removal"}, recorder.messages)
			require.Len(t, recorder.contexts, 1)
			warningErr, ok := recorder.contexts[0]["err"].(error)
			require.True(t, ok)
			require.EqualError(t, warningErr, wantError)
		})
	}
}
