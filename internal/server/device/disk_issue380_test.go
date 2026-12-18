package device

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/require"

	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/state"
	"github.com/lxc/incus/v7/internal/server/sys"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/logger"
	"github.com/lxc/incus/v7/shared/units"
)

// issue380TestInstance is a VM that records the device events it gets.
type issue380TestInstance struct {
	instance.Instance

	devices      deviceConfig.Devices
	running      bool
	rejectResize bool
	eventErr     error
	events       []deviceConfig.RunConfig
}

// Name returns the instance name.
func (i *issue380TestInstance) Name() string {
	return "v1"
}

// Project returns the default project.
func (i *issue380TestInstance) Project() api.Project {
	return api.Project{Name: api.ProjectDefaultName}
}

// Type returns the VM type.
func (i *issue380TestInstance) Type() instancetype.Type {
	return instancetype.VM
}

// IsRunning returns the configured running state.
func (i *issue380TestInstance) IsRunning() bool {
	return i.running
}

// ExpandedDevices returns the current devices.
func (i *issue380TestInstance) ExpandedDevices() deviceConfig.Devices {
	return i.devices
}

// StoragePool returns the pool of the root disk.
func (i *issue380TestInstance) StoragePool() (string, error) {
	return "pool1", nil
}

// DeviceEventHandler records each event and fails a resize when told to.
func (i *issue380TestInstance) DeviceEventHandler(runConf *deviceConfig.RunConfig) error {
	i.events = append(i.events, *runConf)

	for _, mount := range runConf.Mounts {
		if mount.Size <= 0 {
			continue
		}

		if i.rejectResize {
			return errors.New("unexpected root resize notification")
		}

		if i.eventErr != nil {
			return i.eventErr
		}
	}

	return nil
}

// TestDiskUpdateRootSizeNotification checks that a running VM is only told to resize its root disk when the root size changes.
func TestDiskUpdateRootSizeNotification(t *testing.T) {
	limits, err := diskParseLimits(deviceConfig.Device{})
	require.NoError(t, err)

	limitsEvent := deviceConfig.RunConfig{
		Mounts: []deviceConfig.MountEntryItem{
			{
				DevName: "root",
				Limits:  limits.toDeviceLimits(),
			},
		},
	}

	sizeEvent := func(size int64) deviceConfig.RunConfig {
		return deviceConfig.RunConfig{
			Mounts: []deviceConfig.MountEntryItem{
				{
					DevName: "root",
					Size:    size,
				},
			},
		}
	}

	rootDevice := func(size, stateSize string) deviceConfig.Device {
		return deviceConfig.Device{
			"type":       "disk",
			"path":       "/",
			"pool":       "pool1",
			"size":       size,
			"size.state": stateSize,
		}
	}

	notificationErr := errors.New("test size notification failure")
	_, invalidSizeErr := units.ParseByteSizeString("not-a-size")
	require.Error(t, invalidSizeErr)

	tests := []struct {
		name         string
		oldSize      string
		newSize      string
		stateChanged bool
		stopped      bool
		oldRootName  string
		reload       bool
		rejectResize bool
		eventErr     error
		wantErr      string
		wantEvents   []deviceConfig.RunConfig
	}{
		{
			name:         "decimal_state_only",
			oldSize:      "20GB",
			newSize:      "20GB",
			stateChanged: true,
			rejectResize: true,
			wantEvents:   []deviceConfig.RunConfig{limitsEvent},
		},
		{
			name:         "aligned_state_only",
			oldSize:      "20GiB",
			newSize:      "20GiB",
			stateChanged: true,
			rejectResize: true,
			wantEvents:   []deviceConfig.RunConfig{limitsEvent},
		},
		{
			name:         "equivalent_spelling",
			oldSize:      "20GB",
			newSize:      "20000MB",
			rejectResize: true,
			wantEvents:   []deviceConfig.RunConfig{limitsEvent},
		},
		{
			name:         "equivalent_spelling_plus_state",
			oldSize:      "20GB",
			newSize:      "20000MB",
			stateChanged: true,
			rejectResize: true,
			wantEvents:   []deviceConfig.RunConfig{limitsEvent},
		},
		{
			name:        "root_growth_with_old_root_name",
			oldSize:     "20GB",
			newSize:     "21GB",
			oldRootName: "old-root",
			wantEvents:  []deviceConfig.RunConfig{sizeEvent(21000000000), limitsEvent},
		},
		{
			name:         "both_sizes_change",
			oldSize:      "20GB",
			newSize:      "21GB",
			stateChanged: true,
			wantEvents:   []deviceConfig.RunConfig{sizeEvent(21000000000), limitsEvent},
		},
		{
			name:         "stopped_state_only",
			oldSize:      "20GB",
			newSize:      "20GB",
			stateChanged: true,
			stopped:      true,
			rejectResize: true,
		},
		{
			name:       "notification_error",
			oldSize:    "20GB",
			newSize:    "21GB",
			eventErr:   notificationErr,
			wantErr:    notificationErr.Error(),
			wantEvents: []deviceConfig.RunConfig{sizeEvent(21000000000)},
		},
		{
			name:       "unparsable_old_size",
			oldSize:    "not-a-size",
			newSize:    "20GB",
			wantEvents: []deviceConfig.RunConfig{sizeEvent(20000000000), limitsEvent},
		},
		{
			name:       "previously_unspecified_size",
			oldSize:    "",
			newSize:    "20GB",
			wantEvents: []deviceConfig.RunConfig{sizeEvent(20000000000), limitsEvent},
		},
		{
			name:         "clear_explicit_size",
			oldSize:      "20GB",
			newSize:      "",
			rejectResize: true,
			wantEvents:   []deviceConfig.RunConfig{sizeEvent(0), limitsEvent},
		},
		{
			name:         "reload_style_arguments",
			oldSize:      "20GB",
			newSize:      "20GB",
			reload:       true,
			rejectResize: true,
			wantEvents:   []deviceConfig.RunConfig{limitsEvent},
		},
		{
			name:    "invalid_new_size",
			oldSize: "20GB",
			newSize: "not-a-size",
			wantErr: invalidSizeErr.Error(),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			stateSize := "1GiB"
			if tt.stateChanged {
				stateSize = "2GiB"
			}

			oldRootName := tt.oldRootName
			if oldRootName == "" {
				oldRootName = "root"
			}

			oldRoot := rootDevice(tt.oldSize, "1GiB")
			newRoot := rootDevice(tt.newSize, stateSize)
			currentDevices := deviceConfig.Devices{"root": newRoot}
			oldDevices := deviceConfig.Devices{oldRootName: oldRoot}
			if tt.reload {
				oldDevices = currentDevices
			}

			running := !tt.stopped
			inst := &issue380TestInstance{
				devices:      currentDevices,
				running:      running,
				rejectResize: tt.rejectResize,
				eventErr:     tt.eventErr,
			}

			d := &disk{
				deviceCommon: deviceCommon{
					logger: logger.Log,
					inst:   inst,
					name:   "root",
					config: newRoot,
					state:  &state.State{OS: &sys.OS{MockMode: true}},
					volatileGet: func() map[string]string {
						return map[string]string{}
					},
					volatileSet: func(map[string]string) error {
						return nil
					},
				},
			}

			err := d.Update(oldDevices, running)
			if tt.wantErr != "" {
				require.EqualError(t, err, tt.wantErr)
			} else {
				require.NoError(t, err)
			}

			if tt.eventErr != nil {
				require.ErrorIs(t, err, tt.eventErr)
			}

			require.Equal(t, tt.wantEvents, inst.events)
		})
	}
}
