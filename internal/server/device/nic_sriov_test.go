package device

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
)

// TestNICSRIOVUpdate checks boot priority updates and the shared update fallback.
func TestNICSRIOVUpdate(t *testing.T) {
	base := deviceConfig.Device{"type": "nic", "nictype": "sriov", "parent": "eth0", "name": "eth0"}
	withPriority := func(priority string) deviceConfig.Device {
		conf := base.Clone()
		if priority != "" {
			conf["boot.priority"] = priority
		}

		return conf
	}

	tests := []struct {
		name   string
		before deviceConfig.Device
		after  deviceConfig.Device
	}{
		{name: "set", before: withPriority(""), after: withPriority("1")},
		{name: "change", before: withPriority("1"), after: withPriority("2")},
		{name: "remove", before: withPriority("2"), after: withPriority("")},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			oldDevices := deviceConfig.Devices{"eth0": tc.before}
			newDevices := deviceConfig.Devices{"eth0": tc.after}
			removed, added, updated, _ := oldDevices.Update(newDevices, func(_, _ deviceConfig.Device) []string {
				oldDev := &nicSRIOV{}
				newDev := &nicSRIOV{}

				return newDev.UpdatableFields(oldDev)
			})
			assert.Empty(t, removed)
			assert.Empty(t, added)
			assert.Equal(t, newDevices, updated)

			d := &nicSRIOV{deviceCommon: deviceCommon{name: "eth0", config: tc.after}}
			err := d.Update(oldDevices, false)
			assert.NoError(t, err, "stopped instance")

			err = d.Update(oldDevices, true)
			assert.NoError(t, err, "running instance")
		})
	}

	t.Run("reload", func(t *testing.T) {
		conf := withPriority("2")
		d := &nicSRIOV{deviceCommon: deviceCommon{name: "eth0", config: conf}}
		err := d.Update(deviceConfig.Devices{"eth0": conf}, true)
		assert.NoError(t, err)
	})

	t.Run("common", func(t *testing.T) {
		d := &deviceCommon{}
		err := d.Update(nil, false)
		require.ErrorIs(t, err, ErrCannotUpdate)

		err = d.Update(nil, true)
		require.ErrorIs(t, err, ErrCannotUpdate)
	})
}
