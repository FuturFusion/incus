package project

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/idmap"
)

func TestParseHostIDMapRange(t *testing.T) {
	for _, mode := range []string{"uid", "gid", "both"} {
		var isUID, isGID bool
		switch mode {
		case "uid":
			isUID = true
		case "gid":
			isGID = true
		case "both":
			isUID = true
			isGID = true
		}

		idmaps, err := parseHostIDMapRange(isUID, isGID, "foo")
		assert.NotErrorIs(t, err, nil)
		assert.Nil(t, idmaps)

		idmaps, err = parseHostIDMapRange(isUID, isGID, "1000")
		expected := []idmap.Entry{
			{
				IsUID:    isUID,
				IsGID:    isGID,
				HostID:   1000,
				MapRange: 1,
				NSID:     -1,
			},
		}

		assert.ErrorIs(t, err, nil)
		assert.Equal(t, idmaps, expected)

		idmaps, err = parseHostIDMapRange(isUID, isGID, "1000-1001")
		expected = []idmap.Entry{
			{
				IsUID:    isUID,
				IsGID:    isGID,
				HostID:   1000,
				MapRange: 2,
				NSID:     -1,
			},
		}

		assert.ErrorIs(t, err, nil)
		assert.Equal(t, idmaps, expected)

		idmaps, err = parseHostIDMapRange(isUID, isGID, "1000-1001,1002")
		expected = []idmap.Entry{
			{
				IsUID:    isUID,
				IsGID:    isGID,
				HostID:   1000,
				MapRange: 2,
				NSID:     -1,
			},
			{
				IsUID:    isUID,
				IsGID:    isGID,
				HostID:   1002,
				MapRange: 1,
				NSID:     -1,
			},
		}

		assert.ErrorIs(t, err, nil)
		assert.Equal(t, idmaps, expected)
	}
}

// restrictedVMProject is a project that restricts the volatile.* keys of VMs.
var restrictedVMProject = api.Project{
	Name: "p1",
	ProjectPut: api.ProjectPut{
		Config: map[string]string{"restricted": "true", "restricted.virtual-machines.lowlevel": "block"},
	},
}

// The RTC correction of a VM is a safe volatile key: a copy keeps it and a restricted user may set or change it.
func TestCheckRestrictionsOnVolatileConfigRTC(t *testing.T) {
	for _, keepVMState := range []bool{false, true} {
		t.Run(fmt.Sprintf("strip keepVMState=%v", keepVMState), func(t *testing.T) {
			config := map[string]string{
				"volatile.vm.rtc_adjustment":       "18000",
				"volatile.vm.rtc_offset":           "-60",
				"volatile.vm.rtc_adjustment.extra": "1",
				"volatile.uuid":                    "uuid",
				"volatile.vsock_id":                "42",
				"volatile.base_image":              "image",
				"volatile.eth0.hwaddr":             "00:16:3e:00:00:01",
				"volatile.vm.boot_state":           "state",
				"volatile.vm.definition":           "pc-q35",
				"volatile.vm.hotplug.memory":       "1",
				"user.test":                        "value",
			}

			expected := map[string]string{
				"volatile.vm.rtc_adjustment": "18000",
				"volatile.vm.rtc_offset":     "-60",
				"volatile.base_image":        "image",
				"volatile.eth0.hwaddr":       "00:16:3e:00:00:01",
				"user.test":                  "value",
			}

			if keepVMState {
				expected["volatile.vm.boot_state"] = "state"
				expected["volatile.vm.definition"] = "pc-q35"
				expected["volatile.vm.hotplug.memory"] = "1"
			}

			err := checkRestrictionsOnVolatileConfig(restrictedVMProject, instancetype.VM, "v1", config, nil, true, keepVMState)
			require.NoError(t, err)
			assert.Equal(t, expected, config)
		})
	}

	t.Run("set RTC keys", func(t *testing.T) {
		config := map[string]string{"volatile.vm.rtc_adjustment": "18000", "volatile.vm.rtc_offset": "-60"}
		err := checkRestrictionsOnVolatileConfig(restrictedVMProject, instancetype.VM, "v1", config, map[string]string{}, false, false)
		assert.NoError(t, err)
	})

	t.Run("change RTC keys", func(t *testing.T) {
		config := map[string]string{"volatile.vm.rtc_adjustment": "18000", "volatile.vm.rtc_offset": "-60"}
		current := map[string]string{"volatile.vm.rtc_adjustment": "3600", "volatile.vm.rtc_offset": "0"}
		err := checkRestrictionsOnVolatileConfig(restrictedVMProject, instancetype.VM, "v1", config, current, false, false)
		assert.NoError(t, err)
	})

	t.Run("set volatile.uuid", func(t *testing.T) {
		config := map[string]string{"volatile.uuid": "new"}
		err := checkRestrictionsOnVolatileConfig(restrictedVMProject, instancetype.VM, "v1", config, map[string]string{}, false, false)
		assert.ErrorContains(t, err, `Setting "volatile.uuid"`)
	})

	t.Run("change volatile.uuid", func(t *testing.T) {
		config := map[string]string{"volatile.uuid": "new"}
		current := map[string]string{"volatile.uuid": "old"}
		err := checkRestrictionsOnVolatileConfig(restrictedVMProject, instancetype.VM, "v1", config, current, false, false)
		assert.ErrorContains(t, err, `Changing "volatile.uuid"`)
	})

	t.Run("keep volatile.uuid", func(t *testing.T) {
		config := map[string]string{"volatile.uuid": "old"}
		current := map[string]string{"volatile.uuid": "old"}
		err := checkRestrictionsOnVolatileConfig(restrictedVMProject, instancetype.VM, "v1", config, current, false, false)
		assert.NoError(t, err)
	})
}

// A snapshot restore in a restricted project keeps the snapshot's RTC correction.
func TestRestoreRestrictedVolatileConfigRTC(t *testing.T) {
	tests := []struct {
		name    string
		current map[string]string
	}{
		{
			name:    "different current RTC",
			current: map[string]string{"volatile.vm.rtc_adjustment": "3600", "volatile.vm.rtc_offset": "0", "volatile.uuid": "current"},
		},
		{
			name:    "no current RTC",
			current: map[string]string{"volatile.uuid": "current"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			config := map[string]string{
				"volatile.vm.rtc_adjustment": "18000",
				"volatile.vm.rtc_offset":     "-60",
				"volatile.uuid":              "snapshot",
				"volatile.vsock_id":          "42",
				"volatile.last_state.idmap":  "[]",
			}

			restoreRestrictedVolatileConfig(restrictedVMProject, instancetype.VM, config, tt.current)
			assert.Equal(t, map[string]string{
				"volatile.vm.rtc_adjustment": "18000",
				"volatile.vm.rtc_offset":     "-60",
				"volatile.uuid":              "current",
				"volatile.last_state.idmap":  "[]",
			}, config)
		})
	}
}

// A snapshot restore in a restricted project keeps the boot state that the snapshot's saved state was taken with.
func TestRestoreRestrictedVolatileConfigBootState(t *testing.T) {
	for _, current := range []map[string]string{{"volatile.vm.boot_state": "current"}, {}} {
		config := map[string]string{"volatile.vm.boot_state": "snapshot"}
		restoreRestrictedVolatileConfig(restrictedVMProject, instancetype.VM, config, current)
		assert.Equal(t, map[string]string{"volatile.vm.boot_state": "snapshot"}, config)
	}
}
