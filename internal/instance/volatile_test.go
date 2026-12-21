package instance

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/shared/api"
)

// TestIsVolatileConfigRestricted checks project restrictions for each instance type.
func TestIsVolatileConfigRestricted(t *testing.T) {
	instanceTypes := []struct {
		name          string
		value         api.InstanceType
		lowlevel      string
		otherLowlevel string
	}{
		{
			name:          "container",
			value:         api.InstanceTypeContainer,
			lowlevel:      "restricted.containers.lowlevel",
			otherLowlevel: "restricted.virtual-machines.lowlevel",
		},
		{
			name:          "vm",
			value:         api.InstanceTypeVM,
			lowlevel:      "restricted.virtual-machines.lowlevel",
			otherLowlevel: "restricted.containers.lowlevel",
		},
	}

	tests := []struct {
		name          string
		restricted    string
		lowlevel      string
		otherLowlevel string
		want          bool
	}{
		{"unrestricted-unset", "", "", "", false},
		{"unrestricted-block", "", "block", "", false},
		{"unrestricted-allow", "", "allow", "", false},
		{"false-unset", "false", "", "", false},
		{"false-block", "false", "block", "", false},
		{"false-allow", "false", "allow", "", false},
		{"restricted-unset", "true", "", "", true},
		{"restricted-block", "true", "block", "", true},
		{"restricted-allow", "true", "allow", "", false},
		{"other-type-allow", "true", "", "allow", true},
		{"block-other-type-allow", "true", "block", "allow", true},
	}

	for _, instanceType := range instanceTypes {
		t.Run(instanceType.name, func(t *testing.T) {
			for _, tt := range tests {
				t.Run(tt.name, func(t *testing.T) {
					config := api.ConfigMap{}
					if tt.restricted != "" {
						config["restricted"] = tt.restricted
					}

					if tt.lowlevel != "" {
						config[instanceType.lowlevel] = tt.lowlevel
					}

					if tt.otherLowlevel != "" {
						config[instanceType.otherLowlevel] = tt.otherLowlevel
					}

					project := api.Project{ProjectPut: api.ProjectPut{Config: config}}
					require.Equal(t, tt.want, IsVolatileConfigRestricted(project, instanceType.value))
				})
			}
		})
	}
}

// TestVolatileInstanceKeys checks which keys an import next to the original drops, and which of them a restore keeps.
func TestVolatileInstanceKeys(t *testing.T) {
	for _, tt := range []struct {
		key      string
		identity bool
		instance bool
	}{
		{"volatile.uuid", true, true},
		{"volatile.cloud-init.instance-id", true, true},
		{"volatile.eth0.hwaddr", true, true},
		{"volatile.eth0.100.hwaddr", true, true},
		{"volatile.last_state.hwaddr", true, true}, // Of a device named last_state.
		{"volatile.eth0.last_state.hwaddr", false, true},
		{"volatile.eth0.last_state.vf.hwaddr", false, true},
		{"volatile.eth0.last_state.created", false, true},
		{"volatile.eth0.host_name", false, true},
		{"volatile.eth0.failover.host_name", false, true},
		{"volatile.last_state.power", false, true},
		{"volatile.vsock_id", false, true},
		{"volatile.last_state.idmap", false, false},
		{"volatile.last_state.ready", false, false},
		{"volatile.eth0.name", false, false},
		{"volatile.root.apply_quota", false, false},
		{"volatile.apply_template", false, false},
		{"volatile.vm.boot_state", false, false},
		{"user.eth0.hwaddr", false, false},
		{"user.eth0.host_name", false, false},
	} {
		t.Run(tt.key, func(t *testing.T) {
			require.Equal(t, tt.identity, IsVolatileIdentityKey(tt.key), "identity")
			require.Equal(t, tt.instance, IsVolatileInstanceKey(tt.key), "instance")
		})
	}
}

// TestIsSafeVolatileKey checks which volatile keys a restricted project may set.
func TestIsSafeVolatileKey(t *testing.T) {
	for key, want := range map[string]bool{
		"volatile.eth0.hwaddr":               true,
		"volatile.eth0.100.hwaddr":           true,
		"volatile.last_state.hwaddr":         true, // Of a device named last_state.
		"volatile.root.apply_quota":          true,
		"volatile.eth0.last_state.hwaddr":    false, // Set on the host's interface.
		"volatile.eth0.last_state.vf.hwaddr": false,
		"volatile.eth0.host_name":            false,
		"volatile.uuid":                      false,
	} {
		require.Equal(t, want, IsSafeVolatileKey(key), key)
	}
}

// TestVolatileMACAddress checks the values of the volatile keys with a MAC address.
func TestVolatileMACAddress(t *testing.T) {
	infiniband := "80:00:00:48:fe:80:00:00:00:00:00:00:00:02:c9:03:00:00:00:01"

	// The validator must not depend on the order in which the keys are looked up.
	for range 50 {
		for _, key := range []string{"volatile.eth0.hwaddr", "volatile.last_state.hwaddr"} { // A device can be named last_state.
			validator, err := ConfigKeyChecker(key, api.InstanceTypeAny)
			require.NoError(t, err)

			for _, value := range []string{"", "10:66:6a:00:00:01", "10:66:6A:00:00:01", infiniband} {
				require.NoError(t, validator(value), value)
			}

			for _, value := range []string{"a:b:c:d:e:zz", "10:66:6a:00:00:01\n10:66:6a:00:00:02,10.0.0.9", "10:66:6a:00:00:01,10.0.0.9", "x"} {
				require.Error(t, validator(value), value)
			}
		}

		// What the host's interface had before, such as the 4 bytes of a tunnel.
		validator, err := ConfigKeyChecker("volatile.eth0.last_state.hwaddr", api.InstanceTypeAny)
		require.NoError(t, err)
		require.NoError(t, validator("c0:00:02:01"))
	}
}
