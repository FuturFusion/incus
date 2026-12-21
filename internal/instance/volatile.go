package instance

import (
	"slices"
	"strings"

	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/util"
)

// IsVolatileConfigRestricted returns whether the project restricts setting volatile.* keys.
func IsVolatileConfigRestricted(project api.Project, instanceType api.InstanceType) bool {
	if util.IsFalseOrEmpty(project.Config["restricted"]) {
		return false
	}

	var restrictedLowLevel string
	switch instanceType {
	case api.InstanceTypeContainer:
		restrictedLowLevel = "restricted.containers.lowlevel"
	case api.InstanceTypeVM:
		restrictedLowLevel = "restricted.virtual-machines.lowlevel"
	}

	return project.Config[restrictedLowLevel] != "allow"
}

// IsSafeVolatileKey returns whether a volatile.* key may be set in restricted projects.
func IsSafeVolatileKey(key string) bool {
	if slices.Contains([]string{"volatile.apply_template", "volatile.base_image", "volatile.last_state.power", "volatile.selinux.context"}, key) {
		return true
	}

	// The guest already sets its own RTC correction through RTC_CHANGE.
	if IsVMRTCKey(key) {
		return true
	}

	if strings.HasPrefix(key, ConfigVolatilePrefix) {
		if strings.HasSuffix(key, ".apply_quota") {
			return true
		}

		// Not the MAC addresses that the host's devices get back.
		if strings.HasSuffix(key, ".hwaddr") && IsVolatileIdentityKey(key) {
			return true
		}
	}

	return false
}

// IsVolatileIdentityKey returns whether a volatile.* key identifies the instance to its guest or on the network.
func IsVolatileIdentityKey(key string) bool {
	if slices.Contains([]string{"volatile.uuid", "volatile.cloud-init.instance-id"}, key) {
		return true
	}

	// The MAC addresses in <device>.last_state.* belong to the host's devices.
	deviceKey, ok := strings.CutPrefix(key, ConfigVolatilePrefix)

	return ok && strings.HasSuffix(deviceKey, ".hwaddr") && !strings.Contains(deviceKey, ".last_state.")
}

// IsVolatileInstanceKey returns whether a volatile.* key only holds for the instance it was recorded on, not for another one with the same data.
func IsVolatileInstanceKey(key string) bool {
	if IsVolatileIdentityKey(key) || slices.Contains([]string{"volatile.last_state.power", "volatile.vsock_id"}, key) {
		return true
	}

	// The host side of the devices, unlike the instance's own volatile.last_state.* keys.
	deviceKey, ok := strings.CutPrefix(key, ConfigVolatilePrefix)

	return ok && (strings.HasSuffix(deviceKey, ".host_name") || strings.Contains(deviceKey, ".last_state."))
}
