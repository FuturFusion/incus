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

		if strings.HasSuffix(key, ".hwaddr") {
			return true
		}
	}

	return false
}
