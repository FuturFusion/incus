package instance

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

// A copy keeps the RTC correction of a VM guest whatever the copy kind, and every other key keeps its rule.
func TestInstanceIncludeWhenCopyingRTC(t *testing.T) {
	for _, mode := range []struct {
		name       string
		remoteCopy bool
		stateful   bool
	}{
		{"local_stateless", false, false},
		{"local_stateful", false, true},
		{"remote_stateless", true, false},
		{"remote_stateful", true, true},
	} {
		t.Run(mode.name, func(t *testing.T) {
			for _, tt := range []struct {
				key  string
				want bool
			}{
				{"volatile.vm.rtc_adjustment", true},
				{"volatile.vm.rtc_offset", true},
				{"limits.cpu", true},
				{"user.test", true},
				{"volatile.base_image", true},
				{"volatile.apply_nvram", true},
				{"volatile.last_state.idmap", !mode.remoteCopy},
				{"volatile.vm.boot_state", mode.stateful},
				{"volatile.vm.definition", mode.stateful},
				{"volatile.vm.hotplug.memory", mode.stateful},
				{"volatile.uuid", false},
				{"volatile.vsock_id", false},
				{"volatile.vm.needs_reset", false},
				{"volatile.vm.rtc_adjustment.extra", false},
			} {
				t.Run(tt.key, func(t *testing.T) {
					assert.Equal(t, tt.want, InstanceIncludeWhenCopying(tt.key, mode.remoteCopy, mode.stateful))
				})
			}
		})
	}
}
