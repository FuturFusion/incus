package instance

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

// TestIssue668MemoryLimit checks that limits.memory refuses a percentage that isn't above zero, as it refuses other invalid sizes.
func TestIssue668MemoryLimit(t *testing.T) {
	validate := InstanceConfigKeysAny["limits.memory"]

	for _, tc := range []struct {
		value string
		valid bool
	}{
		{value: "", valid: true},
		{value: "1%", valid: true},
		{value: "50%", valid: true},
		{value: "100%", valid: true},
		{value: "150%", valid: true},
		{value: "1GiB", valid: true},
		{value: "0%"},
		{value: "-50%"},
		{value: "-1%"},
		{value: "0"},
		{value: "-1GiB"},
		{value: "abc%"},
	} {
		err := validate(tc.value)
		if tc.valid {
			assert.NoError(t, err, "value %q", tc.value)
		} else {
			assert.Error(t, err, "value %q", tc.value)
		}
	}

	assert.EqualError(t, validate("-50%"), "Memory limit can't be a negative percentage")
	assert.EqualError(t, validate("0%"), "Memory limit can't be 0%")
}
