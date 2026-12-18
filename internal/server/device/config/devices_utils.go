package config

import (
	"strings"
)

// deviceEquals checks for any difference and addition/removal of properties.
func deviceEquals(old Device, d Device) bool {
	for k := range d {
		if d[k] != old[k] {
			return false
		}
	}

	for k := range old {
		if d[k] != old[k] {
			return false
		}
	}

	return true
}

// deviceEqualsDiffKeys checks for any difference and addition/removal of properties and returns a list of changes.
func deviceEqualsDiffKeys(old Device, d Device) []string {
	keys := []string{}

	for k := range d {
		if d[k] != old[k] {
			keys = append(keys, k)
		}
	}

	for k := range old {
		if d[k] != old[k] {
			keys = append(keys, k)
		}
	}

	return keys
}

// EqualsExceptUserKeys returns whether two device configs are equal, ignoring user.* keys.
func (device Device) EqualsExceptUserKeys(other Device) bool {
	for k := range device {
		if !strings.HasPrefix(k, "user.") && device[k] != other[k] {
			return false
		}
	}

	for k := range other {
		if !strings.HasPrefix(k, "user.") && device[k] != other[k] {
			return false
		}
	}

	return true
}
