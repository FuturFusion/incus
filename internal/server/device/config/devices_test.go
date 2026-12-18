package config

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestSortableDevices(t *testing.T) {
	devices := Devices{
		"a-unix1":       Device{"type": "unix"},
		"a-unix2":       Device{"type": "unix"},
		"b-disk1":       Device{"type": "disk", "path": "/foo/bar"},
		"b-disk2":       Device{"type": "disk", "path": "/foo"},
		"b-disk3":       Device{"type": "disk", "path": "/"},
		"z-nic-nested1": Device{"type": "nic", "nested": "foo1"},
		"z-nic-nested2": Device{"type": "nic", "nested": "foo2"},
		"z-nic1":        Device{"type": "nic"},
		"z-nic2":        Device{"type": "nic"},
	}

	expectedSorted := DevicesSortable{
		DeviceNamed{Name: "z-nic1", Config: Device{"type": "nic"}},
		DeviceNamed{Name: "z-nic2", Config: Device{"type": "nic"}},
		DeviceNamed{Name: "z-nic-nested1", Config: Device{"type": "nic", "nested": "foo1"}},
		DeviceNamed{Name: "z-nic-nested2", Config: Device{"type": "nic", "nested": "foo2"}},
		DeviceNamed{Name: "b-disk3", Config: Device{"type": "disk", "path": "/"}},
		DeviceNamed{Name: "b-disk2", Config: Device{"type": "disk", "path": "/foo"}},
		DeviceNamed{Name: "b-disk1", Config: Device{"type": "disk", "path": "/foo/bar"}},
		DeviceNamed{Name: "a-unix1", Config: Device{"type": "unix"}},
		DeviceNamed{Name: "a-unix2", Config: Device{"type": "unix"}},
	}

	result := devices.Sorted()
	assert.Equal(t, expectedSorted, result)

	expectedReversed := DevicesSortable{
		DeviceNamed{Name: "a-unix2", Config: Device{"type": "unix"}},
		DeviceNamed{Name: "a-unix1", Config: Device{"type": "unix"}},
		DeviceNamed{Name: "b-disk1", Config: Device{"type": "disk", "path": "/foo/bar"}},
		DeviceNamed{Name: "b-disk2", Config: Device{"type": "disk", "path": "/foo"}},
		DeviceNamed{Name: "b-disk3", Config: Device{"type": "disk", "path": "/"}},
		DeviceNamed{Name: "z-nic-nested2", Config: Device{"type": "nic", "nested": "foo2"}},
		DeviceNamed{Name: "z-nic-nested1", Config: Device{"type": "nic", "nested": "foo1"}},
		DeviceNamed{Name: "z-nic2", Config: Device{"type": "nic"}},
		DeviceNamed{Name: "z-nic1", Config: Device{"type": "nic"}},
	}

	result = devices.Reversed()
	assert.Equal(t, expectedReversed, result)
}

// TestDevicesUpdateUserKeys checks that user.* keys alone never make Update remove and re-add a device.
func TestDevicesUpdateUserKeys(t *testing.T) {
	nic := Device{"type": "nic", "nictype": "bridged", "parent": "br0"}
	with := func(kv ...string) Devices {
		dev := nic.Clone()
		for i := 0; i < len(kv); i += 2 {
			dev[kv[i]] = kv[i+1]
		}

		return Devices{"eth0": dev}
	}

	noFields := func(Device, Device) []string { return nil }
	limitsField := func(Device, Device) []string { return []string{"limits.max"} }

	tests := []struct {
		name         string
		before       Devices
		after        Devices
		updateFields func(Device, Device) []string
		removed      bool
		added        bool
		updated      bool
		keys         []string
	}{
		{name: "remove user key", before: with("user.note", "a"), after: with(), updated: true, keys: []string{"user.note"}},
		{name: "remove one of two user keys", before: with("user.a", "1", "user.b", "2"), after: with("user.a", "1"), updated: true, keys: []string{"user.b"}},
		{name: "remove user key with updatable change", before: with("user.note", "a"), after: with("limits.max", "10Mbit"), updateFields: limitsField, updated: true, keys: []string{"limits.max", "user.note"}},
		{name: "add user key", before: with(), after: with("user.note", "a"), updated: true, keys: []string{"user.note"}},
		{name: "change user key", before: with("user.note", "a"), after: with("user.note", "b"), updated: true, keys: []string{"user.note", "user.note"}},
		{name: "change user key without updatable fields", before: with("user.note", "a"), after: with("user.note", "b"), updateFields: noFields, updated: true, keys: []string{"user.note", "user.note"}},
		{name: "change user key with other change", before: with("user.note", "a"), after: with("user.note", "b", "mtu", "1500"), updateFields: noFields, removed: true, added: true, keys: []string{"user.note", "user.note", "mtu"}},
		{name: "change userish key", before: with("userish.note", "a"), after: with("userish.note", "b"), removed: true, added: true, keys: []string{"userish.note", "userish.note"}},
		{name: "remove user key and other key", before: with("user.note", "a", "mtu", "1500"), after: with(), updateFields: limitsField, removed: true, added: true, keys: []string{"user.note", "mtu"}},
		{name: "new device", before: Devices{}, after: with(), added: true, keys: []string{"type", "nictype", "parent"}},
		{name: "removed device", before: with(), after: Devices{}, removed: true},
		{name: "unchanged device", before: with("user.note", "a"), after: with("user.note", "a")},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			before := tc.before.Clone()
			after := tc.after.Clone()
			removed, added, updated, keys := before.Update(after, tc.updateFields)

			want := func(set bool, devices Devices) Devices {
				if !set {
					return Devices{}
				}

				return Devices{"eth0": devices["eth0"]}
			}

			assert.Equal(t, want(tc.removed, tc.before), removed)
			assert.Equal(t, want(tc.added, tc.after), added)
			assert.Equal(t, want(tc.updated, tc.after), updated)
			assert.ElementsMatch(t, tc.keys, keys)
			assert.Equal(t, tc.before, before)
			assert.Equal(t, tc.after, after)
		})
	}
}
