package main

import (
	"maps"

	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/shared/api"
)

// issue399Fake serves the instance state that checkSameRecordMoveOverrides reads.
type issue399Fake struct {
	instance.Instance

	config   map[string]string
	local    deviceConfig.Devices
	expanded deviceConfig.Devices
	profiles []api.Profile
}

// LocalConfig returns the fake's local config.
func (f *issue399Fake) LocalConfig() map[string]string {
	return f.config
}

// LocalDevices returns the fake's local devices.
func (f *issue399Fake) LocalDevices() deviceConfig.Devices {
	return f.local
}

// ExpandedDevices returns the fake's expanded devices.
func (f *issue399Fake) ExpandedDevices() deviceConfig.Devices {
	return f.expanded
}

// Profiles returns the fake's profiles.
func (f *issue399Fake) Profiles() []api.Profile {
	return f.profiles
}

// TestIssue399OverridePolicy checks the rules of checkSameRecordMoveOverrides, online and for the offline relocation.
func (s *instanceMoveTestSuite) TestIssue399OverridePolicy() {
	root := map[string]string{"type": "disk", "path": "/", "pool": "p1", "size": "8GiB"}
	dep := map[string]string{"type": "disk", "pool": "p1", "source": "v1", "path": "/dep", "dependent": "true"}
	nic := map[string]string{"type": "nic", "network": "net1"}
	none := map[string]string{"type": "none"}
	disk := map[string]string{"type": "disk", "pool": "p1", "source": "v3", "path": "/disk"}

	newFake := func() *issue399Fake {
		local := deviceConfig.Devices{"root": maps.Clone(root), "dep": maps.Clone(dep), "gone": maps.Clone(none), "disk": maps.Clone(disk)}
		expanded := deviceConfig.Devices{"root": maps.Clone(root), "dep": maps.Clone(dep), "gone": maps.Clone(none), "disk": maps.Clone(disk), "eth0": maps.Clone(nic), "pdep": map[string]string{"type": "disk", "pool": "p1", "source": "v2", "path": "/pdep", "dependent": "true"}}

		return &issue399Fake{config: map[string]string{"user.keep": "1"}, local: local, expanded: expanded, profiles: []api.Profile{{Name: "a"}, {Name: "b"}}}
	}

	with := func(dev map[string]string, key string, value string) map[string]string {
		clone := maps.Clone(dev)
		clone[key] = value

		return clone
	}

	without := func(dev map[string]string, key string) map[string]string {
		clone := maps.Clone(dev)
		delete(clone, key)

		return clone
	}

	online := "moving an instance to another cluster member in the same project"
	offline := "relocating an instance from an offline cluster member"

	tests := []struct {
		name    string
		offline bool
		req     api.InstancePost
		refusal string // The expected error fragment, empty when accepted.
	}{
		{name: "config-noop", req: api.InstancePost{Config: map[string]string{"user.keep": "1"}}},
		{name: "config-absent-empty", req: api.InstancePost{Config: map[string]string{"user.other": ""}}, refusal: `config key "user.other" when ` + online},
		{name: "profiles-noop", req: api.InstancePost{Profiles: []string{"a", "b"}}},
		{name: "profiles-reordered", req: api.InstancePost{Profiles: []string{"b", "a"}}, refusal: "the profiles when " + online},
		{name: "profiles-empty", req: api.InstancePost{Profiles: []string{}}, refusal: "the profiles when " + online},
		{name: "inherited-restated", req: api.InstancePost{Devices: map[string]map[string]string{"eth0": nic}}, refusal: `device "eth0" when ` + online},
		{name: "none-noop", req: api.InstancePost{Devices: map[string]map[string]string{"gone": none}}},
		{name: "new-empty", req: api.InstancePost{Devices: map[string]map[string]string{"new": {}}}, refusal: `device "new" when ` + online},
		{name: "none-new", req: api.InstancePost{Devices: map[string]map[string]string{"new": none}}, refusal: `device "new" when ` + online},
		{name: "root-noop", req: api.InstancePost{Devices: map[string]map[string]string{"root": root}}},
		{name: "root-pool-without-move-pool", req: api.InstancePost{Devices: map[string]map[string]string{"root": with(root, "pool", "p2")}}, refusal: `device "root" when ` + online},
		{name: "root-pool-with-move-pool", req: api.InstancePost{Pool: "p2", Devices: map[string]map[string]string{"root": with(root, "pool", "p3")}}},
		{name: "root-key-added", req: api.InstancePost{Pool: "p2", Devices: map[string]map[string]string{"root": with(root, "limits.read", "10MB")}}, refusal: `device "root" when ` + online},
		{name: "root-key-removed", req: api.InstancePost{Pool: "p2", Devices: map[string]map[string]string{"root": without(root, "size")}}, refusal: `device "root" when ` + online},
		{name: "root-pool-omitted", req: api.InstancePost{Pool: "p2", Devices: map[string]map[string]string{"root": without(root, "pool")}}},
		{name: "root-type-changed", req: api.InstancePost{Pool: "p2", Devices: map[string]map[string]string{"root": none}}, refusal: `device "root" when ` + online},
		{name: "dependent-changed", req: api.InstancePost{Devices: map[string]map[string]string{"dep": with(with(dep, "pool", "p2"), "limits.read", "10MB")}}},
		{name: "dependent-key-removed", req: api.InstancePost{Devices: map[string]map[string]string{"dep": without(dep, "source")}}, refusal: `device "dep" when ` + online},
		{name: "dependent-ineligible", req: api.InstancePost{Devices: map[string]map[string]string{"dep": with(dep, "dependent", "false")}}, refusal: `device "dep" when ` + online},
		{name: "dependent-profile-only", req: api.InstancePost{Devices: map[string]map[string]string{"pdep": with(dep, "source", "v2")}}, refusal: `device "pdep" when ` + online},
		{name: "nonroot-pool-only", req: api.InstancePost{Pool: "p2", Devices: map[string]map[string]string{"disk": with(disk, "pool", "p2")}}, refusal: `device "disk" when ` + online},
		{name: "dependent-made", req: api.InstancePost{Devices: map[string]map[string]string{"disk": with(disk, "dependent", "true")}}, refusal: `device "disk" when ` + online},
		{name: "offline-config-noop", offline: true, req: api.InstancePost{Config: map[string]string{"user.keep": "1"}, Devices: map[string]map[string]string{"root": root}}},
		{name: "offline-config", offline: true, req: api.InstancePost{Config: map[string]string{"user.keep": "2"}}, refusal: `config key "user.keep" when ` + offline + "; change it after the move"},
		{name: "offline-root-pool", offline: true, req: api.InstancePost{Pool: "p2", Devices: map[string]map[string]string{"root": with(root, "pool", "p2")}}, refusal: `device "root" when ` + offline},
		{name: "offline-dependent", offline: true, req: api.InstancePost{Devices: map[string]map[string]string{"dep": with(dep, "limits.read", "10MB")}}, refusal: `device "dep" when ` + offline},
	}

	for _, test := range tests {
		inst := newFake()
		sent := issue399CloneRequest(test.req)

		err := checkSameRecordMoveOverrides(inst, test.req, test.offline)
		if test.refusal == "" {
			s.NoError(err, test.name)
		} else {
			s.ErrorContains(err, "Can't change "+test.refusal, test.name)
		}

		s.Equal(newFake(), inst, test.name)
		s.Equal(sent, test.req, test.name)
	}
}
