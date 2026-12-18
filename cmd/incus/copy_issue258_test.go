//go:build !windows

package main

import (
	"errors"
	"testing"

	"github.com/spf13/cobra"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	incus "github.com/lxc/incus/v7/client"
	u "github.com/lxc/incus/v7/cmd/incus/usage"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/cliconfig"
)

var errIssue258Refused = errors.New("issue258 request refused")

// issue258Server fakes a server holding "c1" with a local disk and two profile devices, and records the devices it is asked for.
type issue258Server struct {
	incus.InstanceServer

	copyOp  incus.RemoteOperation
	copied  map[string]map[string]string
	updated map[string]map[string]string
	moved   map[string]map[string]string
}

// issue258LocalDevices returns the local devices of "c1".
func issue258LocalDevices() map[string]map[string]string {
	return map[string]map[string]string{
		"data": {"type": "disk", "source": "/srv/data", "path": "/data"},
	}
}

// issue258ExpandedDevices returns the devices of "c1" including the ones its profile supplies.
func issue258ExpandedDevices() map[string]map[string]string {
	devices := issue258LocalDevices()
	devices["eth0"] = map[string]string{"type": "nic", "nictype": "bridged", "parent": "br0", "mtu": "1500"}
	devices["root"] = map[string]string{"type": "disk", "path": "/", "pool": "default"}

	return devices
}

// HasExtension reports every extension as supported.
func (s *issue258Server) HasExtension(string) bool {
	return true
}

// IsClustered reports a standalone server.
func (s *issue258Server) IsClustered() bool {
	return false
}

// GetInstance returns "c1", stopped.
func (s *issue258Server) GetInstance(name string) (*api.Instance, string, error) {
	return &api.Instance{Name: name, Type: "container", Status: api.Stopped.String(), StatusCode: api.Stopped, InstancePut: api.InstancePut{Profiles: []string{"default"}, Config: map[string]string{}, Devices: issue258LocalDevices()}, ExpandedDevices: issue258ExpandedDevices()}, "", nil
}

// GetInstanceSnapshot returns a snapshot of "c1" with the same devices.
func (s *issue258Server) GetInstanceSnapshot(_ string, name string) (*api.InstanceSnapshot, string, error) {
	return &api.InstanceSnapshot{Name: name, Profiles: []string{"default"}, Config: map[string]string{}, Devices: issue258LocalDevices(), ExpandedDevices: issue258ExpandedDevices()}, "", nil
}

// CopyInstance records the devices of the copy and refuses it, unless a copy operation is set.
func (s *issue258Server) CopyInstance(_ incus.InstanceServer, inst api.Instance, _ *incus.InstanceCopyArgs) (incus.RemoteOperation, error) {
	s.copied = inst.Devices
	if s.copyOp != nil {
		return s.copyOp, nil
	}

	return nil, errIssue258Refused
}

// CopyInstanceSnapshot records the devices of the copy and refuses it.
func (s *issue258Server) CopyInstanceSnapshot(_ incus.InstanceServer, _ string, snap api.InstanceSnapshot, _ *incus.InstanceSnapshotCopyArgs) (incus.RemoteOperation, error) {
	s.copied = snap.Devices

	return nil, errIssue258Refused
}

// UpdateInstance records the devices of the update and refuses it.
func (s *issue258Server) UpdateInstance(_ string, inst api.InstancePut, _ string) (incus.Operation, error) {
	s.updated = inst.Devices

	return nil, errIssue258Refused
}

// MigrateInstance records the devices of the move request and refuses it.
func (s *issue258Server) MigrateInstance(_ string, req api.InstancePost) (incus.Operation, error) {
	s.moved = req.Devices

	return nil, errIssue258Refused
}

// issue258Device returns a device of "c1" with the given keys changed.
func issue258Device(expanded bool, name string, changes map[string]string) map[string]string {
	devices := issue258LocalDevices()
	if expanded {
		devices = issue258ExpandedDevices()
	}

	device := devices[name]
	for key, value := range changes {
		device[key] = value
	}

	return device
}

// TestIssue258CopyDeviceOverrides checks that a device override of a copy starts from the device the source has.
func TestIssue258CopyDeviceOverrides(t *testing.T) {
	newDisk := map[string]string{"type": "disk", "path": "/new", "source": "/srv/new"}

	for _, tc := range []struct {
		name     string
		flags    []string
		pool     string
		override string
		want     map[string]string
	}{
		{name: "local-set", flags: []string{"data,path=/srv"}, override: "data", want: issue258Device(false, "data", map[string]string{"path": "/srv"})},
		{name: "profile-set", flags: []string{"eth0,mtu=1400"}, override: "eth0", want: issue258Device(true, "eth0", map[string]string{"mtu": "1400"})},
		{name: "profile-unset", flags: []string{"eth0,mtu="}, override: "eth0", want: issue258Device(true, "eth0", map[string]string{"mtu": ""})},
		{name: "profile-root-size", flags: []string{"root,size=10GiB"}, override: "root", want: issue258Device(true, "root", map[string]string{"size": "10GiB"})},
		{name: "profile-root-size-storage", flags: []string{"root,size=10GiB"}, pool: "p2", override: "root", want: issue258Device(true, "root", map[string]string{"size": "10GiB", "pool": "p2"})},
		{name: "profile-root-pool-storage", flags: []string{"root,pool=p3"}, pool: "p2", override: "root", want: issue258Device(true, "root", map[string]string{"pool": "p3"})},
		{name: "new-device", flags: []string{"new0,type=disk", "new0,path=/new", "new0,source=/srv/new"}, override: "new0", want: newDisk},
		{name: "local-none", flags: []string{"data,type=none", "data,user.note=x"}, override: "data", want: map[string]string{"type": "none"}},
		{name: "profile-none", flags: []string{"eth0,type=none", "eth0,user.note=x"}, override: "eth0", want: map[string]string{"type": "none"}},
		{name: "profile-type-change", flags: []string{"eth0,type=disk", "eth0,path=/new", "eth0,source=/srv/new"}, override: "eth0", want: newDisk},
		{name: "profile-same-type", flags: []string{"eth0,type=nic", "eth0,mtu=9000"}, override: "eth0", want: issue258Device(true, "eth0", map[string]string{"mtu": "9000"})},
	} {
		for _, snapshot := range []bool{false, true} {
			source := "instance"
			if snapshot {
				source = "snapshot"
			}

			t.Run(source+"-"+tc.name, func(t *testing.T) {
				srv := &issue258Server{}
				c := cmdCopy{global: &cmdGlobal{conf: &cliconfig.Config{}, flagQuiet: true}, flagDevice: tc.flags}
				src := &u.Parsed{RemoteServer: srv, RemoteObject: &u.Parsed{List: []*u.Parsed{{String: "c1"}, {String: "snap0", Skipped: !snapshot}}}}
				dst := &u.Parsed{RemoteServer: srv, RemoteObject: &u.Parsed{String: "c2"}}

				err := c.copyOrMove(&cobra.Command{Use: "copy"}, src, dst, false, -1, false, false, "pull", tc.pool, false)
				require.ErrorIs(t, err, errIssue258Refused)

				want := issue258LocalDevices()
				want[tc.override] = tc.want
				assert.Equal(t, want, srv.copied)
			})
		}
	}
}

// TestIssue258MoveCommandCopyDeviceOverride checks the same through a move that copies and deletes.
func TestIssue258MoveCommandCopyDeviceOverride(t *testing.T) {
	srv := &issue258Server{}
	c := cmdCopy{global: &cmdGlobal{conf: &cliconfig.Config{}, flagQuiet: true}, flagDevice: []string{"eth0,mtu=1400"}}
	src := &u.Parsed{RemoteServer: srv, RemoteObject: &u.Parsed{String: "c1"}}
	dst := &u.Parsed{RemoteServer: srv, RemoteObject: &u.Parsed{String: "c2"}}

	err := c.copyOrMove(&cobra.Command{Use: "move"}, src, dst, true, -1, false, false, "pull", "", true)
	require.ErrorIs(t, err, errIssue258Refused)

	want := issue258LocalDevices()
	want["eth0"] = issue258Device(true, "eth0", map[string]string{"mtu": "1400"})
	assert.Equal(t, want, srv.copied)
}

// TestIssue258RefreshDeviceOverride checks that the update after a refresh carries the whole overridden device too.
func TestIssue258RefreshDeviceOverride(t *testing.T) {
	srv := &issue258Server{copyOp: &bug109Operation{}}
	c := cmdCopy{global: &cmdGlobal{conf: &cliconfig.Config{}, flagQuiet: true}, flagDevice: []string{"eth0,mtu=1400"}, flagRefresh: true}
	src := &u.Parsed{RemoteServer: srv, RemoteObject: &u.Parsed{List: []*u.Parsed{{String: "c1"}, {Skipped: true}}}}
	dst := &u.Parsed{RemoteServer: srv, RemoteObject: &u.Parsed{String: "c2"}}

	err := c.copyOrMove(&cobra.Command{Use: "copy"}, src, dst, false, -1, false, false, "pull", "", false)
	require.ErrorIs(t, err, errIssue258Refused)

	want := issue258LocalDevices()
	want["eth0"] = issue258Device(true, "eth0", map[string]string{"mtu": "1400"})
	assert.Equal(t, want, srv.copied)
	assert.Equal(t, want, srv.updated)
}

// TestIssue258ServerSideMoveDeviceOverrides checks the device overrides of a move done by the server.
func TestIssue258ServerSideMoveDeviceOverrides(t *testing.T) {
	for _, tc := range []struct {
		name  string
		flags []string
		want  map[string]map[string]string
	}{
		{name: "local-set", flags: []string{"data,path=/srv"}, want: map[string]map[string]string{"data": issue258Device(false, "data", map[string]string{"path": "/srv"})}},
		{name: "profile-set", flags: []string{"eth0,mtu=1400"}, want: map[string]map[string]string{"eth0": issue258Device(true, "eth0", map[string]string{"mtu": "1400"})}},
		{name: "new-device", flags: []string{"new0,type=disk", "new0,path=/new", "new0,source=/srv/new"}, want: map[string]map[string]string{"new0": {"type": "disk", "path": "/new", "source": "/srv/new"}}},
		{name: "profile-none", flags: []string{"eth0,type=none"}, want: map[string]map[string]string{"eth0": {"type": "none"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := &issue258Server{}
			c := cmdMove{global: &cmdGlobal{conf: &cliconfig.Config{}, flagQuiet: true}, flagDevice: tc.flags, flagStorage: "p2"}
			src := &u.Parsed{RemoteServer: srv, RemoteObject: &u.Parsed{String: "c1"}}
			dst := &u.Parsed{RemoteServer: srv, RemoteObject: &u.Parsed{Skipped: true}}

			var err error
			require.NotPanics(t, func() { err = c.moveInstance(src, dst, true) })
			require.ErrorIs(t, err, errIssue258Refused)
			assert.Equal(t, tc.want, srv.moved)
		})
	}
}
