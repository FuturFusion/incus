package main

import (
	"maps"
	"testing"

	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"

	u "github.com/lxc/incus/v7/cmd/incus/usage"
	"github.com/lxc/incus/v7/shared/api"
)

// issue461Root returns a fresh root device with the supplied fields.
func issue461Root(pool string, fields map[string]string) api.DevicesMap {
	devices := bug123CopyRoot(pool)
	maps.Copy(devices["root"], fields)
	return devices
}

// issue461Data returns fresh root and non-root disk devices.
func issue461Data(rootPool string, fields map[string]string) api.DevicesMap {
	devices := bug123CopyRoot(rootPool)
	devices["data"] = map[string]string{"type": "disk", "path": "/mnt"}
	maps.Copy(devices["data"], fields)
	return devices
}

// issue461Instance returns a stopped instance with independent expanded device maps.
func issue461Instance(name string, instanceType string, devices api.DevicesMap) api.Instance {
	expanded := api.DevicesMap{}
	for devName, dev := range devices {
		expanded[devName] = maps.Clone(dev)
	}

	return api.Instance{
		InstancePut: api.InstancePut{
			Config:   api.ConfigMap{"user.note": name},
			Devices:  devices,
			Profiles: []string{"default"},
		},
		Name:            name,
		Type:            instanceType,
		StatusCode:      api.Stopped,
		ExpandedDevices: expanded,
	}
}

// TestIssue461RefreshPreservesInitialDeviceConfig checks the post-transfer update payload.
func TestIssue461RefreshPreservesInitialDeviceConfig(t *testing.T) {
	tests := []struct {
		name              string
		container         bool
		source            api.DevicesMap
		target            api.DevicesMap
		sourceProfileRoot bool
		targetProfileRoot bool
		aliasTargetRoot   bool
		deviceFlags       []string
		profiles          []string
		move              bool
		ordinaryCopy      bool
		want              api.DevicesMap
	}{
		{
			name:   "vm-source-only",
			source: issue461Root("pool-a", map[string]string{"initial.block.type": "raw", "size": "10GiB", "user.initial.note": "source"}),
			target: issue461Root("pool-b", map[string]string{"user.initial.note": "target"}),
			want:   issue461Root("pool-b", map[string]string{"size": "10GiB", "user.initial.note": "source"}),
		},
		{
			name:      "container-different",
			container: true,
			source:    issue461Root("pool-a", map[string]string{"initial.block.filesystem": "ext4"}),
			target:    issue461Root("pool-b", map[string]string{"initial.block.filesystem": "xfs"}),
			want:      issue461Root("pool-b", map[string]string{"initial.block.filesystem": "xfs"}),
		},
		{
			name:      "target-only",
			container: true,
			source:    issue461Root("pool-a", nil),
			target:    issue461Root("pool-b", map[string]string{"initial.block.mount_options": "noatime"}),
			want:      issue461Root("pool-b", map[string]string{"initial.block.mount_options": "noatime"}),
		},
		{
			name:      "mixed-root-keys",
			container: true,
			source: issue461Root("pool-a", map[string]string{
				"initial.block.filesystem": "ext4", "initial.block.mount_options": "noatime",
			}),
			target: issue461Root("pool-b", map[string]string{
				"initial.block.filesystem": "xfs", "initial.size": "20GiB",
			}),
			want: issue461Root("pool-b", map[string]string{
				"initial.block.filesystem": "xfs", "initial.size": "20GiB",
			}),
		},
		{
			name: "profile-target-root",
			source: api.DevicesMap{
				"osdisk": {"type": "disk", "path": "/", "pool": "pool-a", "initial.block.type": "raw"},
			},
			target: api.DevicesMap{
				"osdisk": {"type": "disk", "path": "/", "pool": "pool-b", "initial.block.type": "qcow2"},
			},
			targetProfileRoot: true,
			want: api.DevicesMap{
				"osdisk": {"type": "disk", "path": "/", "pool": "pool-b", "initial.block.type": "qcow2"},
			},
		},
		{
			name:      "dependent-protected-and-mutable",
			container: true,
			source: issue461Data("pool-a", map[string]string{
				"pool": "pool-a", "source": "vol-a", "dependent": "true",
				"initial.uid": "1000", "initial.copy": "true", "readonly": "true",
			}),
			target: issue461Data("pool-b", map[string]string{
				"pool": "pool-b", "source": "vol-b", "dependent": "true",
				"initial.uid": "2000", "initial.copy": "false", "readonly": "false",
			}),
			want: issue461Data("pool-b", map[string]string{
				"pool": "pool-b", "source": "vol-b", "dependent": "true",
				"initial.uid": "2000", "initial.copy": "true", "readonly": "true",
			}),
		},
		{
			name: "dependent-final-source",
			source: issue461Data("pool-a", map[string]string{
				"pool": "pool-a", "source": "vol-a/subdir", "dependent": "true", "initial.uid": "1000",
			}),
			target: issue461Data("pool-b", map[string]string{
				"pool": "pool-b", "source": "vol-b", "dependent": "true", "initial.uid": "2000",
			}),
			want: issue461Data("pool-b", map[string]string{
				"pool": "pool-b", "source": "vol-b", "dependent": "true", "initial.uid": "2000",
			}),
		},
		{
			name:        "override-value",
			source:      issue461Root("pool-a", nil),
			target:      issue461Root("pool-b", map[string]string{"initial.block.type": "qcow2"}),
			deviceFlags: []string{"root,initial.block.type=raw", "root,size=20GiB"},
			want:        issue461Root("pool-b", map[string]string{"initial.block.type": "qcow2", "size": "20GiB"}),
		},
		{
			name:        "override-clear",
			source:      issue461Root("pool-a", map[string]string{"initial.block.type": "raw"}),
			target:      issue461Root("pool-b", map[string]string{"initial.block.type": "qcow2"}),
			deviceFlags: []string{"root,initial.block.type="},
			want:        issue461Root("pool-b", map[string]string{"initial.block.type": "qcow2"}),
		},
		{
			name:   "move-refresh",
			source: issue461Root("pool-a", map[string]string{"initial.block.type": "raw"}),
			target: issue461Root("pool-b", nil),
			move:   true,
			want:   issue461Root("pool-b", nil),
		},
		{
			name:   "matching-target",
			source: issue461Root("pool-a", map[string]string{"initial.block.type": "raw"}),
			target: issue461Root("pool-b", map[string]string{"initial.block.type": "raw"}),
			want:   issue461Root("pool-b", map[string]string{"initial.block.type": "raw"}),
		},
		{
			name:              "preserved-whole-root",
			source:            issue461Root("pool-a", nil),
			target:            issue461Root("pool-b", map[string]string{"initial.block.type": "raw", "size": "20GiB"}),
			sourceProfileRoot: true,
			aliasTargetRoot:   true,
			want:              issue461Root("pool-b", map[string]string{"initial.block.type": "raw", "size": "20GiB"}),
		},
		{
			name:      "swapped-disk-roles",
			container: true,
			source: api.DevicesMap{
				"a": {"type": "disk", "path": "/mnt", "pool": "pool-p", "source": "vol"},
				"b": {"type": "disk", "path": "/", "pool": "pool-p"},
			},
			target: api.DevicesMap{
				"a": {"type": "disk", "path": "/", "pool": "pool-p", "initial.size": "20GiB"},
				"b": {"type": "disk", "path": "/mnt", "pool": "pool-p", "source": "vol", "initial.uid": "1000"},
			},
			want: api.DevicesMap{
				"a": {"type": "disk", "path": "/mnt", "pool": "pool-p", "source": "vol"},
				"b": {"type": "disk", "path": "/", "pool": "pool-p"},
			},
		},
		{
			name:      "non-disk-initial-copy",
			container: true,
			source: api.DevicesMap{
				"root": {"type": "disk", "path": "/", "pool": "pool-a"},
				"eth0": {"type": "nic", "nictype": "p2p", "initial.copy": "false"},
			},
			target: api.DevicesMap{
				"root": {"type": "disk", "path": "/", "pool": "pool-b"},
				"eth0": {"type": "nic", "nictype": "p2p", "initial.copy": "true"},
			},
			want: api.DevicesMap{
				"root": {"type": "disk", "path": "/", "pool": "pool-b"},
				"eth0": {"type": "nic", "nictype": "p2p", "initial.copy": "true"},
			},
		},
		{
			name: "mutable-subpath",
			source: issue461Data("pool-a", map[string]string{
				"pool": "pool-a", "source": "vol-a/subdir", "initial.uid": "1000",
			}),
			target: issue461Data("pool-b", map[string]string{
				"pool": "pool-a", "source": "vol-a/subdir", "initial.uid": "2000",
			}),
			want: issue461Data("pool-b", map[string]string{
				"pool": "pool-a", "source": "vol-a/subdir", "initial.uid": "1000",
			}),
		},
		{
			name:      "host-path-protected",
			container: true,
			source:    issue461Data("pool-a", map[string]string{"path": "/data", "source": "/srv/data", "initial.uid": "1000"}),
			target:    issue461Data("pool-b", map[string]string{"source": "/srv/data", "initial.uid": "2000"}),
			want:      issue461Data("pool-b", map[string]string{"path": "/data", "source": "/srv/data", "initial.uid": "2000"}),
		},
		{
			name:      "host-path-to-volume-drops-unsupported-initial",
			container: true,
			source:    issue461Data("pool-a", map[string]string{"pool": "pool-a", "source": "vol-a"}),
			target:    issue461Data("pool-b", map[string]string{"source": "/srv/data", "initial.size": "20GiB"}),
			want:      issue461Data("pool-b", map[string]string{"pool": "pool-a", "source": "vol-a"}),
		},
		{
			name:      "pool-to-host-path",
			container: true,
			source:    issue461Data("pool-a", map[string]string{"source": "/srv/data"}),
			target:    issue461Data("pool-b", map[string]string{"pool": "pool-b", "source": "vol-b", "initial.copy": "true"}),
			want:      issue461Data("pool-b", map[string]string{"source": "/srv/data"}),
		},
		{
			name:      "outgoing-whole-volume-protected",
			container: true,
			source: issue461Data("pool-a", map[string]string{
				"pool": "pool-a", "source": "vol-a", "initial.uid": "1000",
			}),
			target: issue461Data("pool-b", map[string]string{
				"pool": "pool-b", "source": "vol-b/subdir", "initial.uid": "2000",
			}),
			want: issue461Data("pool-b", map[string]string{
				"pool": "pool-a", "source": "vol-a", "initial.uid": "2000",
			}),
		},
		{
			name:      "mutable-tmpfs",
			container: true,
			source:    issue461Data("pool-a", map[string]string{"source": "tmpfs:", "initial.uid": "1000"}),
			target:    issue461Data("pool-b", map[string]string{"source": "tmpfs:", "initial.uid": "2000"}),
			want:      issue461Data("pool-b", map[string]string{"source": "tmpfs:", "initial.uid": "1000"}),
		},
		{
			name:      "mutable-tmpfs-overlay",
			container: true,
			source:    issue461Data("pool-a", map[string]string{"source": "tmpfs-overlay:", "initial.uid": "1000"}),
			target:    issue461Data("pool-b", map[string]string{"source": "tmpfs-overlay:", "initial.uid": "2000"}),
			want:      issue461Data("pool-b", map[string]string{"source": "tmpfs-overlay:", "initial.uid": "1000"}),
		},
		{
			name: "new-and-removed-devices",
			source: api.DevicesMap{
				"root":  {"type": "disk", "path": "/", "pool": "pool-a"},
				"added": {"type": "disk", "path": "/added", "pool": "pool-a", "source": "vol-new", "initial.uid": "1000"},
			},
			target: api.DevicesMap{
				"root":    {"type": "disk", "path": "/", "pool": "pool-b"},
				"removed": {"type": "disk", "path": "/removed", "pool": "pool-b", "source": "vol-old", "initial.uid": "2000"},
			},
			want: api.DevicesMap{
				"root":  {"type": "disk", "path": "/", "pool": "pool-b"},
				"added": {"type": "disk", "path": "/added", "pool": "pool-a", "source": "vol-new", "initial.uid": "1000"},
			},
		},
		{
			name: "replacement-none",
			source: issue461Data("pool-a", map[string]string{
				"pool": "pool-a", "source": "vol-a", "initial.uid": "1000",
			}),
			target: issue461Data("pool-b", map[string]string{
				"pool": "pool-b", "source": "vol-b", "initial.uid": "2000",
			}),
			deviceFlags: []string{"data,type=none"},
			want: api.DevicesMap{
				"root": {"type": "disk", "path": "/", "pool": "pool-b"},
				"data": {"type": "none"},
			},
		},
		{
			name:        "replacement-none-host-path",
			container:   true,
			source:      issue461Data("pool-a", map[string]string{"source": "/srv/data", "initial.uid": "1000"}),
			target:      issue461Data("pool-b", map[string]string{"source": "/srv/data", "initial.uid": "2000"}),
			deviceFlags: []string{"data,type=none"},
			want: api.DevicesMap{
				"root": {"type": "disk", "path": "/", "pool": "pool-b"},
				"data": {"type": "none"},
			},
		},
		{
			name:         "ordinary-copy",
			source:       issue461Root("pool-a", map[string]string{"initial.block.type": "raw"}),
			target:       issue461Root("pool-b", nil),
			ordinaryCopy: true,
		},
		{
			name:              "profile-only-boundary",
			source:            issue461Root("pool-a", map[string]string{"initial.block.type": "raw"}),
			target:            issue461Root("pool-b", map[string]string{"initial.block.type": "qcow2"}),
			sourceProfileRoot: true,
			targetProfileRoot: true,
			profiles:          []string{"replacement"},
			want:              api.DevicesMap{},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			instanceType := string(api.InstanceTypeVM)
			if tt.container {
				instanceType = string(api.InstanceTypeContainer)
			}

			source := &bug123CopyServer{entry: issue461Instance("source", instanceType, tt.source)}
			target := &bug123CopyServer{entry: issue461Instance("target", instanceType, tt.target)}
			if tt.sourceProfileRoot {
				source.entry.Devices = api.DevicesMap{}
			}

			if tt.targetProfileRoot {
				target.entry.Devices = api.DevicesMap{}
			}

			if tt.aliasTargetRoot {
				target.entry.ExpandedDevices["root"] = target.entry.Devices["root"]
			}

			refresh := !tt.ordinaryCopy
			c := cmdCopy{
				global:      &cmdGlobal{flagQuiet: true},
				flagRefresh: refresh,
				flagDevice:  tt.deviceFlags,
				flagProfile: tt.profiles,
			}

			command := &cobra.Command{Use: "copy"}
			src := &u.Parsed{
				RemoteServer: source,
				RemoteObject: &u.Parsed{List: []*u.Parsed{{String: "source"}, {Skipped: true}}},
			}

			if tt.move {
				command.Use = "move"
				src.RemoteObject = &u.Parsed{String: "source"}
			}

			dst := &u.Parsed{RemoteServer: target, RemoteObject: &u.Parsed{String: "target"}}
			err := c.copyOrMove(command, src, dst, refresh, 0, false, false, "pull", "", tt.move)
			require.NoError(t, err)
			require.Equal(t, []string{"source"}, source.gets)
			require.Equal(t, 1, target.copies)
			require.NotNil(t, target.copyArgs)
			require.Equal(t, refresh, target.copyArgs.Refresh)
			require.Equal(t, "target", target.copyArgs.Name)
			if !refresh {
				require.Empty(t, target.updates)
				require.Empty(t, target.gets)
				return
			}

			require.Equal(t, []string{"target"}, target.gets)
			require.Len(t, target.updates, 1)
			put := target.updates[0]
			require.Equal(t, tt.want, put.Devices)
			require.Equal(t, api.ConfigMap{"user.note": "source"}, put.Config)

			wantProfiles := []string{"default"}
			if tt.profiles != nil {
				wantProfiles = tt.profiles
			}

			require.Equal(t, wantProfiles, put.Profiles)
		})
	}
}
