package main

import (
	"testing"

	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"

	u "github.com/lxc/incus/v7/cmd/incus/usage"
	"github.com/lxc/incus/v7/shared/api"
)

// TestIssue185RefreshKeepsTargetDependentDisks checks the dependent disks sent in the post-refresh update.
func TestIssue185RefreshKeepsTargetDependentDisks(t *testing.T) {
	// The update writes into the request's device maps, so every row gets its own.
	sourceData := func() map[string]string {
		return map[string]string{"type": "disk", "path": "/mnt", "pool": "pool-a", "source": "vol-a", "dependent": "true"}
	}

	targetData := func() map[string]string {
		return map[string]string{"type": "disk", "path": "/mnt", "pool": "pool-b", "source": "vol-b", "dependent": "true"}
	}

	tests := []struct {
		name          string
		targetLocal   bool
		deviceFlags   []string
		pool          string
		wantPool      string
		wantSourceVol string
		wantReadonly  string
	}{
		// The target's disk comes from one of its profiles, the update keeps its volume.
		{name: "profile-disk", wantPool: "pool-b", wantSourceVol: "vol-b"},
		{name: "local-disk", targetLocal: true, wantPool: "pool-b", wantSourceVol: "vol-b"},
		{name: "profile-disk-override", deviceFlags: []string{"data,pool=pool-c"}, wantPool: "pool-b", wantSourceVol: "vol-b"},
		{name: "profile-disk-source-override", deviceFlags: []string{"data,source=vol-c"}, wantPool: "pool-b", wantSourceVol: "vol-b"},
		{name: "local-disk-pool-override", targetLocal: true, deviceFlags: []string{"data,pool=pool-c", "data,readonly=true"}, wantPool: "pool-b", wantSourceVol: "vol-b", wantReadonly: "true"},
		{name: "local-disk-source-override", targetLocal: true, deviceFlags: []string{"data,source=vol-c"}, wantPool: "pool-b", wantSourceVol: "vol-b"},
		{name: "storage-without-device-override", targetLocal: true, pool: "pool-c", wantPool: "pool-b", wantSourceVol: "vol-b"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sourceDevices := bug123CopyRoot("pool-a")
			sourceDevices["data"] = sourceData()
			sourceExpanded := bug123CopyRoot("pool-a")
			sourceExpanded["data"] = sourceData()

			source := &bug123CopyServer{
				entry: api.Instance{
					InstancePut: api.InstancePut{
						Config:   api.ConfigMap{},
						Devices:  sourceDevices,
						Profiles: []string{"default"},
					},
					Name:            "c1",
					Type:            string(api.InstanceTypeContainer),
					StatusCode:      api.Stopped,
					ExpandedDevices: sourceExpanded,
				},
			}

			targetLocal := bug123CopyRoot("pool-b")
			targetExpanded := bug123CopyRoot("pool-b")
			targetExpanded["data"] = targetData()
			if tt.targetLocal {
				targetLocal["data"] = targetData()
			}

			target := &bug123CopyServer{
				entry: api.Instance{
					InstancePut: api.InstancePut{
						Config:   api.ConfigMap{},
						Devices:  targetLocal,
						Profiles: []string{"default", "data"},
					},
					Name:            "c1",
					ExpandedDevices: targetExpanded,
				},
			}

			c := cmdCopy{global: &cmdGlobal{flagQuiet: true}, flagRefresh: true, flagDevice: tt.deviceFlags}
			src := &u.Parsed{
				RemoteServer: source,
				RemoteObject: &u.Parsed{
					List: []*u.Parsed{{String: "c1"}, {Skipped: true}},
				},
			}

			dst := &u.Parsed{RemoteServer: target, RemoteObject: &u.Parsed{String: "c1"}}

			err := c.copyOrMove(&cobra.Command{Use: "copy"}, src, dst, true, 0, false, false, "pull", tt.pool, false)
			require.NoError(t, err)
			require.Len(t, target.updates, 1)
			require.Equal(t, tt.wantPool, target.updates[0].Devices["data"]["pool"])
			require.Equal(t, tt.wantSourceVol, target.updates[0].Devices["data"]["source"])

			// The override's other keys still apply.
			require.Equal(t, tt.wantReadonly, target.updates[0].Devices["data"]["readonly"])
		})
	}
}
