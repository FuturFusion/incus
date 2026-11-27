package project_test

import (
	"context"
	"maps"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/db/cluster"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/project"
	"github.com/lxc/incus/v7/shared/api"
)

// A move is checked against the project's restrictions only for the moved instance, and only when it changes its configuration.
func TestAllowInstanceMove_Restrictions(t *testing.T) {
	forbidden := "Setting the host interface name is forbidden"
	size := map[string]string{"size": "1GiB"}

	nic := func(config map[string]string) map[string]map[string]string {
		device := map[string]string{"type": "nic", "network": "net0"}
		maps.Copy(device, config)

		devices := issue628Root(size)
		devices["eth0"] = device

		return devices
	}

	// "c1" and "c2" both have a NIC with a host interface name that the project forbids by now, "c3" doesn't.
	hostName := map[string]string{"host_name": "tap0"}

	rows := []struct {
		name     string
		instance string
		config   map[string]string
		devices  map[string]map[string]string
		profiles []string
		limits   map[string]string
		refused  string
	}{
		{name: "plain", instance: "c3", devices: nic(nil)},
		{name: "plain-forbidden", instance: "c1", devices: nic(hostName)},
		{name: "plain-volatile", instance: "c1", devices: nic(hostName), config: map[string]string{"volatile.apply_template": "copy"}},
		{name: "changed", instance: "c3", devices: nic(map[string]string{"limits.max": "10Mbit"})},
		{name: "changed-to-forbidden", instance: "c3", devices: nic(hostName), refused: forbidden},
		{name: "changed-keeps-forbidden", instance: "c1", config: map[string]string{"limits.cpu": "2"}, devices: nic(hostName), refused: forbidden},
		{name: "changed-profile", instance: "c3", devices: nic(nil), profiles: []string{}},
		{name: "plain-other-pool-forbidden", instance: "c3", devices: nic(nil), limits: map[string]string{"restricted.storage-pools.access": "pb"}},
		{name: "changed-pool-forbidden", instance: "c3", devices: nic(map[string]string{"limits.max": "10Mbit"}), limits: map[string]string{"restricted.storage-pools.access": "pb"}, refused: "is not accessible from this project"},
		{name: "plain-over-limit", instance: "c3", devices: nic(nil), limits: map[string]string{"limits.disk": "2GiB"}, refused: "Reached maximum aggregate value"},
	}

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			ctx := context.Background()

			config := map[string]string{"restricted": "true"}
			maps.Copy(config, row.limits)
			tx := issue628Project(t, config, instancetype.Container, nil, size)

			_, err := cluster.CreateInstance(ctx, tx.Tx(), cluster.Instance{Project: "p1", Name: "c3", Type: instancetype.Container, Architecture: 1, Node: "none"})
			require.NoError(t, err)

			for name, devices := range map[string]map[string]map[string]string{"c1": nic(hostName), "c2": nic(hostName), "c3": nic(nil)} {
				id, err := cluster.GetInstanceID(ctx, tx.Tx(), "p1", name)
				require.NoError(t, err)

				dbDevices, err := cluster.APIToDevices(devices)
				require.NoError(t, err)

				err = cluster.UpdateInstanceDevices(ctx, tx.Tx(), id, dbDevices)
				require.NoError(t, err)

				err = cluster.UpdateInstanceProfiles(ctx, tx.Tx(), int(id), "p1", []string{"prof"})
				require.NoError(t, err)
			}

			profiles := []string{"prof"}
			if row.profiles != nil {
				profiles = row.profiles
			}

			req := api.InstancePut{Config: row.config, Profiles: profiles, Devices: row.devices}
			issue628Check(t, project.AllowInstanceMove(tx, "p1", row.instance, issue628ID(t, tx, row.instance), req), row.refused)

			// An update in place still covers the whole project.
			if row.name == "plain" {
				issue628Check(t, project.AllowInstanceUpdateInPlace(tx, "p1", row.instance, issue628ID(t, tx, row.instance), req), forbidden)
			}
		})
	}
}
