package project_test

import (
	"context"
	"maps"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/internal/server/db/cluster"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/project"
	"github.com/lxc/incus/v7/shared/api"
)

// A restricted project refuses an instance update that removes an unsafe volatile.* key, as it refuses adding or changing one.
func TestAllowInstanceUpdateVolatileRemoval(t *testing.T) {
	vsock := map[string]string{"volatile.vsock_id": "42"}
	hostName := map[string]string{"volatile.eth0.host_name": "host0"}
	userKey := map[string]string{"user.note": "x"}
	emptyIdmap := map[string]string{"volatile.last_state.idmap": "[]"}
	shiftedIdmap := map[string]string{"volatile.last_state.idmap": `[{"Isuid":true,"Isgid":true,"Hostid":1000000,"Nsid":0,"Maprange":65536}]`}
	currentIdentity := map[string]string{"volatile.uuid": "11111111-1111-4111-8111-111111111111", "volatile.eth0.host_name": "host0"}
	snapshotConfig := map[string]string{"volatile.uuid": "22222222-2222-4222-8222-222222222222", "volatile.vsock_id": "42", "volatile.base_image": "image", "user.note": "snapshot"}
	restoredConfig := map[string]string{"volatile.uuid": "11111111-1111-4111-8111-111111111111", "volatile.base_image": "image", "user.note": "snapshot"}
	union := func(configs ...map[string]string) map[string]string {
		config := map[string]string{}
		for _, c := range configs {
			maps.Copy(config, c)
		}

		return config
	}

	restricted := map[string]string{"restricted": "true"}
	allowLowLevel := func(key string) map[string]string {
		return map[string]string{"restricted": "true", key: "allow"}
	}

	removeVsock := `Removing "volatile.vsock_id" from virtual-machine "i1" in project "p1" is forbidden`
	removeHostVM := `Removing "volatile.eth0.host_name" from virtual-machine "i1" in project "p1" is forbidden`
	removeHostContainer := `Removing "volatile.eth0.host_name" from container "i1" in project "p1" is forbidden`
	changeVsock := `Changing "volatile.vsock_id" on virtual-machine "i1" in project "p1" is forbidden`
	setVsock := `Setting "volatile.vsock_id" on virtual-machine "i1" in project "p1" is forbidden`

	tests := []struct {
		name          string
		container     bool
		projectConfig map[string]string
		current       map[string]string
		config        map[string]string
		restore       bool
		wantConfig    map[string]string
		wantErr       string
	}{
		{name: "remove-vsock", projectConfig: restricted, current: vsock, config: map[string]string{}, wantErr: removeVsock},
		{name: "remove-host-add-user", projectConfig: restricted, current: hostName, config: userKey, wantErr: removeHostVM},
		{name: "remove-container-host", container: true, projectConfig: restricted, current: hostName, config: map[string]string{}, wantErr: removeHostContainer},
		{name: "nil-config", projectConfig: restricted, current: vsock, config: nil, wantErr: removeVsock},
		{name: "keep-protected", projectConfig: restricted, current: vsock, config: union(vsock, userKey)},
		{name: "remove-safe-base-image", projectConfig: restricted, current: map[string]string{"volatile.base_image": "image"}, config: map[string]string{}},
		{name: "remove-safe-hwaddr", projectConfig: restricted, current: map[string]string{"volatile.eth0.hwaddr": "00:16:3e:00:00:01"}, config: map[string]string{}},
		{name: "remove-safe-rtc", projectConfig: restricted, current: map[string]string{"volatile.vm.rtc_offset": "-60"}, config: map[string]string{}},
		{name: "remove-user-key", projectConfig: restricted, current: userKey, config: map[string]string{}},
		{name: "own-lowlevel-allow-vm", projectConfig: allowLowLevel("restricted.virtual-machines.lowlevel"), current: hostName, config: map[string]string{}},
		{name: "own-lowlevel-allow-container", container: true, projectConfig: allowLowLevel("restricted.containers.lowlevel"), current: hostName, config: map[string]string{}},
		{name: "other-lowlevel-allow-vm", projectConfig: allowLowLevel("restricted.containers.lowlevel"), current: hostName, config: map[string]string{}, wantErr: removeHostVM},
		{name: "other-lowlevel-allow-container", container: true, projectConfig: allowLowLevel("restricted.virtual-machines.lowlevel"), current: hostName, config: map[string]string{}, wantErr: removeHostContainer},
		{name: "unrestricted-with-limit", projectConfig: map[string]string{"restricted": "false", "limits.instances": "2"}, current: vsock, config: map[string]string{}},
		{name: "empty-protected", projectConfig: restricted, current: vsock, config: map[string]string{"volatile.vsock_id": ""}, wantErr: changeVsock},
		{name: "change-protected", projectConfig: restricted, current: vsock, config: map[string]string{"volatile.vsock_id": "43"}, wantErr: changeVsock},
		{name: "add-protected", projectConfig: restricted, current: map[string]string{}, config: vsock, wantErr: setVsock},
		{name: "change-before-removal", projectConfig: restricted, current: union(vsock, hostName), config: map[string]string{"volatile.vsock_id": ""}, wantErr: changeVsock},
		{
			name:          "restore-missing-current-keys",
			projectConfig: restricted,
			current:       map[string]string{"volatile.uuid": "11111111-1111-4111-8111-111111111111", "volatile.vsock_id": "42", "volatile.eth0.host_name": "host0", "volatile.vm.rtc_offset": "0"},
			config:        map[string]string{"volatile.uuid": "22222222-2222-4222-8222-222222222222", "volatile.vm.rtc_offset": "-60"},
			restore:       true,
			wantConfig:    map[string]string{"volatile.uuid": "11111111-1111-4111-8111-111111111111", "volatile.vm.rtc_offset": "-60"},
		},
		{
			name:          "restore-container-idmap-changed",
			container:     true,
			projectConfig: restricted,
			current:       union(currentIdentity, emptyIdmap),
			config:        union(snapshotConfig, shiftedIdmap),
			restore:       true,
			wantConfig:    union(restoredConfig, shiftedIdmap),
		},
		{
			name:          "restore-container-idmap-added",
			container:     true,
			projectConfig: restricted,
			current:       currentIdentity,
			config:        union(snapshotConfig, shiftedIdmap),
			restore:       true,
			wantConfig:    union(restoredConfig, shiftedIdmap),
		},
		{
			name:          "restore-vm-idmap-changed",
			projectConfig: restricted,
			current:       union(currentIdentity, emptyIdmap),
			config:        union(snapshotConfig, shiftedIdmap),
			restore:       true,
			wantConfig:    union(restoredConfig, shiftedIdmap),
		},
		{
			name:          "update-idmap-changed",
			container:     true,
			projectConfig: restricted,
			current:       emptyIdmap,
			config:        shiftedIdmap,
			wantErr:       `Changing "volatile.last_state.idmap" on container "i1" in project "p1" is forbidden`,
		},
		{
			name:          "update-idmap-added",
			container:     true,
			projectConfig: restricted,
			current:       map[string]string{},
			config:        shiftedIdmap,
			wantErr:       `Setting "volatile.last_state.idmap" on container "i1" in project "p1" is forbidden`,
		},
		{
			name:          "restore-restricted-lowlevel",
			container:     true,
			projectConfig: restricted,
			current:       map[string]string{},
			config:        map[string]string{"raw.lxc": "lxc.apparmor.profile=unconfined"},
			restore:       true,
			wantErr:       `Failed checking if instance update allowed: Use of low-level config "raw.lxc" on container "i1" of project "p1" is forbidden`,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			tx, cleanup := db.NewTestClusterTx(t)
			defer cleanup()

			ctx := context.Background()
			projectID, err := cluster.CreateProject(ctx, tx.Tx(), cluster.Project{Name: "p1"})
			require.NoError(t, err)

			err = cluster.CreateProjectConfig(ctx, tx.Tx(), projectID, test.projectConfig)
			require.NoError(t, err)

			instanceType := instancetype.VM
			if test.container {
				instanceType = instancetype.Container
			}

			instID, err := cluster.CreateInstance(ctx, tx.Tx(), cluster.Instance{Project: "p1", Name: "i1", Type: instanceType, Architecture: 1, Node: "none"})
			require.NoError(t, err)

			err = cluster.CreateInstanceConfig(ctx, tx.Tx(), instID, test.current)
			require.NoError(t, err)

			current := maps.Clone(test.current)
			config := maps.Clone(test.config)
			req := api.InstancePut{Config: config, Profiles: []string{}}

			if test.restore {
				err = project.AllowSnapshotRestore(tx, "p1", "i1", req, current)
			} else {
				err = project.AllowInstanceUpdate(tx, "p1", "i1", req, current)
			}

			if test.wantErr == "" {
				assert.NoError(t, err)
			} else {
				assert.EqualError(t, err, test.wantErr)
			}

			wantConfig := test.config
			if test.wantConfig != nil {
				wantConfig = test.wantConfig
			}

			assert.Equal(t, wantConfig, config)
			assert.Equal(t, test.current, current)
		})
	}
}
