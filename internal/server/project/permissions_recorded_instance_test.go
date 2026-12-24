package project_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/internal/server/db/cluster"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/project"
	"github.com/lxc/incus/v7/shared/api"
)

// A refresh of an existing instance counts it once, with the request's values, against the aggregate limits.
func TestAllowInstanceCreation_RefreshCountsTargetOnce(t *testing.T) {
	remoteDrivers := db.StorageRemoteDriverNames
	db.StorageRemoteDriverNames = func() []string { return nil }
	defer func() { db.StorageRemoteDriverNames = remoteDrivers }()

	type recordedInstance struct {
		name     string
		config   map[string]string
		devices  map[string]map[string]string
		profiles []string
	}

	memory := func(value string) map[string]string { return map[string]string{"limits.memory": value} }
	rootDisk := func(pool string, size string) map[string]map[string]string {
		root := map[string]string{"type": "disk", "path": "/", "pool": pool}
		if size != "" {
			root["size"] = size
		}

		return map[string]map[string]string{"root": root}
	}

	copyRefresh := api.InstanceSource{Type: "copy", Source: "src", Refresh: true}
	restricted := map[string]string{"restricted": "true", "restricted.storage-pools.access": "pool1"}
	aggregateErr := func(value string, key string) string {
		return `Failed checking if instance creation allowed: Reached maximum aggregate value "` + value + `" for "` + key + `" in project "p1"`
	}

	tests := []struct {
		name          string
		config        map[string]string
		profileConfig map[string]string
		volumeSize    string
		instances     []recordedInstance
		req           api.InstancesPost
		wantErr       string
	}{
		{
			name:      "memory",
			config:    memory("4GiB"),
			instances: []recordedInstance{{name: "c1", config: memory("3GiB")}},
			req:       api.InstancesPost{Name: "c1", InstancePut: api.InstancePut{Config: memory("3GiB")}, Source: copyRefresh},
		},
		{
			name:      "migration-memory",
			config:    memory("4GiB"),
			instances: []recordedInstance{{name: "c1", config: memory("3GiB")}},
			req:       api.InstancesPost{Name: "c1", InstancePut: api.InstancePut{Config: memory("3GiB")}, Source: api.InstanceSource{Type: "migration", Mode: "push", Refresh: true}},
		},
		{
			name:      "cpu",
			config:    map[string]string{"limits.cpu": "4"},
			instances: []recordedInstance{{name: "c1", config: map[string]string{"limits.cpu": "3"}}},
			req:       api.InstancesPost{Name: "c1", InstancePut: api.InstancePut{Config: map[string]string{"limits.cpu": "3"}}, Source: copyRefresh},
		},
		{
			name:      "processes",
			config:    map[string]string{"limits.processes": "100"},
			instances: []recordedInstance{{name: "c1", config: map[string]string{"limits.processes": "60"}}},
			req:       api.InstancesPost{Name: "c1", InstancePut: api.InstancePut{Config: map[string]string{"limits.processes": "60"}}, Source: copyRefresh},
		},
		{
			name:      "disk",
			config:    map[string]string{"limits.disk": "10GiB"},
			instances: []recordedInstance{{name: "c1", devices: rootDisk("pool1", "6GiB")}},
			req:       api.InstancesPost{Name: "c1", InstancePut: api.InstancePut{Devices: rootDisk("pool1", "6GiB")}, Source: copyRefresh},
		},
		{
			name:      "disk-pool",
			config:    map[string]string{"limits.disk.pool.pool1": "10GiB"},
			instances: []recordedInstance{{name: "c1", devices: rootDisk("pool1", "6GiB")}},
			req:       api.InstancesPost{Name: "c1", InstancePut: api.InstancePut{Devices: rootDisk("pool1", "6GiB")}, Source: copyRefresh},
		},
		{
			name:      "other-instance-equality",
			config:    memory("4GiB"),
			instances: []recordedInstance{{name: "a-other", config: memory("1GiB")}, {name: "z-target", config: memory("3GiB")}},
			req:       api.InstancesPost{Name: "z-target", InstancePut: api.InstancePut{Config: memory("3GiB")}, Source: copyRefresh},
		},
		{
			name:          "profile-expansion",
			config:        map[string]string{"limits.memory": "4GiB", "features.profiles": "true"},
			profileConfig: memory("3GiB"),
			instances:     []recordedInstance{{name: "c1", profiles: []string{"lim"}}},
			req:           api.InstancesPost{Name: "c1", InstancePut: api.InstancePut{Profiles: []string{"lim"}}, Source: copyRefresh},
		},
		{
			name:      "candidate-and-other",
			config:    memory("4GiB"),
			instances: []recordedInstance{{name: "a-other", config: memory("1GiB")}, {name: "z-target", config: memory("3GiB")}},
			req:       api.InstancesPost{Name: "z-target", InstancePut: api.InstancePut{Config: memory("4GiB")}, Source: copyRefresh},
			wantErr:   aggregateErr("4GiB", "limits.memory"),
		},
		{
			name:      "request-exceeds",
			config:    memory("4GiB"),
			instances: []recordedInstance{{name: "c1", config: memory("1GiB")}},
			req:       api.InstancesPost{Name: "c1", InstancePut: api.InstancePut{Config: memory("5GiB")}, Source: copyRefresh},
			wantErr:   aggregateErr("4GiB", "limits.memory"),
		},
		{
			name:       "custom-volume",
			config:     map[string]string{"limits.disk": "10GiB"},
			volumeSize: "5GiB",
			instances:  []recordedInstance{{name: "c1", devices: rootDisk("pool1", "2GiB")}},
			req:        api.InstancesPost{Name: "c1", InstancePut: api.InstancePut{Devices: rootDisk("pool1", "6GiB")}, Source: copyRefresh},
			wantErr:    aggregateErr("10GiB", "limits.disk"),
		},
		{
			name:      "absent-target",
			config:    memory("4GiB"),
			instances: []recordedInstance{{name: "c0", config: memory("3GiB")}},
			req:       api.InstancesPost{Name: "c1", InstancePut: api.InstancePut{Config: memory("3GiB")}, Source: copyRefresh},
			wantErr:   aggregateErr("4GiB", "limits.memory"),
		},
		{
			name:      "non-refresh",
			config:    memory("4GiB"),
			instances: []recordedInstance{{name: "c1", config: memory("3GiB")}},
			req:       api.InstancesPost{Name: "c1", InstancePut: api.InstancePut{Config: memory("3GiB")}, Source: api.InstanceSource{Type: "copy", Source: "src"}},
			wantErr:   aggregateErr("4GiB", "limits.memory"),
		},
		{
			name:      "other-source",
			config:    memory("4GiB"),
			instances: []recordedInstance{{name: "c1", config: memory("3GiB")}},
			req:       api.InstancesPost{Name: "c1", InstancePut: api.InstancePut{Config: memory("3GiB")}, Source: api.InstanceSource{Type: "image", Refresh: true}},
			wantErr:   aggregateErr("4GiB", "limits.memory"),
		},
		{
			name:      "current-row-pool",
			config:    restricted,
			instances: []recordedInstance{{name: "c1", devices: map[string]map[string]string{"root": {"type": "disk", "path": "/", "pool": "pool1"}, "data": {"type": "disk", "path": "/data", "pool": "pool2", "source": "vol1"}}}},
			req:       api.InstancesPost{Name: "c1", InstancePut: api.InstancePut{Devices: rootDisk("pool1", "")}, Source: copyRefresh},
			wantErr:   `Failed checking if instance creation allowed: Storage pool "pool2" is not accessible from this project`,
		},
		{
			name:      "current-row-nesting",
			config:    restricted,
			instances: []recordedInstance{{name: "c1", config: map[string]string{"security.nesting": "true"}, devices: rootDisk("pool1", "")}},
			req:       api.InstancesPost{Name: "c1", InstancePut: api.InstancePut{Devices: rootDisk("pool1", "")}, Source: copyRefresh},
			wantErr:   `Failed checking if instance creation allowed: Invalid value "true" for config "security.nesting" on container "c1" of project "p1": Container nesting is forbidden`,
		},
		{
			name:      "candidate-pool",
			config:    restricted,
			instances: []recordedInstance{{name: "c1", devices: rootDisk("pool1", "")}},
			req:       api.InstancesPost{Name: "c1", InstancePut: api.InstancePut{Devices: rootDisk("pool2", "")}, Source: copyRefresh},
			wantErr:   `Failed checking if instance creation allowed: Storage pool "pool2" is not accessible from this project`,
		},
		{
			name:      "backup-same-name",
			config:    map[string]string{"limits.instances": "1"},
			instances: []recordedInstance{{name: "c1"}},
			req:       api.InstancesPost{Name: "c1", Source: api.InstanceSource{Type: "backup"}},
			wantErr:   `Reached maximum number of instances in project "p1"`,
		},
		{
			name:      "backup-refresh-flag",
			config:    memory("4GiB"),
			instances: []recordedInstance{{name: "c1", config: memory("3GiB")}},
			req:       api.InstancesPost{Name: "c1", InstancePut: api.InstancePut{Config: memory("3GiB")}, Source: api.InstanceSource{Type: "backup", Refresh: true}},
			wantErr:   aggregateErr("4GiB", "limits.memory"),
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			tx, cleanup := db.NewTestClusterTx(t)
			defer cleanup()

			ctx := context.Background()
			projectID, err := cluster.CreateProject(ctx, tx.Tx(), cluster.Project{Name: "p1"})
			require.NoError(t, err)

			err = cluster.CreateProjectConfig(ctx, tx.Tx(), projectID, test.config)
			require.NoError(t, err)

			if test.profileConfig != nil {
				profileID, err := cluster.CreateProfile(ctx, tx.Tx(), cluster.Profile{Project: "p1", Name: "lim"})
				require.NoError(t, err)

				err = cluster.CreateProfileConfig(ctx, tx.Tx(), profileID, test.profileConfig)
				require.NoError(t, err)
			}

			if test.volumeSize != "" {
				poolID, err := tx.CreateStoragePool(ctx, "pool1", "", "dir", nil)
				require.NoError(t, err)

				_, err = tx.CreateStoragePoolVolume(ctx, "p1", "vol1", "", db.StoragePoolVolumeTypeCustom, poolID, map[string]string{"size": test.volumeSize}, db.StoragePoolVolumeContentTypeFS, time.Now())
				require.NoError(t, err)
			}

			for _, inst := range test.instances {
				instID, err := cluster.CreateInstance(ctx, tx.Tx(), cluster.Instance{Project: "p1", Name: inst.name, Type: instancetype.Container, Architecture: 1, Node: "none"})
				require.NoError(t, err)

				if inst.config != nil {
					err = cluster.CreateInstanceConfig(ctx, tx.Tx(), instID, inst.config)
					require.NoError(t, err)
				}

				if inst.devices != nil {
					devices, err := cluster.APIToDevices(inst.devices)
					require.NoError(t, err)

					err = cluster.CreateInstanceDevices(ctx, tx.Tx(), instID, devices)
					require.NoError(t, err)
				}

				if inst.profiles != nil {
					err = cluster.UpdateInstanceProfiles(ctx, tx.Tx(), int(instID), "p1", inst.profiles)
					require.NoError(t, err)
				}
			}

			req := test.req
			req.Type = api.InstanceTypeContainer
			if req.Profiles == nil {
				req.Profiles = []string{}
			}

			err = project.AllowInstanceCreation(tx, "p1", req)
			if test.wantErr == "" {
				assert.NoError(t, err)
			} else {
				assert.EqualError(t, err, test.wantErr)
			}
		})
	}
}

// A snapshot that comes along with a copy may get a key that a restriction requires from its profile.
func TestAllowSnapshotImport_Profile(t *testing.T) {
	tx, cleanup := db.NewTestClusterTx(t)
	defer cleanup()

	ctx := context.Background()
	id, err := cluster.CreateProject(ctx, tx.Tx(), cluster.Project{Name: "p1"})
	require.NoError(t, err)

	err = cluster.CreateProjectConfig(ctx, tx.Tx(), id, map[string]string{"features.profiles": "true", "restricted": "true", "restricted.containers.privilege": "isolated"})
	require.NoError(t, err)

	profileID, err := cluster.CreateProfile(ctx, tx.Tx(), cluster.Profile{Project: "p1", Name: "isolated"})
	require.NoError(t, err)

	err = cluster.CreateProfileConfig(ctx, tx.Tx(), profileID, map[string]string{"security.idmap.isolated": "true"})
	require.NoError(t, err)

	good := db.InstanceArgs{Project: "p1", Name: "c1/snap0", Type: instancetype.Container, Snapshot: true, Profiles: []api.Profile{{Name: "isolated"}}}
	bad := db.InstanceArgs{Project: "p1", Name: "c1/snap1", Type: instancetype.Container, Snapshot: true}

	require.NoError(t, project.AllowSnapshotImport(tx, "p1"))
	require.NoError(t, project.AllowSnapshotImport(tx, "p1", good))
	require.Error(t, project.AllowSnapshotImport(tx, "p1", bad))

	// One forbidden snapshot refuses them all.
	require.Error(t, project.AllowSnapshotImport(tx, "p1", good, bad))
}

// The check as an update is recorded only looks at the limits, and lets a project over a limit lower its use.
func TestCheckInstanceUpdateLimits(t *testing.T) {
	tx, cleanup := db.NewTestClusterTx(t)
	defer cleanup()

	ctx := context.Background()
	id, err := cluster.CreateProject(ctx, tx.Tx(), cluster.Project{Name: "p1"})
	require.NoError(t, err)

	err = cluster.CreateProjectConfig(ctx, tx.Tx(), id, map[string]string{"restricted": "true", "limits.memory": "4GiB"})
	require.NoError(t, err)

	// The instances use 6GiB, and one of them predates a restriction.
	ids := map[string]int64{}
	for name, config := range map[string]map[string]string{
		"c1": {"limits.memory": "3GiB", "security.privileged": "true"},
		"c2": {"limits.memory": "3GiB"},
	} {
		instanceID, err := cluster.CreateInstance(ctx, tx.Tx(), cluster.Instance{Project: "p1", Name: name, Type: instancetype.Container, Architecture: 1, Node: "none"})
		require.NoError(t, err)

		err = cluster.CreateInstanceConfig(ctx, tx.Tx(), instanceID, config)
		require.NoError(t, err)
		ids[name] = instanceID
	}

	for memory, refused := range map[string]bool{"2560MiB": false, "3GiB": false, "3584MiB": true} {
		req := api.InstancePut{Config: map[string]string{"limits.memory": memory, "security.privileged": "true"}}
		err = project.CheckInstanceUpdateLimits(tx, "p1", "c1", int(ids["c1"]), req)
		if refused {
			require.ErrorContains(t, err, `"limits.memory"`, memory)
		} else {
			require.NoError(t, err, memory)
		}
	}
}
