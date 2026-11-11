package project_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/internal/server/db/cluster"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/project"
	"github.com/lxc/incus/v7/shared/api"
)

// issue676Tx returns a transaction with the pool "pa" and the profile "shared" of the default project.
func issue676Tx(t *testing.T, profile api.ProfilePut) *db.ClusterTx {
	t.Helper()

	remoteDrivers := db.StorageRemoteDriverNames
	db.StorageRemoteDriverNames = func() []string { return nil }
	t.Cleanup(func() { db.StorageRemoteDriverNames = remoteDrivers })

	tx, cleanup := db.NewTestClusterTx(t)
	t.Cleanup(cleanup)

	_, err := tx.CreateStoragePool(context.Background(), "pa", "", "dir", nil)
	require.NoError(t, err)

	issue676Profile(t, tx, api.ProjectDefaultName, profile)

	return tx
}

// issue676Profile creates the profile "shared" in the given project.
func issue676Profile(t *testing.T, tx *db.ClusterTx, projectName string, profile api.ProfilePut) {
	t.Helper()

	ctx := context.Background()
	id, err := cluster.CreateProfile(ctx, tx.Tx(), cluster.Profile{Project: projectName, Name: "shared"})
	require.NoError(t, err)

	err = cluster.UpdateProfileConfig(ctx, tx.Tx(), id, profile.Config)
	require.NoError(t, err)

	devices, err := cluster.APIToDevices(profile.Devices)
	require.NoError(t, err)

	err = cluster.UpdateProfileDevices(ctx, tx.Tx(), id, devices)
	require.NoError(t, err)
}

// issue676Project creates a project with the container "c1", which uses the given profiles and root disk.
func issue676Project(t *testing.T, tx *db.ClusterTx, name string, config map[string]string, profiles []string, root map[string]string) {
	t.Helper()

	ctx := context.Background()
	id, err := cluster.CreateProject(ctx, tx.Tx(), cluster.Project{Name: name})
	require.NoError(t, err)

	err = cluster.CreateProjectConfig(ctx, tx.Tx(), id, config)
	require.NoError(t, err)

	if config["features.profiles"] == "true" {
		issue676Profile(t, tx, name, api.ProfilePut{Devices: issue628Root(map[string]string{"size": "5GiB"})})
	}

	instanceID, err := cluster.CreateInstance(ctx, tx.Tx(), cluster.Instance{Project: name, Name: "c1", Type: instancetype.Container, Architecture: 1, Node: "none"})
	require.NoError(t, err)

	devices, err := cluster.APIToDevices(issue628Root(root))
	require.NoError(t, err)

	err = cluster.CreateInstanceDevices(ctx, tx.Tx(), instanceID, devices)
	require.NoError(t, err)

	err = cluster.UpdateInstanceProfiles(ctx, tx.Tx(), int(instanceID), name, profiles)
	require.NoError(t, err)
}

// A profile of the default project is checked against the limits of the projects whose instances use it.
func TestAllowProfileUpdate_SharedProfile(t *testing.T) {
	size := func(value string) map[string]map[string]string { return issue628Root(map[string]string{"size": value}) }
	profile := api.ProfilePut{Config: map[string]string{"limits.memory": "1GiB"}, Devices: size("5GiB")}
	disk := map[string]string{"limits.disk": "10GiB"}

	rows := []struct {
		name     string
		config   map[string]string
		profiles []string
		root     map[string]string
		update   api.ProfilePut
		refused  string
	}{
		{name: "raised-past-total-limit", config: disk, profiles: []string{"shared"}, update: api.ProfilePut{Devices: size("20GiB")}, refused: `Reached maximum aggregate value "10GiB" for "limits.disk" in project "p1"`},
		{name: "raised-past-pool-limit", config: map[string]string{"limits.disk.pool.pa": "10GiB"}, profiles: []string{"shared"}, update: api.ProfilePut{Devices: size("20GiB")}, refused: `Reached maximum aggregate value "10GiB" for "limits.disk.pool.pa" in project "p1"`},
		{name: "raised-past-memory-limit", config: map[string]string{"limits.memory": "2GiB"}, profiles: []string{"shared"}, update: api.ProfilePut{Config: map[string]string{"limits.memory": "3GiB"}, Devices: size("5GiB")}, refused: `Reached maximum aggregate value "2GiB" for "limits.memory" in project "p1"`},
		{name: "size-zero", config: disk, profiles: []string{"shared"}, update: api.ProfilePut{Devices: size("0")}, refused: issue628RootDisks},
		{name: "raised-within-limit", config: disk, profiles: []string{"shared"}, update: api.ProfilePut{Devices: size("8GiB")}},
		{name: "over-limit-raised", config: map[string]string{"limits.disk.pool.pa": "1GiB"}, profiles: []string{"shared"}, update: api.ProfilePut{Devices: size("6GiB")}, refused: `Reached maximum aggregate value "1GiB" for "limits.disk.pool.pa" in project "p1"`},
		{name: "over-limit-unrelated", config: map[string]string{"limits.disk.pool.pa": "1GiB"}, profiles: []string{"shared"}, update: api.ProfilePut{Description: "changed", Config: profile.Config, Devices: size("5GiB")}},
		{name: "over-limit-lowered", config: map[string]string{"limits.disk.pool.pa": "1GiB"}, profiles: []string{"shared"}, update: api.ProfilePut{Devices: size("3GiB")}},
		{name: "own-root-disk", config: disk, profiles: []string{"shared"}, root: map[string]string{"size": "1GiB"}, update: api.ProfilePut{Devices: size("20GiB")}},
		{name: "unused", config: disk, profiles: []string{}, root: map[string]string{"size": "1GiB"}, update: api.ProfilePut{Devices: size("20GiB")}},
		{name: "own-profiles", config: map[string]string{"features.profiles": "true", "limits.disk": "10GiB"}, profiles: []string{"shared"}, update: api.ProfilePut{Devices: size("20GiB")}},
		{name: "no-limit", config: map[string]string{}, profiles: []string{"shared"}, update: api.ProfilePut{Devices: size("20GiB")}},
	}

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			tx := issue676Tx(t, profile)
			issue676Project(t, tx, "p1", row.config, row.profiles, row.root)

			err := project.AllowProfileUpdate(tx, api.ProjectDefaultName, "shared", row.update)
			issue628Check(t, err, row.refused)
		})
	}

	// Another instance or a volume without a size, from before the limit, doesn't block the profile, but its own size still counts.
	t.Run("unknown-usage", func(t *testing.T) {
		unset := map[string]string{}
		for _, row := range []struct {
			name    string
			update  api.ProfilePut
			refused string
		}{
			{name: "unrelated", update: api.ProfilePut{Description: "changed", Config: profile.Config, Devices: profile.Devices}},
			{name: "raised", update: api.ProfilePut{Devices: size("20GiB")}, refused: `Reached maximum aggregate value "10GiB" for "limits.disk" in project "p1"`},
			{name: "size-removed", update: api.ProfilePut{Devices: issue628Root(unset)}, refused: `The use of "limits.disk" in project "p1" can't be determined with this profile`},
		} {
			for _, volume := range []bool{false, true} {
				tx := issue676Tx(t, profile)
				issue676Project(t, tx, "p1", disk, []string{"shared"}, nil)

				ctx := context.Background()
				if volume {
					poolID, err := tx.GetStoragePoolID(ctx, "pa")
					require.NoError(t, err)

					_, err = tx.CreateStoragePoolVolume(ctx, "p1", "v1", "", db.StoragePoolVolumeTypeCustom, poolID, nil, db.StoragePoolVolumeContentTypeFS, time.Now())
					require.NoError(t, err)
				} else {
					id, err := cluster.CreateInstance(ctx, tx.Tx(), cluster.Instance{Project: "p1", Name: "c2", Type: instancetype.Container, Architecture: 1, Node: "none"})
					require.NoError(t, err)

					devices, err := cluster.APIToDevices(issue628Root(unset))
					require.NoError(t, err)

					err = cluster.CreateInstanceDevices(ctx, tx.Tx(), id, devices)
					require.NoError(t, err)
				}

				err := project.AllowProfileUpdate(tx, api.ProjectDefaultName, "shared", row.update)
				issue628Check(t, err, row.refused)
				if err != nil {
					require.NotRegexp(t, `"(c1|c2|v1)"`, err.Error())
				}
			}
		}
	})

	// Nor does an error name an instance if the profile had no size before either.
	t.Run("root-disk-removed", func(t *testing.T) {
		tx := issue676Tx(t, api.ProfilePut{Devices: issue628Root(map[string]string{})})
		issue676Project(t, tx, "p1", disk, []string{"shared"}, nil)

		err := project.AllowProfileUpdate(tx, api.ProjectDefaultName, "shared", api.ProfilePut{})
		require.ErrorContains(t, err, `The use of "limits.disk" in project "p1" can't be determined with this profile`)
		require.NotContains(t, err.Error(), "c1")
	})

	// The limits of every project that uses the profile count.
	t.Run("second-project", func(t *testing.T) {
		tx := issue676Tx(t, profile)
		issue676Project(t, tx, "p1", map[string]string{}, []string{"shared"}, nil)
		issue676Project(t, tx, "p2", disk, []string{"shared"}, nil)

		err := project.AllowProfileUpdate(tx, api.ProjectDefaultName, "shared", api.ProfilePut{Devices: size("20GiB")})
		require.ErrorContains(t, err, `for "limits.disk" in project "p2"`)
	})
}

// A profile of the default project is checked against the restrictions of the projects whose instances use it.
func TestAllowProfileUpdate_SharedProfileRestrictions(t *testing.T) {
	size := func(value string) map[string]map[string]string { return issue628Root(map[string]string{"size": value}) }
	profile := api.ProfilePut{Devices: size("5GiB")}
	privileged := api.ProfilePut{Config: map[string]string{"security.privileged": "true"}, Devices: size("5GiB")}
	refused := `Profile isn't allowed by the restrictions of project "p1"`

	rows := []struct {
		name     string
		config   map[string]string
		profiles []string
		root     map[string]string
		update   api.ProfilePut
		refused  string
	}{
		{name: "forbidden", config: map[string]string{"restricted": "true"}, profiles: []string{"shared"}, update: privileged, refused: refused},
		{name: "allowed-by-restriction", config: map[string]string{"restricted": "true", "restricted.containers.privilege": "allow"}, profiles: []string{"shared"}, update: privileged},
		{name: "harmless", config: map[string]string{"restricted": "true"}, profiles: []string{"shared"}, update: api.ProfilePut{Description: "changed", Devices: size("6GiB")}},
		{name: "over-limit-harmless", config: map[string]string{"restricted": "true", "limits.disk": "1GiB"}, profiles: []string{"shared"}, update: api.ProfilePut{Description: "changed", Devices: size("5GiB")}},
		{name: "unused", config: map[string]string{"restricted": "true"}, profiles: []string{}, root: map[string]string{"size": "1GiB"}, update: privileged},
		{name: "own-profiles", config: map[string]string{"restricted": "true", "features.profiles": "true"}, profiles: []string{"shared"}, update: privileged},
		{name: "not-restricted", config: map[string]string{}, profiles: []string{"shared"}, update: privileged},
	}

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			tx := issue676Tx(t, profile)
			issue676Project(t, tx, "p1", row.config, row.profiles, row.root)

			err := project.AllowProfileUpdate(tx, api.ProjectDefaultName, "shared", row.update)
			issue628Check(t, err, row.refused)
			if err != nil {
				require.NotContains(t, err.Error(), "c1")
			}
		})
	}

	// A forbidden profile that the project doesn't use can't block a harmless change of another one.
	t.Run("other-profile", func(t *testing.T) {
		tx := issue676Tx(t, profile)
		issue676Project(t, tx, "p1", map[string]string{"restricted": "true"}, []string{"shared"}, nil)

		ctx := context.Background()
		id, err := cluster.CreateProfile(ctx, tx.Tx(), cluster.Profile{Project: api.ProjectDefaultName, Name: "other"})
		require.NoError(t, err)

		err = cluster.UpdateProfileConfig(ctx, tx.Tx(), id, privileged.Config)
		require.NoError(t, err)

		err = project.AllowProfileUpdate(tx, api.ProjectDefaultName, "shared", api.ProfilePut{Description: "changed", Devices: profile.Devices})
		require.NoError(t, err)
	})
}

// A change that doesn't raise a total is accepted while the project is over that limit.
func TestAllowInstanceUpdate_OverLimit(t *testing.T) {
	size := func(value string) map[string]string { return map[string]string{"size": value} }
	pool := map[string]string{"limits.disk.pool.pa": "1GiB"}
	memory := map[string]string{"limits.memory": "2GiB"}

	rows := []struct {
		name    string
		limits  map[string]string
		config  map[string]string
		current map[string]string
		update  map[string]string
		restore bool
		volume  bool
		refused string
	}{
		{name: "lowered-pool-limit", limits: pool, update: size("3GiB")},
		{name: "lowered-total-limit", limits: map[string]string{"limits.disk": "1GiB"}, update: size("3GiB")},
		{name: "lowered-restore", limits: pool, update: size("3GiB"), restore: true},
		{name: "lowered-less-than-a-volume", limits: pool, update: size("4GiB"), volume: true},
		{name: "unchanged", limits: pool, update: size("5GiB")},
		{name: "raised", limits: pool, update: size("6GiB"), refused: `Reached maximum aggregate value "1GiB" for "limits.disk.pool.pa" in project "p1"`},
		{name: "raised-restore", limits: pool, update: size("6GiB"), restore: true, refused: `Reached maximum aggregate value "1GiB" for "limits.disk.pool.pa" in project "p1"`},
		{name: "raised-past-limit", limits: map[string]string{"limits.disk.pool.pa": "7GiB"}, update: size("7GiB"), refused: `Reached maximum aggregate value "7GiB" for "limits.disk.pool.pa" in project "p1"`},
		{name: "unknown-before", limits: pool, current: map[string]string{}, update: size("3GiB"), refused: `Reached maximum aggregate value "1GiB" for "limits.disk.pool.pa" in project "p1"`},
		{name: "saturated-total", limits: pool, current: size("9223372036854775807"), update: size("9223372036854775806"), refused: `Reached maximum aggregate value "1GiB" for "limits.disk.pool.pa" in project "p1"`},
		{name: "lowered-disk-over-memory-limit", limits: map[string]string{"limits.disk.pool.pa": "1GiB", "limits.memory": "2GiB"}, config: memory, update: size("3GiB")},
		{name: "raised-memory-while-shrinking", limits: map[string]string{"limits.disk.pool.pa": "1GiB", "limits.memory": "2GiB"}, config: map[string]string{"limits.memory": "3GiB"}, update: size("3GiB"), refused: `Reached maximum aggregate value "2GiB" for "limits.memory" in project "p1"`},
	}

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			current := row.current
			if current == nil {
				current = size("5GiB")
			}

			tx := issue628Project(t, row.limits, instancetype.Container, current, nil)

			// "c1" is over the memory limit alone, with the memory of "c2" on top.
			if row.config != nil {
				ctx := context.Background()
				for _, name := range []string{"c1", "c2"} {
					id, err := cluster.GetInstanceID(ctx, tx.Tx(), "p1", name)
					require.NoError(t, err)

					err = cluster.CreateInstanceConfig(ctx, tx.Tx(), id, memory)
					require.NoError(t, err)
				}
			}

			if row.volume {
				poolID, err := tx.GetStoragePoolID(context.Background(), "pa")
				require.NoError(t, err)

				_, err = tx.CreateStoragePoolVolume(context.Background(), "p1", "v1", "", db.StoragePoolVolumeTypeCustom, poolID, size("2GiB"), db.StoragePoolVolumeContentTypeFS, time.Now())
				require.NoError(t, err)
			}

			allow := project.AllowInstanceUpdateInPlace
			if row.restore {
				allow = project.AllowSnapshotRestore
			}

			// The check of a move doesn't know the target pool yet, so the project has to be within its limits.
			if row.refused == "" {
				err := project.AllowInstanceMove(tx, "p1", "c1", issue628ID(t, tx, "c1"), api.InstancePut{Config: row.config, Profiles: []string{"prof"}, Devices: issue628Root(row.update)})
				require.ErrorContains(t, err, "Reached maximum aggregate value")
			}

			err := allow(tx, "p1", "c1", issue628ID(t, tx, "c1"), api.InstancePut{Config: row.config, Profiles: []string{"prof"}, Devices: issue628Root(row.update)})
			issue628Check(t, err, row.refused)
		})
	}
}

// A change of a project's own profile that doesn't raise a total is accepted while the project is over that limit.
func TestAllowProfileUpdate_OverLimit(t *testing.T) {
	for _, row := range []struct{ size, refused string }{
		{size: "3GiB"},
		{size: "5GiB"},
		{size: "6GiB", refused: `Reached maximum aggregate value "1GiB" for "limits.disk.pool.pa" in project "p1"`},
	} {
		t.Run(row.size, func(t *testing.T) {
			tx := issue628Project(t, map[string]string{"limits.disk.pool.pa": "1GiB"}, instancetype.Container, map[string]string{"size": "5GiB"}, nil)

			err := project.AllowProfileUpdate(tx, "p1", "prof", api.ProfilePut{Devices: issue628Root(map[string]string{"size": row.size})})
			issue628Check(t, err, row.refused)
		})
	}
}

// A limit whose use wasn't known before the change doesn't matter for another one that the project exceeds.
func TestAllowInstanceUpdate_OverLimitUnknownOther(t *testing.T) {
	tx := issue628Project(t, map[string]string{"limits.disk.pool.pa": "1GiB", "limits.memory": "4GiB"}, instancetype.Container, map[string]string{"size": "5GiB"}, nil)

	ctx := context.Background()
	id, err := cluster.GetInstanceID(ctx, tx.Tx(), "p1", "c2")
	require.NoError(t, err)

	err = cluster.CreateInstanceConfig(ctx, tx.Tx(), id, map[string]string{"limits.memory": "1GiB"})
	require.NoError(t, err)

	update := api.InstancePut{Config: map[string]string{"limits.memory": "1GiB"}, Profiles: []string{"prof"}}
	require.NoError(t, project.AllowInstanceUpdateInPlace(tx, "p1", "c1", issue628ID(t, tx, "c1"), update))

	update.Config["limits.memory"] = "4GiB"
	require.ErrorContains(t, project.AllowInstanceUpdateInPlace(tx, "p1", "c1", issue628ID(t, tx, "c1"), update), `for "limits.memory" in project "p1"`)
}
