package project_test

import (
	"context"
	"maps"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/internal/server/db/cluster"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/project"
	"github.com/lxc/incus/v7/shared/api"
)

const (
	issue628RootDisks = `Root disks in project "p1" need a size because of its disk limits`
	issue628RootState = `Root disks in project "p1" need a size.state because of its disk limits`
	issue628Volumes   = `Volumes in project "p1" need a size because of its disk limits`
	issue628Missing   = `has no "size" config set on the root device`
)

// issue628Root returns the devices of an instance or a profile with a root disk on pool "pa".
func issue628Root(config map[string]string) map[string]map[string]string {
	if config == nil {
		return map[string]map[string]string{}
	}

	root := map[string]string{"type": "disk", "path": "/", "pool": "pa"}
	maps.Copy(root, config)

	return map[string]map[string]string{"root": root}
}

// issue628ID returns the ID of an instance of the project "p1".
func issue628ID(t *testing.T, tx *db.ClusterTx, name string) int {
	t.Helper()

	id, err := tx.GetInstanceID(context.Background(), "p1", name)
	require.NoError(t, err)

	return id
}

// issue628Project creates the pools "pa" and "pb", and the project "p1" with the profile "prof" and the instances "c1" and "c2", which both use the profile.
func issue628Project(t *testing.T, limits map[string]string, instanceType instancetype.Type, profileRoot map[string]string, instanceRoot map[string]string) *db.ClusterTx {
	t.Helper()

	remoteDrivers := db.StorageRemoteDriverNames
	db.StorageRemoteDriverNames = func() []string { return nil }
	t.Cleanup(func() { db.StorageRemoteDriverNames = remoteDrivers })

	tx, cleanup := db.NewTestClusterTx(t)
	t.Cleanup(cleanup)

	devices := func(config map[string]string) map[string]cluster.Device {
		dbDevices, err := cluster.APIToDevices(issue628Root(config))
		require.NoError(t, err)

		return dbDevices
	}

	ctx := context.Background()
	for _, pool := range []string{"pa", "pb"} {
		_, err := tx.CreateStoragePool(ctx, pool, "", "dir", nil)
		require.NoError(t, err)
	}

	id, err := cluster.CreateProject(ctx, tx.Tx(), cluster.Project{Name: "p1"})
	require.NoError(t, err)

	config := map[string]string{"features.profiles": "true", "features.storage.volumes": "true"}
	maps.Copy(config, limits)
	err = cluster.CreateProjectConfig(ctx, tx.Tx(), id, config)
	require.NoError(t, err)

	profileID, err := cluster.CreateProfile(ctx, tx.Tx(), cluster.Profile{Project: "p1", Name: "prof"})
	require.NoError(t, err)

	err = cluster.UpdateProfileDevices(ctx, tx.Tx(), profileID, devices(profileRoot))
	require.NoError(t, err)

	// "c2" has its own root disk, so that the one of the profile only matters for "c1".
	for name, root := range map[string]map[string]string{"c1": instanceRoot, "c2": {"size": "1GiB"}} {
		instanceID, err := cluster.CreateInstance(ctx, tx.Tx(), cluster.Instance{Project: "p1", Name: name, Type: instanceType, Architecture: 1, Node: "none"})
		require.NoError(t, err)

		err = cluster.CreateInstanceDevices(ctx, tx.Tx(), instanceID, devices(root))
		require.NoError(t, err)

		err = cluster.UpdateInstanceProfiles(ctx, tx.Tx(), int(instanceID), "p1", []string{"prof"})
		require.NoError(t, err)
	}

	return tx
}

// issue628Check checks the outcome of a project check, an empty text stands for success.
func issue628Check(t *testing.T, err error, refused string) {
	t.Helper()

	if refused == "" {
		require.NoError(t, err)
		return
	}

	require.ErrorContains(t, err, refused)
}

// A new instance needs a root disk with a size where a disk limit of the project applies.
func TestAllowInstanceCreation_RootDiskSizeZero(t *testing.T) {
	size := func(value string) map[string]string { return map[string]string{"size": value} }
	disk := map[string]string{"limits.disk": "10GiB"}

	rows := []struct {
		name     string
		limits   map[string]string
		existing map[string]string
		profile  map[string]string
		root     map[string]string
		source   api.InstanceSource
		target   string
		vm       bool
		refused  string
	}{
		{name: "total", limits: disk, root: size("0"), refused: issue628RootDisks},
		{name: "total-unit", limits: disk, root: size("0GiB"), refused: issue628RootDisks},
		{name: "pool", limits: map[string]string{"limits.disk.pool.pa": "10GiB"}, root: size("0"), refused: issue628RootDisks},
		{name: "from-profile", limits: disk, profile: size("0"), refused: issue628RootDisks},
		{name: "copy", limits: disk, root: size("0"), source: api.InstanceSource{Type: "copy"}, refused: issue628RootDisks},
		{name: "refresh-new", limits: disk, root: size("0"), source: api.InstanceSource{Type: "copy", Refresh: true}, refused: issue628RootDisks},

		// A missing or unknown pool is replaced later by the one of the profiles or the only pool.
		{name: "unknown-pool", limits: map[string]string{"limits.disk.pool.pb": "10GiB"}, root: map[string]string{"size": "0", "pool": "elsewhere"}, source: api.InstanceSource{Type: "copy"}, refused: issue628RootDisks},
		{name: "migration-unknown-pool", limits: map[string]string{"limits.disk.pool.pb": "10GiB"}, root: map[string]string{"size": "0", "pool": "elsewhere"}, source: api.InstanceSource{Type: "migration"}, refused: issue628RootDisks},
		{name: "migration-no-pool", limits: map[string]string{"limits.disk.pool.pb": "10GiB"}, root: map[string]string{"size": "0", "pool": ""}, source: api.InstanceSource{Type: "migration"}, refused: issue628RootDisks},
		{name: "missing", limits: disk, root: size(""), refused: issue628Missing},
		{name: "vm", limits: disk, root: size("0"), vm: true, refused: issue628RootDisks},
		{name: "vm-state", limits: disk, root: map[string]string{"size": "1GiB", "size.state": "0"}, vm: true, refused: issue628RootState},

		// A refresh keeps the root disk of the existing instance.
		{name: "refresh-existing-copy", limits: disk, root: size("0"), source: api.InstanceSource{Type: "copy", Refresh: true}, target: "c1"},
		{name: "refresh-existing-migration", limits: disk, root: size("0"), source: api.InstanceSource{Type: "migration", Refresh: true}, target: "c1"},

		{name: "size", limits: disk, root: size("1GiB")},
		{name: "vm-size", limits: disk, root: size("1GiB"), vm: true},
		{name: "container-state", limits: disk, root: map[string]string{"size": "1GiB", "size.state": "0"}},
		{name: "size-from-profile", limits: disk, profile: size("1GiB")},
		{name: "size-over-profile", limits: disk, profile: size("0"), root: size("1GiB")},
		{name: "other-pool", limits: map[string]string{"limits.disk.pool.pb": "10GiB"}, root: size("0")},
		{name: "migration-other-pool", limits: map[string]string{"limits.disk.pool.pb": "10GiB"}, root: size("0"), source: api.InstanceSource{Type: "migration"}},
		{name: "migration-no-disk-limit", limits: map[string]string{"limits.instances": "10"}, root: map[string]string{"size": "0", "pool": "elsewhere"}, source: api.InstanceSource{Type: "migration"}},
		{name: "no-disk-limit", limits: map[string]string{"limits.instances": "10"}, root: size("0")},
		{name: "no-limit", root: size("0")},

		// The project has an instance without a size already.
		{name: "next-to-zero", limits: disk, existing: size("0"), root: size("1GiB")},
	}

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			existing := row.existing
			if existing == nil {
				existing = size("1GiB")
			}

			tx := issue628Project(t, row.limits, instancetype.Container, row.profile, existing)

			instanceType := api.InstanceTypeContainer
			if row.vm {
				instanceType = api.InstanceTypeVM
			}

			target := row.target
			if target == "" {
				target = "new"
			}

			req := api.InstancesPost{Name: target, Type: instanceType, Source: row.source, InstancePut: api.InstancePut{Profiles: []string{"prof"}, Devices: issue628Root(row.root)}}
			issue628Check(t, project.AllowInstanceCreation(tx, "p1", req), row.refused)
		})
	}
}

// An imported instance is recorded already when it's checked, which doesn't make its root disk an existing one.
func TestCheckInstanceAfterBackupImport_RootDiskSizeZero(t *testing.T) {
	for size, refused := range map[string]string{"0": issue628RootDisks, "1GiB": ""} {
		t.Run(size, func(t *testing.T) {
			tx := issue628Project(t, map[string]string{"limits.disk": "10GiB"}, instancetype.Container, nil, map[string]string{"size": size})

			req := api.InstancesPost{Name: "c1", Type: api.InstanceTypeContainer, Source: api.InstanceSource{Type: "backup"}, InstancePut: api.InstancePut{Profiles: []string{"prof"}, Devices: issue628Root(map[string]string{"size": size})}}
			issue628Check(t, project.CheckInstanceAfterBackupImport(tx, "p1", req), refused)
		})
	}
}

// An update can't take the size of a root disk away where a disk limit of the project applies, also not through a snapshot or a profile.
func TestAllowInstanceUpdate_RootDiskSizeZero(t *testing.T) {
	size := func(value string) map[string]string { return map[string]string{"size": value} }
	disk := map[string]string{"limits.disk": "10GiB"}
	pool := map[string]string{"limits.disk.pool.pa": "10GiB"}

	// Every row updates "c1".
	rows := []struct {
		name    string
		limits  map[string]string
		profile map[string]string
		root    map[string]string
		newRoot map[string]string
		vm      bool
		refused string
	}{
		{name: "zero", limits: disk, root: size("1GiB"), newRoot: size("0"), refused: issue628RootDisks},
		{name: "zero-pool", limits: pool, root: size("1GiB"), newRoot: size("0"), refused: issue628RootDisks},
		{name: "zero-over-profile", limits: disk, profile: size("1GiB"), newRoot: size("0"), refused: issue628RootDisks},
		{name: "zero-from-profile", limits: disk, profile: size("0"), root: size("1GiB"), refused: issue628RootDisks},
		{name: "zero-for-missing", limits: pool, root: size(""), newRoot: size("0"), refused: issue628RootDisks},
		{name: "zero-state", limits: disk, root: size("1GiB"), newRoot: map[string]string{"size": "1GiB", "size.state": "0"}, vm: true, refused: issue628RootState},
		{name: "zero-state-next-to-zero", limits: disk, root: size("0"), newRoot: map[string]string{"size": "0", "size.state": "0"}, vm: true, refused: issue628RootState},
		{name: "removed", limits: disk, root: size("1GiB"), newRoot: size(""), refused: issue628Missing},

		{name: "zero-stays", limits: disk, root: size("0"), newRoot: map[string]string{"size": "0", "limits.read": "10MB"}},
		{name: "zero-from-profile-stays", limits: disk, profile: size("0"), newRoot: size("0")},
		{name: "zero-gets-size", limits: disk, root: size("0"), newRoot: size("1GiB")},
		{name: "zero-state-stays", limits: disk, root: map[string]string{"size": "1GiB", "size.state": "0"}, newRoot: map[string]string{"size": "2GiB", "size.state": "0"}, vm: true},
		{name: "shrink", limits: disk, root: size("2GiB"), newRoot: size("1GiB")},
		{name: "zero-other-pool", limits: map[string]string{"limits.disk.pool.pb": "10GiB"}, root: size("1GiB"), newRoot: size("0")},
		{name: "zero-no-limit", root: size("1GiB"), newRoot: size("0")},
	}

	for _, row := range rows {
		for name, allow := range map[string]func(*db.ClusterTx, string, string, int, api.InstancePut) error{"move": project.AllowInstanceMove, "restore": project.AllowSnapshotRestore} {
			t.Run(row.name+"-"+name, func(t *testing.T) {
				instanceType := instancetype.Container
				if row.vm {
					instanceType = instancetype.VM
				}

				tx := issue628Project(t, row.limits, instanceType, row.profile, row.root)

				req := api.InstancePut{Profiles: []string{"prof"}, Devices: issue628Root(row.newRoot)}
				issue628Check(t, allow(tx, "p1", "c1", issue628ID(t, tx, "c1"), req), row.refused)

				// The other instance of the project isn't affected.
				req = api.InstancePut{Profiles: []string{"prof"}, Devices: issue628Root(size("2GiB"))}
				if row.name != "zero-for-missing" {
					require.NoError(t, allow(tx, "p1", "c2", issue628ID(t, tx, "c2"), req))
				}
			})
		}
	}
}

// An update of a profile can't take the size of a root disk away from the instances that get it from there.
func TestAllowProfileUpdate_RootDiskSizeZero(t *testing.T) {
	size := func(value string) map[string]string { return map[string]string{"size": value} }
	disk := map[string]string{"limits.disk": "10GiB"}

	// Every row updates "prof", which "c1" uses.
	rows := []struct {
		name    string
		limits  map[string]string
		profile map[string]string
		root    map[string]string
		newRoot map[string]string
		refused string
	}{
		{name: "zero", limits: disk, profile: size("1GiB"), newRoot: size("0"), refused: issue628RootDisks},
		{name: "zero-pool", limits: map[string]string{"limits.disk.pool.pa": "10GiB"}, profile: size("1GiB"), newRoot: size("0"), refused: issue628RootDisks},
		{name: "removed", limits: disk, profile: size("1GiB"), newRoot: size(""), refused: issue628Missing},

		{name: "zero-stays", limits: disk, profile: size("0"), newRoot: map[string]string{"size": "0", "limits.read": "10MB"}},
		{name: "zero-gets-size", limits: disk, profile: size("0"), newRoot: size("1GiB")},
		{name: "shrink", limits: disk, profile: size("2GiB"), newRoot: size("1GiB")},
		{name: "zero-unused", limits: disk, profile: size("1GiB"), root: size("1GiB"), newRoot: size("0")},
		{name: "zero-no-limit", profile: size("1GiB"), newRoot: size("0")},
	}

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			tx := issue628Project(t, row.limits, instancetype.Container, row.profile, row.root)

			err := project.AllowProfileUpdate(tx, "p1", "prof", api.ProfilePut{Devices: issue628Root(row.newRoot)})
			issue628Check(t, err, row.refused)

			// Whoever may change the profile doesn't have to know the instances.
			if row.refused == issue628RootDisks {
				require.NotContains(t, err.Error(), "c1")
			}
		})
	}
}

// A custom volume without a size can't be moved to where a disk limit of the project applies.
func TestAllowVolumeMove_SizeZero(t *testing.T) {
	rows := []struct {
		name       string
		limits     map[string]string
		srcProject string
		size       string
		refused    string
	}{
		{name: "other-project", limits: map[string]string{"limits.disk": "10GiB"}, srcProject: "default", size: "0", refused: issue628Volumes},
		{name: "other-project-pool", limits: map[string]string{"limits.disk.pool.pa": "10GiB"}, srcProject: "default", size: "0", refused: issue628Volumes},
		{name: "same-project-pool", limits: map[string]string{"limits.disk.pool.pa": "10GiB"}, srcProject: "p1", size: "0", refused: issue628Volumes},
		{name: "same-project", limits: map[string]string{"limits.disk": "10GiB"}, srcProject: "p1", size: "0", refused: issue628Volumes},

		{name: "size", limits: map[string]string{"limits.disk": "10GiB"}, srcProject: "default", size: "1GiB"},
		{name: "other-pool", limits: map[string]string{"limits.disk.pool.pb": "10GiB"}, srcProject: "default", size: "0"},
	}

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			tx := issue628Project(t, row.limits, instancetype.Container, nil, map[string]string{"size": "1GiB"})

			// Every row moves the volume "v1" from pool "pb" to pool "pa" in "p1".
			ctx := context.Background()
			pool, err := tx.GetStoragePoolID(ctx, "pb")
			require.NoError(t, err)

			config := map[string]string{"size": row.size}
			volumeID := int64(-1)
			if row.srcProject == "p1" {
				volumeID, err = tx.CreateStoragePoolVolume(ctx, "p1", "v1", "", db.StoragePoolVolumeTypeCustom, pool, config, db.StoragePoolVolumeContentTypeFS, time.Now())
				require.NoError(t, err)
			}

			vol := &api.StorageVolume{Name: "v1", StorageVolumePut: api.StorageVolumePut{Config: config}}
			issue628Check(t, project.AllowVolumeMove(tx, row.srcProject, volumeID, "p1", "pa", vol, "v1"), row.refused)
		})
	}
}
