package main

import (
	"context"
	"maps"
	"os"
	"path/filepath"
	"time"

	"go.yaml.in/yaml/v4"

	backupConfig "github.com/lxc/incus/v7/internal/server/backup/config"
	"github.com/lxc/incus/v7/internal/server/db"
	dbCluster "github.com/lxc/incus/v7/internal/server/db/cluster"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/project"
	storageDrivers "github.com/lxc/incus/v7/internal/server/storage/drivers"
	"github.com/lxc/incus/v7/shared/api"
)

// issue715HostState returns what a running instance records of the host's interfaces behind its NICs.
func issue715HostState() map[string]string {
	return map[string]string{
		"volatile.eth0.host_name":            "enp1s0",
		"volatile.eth0.last_state.hwaddr":    "10:66:6a:00:00:aa",
		"volatile.eth0.last_state.mtu":       "1500",
		"volatile.eth1.last_state.vf.hwaddr": "10:66:6a:00:00:bb",
	}
}

// issue715Projects restricts the default project and creates the restricted project p2.
func (s *daemonTestSuite) issue715Projects() {
	err := s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		id, err := dbCluster.GetProjectID(ctx, tx.Tx(), api.ProjectDefaultName)
		if err != nil {
			return err
		}

		err = dbCluster.CreateProjectConfig(ctx, tx.Tx(), id, map[string]string{"restricted": "true"})
		if err != nil {
			return err
		}

		id, err = dbCluster.CreateProject(ctx, tx.Tx(), dbCluster.Project{Name: "p2"})
		if err != nil {
			return err
		}

		return dbCluster.CreateProjectConfig(ctx, tx.Tx(), id, map[string]string{"restricted": "true", "restricted.snapshots": "allow"})
	})
	s.Require().NoError(err)
}

// issue715Hosts returns the recorded state of the host's interfaces of an instance.
func (s *daemonTestSuite) issue715Hosts(projectName string, name string) map[string]string {
	inst, err := instance.LoadByProjectAndName(s.d.State(), projectName, name)
	s.Require().NoError(err)

	hosts := map[string]string{}
	for key := range issue715HostState() {
		value, ok := inst.LocalConfig()[key]
		if ok {
			hosts[key] = value
		}
	}

	return hosts
}

// TestIssue715HostState checks that an instance in a restricted project that carries the MAC addresses of the host's interfaces
// can still be edited, copied, restored and moved, while a user can't change these addresses.
func (s *instanceMoveTestSuite) TestIssue715HostState() {
	client := s.setupMoveSource()
	defer client.Disconnect()

	st := s.d.State()
	load := func(projectName string, name string) instance.Instance {
		inst, err := instance.LoadByProjectAndName(st, projectName, name)
		s.Require().NoError(err)

		return inst
	}

	// Clients send the whole config back.
	put := func(change func(config map[string]string)) error {
		inst, etag, err := client.GetInstance("c1")
		s.Require().NoError(err)
		change(inst.Config)
		op, err := client.UpdateInstance("c1", inst.Writable(), etag)

		return liveMoveWait(op, err)
	}

	// Only a restricted project keeps them from its users.
	s.NoError(put(func(config map[string]string) { config["volatile.eth0.last_state.hwaddr"] = "10:66:6a:00:00:dd" }), "unrestricted")
	s.Equal(map[string]string{"volatile.eth0.last_state.hwaddr": "10:66:6a:00:00:dd"}, s.issue715Hosts(api.ProjectDefaultName, "c1"))

	hostState := issue715HostState()
	s.Require().NoError(load(api.ProjectDefaultName, "c1").VolatileSet(hostState))
	s.Require().NoError(load(api.ProjectDefaultName, "c1").Snapshot("running", time.Time{}, false))
	s.issue715Projects()

	s.NoError(put(func(config map[string]string) { config["user.note"] = "put" }), "edit")
	s.NoError(put(func(config map[string]string) { config["volatile.eth0.hwaddr"] = "10:66:6a:00:00:01" }), "own MAC address")
	s.Equal("10:66:6a:00:00:01", load(api.ProjectDefaultName, "c1").LocalConfig()["volatile.eth0.hwaddr"])
	s.NoError(put(func(config map[string]string) { delete(config, "volatile.eth0.hwaddr") }), "own MAC address unset")

	_, _, err := client.RawQuery("PATCH", "/1.0/instances/c1", map[string]any{"config": map[string]string{"user.note": "patch"}}, "")
	s.NoError(err, "patch")
	s.Equal("patch", load(api.ProjectDefaultName, "c1").LocalConfig()["user.note"])
	s.Equal(hostState, s.issue715Hosts(api.ProjectDefaultName, "c1"))

	// Nobody else sets these addresses. A PUT keeps them, as an older client sends those of its source after a refresh.
	for _, key := range []string{"volatile.eth0.last_state.hwaddr", "volatile.eth1.last_state.vf.hwaddr", "volatile.eth2.last_state.hwaddr"} {
		s.NoError(put(func(config map[string]string) { config[key] = "10:66:6a:00:be:ef" }), key)
		s.NoError(put(func(config map[string]string) { delete(config, key) }), key)
		s.Equal(hostState, s.issue715Hosts(api.ProjectDefaultName, "c1"))
		s.NotContains(load(api.ProjectDefaultName, "c1").LocalConfig(), "volatile.eth2.last_state.hwaddr")

		_, _, err = client.RawQuery("PATCH", "/1.0/instances/c1", map[string]any{"config": map[string]string{key: "10:66:6a:00:be:ef"}}, "")
		s.ErrorContains(err, `"`+key+`" on container "c1" in project "default" is forbidden`)
	}

	s.ErrorContains(put(func(config map[string]string) { config["volatile.eth0.last_state.mtu"] = "9000" }), "Changing ")
	s.ErrorContains(put(func(config map[string]string) { clear(config) }), "Removing ")
	s.Equal(hostState, s.issue715Hosts(api.ProjectDefaultName, "c1"))

	// A copy goes ahead without them, also from a client that sends them.
	source, _, err := client.GetInstance("c1")
	s.Require().NoError(err)
	op, err := client.CreateInstance(api.InstancesPost{Name: "c2", Type: api.InstanceTypeContainer, InstancePut: source.Writable(), Source: api.InstanceSource{Type: "copy", Source: "c1", InstanceOnly: true}})
	s.Require().NoError(liveMoveWait(op, err), "copy")
	s.createVolumeRecord("c2", daemonTestSuiteDefaultStoragePool)
	s.Empty(s.issue715Hosts(api.ProjectDefaultName, "c2"))

	// A restore keeps the current values, not the snapshot's.
	current := maps.Clone(hostState)
	current["volatile.eth0.last_state.hwaddr"] = "10:66:6a:00:00:cc"
	s.Require().NoError(load(api.ProjectDefaultName, "c1").VolatileSet(current))
	op, err = client.UpdateInstance("c1", api.InstancePut{Restore: "running"}, "")
	s.Require().NoError(liveMoveWait(op, err), "restore")
	s.Equal(current, s.issue715Hosts(api.ProjectDefaultName, "c1"))

	// Moves to another pool and into another restricted project.
	inst := load(api.ProjectDefaultName, "c1")
	tmpName, err := instance.MoveTemporaryName(inst)
	s.Require().NoError(err)
	s.createVolumeRecord(tmpName, "poolB")
	s.startDaemonProxy()

	move := func(req api.InstancePost) error {
		return migrateInstance(context.Background(), st, load(api.ProjectDefaultName, "c1"), req, nil, nil, "", false, &operations.Operation{}, func(api.Operation) {})
	}

	s.Require().NoError(move(api.InstancePost{Pool: "poolB", Migration: true}), "pool move")
	s.Equal("poolB", load(api.ProjectDefaultName, "c1").ExpandedDevices()["root"]["pool"])

	s.Require().NoError(load(api.ProjectDefaultName, "c1").VolatileSet(current))
	s.Require().NoError(st.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		poolID, err := tx.GetStoragePoolID(ctx, "poolB")
		if err != nil {
			return err
		}

		_, err = tx.CreateStoragePoolVolume(ctx, "p2", "c1", "", db.StoragePoolVolumeTypeContainer, poolID, nil, db.StoragePoolVolumeContentTypeFS, time.Now())

		return err
	}))
	s.Require().NoError(move(api.InstancePost{Project: "p2", Migration: true}), "project move")
	s.Empty(s.issue715Hosts("p2", "c1"))
}

// TestIssue715HostState checks that a backup of a running instance can be imported into a restricted project.
func (s *importDeviceOverrideTestSuite) TestIssue715HostState() {
	s.issue715Projects()

	config := issue715HostState()
	config["user.note"] = "imported"
	config["volatile.eth0.hwaddr"] = "10:66:6a:00:00:01"
	conf := backupConfig.Config{
		Container: &api.Instance{
			Name: "c1",
			Type: string(api.InstanceTypeContainer),
			InstancePut: api.InstancePut{
				Architecture: "x86_64",
				Profiles:     []string{"default"},
				Config:       config,
				Devices:      map[string]map[string]string{"root": {"type": "disk", "path": "/", "pool": daemonTestSuiteDefaultStoragePool}},
			},
			ExpandedConfig: maps.Clone(config),
		},
		Pool:   &api.StoragePool{Name: daemonTestSuiteDefaultStoragePool, Driver: "mock"},
		Volume: &api.StorageVolume{Name: "c1", Type: "container"},
	}

	mountPath := storageDrivers.GetVolumeMountPath(daemonTestSuiteDefaultStoragePool, storageDrivers.VolumeTypeContainer, project.Instance("p2", "c1"))
	s.Require().NoError(os.MkdirAll(mountPath, 0o711))
	data, err := yaml.Dump(&conf, yaml.WithV2Defaults())
	s.Require().NoError(err)
	s.Require().NoError(os.WriteFile(filepath.Join(mountPath, "backup.yaml"), data, 0o600))

	s.Require().NoError(internalImportFromBackup(context.Background(), s.d.State(), "p2", "c1", true, nil, nil))
	inst, err := instance.LoadByProjectAndName(s.d.State(), "p2", "c1")
	s.Require().NoError(err)
	s.Equal("imported", inst.LocalConfig()["user.note"])
	s.Equal("10:66:6a:00:00:01", inst.LocalConfig()["volatile.eth0.hwaddr"])
	s.Empty(s.issue715Hosts("p2", "c1"))
}
