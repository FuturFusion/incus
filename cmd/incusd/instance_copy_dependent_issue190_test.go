package main

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/suite"

	"github.com/lxc/incus/v7/internal/rsync"
	"github.com/lxc/incus/v7/internal/server/db"
	dbCluster "github.com/lxc/incus/v7/internal/server/db/cluster"
	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/project"
	storagePools "github.com/lxc/incus/v7/internal/server/storage"
	internalUtil "github.com/lxc/incus/v7/internal/util"
	"github.com/lxc/incus/v7/shared/api"
)

// issue190Suite runs copies of dependent volumes on real dir pools.
type issue190Suite struct {
	daemonTestSuite
}

func TestIssue190CopyDependent(t *testing.T) {
	suite.Run(t, &issue190Suite{})
}

const issue190Project = "issue190-project"

// dirPool creates a dir pool with its volume directories.
func (s *issue190Suite) dirPool(name string, config map[string]string) int64 {
	poolPath := internalUtil.VarPath("storage-pools", name)
	for _, dir := range []string{"containers", "containers-snapshots", "custom", "custom-snapshots"} {
		s.Require().NoError(os.MkdirAll(filepath.Join(poolPath, dir), 0o711))
	}

	poolConfig := map[string]string{"source": poolPath}
	for k, v := range config {
		poolConfig[k] = v
	}

	id, err := dbStoragePoolCreateAndUpdateCache(context.Background(), s.d.State(), name, "", "dir", poolConfig)
	s.Require().NoError(err)

	return id
}

// project creates a project with its own storage volumes, and its own profiles if asked.
func (s *issue190Suite) project(name string, profiles bool) {
	config := map[string]string{"features.storage.volumes": "true"}
	if profiles {
		config["features.profiles"] = "true"
	}

	err := s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		id, err := dbCluster.CreateProject(ctx, tx.Tx(), dbCluster.Project{Name: name})
		if err != nil {
			return err
		}

		return dbCluster.CreateProjectConfig(ctx, tx.Tx(), id, config)
	})
	s.Require().NoError(err)
}

// profile creates a profile holding the disk "data".
func (s *issue190Suite) profile(projectName string, name string, disk deviceConfig.Device) {
	err := s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		id, err := dbCluster.CreateProfile(ctx, tx.Tx(), dbCluster.Profile{Project: projectName, Name: name})
		if err != nil {
			return err
		}

		devices, err := dbCluster.APIToDevices(map[string]map[string]string{"data": disk})
		if err != nil {
			return err
		}

		return dbCluster.CreateProfileDevices(ctx, tx.Tx(), id, devices)
	})
	s.Require().NoError(err)
}

func (s *issue190Suite) write(path string, data string) {
	s.Require().NoError(os.MkdirAll(filepath.Dir(path), 0o711))
	s.Require().NoError(os.WriteFile(path, []byte(data), 0o600))
}

func (s *issue190Suite) read(path string) string {
	data, err := os.ReadFile(path)
	s.Require().NoError(err)

	return string(data)
}

// customVolume creates a custom FS volume (record and directory) with snapshots and their configs.
func (s *issue190Suite) customVolume(storageProject string, poolName string, poolID int64, name string, config map[string]string, snapshots map[string]map[string]string) {
	storageName := project.StorageVolume(storageProject, name)
	s.write(internalUtil.VarPath("storage-pools", poolName, "custom", storageName, "marker"), "live "+storageName)
	err := s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		_, err := tx.CreateStoragePoolVolume(ctx, storageProject, name, "", db.StoragePoolVolumeTypeCustom, poolID, config, db.StoragePoolVolumeContentTypeFS, time.Now().UTC())
		if err != nil {
			return err
		}

		for snap, snapConfig := range snapshots {
			_, err = tx.CreateStorageVolumeSnapshot(ctx, storageProject, name+"/"+snap, "", db.StoragePoolVolumeTypeCustom, poolID, snapConfig, time.Now().UTC(), time.Time{})
			if err != nil {
				return err
			}
		}

		return nil
	})
	s.Require().NoError(err)

	for snap := range snapshots {
		s.write(internalUtil.VarPath("storage-pools", poolName, "custom-snapshots", storageName, snap, "marker"), "snap "+storageName+"/"+snap)
	}
}

// container creates a stopped container with its root on poolName, the extra local devices and profiles.
func (s *issue190Suite) container(projectName string, name string, poolName string, poolID int64, devices deviceConfig.Devices, profiles []string, withVolume bool) instance.Instance {
	st := s.d.State()
	root := deviceConfig.Device{"type": "disk", "path": "/", "pool": poolName}
	inst, op, _, err := instance.CreateInternal(st, db.InstanceArgs{Type: instancetype.Container, Name: name, Project: projectName, Devices: deviceConfig.Devices{"root": root}}, nil, true, true, false)
	s.Require().NoError(err)
	op.Done(nil)

	if withVolume {
		s.write(internalUtil.VarPath("storage-pools", poolName, "containers", project.Instance(projectName, name), "rootfs", "marker"), "root "+name)
	}

	all := devices.Clone()
	all["root"] = root
	err = st.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		if withVolume {
			_, err := tx.CreateStoragePoolVolume(ctx, projectName, name, "", db.StoragePoolVolumeTypeContainer, poolID, map[string]string{}, db.StoragePoolVolumeContentTypeFS, time.Now().UTC())
			if err != nil {
				return err
			}
		}

		dbDevices, err := dbCluster.APIToDevices(all.CloneNative())
		if err != nil {
			return err
		}

		err = dbCluster.UpdateInstanceDevices(ctx, tx.Tx(), int64(inst.ID()), dbDevices)
		if err != nil {
			return err
		}

		return dbCluster.UpdateInstanceProfiles(ctx, tx.Tx(), inst.ID(), projectName, profiles)
	})
	s.Require().NoError(err)

	inst, err = instance.LoadByProjectAndName(st, projectName, name)
	s.Require().NoError(err)

	return inst
}

// snapshot creates the default-project container snapshot name/snap with the devices, plus its root volume snapshot.
func (s *issue190Suite) snapshot(name string, snap string, poolName string, poolID int64, devices deviceConfig.Devices) instance.Instance {
	st := s.d.State()
	all := devices.Clone()
	all["root"] = deviceConfig.Device{"type": "disk", "path": "/", "pool": poolName}
	_, op, _, err := instance.CreateInternal(st, db.InstanceArgs{Type: instancetype.Container, Name: name + "/" + snap, Project: api.ProjectDefaultName, Snapshot: true, Devices: all, Config: map[string]string{"user.snapshot": snap}}, nil, true, true, true)
	s.Require().NoError(err)
	op.Done(nil)

	s.write(internalUtil.VarPath("storage-pools", poolName, "containers-snapshots", name, snap, "rootfs", "marker"), "root "+name+"/"+snap)
	err = st.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		_, err := tx.CreateStorageVolumeSnapshot(ctx, api.ProjectDefaultName, name+"/"+snap, "", db.StoragePoolVolumeTypeContainer, poolID, map[string]string{}, time.Now().UTC(), time.Time{})
		return err
	})
	s.Require().NoError(err)

	snapInst, err := instance.LoadByProjectAndName(st, api.ProjectDefaultName, name+"/"+snap)
	s.Require().NoError(err)

	return snapInst
}

// volumeConfig returns the config of a custom volume or volume snapshot record.
func (s *issue190Suite) volumeConfig(storageProject string, poolID int64, name string) map[string]string {
	var config map[string]string
	err := s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		vol, err := tx.GetStoragePoolVolume(ctx, poolID, storageProject, db.StoragePoolVolumeTypeCustom, name, true)
		if err != nil {
			return err
		}

		config = vol.Config

		return nil
	})
	s.Require().NoError(err)

	return config
}

// issue190Rsync stands in for a local "rsync -a ... SOURCE/ DEST", which copies a directory's content.
const issue190Rsync = `#!/bin/sh
eval "src=\${$(($# - 1))}"
eval "dst=\${$#}"
mkdir -p "$dst" && cp -a "$src". "$dst"/
`

// realStorage makes pools load their real drivers until the returned function is called, with a local
// stand-in for rsync, which the build VM doesn't have.
func (s *issue190Suite) realStorage() func() {
	bin := s.T().TempDir()
	s.Require().NoError(os.WriteFile(filepath.Join(bin, "rsync"), []byte(issue190Rsync), 0o755))
	s.T().Setenv("PATH", bin+":"+os.Getenv("PATH"))

	previous := s.d.os.MockMode
	previousWrapper := rsync.RunWrapper
	s.d.os.MockMode = false
	rsync.RunWrapper = nil

	return func() {
		s.d.os.MockMode = previous
		rsync.RunWrapper = previousWrapper
	}
}

func issue190Disk(pool string, source string) deviceConfig.Device {
	return deviceConfig.Device{"type": "disk", "path": "/mnt", "pool": pool, "source": source, "dependent": "true"}
}

// TestCopyFromSnapshotFlagsDependentVolume checks that an instance copy creates its dependent volumes flagged.
func (s *issue190Suite) TestCopyFromSnapshotFlagsDependentVolume() {
	tests := []struct {
		name       string
		poolConfig map[string]string
		snapConfig map[string]string
	}{
		// The volume snapshot was backfilled when the disk was attached, so it isn't flagged.
		{name: "backfilled", snapConfig: map[string]string{"user.mark": "s0"}},
		{name: "backfilled-pool-defaults", poolConfig: map[string]string{"volume.snapshots.schedule": "@daily"}, snapConfig: map[string]string{"user.mark": "s0"}},
		{name: "genuine", snapConfig: map[string]string{"user.mark": "s0", "dependent": "true"}},
	}

	for _, tt := range tests {
		s.Run(tt.name, func() {
			s.TearDownTest()
			s.SetupTest()
			require := s.Require()
			poolID := s.dirPool("dpool", tt.poolConfig)
			s.customVolume(api.ProjectDefaultName, "dpool", poolID, "v1", map[string]string{"dependent": "true", "user.mark": "live"}, map[string]map[string]string{"s0": tt.snapConfig})
			devices := deviceConfig.Devices{"data": issue190Disk("dpool", "v1")}
			s.container(api.ProjectDefaultName, "c1", "dpool", poolID, devices, nil, true)
			srcSnap := s.snapshot("c1", "s0", "dpool", poolID, devices)
			dst := s.container(api.ProjectDefaultName, "c4", "dpool", poolID, deviceConfig.Devices{"data": issue190Disk("dpool", "v4")}, nil, false)

			restore := s.realStorage()
			pool, err := storagePools.LoadByName(s.d.State(), "dpool")
			require.NoError(err)
			err = pool.CreateInstanceFromCopy(dst, srcSnap, false, false, &operations.Operation{})
			restore()
			require.NoError(err)

			config := s.volumeConfig(api.ProjectDefaultName, poolID, "v4")
			require.Equal("true", config["dependent"])
			require.Equal("s0", config["user.mark"])
			require.NotContains(config, "snapshots.schedule")
			require.Equal("snap default_v1/s0", s.read(internalUtil.VarPath("storage-pools", "dpool", "custom", "default_v4", "marker")))
			require.Equal(tt.snapConfig, s.volumeConfig(api.ProjectDefaultName, poolID, "v1/s0"))
		})
	}
}

// TestCopyKeepsDependentSnapshotMarkers checks that a copy with snapshots keeps each volume snapshot's own flag.
func (s *issue190Suite) TestCopyKeepsDependentSnapshotMarkers() {
	require := s.Require()
	poolID := s.dirPool("dpool", nil)
	s.customVolume(api.ProjectDefaultName, "dpool", poolID, "v1", map[string]string{"dependent": "true"}, map[string]map[string]string{"s0": {}, "s1": {"dependent": "true"}})
	devices := deviceConfig.Devices{"data": issue190Disk("dpool", "v1")}
	src := s.container(api.ProjectDefaultName, "c1", "dpool", poolID, devices, nil, true)
	s.snapshot("c1", "s0", "dpool", poolID, devices)
	s.snapshot("c1", "s1", "dpool", poolID, devices)
	dst := s.container(api.ProjectDefaultName, "c4", "dpool", poolID, deviceConfig.Devices{"data": issue190Disk("dpool", "v4")}, nil, false)

	restore := s.realStorage()
	pool, err := storagePools.LoadByName(s.d.State(), "dpool")
	require.NoError(err)
	err = pool.CreateInstanceFromCopy(dst, src, true, false, &operations.Operation{})
	restore()
	require.NoError(err)

	require.Equal("true", s.volumeConfig(api.ProjectDefaultName, poolID, "v4")["dependent"])
	require.NotContains(s.volumeConfig(api.ProjectDefaultName, poolID, "v4/s0"), "dependent")
	require.Equal("true", s.volumeConfig(api.ProjectDefaultName, poolID, "v4/s1")["dependent"])
}

// issue190ProfileSourceDisk is the dependent disk that the profile "issue190-data" gives an instance.
func issue190ProfileSourceDisk() deviceConfig.Device {
	return issue190Disk("dpool", "v1")
}

// TestValidateDependentVolumesProfileDisk checks copy validation of a dependent disk from a profile.
func (s *issue190Suite) TestValidateDependentVolumesProfileDisk() {
	s.profile(api.ProjectDefaultName, "issue190-data", issue190ProfileSourceDisk())
	source := s.container(api.ProjectDefaultName, "c5", daemonTestSuiteDefaultStoragePool, 0, nil, []string{"issue190-data"}, false)
	s.Require().Equal("v1", source.ExpandedDevices()["data"]["source"])

	tests := []struct {
		name    string
		devices map[string]map[string]string
		err     string
	}{
		{name: "override", devices: map[string]map[string]string{"data": issue190Disk("dpool", "v5")}},
		{name: "missing", devices: map[string]map[string]string{}, err: "Missing device data in request"},
		{name: "same-volume", devices: map[string]map[string]string{"data": issue190ProfileSourceDisk()}, err: "Device source name should be different during copy for dependent disk: data"},
	}

	for _, tt := range tests {
		s.Run(tt.name, func() {
			req := &api.InstancesPost{Name: "c6", InstancePut: api.InstancePut{Devices: tt.devices}}
			err := validateDependentVolumes(s.d.State(), source, api.ProjectDefaultName, req)
			if tt.err == "" {
				s.Require().NoError(err)
				return
			}

			s.Require().EqualError(err, tt.err)
		})
	}
}

// issue190ProfileFixture prepares a source c1 whose dependent disk comes from a profile, and a project with its own storage volumes.
func (s *issue190Suite) issue190ProfileFixture() (int64, instance.Instance) {
	poolID := s.dirPool("dpool", nil)
	s.project(issue190Project, false)
	s.profile(api.ProjectDefaultName, "issue190-data", issue190ProfileSourceDisk())
	s.customVolume(api.ProjectDefaultName, "dpool", poolID, "v1", map[string]string{"dependent": "true"}, nil)
	src := s.container(api.ProjectDefaultName, "c1", "dpool", poolID, nil, []string{"issue190-data"}, true)

	return poolID, src
}

// TestProfileDiskCopyOtherStorageProject checks a copy into another storage project of a dependent disk from a profile.
func (s *issue190Suite) TestProfileDiskCopyOtherStorageProject() {
	require := s.Require()
	poolID, src := s.issue190ProfileFixture()
	dst := s.container(issue190Project, "c6", "dpool", poolID, nil, []string{"issue190-data"}, false)

	restore := s.realStorage()
	pool, err := storagePools.LoadByName(s.d.State(), "dpool")
	require.NoError(err)
	err = pool.CreateInstanceFromCopy(dst, src, false, false, &operations.Operation{})
	restore()
	require.NoError(err)
	require.Equal("true", s.volumeConfig(issue190Project, poolID, "v1")["dependent"])
	require.Equal("live default_v1", s.read(internalUtil.VarPath("storage-pools", "dpool", "custom", issue190Project+"_v1", "marker")))
}

// TestProfileDiskRefreshOtherStorageProject checks a refresh into another storage project of a dependent disk from a profile.
func (s *issue190Suite) TestProfileDiskRefreshOtherStorageProject() {
	require := s.Require()
	poolID, src := s.issue190ProfileFixture()
	s.customVolume(issue190Project, "dpool", poolID, "v1", map[string]string{"dependent": "true"}, nil)
	target := s.container(issue190Project, "c7", "dpool", poolID, nil, []string{"issue190-data"}, true)

	restore := s.realStorage()
	pool, err := storagePools.LoadByName(s.d.State(), "dpool")
	require.NoError(err)
	err = pool.RefreshInstance(target, src, nil, false, &operations.Operation{})
	restore()
	require.NoError(err)
	require.Equal("live default_v1", s.read(internalUtil.VarPath("storage-pools", "dpool", "custom", issue190Project+"_v1", "marker")))
}

// TestCopySnapshotRefsFollowProfileDisk checks that a copy's snapshots refer to the volume of the copy's dependent disk from a profile.
func (s *issue190Suite) TestCopySnapshotRefsFollowProfileDisk() {
	require := s.Require()
	st := s.d.State()
	pool := daemonTestSuiteDefaultStoragePool
	var poolID int64
	err := st.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		var err error
		poolID, err = tx.GetStoragePoolID(ctx, pool)

		return err
	})
	require.NoError(err)

	// The source's disk now comes from its profile, its snapshot holds it as a local device.
	targetProject := issue190Project + "-profiles"
	s.project(targetProject, true)
	s.profile(api.ProjectDefaultName, "issue190-data", issue190Disk(pool, "pv"))
	s.profile(targetProject, "issue190-data", issue190Disk(pool, "qw"))
	s.customVolume(api.ProjectDefaultName, pool, poolID, "pv", map[string]string{"dependent": "true"}, nil)
	src := s.container(api.ProjectDefaultName, "c8", pool, poolID, nil, []string{"issue190-data"}, true)
	s.snapshot("c8", "s0", pool, poolID, deviceConfig.Devices{"data": issue190Disk(pool, "pv")})

	profile := api.Profile{Name: "issue190-data", Project: targetProject, ProfilePut: api.ProfilePut{Config: map[string]string{}, Devices: map[string]map[string]string{"data": issue190Disk(pool, "qw")}}}
	inst, err := instanceCreateAsCopy(st, instanceCreateAsCopyOpts{
		sourceInstance: src,
		targetInstance: db.InstanceArgs{
			Project:  targetProject,
			Name:     "c9",
			Type:     instancetype.Container,
			Devices:  deviceConfig.Devices{"root": {"type": "disk", "path": "/", "pool": pool}},
			Profiles: []api.Profile{profile},
		},
	}, nil)
	require.NoError(err)
	require.Equal("qw", inst.ExpandedDevices()["data"]["source"])

	snap, err := instance.LoadByProjectAndName(st, targetProject, "c9/s0")
	require.NoError(err)
	require.Equal("qw", snap.LocalDevices()["data"]["source"])
}
