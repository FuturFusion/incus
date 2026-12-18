package main

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/suite"

	"github.com/lxc/incus/v7/internal/server/db"
	dbCluster "github.com/lxc/incus/v7/internal/server/db/cluster"
	"github.com/lxc/incus/v7/internal/server/db/operationtype"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/operations"
	localUtil "github.com/lxc/incus/v7/internal/server/util"
	"github.com/lxc/incus/v7/shared/api"
)

type storageVolumesSnapshotTestSuite struct {
	daemonTestSuite
}

func TestStorageVolumesSnapshot(t *testing.T) {
	suite.Run(t, &storageVolumesSnapshotTestSuite{})
}

// snapshotTaskFixture holds the cluster members and the pool-wide volume of a scheduled snapshot task test.
type snapshotTaskFixture struct {
	localID       int64
	localName     string
	localAddress  string
	remoteID      int64
	remoteName    string
	remoteAddress string
	seed          int64
}

// snapshotTaskInstance describes an instance row using (or not using) the test volume.
type snapshotTaskInstance struct {
	project  string
	name     string
	member   string
	devices  map[string]map[string]string
	profiles []string
}

// setupSnapshotTask creates a second member, a pool-wide custom volume and either a schedule or an expired snapshot.
func (s *storageVolumesSnapshotTestSuite) setupSnapshotTask(expiry bool) snapshotTaskFixture {
	f := snapshotTaskFixture{localID: s.d.State().DB.Cluster.GetNodeID(), remoteName: "member2", remoteAddress: "192.0.2.2:8443"}

	err := s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		members, err := tx.GetNodes(ctx)
		if err != nil {
			return err
		}

		for _, member := range members {
			if member.ID == f.localID {
				f.localName = member.Name
				f.localAddress = member.Address
			}
		}

		f.remoteID, err = tx.CreateNode(f.remoteName, f.remoteAddress)
		if err != nil {
			return err
		}

		poolID, err := tx.GetStoragePoolID(ctx, daemonTestSuiteDefaultStoragePool)
		if err != nil {
			return err
		}

		config := map[string]string{}
		if !expiry {
			config["snapshots.schedule"] = "* * * * *"
		}

		volID, err := tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, "vol1", "", db.StoragePoolVolumeTypeCustom, poolID, config, db.StoragePoolVolumeContentTypeFS, time.Now())
		if err != nil {
			return err
		}

		f.seed = volID

		if expiry {
			f.seed, err = tx.CreateStorageVolumeSnapshot(ctx, api.ProjectDefaultName, "vol1/snap0", "", db.StoragePoolVolumeTypeCustom, poolID, map[string]string{}, time.Now().Add(-time.Hour), time.Now().Add(-time.Minute))
			if err != nil {
				return err
			}
		}

		// Make the volume pool-wide, as on a remote storage driver.
		_, err = tx.Tx().ExecContext(ctx, "UPDATE storage_volumes SET node_id = NULL WHERE id = ?", volID)
		if err != nil {
			return err
		}

		// A project sharing the default project's custom volumes, with a profile attaching the volume.
		sharedID, err := dbCluster.CreateProject(ctx, tx.Tx(), dbCluster.Project{Name: "shared"})
		if err != nil {
			return err
		}

		err = dbCluster.CreateProjectConfig(ctx, tx.Tx(), sharedID, map[string]string{"features.profiles": "true", "features.storage.volumes": "false"})
		if err != nil {
			return err
		}

		profileID, err := dbCluster.CreateProfile(ctx, tx.Tx(), dbCluster.Profile{Project: "shared", Name: "data"})
		if err != nil {
			return err
		}

		devices, err := dbCluster.APIToDevices(map[string]map[string]string{"data": {"type": "disk", "pool": daemonTestSuiteDefaultStoragePool, "source": "vol1/subdir", "path": "/mnt"}})
		if err != nil {
			return err
		}

		err = dbCluster.CreateProfileDevices(ctx, tx.Tx(), profileID, devices)
		if err != nil {
			return err
		}

		// A project with its own custom volumes.
		ownID, err := dbCluster.CreateProject(ctx, tx.Tx(), dbCluster.Project{Name: "own"})
		if err != nil {
			return err
		}

		return dbCluster.CreateProjectConfig(ctx, tx.Tx(), ownID, map[string]string{"features.profiles": "false", "features.storage.volumes": "true"})
	})
	s.Require().NoError(err)
	s.Require().NotEmpty(f.localAddress)
	s.Require().Less(f.localID, f.remoteID)

	return f
}

// setSnapshotTaskInstances replaces the test instances and makes every member but offlineMember online.
func (s *storageVolumesSnapshotTestSuite) setSnapshotTaskInstances(f snapshotTaskFixture, offlineMember string, instances []snapshotTaskInstance) {
	err := s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		_, err := tx.Tx().ExecContext(ctx, "DELETE FROM instances")
		if err != nil {
			return err
		}

		threshold, err := tx.GetNodeOfflineThreshold(ctx)
		if err != nil {
			return err
		}

		for name, address := range map[string]string{f.localName: f.localAddress, f.remoteName: f.remoteAddress} {
			heartbeat := time.Now()
			if name == offlineMember {
				heartbeat = heartbeat.Add(-3 * threshold)
			}

			err = tx.SetNodeHeartbeat(address, heartbeat)
			if err != nil {
				return err
			}
		}

		for _, inst := range instances {
			id, err := dbCluster.CreateInstance(ctx, tx.Tx(), dbCluster.Instance{Project: inst.project, Name: inst.name, Node: inst.member, Type: instancetype.VM, Architecture: 1, CreationDate: time.Now()})
			if err != nil {
				return err
			}

			devices, err := dbCluster.APIToDevices(inst.devices)
			if err != nil {
				return err
			}

			err = dbCluster.CreateInstanceDevices(ctx, tx.Tx(), id, devices)
			if err != nil {
				return err
			}

			err = dbCluster.UpdateInstanceProfiles(ctx, tx.Tx(), int(id), inst.project, inst.profiles)
			if err != nil {
				return err
			}
		}

		return nil
	})
	s.Require().NoError(err)
}

// runSnapshotTask runs the scheduled task once and returns how many operations of the given type it ran here.
func (s *storageVolumesSnapshotTestSuite) runSnapshotTask(opType operationtype.Type) int {
	before := operations.Clone()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	task, _ := pruneExpiredAndAutoCreateCustomVolumeSnapshotsTask(s.d)
	task(ctx)
	s.Require().NoError(ctx.Err())

	count := 0
	for id, op := range operations.Clone() {
		_, ok := before[id]
		if ok || op.Type() != opType {
			continue
		}

		s.Require().NoError(op.Wait(ctx))
		count++
	}

	return count
}

// checkSnapshotTaskPlacement runs the placement cases of the scheduled task for one operation type.
func (s *storageVolumesSnapshotTestSuite) checkSnapshotTaskPlacement(expiry bool, opType operationtype.Type) {
	f := s.setupSnapshotTask(expiry)

	// The member the task picked before it looked at the instances, and the other one.
	oldPick, err := localUtil.GetStableRandomInt64FromList(f.seed, []int64{f.localID, f.remoteID})
	s.Require().NoError(err)

	oldName, otherName := f.localName, f.remoteName
	if oldPick == f.remoteID {
		oldName, otherName = f.remoteName, f.localName
	}

	disk := func(pool string, source string) map[string]map[string]string {
		return map[string]map[string]string{"data": {"type": "disk", "pool": pool, "source": source, "path": "/mnt"}}
	}

	used := disk(daemonTestSuiteDefaultStoragePool, "vol1")
	wantHere := func(member string) int {
		if member == f.localName {
			return 1
		}

		return 0
	}

	cases := []struct {
		name          string
		offlineMember string
		instances     []snapshotTaskInstance
		want          int
	}{
		{
			name: "instances on the member the old code did not pick",
			instances: []snapshotTaskInstance{
				{project: api.ProjectDefaultName, name: "v1", member: otherName, devices: used},
				{project: api.ProjectDefaultName, name: "v2", member: otherName, devices: used},
			},
			want: wantHere(otherName),
		},
		{
			name:          "instance on an offline member",
			offlineMember: f.remoteName,
			instances: []snapshotTaskInstance{
				{project: api.ProjectDefaultName, name: "v1", member: f.remoteName, devices: used},
			},
			want: 0,
		},
		{
			name:          "instance on this member while it is offline",
			offlineMember: f.localName,
			instances: []snapshotTaskInstance{
				{project: api.ProjectDefaultName, name: "v1", member: f.localName, devices: used},
			},
			want: 0,
		},
		{
			name: "no instance",
			want: wantHere(oldName),
		},
		{
			name: "instances on both members",
			instances: []snapshotTaskInstance{
				{project: api.ProjectDefaultName, name: "v1", member: f.localName, devices: used},
				{project: api.ProjectDefaultName, name: "v2", member: f.remoteName, devices: used},
			},
			want: wantHere(oldName),
		},
		{
			name: "profile in a project sharing the volumes, decoys on the other member",
			instances: []snapshotTaskInstance{
				{project: "shared", name: "v1", member: otherName, devices: map[string]map[string]string{}, profiles: []string{"data"}},
				{project: api.ProjectDefaultName, name: "pool", member: oldName, devices: disk("otherPool", "vol1")},
				{project: api.ProjectDefaultName, name: "nic", member: oldName, devices: map[string]map[string]string{"data": {"type": "nic", "pool": daemonTestSuiteDefaultStoragePool, "source": "vol1"}}},
				{project: api.ProjectDefaultName, name: "name", member: oldName, devices: disk(daemonTestSuiteDefaultStoragePool, "vol2")},
				{project: "own", name: "project", member: oldName, devices: used},
			},
			want: wantHere(otherName),
		},
	}

	for _, c := range cases {
		s.Run(c.name, func() {
			s.setSnapshotTaskInstances(f, c.offlineMember, c.instances)
			s.Require().Equal(c.want, s.runSnapshotTask(opType))
		})
	}
}

func (s *storageVolumesSnapshotTestSuite) TestCustomVolumeSnapshotTaskDependentVolumes() {
	ctx := context.Background()
	_, err := dbStoragePoolCreateAndUpdateCache(ctx, s.d.State(), "otherPool", "", "mock", map[string]string{})
	s.Require().NoError(err)

	err = s.d.State().DB.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
		ownID, err := dbCluster.CreateProject(ctx, tx.Tx(), dbCluster.Project{Name: "own"})
		if err != nil {
			return err
		}

		return dbCluster.CreateProjectConfig(ctx, tx.Tx(), ownID, map[string]string{"features.profiles": "false", "features.storage.volumes": "true"})
	})
	s.Require().NoError(err)

	type volumeFixture struct {
		projectName     string
		poolName        string
		name            string
		config          map[string]string
		expiredSnapshot bool
		snapshotConfig  map[string]string
		poolWide        bool
	}

	cases := []struct {
		name    string
		opType  operationtype.Type
		volumes []volumeFixture
		want    int
	}{
		{
			name:   "expiry-dependent-local",
			opType: operationtype.CustomVolumeSnapshotsExpire,
			volumes: []volumeFixture{
				{config: map[string]string{"dependent": "true"}, expiredSnapshot: true},
			},
			want: 0,
		},
		{
			name:   "expiry-dependent-pool-wide",
			opType: operationtype.CustomVolumeSnapshotsExpire,
			volumes: []volumeFixture{
				{config: map[string]string{"dependent": "true"}, expiredSnapshot: true, poolWide: true},
			},
			want: 0,
		},
		{
			name:   "expiry-plain",
			opType: operationtype.CustomVolumeSnapshotsExpire,
			volumes: []volumeFixture{
				{expiredSnapshot: true},
			},
			want: 1,
		},
		{
			name:   "expiry-false-parent-true-snapshot",
			opType: operationtype.CustomVolumeSnapshotsExpire,
			volumes: []volumeFixture{
				{config: map[string]string{"dependent": "false"}, expiredSnapshot: true, snapshotConfig: map[string]string{"dependent": "true"}},
			},
			want: 1,
		},
		{
			name:   "expiry-project-isolation",
			opType: operationtype.CustomVolumeSnapshotsExpire,
			volumes: []volumeFixture{
				{expiredSnapshot: true},
				{projectName: "own", config: map[string]string{"dependent": "true"}},
			},
			want: 1,
		},
		{
			name:   "expiry-pool-isolation",
			opType: operationtype.CustomVolumeSnapshotsExpire,
			volumes: []volumeFixture{
				{expiredSnapshot: true},
				{poolName: "otherPool", config: map[string]string{"dependent": "true"}},
			},
			want: 1,
		},
		{
			name:   "expiry-name-isolation",
			opType: operationtype.CustomVolumeSnapshotsExpire,
			volumes: []volumeFixture{
				{expiredSnapshot: true},
				{name: "vol2", config: map[string]string{"dependent": "true"}},
			},
			want: 1,
		},
		{
			name:   "creation-dependent-local",
			opType: operationtype.VolumeSnapshotCreate,
			volumes: []volumeFixture{
				{config: map[string]string{"dependent": "true", "snapshots.schedule": "* * * * *"}},
			},
			want: 0,
		},
		{
			name:   "creation-dependent-pool-wide",
			opType: operationtype.VolumeSnapshotCreate,
			volumes: []volumeFixture{
				{config: map[string]string{"dependent": "true", "snapshots.schedule": "* * * * *"}, poolWide: true},
			},
			want: 0,
		},
		{
			name:   "creation-plain",
			opType: operationtype.VolumeSnapshotCreate,
			volumes: []volumeFixture{
				{config: map[string]string{"snapshots.schedule": "* * * * *"}},
			},
			want: 1,
		},
		{
			name:   "creation-false",
			opType: operationtype.VolumeSnapshotCreate,
			volumes: []volumeFixture{
				{config: map[string]string{"dependent": "false", "snapshots.schedule": "* * * * *"}},
			},
			want: 1,
		},
	}

	for _, c := range cases {
		s.Run(c.name, func() {
			now := time.Now().UTC()
			err := s.d.State().DB.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
				_, err := tx.Tx().ExecContext(ctx, "DELETE FROM storage_volumes WHERE type = ?", db.StoragePoolVolumeTypeCustom)
				if err != nil {
					return err
				}

				// Write records directly to include dependent volumes with a snapshot schedule.
				for _, v := range c.volumes {
					if v.projectName == "" {
						v.projectName = api.ProjectDefaultName
					}

					if v.poolName == "" {
						v.poolName = daemonTestSuiteDefaultStoragePool
					}

					if v.name == "" {
						v.name = "vol1"
					}

					if v.config == nil {
						v.config = map[string]string{}
					}

					poolID, err := tx.GetStoragePoolID(ctx, v.poolName)
					if err != nil {
						return err
					}

					volID, err := tx.CreateStoragePoolVolume(ctx, v.projectName, v.name, "", db.StoragePoolVolumeTypeCustom, poolID, v.config, db.StoragePoolVolumeContentTypeFS, now.Add(-2*time.Hour))
					if err != nil {
						return err
					}

					if v.expiredSnapshot {
						snapshotConfig := v.snapshotConfig
						if snapshotConfig == nil {
							snapshotConfig = map[string]string{}
						}

						_, err = tx.CreateStorageVolumeSnapshot(ctx, v.projectName, v.name+"/snap0", "", db.StoragePoolVolumeTypeCustom, poolID, snapshotConfig, now.Add(-time.Hour), now.Add(-30*time.Minute))
						if err != nil {
							return err
						}
					}

					if v.poolWide {
						_, err = tx.Tx().ExecContext(ctx, "UPDATE storage_volumes SET node_id = NULL WHERE id = ?", volID)
						if err != nil {
							return err
						}
					}
				}

				return nil
			})
			s.Require().NoError(err)
			s.Require().Equal(c.want, s.runSnapshotTask(c.opType))
		})
	}
}

func (s *storageVolumesSnapshotTestSuite) TestCustomVolumeSnapshotTaskCreationPlacement() {
	s.checkSnapshotTaskPlacement(false, operationtype.VolumeSnapshotCreate)
}

func (s *storageVolumesSnapshotTestSuite) TestCustomVolumeSnapshotTaskExpiryPlacement() {
	s.checkSnapshotTaskPlacement(true, operationtype.CustomVolumeSnapshotsExpire)
}
