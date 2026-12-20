package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/suite"

	"github.com/lxc/incus/v7/internal/server/db"
	dbCluster "github.com/lxc/incus/v7/internal/server/db/cluster"
	"github.com/lxc/incus/v7/internal/server/db/operationtype"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/locking"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/project"
	"github.com/lxc/incus/v7/internal/server/response"
	storageDrivers "github.com/lxc/incus/v7/internal/server/storage/drivers"
	"github.com/lxc/incus/v7/internal/server/task"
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

	run, _ := pruneExpiredAndAutoCreateCustomVolumeSnapshotsTask(s.d)
	run(ctx)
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

// setupSnapshotItemFailures returns vola and volc on the mock pool and volb on a dir pool, or their expired snapshots.
func (s *storageVolumesSnapshotTestSuite) setupSnapshotItemFailures(expired bool) []db.StorageVolumeArgs {
	ctx := context.Background()
	dirPoolID, err := dbStoragePoolCreateAndUpdateCache(ctx, s.d.State(), "dirpool", "", "dir", map[string]string{"source": s.T().TempDir()})
	s.Require().NoError(err)

	for _, dir := range []string{"custom", "custom-snapshots"} {
		s.Require().NoError(os.MkdirAll(filepath.Join(os.Getenv("INCUS_DIR"), "storage-pools", "dirpool", dir), 0o711))
	}

	now := time.Now()
	byParent := map[string]db.StorageVolumeArgs{}
	err = s.d.State().DB.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
		err := tx.StoragePoolCreated("dirpool")
		if err != nil {
			return err
		}

		mockPoolID, err := tx.GetStoragePoolID(ctx, daemonTestSuiteDefaultStoragePool)
		if err != nil {
			return err
		}

		for name, poolID := range map[string]int64{"vola": mockPoolID, "volb": dirPoolID, "volc": mockPoolID} {
			_, err = tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, name, "", db.StoragePoolVolumeTypeCustom, poolID, map[string]string{}, db.StoragePoolVolumeContentTypeBlock, now.Add(-2*time.Hour))
			if err != nil {
				return err
			}

			if expired {
				_, err = tx.CreateStorageVolumeSnapshot(ctx, api.ProjectDefaultName, name+"/snap0", "", db.StoragePoolVolumeTypeCustom, poolID, map[string]string{}, now.Add(-time.Hour), now.Add(-time.Minute))
				if err != nil {
					return err
				}
			}
		}

		var items []db.StorageVolumeArgs
		if expired {
			items, err = tx.GetExpiredStorageVolumeSnapshots(ctx, true)
		} else {
			items, err = tx.GetStoragePoolVolumesWithType(ctx, db.StoragePoolVolumeTypeCustom, true)
		}

		if err != nil {
			return err
		}

		for _, item := range items {
			parentName, _, _ := api.GetParentAndSnapshotName(item.Name)
			byParent[parentName] = item
		}

		return nil
	})
	s.Require().NoError(err)
	s.Require().Len(byParent, 3)

	return []db.StorageVolumeArgs{byParent["vola"], byParent["volb"], byParent["volc"]}
}

// snapshotRecordExists reports whether the custom volume snapshot record exists in the default project.
func (s *storageVolumesSnapshotTestSuite) snapshotRecordExists(poolName string, name string) bool {
	exists := false
	err := s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		poolID, err := tx.GetStoragePoolID(ctx, poolName)
		if err != nil {
			return err
		}

		_, err = tx.GetStoragePoolVolume(ctx, poolID, api.ProjectDefaultName, db.StoragePoolVolumeTypeCustom, name, true)
		if err != nil && !response.IsNotFoundError(err) {
			return err
		}

		exists = err == nil

		return nil
	})
	s.Require().NoError(err)

	return exists
}

// withoutMockMode runs f with MockMode off, so that the dir pool is a real pool and the mock pool fails to load.
func (s *storageVolumesSnapshotTestSuite) withoutMockMode(f func() error) error {
	mockMode := s.d.os.MockMode
	s.d.os.MockMode = false
	defer func() { s.d.os.MockMode = mockMode }()

	return f()
}

func (s *storageVolumesSnapshotTestSuite) TestAutoCreateCustomVolumeSnapshotsItemFailures() {
	volumes := s.setupSnapshotItemFailures(false)

	volumePath := filepath.Join(os.Getenv("INCUS_DIR"), "storage-pools", "dirpool", "custom", "default_volb")
	s.Require().NoError(os.MkdirAll(volumePath, 0o711))
	s.Require().NoError(os.WriteFile(filepath.Join(volumePath, "root.img"), make([]byte, 8192), 0o600))

	err := s.withoutMockMode(func() error {
		return autoCreateCustomVolumeSnapshots(context.Background(), s.d.State(), volumes)
	})

	s.EqualError(err, `Error loading pool for volume "vola" (project "default", pool "testrunPool"): Unknown driver`+"\n"+
		`Error loading pool for volume "volc" (project "default", pool "testrunPool"): Unknown driver`)
	s.True(s.snapshotRecordExists("dirpool", "volb/snap0"))
	s.False(s.snapshotRecordExists(daemonTestSuiteDefaultStoragePool, "vola/snap0"))
	s.False(s.snapshotRecordExists(daemonTestSuiteDefaultStoragePool, "volc/snap0"))
}

func (s *storageVolumesSnapshotTestSuite) TestPruneExpiredCustomVolumeSnapshotsItemFailures() {
	snapshots := s.setupSnapshotItemFailures(true)
	s.T().Cleanup(func() {
		for _, snapshot := range snapshots {
			customVolSnapshotsPruneRunning.Delete(snapshot.ID)
		}
	})

	err := s.withoutMockMode(func() error {
		return pruneExpiredCustomVolumeSnapshots(context.Background(), s.d.State(), snapshots)
	})

	s.EqualError(err, `Error loading pool for volume snapshot "vola/snap0" (project "default", pool "testrunPool"): Unknown driver`+"\n"+
		`Error loading pool for volume snapshot "volc/snap0" (project "default", pool "testrunPool"): Unknown driver`)
	s.False(s.snapshotRecordExists("dirpool", "volb/snap0"))
	s.True(s.snapshotRecordExists(daemonTestSuiteDefaultStoragePool, "vola/snap0"))
	s.True(s.snapshotRecordExists(daemonTestSuiteDefaultStoragePool, "volc/snap0"))

	for _, snapshot := range snapshots {
		_, running := customVolSnapshotsPruneRunning.Load(snapshot.ID)
		s.False(running, snapshot.Name)
	}
}

// TestCustomVolumeSnapshotTaskMissedMinutes checks that the scheduled times of shared volumes which pass while the task is busy aren't lost.
func (s *storageVolumesSnapshotTestSuite) TestCustomVolumeSnapshotTaskMissedMinutes() {
	type test struct {
		name     string
		schedule string
		other    bool     // Gets snapshots from another member at 00:00 and 05:30.
		expected []string // Minutes and seconds of the snapshots.
	}

	tests := []test{
		{name: "failed", schedule: "2 * * * *", expected: []string{"12:00"}},
		{name: "covered", schedule: "6 * * * *", other: true, expected: []string{"00:00", "05:30"}},
		{name: "missed", schedule: "7 * * * *", expected: []string{"12:00"}},
		{name: "reopened", schedule: "4,9 * * * *", other: true, expected: []string{"00:00", "05:30", "12:00"}},
	}

	remoteDriverNames := db.StorageRemoteDriverNames
	db.StorageRemoteDriverNames = func() []string { return []string{"dir"} }
	defer func() { db.StorageRemoteDriverNames = remoteDriverNames }()

	snapshotTaskFakeClock(s.T(), s.d, func() {
		s.setupSnapshotItemFailures(true)

		// inPool runs f in a transaction with the ID of the dir pool.
		inPool := func(f func(ctx context.Context, tx *db.ClusterTx, poolID int64) error) {
			s.Require().NoError(s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
				poolID, err := tx.GetStoragePoolID(ctx, "dirpool")
				if err != nil {
					return err
				}

				return f(ctx, tx, poolID)
			}))
		}

		// add creates the volumes, without a member as on a shared pool.
		add := func(tests ...test) {
			inPool(func(ctx context.Context, tx *db.ClusterTx, poolID int64) error {
				for _, tt := range tests {
					volumePath := filepath.Join(os.Getenv("INCUS_DIR"), "storage-pools", "dirpool", "custom", "default_"+tt.name)
					s.Require().NoError(os.MkdirAll(volumePath, 0o711))
					s.Require().NoError(os.WriteFile(filepath.Join(volumePath, "root.img"), make([]byte, 8192), 0o600))

					_, err := tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, tt.name, "", db.StoragePoolVolumeTypeCustom, poolID, map[string]string{"snapshots.schedule": tt.schedule}, db.StoragePoolVolumeContentTypeBlock, time.Now())
					if err != nil {
						return err
					}
				}

				_, err := tx.Tx().ExecContext(ctx, "UPDATE storage_volumes SET node_id = NULL WHERE storage_pool_id = ?", poolID)

				return err
			})
		}

		add(tests...)

		// The list of a first run at 01:00 fails, then the prune of the second run waits for the snapshots of volb from 02:00 to 12:00.
		unlock, err := locking.Lock(context.Background(), storageDrivers.OperationLockName("VolumeSnapshots", "dirpool", storageDrivers.VolumeTypeCustom, "", project.StorageVolume(api.ProjectDefaultName, "volb")))
		s.Require().NoError(err)

		run, schedule := pruneExpiredAndAutoCreateCustomVolumeSnapshotsTask(s.d)
		err = s.withoutMockMode(func() error {
			cancelled, cancel := context.WithCancel(context.Background())
			cancel()

			time.Sleep(time.Minute)
			run(cancelled)

			stop, _ := task.Start(context.Background(), run, schedule)
			time.Sleep(4*time.Minute + 30*time.Second)
			inPool(func(ctx context.Context, tx *db.ClusterTx, poolID int64) error {
				for _, tt := range tests {
					if !tt.other {
						continue
					}

					for name, age := range map[string]time.Duration{"old": 5*time.Minute + 30*time.Second, "other": 0} {
						_, err := tx.CreateStorageVolumeSnapshot(ctx, api.ProjectDefaultName, tt.name+"/"+name, "", db.StoragePoolVolumeTypeCustom, poolID, map[string]string{}, time.Now().UTC().Add(-age), time.Time{})
						if err != nil {
							return err
						}
					}
				}

				return nil
			})

			time.Sleep(6*time.Minute + 30*time.Second)
			unlock()

			// A schedule set at 12:30 doesn't count for the minutes that the run at 12:00 handled.
			time.Sleep(30 * time.Second)
			tests = append(tests, test{name: "new", schedule: "7 * * * *"})
			add(tests[len(tests)-1])

			time.Sleep(time.Minute) // Stop at 13:30, between two runs.

			return stop(time.Minute)
		})
		s.Require().NoError(err)

		inPool(func(ctx context.Context, tx *db.ClusterTx, poolID int64) error {
			for _, tt := range tests {
				snapshots, err := tx.GetLocalStoragePoolVolumeSnapshotsWithType(ctx, api.ProjectDefaultName, tt.name, db.StoragePoolVolumeTypeCustom, poolID)
				if err != nil {
					return err
				}

				var created []string
				for _, snapshot := range snapshots {
					created = append(created, snapshot.CreationDate.Local().Format("04:05"))
				}

				s.Equal(tt.expected, created, tt.name)
			}

			return nil
		})
	})
}

func (s *storageVolumesSnapshotTestSuite) TestStoragePoolVolumeSnapshotsContentType() {
	cases := []struct {
		volumeName  string
		contentType int
		want        string
	}{
		{volumeName: "vol1", contentType: db.StoragePoolVolumeContentTypeBlock, want: "block"},
		{volumeName: "vol2", contentType: db.StoragePoolVolumeContentTypeFS, want: "filesystem"},
	}

	err := s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		poolID, err := tx.GetStoragePoolID(ctx, daemonTestSuiteDefaultStoragePool)
		if err != nil {
			return err
		}

		for _, c := range cases {
			_, err = tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, c.volumeName, "", db.StoragePoolVolumeTypeCustom, poolID, map[string]string{}, c.contentType, time.Now())
			if err != nil {
				return err
			}

			_, err = tx.CreateStorageVolumeSnapshot(ctx, api.ProjectDefaultName, c.volumeName+"/snap0", "", db.StoragePoolVolumeTypeCustom, poolID, map[string]string{}, time.Now(), time.Time{})
			if err != nil {
				return err
			}
		}

		return nil
	})
	s.Require().NoError(err)

	for _, c := range cases {
		s.Run(c.want, func() {
			require := s.Require()
			snapshotsURL := "/1.0/storage-pools/" + daemonTestSuiteDefaultStoragePool + "/volumes/custom/" + c.volumeName + "/snapshots"

			req := httptest.NewRequest(http.MethodGet, snapshotsURL+"?recursion=1", nil)
			req.SetPathValue("poolName", daemonTestSuiteDefaultStoragePool)
			req.SetPathValue("type", "custom")
			req.SetPathValue("volumeName", c.volumeName)
			recorder := httptest.NewRecorder()
			require.NoError(storagePoolVolumeSnapshotsTypeGet(s.d, req).Render(recorder))
			require.Equal(http.StatusOK, recorder.Code)

			var list struct {
				Metadata []api.StorageVolumeSnapshot `json:"metadata"`
			}

			require.NoError(json.NewDecoder(recorder.Body).Decode(&list))
			require.Len(list.Metadata, 1)
			s.Equal(c.want, list.Metadata[0].ContentType)

			req = httptest.NewRequest(http.MethodGet, snapshotsURL+"/snap0", nil)
			req.SetPathValue("poolName", daemonTestSuiteDefaultStoragePool)
			req.SetPathValue("type", "custom")
			req.SetPathValue("volumeName", c.volumeName)
			req.SetPathValue("snapshotName", "snap0")
			recorder = httptest.NewRecorder()
			require.NoError(storagePoolVolumeSnapshotTypeGet(s.d, req).Render(recorder))
			require.Equal(http.StatusOK, recorder.Code)

			var single struct {
				Metadata api.StorageVolumeSnapshot `json:"metadata"`
			}

			require.NoError(json.NewDecoder(recorder.Body).Decode(&single))
			s.Equal(c.want, single.Metadata.ContentType)
		})
	}
}

// TestAutoCreateCustomVolumeSnapshotsNameScope checks that a snapshot pattern without %d only clashes with the volume's own snapshots.
func (s *storageVolumesSnapshotTestSuite) TestAutoCreateCustomVolumeSnapshotsNameScope() {
	ctx := context.Background()
	st := s.d.State()
	pool2ID, err := dbStoragePoolCreateAndUpdateCache(ctx, st, "pool2", "", "mock", map[string]string{})
	s.Require().NoError(err)

	var volumes []db.StorageVolumeArgs
	err = st.DB.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
		err := tx.StoragePoolCreated("pool2")
		if err != nil {
			return err
		}

		_, err = dbCluster.CreateProject(ctx, tx.Tx(), dbCluster.Project{Name: "p2"})
		if err != nil {
			return err
		}

		poolID, err := tx.GetStoragePoolID(ctx, daemonTestSuiteDefaultStoragePool)
		if err != nil {
			return err
		}

		for _, projectName := range []string{api.ProjectDefaultName, "p2"} {
			for _, id := range []int64{poolID, pool2ID} {
				_, err = tx.CreateStoragePoolVolume(ctx, projectName, "vol", "", db.StoragePoolVolumeTypeCustom, id, map[string]string{"snapshots.pattern": "fixed"}, db.StoragePoolVolumeContentTypeFS, time.Now())
				if err != nil {
					return err
				}
			}
		}

		_, err = tx.CreateStorageVolumeSnapshot(ctx, "p2", "vol/fixed", "", db.StoragePoolVolumeTypeCustom, poolID, nil, time.Now(), time.Time{})
		if err != nil {
			return err
		}

		_, err = tx.CreateStorageVolumeSnapshot(ctx, api.ProjectDefaultName, "vol/other", "", db.StoragePoolVolumeTypeCustom, pool2ID, nil, time.Now(), time.Time{})
		if err != nil {
			return err
		}

		volumes, err = tx.GetStoragePoolVolumesWithType(ctx, db.StoragePoolVolumeTypeCustom, true)

		return err
	})
	s.Require().NoError(err)
	s.Require().Len(volumes, 4)

	type location struct {
		project string
		pool    string
	}

	expected := map[location]string{
		{project: api.ProjectDefaultName, pool: daemonTestSuiteDefaultStoragePool}: "",
		{project: "p2", pool: daemonTestSuiteDefaultStoragePool}:                   `Error retrieving next snapshot name for volume "vol" (project "p2", pool "testrunPool"): Snapshot with that name already exists`,
		{project: api.ProjectDefaultName, pool: "pool2"}:                           "",
		{project: "p2", pool: "pool2"}:                                             "",
	}

	// Check each volume separately because the mock backend creates no custom volume snapshot records.
	for _, v := range volumes {
		s.Run(v.ProjectName+"/"+v.PoolName, func() {
			s.Require().Equal("vol", v.Name)
			s.Require().Zero(v.PoolID)
			expectedError, ok := expected[location{project: v.ProjectName, pool: v.PoolName}]
			s.Require().True(ok)

			err := autoCreateCustomVolumeSnapshots(ctx, st, []db.StorageVolumeArgs{v})
			if expectedError == "" {
				s.NoError(err)
			} else {
				s.EqualError(err, expectedError)
			}
		})
	}
}
