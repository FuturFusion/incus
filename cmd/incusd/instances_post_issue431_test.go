package main

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"time"

	internalInstance "github.com/lxc/incus/v7/internal/instance"
	clusterRequest "github.com/lxc/incus/v7/internal/server/cluster/request"
	"github.com/lxc/incus/v7/internal/server/db"
	dbCluster "github.com/lxc/incus/v7/internal/server/db/cluster"
	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/request"
	"github.com/lxc/incus/v7/shared/api"
)

type issue431ReceiveInstance struct {
	*issue185ReceiveInstance
	snapshotCalls *int
	errSnapshots  error
}

// Snapshots counts post-receive snapshot loads and can fail before any device rows are written.
func (d *issue431ReceiveInstance) Snapshots() ([]instance.Instance, error) {
	(*d.snapshotCalls)++
	if d.errSnapshots != nil {
		return nil, d.errSnapshots
	}

	return d.Instance.Snapshots()
}

// issue431Receive runs the sink with a receiver that records devices without transferring storage.
func (s *containerTestSuite) issue431Receive(target instance.Instance, req api.InstancesPost, move bool, nilRequest bool, errSnapshots error) (map[string]map[string]string, int, error) {
	st := s.d.State()
	server, _, cleanup := s.bug123Member(st, false)
	defer cleanup()

	received := make(chan map[string]map[string]string, 1)
	snapshotCalls := 0
	restore := bug123WrapLoad(target.Name(), func(inst instance.Instance) instance.Instance {
		return &issue431ReceiveInstance{
			issue185ReceiveInstance: &issue185ReceiveInstance{Instance: inst, received: received},
			snapshotCalls:           &snapshotCalls,
			errSnapshots:            errSnapshots,
		}
	})
	defer restore()

	bug123Pull(&req, st, server)
	r := httptest.NewRequest(http.MethodPost, "/1.0/instances", nil)
	if move {
		s.bug123RegisterMember(st, server, target.Name()+"-member")
		req.Source.Refresh = false
		req.Source.Source = req.Name
		r.Header.Set("User-Agent", clusterRequest.UserAgentNotifier)
		r = r.WithContext(context.WithValue(r.Context(), request.CtxForwardedProtocol, ""))
	}

	if nilRequest {
		r = nil
	}

	resp := createFromMigration(context.Background(), st, r, api.ProjectDefaultName, nil, &req)
	err := s.bug123Wait(resp)
	var devices map[string]map[string]string
	select {
	case devices = <-received:
	default:
		s.Require().FailNow("Migration receive was not called")
	}

	return devices, snapshotCalls, err
}

// issue431SetDevices sets fixture devices without running device hooks.
func (s *containerTestSuite) issue431SetDevices(inst instance.Instance, devices deviceConfig.Devices) instance.Instance {
	err := s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		dbDevices, err := dbCluster.APIToDevices(devices.CloneNative())
		if err != nil {
			return err
		}

		return dbCluster.UpdateInstanceDevices(ctx, tx.Tx(), int64(inst.ID()), dbDevices)
	})
	s.Require().NoError(err)
	inst, err = instance.LoadByProjectAndName(s.d.State(), inst.Project().Name, inst.Name())
	s.Require().NoError(err)

	return inst
}

// issue431Snapshot creates instance and storage snapshot records for the mock storage driver.
func (s *containerTestSuite) issue431Snapshot(inst instance.Instance, name string, devices deviceConfig.Devices) {
	pool, err := inst.StoragePool()
	s.Require().NoError(err)
	err = s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		id, err := dbCluster.CreateInstanceSnapshot(ctx, tx.Tx(), dbCluster.InstanceSnapshot{
			Project:      inst.Project().Name,
			Instance:     inst.Name(),
			Name:         name,
			CreationDate: time.Now().UTC(),
		})
		if err != nil {
			return err
		}

		dbDevices, err := dbCluster.APIToDevices(devices.CloneNative())
		if err != nil {
			return err
		}

		err = dbCluster.CreateInstanceSnapshotDevices(ctx, tx.Tx(), id, dbDevices)
		if err != nil {
			return err
		}

		err = dbCluster.CreateInstanceSnapshotConfig(ctx, tx.Tx(), id, map[string]string{"user.issue431": "snapshot"})
		if err != nil {
			return err
		}

		poolID, err := tx.GetStoragePoolID(ctx, pool)
		if err != nil {
			return err
		}

		_, err = tx.CreateStorageVolumeSnapshot(ctx, inst.Project().Name, inst.Name()+"/"+name, "", db.StoragePoolVolumeTypeContainer, poolID, nil, time.Now().UTC(), time.Time{})
		return err
	})
	s.Require().NoError(err)
}

// TestIssue431MoveSnapshotDevices checks reused snapshot records and the resulting full restore.
func (s *containerTestSuite) TestIssue431MoveSnapshotDevices() {
	s.bug123CreatePool()
	oldPool := daemonTestSuiteDefaultStoragePool
	for name, pool := range map[string]string{"issue431-root-old": oldPool, "issue431-root-new": bug123PoolA} {
		err := s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
			id, err := dbCluster.CreateProfile(ctx, tx.Tx(), dbCluster.Profile{Project: api.ProjectDefaultName, Name: name})
			if err != nil {
				return err
			}

			devices := bug123Root(pool)
			devices["root"]["size"] = "1GiB"
			dbDevices, err := dbCluster.APIToDevices(devices)
			if err != nil {
				return err
			}

			return dbCluster.CreateProfileDevices(ctx, tx.Tx(), id, dbDevices)
		})
		s.Require().NoError(err)
	}

	// A profile supplying a dependent disk that a move request doesn't name.
	err := s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		id, err := dbCluster.CreateProfile(ctx, tx.Tx(), dbCluster.Profile{Project: api.ProjectDefaultName, Name: "issue431-pdata"})
		if err != nil {
			return err
		}

		pdata := issue185Disk(oldPool, "pvol")
		pdata["path"] = "/pdata"
		dbDevices, err := dbCluster.APIToDevices(map[string]map[string]string{"pdata": pdata})
		if err != nil {
			return err
		}

		return dbCluster.CreateProfileDevices(ctx, tx.Tx(), id, dbDevices)
	})
	s.Require().NoError(err)

	tests := []struct {
		name           string
		reqDisk        map[string]string
		wantPool       string
		wantVolume     string
		rootLayout     string
		moveRoot       bool
		wantRoot       bool
		alias          bool
		profileDisk    bool
		noSnapshotWork bool
		failSnapshots  bool
		failWrite      bool
		restore        bool
	}{
		{name: "pool", reqDisk: issue185Disk(bug123PoolA, "vol"), wantPool: bug123PoolA, wantVolume: "vol"},
		{name: "source", reqDisk: issue185Disk(oldPool, "renamed"), wantPool: oldPool, wantVolume: "renamed"},
		{name: "omitted-alias", reqDisk: issue185Disk(bug123PoolA, "vol"), alias: true, wantPool: oldPool, wantVolume: "vol"},
		{name: "omitted-profile-disk", reqDisk: issue185Disk(bug123PoolA, "vol"), profileDisk: true, wantPool: bug123PoolA, wantVolume: "vol"},
		{name: "unchanged", reqDisk: issue185Disk(oldPool, "vol"), wantPool: oldPool, wantVolume: "vol", noSnapshotWork: true},
		{name: "subpath-only", reqDisk: issue185Disk(oldPool, "vol/other"), wantPool: oldPool, wantVolume: "vol", noSnapshotWork: true},
		{name: "root-local", moveRoot: true, wantRoot: true},
		{name: "root-profile", rootLayout: "profile", moveRoot: true, wantRoot: true},
		{name: "root-and-volume", reqDisk: issue185Disk(bug123PoolA, "renamed"), wantPool: bug123PoolA, wantVolume: "renamed", moveRoot: true, wantRoot: true},
		{name: "root-already-correct", rootLayout: "profile-correct", moveRoot: true},
		{name: "root-missing", rootLayout: "missing", moveRoot: true},
		{name: "root-ambiguous", rootLayout: "ambiguous", moveRoot: true},
		{name: "volume-snapshot-error", reqDisk: issue185Disk(bug123PoolA, "vol"), failSnapshots: true},
		{name: "root-snapshot-error", moveRoot: true, failSnapshots: true},
		{name: "snapshot-write-error", reqDisk: issue185Disk(bug123PoolA, "vol-fail"), failWrite: true},
		{name: "restore-local", moveRoot: true, wantRoot: true, restore: true},
		{name: "restore-profile", rootLayout: "profile", moveRoot: true, wantRoot: true, restore: true},
	}

	for _, tt := range tests {
		s.Run(tt.name, func() {
			require := s.Require()
			st := s.d.State()
			name := "issue431-" + tt.name
			root := deviceConfig.Device{"type": "disk", "path": "/", "pool": oldPool, "size": "1GiB"}
			local := deviceConfig.Devices{"root": root.Clone()}
			snapshot := deviceConfig.Devices{}
			var profiles []string
			switch tt.rootLayout {
			case "profile":
				profiles = []string{"issue431-root-old"}
				delete(local, "root")
			case "profile-correct":
				profiles = []string{"issue431-root-new"}
			case "missing":
			case "ambiguous":
				snapshot["root"] = root.Clone()
				snapshot["second-root"] = root.Clone()
			default:
				snapshot["snapshot-root"] = root.Clone()
			}

			if tt.reqDisk != nil {
				local["data"] = issue185Disk(oldPool, "vol")
				snapshot["renamed-device"] = issue185Disk(oldPool, "vol/sub")
				snapshot["plain"] = deviceConfig.Device{"type": "disk", "path": "/plain", "pool": oldPool, "source": "vol/plain"}
				snapshot["unrelated"] = issue185Disk(oldPool, "other/sub")
			}

			if tt.alias {
				local["alias"] = issue185Disk(oldPool, "vol")
				local["alias"]["path"] = "/alias"
			}

			// The snapshot's reference to the profile's volume stays as it is.
			if tt.profileDisk {
				profiles = append(profiles, "issue431-pdata")
				snapshot["profile-ref"] = issue185Disk(oldPool, "pvol/sub")
			}

			// Restore rows model the completed storage transfer with volume records already on the destination pool.
			volumePool := oldPool
			if tt.restore {
				volumePool = bug123PoolA
			}

			target := s.issue185Container(api.ProjectDefaultName, name, volumePool, nil, profiles)
			target = s.issue431SetDevices(target, local)
			s.issue431Snapshot(target, "s1", snapshot)
			s.issue431Snapshot(target, "s2", snapshot)
			before := target.LocalDevices().Clone()

			reqPool := oldPool
			if tt.moveRoot {
				reqPool = bug123PoolA
			}

			req := bug123Request(name, s.bug123Architecture(target), reqPool)
			if tt.reqDisk != nil {
				req.Devices["data"] = tt.reqDisk
			}

			var errSnapshots error
			if tt.failSnapshots {
				errSnapshots = errors.New("issue431 snapshot load failed")
			}

			// The database refuses the moved volume in a snapshot's devices, after the instance's own devices were written.
			if tt.failWrite {
				_, err := st.DB.Cluster.ExecContext(context.Background(), "CREATE TRIGGER issue431_fail BEFORE INSERT ON instances_snapshots_devices_config WHEN NEW.value LIKE 'vol-fail/%' BEGIN SELECT RAISE(ABORT, 'issue431-marker'); END")
				require.NoError(err)
				defer func() { _, _ = st.DB.Cluster.ExecContext(context.Background(), "DROP TRIGGER issue431_fail") }()
			}

			received, calls, err := s.issue431Receive(target, req, true, false, errSnapshots)
			if tt.failSnapshots || tt.failWrite {
				wantErr := "issue431-marker"
				if tt.failSnapshots {
					wantErr = errSnapshots.Error()
				}

				require.ErrorContains(err, wantErr)
				require.Equal(1, calls)
				stored, err := instance.LoadByProjectAndName(st, api.ProjectDefaultName, name)
				require.NoError(err)
				require.Equal(before, stored.LocalDevices())
				snap, err := instance.LoadByProjectAndName(st, api.ProjectDefaultName, name+"/s1")
				require.NoError(err)
				require.Equal(snapshot.CloneNative(), snap.LocalDevices().CloneNative())
				return
			}

			require.NoError(err)
			if tt.noSnapshotWork {
				require.Zero(calls)
			}

			stored, err := instance.LoadByProjectAndName(st, api.ProjectDefaultName, name)
			require.NoError(err)
			_, storedRoot, err := internalInstance.GetRootDiskDevice(stored.ExpandedDevices().CloneNative())
			require.NoError(err)
			require.Equal(reqPool, storedRoot["pool"])
			if tt.reqDisk != nil {
				require.Equal(tt.reqDisk, received["data"])
				require.Equal(tt.reqDisk, map[string]string(stored.LocalDevices()["data"]))
			}

			if tt.restore {
				snap, err := instance.LoadByProjectAndName(st, api.ProjectDefaultName, name+"/s2")
				require.NoError(err)
				stored.SetOperation(&operations.Operation{})
				require.NoError(stored.Restore(snap, false, false))
				stored, err = instance.LoadByProjectAndName(st, api.ProjectDefaultName, name)
				require.NoError(err)
				_, localRoot, err := internalInstance.GetRootDiskDevice(stored.LocalDevices().CloneNative())
				require.NoError(err)
				require.Equal(bug123PoolA, localRoot["pool"])
				_, expandedRoot, err := internalInstance.GetRootDiskDevice(stored.ExpandedDevices().CloneNative())
				require.NoError(err)
				require.Equal(bug123PoolA, expandedRoot["pool"])
			}

			want := snapshot.Clone()
			if tt.reqDisk != nil {
				want["renamed-device"]["pool"] = tt.wantPool
				want["renamed-device"]["source"] = tt.wantVolume + "/sub"
				want["plain"]["pool"] = tt.wantPool
				want["plain"]["source"] = tt.wantVolume + "/plain"
			}

			if tt.wantRoot {
				rootName := "snapshot-root"
				if tt.rootLayout == "profile" {
					rootName = "root"
				}

				want[rootName] = root.Clone()
				want[rootName]["pool"] = bug123PoolA
			}

			for _, snapName := range []string{"s1", "s2"} {
				snap, err := instance.LoadByProjectAndName(st, api.ProjectDefaultName, name+"/"+snapName)
				require.NoError(err)
				require.Equal(want.CloneNative(), snap.LocalDevices().CloneNative())
			}
		})
	}
}

// TestIssue431RefreshTargetDevices checks that existing dependent disks receive into and keep the target's devices.
func (s *containerTestSuite) TestIssue431RefreshTargetDevices() {
	s.bug123CreatePool()
	targetDisk := issue185Disk(bug123PoolA, "target-vol")
	s.issue185Profile("issue431-data", targetDisk)
	tests := []struct {
		name       string
		profile    bool
		omitDisk   bool
		nilDevices bool
		nilRequest bool
		source     string
		readonly   bool
		newDisk    bool
	}{
		{name: "source-pool"},
		{name: "source-override", source: "override"},
		{name: "other-key", readonly: true},
		{name: "nil-request", nilRequest: true},
		{name: "profile-present", profile: true},
		{name: "profile-omitted", profile: true, omitDisk: true},
		{name: "profile-nil-devices", profile: true, nilDevices: true},
		{name: "new-disk", newDisk: true},
	}

	for _, tt := range tests {
		s.Run(tt.name, func() {
			require := s.Require()
			st := s.d.State()
			name := "issue431-refresh-" + tt.name
			local := map[string]map[string]string{}
			var profiles []string
			if tt.profile {
				profiles = []string{"issue431-data"}
			} else if !tt.newDisk {
				local["data"] = targetDisk
			}

			target := s.issue185Container(api.ProjectDefaultName, name, daemonTestSuiteDefaultStoragePool, local, profiles)
			req := bug123Request(name, s.bug123Architecture(target), daemonTestSuiteDefaultStoragePool)
			source := "target-vol"
			if tt.source != "" {
				source = tt.source
			}

			reqDisk := issue185Disk(daemonTestSuiteDefaultStoragePool, source)
			if tt.source != "" {
				reqDisk["pool"] = bug123PoolA
			}

			if tt.readonly {
				reqDisk["readonly"] = "true"
			}

			if tt.nilDevices {
				req.Devices = nil
			} else if !tt.omitDisk {
				req.Devices["data"] = reqDisk
			}

			received, calls, err := s.issue431Receive(target, req, false, tt.nilRequest, nil)
			require.NoError(err)
			require.Zero(calls)
			want := targetDisk
			if tt.newDisk {
				want = reqDisk
			}

			require.Equal(want, received["data"])
			stored, err := instance.LoadByProjectAndName(st, api.ProjectDefaultName, name)
			require.NoError(err)
			if tt.profile {
				require.NotContains(stored.LocalDevices(), "data")
			} else {
				require.Equal(want, map[string]string(stored.LocalDevices()["data"]))
			}

			require.Equal(want, map[string]string(stored.ExpandedDevices()["data"]))
		})
	}
}
