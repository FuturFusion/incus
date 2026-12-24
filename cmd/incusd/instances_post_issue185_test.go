package main

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"time"

	clusterRequest "github.com/lxc/incus/v7/internal/server/cluster/request"
	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/internal/server/db/cluster"
	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/request"
	"github.com/lxc/incus/v7/internal/server/response"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/osarch"
)

const (
	issue185Project = "issue185-project"
	issue185PoolB   = "issue185-pool-b"
)

// issue185Disk returns a dependent disk device.
func issue185Disk(pool string, source string) map[string]string {
	return map[string]string{"type": "disk", "path": "/mnt", "pool": pool, "source": source, "dependent": "true"}
}

// issue185StorageProject creates a project with its own storage volumes.
func (s *containerTestSuite) issue185StorageProject() {
	err := s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		id, err := cluster.CreateProject(ctx, tx.Tx(), cluster.Project{Name: issue185Project})
		if err != nil {
			return err
		}

		return cluster.CreateProjectConfig(ctx, tx.Tx(), id, map[string]string{"features.storage.volumes": "true"})
	})
	s.Require().NoError(err)
}

// issue185Container creates a stopped container with its root volume record, the extra local devices and profiles.
func (s *containerTestSuite) issue185Container(projectName string, name string, pool string, devices map[string]map[string]string, profiles []string) instance.Instance {
	require := s.Require()
	st := s.d.State()
	root := map[string]string{"type": "disk", "path": "/", "pool": pool}
	inst, op, _, err := instance.CreateInternal(st, db.InstanceArgs{Type: instancetype.Container, Name: name, Project: projectName, Devices: deviceConfig.Devices{"root": root}}, nil, true, true, false)
	require.NoError(err)
	op.Done(nil)

	all := map[string]map[string]string{"root": root}
	for devName, dev := range devices {
		all[devName] = dev
	}

	err = st.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		poolID, err := tx.GetStoragePoolID(ctx, pool)
		if err != nil {
			return err
		}

		_, err = tx.CreateStoragePoolVolume(ctx, projectName, name, "", db.StoragePoolVolumeTypeContainer, poolID, nil, db.StoragePoolVolumeContentTypeFS, time.Now())
		if err != nil {
			return err
		}

		dbDevices, err := cluster.APIToDevices(all)
		if err != nil {
			return err
		}

		err = cluster.UpdateInstanceDevices(ctx, tx.Tx(), int64(inst.ID()), dbDevices)
		if err != nil {
			return err
		}

		return cluster.UpdateInstanceProfiles(ctx, tx.Tx(), inst.ID(), projectName, profiles)
	})
	require.NoError(err)

	inst, err = instance.LoadByProjectAndName(st, projectName, name)
	require.NoError(err)

	return inst
}

// issue185Profile creates a default-project profile holding the dependent disk "data".
func (s *containerTestSuite) issue185Profile(name string, disk map[string]string) {
	err := s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		id, err := cluster.CreateProfile(ctx, tx.Tx(), cluster.Profile{Project: api.ProjectDefaultName, Name: name})
		if err != nil {
			return err
		}

		devices, err := cluster.APIToDevices(map[string]map[string]string{"data": disk})
		if err != nil {
			return err
		}

		return cluster.CreateProfileDevices(ctx, tx.Tx(), id, devices)
	})
	s.Require().NoError(err)
}

// issue185Snapshots returns the names of an instance's snapshots.
func (s *containerTestSuite) issue185Snapshots(projectName string, name string) []string {
	inst, err := instance.LoadByProjectAndName(s.d.State(), projectName, name)
	s.Require().NoError(err)
	snaps, err := inst.Snapshots()
	s.Require().NoError(err)
	names := []string{}
	for _, snap := range snaps {
		names = append(names, snap.Name())
	}

	return names
}

// TestIssue185LocalRefreshNewDependentDisk checks that a local refresh refuses a new dependent disk it can't put where the request says.
func (s *containerTestSuite) TestIssue185LocalRefreshNewDependentDisk() {
	require := s.Require()
	_, err := dbStoragePoolCreateAndUpdateCache(context.Background(), s.d.State(), issue185PoolB, "", "mock", map[string]string{})
	require.NoError(err)
	s.issue185StorageProject()
	s.issue185Profile("issue185-target-data", issue185Disk(daemonTestSuiteDefaultStoragePool, "vol-p"))
	source := s.issue185Container(api.ProjectDefaultName, "issue185-src", daemonTestSuiteDefaultStoragePool, map[string]map[string]string{"data": issue185Disk(daemonTestSuiteDefaultStoragePool, "vol1")}, nil)

	tests := []struct {
		name          string
		project       string
		rootPool      string
		targetDisk    map[string]string
		targetProfile bool
		reqDisk       map[string]string
		refused       bool
		redirect      bool
	}{
		{name: "other-project-same-root", project: issue185Project, rootPool: daemonTestSuiteDefaultStoragePool, reqDisk: issue185Disk(daemonTestSuiteDefaultStoragePool, "vol1"), refused: true},
		{name: "other-project-pool-override", project: issue185Project, rootPool: issue185PoolB, reqDisk: issue185Disk(issue185PoolB, "vol1"), refused: true},
		{name: "other-project-source-override", project: issue185Project, rootPool: issue185PoolB, reqDisk: issue185Disk(daemonTestSuiteDefaultStoragePool, "vol9"), refused: true},
		{name: "same-project-source-override", project: api.ProjectDefaultName, rootPool: issue185PoolB, reqDisk: issue185Disk(daemonTestSuiteDefaultStoragePool, "vol9"), refused: true},
		{name: "request-without-disk", project: issue185Project, rootPool: issue185PoolB, refused: true},

		// The fallback puts the disk where the request says, and a target's own disk is refreshed in place.
		{name: "fallback", project: issue185Project, rootPool: issue185PoolB, reqDisk: issue185Disk(daemonTestSuiteDefaultStoragePool, "vol1")},
		{name: "target-has-disk", project: issue185Project, rootPool: daemonTestSuiteDefaultStoragePool, targetDisk: issue185Disk(daemonTestSuiteDefaultStoragePool, "vol-t"), reqDisk: issue185Disk(daemonTestSuiteDefaultStoragePool, "vol1")},
		{name: "target-has-disk-storage-pool", project: issue185Project, rootPool: daemonTestSuiteDefaultStoragePool, targetDisk: issue185Disk(daemonTestSuiteDefaultStoragePool, "vol-t"), reqDisk: issue185Disk(issue185PoolB, "vol1")},
		{name: "target-profile-disk", project: issue185Project, rootPool: daemonTestSuiteDefaultStoragePool, targetProfile: true, reqDisk: issue185Disk(daemonTestSuiteDefaultStoragePool, "vol1")},

		// A source on another member on local storage goes to a migration, whose receive puts the disk where the request says.
		{name: "redirected", project: issue185Project, rootPool: daemonTestSuiteDefaultStoragePool, reqDisk: issue185Disk(daemonTestSuiteDefaultStoragePool, "vol1"), redirect: true},
	}

	for _, tt := range tests {
		s.Run(tt.name, func() {
			require := s.Require()
			targetName := "issue185-" + tt.name
			targetDevices := map[string]map[string]string{}
			if tt.targetDisk != nil {
				targetDevices["data"] = tt.targetDisk
			}

			var profiles []string
			if tt.targetProfile {
				profiles = []string{"issue185-target-data"}
			}

			target := s.issue185Container(tt.project, targetName, tt.rootPool, targetDevices, profiles)
			require.NoError(target.Snapshot("keep", time.Time{}, false))

			reqDevices := map[string]map[string]string{"root": {"type": "disk", "path": "/", "pool": daemonTestSuiteDefaultStoragePool}}
			if tt.reqDisk != nil {
				reqDevices["data"] = tt.reqDisk
			}

			req := api.InstancesPost{
				InstancePut: api.InstancePut{Config: map[string]string{}, Devices: reqDevices, Profiles: []string{}},
				Name:        targetName,
				Type:        api.InstanceTypeContainer,
				Source:      api.InstanceSource{Type: "copy", Source: source.Name(), Project: api.ProjectDefaultName, Refresh: true},
			}

			r := httptest.NewRequest(http.MethodPost, "/1.0/instances", nil)
			r = r.WithContext(context.WithValue(context.WithValue(r.Context(), request.CtxUsername, "test"), request.CtxProtocol, "unix"))
			st := s.d.State()
			if tt.redirect {
				st.ServerClustered = true
				st.ServerName = source.Location() + "-target"
			}

			before := operations.Clone()
			resp := createFromCopy(context.Background(), st, r, tt.project, nil, &req)
			if tt.redirect {
				require.Equal(http.StatusBadRequest, resp.Code())
				require.Equal("The source instance is currently offline", resp.String())
				return
			}

			if !tt.refused {
				require.NoError(s.bug123Wait(resp))
				return
			}

			require.Equal(http.StatusBadRequest, resp.Code(), resp.String())
			require.Contains(resp.String(), fmt.Sprintf("Cannot refresh instance %q: dependent disk %q is missing on the target", targetName, "data"))
			for id := range operations.Clone() {
				_, found := before[id]
				require.True(found, "Refused refresh created operation %q", id)
			}

			require.Equal([]string{targetName + "/keep"}, s.issue185Snapshots(tt.project, targetName))
			current, err := instance.LoadByProjectAndName(s.d.State(), tt.project, targetName)
			require.NoError(err)
			require.Equal(target.LocalDevices(), current.LocalDevices())
		})
	}
}

// issue185ReceiveInstance records the devices a migration receive sees.
type issue185ReceiveInstance struct {
	instance.Instance
	received chan<- map[string]map[string]string
}

// MigrateReceive records the instance's devices without transferring anything.
func (d *issue185ReceiveInstance) MigrateReceive(_ instance.MigrateReceiveArgs) error {
	select {
	case d.received <- d.LocalDevices().CloneNative():
		return nil
	default:
		return fmt.Errorf("Unexpected duplicate migration receive")
	}
}

// TestIssue185RefreshSinkNewDependentDisk checks that a refresh receive puts a new dependent disk where the request says.
func (s *containerTestSuite) TestIssue185RefreshSinkNewDependentDisk() {
	s.bug123CreatePool()
	s.issue185Profile("issue185-data", issue185Disk(daemonTestSuiteDefaultStoragePool, "vol-p"))

	tests := []struct {
		name        string
		profileDisk bool
		move        bool
		moveRefresh bool
		reqDisk     map[string]string
		want        map[string]string
	}{
		{name: "source-override", reqDisk: issue185Disk(daemonTestSuiteDefaultStoragePool, "vol-new"), want: issue185Disk(daemonTestSuiteDefaultStoragePool, "vol-new")},
		{name: "pool-override", reqDisk: issue185Disk(bug123PoolA, "vol1"), want: issue185Disk(bug123PoolA, "vol1")},
		{name: "same-tuple", reqDisk: issue185Disk(daemonTestSuiteDefaultStoragePool, "vol1"), want: issue185Disk(daemonTestSuiteDefaultStoragePool, "vol1")},

		// A target's disk from a profile keeps its own volume and stays inherited.
		{name: "profile-disk-override", profileDisk: true, reqDisk: issue185Disk(bug123PoolA, "vol-p"), want: issue185Disk(daemonTestSuiteDefaultStoragePool, "vol-p")},

		// A cluster move takes the devices over once the transfer landed, not in the receive.
		{name: "cluster-move", move: true, reqDisk: issue185Disk(daemonTestSuiteDefaultStoragePool, "vol1")},
		{name: "cluster-move-refresh", move: true, moveRefresh: true, reqDisk: issue185Disk(daemonTestSuiteDefaultStoragePool, "vol1")},
	}

	for _, tt := range tests {
		s.Run(tt.name, func() {
			require := s.Require()
			st := s.d.State()
			architecture, err := osarch.ArchitectureName(st.OS.Architectures[0])
			require.NoError(err)

			name := "issue185-sink-" + tt.name
			var profiles []string
			if tt.profileDisk {
				profiles = []string{"issue185-data"}
			}

			target := s.issue185Container(api.ProjectDefaultName, name, daemonTestSuiteDefaultStoragePool, nil, profiles)
			server, _, cleanup := s.bug123Member(st, false)
			defer cleanup()

			received := make(chan map[string]map[string]string, 1)
			restore := bug123WrapLoad(target.Name(), func(inst instance.Instance) instance.Instance {
				return &issue185ReceiveInstance{Instance: inst, received: received}
			})
			defer restore()

			req := bug123Request(name, architecture, daemonTestSuiteDefaultStoragePool)
			bug123Pull(&req, st, server)
			req.Devices["data"] = tt.reqDisk
			req.Devices["plain"] = map[string]string{"type": "disk", "path": "/srv", "source": "/srv"}
			r := httptest.NewRequest(http.MethodPost, "/1.0/instances", nil)
			if tt.move {
				s.bug123RegisterMember(st, server, "issue185-member-"+tt.name)
				req.Source.Refresh = tt.moveRefresh
				req.Source.Source = req.Name
				r.Header.Set("User-Agent", clusterRequest.UserAgentNotifier)
				r = r.WithContext(context.WithValue(r.Context(), request.CtxForwardedProtocol, ""))
			}

			var resp response.Response
			var panicked any
			func() {
				defer func() { panicked = recover() }()
				resp = createFromMigration(context.Background(), st, r, api.ProjectDefaultName, nil, &req)
			}()

			require.Nil(panicked)
			require.NoError(s.bug123Wait(resp))

			var devices map[string]map[string]string
			select {
			case devices = <-received:
			default:
				require.FailNow("Migration receive was not called")
			}

			stored, err := instance.LoadByProjectAndName(st, api.ProjectDefaultName, name)
			require.NoError(err)
			require.NotContains(stored.LocalDevices(), "plain")
			if tt.want == nil {
				require.NotContains(devices, "data")
				return
			}

			require.Equal(tt.want, devices["data"])
			if tt.profileDisk {
				require.NotContains(stored.LocalDevices(), "data")
				require.Equal(tt.want, map[string]string(stored.ExpandedDevices()["data"]))
			} else {
				require.Equal(tt.want, map[string]string(stored.LocalDevices()["data"]))
			}
		})
	}
}
