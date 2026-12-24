package main

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"time"

	clusterRequest "github.com/lxc/incus/v7/internal/server/cluster/request"
	"github.com/lxc/incus/v7/internal/server/db"
	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/request"
	"github.com/lxc/incus/v7/shared/api"
)

// issue314Create adds a container (or snapshot) record, with a volume record for a container, on the default test pool.
func (s *containerTestSuite) issue314Create(name string, stateful bool, snapshot bool) instance.Instance {
	require := s.Require()
	st := s.d.State()
	args := db.InstanceArgs{Name: name, Type: instancetype.Container, Stateful: stateful, Snapshot: snapshot}
	if !snapshot {
		args.Devices = deviceConfig.NewDevices(bug123Root(daemonTestSuiteDefaultStoragePool))
	}

	inst, op, _, err := instance.CreateInternal(st, args, nil, true, true, false)
	require.NoError(err)
	op.Done(nil)

	if snapshot {
		return inst
	}

	err = st.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		poolID, err := tx.GetStoragePoolID(ctx, daemonTestSuiteDefaultStoragePool)
		if err != nil {
			return err
		}

		_, err = tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, name, "", db.StoragePoolVolumeTypeContainer, poolID, nil, db.StoragePoolVolumeContentTypeFS, time.Now())
		return err
	})
	require.NoError(err)

	return inst
}

// issue314Stateful returns the stored stateful flag of an instance or snapshot.
func (s *containerTestSuite) issue314Stateful(name string) bool {
	inst, err := instance.LoadByProjectAndName(s.d.State(), api.ProjectDefaultName, name)
	s.Require().NoError(err)

	return inst.IsStateful()
}

// issue314CopyArgs returns the creation arguments a copy of the source onto the named target uses.
func issue314CopyArgs(source instance.Instance, name string, stateful bool) db.InstanceArgs {
	return db.InstanceArgs{Project: api.ProjectDefaultName, Name: name, Type: source.Type(), Architecture: source.Architecture(), Stateful: stateful}
}

// issue314CopyRequest returns a local copy request for the default test pool.
func issue314CopyRequest(source string, name string, refresh bool, stateful bool) api.InstancesPost {
	req := bug123Request(name, "", daemonTestSuiteDefaultStoragePool)
	req.Stateful = stateful
	req.Source = api.InstanceSource{Type: "copy", Source: source, Refresh: refresh}

	return req
}

// TestIssue314CopyRefreshStateful checks that a local refresh onto an existing target gives it the copy's stateful flag.
func (s *containerTestSuite) TestIssue314CopyRefreshStateful() {
	for _, tc := range []struct {
		name         string
		source       bool
		target       bool
		request      bool
		instanceOnly bool
	}{
		{name: "clear", target: true},
		{name: "clear-instance-only", target: true, instanceOnly: true},
		{name: "clear-saved-state-source", source: true, target: true},
		{name: "set", source: true, request: true},
		{name: "keep-stateless"},
		{name: "keep-stateless-saved-state-source", source: true},
		{name: "keep-stateful", source: true, target: true, request: true},
	} {
		s.Run(tc.name, func() {
			require := s.Require()
			source := s.issue314Create("issue314-refresh-src-"+tc.name, tc.source, false)
			target := s.issue314Create("issue314-refresh-tgt-"+tc.name, tc.target, false)

			inst, err := instanceCreateAsCopy(s.d.State(), instanceCreateAsCopyOpts{
				sourceInstance: source,
				targetInstance: issue314CopyArgs(source, target.Name(), tc.request),
				instanceOnly:   tc.instanceOnly,
				refresh:        true,
			}, nil)
			require.NoError(err)
			require.Equal(target.ID(), inst.ID())
			require.Equal(tc.request, inst.IsStateful(), "returned instance")

			rendered, _, err := inst.Render()
			require.NoError(err)
			apiInst, ok := rendered.(*api.Instance)
			require.True(ok)
			require.Equal(tc.request, apiInst.Stateful, "rendered instance")

			require.Equal(tc.request, s.issue314Stateful(target.Name()), "stored instance")
			require.Equal(tc.source, s.issue314Stateful(source.Name()), "source")
		})
	}

	for _, stateful := range []bool{false, true} {
		s.Run(fmt.Sprintf("missing-target-%t", stateful), func() {
			require := s.Require()
			source := s.issue314Create(fmt.Sprintf("issue314-missing-src-%t", stateful), true, false)
			name := fmt.Sprintf("issue314-missing-tgt-%t", stateful)

			inst, err := instanceCreateAsCopy(s.d.State(), instanceCreateAsCopyOpts{
				sourceInstance: source,
				targetInstance: issue314CopyArgs(source, name, stateful),
				refresh:        true,
			}, nil)
			require.NoError(err)
			require.Equal(stateful, inst.IsStateful(), "returned instance")

			rendered, _, err := inst.Render()
			require.NoError(err)
			apiInst, ok := rendered.(*api.Instance)
			require.True(ok)
			require.Equal(stateful, apiInst.Stateful, "rendered instance")

			require.Equal(stateful, s.issue314Stateful(name), "stored instance")
			require.True(s.issue314Stateful(source.Name()), "source")
		})
	}

	s.Run("api", func() {
		require := s.Require()
		s.issue314Create("issue314-api-src", false, false)
		s.issue314Create("issue314-api-tgt", true, false)

		req := issue314CopyRequest("issue314-api-src", "issue314-api-tgt", true, false)
		resp := createFromCopy(context.Background(), s.d.State(), httptest.NewRequest(http.MethodPost, "/1.0/instances", nil), api.ProjectDefaultName, nil, &req)
		require.NoError(s.bug123Wait(resp))
		require.False(s.issue314Stateful("issue314-api-tgt"))
	})
}

// TestIssue314MigrationRefreshStateful checks that a migration refresh onto an existing target gives it the copy's stateful flag.
func (s *containerTestSuite) TestIssue314MigrationRefreshStateful() {
	criuDir := s.T().TempDir()
	s.Require().NoError(os.WriteFile(filepath.Join(criuDir, "criu"), []byte("#!/bin/sh\nexit 0\n"), 0o755))
	s.T().Setenv("PATH", criuDir+":"+os.Getenv("PATH"))

	st := s.d.State()
	server, _, cleanup := s.bug123Member(st, false)
	defer cleanup()
	s.bug123RegisterMember(st, server, "issue314-member")

	for _, tc := range []struct {
		name        string
		target      bool
		request     bool
		live        bool
		failReceive bool
		move        bool
		want        bool
	}{
		{name: "clear", target: true},
		{name: "set", request: true, want: true},
		{name: "keep-stateless"},
		{name: "keep-stateful", target: true, request: true, want: true},
		{name: "failed-receive", target: true, failReceive: true, want: true},
		{name: "live", target: true, live: true, want: true},
		{name: "cluster-move", target: true, move: true, want: true},
	} {
		s.Run(tc.name, func() {
			require := s.Require()
			target := s.issue314Create("issue314-migration-"+tc.name, tc.target, false)

			// The receive fails when its channel has no room.
			capacity := 1
			if tc.failReceive {
				capacity = 0
			}

			received := make(chan bug123ReceiveResult, capacity)
			restore := bug123WrapLoad(target.Name(), func(inst instance.Instance) instance.Instance {
				return &bug123ReceiveInstance{Instance: inst, received: received}
			})
			defer restore()

			req := bug123Request(target.Name(), s.bug123Architecture(target), daemonTestSuiteDefaultStoragePool)
			req.Stateful = tc.request
			bug123Pull(&req, st, server)
			if tc.live {
				req.Source.Live = true
				req.Source.Websockets[api.SecretNameState] = "bug123-state"
			}

			r := httptest.NewRequest(http.MethodPost, "/1.0/instances", nil)
			if tc.move {
				req.Source.Refresh = false
				req.Source.Source = req.Name
				r.Header.Set("User-Agent", clusterRequest.UserAgentNotifier)
				r = r.WithContext(context.WithValue(r.Context(), request.CtxForwardedProtocol, ""))
			}

			resp := createFromMigration(context.Background(), st, r, api.ProjectDefaultName, nil, &req)
			err := s.bug123Wait(resp)
			if tc.failReceive {
				require.EqualError(err, "Error transferring instance data: Failed migration on target: unexpected duplicate migration receive")
			} else {
				require.NoError(err)
				require.Len(received, 1)
				result := <-received
				require.Equal(target.ID(), result.instanceID)
				require.Equal(!tc.move, result.args.Refresh)
				require.Equal(tc.live, result.args.Live)
			}

			require.Equal(tc.want, s.issue314Stateful(target.Name()))
		})
	}
}

// TestIssue314CopySnapshotStateful checks that a local copy and a local refresh keep each copied snapshot's stateful flag.
func (s *containerTestSuite) TestIssue314CopySnapshotStateful() {
	snapshotFlags := func(name string) map[string]bool {
		inst, err := instance.LoadByProjectAndName(s.d.State(), api.ProjectDefaultName, name)
		s.Require().NoError(err)
		snapshots, err := inst.Snapshots()
		s.Require().NoError(err)

		flags := make(map[string]bool, len(snapshots))
		for _, snapshot := range snapshots {
			flags[snapshot.Name()] = snapshot.IsStateful()
		}

		return flags
	}

	for _, tc := range []struct {
		name         string
		refresh      bool
		instanceOnly bool
	}{
		{name: "copy"},
		{name: "refresh", refresh: true},
		{name: "copy-instance-only", instanceOnly: true},
		{name: "refresh-instance-only", refresh: true, instanceOnly: true},
	} {
		s.Run(tc.name, func() {
			require := s.Require()
			source := "issue314-snap-" + tc.name + "-src"
			target := "issue314-snap-" + tc.name + "-tgt"
			s.issue314Create(source, false, false)
			s.issue314Create(source+"/snap0", true, true)
			s.issue314Create(source+"/snap1", false, true)
			if tc.refresh {
				s.issue314Create(target, false, false)
			}

			req := issue314CopyRequest(source, target, tc.refresh, false)
			req.Source.InstanceOnly = tc.instanceOnly
			resp := createFromCopy(context.Background(), s.d.State(), httptest.NewRequest(http.MethodPost, "/1.0/instances", nil), api.ProjectDefaultName, nil, &req)
			require.NoError(s.bug123Wait(resp))

			want := map[string]bool{target + "/snap0": true, target + "/snap1": false}
			if tc.instanceOnly {
				want = map[string]bool{}
			}

			require.Equal(want, snapshotFlags(target))
			require.False(s.issue314Stateful(target))
			require.False(s.issue314Stateful(source))
			require.Equal(map[string]bool{source + "/snap0": true, source + "/snap1": false}, snapshotFlags(source))
		})
	}
}

// TestIssue314CopyStatefulRenameBeforeRedirect checks that a stateful copy is refused a new name before any cluster redirect.
func (s *containerTestSuite) TestIssue314CopyStatefulRenameBeforeRedirect() {
	s.issue314Create("issue314-rename-src", true, false)
	s.issue314Create("issue314-rename-src/snap0", true, true)

	nameErr := fmt.Sprintf("Instance name cannot be changed during stateful copy (%q to %q)", "issue314-rename-src", "issue314-rename-other")
	offline := "The source instance is currently offline"

	for _, tc := range []struct {
		name     string
		source   string
		target   string
		stateful bool
		redirect bool
		want     string
	}{
		{name: "redirected-rename", source: "issue314-rename-src", target: "issue314-rename-other", stateful: true, redirect: true, want: nameErr},
		{name: "redirected-snapshot-rename", source: "issue314-rename-src/snap0", target: "issue314-rename-other", stateful: true, redirect: true, want: nameErr},
		{name: "plain-rename", source: "issue314-rename-src", target: "issue314-rename-other", stateful: true, want: nameErr},
		{name: "plain-snapshot-rename", source: "issue314-rename-src/snap0", target: "issue314-rename-other", stateful: true, want: nameErr},
		{name: "redirected-stateless-rename", source: "issue314-rename-src", target: "issue314-rename-other", redirect: true, want: offline},
		{name: "redirected-snapshot-parent-name", source: "issue314-rename-src/snap0", target: "issue314-rename-src", stateful: true, redirect: true, want: offline},
	} {
		s.Run(tc.name, func() {
			require := s.Require()
			st := s.d.State()
			if tc.redirect {
				st.ServerClustered = true
				st.ServerName = "issue314-target-member"
			}

			req := issue314CopyRequest(tc.source, tc.target, false, tc.stateful)
			resp := createFromCopy(context.Background(), st, httptest.NewRequest(http.MethodPost, "/1.0/instances", nil), api.ProjectDefaultName, nil, &req)
			require.Equal(http.StatusBadRequest, resp.Code())
			require.Equal(tc.want, resp.String())
		})
	}
}
