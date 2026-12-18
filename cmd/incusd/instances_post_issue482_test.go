package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/state"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/revert"
)

// issue482RunningInstance is a source that reports itself running, as the client only asks for a live copy of a running instance.
type issue482RunningInstance struct {
	instance.Instance
}

// IsRunning reports the source as running.
func (d *issue482RunningInstance) IsRunning() bool {
	return true
}

// issue482MemberHandler wraps the fake member's routes: it answers instance state requests with a running instance,
// counting them, and passes snapshot exports to the instance export route, which records them.
func issue482MemberHandler(next http.Handler, stateHits *atomic.Int32) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		name, rest, _ := strings.Cut(strings.TrimPrefix(r.URL.Path, "/1.0/instances/"), "/")
		if strings.HasPrefix(r.URL.Path, "/1.0/instances/") && r.Method == http.MethodGet && rest == "state" {
			stateHits.Add(1)
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(api.ResponseRaw{
				Type:       api.SyncResponse,
				Status:     api.Success.String(),
				StatusCode: int(api.Success),
				Metadata:   api.InstanceState{Status: api.Running.String(), StatusCode: api.Running},
			})

			return
		}

		if strings.HasPrefix(r.URL.Path, "/1.0/instances/") && r.Method == http.MethodPost && strings.HasPrefix(rest, "snapshots/") {
			r.URL.Path = "/1.0/instances/" + name
		}

		next.ServeHTTP(w, r)
	})
}

// TestIssue482CopyRedirectNotLive checks that a copy redirected to a migration from the source's member never
// transfers the source's running state, on every redirect branch, while the saved state is still copied.
func (s *containerTestSuite) TestIssue482CopyRedirectNotLive() {
	s.bug123CreatePool()
	for _, row := range []struct {
		name       string
		vm         bool
		sourcePool string
		remote     bool
		snapshot   bool
		running    bool
		live       bool
		stateful   bool
		stateHits  int32
	}{
		{name: "container-other-pool-live", sourcePool: bug123PoolA, running: true, live: true},
		{name: "vm-local-pool-live", vm: true, running: true, live: true},
		{name: "vm-remote-running-live", vm: true, remote: true, live: true, stateHits: 1},
		{name: "container-stateless", running: true},
		{name: "snapshot-live", snapshot: true, live: true},
		{name: "saved-state", stateful: true},
		{name: "saved-state-live", stateful: true, live: true},
	} {
		s.Run(row.name, func() {
			require := s.Require()
			st := issue136State(&s.daemonTestSuite)
			parentName := "issue482-" + row.name
			sourcePool := row.sourcePool
			if sourcePool == "" {
				sourcePool = daemonTestSuiteDefaultStoragePool
			}

			var source instance.Instance
			if row.vm {
				source = issue136CreateVM(&s.daemonTestSuite, st, parentName, nil, nil)
			} else {
				source = s.bug123CreateInstance(parentName, sourcePool, false)
			}

			sourceName := parentName
			if row.snapshot {
				require.NoError(source.Snapshot("snap0", time.Time{}, false))
				sourceName = parentName + "/snap0"
			}

			if row.stateful {
				err := st.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
					return tx.UpdateInstanceStatefulFlag(ctx, source.ID(), true)
				})
				require.NoError(err)
			}

			if row.running {
				restoreLoad := bug123WrapLoad(parentName, func(inst instance.Instance) instance.Instance {
					return &issue482RunningInstance{Instance: inst}
				})
				defer restoreLoad()
			}

			// The source lives on a fake member that records the export request it is asked for.
			server, requests, cleanup := s.bug123Member(st, false)
			handler := server.Config.Handler
			defer func() { server.Config.Handler = handler }()
			defer cleanup()
			var stateHits atomic.Int32
			server.Config.Handler = issue482MemberHandler(server.Config.Handler, &stateHits)
			nodeID := s.bug123RegisterMember(st, server, "issue482-member-"+row.name)
			s.bug123AttachSource(st, source, nodeID)

			// A stateful copy keeps the source's name, the temporary name of a move is the accepted exception.
			targetName := "issue482-target-" + row.name
			if row.stateful {
				reloaded, err := instance.LoadByProjectAndName(st, api.ProjectDefaultName, parentName)
				require.NoError(err)
				targetName, err = instance.MoveTemporaryName(reloaded)
				require.NoError(err)
			}

			if row.remote {
				remoteDrivers := db.StorageRemoteDriverNames
				db.StorageRemoteDriverNames = func() []string {
					return append(slices.Clone(remoteDrivers()), "mock")
				}

				defer func() { db.StorageRemoteDriverNames = remoteDrivers }()
			}

			// The new instance records the migration it receives instead of transferring any data.
			received := make(chan bug123ReceiveResult, 1)
			var created atomic.Bool
			var createdStateful atomic.Bool
			create := instance.Create
			instance.Create = func(cs *state.State, args db.InstanceArgs, p api.Project, partial bool, op *operations.Operation) (instance.Instance, revert.Hook, error) {
				inst, hook, err := create(cs, args, p, partial, op)
				if err != nil || args.Project != api.ProjectDefaultName || args.Name != targetName {
					return inst, hook, err
				}

				created.Store(true)
				createdStateful.Store(args.Stateful)

				return &bug123ReceiveInstance{Instance: inst, received: received}, hook, nil
			}

			defer func() { instance.Create = create }()

			req := bug123Request(targetName, s.bug123Architecture(source), daemonTestSuiteDefaultStoragePool)
			if row.vm {
				req.Type = api.InstanceTypeVM
			}

			req.Source = api.InstanceSource{Type: "copy", Source: sourceName, Live: row.live}
			req.Stateful = row.stateful
			st.ServerClustered = true
			r := httptest.NewRequest(http.MethodPost, "/1.0/instances", nil)
			resp := createFromCopy(context.Background(), st, r, api.ProjectDefaultName, nil, &req)

			require.Len(requests, 1, resp.String())
			export := <-requests
			require.True(export.Migration)
			require.False(export.Live, "The source member was asked for a live export")
			require.Equal(http.StatusAccepted, resp.Code(), resp.String())
			require.NoError(s.bug123Wait(resp))
			require.True(created.Load())
			require.Len(received, 1)
			result := <-received
			require.False(result.args.Live, "The new instance was asked to receive a live migration")
			require.Equal(row.stateful, createdStateful.Load())

			target, err := instance.LoadByProjectAndName(st, api.ProjectDefaultName, targetName)
			require.NoError(err)
			require.Equal(row.stateful, target.IsStateful())
			require.Equal(row.stateHits, stateHits.Load())
		})
	}
}
