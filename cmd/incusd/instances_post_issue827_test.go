package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lxc/incus/v7/internal/server/db"
	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/state"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/revert"
)

// TestIssue827SnapshotCopyMember checks which member reads a snapshot on shared storage.
func (s *containerTestSuite) TestIssue827SnapshotCopyMember() {
	for _, row := range []struct {
		name         string
		driver       string
		container    bool
		whole        bool
		instanceOnly bool
		refresh      bool
		stopped      bool
		stateError   bool
		offline      bool
		sameMember   bool
		wantState    bool
		wantExport   bool
		receive      bool
	}{
		{name: "running", driver: "lvmcluster", wantState: true, wantExport: true, receive: true},
		{name: "instance-only", driver: "lvmcluster", instanceOnly: true, wantState: true, wantExport: true},
		{name: "refresh", driver: "lvmcluster", refresh: true, wantState: true, wantExport: true},
		{name: "container", driver: "lvmcluster", container: true, wantState: true, wantExport: true},
		{name: "stopped", driver: "lvmcluster", stopped: true, wantState: true},
		{name: "state-error", driver: "lvmcluster", stateError: true, wantState: true},
		{name: "offline", driver: "lvmcluster", offline: true},
		{name: "same-member", driver: "lvmcluster", sameMember: true},
		{name: "ceph", driver: "ceph"},
		{name: "linstor", driver: "linstor"},
		{name: "truenas", driver: "truenas"},
		{name: "whole-running", driver: "lvmcluster", whole: true, wantState: true, wantExport: true},
		{name: "whole-stopped", driver: "lvmcluster", whole: true, stopped: true, wantState: true},
	} {
		s.Run(row.name, func() {
			require := s.Require()
			ctx := context.Background()
			st := issue136State(&s.daemonTestSuite)
			pool := "issue827-pool-" + row.name
			poolID, err := dbStoragePoolCreateAndUpdateCache(ctx, st, pool, "", row.driver, map[string]string{})
			require.NoError(err)

			createVM := func(name string) instance.Instance {
				args := db.InstanceArgs{Name: name, Type: instancetype.VM, Devices: deviceConfig.NewDevices(bug123Root(pool))}
				inst, op, _, err := instance.CreateInternal(st, args, nil, true, true, false)
				require.NoError(err)
				op.Done(nil)

				err = st.DB.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
					_, err := tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, name, "", db.StoragePoolVolumeTypeVM, poolID, nil, db.StoragePoolVolumeContentTypeBlock, time.Now())
					return err
				})
				require.NoError(err)

				return inst
			}

			parent := "issue827-" + row.name
			target := "issue827-target-" + row.name
			var source instance.Instance
			if row.container {
				source = s.bug123CreateInstance(parent, pool, false)
			} else {
				source = createVM(parent)
			}

			sourceName := parent
			parentPath := "/1.0/instances/" + parent
			exportPath := parentPath
			if !row.whole {
				require.NoError(source.Snapshot("snap0", time.Time{}, false))
				sourceName += "/snap0"
				exportPath += "/snapshots/snap0"
			}

			if row.refresh {
				createVM(target)
			}

			// Record the original paths before the issue 482 handler forwards snapshot exports.
			server, requests, cleanup := s.bug123Member(st, !row.receive)
			handler := server.Config.Handler
			defer func() { server.Config.Handler = handler }()
			defer cleanup()

			next := issue482MemberHandler(handler, new(atomic.Int32))
			var mu sync.Mutex
			var calls []string
			server.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if strings.HasPrefix(r.URL.Path, "/1.0/instances/") {
					mu.Lock()
					calls = append(calls, r.Method+" "+r.URL.Path)
					mu.Unlock()
				}

				if r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/state") {
					w.Header().Set("Content-Type", "application/json")
					switch {
					case r.URL.Path != parentPath+"/state":
						w.WriteHeader(http.StatusBadRequest)
						_ = json.NewEncoder(w).Encode(api.ResponseRaw{Type: api.ErrorResponse, Code: http.StatusBadRequest, Error: "Invalid instance name"})
						return
					case row.stateError:
						w.WriteHeader(http.StatusConflict)
						_ = json.NewEncoder(w).Encode(api.ResponseRaw{Type: api.ErrorResponse, Code: http.StatusConflict, Error: "state unavailable"})
						return
					case row.stopped:
						_ = json.NewEncoder(w).Encode(api.ResponseRaw{
							Type:       api.SyncResponse,
							Status:     api.Success.String(),
							StatusCode: int(api.Success),
							Metadata:   api.InstanceState{Status: api.Stopped.String(), StatusCode: api.Stopped},
						})
						return
					}
				}

				next.ServeHTTP(w, r)
			})

			member := "issue827-member-" + row.name
			nodeID := s.bug123RegisterMember(st, server, member)
			s.bug123AttachSource(st, source, nodeID)
			if row.offline {
				err = st.DB.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
					return tx.SetNodeHeartbeat(server.Listener.Addr().String(), time.Now().Add(-time.Hour))
				})
				require.NoError(err)
			}

			st.ServerClustered = true
			if row.sameMember {
				st.ServerName = member
			}

			received := make(chan bug123ReceiveResult, 1)
			if row.receive {
				create := instance.Create
				instance.Create = func(cs *state.State, args db.InstanceArgs, p api.Project, partial bool, op *operations.Operation) (instance.Instance, revert.Hook, error) {
					inst, hook, err := create(cs, args, p, partial, op)
					if err != nil || args.Project != api.ProjectDefaultName || args.Name != target {
						return inst, hook, err
					}

					return &bug123ReceiveInstance{Instance: inst, received: received}, hook, nil
				}

				defer func() { instance.Create = create }()
			}

			req := bug123Request(target, s.bug123Architecture(source), pool)
			if !row.container {
				req.Type = api.InstanceTypeVM
			}

			req.Source = api.InstanceSource{Type: "copy", Source: sourceName, InstanceOnly: row.instanceOnly, Refresh: row.refresh, Live: row.receive}
			r := httptest.NewRequest(http.MethodPost, "/1.0/instances", nil)
			resp := createFromCopy(ctx, st, r, api.ProjectDefaultName, nil, &req)

			var want []string
			if row.wantState {
				want = append(want, "GET "+parentPath+"/state")
			}

			if row.wantExport {
				want = append(want, "POST "+exportPath)
			}

			mu.Lock()
			got := calls
			mu.Unlock()
			require.Equal(want, got, resp.String())
			if row.stateError {
				require.Equal(http.StatusConflict, resp.Code())
				require.Contains(resp.String(), "state unavailable")
				require.Empty(requests)
				return
			}

			if !row.wantExport {
				require.Empty(requests)
				require.Equal(http.StatusAccepted, resp.Code(), resp.String())
				require.Equal("copy", req.Source.Type)

				created, restore := bug123CaptureCreate(target)
				defer restore()
				require.ErrorContains(s.bug123Wait(resp), "creation-reached")
				require.Len(created, 1)
				return
			}

			require.Len(requests, 1)
			export := <-requests
			require.True(export.Migration)
			require.False(export.Live)
			if row.refresh {
				require.True(req.Source.InstanceOnly)
			}

			if !row.receive {
				require.Equal(http.StatusConflict, resp.Code(), resp.String())
				require.Contains(resp.String(), "copy-source-request-captured")
				return
			}

			require.Equal("pull", req.Source.Mode)
			require.NoError(s.bug123Wait(resp))
			require.Len(received, 1)
			result := <-received
			require.False(result.args.Live)
			require.Equal(pool, result.pool)
		})
	}
}
