package main

import (
	"cmp"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	cowsqldb "github.com/cowsql/go-cowsql/cluster/db"

	serverCluster "github.com/lxc/incus/v7/internal/server/cluster"
	"github.com/lxc/incus/v7/internal/server/db"
	dbCluster "github.com/lxc/incus/v7/internal/server/db/cluster"
	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/state"
	"github.com/lxc/incus/v7/shared/api"
)

// issue829Instance attaches dependent disks after creating the root in the mock daemon.
func (s *containerTestSuite) issue829Instance(st *state.State, name string, devices api.DevicesMap, container bool) instance.Instance {
	require := s.Require()
	ctx := context.Background()
	rootPool := devices["root"]["pool"]
	var inst instance.Instance
	if container {
		inst = s.bug123CreateInstance(name, rootPool, false)
	} else {
		args := db.InstanceArgs{Name: name, Type: instancetype.VM, Devices: deviceConfig.NewDevices(bug123Root(rootPool))}
		vm, op, _, err := instance.CreateInternal(st, args, nil, true, true, false)
		require.NoError(err)
		op.Done(nil)
		inst = vm
	}

	dbDevices, err := dbCluster.APIToDevices(devices)
	require.NoError(err)
	err = st.DB.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
		for _, dev := range deviceConfig.NewDevices(devices).Sorted() {
			// The container helper already created its root volume.
			if container && dev.Name == "root" {
				continue
			}

			poolID, err := tx.GetStoragePoolID(ctx, dev.Config["pool"])
			if err != nil {
				return err
			}

			volName := dev.Config["source"]
			volType := db.StoragePoolVolumeTypeCustom
			config := map[string]string{"dependent": "true"}
			contentType := db.StoragePoolVolumeContentTypeBlock
			if dev.Name == "root" {
				volName = name
				volType = db.StoragePoolVolumeTypeVM
				config = nil
			} else if container {
				contentType = db.StoragePoolVolumeContentTypeFS
			}

			_, err = tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, volName, "", volType, poolID, config, contentType, time.Now())
			if err != nil {
				return err
			}
		}

		return dbCluster.UpdateInstanceDevices(ctx, tx.Tx(), int64(inst.ID()), dbDevices)
	})
	require.NoError(err)

	inst, err = instance.LoadByProjectAndName(st, api.ProjectDefaultName, name)
	require.NoError(err)
	return inst
}

// TestIssue829DependentCopyMember checks which member reads the source's dependent disks.
func (s *containerTestSuite) TestIssue829DependentCopyMember() {
	for _, row := range []struct {
		name         string
		rootDriver   string
		dataPool     string
		dataDriver   string
		extraDriver  string
		container    bool
		snapshot     bool
		instanceOnly bool
		refresh      bool
		existing     bool
		addDisk      bool
		online       bool
		running      bool
		wantDirect   bool
	}{
		{name: "offline-shared", wantDirect: true},
		{name: "offline-two-shared-pools", extraDriver: "ceph", wantDirect: true},
		{name: "offline-instance-only", instanceOnly: true, wantDirect: true},
		{name: "offline-snapshot", snapshot: true, wantDirect: true},
		{name: "offline-container", container: true, wantDirect: true},
		{name: "offline-shared-named-lvmcluster", dataPool: "lvmcluster", wantDirect: true},
		{name: "offline-refresh-missing-target", refresh: true, wantDirect: true},
		{name: "offline-existing-refresh", refresh: true, existing: true, wantDirect: true},
		{name: "offline-shared-and-local", extraDriver: "dir"},
		{name: "offline-local-named-ceph", dataPool: "ceph", dataDriver: "dir"},
		{name: "online-stopped", online: true},
		{name: "online-running", online: true, running: true},
		{name: "online-running-snapshot", online: true, running: true, snapshot: true},
		{name: "online-snapshot-ceph-root", online: true, snapshot: true, rootDriver: "ceph"},
		{name: "online-refresh-add-disk", online: true, refresh: true, existing: true, addDisk: true},
	} {
		s.Run(row.name, func() {
			require := s.Require()
			ctx := context.Background()
			st := issue136State(&s.daemonTestSuite)
			parent := "issue829-" + row.name
			target := parent + "-target"
			rootPool := parent + "-root"
			dataPool := cmp.Or(row.dataPool, parent+"-data-pool")

			// Default to lvmcluster unless the row needs another driver.
			createPool := func(name string, driver string) {
				_, err := dbStoragePoolCreateAndUpdateCache(ctx, st, name, "", cmp.Or(driver, "lvmcluster"), map[string]string{})
				require.NoError(err)
			}

			createPool(rootPool, row.rootDriver)
			createPool(dataPool, row.dataDriver)
			disks := map[string]string{"data": dataPool}
			if row.extraDriver != "" {
				// Equal disk paths sort by name, so the local disk is checked last.
				disks["extra"] = parent + "-extra-pool"
				createPool(disks["extra"], row.extraDriver)
			}

			// Source and target share device names but need distinct volumes.
			devices := func(name string) api.DevicesMap {
				devs := bug123Root(rootPool)
				for key, pool := range disks {
					devs[key] = map[string]string{"type": "disk", "pool": pool, "source": name + "-" + key, "dependent": "true"}
					if row.container {
						devs[key]["path"] = "/" + key
					}
				}

				return devs
			}

			source := s.issue829Instance(st, parent, devices(parent), row.container)
			require.True(source.HasDependentDisk())
			sourceName := parent
			parentPath := "/1.0/instances/" + parent
			exportPath := parentPath
			if row.snapshot {
				require.NoError(source.Snapshot("snap0", time.Time{}, false))
				sourceName += "/snap0"
				exportPath += "/snapshots/snap0"
			}

			if row.existing {
				targetDevices := devices(target)
				if row.addDisk {
					delete(targetDevices, "data")
				}

				dst := s.issue829Instance(st, target, targetDevices, false)
				require.Equal(!row.addDisk, dst.HasDependentDisk())
			}

			// Record snapshot paths before the fake member rewrites them for the export handler.
			server, requests, cleanup := s.bug123Member(st, true)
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

				if !row.running && r.Method == http.MethodGet && r.URL.Path == parentPath+"/state" {
					w.Header().Set("Content-Type", "application/json")
					_ = json.NewEncoder(w).Encode(api.ResponseRaw{
						Type:       api.SyncResponse,
						Status:     api.Success.String(),
						StatusCode: int(api.Success),
						Metadata:   api.InstanceState{Status: api.Stopped.String(), StatusCode: api.Stopped},
					})

					return
				}

				next.ServeHTTP(w, r)
			})

			member := parent + "-member"
			nodeID := s.bug123RegisterMember(st, server, member)
			s.bug123AttachSource(st, source, nodeID)
			st.ServerClustered = true
			if !row.online {
				address := server.Listener.Addr().String()
				err := st.DB.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
					return tx.SetNodeHeartbeat(address, time.Now().Add(-time.Hour))
				})
				require.NoError(err)

				// Mark the listener unavailable too so a redirect fails immediately.
				setOnline := func(online bool) {
					serverCluster.EventsUpdateListeners(st, map[int64]cowsqldb.HeartbeatMember{
						nodeID: {ID: nodeID, Name: member, Address: address, Online: online},
					}, bug123Inject)
				}

				setOnline(false)
				defer func() {
					setOnline(true)
					waitCtx, cancel := context.WithTimeout(ctx, bug123Timeout)
					defer cancel()
					require.NoError(serverCluster.EventListenerWait(waitCtx, address))
				}()
			}

			req := bug123Request(target, s.bug123Architecture(source), rootPool)
			if !row.container {
				req.Type = api.InstanceTypeVM
			}

			req.Devices = devices(target)
			req.Source = api.InstanceSource{Type: "copy", Source: sourceName, InstanceOnly: row.instanceOnly, Refresh: row.refresh}
			r := httptest.NewRequest(http.MethodPost, "/1.0/instances", nil)
			resp := createFromCopy(ctx, st, r, api.ProjectDefaultName, nil, &req)

			mu.Lock()
			got := calls
			mu.Unlock()
			if row.online {
				require.Equal([]string{"POST " + exportPath}, got, resp.String())
				require.Equal(http.StatusConflict, resp.Code(), resp.String())
				require.Contains(resp.String(), "copy-source-request-captured")
				require.Len(requests, 1)
				export := <-requests
				require.True(export.Migration)
				require.False(export.Live)
				return
			}

			require.Empty(got)
			require.Empty(requests)
			if !row.wantDirect {
				require.Equal(http.StatusInternalServerError, resp.Code(), resp.String())
				require.Contains(resp.String(), "Target cluster member is unavailable")
				return
			}

			require.Equal(http.StatusAccepted, resp.Code(), resp.String())
			require.Equal("copy", req.Source.Type)
			if row.existing {
				attempts := 0
				restore := bug123WrapLoad(target, func(i instance.Instance) instance.Instance {
					return &bug123LockInstance{Instance: i, attempts: &attempts}
				})
				defer restore()
				require.ErrorContains(s.bug123Wait(resp), "refresh-target-reached")
				require.Equal(1, attempts)
				return
			}

			created, restore := bug123CaptureCreate(target)
			defer restore()
			require.ErrorContains(s.bug123Wait(resp), "creation-reached")
			require.Len(created, 1)
		})
	}
}
