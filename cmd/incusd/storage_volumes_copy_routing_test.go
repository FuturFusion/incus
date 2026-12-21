package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	cowsqldb "github.com/cowsql/go-cowsql/cluster/db"
	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/suite"

	serverCluster "github.com/lxc/incus/v7/internal/server/cluster"
	"github.com/lxc/incus/v7/internal/server/db"
	dbCluster "github.com/lxc/incus/v7/internal/server/db/cluster"
	"github.com/lxc/incus/v7/internal/server/events"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/request"
	"github.com/lxc/incus/v7/internal/version"
	"github.com/lxc/incus/v7/shared/api"
)

type customVolumeCopyRoutingTestSuite struct {
	daemonTestSuite
}

func TestCustomVolumeCopyRouting(t *testing.T) {
	suite.Run(t, &customVolumeCopyRoutingTestSuite{})
}

// TestAttachmentRouting checks that a copy of a shared volume attached to an instance on another member is served by that member.
func (s *customVolumeCopyRoutingTestSuite) TestAttachmentRouting() {
	require := s.Require()
	require.True(s.d.os.MockMode)
	require.Nil(s.d.os.IncusOS)
	ctx := context.Background()

	// Loading the ceph driver only looks up these tools and asks rbd for its version.
	binDir := s.T().TempDir()
	for _, name := range []string{"ceph", "rbd"} {
		err := os.WriteFile(filepath.Join(binDir, name), []byte("#!/bin/sh\necho 'ceph version 19.2.0 (0) squid (stable)'\n"), 0o755)
		require.NoError(err)
	}

	s.T().Setenv("PATH", binDir)

	poolIDs := map[string]int64{}
	for _, name := range []string{"shared", "shared2"} {
		id, err := dbStoragePoolCreateAndUpdateCache(ctx, s.d.State(), name, "", "ceph", map[string]string{})
		require.NoError(err)
		poolIDs[name] = id
	}

	// A pool of a local driver keeps pulling from the member the client named.
	dirPoolID, err := dbStoragePoolCreateAndUpdateCache(ctx, s.d.State(), "dirpool", "", "dir", map[string]string{"source": s.T().TempDir()})
	require.NoError(err)

	type capturedRequest struct {
		member string
		path   string
		body   []byte
		err    error
	}

	const sentinel = "volume-copy-routing-captured"
	const memberName = "member2"
	const thirdName = "member3"
	requests := make(chan capturedRequest, 16)
	stop := make(chan struct{})
	reply := func(w http.ResponseWriter, code int, body api.ResponseRaw) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(code)
		_ = json.NewEncoder(w).Encode(body)
	}

	upgrader := websocket.Upgrader{HandshakeTimeout: 5 * time.Second}
	newMember := func(name string) *httptest.Server {
		mux := http.NewServeMux()
		mux.HandleFunc("GET /1.0", func(w http.ResponseWriter, _ *http.Request) {
			reply(w, http.StatusOK, api.ResponseRaw{
				Type:       api.SyncResponse,
				Status:     api.Success.String(),
				StatusCode: int(api.Success),
				Metadata:   api.Server{ServerUntrusted: api.ServerUntrusted{APIExtensions: version.APIExtensions}},
			})
		})

		mux.HandleFunc("GET /1.0/events", func(w http.ResponseWriter, r *http.Request) {
			conn, err := upgrader.Upgrade(w, r, nil)
			if err != nil {
				return
			}

			defer conn.Close()
			<-stop
		})

		capture := func(w http.ResponseWriter, r *http.Request) {
			body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 1<<20))
			requests <- capturedRequest{member: name, path: r.URL.Path, body: body, err: err}
			reply(w, http.StatusConflict, api.ResponseRaw{Type: api.ErrorResponse, Code: http.StatusConflict, Error: sentinel})
		}

		// The instances that use a refreshed volume are stopped.
		mux.HandleFunc("GET /1.0/instances/{name}", func(w http.ResponseWriter, r *http.Request) {
			reply(w, http.StatusOK, api.ResponseRaw{
				Type:       api.SyncResponse,
				Status:     api.Success.String(),
				StatusCode: int(api.Success),
				Metadata:   api.Instance{Name: r.PathValue("name"), Status: api.Stopped.String(), StatusCode: api.Stopped},
			})
		})

		mux.HandleFunc("POST /1.0/storage-pools/{pool}/volumes", capture)
		mux.HandleFunc("POST /1.0/storage-pools/{pool}/volumes/{type}/{name}", capture)
		mux.HandleFunc("POST /1.0/storage-pools/{pool}/volumes/{type}/{name}/snapshots/{snapshot}", capture)
		server := httptest.NewUnstartedServer(mux)
		server.TLS = &tls.Config{Certificates: []tls.Certificate{s.d.endpoints.NetworkCert().KeyPair()}}
		server.Config.ReadHeaderTimeout = 5 * time.Second
		server.StartTLS()
		return server
	}

	servers := map[string]*httptest.Server{memberName: newMember(memberName), thirdName: newMember(thirdName)}
	defer func() {
		close(stop)
		for _, server := range servers {
			server.Close()
		}
	}()

	var localName string
	memberIDs := map[string]int64{}
	err = s.d.State().DB.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
		var err error
		localName, err = tx.GetLocalNodeName(ctx)
		if err != nil {
			return err
		}

		for _, name := range []string{memberName, thirdName} {
			memberIDs[name], err = tx.CreateNode(name, servers[name].Listener.Addr().String())
			if err != nil {
				return err
			}
		}

		for _, name := range []string{"attached", "free", "existing", "local-attached", "existing-attached", "existing-local", "existing-third"} {
			_, err = tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, name, "", db.StoragePoolVolumeTypeCustom, poolIDs["shared"], nil, db.StoragePoolVolumeContentTypeFS, time.Now())
			if err != nil {
				return err
			}
		}

		// A volume of a member-local pool with the same name on this member and on member2.
		_, err = tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, "dup", "", db.StoragePoolVolumeTypeCustom, dirPoolID, nil, db.StoragePoolVolumeContentTypeFS, time.Now())
		if err != nil {
			return err
		}

		dupID, err := tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, "dup-other", "", db.StoragePoolVolumeTypeCustom, dirPoolID, nil, db.StoragePoolVolumeContentTypeFS, time.Now())
		if err != nil {
			return err
		}

		_, err = tx.Tx().ExecContext(ctx, "UPDATE storage_volumes SET name = 'dup', node_id = ? WHERE id = ?", memberIDs[memberName], dupID)
		if err != nil {
			return err
		}

		_, err = tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, "free", "", db.StoragePoolVolumeTypeCustom, poolIDs["shared2"], nil, db.StoragePoolVolumeContentTypeFS, time.Now())
		if err != nil {
			return err
		}

		for _, name := range []string{"attached/snap0", "free/snap0", "local-attached/snap0"} {
			_, err = tx.CreateStorageVolumeSnapshot(ctx, api.ProjectDefaultName, name, "", db.StoragePoolVolumeTypeCustom, poolIDs["shared"], nil, time.Now(), time.Time{})
			if err != nil {
				return err
			}
		}

		for _, attachment := range []struct {
			name   string
			node   string
			volume string
		}{
			{name: "remote-instance", node: memberName, volume: "attached"},
			{name: "local-instance", node: localName, volume: "local-attached"},
			{name: "remote-target-instance", node: memberName, volume: "existing-attached"},
			{name: "local-target-instance", node: localName, volume: "existing-local"},
			{name: "third-target-instance", node: thirdName, volume: "existing-third"},
		} {
			instID, err := dbCluster.CreateInstance(ctx, tx.Tx(), dbCluster.Instance{Project: api.ProjectDefaultName, Name: attachment.name, Node: attachment.node, Type: instancetype.Container, Architecture: 1, CreationDate: time.Now()})
			if err != nil {
				return err
			}

			devices, err := dbCluster.APIToDevices(map[string]map[string]string{"data": {"type": "disk", "pool": "shared", "source": attachment.volume, "path": "/mnt"}})
			if err != nil {
				return err
			}

			err = dbCluster.CreateInstanceDevices(ctx, tx.Tx(), instID, devices)
			if err != nil {
				return err
			}
		}

		return nil
	})
	require.NoError(err)

	previousClustered := s.d.serverClustered
	previousName := s.d.serverName
	s.d.serverClustered = true
	s.d.serverName = localName
	defer func() {
		s.d.serverClustered = previousClustered
		s.d.serverName = previousName
	}()

	st := s.d.State()
	inject := func(_ api.Event, _ events.EventSource) {}

	// Register both fake members, with the named one marked unavailable.
	setListeners := func(unavailable string) {
		members := map[int64]cowsqldb.HeartbeatMember{}
		for name, id := range memberIDs {
			members[id] = cowsqldb.HeartbeatMember{ID: id, Name: name, Address: servers[name].Listener.Addr().String(), Online: name != unavailable}
		}

		serverCluster.EventsUpdateListeners(st, members, inject)
	}

	waitForMembers := func() error {
		for _, server := range servers {
			waitCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
			err := serverCluster.EventListenerWait(waitCtx, server.Listener.Addr().String())
			cancel()
			if err != nil {
				return err
			}
		}

		return nil
	}

	defer func() {
		serverCluster.EventsUpdateListeners(st, map[int64]cowsqldb.HeartbeatMember{}, inject)
	}()

	setListeners("")
	require.NoError(waitForMembers())

	cases := []struct {
		name        string
		pool        string
		srcPool     string
		source      string
		sourceType  string
		location    string
		omitType    bool
		target      bool
		refresh     bool
		destination string // The existing volume a refresh writes into, "existing" when empty.
		mode        string
		fromMember  bool // The request comes from another member, which routed it already.
		withSnaps   bool // The request asks for the snapshots of the source too.
		unavailable string
		want        string
		wantLoc     string
	}{
		{name: "api-forward", want: "forward"},
		{name: "cli-forward", location: localName, want: "forward"},
		{name: "cli-refresh-forward", location: localName, refresh: true, want: "forward"},
		{name: "cli-pull-other-pool", pool: "shared2", location: localName, want: "pull"},
		{name: "cli-pull-local-target", location: localName, target: true, want: "pull"},
		{name: "api-pull-local-target", target: true, want: "pull"},
		{name: "not-attached-elsewhere", source: "free", location: localName, want: "local"},
		{name: "receiver-local-attachment", source: "local-attached", want: "local"},
		{name: "snapshot", source: "attached/snap0", location: localName, want: "forward"},
		{name: "snapshot-api", source: "attached/snap0", want: "forward"},
		{name: "snapshot-target", source: "attached/snap0", location: localName, target: true, want: "local"},
		{name: "snapshot-other-pool", pool: "shared2", source: "attached/snap0", location: localName, want: "local"},
		{name: "snapshot-api-target", source: "attached/snap0", target: true, want: "local"},
		{name: "snapshot-api-other-pool", pool: "shared2", source: "attached/snap0", want: "local"},
		{name: "snapshot-refresh", source: "attached/snap0", location: localName, refresh: true, want: "forward"},
		{name: "snapshot-api-unavailable", source: "attached/snap0", unavailable: memberName, want: "local"},
		{name: "snapshot-cli-unavailable", source: "attached/snap0", location: localName, unavailable: memberName, want: "local"},
		{name: "snapshot-free", source: "free/snap0", want: "local"},
		{name: "snapshot-receiver-local", source: "local-attached/snap0", want: "local"},
		{name: "cli-member-unavailable", location: localName, unavailable: memberName, want: "local"},
		{name: "api-member-unavailable", unavailable: memberName, want: "error"},

		// A shared volume copy that names another member is routed like one that names this member.
		{name: "explicit-attachment-member", location: memberName, want: "forward"},
		{name: "dt-third", location: thirdName, target: true, want: "pull"},
		{name: "dt-local-attachment", source: "local-attached", location: thirdName, target: true, want: "local"},
		{name: "dt-free", source: "free", location: thirdName, target: true, want: "local"},
		{name: "explicit-free", source: "free", location: memberName, want: "local"},
		{name: "explicit-attached-third", location: thirdName, want: "forward"},
		{name: "other-pool-third", pool: "shared2", location: thirdName, want: "pull"},
		{name: "explicit-refresh", location: thirdName, refresh: true, want: "forward"},
		{name: "explicit-free-refresh", source: "free", location: thirdName, refresh: true, want: "local"},
		{name: "implicit-copy", location: thirdName, omitType: true, want: "forward"},
		{name: "snapshot-third", source: "attached/snap0", location: thirdName, want: "forward"},
		{name: "snapshot-third-target", source: "attached/snap0", location: thirdName, target: true, want: "pull"},
		{name: "attachment-member-unavailable", location: thirdName, unavailable: memberName, want: "local"},
		{name: "named-member-unavailable", source: "free", location: thirdName, unavailable: thirdName, want: "local"},

		// A local pool volume, or a request that is not a copy, is still pulled from the member the client named.
		{name: "dir-source-explicit-other", srcPool: "dirpool", source: "dirvol", location: memberName, want: "pull", wantLoc: memberName},
		{name: "migration-explicit-other", sourceType: "migration", location: memberName, want: "pull", wantLoc: memberName},
		{name: "unknown-member", source: "free", location: "nosuchmember", want: "notfound"},

		// A refresh is served by the member where the volume it writes into is attached, as its backup is.
		{name: "refresh-attached-destination", source: "free", refresh: true, destination: "existing-attached", want: "forward"},
		{name: "cli-refresh-attached-destination", source: "free", location: localName, refresh: true, destination: "existing-attached", want: "forward"},
		{name: "refresh-local-destination", source: "free", refresh: true, destination: "existing-local", want: "local"},
		{name: "refresh-free-destination", source: "free", refresh: true, want: "local"},
		{name: "refresh-attached-destination-target", source: "free", refresh: true, destination: "existing-attached", target: true, want: "local"},
		{name: "migration-refresh-attached-destination", sourceType: "migration", mode: "push", refresh: true, destination: "existing-attached", want: "forward"},
		{name: "migration-refresh-attached-destination-own-location", sourceType: "migration", mode: "push", location: localName, refresh: true, destination: "existing-attached", want: "forward"},
		{name: "pull-refresh-attached-destination", sourceType: "migration", mode: "pull", refresh: true, destination: "existing-attached", want: "forward"},
		{name: "migration-refresh-local-destination", sourceType: "migration", mode: "push", refresh: true, destination: "existing-local", want: "local"},
		{name: "refresh-local-source-attached-destination", source: "local-attached", refresh: true, destination: "existing-attached", want: "local"},
		{name: "refresh-source-member-unavailable", location: localName, unavailable: memberName, refresh: true, destination: "existing-third", want: "local"},
		{name: "refresh-attached-destination-from-member", source: "free", refresh: true, destination: "existing-attached", fromMember: true, want: "local"},
		{name: "refresh-attached-destination-member-local-source", srcPool: "dirpool", source: "dirvol", refresh: true, destination: "existing-attached", want: "local"},
		{name: "migration-refresh-member-local-destination-on-two-members", pool: "dirpool", sourceType: "migration", mode: "push", refresh: true, destination: "dup", want: "local"},

		// A refresh from a snapshot, also from the volume's own, keeps the volume's snapshots on every route.
		{name: "refresh-from-own-snapshot", source: "free/snap0", destination: "free", refresh: true, withSnaps: true, want: "local"},
		{name: "refresh-from-snapshot-forward", source: "attached/snap0", refresh: true, withSnaps: true, want: "forward"},
		{name: "refresh-with-snapshots-forward", refresh: true, withSnaps: true, want: "forward"},
		{name: "migration-refresh-from-snapshot", source: "free/snap0", sourceType: "migration", mode: "push", refresh: true, destination: "existing-attached", withSnaps: true, want: "forward"},

		// A refresh from itself is refused on every route, but a volume of the same name in another pool or in another member's own pool is another volume.
		{name: "refresh-itself", source: "free", destination: "free", refresh: true, want: "itself"},
		{name: "refresh-itself-other-member", source: "free", destination: "free", location: thirdName, refresh: true, want: "itself"},
		{name: "refresh-itself-own-member", pool: "dirpool", srcPool: "dirpool", source: "dup", destination: "dup", location: localName, refresh: true, want: "itself"},
		{name: "refresh-itself-attached", source: "attached", destination: "attached", refresh: true, want: "itself"},
		{name: "refresh-namesake-other-pool", pool: "shared2", source: "free", destination: "free", refresh: true, want: "local"},
		{name: "refresh-namesake-other-member", pool: "dirpool", srcPool: "dirpool", source: "dup", destination: "dup", location: memberName, refresh: true, want: "pull", wantLoc: memberName},
	}

	for _, tc := range cases {
		s.Run(tc.name, func() {
			require := s.Require()
			require.Empty(requests)

			// Drop what a failed row left behind, so that each row is judged on its own.
			defer func() {
				for len(requests) > 0 {
					<-requests
				}
			}()

			if tc.unavailable != "" {
				defer func() {
					setListeners("")
					require.NoError(waitForMembers())
				}()

				setListeners(tc.unavailable)
			}

			pool := tc.pool
			if pool == "" {
				pool = "shared"
			}

			srcPool := tc.srcPool
			if srcPool == "" {
				srcPool = "shared"
			}

			source := tc.source
			if source == "" {
				source = "attached"
			}

			srcType := tc.sourceType
			if srcType == "" {
				srcType = "copy"
			}

			if tc.omitType {
				srcType = ""
			}

			payload := api.StorageVolumesPost{
				StorageVolumePut: api.StorageVolumePut{
					Config:      api.ConfigMap{"user.routing": "preserved"},
					Description: "Copy routing test",
				},
				Name:        "copy",
				Type:        "custom",
				ContentType: "filesystem",
				Source: api.StorageVolumeSource{
					Type:                srcType,
					Name:                source,
					Pool:                srcPool,
					Location:            tc.location,
					VolumeOnly:          !tc.withSnaps,
					Refresh:             tc.refresh,
					RefreshExcludeOlder: tc.refresh,
					Mode:                tc.mode,
				},
			}

			if tc.refresh {
				payload.Name = "existing"
				if tc.destination != "" {
					payload.Name = tc.destination
				}
			}

			body, err := json.Marshal(payload)
			require.NoError(err)
			req := httptest.NewRequest(http.MethodPost, fmt.Sprintf("/1.0/storage-pools/%s/volumes", pool), bytes.NewReader(body))
			req.Header.Set("Content-Type", "application/json")
			req.SetPathValue("poolName", pool)
			if tc.target {
				req.URL.RawQuery = "target=" + url.QueryEscape(localName)
			}

			requestCtx := context.WithValue(req.Context(), request.CtxUsername, "test")
			protocol := "unix"
			if tc.fromMember {
				protocol = "cluster"
			}

			requestCtx = context.WithValue(requestCtx, request.CtxProtocol, protocol)
			req = req.WithContext(requestCtx)

			// The ceph pool is only treated as shared when it is really loaded.
			previousMockMode := s.d.os.MockMode
			s.d.os.MockMode = false
			defer func() { s.d.os.MockMode = previousMockMode }()

			before := operations.Clone()
			resp := storagePoolVolumesPost(s.d, req)
			var newOps []string
			for id := range operations.Clone() {
				_, found := before[id]
				if !found {
					newOps = append(newOps, id)
				}
			}

			if tc.want == "local" {
				require.Equal(http.StatusAccepted, resp.Code())
				require.Len(newOps, 1)
				require.Empty(requests)
				return
			}

			// Never render a local operation, even when routing unexpectedly stays local.
			require.Empty(newOps)
			wantCode := http.StatusConflict
			switch tc.want {
			case "forward":
				wantCode = http.StatusOK
			case "error":
				wantCode = http.StatusInternalServerError
			case "notfound":
				wantCode = http.StatusNotFound
			case "itself":
				wantCode = http.StatusBadRequest
			}

			require.Equal(wantCode, resp.Code())
			recorder := httptest.NewRecorder()
			err = resp.Render(recorder)
			require.NoError(err)

			var result api.Response
			err = json.Unmarshal(recorder.Body.Bytes(), &result)
			require.NoError(err)
			switch tc.want {
			case "error":
				require.Equal(http.StatusInternalServerError, recorder.Code)
				require.Equal("Target cluster member is unavailable", result.Error)
				require.Empty(requests)
				return
			case "notfound":
				require.Equal(http.StatusNotFound, recorder.Code)
				require.Equal("Cluster member not found", result.Error)
				require.Empty(requests)
				return
			case "itself":
				require.Equal(fmt.Sprintf("Custom volume %q can't be refreshed from itself", payload.Name), result.Error)
				require.Empty(requests)
				return
			}

			require.Equal(http.StatusConflict, recorder.Code)
			require.Equal(sentinel, result.Error)
			require.Len(requests, 1)
			captured := <-requests
			require.NoError(captured.err)
			require.Equal(memberName, captured.member)

			switch tc.want {
			case "forward":
				require.Equal("/1.0/storage-pools/shared/volumes", captured.path)
				var forwarded api.StorageVolumesPost
				err = json.Unmarshal(captured.body, &forwarded)
				require.NoError(err)
				if srcType != "migration" {
					payload.Source.Type = "copy"
				}

				payload.Source.Location = ""
				payload.Source.VolumeOnly = !tc.withSnaps || strings.Contains(source, "/")
				require.Equal(payload, forwarded)
			case "pull":
				parent, snapshot, isSnapshot := api.GetParentAndSnapshotName(source)
				if isSnapshot {
					require.Equal(fmt.Sprintf("/1.0/storage-pools/%s/volumes/custom/%s/snapshots/%s", srcPool, parent, snapshot), captured.path)
					var pull api.StorageVolumeSnapshotPost
					err = json.Unmarshal(captured.body, &pull)
					require.NoError(err)
					require.Equal(api.StorageVolumeSnapshotPost{Name: snapshot, Migration: true}, pull)
					return
				}

				require.Equal(fmt.Sprintf("/1.0/storage-pools/%s/volumes/custom/%s", srcPool, source), captured.path)
				var pull api.StorageVolumePost
				err = json.Unmarshal(captured.body, &pull)
				require.NoError(err)
				require.Equal(api.StorageVolumePost{
					Name:       source,
					Pool:       srcPool,
					Migration:  true,
					VolumeOnly: true,
					Source:     api.StorageVolumeSource{Location: tc.wantLoc},
				}, pull)
			}
		})
	}
}
