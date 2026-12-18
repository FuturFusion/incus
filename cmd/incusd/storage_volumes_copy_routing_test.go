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

	type capturedRequest struct {
		path string
		body []byte
		err  error
	}

	const sentinel = "volume-copy-routing-captured"
	requests := make(chan capturedRequest, 16)
	stop := make(chan struct{})
	mux := http.NewServeMux()
	reply := func(w http.ResponseWriter, code int, body api.ResponseRaw) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(code)
		_ = json.NewEncoder(w).Encode(body)
	}

	mux.HandleFunc("GET /1.0", func(w http.ResponseWriter, _ *http.Request) {
		reply(w, http.StatusOK, api.ResponseRaw{
			Type:       api.SyncResponse,
			Status:     api.Success.String(),
			StatusCode: int(api.Success),
			Metadata:   api.Server{ServerUntrusted: api.ServerUntrusted{APIExtensions: version.APIExtensions}},
		})
	})

	upgrader := websocket.Upgrader{HandshakeTimeout: 5 * time.Second}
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
		requests <- capturedRequest{path: r.URL.Path, body: body, err: err}
		reply(w, http.StatusConflict, api.ResponseRaw{Type: api.ErrorResponse, Code: http.StatusConflict, Error: sentinel})
	}

	mux.HandleFunc("POST /1.0/storage-pools/{pool}/volumes", capture)
	mux.HandleFunc("POST /1.0/storage-pools/{pool}/volumes/{type}/{name}", capture)
	server := httptest.NewUnstartedServer(mux)
	server.TLS = &tls.Config{Certificates: []tls.Certificate{s.d.endpoints.NetworkCert().KeyPair()}}
	server.Config.ReadHeaderTimeout = 5 * time.Second
	server.StartTLS()
	defer func() {
		close(stop)
		server.Close()
	}()

	const memberName = "member2"
	address := server.Listener.Addr().String()
	var localName string
	var memberID int64
	err := s.d.State().DB.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
		var err error
		localName, err = tx.GetLocalNodeName(ctx)
		if err != nil {
			return err
		}

		memberID, err = tx.CreateNode(memberName, address)
		if err != nil {
			return err
		}

		for _, name := range []string{"attached", "free", "existing", "local-attached"} {
			_, err = tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, name, "", db.StoragePoolVolumeTypeCustom, poolIDs["shared"], nil, db.StoragePoolVolumeContentTypeFS, time.Now())
			if err != nil {
				return err
			}
		}

		_, err = tx.CreateStorageVolumeSnapshot(ctx, api.ProjectDefaultName, "attached/snap0", "", db.StoragePoolVolumeTypeCustom, poolIDs["shared"], nil, time.Now(), time.Time{})
		if err != nil {
			return err
		}

		for _, attachment := range []struct {
			name   string
			node   string
			volume string
		}{
			{name: "remote-instance", node: memberName, volume: "attached"},
			{name: "local-instance", node: localName, volume: "local-attached"},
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
	setOnline := func(online bool) {
		serverCluster.EventsUpdateListeners(st, map[int64]cowsqldb.HeartbeatMember{
			memberID: {
				ID:      memberID,
				Name:    memberName,
				Address: address,
				Online:  online,
			},
		}, inject)
	}

	waitForMember := func() error {
		waitCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		return serverCluster.EventListenerWait(waitCtx, address)
	}

	defer func() {
		serverCluster.EventsUpdateListeners(st, map[int64]cowsqldb.HeartbeatMember{}, inject)
	}()

	setOnline(true)
	require.NoError(waitForMember())

	cases := []struct {
		name        string
		pool        string
		source      string
		location    string
		target      bool
		refresh     bool
		unavailable bool
		want        string
		wantLoc     string
	}{
		{name: "api-forward", want: "forward"},
		{name: "cli-forward", location: localName, want: "forward"},
		{name: "cli-refresh-forward", location: localName, refresh: true, want: "forward"},
		{name: "cli-pull-other-pool", pool: "shared2", location: localName, want: "pull"},
		{name: "cli-pull-local-target", location: localName, target: true, want: "pull"},
		{name: "api-pull-local-target", target: true, want: "pull"},
		{name: "explicit-other-member", location: memberName, want: "pull", wantLoc: memberName},
		{name: "not-attached-elsewhere", source: "free", location: localName, want: "local"},
		{name: "receiver-local-attachment", source: "local-attached", want: "local"},
		{name: "snapshot", source: "attached/snap0", location: localName, want: "local"},
		{name: "cli-member-unavailable", location: localName, unavailable: true, want: "local"},
		{name: "api-member-unavailable", unavailable: true, want: "error"},
	}

	for _, tc := range cases {
		s.Run(tc.name, func() {
			require := s.Require()
			require.Empty(requests)

			if tc.unavailable {
				defer func() {
					setOnline(true)
					require.NoError(waitForMember())
				}()

				setOnline(false)
			}

			pool := tc.pool
			if pool == "" {
				pool = "shared"
			}

			source := tc.source
			if source == "" {
				source = "attached"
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
					Type:                "copy",
					Name:                source,
					Pool:                "shared",
					Location:            tc.location,
					VolumeOnly:          true,
					Refresh:             tc.refresh,
					RefreshExcludeOlder: tc.refresh,
				},
			}

			if tc.refresh {
				payload.Name = "existing"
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
			requestCtx = context.WithValue(requestCtx, request.CtxProtocol, "unix")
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
			}

			require.Equal(wantCode, resp.Code())
			recorder := httptest.NewRecorder()
			err = resp.Render(recorder)
			require.NoError(err)

			var result api.Response
			err = json.Unmarshal(recorder.Body.Bytes(), &result)
			require.NoError(err)
			if tc.want == "error" {
				require.Equal(http.StatusInternalServerError, recorder.Code)
				require.Equal("Target cluster member is unavailable", result.Error)
				require.Empty(requests)
				return
			}

			require.Equal(http.StatusConflict, recorder.Code)
			require.Equal(sentinel, result.Error)
			require.Len(requests, 1)
			captured := <-requests
			require.NoError(captured.err)

			switch tc.want {
			case "forward":
				require.Equal("/1.0/storage-pools/shared/volumes", captured.path)
				var forwarded api.StorageVolumesPost
				err = json.Unmarshal(captured.body, &forwarded)
				require.NoError(err)
				payload.Source.Location = ""
				require.Equal(payload, forwarded)
			case "pull":
				require.Equal("/1.0/storage-pools/shared/volumes/custom/attached", captured.path)
				var pull api.StorageVolumePost
				err = json.Unmarshal(captured.body, &pull)
				require.NoError(err)
				require.Equal(api.StorageVolumePost{
					Name:       source,
					Pool:       "shared",
					Migration:  true,
					VolumeOnly: true,
					Source:     api.StorageVolumeSource{Location: tc.wantLoc},
				}, pull)
			}
		})
	}
}
