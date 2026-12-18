package main

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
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
	"github.com/lxc/incus/v7/internal/server/request"
	"github.com/lxc/incus/v7/internal/server/response"
	"github.com/lxc/incus/v7/internal/version"
	"github.com/lxc/incus/v7/shared/api"
)

type issue514Suite struct {
	daemonTestSuite
}

// TestIssue514VolumeConnectTarget checks which member the SFTP and NBD volume routes connect to.
func TestIssue514VolumeConnectTarget(t *testing.T) {
	suite.Run(t, &issue514Suite{})
}

// issue514Sentinel is the error the online member answers volume connections with.
const issue514Sentinel = "issue514 member3 reached"

// issue514Member is an online cluster member that records the volume connections it receives.
type issue514Member struct {
	server *httptest.Server
	stop   chan struct{}

	mu   sync.Mutex
	seen []string
}

// member starts a TLS server whose certificate is the daemon's network certificate.
func (s *issue514Suite) member() *issue514Member {
	m := &issue514Member{stop: make(chan struct{})}
	mux := http.NewServeMux()

	// The cluster event listener reads the server first and then holds an events websocket.
	mux.HandleFunc("GET /1.0", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(api.ResponseRaw{Type: api.SyncResponse, Status: api.Success.String(), StatusCode: int(api.Success), Metadata: api.Server{ServerUntrusted: api.ServerUntrusted{APIExtensions: version.APIExtensions}}})
	})

	upgrader := websocket.Upgrader{HandshakeTimeout: 5 * time.Second}
	mux.HandleFunc("GET /1.0/events", func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}

		defer func() { _ = conn.Close() }()

		<-m.stop
	})

	mux.HandleFunc("GET /1.0/storage-pools/{pool}/volumes/{type}/{name}/{proto}", func(w http.ResponseWriter, r *http.Request) {
		m.mu.Lock()
		m.seen = append(m.seen, r.URL.Path+"?"+r.URL.RawQuery+" upgrade="+r.Header.Get("Upgrade"))
		m.mu.Unlock()

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusConflict)
		_ = json.NewEncoder(w).Encode(api.ResponseRaw{Type: api.ErrorResponse, Code: http.StatusConflict, Error: issue514Sentinel})
	})

	m.server = httptest.NewUnstartedServer(mux)
	m.server.TLS = &tls.Config{Certificates: []tls.Certificate{s.d.endpoints.NetworkCert().KeyPair()}, ClientAuth: tls.RequestClientCert}
	m.server.Config.ReadHeaderTimeout = 5 * time.Second
	m.server.StartTLS()

	return m
}

// close ends the event streams and stops the server.
func (m *issue514Member) close() {
	close(m.stop)
	m.server.Close()
}

// recorded returns and clears the volume connections received so far.
func (m *issue514Member) recorded() []string {
	m.mu.Lock()
	defer m.mu.Unlock()

	seen := m.seen
	m.seen = nil

	return seen
}

// TestRouting checks targeted and untargeted requests for member-local, shared, instance and standalone volumes.
func (s *issue514Suite) TestRouting() {
	previousClustered := s.d.serverClustered
	previousName := s.d.serverName
	defer func() {
		s.d.serverClustered = previousClustered
		s.d.serverName = previousName
	}()

	m3 := s.member()
	defer m3.close()

	ctx := context.Background()
	st := s.d.State()
	dirID, err := dbStoragePoolCreateAndUpdateCache(ctx, st, "dirpool", "", "dir", map[string]string{"source": s.T().TempDir()})
	s.Req.NoError(err)

	cephID, err := dbStoragePoolCreateAndUpdateCache(ctx, st, "cephpool", "", "ceph", map[string]string{})
	s.Req.NoError(err)

	const offlineAddress = "192.0.2.214:8443"
	onlineAddress := m3.server.Listener.Addr().String()
	var localName string
	var member2, member3 db.NodeInfo
	err = st.DB.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
		var err error
		localName, err = tx.GetLocalNodeName(ctx)
		if err != nil {
			return err
		}

		_, err = tx.CreateNode("member2", offlineAddress)
		if err != nil {
			return err
		}

		err = tx.SetNodeHeartbeat(offlineAddress, time.Now().Add(-time.Hour))
		if err != nil {
			return err
		}

		member2, err = tx.GetNodeByName(ctx, "member2")
		if err != nil {
			return err
		}

		_, err = tx.CreateNode("member3", onlineAddress)
		if err != nil {
			return err
		}

		member3, err = tx.GetNodeByName(ctx, "member3")
		if err != nil {
			return err
		}

		// A project with its own storage volumes.
		projectID, err := dbCluster.CreateProject(ctx, tx.Tx(), dbCluster.Project{Name: "p514"})
		if err != nil {
			return err
		}

		err = dbCluster.CreateProjectConfig(ctx, tx.Tx(), projectID, map[string]string{"features.storage.volumes": "true"})
		if err != nil {
			return err
		}

		// Volumes of other members are created locally and moved before the local one of the same name exists.
		for _, vol := range []struct {
			project string
			poolID  int64
			name    string
			volType int
			content int
			nodeID  int64
		}{
			{api.ProjectDefaultName, dirID, "vol1", db.StoragePoolVolumeTypeCustom, db.StoragePoolVolumeContentTypeFS, member2.ID},
			{api.ProjectDefaultName, dirID, "vol1", db.StoragePoolVolumeTypeCustom, db.StoragePoolVolumeContentTypeFS, member3.ID},
			{api.ProjectDefaultName, dirID, "vol1", db.StoragePoolVolumeTypeCustom, db.StoragePoolVolumeContentTypeFS, 0},
			{api.ProjectDefaultName, dirID, "blk1", db.StoragePoolVolumeTypeCustom, db.StoragePoolVolumeContentTypeBlock, member2.ID},
			{api.ProjectDefaultName, dirID, "blk1", db.StoragePoolVolumeTypeCustom, db.StoragePoolVolumeContentTypeBlock, member3.ID},
			{api.ProjectDefaultName, dirID, "blk1", db.StoragePoolVolumeTypeCustom, db.StoragePoolVolumeContentTypeBlock, 0},
			{api.ProjectDefaultName, dirID, "vol2", db.StoragePoolVolumeTypeCustom, db.StoragePoolVolumeContentTypeFS, member2.ID},
			{api.ProjectDefaultName, dirID, "blk2", db.StoragePoolVolumeTypeCustom, db.StoragePoolVolumeContentTypeBlock, member2.ID},
			{api.ProjectDefaultName, dirID, "vol3", db.StoragePoolVolumeTypeCustom, db.StoragePoolVolumeContentTypeFS, 0},
			{api.ProjectDefaultName, dirID, "blk3", db.StoragePoolVolumeTypeCustom, db.StoragePoolVolumeContentTypeBlock, 0},
			{api.ProjectDefaultName, dirID, "vm1", db.StoragePoolVolumeTypeVM, db.StoragePoolVolumeContentTypeBlock, member2.ID},
			{api.ProjectDefaultName, cephID, "shared1", db.StoragePoolVolumeTypeCustom, db.StoragePoolVolumeContentTypeFS, 0},
			{api.ProjectDefaultName, cephID, "shared2", db.StoragePoolVolumeTypeCustom, db.StoragePoolVolumeContentTypeFS, 0},
			{"p514", dirID, "vol4", db.StoragePoolVolumeTypeCustom, db.StoragePoolVolumeContentTypeFS, member3.ID},
			{"p514", dirID, "vol4", db.StoragePoolVolumeTypeCustom, db.StoragePoolVolumeContentTypeFS, 0},
			{"p514", dirID, "blk4", db.StoragePoolVolumeTypeCustom, db.StoragePoolVolumeContentTypeBlock, member3.ID},
			{"p514", dirID, "blk4", db.StoragePoolVolumeTypeCustom, db.StoragePoolVolumeContentTypeBlock, 0},
		} {
			id, err := tx.CreateStoragePoolVolume(ctx, vol.project, vol.name, "", vol.volType, vol.poolID, nil, vol.content, time.Now())
			if err != nil {
				return err
			}

			if vol.nodeID != 0 {
				_, err = tx.Tx().ExecContext(ctx, "UPDATE storage_volumes SET node_id=? WHERE id=?", vol.nodeID, id)
				if err != nil {
					return err
				}
			}
		}

		// An instance on member2 uses the shared volume shared2.
		instanceID, err := dbCluster.CreateInstance(ctx, tx.Tx(), dbCluster.Instance{Project: api.ProjectDefaultName, Name: "c514", Node: "member2", Type: instancetype.Container, Architecture: 1, CreationDate: time.Now()})
		if err != nil {
			return err
		}

		devices, err := dbCluster.APIToDevices(map[string]map[string]string{"data": {"type": "disk", "pool": "cephpool", "source": "shared2", "path": "/mnt"}})
		if err != nil {
			return err
		}

		return dbCluster.UpdateInstanceDevices(ctx, tx.Tx(), instanceID, devices)
	})
	s.Req.NoError(err)
	s.Req.Equal("none", localName)
	s.Req.True(member2.IsOffline(st.GlobalConfig.OfflineThreshold()))
	s.Req.False(member3.IsOffline(st.GlobalConfig.OfflineThreshold()))

	s.d.serverClustered = true
	s.d.serverName = localName
	st = s.d.State()
	inject := func(_ api.Event, _ events.EventSource) {}
	serverCluster.EventsUpdateListeners(st, map[int64]cowsqldb.HeartbeatMember{
		member2.ID: {ID: member2.ID, Name: member2.Name, Address: offlineAddress, Online: false},
		member3.ID: {ID: member3.ID, Name: member3.Name, Address: onlineAddress, Online: true},
	}, inject)
	defer serverCluster.EventsUpdateListeners(st, map[int64]cowsqldb.HeartbeatMember{}, inject)

	waitCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	s.Req.NoError(serverCluster.EventListenerWait(waitCtx, onlineAddress))

	// call sends a volume connection request to the route's handler.
	call := func(proto string, projectName string, pool string, volType string, name string, target string) response.Response {
		r := httptest.NewRequest(http.MethodGet, "/1.0/storage-pools/"+pool+"/volumes/"+volType+"/"+name+"/"+proto, nil)
		query := r.URL.Query()
		query.Set("project", projectName)
		if target != "" {
			query.Set("target", target)
		}

		r.URL.RawQuery = query.Encode()
		r.Header.Set("Upgrade", proto)
		r.SetPathValue("poolName", pool)
		r.SetPathValue("type", volType)
		r.SetPathValue("volumeName", name)
		reqCtx := context.WithValue(r.Context(), request.CtxUsername, "alice")
		reqCtx = context.WithValue(reqCtx, request.CtxProtocol, api.AuthenticationMethodOIDC)
		r = r.WithContext(reqCtx)
		if proto == "sftp" {
			return storagePoolVolumeTypeSFTPHandler(s.d, r)
		}

		return storagePoolVolumeTypeNBDHandler(s.d, r)
	}

	// describe renders an error response; the mock NBD backend's upgrade response has no connection to render.
	describe := func(resp response.Response) string {
		if resp.String() == "nbd handler" {
			return "nbd handler"
		}

		rec := httptest.NewRecorder()
		err := resp.Render(rec)
		if err != nil {
			return "render: " + err.Error()
		}

		body := struct {
			Error string `json:"error"`
		}{}

		err = json.Unmarshal(rec.Body.Bytes(), &body)
		if err != nil {
			return "decode: " + err.Error()
		}

		return fmt.Sprintf("%d %s", rec.Code, body.Error)
	}

	// expected returns a row's answer for a protocol and volume.
	expected := func(want string, proto string, name string) string {
		switch want {
		case "member3":
			return "409 " + issue514Sentinel
		case "offline":
			return `503 Cluster member "member2" is offline`
		case "unknown":
			return "404 Cluster member not found"
		case "duplicate":
			return `500 More than one cluster member has a volume named "` + name + `". Please target a specific member`
		case "unavailable":
			return "500 Target cluster member is unavailable"
		case "local":
			if proto == "nbd" {
				return "nbd handler"
			}

			return "500 Pool is not a backend"
		}

		return "unknown expectation " + want
	}

	for _, tc := range []struct {
		name      string
		project   string
		pool      string
		volType   string
		volumes   [2]string // The SFTP (filesystem) and NBD (block) volume; empty skips the protocol.
		target    string
		clustered bool
		want      string
	}{
		{"duplicate-online-target", api.ProjectDefaultName, "dirpool", "custom", [2]string{"vol1", "blk1"}, "member3", true, "member3"},
		{"project-online-target", "p514", "dirpool", "custom", [2]string{"vol4", "blk4"}, "member3", true, "member3"},
		{"duplicate-offline-target", api.ProjectDefaultName, "dirpool", "custom", [2]string{"vol1", "blk1"}, "member2", true, "offline"},
		{"duplicate-local-target", api.ProjectDefaultName, "dirpool", "custom", [2]string{"vol1", "blk1"}, "none", true, "local"},
		{"remote-holder-target", api.ProjectDefaultName, "dirpool", "custom", [2]string{"vol2", "blk2"}, "member2", true, "offline"},
		{"remote-holder-local-target", api.ProjectDefaultName, "dirpool", "custom", [2]string{"vol2", "blk2"}, "none", true, "local"},
		{"remote-holder-online-target", api.ProjectDefaultName, "dirpool", "custom", [2]string{"vol2", "blk2"}, "member3", true, "member3"},
		{"duplicate-unknown-target", api.ProjectDefaultName, "dirpool", "custom", [2]string{"vol1", "blk1"}, "nosuch", true, "unknown"},
		{"duplicate-untargeted", api.ProjectDefaultName, "dirpool", "custom", [2]string{"vol1", "blk1"}, "", true, "duplicate"},
		{"remote-holder-untargeted", api.ProjectDefaultName, "dirpool", "custom", [2]string{"vol2", "blk2"}, "", true, "unavailable"},
		{"shared-target", api.ProjectDefaultName, "cephpool", "custom", [2]string{"shared1", "shared1"}, "member2", true, "local"},
		{"attached-shared-target", api.ProjectDefaultName, "cephpool", "custom", [2]string{"shared2", "shared2"}, "member3", true, "unavailable"},
		{"attached-shared-local-target", api.ProjectDefaultName, "cephpool", "custom", [2]string{"shared2", "shared2"}, "none", true, "unavailable"},
		{"standalone-target", api.ProjectDefaultName, "dirpool", "custom", [2]string{"vol3", "blk3"}, "nosuch", false, "local"},
		{"instance-local-target", api.ProjectDefaultName, "dirpool", "virtual-machine", [2]string{"", "vm1"}, "none", true, "unavailable"},
	} {
		for i, proto := range []string{"sftp", "nbd"} {
			name := tc.volumes[i]
			if name == "" {
				continue
			}

			s.Run(tc.name+"-"+proto, func() {
				s.d.serverClustered = tc.clustered
				defer func() { s.d.serverClustered = true }()

				s.Require().Equal(expected(tc.want, proto, name), describe(call(proto, tc.project, tc.pool, tc.volType, name, tc.target)))

				// Only the requests targeting the online member reach it, with the project and the target.
				var forwarded []string
				if tc.want == "member3" {
					forwarded = []string{"/1.0/storage-pools/" + tc.pool + "/volumes/" + tc.volType + "/" + name + "/" + proto + "?project=" + tc.project + "&target=member3 upgrade=" + proto}
				}

				s.Require().Equal(forwarded, m3.recorded())
			})
		}
	}
}
