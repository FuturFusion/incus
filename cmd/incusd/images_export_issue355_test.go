package main

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"testing"
	"time"

	cowsqldb "github.com/cowsql/go-cowsql/cluster/db"
	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/suite"

	incus "github.com/lxc/incus/v7/client"
	serverCluster "github.com/lxc/incus/v7/internal/server/cluster"
	"github.com/lxc/incus/v7/internal/server/db"
	dbCluster "github.com/lxc/incus/v7/internal/server/db/cluster"
	"github.com/lxc/incus/v7/internal/server/db/operationtype"
	"github.com/lxc/incus/v7/internal/server/events"
	internalUtil "github.com/lxc/incus/v7/internal/util"
	"github.com/lxc/incus/v7/internal/version"
	"github.com/lxc/incus/v7/shared/api"
)

type issue355ExportSuite struct {
	daemonTestSuite
}

// TestImageExportForwardIssue355 checks that an image push is served by a member that holds the image.
func TestImageExportForwardIssue355(t *testing.T) {
	suite.Run(t, &issue355ExportSuite{})
}

type issue355Request struct {
	path  string
	query url.Values
	body  api.ImageExportPost
	err   error
}

const issue355OperationID = "00000000-0000-0000-0000-000000000355"

// A fake cluster member holds the image and records export requests.
func (s *issue355ExportSuite) member(heartbeat time.Time, online bool) (int64, chan issue355Request, func()) {
	reply := func(w http.ResponseWriter, code int, resp api.ResponseRaw) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(code)
		_ = json.NewEncoder(w).Encode(resp)
	}

	requests := make(chan issue355Request, 4)
	stop := make(chan struct{})
	mux := http.NewServeMux()
	mux.HandleFunc("GET /1.0", func(w http.ResponseWriter, _ *http.Request) {
		reply(w, http.StatusOK, api.ResponseRaw{Type: api.SyncResponse, Status: api.Success.String(), StatusCode: int(api.Success), Metadata: api.Server{ServerUntrusted: api.ServerUntrusted{APIExtensions: version.APIExtensions}}})
	})

	upgrader := websocket.Upgrader{HandshakeTimeout: 5 * time.Second}
	mux.HandleFunc("GET /1.0/events", func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}

		defer func() {
			_ = conn.Close()
		}()

		select {
		case <-stop:
		case <-r.Context().Done():
		case <-time.After(30 * time.Second):
		}
	})

	mux.HandleFunc("POST /1.0/images/{fingerprint}/export", func(w http.ResponseWriter, r *http.Request) {
		got := issue355Request{path: r.URL.Path, query: r.URL.Query()}
		got.err = json.NewDecoder(r.Body).Decode(&got.body)
		requests <- got
		reply(w, http.StatusAccepted, api.ResponseRaw{Type: api.AsyncResponse, Status: api.OperationCreated.String(), StatusCode: int(api.OperationCreated), Operation: "/1.0/operations/" + issue355OperationID, Metadata: api.Operation{ID: issue355OperationID, Status: api.Running.String(), StatusCode: api.Running}})
	})

	mux.HandleFunc("GET /1.0/operations/{id}/wait", func(w http.ResponseWriter, r *http.Request) {
		reply(w, http.StatusOK, api.ResponseRaw{Type: api.SyncResponse, Status: api.Success.String(), StatusCode: int(api.Success), Metadata: api.Operation{ID: r.PathValue("id"), Status: api.Success.String(), StatusCode: api.Success}})
	})

	server := httptest.NewUnstartedServer(mux)
	server.TLS = &tls.Config{Certificates: []tls.Certificate{s.d.endpoints.NetworkCert().KeyPair()}}
	server.Config.ReadHeaderTimeout = 5 * time.Second
	server.Config.ReadTimeout = 10 * time.Second
	server.Config.WriteTimeout = 10 * time.Second
	server.StartTLS()
	inject := func(_ api.Event, _ events.EventSource) {}
	cleanup := func() {
		if online {
			serverCluster.EventsUpdateListeners(s.d.State(), map[int64]cowsqldb.HeartbeatMember{}, inject)
		}

		close(stop)
		server.Close()
	}

	ready := false
	defer func() {
		if !ready {
			cleanup()
		}
	}()

	address := server.Listener.Addr().String()
	var id int64
	err := s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		var err error
		id, err = tx.CreateNode("member2", address)
		if err != nil {
			return err
		}

		return tx.SetNodeHeartbeat(address, heartbeat)
	})
	s.Require().NoError(err)

	if online {
		serverCluster.EventsUpdateListeners(s.d.State(), map[int64]cowsqldb.HeartbeatMember{id: {ID: id, Name: "member2", Address: address, Online: true}}, inject)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		s.Require().NoError(serverCluster.EventListenerWait(ctx, address))
	}

	ready = true
	return id, requests, cleanup
}

// Create a private image record in project p1 held only by the given member.
func (s *issue355ExportSuite) image(member int64) string {
	fingerprint := fmt.Sprintf("%x", sha256.Sum256([]byte("issue 355 image")))
	project := "p1"
	err := s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		err := tx.CreateImage(ctx, project, fingerprint, "image.tar.xz", 10, false, false, "x86_64", time.Unix(1700000000, 0), time.Time{}, nil, "container", nil)
		if err != nil {
			return err
		}

		id, _, err := tx.GetImage(ctx, fingerprint, dbCluster.ImageFilter{Project: &project})
		if err != nil {
			return err
		}

		_, err = tx.Tx().ExecContext(ctx, "UPDATE images_nodes SET node_id = ? WHERE image_id = ?", member, id)
		return err
	})
	s.Require().NoError(err)

	return fingerprint
}

// Return a local daemon client after creating project p1.
func (s *issue355ExportSuite) client() incus.InstanceServer {
	client, err := incus.ConnectIncusUnix(s.d.State().OS.GetUnixSocket(), nil)
	s.Require().NoError(err)
	httpClient, err := client.GetHTTPClient()
	s.Require().NoError(err)
	httpClient.Timeout = 40 * time.Second
	s.Require().NoError(client.CreateProject(api.ProjectsPost{Name: "p1"}))
	return client
}

// Return a push request with every field set.
func (s *issue355ExportSuite) push() api.ImageExportPost {
	return api.ImageExportPost{
		Target:      "https://192.0.2.1:8443",
		Secret:      "push-secret",
		Certificate: string(s.d.endpoints.NetworkCert().PublicKey()),
		Aliases:     []api.ImageAlias{{Name: "pushed", Description: "Pushed image"}},
		Project:     "destination",
		Profiles:    []string{"default", "extra"},
	}
}

// TestForward checks that a push served by a member without the image is forwarded to the member that holds it.
func (s *issue355ExportSuite) TestForward() {
	st := s.d.State()
	client := s.client()
	defer client.Disconnect()

	var localName string
	err := st.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		var err error
		localName, err = tx.GetLocalNodeName(ctx)
		return err
	})
	s.Require().NoError(err)

	previousClustered := s.d.serverClustered
	previousName := s.d.serverName
	s.d.serverClustered = true
	s.d.serverName = localName
	defer func() {
		s.d.serverClustered = previousClustered
		s.d.serverName = previousName
	}()

	memberID, requests, closeMember := s.member(time.Now(), true)
	defer closeMember()
	fingerprint := s.image(memberID)

	// The member runs the operation; only its database row exists here.
	err = st.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		projectID, err := dbCluster.GetProjectID(ctx, tx.Tx(), "p1")
		if err != nil {
			return err
		}

		_, err = dbCluster.CreateOrReplaceOperation(ctx, tx.Tx(), dbCluster.Operation{UUID: issue355OperationID, NodeID: memberID, ProjectID: &projectID, Type: operationtype.ImageDownload})
		return err
	})
	s.Require().NoError(err)

	push := s.push()
	op, err := client.UseProject("p1").ExportImage(fingerprint[:12], push)
	s.Require().NoError(err)
	s.Equal(issue355OperationID, op.Get().ID)

	select {
	case got := <-requests:
		s.Equal("/1.0/images/"+fingerprint[:12]+"/export", got.path)
		s.Equal("p1", got.query.Get("project"))
		s.Require().NoError(got.err)
		s.Equal(push, got.body)
	default:
		s.Fail("The push was not forwarded to the member holding the image")
	}

	waited, _, err := client.UseProject("p1").GetOperationWait(issue355OperationID, 5)
	s.Require().NoError(err)
	s.Equal(api.Success, waited.StatusCode)

	_, err = os.Stat(internalUtil.VarPath("images", fingerprint))
	s.ErrorIs(err, os.ErrNotExist)
}

// TestOfflineHolder checks that a push fails when the only member holding the image is offline.
func (s *issue355ExportSuite) TestOfflineHolder() {
	client := s.client()
	defer client.Disconnect()

	memberID, requests, closeMember := s.member(time.Now().Add(-time.Hour), false)
	defer closeMember()
	fingerprint := s.image(memberID)

	_, err := client.UseProject("p1").ExportImage(fingerprint, s.push())
	s.ErrorContains(err, "Image not available on any online member")
	s.Empty(requests)
}
