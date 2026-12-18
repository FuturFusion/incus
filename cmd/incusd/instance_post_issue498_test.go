package main

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path"
	"sync"
	"time"

	"github.com/gorilla/websocket"

	incus "github.com/lxc/incus/v7/client"
	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/internal/server/endpoints"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/state"
	"github.com/lxc/incus/v7/shared/api"
	localtls "github.com/lxc/incus/v7/shared/tls"
	"github.com/lxc/incus/v7/shared/tls/tlstest"
)

// issue498Refusal is the fake member's answer once it has seen the source reach its driver.
const issue498Refusal = "issue498 capture complete"

// issue498Request is a destination request as the fake member received it.
type issue498Request struct {
	req     api.InstancesPost
	project string
	target  string
}

// issue498Capture records what one move sent to the fake member and to the source driver.
type issue498Capture struct {
	mu        sync.Mutex
	entered   chan struct{}
	requests  []issue498Request
	transfers []instance.MigrateSendArgs
	errs      []error
}

// transfer records the source driver's arguments, signals the first call and sends nothing.
func (c *issue498Capture) transfer(args instance.MigrateSendArgs) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.transfers = append(c.transfers, args)
	if len(c.transfers) == 1 {
		close(c.entered)
	}

	return nil
}

// receive records a destination request, connects the source's control channel and waits until the source reached its driver.
func (c *issue498Capture) receive(client incus.InstanceServer, r *http.Request) error {
	req := api.InstancesPost{}
	err := json.NewDecoder(r.Body).Decode(&req)
	if err != nil {
		return fmt.Errorf("Failed decoding destination request: %w", err)
	}

	c.mu.Lock()
	c.requests = append(c.requests, issue498Request{req: req, project: r.URL.Query().Get("project"), target: r.URL.Query().Get("target")})
	c.mu.Unlock()

	conn, err := client.GetOperationWebsocket(path.Base(req.Source.Operation), req.Source.Websockets[api.SecretNameControl])
	if err != nil {
		return fmt.Errorf("Failed connecting the source control channel: %w", err)
	}

	defer func() { _ = conn.Close() }()

	select {
	case <-c.entered:
		return nil
	case <-time.After(10 * time.Second):
		return errors.New("The source didn't reach its driver")
	}
}

// issue498StartMember starts a fake cluster member that lets the move's source reach its driver, then refuses the move.
func (s *instanceMoveTestSuite) issue498StartMember(client incus.InstanceServer, capture *issue498Capture) (*state.State, *db.NodeInfo) {
	stop := make(chan struct{})
	upgrader := websocket.Upgrader{}

	mux := http.NewServeMux()
	mux.HandleFunc("/1.0/events", func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}

		defer func() { _ = conn.Close() }()
		<-stop
	})

	mux.HandleFunc("/1.0/instances", func(w http.ResponseWriter, r *http.Request) {
		err := capture.receive(client, r)
		if err != nil {
			capture.mu.Lock()
			capture.errs = append(capture.errs, err)
			capture.mu.Unlock()
		}

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte(`{"type":"error","error":"` + issue498Refusal + `","error_code":500}`))
	})

	cert := tlstest.TestingKeyPair(s.T())
	server := httptest.NewUnstartedServer(mux)
	server.TLS = &tls.Config{Certificates: []tls.Certificate{cert.KeyPair()}}
	server.StartTLS()
	s.T().Cleanup(server.Close)

	// Registered after the server's cleanup, so it runs first and lets the event handler return.
	s.T().Cleanup(func() { close(stop) })

	st := s.d.State()
	st.Endpoints = &endpoints.Endpoints{}
	st.Endpoints.NetworkUpdateCert(cert)
	st.ServerCert = func() *localtls.CertInfo { return cert }

	return st, &db.NodeInfo{Name: "m2", Address: server.Listener.Addr().String()}
}

// issue498Move runs one live move of "v1" to a fake member and returns what it recorded.
func (s *instanceMoveTestSuite) issue498Move(client incus.InstanceServer, req api.InstancePost) (*issue498Capture, error) {
	capture := &issue498Capture{entered: make(chan struct{})}
	restore := liveMoveWrapLoad("v1", func(inst instance.Instance) instance.Instance {
		return &liveMoveSource{nearLiveTestSource: &nearLiveTestSource{Instance: inst}, transfer: capture.transfer}
	})

	defer restore()

	st, member := s.issue498StartMember(client, capture)
	inst, err := instance.LoadByProjectAndName(st, api.ProjectDefaultName, "v1")
	if err != nil {
		return capture, err
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	return capture, migrateInstance(ctx, st, inst, req, nil, member, "", false, &operations.Operation{}, func(api.Operation) {})
}

// TestIssue498ClusterMoveIntent checks that a live move to another member hands the source the move intent, also with a project change.
func (s *instanceMoveTestSuite) TestIssue498ClusterMoveIntent() {
	ctx := context.Background()
	st := s.d.State()
	st.InstanceTypes = map[instancetype.Type]error{instancetype.Container: nil, instancetype.VM: nil}

	_, createOp, _, err := instance.CreateInternal(st, db.InstanceArgs{Type: instancetype.VM, Name: "v1", Config: map[string]string{"migration.stateful": "true"}}, nil, true, true, false)
	s.Require().NoError(err)
	createOp.Done(nil)

	err = st.DB.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
		poolID, err := tx.GetStoragePoolID(ctx, daemonTestSuiteDefaultStoragePool)
		if err != nil {
			return err
		}

		_, err = tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, "v1", "", db.StoragePoolVolumeTypeVM, poolID, nil, db.StoragePoolVolumeContentTypeBlock, time.Now())

		return err
	})
	s.Require().NoError(err)

	client, err := incus.ConnectIncusUnix(st.OS.GetUnixSocket(), nil)
	s.Require().NoError(err)
	s.Require().NoError(client.CreateProject(api.ProjectsPost{Name: "p2"}))

	baseline := operations.Clone()
	defer s.crossMemberCancelOperations(baseline)

	for _, row := range []struct {
		name    string
		req     api.InstancePost
		project string
		source  string
	}{
		{name: "project-change", req: api.InstancePost{Migration: true, Live: true, Project: "p2"}, project: "p2", source: ""},
		{name: "same-project", req: api.InstancePost{Migration: true, Live: true}, project: api.ProjectDefaultName, source: "v1"},
	} {
		s.Run(row.name, func() {
			capture, err := s.issue498Move(client, row.req)
			s.ErrorContains(err, issue498Refusal)

			capture.mu.Lock()
			defer capture.mu.Unlock()

			s.Empty(capture.errs)
			requests := s.Len(capture.requests, 1)
			transfers := s.Len(capture.transfers, 1)
			if !requests || !transfers {
				return
			}

			args := capture.transfers[0]
			s.True(args.Live)
			s.Equal(row.source, args.ClusterMoveSourceName)
			s.Empty(args.StoragePool)
			if row.source == "" {
				// The target gets a new record, so only the move intent keeps the source from resuming.
				s.True(args.Move, "The source would resume after the hand-over")
			} else {
				s.True(args.ClusterMoveSourceName != "" || (args.Live && args.Move))
			}

			sent := capture.requests[0]
			s.Equal(api.InstanceTypeVM, sent.req.Type)
			s.Equal("migration", sent.req.Source.Type)
			s.Equal("pull", sent.req.Source.Mode)
			s.True(sent.req.Source.Live)
			s.Equal(row.source, sent.req.Source.Source)
			s.Equal(row.project, sent.project)
			s.Equal("m2", sent.target)
		})

		s.crossMemberRequireReleased("v1")
	}
}
