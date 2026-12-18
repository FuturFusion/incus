package main

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"path"
	"sync"
	"time"

	"github.com/gorilla/websocket"

	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/internal/server/db/operationtype"
	"github.com/lxc/incus/v7/internal/server/endpoints"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/shared/api"
	localtls "github.com/lxc/incus/v7/shared/tls"
	"github.com/lxc/incus/v7/shared/tls/tlstest"
)

// issue523CancelSource cancels the exact migration source named by the destination request.
func issue523CancelSource(req api.InstancesPost) error {
	op, err := operations.OperationGetInternal(path.Base(req.Source.Operation))
	if err != nil {
		return err
	}

	if op.Class() != operations.OperationClassWebsocket || op.Type() != operationtype.InstanceMigrate {
		return errors.New("Unexpected migration source operation")
	}

	cancelled, err := op.Cancel()
	if err != nil {
		return err
	}

	select {
	case err = <-cancelled:
		return err
	case <-time.After(time.Minute):
		return errors.New("Timed out cancelling the migration source")
	}
}

// TestIssue523MoveReportsReceiverFailure checks both-error and source-only move results.
func (s *instanceMoveTestSuite) TestIssue523MoveReportsReceiverFailure() {
	s.setupMoveSource()

	const receiverMessage = "Fake receiver failure: no space left on device"
	const sourceMessage = "Failed waiting for migration control connection on source: Connection already disconnected"

	tests := []struct {
		name       string
		failTarget bool
	}{
		{name: "both_fail", failTarget: true},
		{name: "source_only"},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			defer s.crossMemberCancelOperations(operations.Clone())

			stop := make(chan struct{})
			publish := make(chan struct{})
			cancelResults := make(chan error, 1)
			upgrader := websocket.Upgrader{}
			pending := api.Operation{ID: "issue523-" + tc.name, Status: api.Running.String(), StatusCode: api.Running}
			finished := pending
			finished.Status = api.Success.String()
			finished.StatusCode = api.Success
			if tc.failTarget {
				finished.Status = api.Failure.String()
				finished.StatusCode = api.Failure
				finished.Err = receiverMessage
			}

			mux := http.NewServeMux()
			mux.HandleFunc("/1.0/events", func(w http.ResponseWriter, r *http.Request) {
				conn, err := upgrader.Upgrade(w, r, nil)
				if err != nil {
					return
				}

				defer func() { _ = conn.Close() }()

				select {
				case <-publish:
				case <-stop:
					return
				}

				err = conn.WriteJSON(map[string]any{"type": "operation", "metadata": finished})
				if err != nil {
					return
				}

				<-stop
			})

			var firstStatus sync.Once
			mux.HandleFunc("/1.0/operations/", func(w http.ResponseWriter, _ *http.Request) {
				result := finished
				// AddHandler must finish its initial refresh before applying the failure event.
				firstStatus.Do(func() {
					result = pending
					close(publish)
				})

				w.Header().Set("Content-Type", "application/json")
				_ = json.NewEncoder(w).Encode(api.ResponseRaw{
					Type:       api.SyncResponse,
					Status:     api.Success.String(),
					StatusCode: int(api.Success),
					Metadata:   result,
				})
			})

			mux.HandleFunc("/1.0/instances", func(w http.ResponseWriter, r *http.Request) {
				req := api.InstancesPost{}
				err := json.NewDecoder(r.Body).Decode(&req)
				if err == nil {
					err = issue523CancelSource(req)
				}

				cancelResults <- err
				if err != nil {
					http.Error(w, err.Error(), http.StatusInternalServerError)
					return
				}

				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusAccepted)
				_ = json.NewEncoder(w).Encode(api.ResponseRaw{
					Type:       api.AsyncResponse,
					Status:     api.OperationCreated.String(),
					StatusCode: int(api.OperationCreated),
					Operation:  "/1.0/operations/" + pending.ID,
					Metadata:   pending,
				})
			})

			cert := tlstest.TestingKeyPair(s.T())
			server := httptest.NewUnstartedServer(mux)
			server.TLS = &tls.Config{Certificates: []tls.Certificate{cert.KeyPair()}}
			server.StartTLS()
			s.T().Cleanup(server.Close)
			s.T().Cleanup(func() { close(stop) })

			st := s.d.State()
			st.Endpoints = &endpoints.Endpoints{}
			st.Endpoints.NetworkUpdateCert(cert)
			st.ServerCert = func() *localtls.CertInfo { return cert }
			member := &db.NodeInfo{Name: "m2", Address: server.Listener.Addr().String()}

			inst, err := instance.LoadByProjectAndName(st, api.ProjectDefaultName, "c1")
			s.Req.NoError(err)

			err = migrateInstance(context.Background(), st, inst, api.InstancePost{Migration: true}, nil, member, "", false, &operations.Operation{}, func(api.Operation) {})
			select {
			case cancelErr := <-cancelResults:
				s.Req.NoError(cancelErr)
			default:
				s.Req.FailNow("The fake member did not cancel the migration source")
			}

			if tc.failTarget {
				s.EqualError(err, "Instance move to destination failed: "+receiverMessage+" (on source: "+sourceMessage+")")
			} else {
				s.EqualError(err, "Instance move to destination failed on source: "+sourceMessage)
			}
		})
	}
}
