package main

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"

	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/request"
	"github.com/lxc/incus/v7/internal/server/response"
	"github.com/lxc/incus/v7/internal/server/state"
	"github.com/lxc/incus/v7/shared/api"
)

const issue265Timeout = 10 * time.Second

// issue265Running reports a stopped mock instance as running.
type issue265Running struct {
	instance.Instance
}

// IsRunning reports the instance as running.
func (i *issue265Running) IsRunning() bool {
	return true
}

// issue265Copy is a copy request received by the fake move target, with the project it was sent to.
type issue265Copy struct {
	project string
	req     api.InstancesPost
}

// issue265Limit sets the instance count limit of the default project.
func (s *instanceMoveTestSuite) issue265Limit(limit string) {
	s.execSQL("DELETE FROM projects_config WHERE key = 'limits.instances'")
	s.execSQL("INSERT INTO projects_config (project_id, key, value) SELECT id, 'limits.instances', '" + limit + "' FROM projects WHERE name = 'default'")
}

// issue265SetRunning makes "c1" load as a running instance and returns the function restoring the loader.
func (s *instanceMoveTestSuite) issue265SetRunning() func() {
	load := instance.Load
	instance.Load = func(st *state.State, args db.InstanceArgs, p api.Project) (instance.Instance, error) {
		inst, err := load(st, args, p)
		if err != nil || args.Name != "c1" {
			return inst, err
		}

		return &issue265Running{Instance: inst}, nil
	}

	return func() { instance.Load = load }
}

// issue265Post sends the move request of "c1" to the handler, optionally to the local member and as an identified user, without starting any operation.
func (s *instanceMoveTestSuite) issue265Post(body string, target bool, user bool) response.Response {
	url := "/1.0/instances/c1"
	if target {
		url += "?target=" + s.d.State().ServerName
	}

	req := httptest.NewRequest(http.MethodPost, url, strings.NewReader(body))
	req.SetPathValue("name", "c1")

	ctx := context.WithValue(req.Context(), request.CtxProtocol, "unix")
	if user {
		ctx = context.WithValue(ctx, request.CtxUsername, "issue265")
	}

	return instancePost(s.d, req.WithContext(ctx))
}

// issue265StartFakeTarget serves the move's event stream and refuses its copy requests, recording each with its project.
func (s *instanceMoveTestSuite) issue265StartFakeTarget() func() []issue265Copy {
	stop := make(chan struct{})
	upgrader := websocket.Upgrader{}

	var mu sync.Mutex
	copies := []issue265Copy{}

	mux := http.NewServeMux()
	mux.HandleFunc("/1.0/events", func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}

		defer func() { _ = conn.Close() }()
		select {
		case <-stop:
		case <-r.Context().Done():
		case <-time.After(issue265Timeout):
		}
	})

	mux.HandleFunc("/1.0/instances", func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		copied := issue265Copy{project: r.URL.Query().Get("project")}
		_ = json.Unmarshal(body, &copied.req)

		mu.Lock()
		copies = append(copies, copied)
		mu.Unlock()

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte(`{"type":"error","error":"Fake copy refused","error_code":500}`))
	})

	s.startFakeServer(mux)

	// Registered after the server's cleanup, so it runs first and lets the event handler return.
	s.T().Cleanup(func() { close(stop) })

	return func() []issue265Copy {
		mu.Lock()
		defer mu.Unlock()

		return append([]issue265Copy{}, copies...)
	}
}

// TestIssue265LiveOwnProjectIsNoProjectChange checks that a live move naming the instance's own project is handled as a move without a project change.
func (s *instanceMoveTestSuite) TestIssue265LiveOwnProjectIsNoProjectChange() {
	s.setupMoveSource()
	s.issue265Limit("1")

	restore := s.issue265SetRunning()
	defer restore()

	s.d.serverClustered = true
	defer func() { s.d.serverClustered = false }()

	sameMember := "Requested target server is the same as current server"

	for _, tc := range []struct {
		name string
		body string
		user bool
		code int
		want string
	}{
		{name: "without-project", body: `{"migration": true, "live": true}`, user: true, code: http.StatusBadRequest, want: sameMember},
		{name: "without-project-without-create-permission", body: `{"migration": true, "live": true}`, code: http.StatusBadRequest, want: sameMember},
		{name: "own-project", body: `{"migration": true, "live": true, "project": "default"}`, user: true, code: http.StatusBadRequest, want: sameMember},
		{name: "own-project-without-create-permission", body: `{"migration": true, "live": true, "project": "default"}`, code: http.StatusBadRequest, want: sameMember},
		{name: "own-project-migration-unset", body: `{"migration": false, "live": true, "project": "default"}`, user: true, code: http.StatusBadRequest, want: sameMember},
		{name: "own-project-new-name", body: `{"migration": true, "live": true, "project": "default", "name": "c2"}`, user: true, code: http.StatusBadRequest, want: "Instance must be stopped to change their names"},
		{name: "other-project-without-create-permission", body: `{"migration": true, "live": true, "project": "p2"}`, code: http.StatusForbidden, want: `User does not have entitlement "can_create_instances" on object "project:p2"`},
	} {
		s.Run(tc.name, func() {
			req := s.Require()
			resp := s.issue265Post(tc.body, true, tc.user)
			req.Equal(tc.code, resp.Code())
			req.Equal(tc.want, resp.String())
		})
	}
}

// TestIssue265OwnProjectWithoutTargetOrPool checks that a move naming only the instance's own project is refused before anything changes.
func (s *instanceMoveTestSuite) TestIssue265OwnProjectWithoutTargetOrPool() {
	s.setupMoveSource()
	st := s.d.State()

	for _, tc := range []struct {
		name    string
		body    string
		running bool
	}{
		{name: "stopped", body: `{"migration": true, "project": "default"}`},
		{name: "stopped-new-name", body: `{"migration": true, "project": "default", "name": "c2"}`},
		{name: "running", body: `{"migration": true, "live": true, "project": "default"}`, running: true},
		{name: "running-new-name", body: `{"migration": true, "live": true, "project": "default", "name": "c2"}`, running: true},
	} {
		s.Run(tc.name, func() {
			req := s.Require()
			if tc.running {
				restore := s.issue265SetRunning()
				defer restore()
			}

			resp := s.issue265Post(tc.body, false, true)
			req.Equal(http.StatusBadRequest, resp.Code())
			req.Equal(`Instance "c1" is already in project "default"`, resp.String())

			_, err := instance.LoadByProjectAndName(st, api.ProjectDefaultName, "c1")
			req.NoError(err)

			_, err = instance.LoadByProjectAndName(st, api.ProjectDefaultName, "c2")
			req.True(api.StatusErrorCheck(err, http.StatusNotFound), "Unexpected instance c2: %v", err)
		})
	}
}

// TestIssue265OwnProjectPoolMove checks that a pool move naming the instance's own project copies like a pool move, and a real project move still copies into the other project.
func (s *instanceMoveTestSuite) TestIssue265OwnProjectPoolMove() {
	client := s.setupMoveSource()
	s.execSQL("INSERT INTO projects (name, description) VALUES ('p2', '')")

	copies := s.issue265StartFakeTarget()

	for _, tc := range []struct {
		name      string
		req       api.InstancePost
		temporary bool
		project   string
	}{
		{name: "pool", req: api.InstancePost{Migration: true, Pool: "poolB"}, temporary: true, project: api.ProjectDefaultName},
		{name: "own-project-pool", req: api.InstancePost{Migration: true, Project: api.ProjectDefaultName, Pool: "poolB"}, temporary: true, project: api.ProjectDefaultName},
		{name: "other-project-pool", req: api.InstancePost{Migration: true, Project: "p2", Pool: "poolB"}, project: "p2"},
	} {
		s.Run(tc.name, func() {
			req := s.Require()
			before := len(copies())

			result := make(chan error, 1)
			go func() {
				op, err := client.MigrateInstance("c1", tc.req)
				if err != nil {
					result <- err
					return
				}

				result <- op.Wait()
			}()

			select {
			case err := <-result:
				req.ErrorContains(err, "Fake copy refused")
			case <-time.After(issue265Timeout):
				req.FailNow("Move did not finish before the test deadline")
			}

			received := copies()
			req.Len(received, before+1, "The move didn't send one copy request")

			copied := received[before]
			req.Equal(tc.project, copied.project)
			req.Equal("copy", copied.req.Source.Type)
			req.Equal("c1", copied.req.Source.Source)
			req.Equal(api.ProjectDefaultName, copied.req.Source.Project)

			if tc.temporary {
				req.NotEmpty(copied.req.Name)
				req.NotEqual("c1", copied.req.Name, "A move within the project must copy under a temporary name")
			} else {
				req.Equal("c1", copied.req.Name)
			}

			_, err := instance.LoadByProjectAndName(s.d.State(), api.ProjectDefaultName, "c1")
			req.NoError(err, "The source must stay after the refused copy")
		})
	}
}
