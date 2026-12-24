package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"time"

	"github.com/lxc/incus/v7/internal/server/auth"
	"github.com/lxc/incus/v7/internal/server/db"
	dbCluster "github.com/lxc/incus/v7/internal/server/db/cluster"
	"github.com/lxc/incus/v7/internal/server/db/operationtype"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/response"
	"github.com/lxc/incus/v7/internal/server/state"
	"github.com/lxc/incus/v7/shared/api"
)

// TestSharedImageAccess checks that an instance in a project without images of its own is created or rebuilt from an image of the
// default project with view access to that image there, and that a public image needs no access.
func (s *issue475Suite) TestSharedImageAccess() {
	ctx := context.Background()
	st := s.d.State()
	fake := s.fake("oidc")
	s.createProject("p1")

	private := strings.Repeat("a", 64)
	public := strings.Repeat("b", 64)

	err := st.DB.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
		for _, fingerprint := range []string{private, public} {
			err := tx.CreateImage(ctx, api.ProjectDefaultName, fingerprint, "image.tar", 1, fingerprint == public, false, "x86_64", time.Now(), time.Time{}, nil, "container", nil)
			if err != nil {
				return err
			}
		}

		localName, err := tx.GetLocalNodeName(ctx)
		if err != nil {
			return err
		}

		_, err = dbCluster.CreateInstance(ctx, tx.Tx(), dbCluster.Instance{Project: "p1", Name: "c1", Node: localName, Type: instancetype.Container, Architecture: 1, CreationDate: time.Now()})

		return err
	})
	s.Req.NoError(err)

	// A rebuild that passes the image check is refused afterwards, as the instance runs.
	previousLoad := instance.Load
	instance.Load = func(_ *state.State, _ db.InstanceArgs, _ api.Project) (instance.Instance, error) {
		return &customVolumeRefreshAPIInstance{running: true}, nil
	}

	defer func() { instance.Load = previousLoad }()

	routes := []struct {
		name    string
		handler func(*Daemon, *http.Request) response.Response
		target  string
		body    func(fingerprint string) []byte
		passed  string // The refusal that follows the image check.
	}{
		{
			name:    "create",
			handler: instancesPost,
			target:  "/1.0/instances?project=p1",
			body: func(fingerprint string) []byte {
				// A create that passes the image check is refused afterwards, for its name.
				return s.jsonBody(api.InstancesPost{Name: "not_valid", Type: api.InstanceTypeContainer, Source: api.InstanceSource{Type: "image", Fingerprint: fingerprint}})
			},
			passed: "Invalid instance name",
		},
		{
			name:    "rebuild",
			handler: instanceRebuildPost,
			target:  "/1.0/instances/c1/rebuild?project=p1",
			body: func(fingerprint string) []byte {
				return s.jsonBody(api.InstanceRebuildPost{Source: api.InstanceSource{Type: "image", Fingerprint: fingerprint}})
			},
			passed: "Instance must be stopped to be rebuilt",
		},
	}

	view := "alice|" + auth.ObjectImage(api.ProjectDefaultName, private).String() + "|" + string(auth.EntitlementCanView)
	viewUsing := "alice|" + auth.ObjectImage("p1", private).String() + "|" + string(auth.EntitlementCanView)

	cases := []struct {
		name        string
		fingerprint string
		grants      []string
		allowed     bool
		checks      []string
	}{
		{name: "private-granted", fingerprint: private, grants: []string{view}, allowed: true, checks: []string{view}},
		{name: "private-denied", fingerprint: private, checks: []string{view}},
		{name: "private-granted-in-using-project", fingerprint: private, grants: []string{viewUsing}, checks: []string{view}},
		{name: "public", fingerprint: public, allowed: true},
	}

	for _, route := range routes {
		for _, tc := range cases {
			s.Run(route.name+"/"+tc.name, func() {
				require := s.Require()
				fake.reset(tc.grants, nil, nil)

				r := s.accessRequest(route.target, io.NopCloser(bytes.NewReader(route.body(tc.fingerprint))), false, "alice", map[string]string{"name": "c1"})
				w := httptest.NewRecorder()
				require.NoError(route.handler(s.d, r).Render(w))

				var result api.Response
				require.NoError(json.NewDecoder(w.Body).Decode(&result))

				if tc.allowed {
					require.Equal(http.StatusBadRequest, result.Code, result.Error)
					require.Contains(result.Error, route.passed)
				} else {
					require.Equal(http.StatusForbidden, result.Code, result.Error)
				}

				var checks []string
				for _, check := range fake.recorded() {
					if strings.HasPrefix(check, "alice|image:") {
						checks = append(checks, check)
					}
				}

				require.Equal(tc.checks, checks)
			})
		}
	}
}

// TestMigrationOperationObject checks that a volume migration is authorized on the volume itself: in the project that holds it and,
// on a member-local pool, on its member. The mock daemon loads every pool as member-local; TestIssue376AuthorizationLocation covers
// shared pools.
func (s *issue496Suite) TestMigrationOperationObject() {
	fake := s.fake()
	previousClustered := s.d.serverClustered
	previousName := s.d.serverName
	defer func() {
		s.d.serverClustered = previousClustered
		s.d.serverName = previousName
	}()

	s.fixture()
	s.d.serverClustered = true
	s.d.serverName = "none"
	st := s.d.State()

	// A move needs a target that is online, and p1 uses the volumes of the default project.
	err := st.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		err := tx.SetNodeHeartbeat("192.0.2.196:8443", time.Now())
		if err != nil {
			return err
		}

		_, err = dbCluster.CreateProject(ctx, tx.Tx(), dbCluster.Project{Name: "p1"})

		return err
	})
	s.Req.NoError(err)

	memberMove := func(r *http.Request, _ string) response.Response {
		return storagePoolVolumePost(s.d, r)
	}

	migration := func(req api.StorageVolumePost) func(*http.Request, string) response.Response {
		return func(r *http.Request, volume string) response.Response {
			return storagePoolVolumeTypePostMigration(st, r, "p1", api.ProjectDefaultName, "dirpool", volume, req)
		}
	}

	pull := migration(api.StorageVolumePost{Migration: true})
	push := migration(api.StorageVolumePost{Migration: true, Target: &api.StorageVolumePostTarget{
		Operation:  "https://192.0.2.1:8443/1.0/operations/target",
		Websockets: map[string]string{api.SecretNameControl: "control", api.SecretNameFilesystem: "fs"},
	}})

	cases := []struct {
		name   string
		start  func(r *http.Request, volume string) response.Response
		volume string
	}{
		{name: "member-move", start: memberMove, volume: "vol1"},
		{name: "pull", start: pull, volume: "vol1"},
		{name: "push", start: push, volume: "vol1"},
		{name: "pull-snapshot", start: pull, volume: "vol1/snap0"},
	}

	for _, tc := range cases {
		s.Run(tc.name, func() {
			require := s.Require()

			r, _ := s.volumeRequest(http.MethodPost, "dirpool", "custom", tc.volume, "", "member2", `{"name":"vol9","migration":true,"source":{"location":"none"}}`)
			query := r.URL.Query()
			query.Set("project", "p1")
			r.URL.RawQuery = query.Encode()

			// The response isn't rendered, so the operation doesn't start.
			resp := tc.start(r, tc.volume)
			require.Equal(http.StatusAccepted, resp.Code(), resp.String())

			op, err := operations.OperationGetInternal(resp.String())
			require.NoError(err)
			require.Equal(operationtype.VolumeMigrate, op.Type())

			object := auth.ObjectStorageVolume(api.ProjectDefaultName, "dirpool", "custom", "vol1", "none")
			require.Equal([]auth.Object{object}, op.PermissionObjects())

			// Edit access to exactly that volume is enough, and needed, to go on.
			fake.reset([]string{s.key("dirpool", "custom", "vol1", "none", auth.EntitlementCanEdit)}, nil, nil)
			require.NoError(operationCheckPermission(st, r, op))

			fake.reset(nil, nil, nil)
			require.True(api.StatusErrorCheck(operationCheckPermission(st, r, op), http.StatusForbidden))
		})
	}
}
