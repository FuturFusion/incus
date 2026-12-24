package main

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"time"

	cowsqldb "github.com/cowsql/go-cowsql/cluster/db"
	"github.com/gorilla/websocket"

	serverCluster "github.com/lxc/incus/v7/internal/server/cluster"
	clusterRequest "github.com/lxc/incus/v7/internal/server/cluster/request"
	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/internal/server/db/cluster"
	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/internal/server/endpoints"
	"github.com/lxc/incus/v7/internal/server/events"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/instance/operationlock"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/project"
	"github.com/lxc/incus/v7/internal/server/request"
	"github.com/lxc/incus/v7/internal/server/response"
	"github.com/lxc/incus/v7/internal/server/state"
	"github.com/lxc/incus/v7/internal/version"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/osarch"
	"github.com/lxc/incus/v7/shared/revert"
	localtls "github.com/lxc/incus/v7/shared/tls"
	"github.com/lxc/incus/v7/shared/tls/tlstest"
)

// TestCopyRedirectInheritsSource checks copy inheritance before either migration redirection or plain-copy validation.
func (s *containerTestSuite) TestCopyRedirectInheritsSource() {
	require := s.Require()
	ctx := context.Background()
	st := s.d.State()

	_, err := dbStoragePoolCreateAndUpdateCache(ctx, st, "poolB", "", "mock", map[string]string{})
	require.NoError(err)

	source, op, _, err := instance.CreateInternal(st, db.InstanceArgs{
		Project: api.ProjectDefaultName,
		Type:    instancetype.Container,
		Name:    "copy-source",
		Config: map[string]string{
			"user.inherit":              "source",
			"user.override":             "source",
			"user.empty":                "source",
			"volatile.base_image":       "base-image",
			"volatile.last_state.power": instance.PowerStateStopped,
		},
		Devices: deviceConfig.Devices{
			"root": {
				"type": "disk",
				"path": "/",
				"pool": "poolB",
				"size": "1GiB",
			},
			"marker": {"type": "none"},
		},
	}, nil, true, true, false)
	require.NoError(err)
	op.Done(nil)
	defer func() { _ = source.Delete(true, true) }()

	source, err = instance.LoadByProjectAndName(st, api.ProjectDefaultName, source.Name())
	require.NoError(err)
	require.Equal("base-image", source.LocalConfig()["volatile.base_image"])
	require.Equal(instance.PowerStateStopped, source.LocalConfig()["volatile.last_state.power"])

	architecture, err := osarch.ArchitectureName(source.Architecture())
	require.NoError(err)

	for _, name := range []string{"omitted", "overrides", "plain"} {
		s.Run(name, func() {
			require := s.Require()
			copyState := s.d.State()
			copyState.ServerClustered = name != "plain"
			copyState.ServerName = source.Location() + "-target"

			req := api.InstancesPost{
				InstancePut: api.InstancePut{
					Architecture: architecture,
					Profiles:     []string{"default"},
				},
				Name: "copy-target",
				Type: api.InstanceTypeContainer,
				Source: api.InstanceSource{
					Type:   "copy",
					Source: source.Name(),
				},
			}

			wantOverride := "source"
			wantEmpty := "source"
			wantRoot := map[string]string{
				"type": "disk",
				"path": "/",
				"pool": "poolB",
				"size": "1GiB",
			}

			switch name {
			case "overrides":
				req.Config = map[string]string{"user.override": "request", "user.empty": ""}
				req.Devices = map[string]map[string]string{
					"root": {
						"type": "disk",
						"path": "/",
						"pool": daemonTestSuiteDefaultStoragePool,
					},
				}

				wantOverride = "request"
				wantEmpty = ""
				wantRoot["pool"] = daemonTestSuiteDefaultStoragePool
				delete(wantRoot, "size")
			case "plain":
				req.Type = api.InstanceTypeVM
			}

			r := httptest.NewRequest(http.MethodPost, "/1.0/instances", nil)
			resp := createFromCopy(ctx, copyState, r, api.ProjectDefaultName, nil, &req)
			require.Equal(http.StatusBadRequest, resp.Code())
			if name == "plain" {
				require.Equal("Instance type should not be specified or should match source type", resp.String())
			} else {
				require.Equal("The source instance is currently offline", resp.String())
			}

			require.Equal("copy", req.Source.Type)
			require.Equal("source", req.Config["user.inherit"])
			require.Equal(wantOverride, req.Config["user.override"])
			require.Contains(req.Config, "user.empty")
			require.Equal(wantEmpty, req.Config["user.empty"])
			require.Equal("base-image", req.Config["volatile.base_image"])
			require.NotContains(req.Config, "volatile.last_state.power")
			require.NotContains(req.Config, "volatile.uuid")
			require.Equal(wantRoot, req.Devices["root"])
			require.Equal(map[string]string{"type": "none"}, req.Devices["marker"])

			poolName, _, _, _, poolResp := instanceFindStoragePool(ctx, copyState, api.ProjectDefaultName, &req)
			require.Nil(poolResp)
			require.Equal(wantRoot["pool"], poolName)
		})
	}
}

// TestCopyRedirectRechecksRestrictions checks inherited config against the destination project before redirection.
func (s *containerTestSuite) TestCopyRedirectRechecksRestrictions() {
	require := s.Require()
	ctx := context.Background()
	st := s.d.State()
	targetProject := "p107"

	_, err := dbStoragePoolCreateAndUpdateCache(ctx, st, "poolB", "", "mock", map[string]string{})
	require.NoError(err)

	err = st.DB.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
		id, err := cluster.CreateProject(ctx, tx.Tx(), cluster.Project{Name: targetProject})
		if err != nil {
			return err
		}

		return cluster.CreateProjectConfig(ctx, tx.Tx(), id, map[string]string{
			"restricted":               "true",
			"features.profiles":        "true",
			"features.storage.volumes": "true",
		})
	})
	require.NoError(err)

	tests := []struct {
		name       string
		privileged bool
	}{
		{name: "privileged", privileged: true},
		{name: "unprivileged"},
	}

	for _, tt := range tests {
		s.Run(tt.name, func() {
			require := s.Require()
			config := map[string]string{}
			if tt.privileged {
				config["security.privileged"] = "true"
			}

			source, op, _, err := instance.CreateInternal(st, db.InstanceArgs{
				Project:  api.ProjectDefaultName,
				Type:     instancetype.Container,
				Name:     "copy-" + tt.name,
				Config:   config,
				Profiles: []api.Profile{},
				Devices: deviceConfig.Devices{
					"root": {
						"type": "disk",
						"path": "/",
						"pool": "poolB",
					},
				},
			}, nil, true, true, false)
			require.NoError(err)
			op.Done(nil)
			defer func() { _ = source.Delete(true, true) }()

			architecture, err := osarch.ArchitectureName(source.Architecture())
			require.NoError(err)

			req := api.InstancesPost{
				InstancePut: api.InstancePut{
					Architecture: architecture,
					Config:       map[string]string{},
					Profiles:     []string{},
				},
				Name: "copy-target",
				Type: api.InstanceTypeContainer,
				Source: api.InstanceSource{
					Type:    "copy",
					Source:  source.Name(),
					Project: api.ProjectDefaultName,
				},
			}

			err = st.DB.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
				return project.AllowInstanceCreation(tx, targetProject, req)
			})
			require.NoError(err)

			copyState := s.d.State()
			copyState.ServerClustered = true
			copyState.ServerName = source.Location() + "-target"
			r := httptest.NewRequest(http.MethodPost, "/1.0/instances", nil)
			resp := createFromCopy(ctx, copyState, r, targetProject, nil, &req)
			require.Equal("copy", req.Source.Type)
			if tt.privileged {
				require.Contains(resp.String(), "Privileged containers are forbidden")
				require.NotEqual("The source instance is currently offline", resp.String())
				require.Equal("true", req.Config["security.privileged"])
			} else {
				require.Equal(http.StatusBadRequest, resp.Code())
				require.Equal("The source instance is currently offline", resp.String())
				require.NotContains(req.Config, "security.privileged")
			}
		})
	}
}

// TestCopyRedirectRefreshPreservesDevices checks refresh device inputs and inherited device restrictions.
func (s *containerTestSuite) TestCopyRedirectRefreshPreservesDevices() {
	require := s.Require()
	ctx := context.Background()
	st := s.d.State()

	_, err := dbStoragePoolCreateAndUpdateCache(ctx, st, "poolB", "", "mock", map[string]string{})
	require.NoError(err)

	source, op, _, err := instance.CreateInternal(st, db.InstanceArgs{
		Project: api.ProjectDefaultName,
		Type:    instancetype.Container,
		Name:    "copy-refresh-source",
		Config:  map[string]string{"user.inherit": "source"},
		Devices: deviceConfig.Devices{
			"root": {
				"type": "disk",
				"path": "/",
				"pool": "poolB",
			},
			"host": {
				"type":   "disk",
				"path":   "/mnt/source",
				"source": s.tmpdir,
			},
		},
	}, nil, true, true, false)
	require.NoError(err)
	op.Done(nil)
	defer func() { _ = source.Delete(true, true) }()

	architecture, err := osarch.ArchitectureName(source.Architecture())
	require.NoError(err)

	for _, name := range []string{"sparse", "restricted-device"} {
		s.Run(name, func() {
			require := s.Require()
			targetArgs := db.InstanceArgs{
				Project: api.ProjectDefaultName,
				Type:    instancetype.Container,
				Name:    "copy-target",
			}

			profiles := []string{"default"}
			if name == "restricted-device" {
				targetArgs.Project = "p107"
				targetArgs.Profiles = []api.Profile{}
				targetArgs.Devices = deviceConfig.Devices{
					"root": {
						"type": "disk",
						"path": "/",
						"pool": daemonTestSuiteDefaultStoragePool,
					},
				}

				profiles = []string{}
				err := st.DB.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
					id, err := cluster.CreateProject(ctx, tx.Tx(), cluster.Project{Name: targetArgs.Project})
					if err != nil {
						return err
					}

					return cluster.CreateProjectConfig(ctx, tx.Tx(), id, map[string]string{
						"restricted":               "true",
						"restricted.devices.disk":  "block",
						"features.profiles":        "true",
						"features.storage.volumes": "true",
					})
				})
				require.NoError(err)
			}

			target, targetOp, _, err := instance.CreateInternal(st, targetArgs, nil, true, true, false)
			require.NoError(err)
			targetOp.Done(nil)
			defer func() { _ = target.Delete(true, true) }()

			if name == "sparse" {
				require.NotContains(target.LocalDevices(), "root")
			}

			require.Equal(daemonTestSuiteDefaultStoragePool, target.ExpandedDevices()["root"]["pool"])

			req := api.InstancesPost{
				InstancePut: api.InstancePut{
					Architecture: architecture,
					Profiles:     profiles,
				},
				Name: target.Name(),
				Type: api.InstanceTypeContainer,
				Source: api.InstanceSource{
					Type:    "copy",
					Source:  source.Name(),
					Project: api.ProjectDefaultName,
					Refresh: true,
				},
			}

			err = st.DB.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
				return project.AllowInstanceCreation(tx, targetArgs.Project, req)
			})
			require.NoError(err)

			copyState := s.d.State()
			copyState.ServerClustered = true
			copyState.ServerName = source.Location() + "-target"
			r := httptest.NewRequest(http.MethodPost, "/1.0/instances", nil)
			resp := createFromCopy(ctx, copyState, r, targetArgs.Project, nil, &req)
			require.Equal("copy", req.Source.Type)
			require.True(req.Source.Refresh)
			require.Equal("source", req.Config["user.inherit"])

			if name == "restricted-device" {
				require.Contains(resp.String(), "Invalid device \"host\"")
				require.Contains(resp.String(), "Disk devices are forbidden")
				require.NotEqual("The source instance is currently offline", resp.String())
				return
			}

			require.Equal(http.StatusBadRequest, resp.Code())
			require.Equal("The source instance is currently offline", resp.String())
			require.Empty(req.Devices)
			require.NotContains(req.Devices, "root")
			require.NotContains(req.Devices, "host")

			poolName, _, _, _, poolResp := instanceFindStoragePool(ctx, copyState, targetArgs.Project, &req)
			require.Nil(poolResp)
			require.Equal(daemonTestSuiteDefaultStoragePool, poolName)
		})
	}
}

const (
	bug123PoolA   = "bug123-pool-a"
	bug123Timeout = 10 * time.Second
)

func bug123Root(pool string) api.DevicesMap {
	return api.DevicesMap{"root": {"type": "disk", "path": "/", "pool": pool}}
}

func bug123Request(name string, architecture string, pool string) api.InstancesPost {
	return api.InstancesPost{
		InstancePut: api.InstancePut{
			Architecture: architecture,
			Config:       map[string]string{},
			Devices:      bug123Root(pool),
			Profiles:     []string{},
		},
		Name: name,
		Type: api.InstanceTypeContainer,
		Source: api.InstanceSource{
			Type:         "migration",
			Mode:         "push",
			InstanceOnly: true,
			Refresh:      true,
		},
	}
}

func (s *containerTestSuite) bug123CreatePool() {
	_, err := dbStoragePoolCreateAndUpdateCache(context.Background(), s.d.State(), bug123PoolA, "", "mock", map[string]string{})
	s.Require().NoError(err)
}

func (s *containerTestSuite) bug123CreateInstance(name string, pool string, profileRoot bool) instance.Instance {
	require := s.Require()
	st := s.d.State()
	args := db.InstanceArgs{Name: name, Type: instancetype.Container}
	if !profileRoot {
		args.Devices = deviceConfig.NewDevices(bug123Root(pool))
	}

	inst, op, _, err := instance.CreateInternal(st, args, nil, true, true, false)
	require.NoError(err)
	op.Done(nil)

	err = st.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		poolID, err := tx.GetStoragePoolID(ctx, pool)
		if err != nil {
			return err
		}

		_, err = tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, name, "", db.StoragePoolVolumeTypeContainer, poolID, nil, db.StoragePoolVolumeContentTypeFS, time.Now())
		return err
	})
	require.NoError(err)

	return inst
}

func (s *containerTestSuite) bug123Architecture(inst instance.Instance) string {
	architecture, err := osarch.ArchitectureName(inst.Architecture())
	s.Require().NoError(err)
	return architecture
}

func bug123OtherArchitecture(architecture string) string {
	if architecture == "x86_64" {
		return "aarch64"
	}

	return "x86_64"
}

func (s *containerTestSuite) bug123Wait(resp response.Response) error {
	require := s.Require()
	require.Equal(http.StatusAccepted, resp.Code(), resp.String())
	op, err := operations.OperationGetInternal(resp.String())
	require.NoError(err)
	require.NoError(resp.Render(httptest.NewRecorder()))
	ctx, cancel := context.WithTimeout(context.Background(), bug123Timeout)
	defer cancel()

	return op.Wait(ctx)
}

func (s *containerTestSuite) bug123AssertPool(name string, rootPool string, volumePool string) instance.Instance {
	require := s.Require()
	st := s.d.State()
	inst, err := instance.LoadByProjectAndName(st, api.ProjectDefaultName, name)
	require.NoError(err)
	require.Equal(rootPool, inst.ExpandedDevices()["root"]["pool"])
	var pool string
	err = st.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		var err error
		pool, err = tx.GetInstancePool(ctx, api.ProjectDefaultName, name)
		return err
	})
	require.NoError(err)
	require.Equal(volumePool, pool)

	return inst
}

type bug123ReceiveResult struct {
	instanceID int
	pool       string
	args       instance.MigrateReceiveArgs
}

type bug123ReceiveInstance struct {
	instance.Instance
	received chan<- bug123ReceiveResult
}

// MigrateReceive records the real target and its pool without transferring storage.
func (d *bug123ReceiveInstance) MigrateReceive(args instance.MigrateReceiveArgs) error {
	pool, err := d.StoragePool()
	if err != nil {
		return err
	}

	select {
	case d.received <- bug123ReceiveResult{instanceID: d.ID(), pool: pool, args: args}:
		return nil
	default:
		return errors.New("unexpected duplicate migration receive")
	}
}

type bug123LockInstance struct {
	instance.Instance
	attempts *int
}

// LockExclusive marks that existing-target pool selection reached the target lock.
func (d *bug123LockInstance) LockExclusive() (*operationlock.InstanceOperation, error) {
	(*d.attempts)++
	return nil, errors.New("refresh-target-reached")
}

func bug123WrapLoad(name string, wrap func(instance.Instance) instance.Instance) func() {
	load := instance.Load
	instance.Load = func(st *state.State, args db.InstanceArgs, p api.Project) (instance.Instance, error) {
		inst, err := load(st, args, p)
		if err != nil || args.Project != api.ProjectDefaultName || args.Name != name {
			return inst, err
		}

		return wrap(inst), nil
	}

	return func() { instance.Load = load }
}

func bug123CaptureCreate(name string) (<-chan db.InstanceArgs, func()) {
	created := make(chan db.InstanceArgs, 1)
	create := instance.Create
	instance.Create = func(st *state.State, args db.InstanceArgs, p api.Project, partial bool, op *operations.Operation) (instance.Instance, revert.Hook, error) {
		if args.Project != api.ProjectDefaultName || args.Name != name {
			return create(st, args, p, partial, op)
		}

		select {
		case created <- args:
			return nil, nil, errors.New("creation-reached")
		default:
			return nil, nil, errors.New("unexpected duplicate creation")
		}
	}

	return created, func() { instance.Create = create }
}

func (s *containerTestSuite) bug123Member(st *state.State, reject bool) (*httptest.Server, <-chan api.InstancePost, func()) {
	cert := tlstest.TestingKeyPair(s.T())
	st.Endpoints = &endpoints.Endpoints{}
	st.Endpoints.NetworkUpdateCert(cert)
	st.ServerCert = func() *localtls.CertInfo { return cert }
	requests := make(chan api.InstancePost, 4)
	stop := make(chan struct{})
	upgrader := websocket.Upgrader{HandshakeTimeout: bug123Timeout}
	mux := http.NewServeMux()
	reply := func(w http.ResponseWriter, code int, body api.ResponseRaw) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(code)
		_ = json.NewEncoder(w).Encode(body)
	}

	serveWS := func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}

		defer conn.Close()
		timer := time.NewTimer(3 * bug123Timeout)
		defer timer.Stop()
		select {
		case <-stop:
			return
		case <-timer.C:
			return
		}
	}

	mux.HandleFunc("GET /1.0", func(w http.ResponseWriter, _ *http.Request) {
		reply(w, http.StatusOK, api.ResponseRaw{
			Type:       api.SyncResponse,
			Status:     api.Success.String(),
			StatusCode: int(api.Success),
			Metadata:   api.Server{ServerUntrusted: api.ServerUntrusted{APIExtensions: version.APIExtensions}},
		})
	})
	mux.HandleFunc("GET /1.0/events", serveWS)
	mux.HandleFunc("GET /1.0/operations/{id}/websocket", serveWS)
	mux.HandleFunc("POST /1.0/instances/{name}", func(w http.ResponseWriter, r *http.Request) {
		var req api.InstancePost
		err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&req)
		if err != nil {
			reply(w, http.StatusBadRequest, api.ResponseRaw{Type: api.ErrorResponse, Code: http.StatusBadRequest, Error: err.Error()})
			return
		}

		select {
		case requests <- req:
		default:
			reply(w, http.StatusInternalServerError, api.ResponseRaw{Type: api.ErrorResponse, Code: http.StatusInternalServerError, Error: "unexpected source request"})
			return
		}

		if reject {
			reply(w, http.StatusConflict, api.ResponseRaw{Type: api.ErrorResponse, Code: http.StatusConflict, Error: "copy-source-request-captured"})
			return
		}

		reply(w, http.StatusAccepted, api.ResponseRaw{
			Type:       api.AsyncResponse,
			Status:     api.OperationCreated.String(),
			StatusCode: int(api.OperationCreated),
			Operation:  "/1.0/operations/bug123-operation",
			Metadata: api.Operation{
				ID:         "bug123-operation",
				Status:     api.Running.String(),
				StatusCode: api.Running,
				Metadata:   map[string]any{api.SecretNameControl: "bug123-control", api.SecretNameFilesystem: "bug123-fs"},
			},
		})
	})
	server := httptest.NewUnstartedServer(mux)
	server.TLS = &tls.Config{Certificates: []tls.Certificate{cert.KeyPair()}}
	server.Config.ReadHeaderTimeout = bug123Timeout
	server.Config.ReadTimeout = bug123Timeout
	server.Config.WriteTimeout = bug123Timeout
	server.StartTLS()

	return server, requests, func() {
		serverCluster.EventsUpdateListeners(st, map[int64]cowsqldb.HeartbeatMember{}, bug123Inject)
		close(stop)
		server.Close()
	}
}

func bug123Inject(_ api.Event, _ events.EventSource) {}

func (s *containerTestSuite) bug123RegisterMember(st *state.State, server *httptest.Server, name string) int64 {
	require := s.Require()
	var nodeID int64
	err := st.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		var err error
		nodeID, err = tx.CreateNode(name, server.Listener.Addr().String())
		return err
	})
	require.NoError(err)
	serverCluster.EventsUpdateListeners(st, map[int64]cowsqldb.HeartbeatMember{
		nodeID: {
			ID:      nodeID,
			Name:    name,
			Address: server.Listener.Addr().String(),
			Online:  true,
		},
	}, bug123Inject)
	ctx, cancel := context.WithTimeout(context.Background(), bug123Timeout)
	defer cancel()
	require.NoError(serverCluster.EventListenerWait(ctx, server.Listener.Addr().String()))

	return nodeID
}

func (s *containerTestSuite) bug123AttachSource(st *state.State, source instance.Instance, nodeID int64) {
	err := st.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		_, err := tx.Tx().ExecContext(ctx, "UPDATE instances SET node_id=? WHERE id=?", nodeID, source.ID())
		return err
	})
	s.Require().NoError(err)
}

func bug123Pull(req *api.InstancesPost, st *state.State, server *httptest.Server) {
	req.Source.Mode = "pull"
	req.Source.Certificate = string(st.Endpoints.NetworkCert().PublicKey())
	req.Source.Operation = server.URL + "/1.0/operations/bug123-operation"
	req.Source.Websockets = map[string]string{api.SecretNameControl: "bug123-control", api.SecretNameFilesystem: "bug123-fs"}
}

// TestCopyRedirectArchitecture checks source architecture inheritance before contacting a member.
func (s *containerTestSuite) TestCopyRedirectArchitecture() {
	s.bug123CreatePool()
	parent := s.bug123CreateInstance("bug123-architecture-source", bug123PoolA, false)
	s.Require().NoError(parent.Snapshot("snap0", time.Time{}, false))
	for _, name := range []string{"instance-empty", "instance-conflicting", "snapshot-empty", "refresh-empty"} {
		s.Run(name, func() {
			require := s.Require()
			source := parent
			if name == "snapshot-empty" {
				var err error
				source, err = instance.LoadByProjectAndName(s.d.State(), api.ProjectDefaultName, parent.Name()+"/snap0")
				require.NoError(err)
				require.True(source.IsSnapshot())
			}

			targetName := "bug123-arch-" + name
			if name == "refresh-empty" {
				s.bug123CreateInstance(targetName, daemonTestSuiteDefaultStoragePool, false)
			}

			want := s.bug123Architecture(source)
			req := bug123Request(targetName, "", daemonTestSuiteDefaultStoragePool)
			req.Source.Type = "copy"
			req.Source.Source = source.Name()
			req.Source.Refresh = name == "refresh-empty"
			if name == "instance-conflicting" {
				req.Architecture = bug123OtherArchitecture(want)
			}

			st := s.d.State()
			st.ServerClustered = true
			st.ServerName = source.Location() + "-target"
			r := httptest.NewRequest(http.MethodPost, "/1.0/instances", nil)
			resp := createFromCopy(context.Background(), st, r, api.ProjectDefaultName, nil, &req)
			require.Equal(http.StatusBadRequest, resp.Code())
			require.Equal("The source instance is currently offline", resp.String())
			require.Equal("copy", req.Source.Type)
			require.Equal(want, req.Architecture)
		})
	}
}

// TestCopyRedirectAllowInconsistent checks the flag sent to the source member.
func (s *containerTestSuite) TestCopyRedirectAllowInconsistent() {
	for _, name := range []string{"enabled", "disabled"} {
		s.Run(name, func() {
			require := s.Require()
			source := s.bug123CreateInstance("bug123-flag-"+name, daemonTestSuiteDefaultStoragePool, false)
			st := s.d.State()
			server, requests, cleanup := s.bug123Member(st, true)
			defer cleanup()
			nodeID := s.bug123RegisterMember(st, server, "bug123-flag-member-"+name)
			s.bug123AttachSource(st, source, nodeID)
			req := bug123Request("bug123-flag-target-"+name, s.bug123Architecture(source), daemonTestSuiteDefaultStoragePool)
			req.Source.Type = "copy"
			req.Source.Source = source.Name()
			req.Source.Refresh = false
			req.Source.AllowInconsistent = name == "enabled"
			r := httptest.NewRequest(http.MethodPost, "/1.0/instances", nil)
			resp := clusterCopyContainerInternal(context.Background(), st, r, source, api.ProjectDefaultName, nil, &req)
			require.Equal(http.StatusConflict, resp.Code())
			require.Contains(resp.String(), "copy-source-request-captured")
			require.Len(requests, 1)
			select {
			case captured := <-requests:
				require.True(captured.Migration)
				require.False(captured.Live)
				require.True(captured.InstanceOnly)
				require.Equal(req.Devices, captured.Devices)
				require.Equal(req.Source.AllowInconsistent, captured.AllowInconsistent)
			default:
				require.FailNow("source request was not captured")
			}
		})
	}
}

// TestMigrationRefreshPool checks target pool selection and persistence for existing refreshes.
func (s *containerTestSuite) TestMigrationRefreshPool() {
	s.bug123CreatePool()
	for _, name := range []string{"redirect-local-root", "user-profile-root", "sparse-no-pool"} {
		s.Run(name, func() {
			require := s.Require()
			target := s.bug123CreateInstance("bug123-pool-"+name, daemonTestSuiteDefaultStoragePool, name == "user-profile-root")
			req := bug123Request(target.Name(), s.bug123Architecture(target), bug123PoolA)
			st := s.d.State()
			if name == "sparse-no-pool" {
				req.Profiles = []string{}
				req.Devices = api.DevicesMap{}
				attempts := 0
				restore := bug123WrapLoad(target.Name(), func(inst instance.Instance) instance.Instance {
					return &bug123LockInstance{Instance: inst, attempts: &attempts}
				})
				defer restore()
				resp := createFromMigrationSource(context.Background(), st, nil, api.ProjectDefaultName, nil, &req, true, nil)
				require.Equal(http.StatusInternalServerError, resp.Code())
				require.Contains(resp.String(), "refresh-target-reached")
				require.Equal(1, attempts)
				return
			}

			server, requests, cleanup := s.bug123Member(st, false)
			defer cleanup()
			nodeID := s.bug123RegisterMember(st, server, "bug123-member-"+name)
			received := make(chan bug123ReceiveResult, 1)
			restore := bug123WrapLoad(target.Name(), func(inst instance.Instance) instance.Instance {
				return &bug123ReceiveInstance{Instance: inst, received: received}
			})
			defer restore()
			r := httptest.NewRequest(http.MethodPost, "/1.0/instances", nil)
			var resp response.Response
			if name == "redirect-local-root" {
				source := s.bug123CreateInstance("bug123-refresh-source", bug123PoolA, false)
				s.bug123AttachSource(st, source, nodeID)
				st.ServerClustered = true
				st.ServerName = "bug123-target-member"
				req.Source.Type = "copy"
				req.Source.Source = source.Name()
				resp = createFromCopy(context.Background(), st, r, api.ProjectDefaultName, nil, &req)
				require.Len(requests, 1)
			} else {
				bug123Pull(&req, st, server)
				resp = createFromMigration(context.Background(), st, r, api.ProjectDefaultName, nil, &req)
			}

			require.NoError(s.bug123Wait(resp))
			require.Len(received, 1)
			select {
			case result := <-received:
				require.Equal(target.ID(), result.instanceID)
				require.Equal(daemonTestSuiteDefaultStoragePool, result.pool)
				require.True(result.args.Refresh)
				require.Equal(daemonTestSuiteDefaultStoragePool, result.args.StoragePool)
			default:
				require.FailNow("migration receive was not called")
			}

			reloaded := s.bug123AssertPool(target.Name(), daemonTestSuiteDefaultStoragePool, daemonTestSuiteDefaultStoragePool)
			if name == "user-profile-root" {
				require.NotContains(reloaded.LocalDevices(), "root")
			}
		})
	}
}

// TestMigrationRefreshPoolControls checks moves, missing targets and the plain copy path.
func (s *containerTestSuite) TestMigrationRefreshPoolControls() {
	s.bug123CreatePool()
	for _, name := range []string{"same-name-move", "missing-target", "plain-copy"} {
		s.Run(name, func() {
			require := s.Require()
			st := s.d.State()
			architecture, err := osarch.ArchitectureName(st.OS.Architectures[0])
			require.NoError(err)
			req := bug123Request("bug123-control-"+name, architecture, bug123PoolA)
			r := httptest.NewRequest(http.MethodPost, "/1.0/instances", nil)
			if name == "same-name-move" {
				target := s.bug123CreateInstance(req.Name, daemonTestSuiteDefaultStoragePool, false)
				server, _, cleanup := s.bug123Member(st, false)
				defer cleanup()
				s.bug123RegisterMember(st, server, "bug123-move-member")
				received := make(chan bug123ReceiveResult, 1)
				restore := bug123WrapLoad(target.Name(), func(inst instance.Instance) instance.Instance {
					return &bug123ReceiveInstance{Instance: inst, received: received}
				})
				defer restore()
				bug123Pull(&req, st, server)
				req.Source.Refresh = false
				req.Source.Source = req.Name
				r.Header.Set("User-Agent", clusterRequest.UserAgentNotifier)
				r = r.WithContext(context.WithValue(r.Context(), request.CtxForwardedProtocol, ""))
				resp := createFromMigration(context.Background(), st, r, api.ProjectDefaultName, nil, &req)
				require.NoError(s.bug123Wait(resp))
				require.Len(received, 1)
				select {
				case result := <-received:
					require.Equal(req.Name, result.args.ClusterMoveSourceName)
					require.Equal(bug123PoolA, result.args.StoragePool)
					require.False(result.args.Refresh)
				default:
					require.FailNow("migration receive was not called")
				}

				s.bug123AssertPool(req.Name, bug123PoolA, daemonTestSuiteDefaultStoragePool)
				return
			}

			var source instance.Instance
			if name == "plain-copy" {
				source = s.bug123CreateInstance("bug123-plain-source", bug123PoolA, false)
				req.Architecture = bug123OtherArchitecture(s.bug123Architecture(source))
				req.Source.Type = "copy"
				req.Source.Source = source.Name()
				req.Source.Refresh = false
				st.ServerClustered = false
			}

			created, restore := bug123CaptureCreate(req.Name)
			defer restore()
			if name == "plain-copy" {
				resp := createFromCopy(context.Background(), st, r, api.ProjectDefaultName, nil, &req)
				err = s.bug123Wait(resp)
				require.Error(err)
				require.Contains(err.Error(), "creation-reached")
			} else {
				resp := createFromMigrationSource(context.Background(), st, nil, api.ProjectDefaultName, nil, &req, true, nil)
				require.Equal(http.StatusInternalServerError, resp.Code())
				require.Contains(resp.String(), "creation-reached")
				require.False(req.Source.Refresh)
			}

			require.Len(created, 1)
			select {
			case args := <-created:
				require.Equal(bug123PoolA, args.Devices["root"]["pool"])
				if name == "plain-copy" {
					require.Equal(source.Architecture(), args.Architecture)
				}

			default:
				require.FailNow("creation was not reached")
			}
		})
	}
}
