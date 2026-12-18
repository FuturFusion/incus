package main

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	clusterConfig "github.com/lxc/incus/v7/internal/server/cluster/config"
	"github.com/lxc/incus/v7/internal/server/db"
	dbCluster "github.com/lxc/incus/v7/internal/server/db/cluster"
	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/internal/server/endpoints"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/state"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/logger"
	localtls "github.com/lxc/incus/v7/shared/tls"
	"github.com/lxc/incus/v7/shared/tls/tlstest"
)

// rebalanceRefusalTestInstance is a live-migratable VM that records its volatile writes.
type rebalanceRefusalTestInstance struct {
	instance.Instance

	name           string
	project        api.Project
	config         map[string]string
	volatileWrites []map[string]string
}

// CanMigrate allows live migration.
func (i *rebalanceRefusalTestInstance) CanMigrate() string {
	return "live-migrate"
}

// LocalConfig returns the instance configuration.
func (i *rebalanceRefusalTestInstance) LocalConfig() map[string]string {
	return i.config
}

// Project returns the instance project.
func (i *rebalanceRefusalTestInstance) Project() api.Project {
	return i.project
}

// Name returns the instance name.
func (i *rebalanceRefusalTestInstance) Name() string {
	return i.name
}

// ExpandedConfig returns the instance configuration.
func (i *rebalanceRefusalTestInstance) ExpandedConfig() map[string]string {
	return i.config
}

// ExpandedDevices returns no devices.
func (i *rebalanceRefusalTestInstance) ExpandedDevices() deviceConfig.Devices {
	return deviceConfig.Devices{}
}

// Type returns the VM type.
func (i *rebalanceRefusalTestInstance) Type() instancetype.Type {
	return instancetype.VM
}

// VolatileSet records the volatile keys written.
func (i *rebalanceRefusalTestInstance) VolatileSet(values map[string]string) error {
	i.volatileWrites = append(i.volatileWrites, maps.Clone(values))
	maps.Copy(i.config, values)
	return nil
}

// rebalanceRefusalTestLogger records warnings and passes every message on.
type rebalanceRefusalTestLogger struct {
	logger.Logger

	recordWarn func(string, ...logger.Ctx)
}

// Warn records the warning before passing it on.
func (l *rebalanceRefusalTestLogger) Warn(message string, args ...logger.Ctx) {
	l.recordWarn(message, args...)
	l.Logger.Warn(message, args...)
}

// TestClusterRebalanceServersMigrationRefusal checks that a refused move skips the instance and other failures end the run.
func TestClusterRebalanceServersMigrationRefusal(t *testing.T) {
	const skipMessage = "Skipping instance during cluster rebalancing because its move was refused"

	type warningRecord struct {
		message string
		context logger.Ctx
	}

	tests := []struct {
		name           string
		postStatus     int
		waitStatus     int
		operationError bool
		cause          string
		wantError      string
		wantStatus     int
		wantPosts      []string
		wantWaits      []string
	}{
		{
			name:       "backup_refusal",
			postStatus: http.StatusBadRequest,
			cause:      "Instances with backups cannot be moved",
			wantPosts:  []string{"a", "b"},
			wantWaits:  []string{"b"},
		},
		{
			name:       "other_bad_request",
			postStatus: http.StatusBadRequest,
			cause:      "Failed instance placement scriptlet: injected relocation refusal",
			wantPosts:  []string{"a", "b"},
			wantWaits:  []string{"b"},
		},
		{
			name:       "forbidden",
			postStatus: http.StatusForbidden,
			cause:      "Injected targeting refusal",
			wantError:  "Migration API failure",
			wantStatus: http.StatusForbidden,
			wantPosts:  []string{"a"},
		},
		{
			name:       "server_error",
			postStatus: http.StatusInternalServerError,
			cause:      "Injected source failure",
			wantError:  "Migration API failure",
			wantStatus: http.StatusInternalServerError,
			wantPosts:  []string{"a"},
		},
		{
			name:           "busy_backup_operation",
			operationError: true,
			cause:          "Failed reserving cross-member instance move: Instance is busy creating backups",
			wantPosts:      []string{"a", "b"},
			wantWaits:      []string{"a", "b"},
		},
		{
			name:           "busy_move_operation",
			operationError: true,
			cause:          "Failed reserving cross-member instance move: Instance is already being moved to another cluster member",
			wantPosts:      []string{"a", "b"},
			wantWaits:      []string{"a", "b"},
		},
		{
			name:           "operation_failure",
			operationError: true,
			cause:          "Injected migration failure",
			wantError:      "Failed to wait for migration to finish",
			wantPosts:      []string{"a"},
			wantWaits:      []string{"a"},
		},
		{
			name:       "wait_bad_request",
			waitStatus: http.StatusBadRequest,
			cause:      "Injected wait request failure",
			wantError:  "Failed to wait for migration to finish",
			wantStatus: http.StatusBadRequest,
			wantPosts:  []string{"a"},
			wantWaits:  []string{"a"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s, cleanup := state.NewTestState(t)
			t.Cleanup(cleanup)

			instances := map[string]*rebalanceRefusalTestInstance{}
			for _, name := range []string{"a", "b"} {
				instances[name] = &rebalanceRefusalTestInstance{
					name:    name,
					project: api.Project{Name: api.ProjectDefaultName},
					config:  map[string]string{"limits.cpu": "2", "limits.memory": "2GiB"},
				}
			}

			ctx := context.Background()
			err := s.DB.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
				for _, name := range []string{"a", "b"} {
					_, err := dbCluster.CreateInstance(ctx, tx.Tx(), dbCluster.Instance{Project: api.ProjectDefaultName, Name: name, Node: "none", Type: instancetype.VM, Architecture: 1, CreationDate: time.Now()})
					if err != nil {
						return err
					}
				}

				var err error
				s.GlobalConfig, err = clusterConfig.Load(ctx, tx)
				return err
			})
			require.NoError(t, err)

			load := instance.Load
			instance.Load = func(_ *state.State, args db.InstanceArgs, _ api.Project) (instance.Instance, error) {
				inst, ok := instances[args.Name]
				if !ok {
					return nil, fmt.Errorf("unexpected instance %q", args.Name)
				}

				return inst, nil
			}

			t.Cleanup(func() {
				instance.Load = load
			})

			cert := tlstest.TestingKeyPair(t)
			s.Endpoints = &endpoints.Endpoints{}
			s.Endpoints.NetworkUpdateCert(cert)
			s.ServerCert = func() *localtls.CertInfo { return cert }

			var recordMu sync.Mutex
			var posted []string
			var waited []string
			reply := func(w http.ResponseWriter, status int, resp api.ResponseRaw) {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(status)
				err := json.NewEncoder(w).Encode(resp)
				assert.NoError(t, err)
			}

			mux := http.NewServeMux()
			mux.HandleFunc("POST /1.0/instances/{name}", func(w http.ResponseWriter, r *http.Request) {
				name := r.PathValue("name")
				recordMu.Lock()
				posted = append(posted, name)
				recordMu.Unlock()

				assert.Equal(t, api.ProjectDefaultName, r.URL.Query().Get("project"))
				assert.Equal(t, "B", r.URL.Query().Get("target"))
				var request api.InstancePost
				err := json.NewDecoder(r.Body).Decode(&request)
				if !assert.NoError(t, err) {
					w.WriteHeader(http.StatusBadRequest)
					return
				}

				assert.True(t, request.Migration)
				assert.True(t, request.Live)
				if name == "a" && tt.postStatus != 0 {
					reply(w, tt.postStatus, api.ResponseRaw{Type: api.ErrorResponse, Error: tt.cause, Code: tt.postStatus})
					return
				}

				op := api.Operation{ID: name, Status: api.Running.String(), StatusCode: api.Running}
				reply(w, http.StatusAccepted, api.ResponseRaw{Type: api.AsyncResponse, Status: api.OperationCreated.String(), StatusCode: int(api.OperationCreated), Operation: "/1.0/operations/" + name, Metadata: op})
			})

			getOperation := func(w http.ResponseWriter, r *http.Request) {
				id := r.PathValue("id")
				isWait := r.URL.Path == "/1.0/operations/"+id+"/wait"
				if isWait {
					recordMu.Lock()
					waited = append(waited, id)
					recordMu.Unlock()
					if id == "a" && tt.waitStatus != 0 {
						reply(w, tt.waitStatus, api.ResponseRaw{Type: api.ErrorResponse, Error: tt.cause, Code: tt.waitStatus})
						return
					}
				}

				op := api.Operation{ID: id, Status: api.Running.String(), StatusCode: api.Running}
				if isWait {
					op.Status = api.Success.String()
					op.StatusCode = api.Success
					if id == "a" && tt.operationError {
						op.Status = api.Failure.String()
						op.StatusCode = api.Failure
						op.Err = tt.cause
					}
				}

				reply(w, http.StatusOK, api.ResponseRaw{Type: api.SyncResponse, Status: api.Success.String(), StatusCode: int(api.Success), Metadata: op})
			}

			mux.HandleFunc("GET /1.0/operations/{id}", getOperation)
			mux.HandleFunc("GET /1.0/operations/{id}/wait", getOperation)
			server := httptest.NewUnstartedServer(mux)
			server.TLS = &tls.Config{Certificates: []tls.Certificate{cert.KeyPair()}}
			server.StartTLS()
			t.Cleanup(server.Close)

			var warningMu sync.Mutex
			var warnings []warningRecord
			log := logger.Log
			logger.Log = &rebalanceRefusalTestLogger{
				Logger: log,
				recordWarn: func(message string, args ...logger.Ctx) {
					fields := logger.Ctx{}
					for _, arg := range args {
						maps.Copy(fields, arg)
					}

					warningMu.Lock()
					warnings = append(warnings, warningRecord{message: message, context: fields})
					warningMu.Unlock()
				},
			}

			t.Cleanup(func() {
				logger.Log = log
			})

			// The target scores 35 for one VM and 50 for two, against a midpoint of 40.
			src := &ServerScore{NodeInfo: db.NodeInfo{Name: "none", Address: server.Listener.Addr().String()}, Score: 60}
			dst := &ServerScore{NodeInfo: db.NodeInfo{Name: "B"}, Score: 20, Resources: &api.Resources{}}
			dst.Resources.Memory.Total = 10 << 30
			dst.Resources.Memory.Used = 2 << 30
			dst.Resources.CPU.Total = 20
			dst.Resources.Load.Average1Min = 4

			startedAt := time.Now().Unix()
			n, err := clusterRebalanceServers(ctx, s, src, []*ServerScore{dst}, "", 1)
			finishedAt := time.Now().Unix()
			if tt.wantError == "" {
				require.NoError(t, err)
				require.Equal(t, int64(1), n)
			} else {
				require.Equal(t, int64(-1), n)
				require.ErrorContains(t, err, tt.wantError)
				require.ErrorContains(t, err, tt.cause)
				if tt.wantStatus != 0 {
					require.True(t, api.StatusErrorCheck(err, tt.wantStatus))
				}
			}

			recordMu.Lock()
			gotPosts := slices.Clone(posted)
			gotWaits := slices.Clone(waited)
			recordMu.Unlock()
			require.Equal(t, tt.wantPosts, gotPosts)
			require.Equal(t, tt.wantWaits, gotWaits)
			require.Empty(t, instances["a"].volatileWrites)

			var skipWarnings []warningRecord
			warningMu.Lock()
			for _, warning := range warnings {
				if warning.message == skipMessage {
					skipWarnings = append(skipWarnings, warning)
				}
			}

			warningMu.Unlock()
			if tt.wantError == "" {
				require.Len(t, instances["b"].volatileWrites, 1)
				values := instances["b"].volatileWrites[0]
				require.Len(t, values, 1)
				require.NotEmpty(t, values["volatile.rebalance.last_move"])
				lastMove, err := strconv.ParseInt(values["volatile.rebalance.last_move"], 10, 64)
				require.NoError(t, err)
				require.GreaterOrEqual(t, lastMove, startedAt)
				require.LessOrEqual(t, lastMove, finishedAt)

				require.Len(t, skipWarnings, 1)
				fields := skipWarnings[0].context
				require.Equal(t, api.ProjectDefaultName, fields["project"])
				require.Equal(t, "a", fields["instance"])
				require.Equal(t, src.NodeInfo.Name, fields["source"])
				require.Equal(t, dst.NodeInfo.Name, fields["target"])
				warningErr, ok := fields["err"].(error)
				require.True(t, ok)
				require.ErrorContains(t, warningErr, tt.cause)
			} else {
				require.Empty(t, instances["b"].volatileWrites)
				require.Empty(t, skipWarnings)
			}
		})
	}
}

// TestClusterRebalanceServersProjectRestrictions checks that automatic moves respect project group restrictions.
func TestClusterRebalanceServersProjectRestrictions(t *testing.T) {
	type moveRecord struct {
		name      string
		project   string
		target    string
		migration bool
		live      bool
	}

	tests := []struct {
		name         string
		config       map[string]string
		groups       []string
		wantMigrated int64
	}{
		{
			name:         "default_block_no_groups",
			config:       map[string]string{"restricted": "true"},
			wantMigrated: 1,
		},
		{
			name: "explicit_block_allowed_group",
			config: map[string]string{
				"restricted":                "true",
				"restricted.cluster.target": "block",
				"restricted.cluster.groups": "allowed",
			},
			groups:       []string{"other", "allowed"},
			wantMigrated: 1,
		},
		{
			name: "default_block_no_allowed_member",
			config: map[string]string{
				"restricted":                "true",
				"restricted.cluster.groups": "allowed",
			},
			groups:       []string{"other"},
			wantMigrated: 0,
		},
		{
			name: "target_allow_groups_enforced",
			config: map[string]string{
				"restricted":                "true",
				"restricted.cluster.target": "allow",
				"restricted.cluster.groups": "allowed",
			},
			groups:       []string{"other"},
			wantMigrated: 0,
		},
		{
			name: "unrestricted_stored_groups",
			config: map[string]string{
				"restricted":                "false",
				"restricted.cluster.target": "block",
				"restricted.cluster.groups": "allowed",
			},
			groups:       []string{"other"},
			wantMigrated: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s, cleanup := state.NewTestState(t)
			t.Cleanup(cleanup)

			inst := &rebalanceRefusalTestInstance{
				name:    "a",
				project: api.Project{Name: "p"},
				config:  map[string]string{"limits.cpu": "2", "limits.memory": "2GiB"},
			}

			ctx := context.Background()
			err := s.DB.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
				pid, err := dbCluster.CreateProject(ctx, tx.Tx(), dbCluster.Project{Name: "p"})
				if err != nil {
					return err
				}

				err = dbCluster.CreateProjectConfig(ctx, tx.Tx(), pid, tt.config)
				if err != nil {
					return err
				}

				_, err = dbCluster.CreateInstance(ctx, tx.Tx(), dbCluster.Instance{Project: "p", Name: "a", Node: "none", Type: instancetype.VM, Architecture: 1, CreationDate: time.Now()})
				if err != nil {
					return err
				}

				s.GlobalConfig, err = clusterConfig.Load(ctx, tx)
				return err
			})
			require.NoError(t, err)

			load := instance.Load
			instance.Load = func(_ *state.State, args db.InstanceArgs, _ api.Project) (instance.Instance, error) {
				if args.Name != inst.name {
					return nil, fmt.Errorf("unexpected instance %q", args.Name)
				}

				return inst, nil
			}

			t.Cleanup(func() {
				instance.Load = load
			})

			cert := tlstest.TestingKeyPair(t)
			s.Endpoints = &endpoints.Endpoints{}
			s.Endpoints.NetworkUpdateCert(cert)
			s.ServerCert = func() *localtls.CertInfo { return cert }

			var recordMu sync.Mutex
			var posted []moveRecord
			reply := func(w http.ResponseWriter, status int, resp api.ResponseRaw) {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(status)
				err := json.NewEncoder(w).Encode(resp)
				assert.NoError(t, err)
			}

			mux := http.NewServeMux()
			mux.HandleFunc("POST /1.0/instances/{name}", func(w http.ResponseWriter, r *http.Request) {
				var request api.InstancePost
				err := json.NewDecoder(r.Body).Decode(&request)
				if !assert.NoError(t, err) {
					w.WriteHeader(http.StatusBadRequest)
					return
				}

				name := r.PathValue("name")
				recordMu.Lock()
				posted = append(posted, moveRecord{
					name:      name,
					project:   r.URL.Query().Get("project"),
					target:    r.URL.Query().Get("target"),
					migration: request.Migration,
					live:      request.Live,
				})
				recordMu.Unlock()

				op := api.Operation{ID: name, Status: api.Running.String(), StatusCode: api.Running}
				reply(w, http.StatusAccepted, api.ResponseRaw{Type: api.AsyncResponse, Status: api.OperationCreated.String(), StatusCode: int(api.OperationCreated), Operation: "/1.0/operations/" + name, Metadata: op})
			})

			getOperation := func(w http.ResponseWriter, r *http.Request) {
				id := r.PathValue("id")
				op := api.Operation{ID: id, Status: api.Running.String(), StatusCode: api.Running}
				if r.URL.Path == "/1.0/operations/"+id+"/wait" {
					op.Status = api.Success.String()
					op.StatusCode = api.Success
				}

				reply(w, http.StatusOK, api.ResponseRaw{Type: api.SyncResponse, Status: api.Success.String(), StatusCode: int(api.Success), Metadata: op})
			}

			mux.HandleFunc("GET /1.0/operations/{id}", getOperation)
			mux.HandleFunc("GET /1.0/operations/{id}/wait", getOperation)
			server := httptest.NewUnstartedServer(mux)
			server.TLS = &tls.Config{Certificates: []tls.Certificate{cert.KeyPair()}}
			server.StartTLS()
			t.Cleanup(server.Close)

			src := &ServerScore{NodeInfo: db.NodeInfo{Name: "none", Address: server.Listener.Addr().String()}, Score: 60}
			dst := &ServerScore{NodeInfo: db.NodeInfo{Name: "B", Groups: tt.groups}, Score: 20, Resources: &api.Resources{}}
			dst.Resources.Memory.Total = 10 << 30
			dst.Resources.Memory.Used = 2 << 30
			dst.Resources.CPU.Total = 20
			dst.Resources.Load.Average1Min = 4

			startedAt := time.Now().Unix()
			n, err := func() (n int64, err error) {
				defer func() {
					panicValue := recover()
					if panicValue != nil {
						err = fmt.Errorf("clusterRebalanceServers panicked: %v", panicValue)
					}
				}()

				return clusterRebalanceServers(ctx, s, src, []*ServerScore{dst}, "", 1)
			}()
			require.NoError(t, err)
			finishedAt := time.Now().Unix()
			require.Equal(t, tt.wantMigrated, n)

			recordMu.Lock()
			gotPosts := slices.Clone(posted)
			recordMu.Unlock()
			if tt.wantMigrated == 0 {
				require.Empty(t, gotPosts)
				require.Empty(t, inst.volatileWrites)
				return
			}

			require.Equal(t, []moveRecord{
				{
					name:      "a",
					project:   "p",
					target:    "B",
					migration: true,
					live:      true,
				},
			}, gotPosts)
			require.Len(t, inst.volatileWrites, 1)
			values := inst.volatileWrites[0]
			require.Len(t, values, 1)
			require.NotEmpty(t, values["volatile.rebalance.last_move"])
			lastMove, err := strconv.ParseInt(values["volatile.rebalance.last_move"], 10, 64)
			require.NoError(t, err)
			require.GreaterOrEqual(t, lastMove, startedAt)
			require.LessOrEqual(t, lastMove, finishedAt)
		})
	}
}
