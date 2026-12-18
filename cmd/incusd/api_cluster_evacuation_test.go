package main

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	clusterConfig "github.com/lxc/incus/v7/internal/server/cluster/config"
	"github.com/lxc/incus/v7/internal/server/db"
	dbCluster "github.com/lxc/incus/v7/internal/server/db/cluster"
	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/internal/server/endpoints"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/state"
	"github.com/lxc/incus/v7/shared/api"
	localtls "github.com/lxc/incus/v7/shared/tls"
	"github.com/lxc/incus/v7/shared/tls/tlstest"
)

const restoreTestPower = "volatile.last_state.power"

// restoreTestRecord stands for the database record of the instance and the member holding it.
type restoreTestRecord struct {
	mu sync.Mutex

	status api.StatusCode
	config map[string]string

	volatileErr error
	migrateErr  string
	startErr    error

	stops      int
	writes     int
	migrations int
	request    api.InstancePost
	target     string
	movePower  string
	starts     []bool
	startPower string
	update     map[string]string
}

// restoreTestInstance is an instance whose state lives in a restoreTestRecord.
type restoreTestInstance struct {
	instance.Instance

	record    *restoreTestRecord
	location  string
	migration string
	config    map[string]string
}

// Name returns the instance name.
func (i *restoreTestInstance) Name() string { return "c1" }

// Project returns the instance project.
func (i *restoreTestInstance) Project() api.Project { return api.Project{Name: api.ProjectDefaultName} }

// Location returns the member the instance was loaded on.
func (i *restoreTestInstance) Location() string { return i.location }

// CanMigrate returns the configured migration action.
func (i *restoreTestInstance) CanMigrate() string { return i.migration }

// LocalConfig returns the config the instance was loaded with.
func (i *restoreTestInstance) LocalConfig() map[string]string { return i.config }

// ExpandedConfig returns the config the instance was loaded with.
func (i *restoreTestInstance) ExpandedConfig() map[string]string { return i.config }

// LocalDevices returns no devices.
func (i *restoreTestInstance) LocalDevices() deviceConfig.Devices { return deviceConfig.Devices{} }

// ID returns no database ID, which skips the forced stop warnings.
func (i *restoreTestInstance) ID() int { return 0 }

// Architecture returns no architecture.
func (i *restoreTestInstance) Architecture() int { return 0 }

// Description returns no description.
func (i *restoreTestInstance) Description() string { return "" }

// IsEphemeral returns false.
func (i *restoreTestInstance) IsEphemeral() bool { return false }

// Profiles returns no profiles.
func (i *restoreTestInstance) Profiles() []api.Profile { return nil }

// ExpiryDate returns no expiry date.
func (i *restoreTestInstance) ExpiryDate() time.Time { return time.Time{} }

// VolatileSet writes the keys to the record unless set to fail.
func (i *restoreTestInstance) VolatileSet(changes map[string]string) error {
	i.record.mu.Lock()
	defer i.record.mu.Unlock()

	i.record.writes++
	if i.record.volatileErr != nil {
		return i.record.volatileErr
	}

	maps.Copy(i.record.config, changes)

	return nil
}

// Update replaces the config of the record.
func (i *restoreTestInstance) Update(args db.InstanceArgs, _ bool) error {
	i.record.mu.Lock()
	defer i.record.mu.Unlock()

	i.record.config = maps.Clone(args.Config)
	i.record.update = maps.Clone(args.Config)

	return nil
}

// Start records the call and, unless set to fail, the power state of a started instance.
func (i *restoreTestInstance) Start(stateful bool) error {
	i.record.mu.Lock()
	defer i.record.mu.Unlock()

	i.record.starts = append(i.record.starts, stateful)
	i.record.startPower = i.record.config[restoreTestPower]
	if i.record.startErr != nil {
		return i.record.startErr
	}

	i.record.config[restoreTestPower] = instance.PowerStateRunning

	return nil
}

// restoreTestReply writes an API response.
func restoreTestReply(w http.ResponseWriter, code int, resp api.ResponseRaw) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(resp)
}

// restoreTestOperation returns an operation that already completed, failed if opErr is set.
func restoreTestOperation(id string, opErr string) api.Operation {
	op := api.Operation{ID: id, Status: api.Success.String(), StatusCode: api.Success}
	if opErr != "" {
		op.Status = api.Failure.String()
		op.StatusCode = api.Failure
		op.Err = opErr
	}

	return op
}

// restoreTestMember serves the API of the member holding the instance.
func restoreTestMember(record *restoreTestRecord, cert *localtls.CertInfo) *httptest.Server {
	upgrader := websocket.Upgrader{}
	mux := http.NewServeMux()

	mux.HandleFunc("/1.0/events", func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}

		defer conn.Close()
		for {
			_, _, err := conn.ReadMessage()
			if err != nil {
				return
			}
		}
	})

	mux.HandleFunc("/1.0/instances/c1", func(w http.ResponseWriter, r *http.Request) {
		record.mu.Lock()
		defer record.mu.Unlock()

		if r.Method == http.MethodGet {
			inst := api.Instance{Name: "c1", Status: record.status.String(), StatusCode: record.status, Location: "B"}
			inst.Config = maps.Clone(record.config)
			restoreTestReply(w, http.StatusOK, api.ResponseRaw{Type: api.SyncResponse, Status: api.Success.String(), StatusCode: int(api.Success), Metadata: inst})
			return
		}

		record.migrations++
		record.target = r.URL.Query().Get("target")
		record.movePower = record.config[restoreTestPower]
		_ = json.NewDecoder(r.Body).Decode(&record.request)
		restoreTestReply(w, http.StatusAccepted, api.ResponseRaw{Type: api.AsyncResponse, Status: api.OperationCreated.String(), StatusCode: int(api.OperationCreated), Operation: "/1.0/operations/migrate", Metadata: restoreTestOperation("migrate", record.migrateErr)})
	})

	// A stop runs the stop hook, which records the instance as stopped.
	mux.HandleFunc("/1.0/instances/c1/state", func(w http.ResponseWriter, r *http.Request) {
		record.mu.Lock()
		defer record.mu.Unlock()

		record.stops++
		record.status = api.Stopped
		record.config[restoreTestPower] = instance.PowerStateStopped
		restoreTestReply(w, http.StatusAccepted, api.ResponseRaw{Type: api.AsyncResponse, Status: api.OperationCreated.String(), StatusCode: int(api.OperationCreated), Operation: "/1.0/operations/stop", Metadata: restoreTestOperation("stop", "")})
	})

	// Operations get read back directly or through their wait endpoint.
	getOperation := func(w http.ResponseWriter, r *http.Request) {
		record.mu.Lock()
		defer record.mu.Unlock()

		opErr := ""
		if r.PathValue("id") == "migrate" {
			opErr = record.migrateErr
		}

		restoreTestReply(w, http.StatusOK, api.ResponseRaw{Type: api.SyncResponse, Status: api.Success.String(), StatusCode: int(api.Success), Metadata: restoreTestOperation(r.PathValue("id"), opErr)})
	}

	mux.HandleFunc("/1.0/operations/{id}", getOperation)
	mux.HandleFunc("/1.0/operations/{id}/wait", getOperation)

	server := httptest.NewUnstartedServer(mux)
	server.TLS = &tls.Config{Certificates: []tls.Certificate{cert.KeyPair()}}
	server.StartTLS()

	return server
}

// evacuationBackupTestInstance records the actions taken while evacuating one instance.
type evacuationBackupTestInstance struct {
	instance.Instance

	name      string
	action    string
	running   bool
	hasBackup bool
	config    map[string]string
	stops     int
	moves     int
	target    string
}

// Name returns the instance name.
func (i *evacuationBackupTestInstance) Name() string { return i.name }

// Project returns the instance project.
func (i *evacuationBackupTestInstance) Project() api.Project {
	return api.Project{Name: api.ProjectDefaultName}
}

// Location returns the source member.
func (i *evacuationBackupTestInstance) Location() string { return "none" }

// IsRunning returns the recorded running state.
func (i *evacuationBackupTestInstance) IsRunning() bool { return i.running }

// Architecture returns an architecture supported by the target.
func (i *evacuationBackupTestInstance) Architecture() int { return 1 }

// CanMigrate returns the configured evacuation action.
func (i *evacuationBackupTestInstance) CanMigrate() string { return i.action }

// LocalConfig returns the instance configuration.
func (i *evacuationBackupTestInstance) LocalConfig() map[string]string { return i.config }

// ExpandedConfig returns the instance configuration.
func (i *evacuationBackupTestInstance) ExpandedConfig() map[string]string { return i.config }

// VolatileSet records volatile configuration changes.
func (i *evacuationBackupTestInstance) VolatileSet(changes map[string]string) error {
	maps.Copy(i.config, changes)
	return nil
}

// ForEachDependentDiskType has no dependent volumes to visit.
func (i *evacuationBackupTestInstance) ForEachDependentDiskType(_ func(deviceConfig.DeviceNamed) error) error {
	return nil
}

// TestEvacuateProjectInstancesStoredBackups checks that an evacuation leaves the instances with stored backups as they are and still moves the others.
func TestEvacuateProjectInstancesStoredBackups(t *testing.T) {
	for _, tt := range []struct {
		name     string
		mode     string
		ordered  bool
		queryErr bool
	}{
		{name: "concurrent"},
		{name: "ordered", mode: "auto", ordered: true},
		{name: "query_failure", queryErr: true},
		{name: "heal", mode: "heal"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			s, cleanup := state.NewTestState(t)
			defer cleanup()

			candidates := []*evacuationBackupTestInstance{
				{name: "stopped", action: "migrate", hasBackup: true},
				{name: "cold", action: "migrate", running: true, hasBackup: true},
				{name: "live", action: "live-migrate", running: true, hasBackup: true},
				{name: "refresh", action: "refresh-migrate", running: true, hasBackup: true},
				{name: "eligible", action: "migrate", running: true},
				{name: "stop", action: "stop", running: true, hasBackup: true},
			}

			if tt.queryErr {
				candidates = []*evacuationBackupTestInstance{candidates[1], candidates[5]}
			} else if tt.mode == "heal" {
				candidates = []*evacuationBackupTestInstance{candidates[1]}
			} else if tt.ordered {
				candidates = append(candidates, &evacuationBackupTestInstance{name: "failing", action: "migrate", running: true})
			}

			byName := make(map[string]*evacuationBackupTestInstance, len(candidates))
			runningBefore := make(map[string]bool, len(candidates))
			instances := make([]instance.Instance, 0, len(candidates))
			for _, inst := range candidates {
				inst.config = map[string]string{}
				byName[inst.name] = inst
				runningBefore[inst.name] = inst.running
				instances = append(instances, inst)
			}

			if tt.ordered {
				byName["eligible"].config["boot.stop.priority"] = "1"
			}

			err := s.DB.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
				var err error
				s.GlobalConfig, err = clusterConfig.Load(ctx, tx)
				if err != nil {
					return err
				}

				err = tx.UpdateNodeStatus(1, db.ClusterMemberStateEvacuating)
				if err != nil {
					return err
				}

				_, err = tx.CreateNode("B", "10.0.0.2:8443")
				if err != nil {
					return err
				}

				err = tx.SetNodeHeartbeat("10.0.0.2:8443", time.Now())
				if err != nil {
					return err
				}

				for _, inst := range candidates {
					id, err := dbCluster.CreateInstance(ctx, tx.Tx(), dbCluster.Instance{Project: api.ProjectDefaultName, Name: inst.name, Node: "none", Type: instancetype.Container, Architecture: 1, CreationDate: time.Now()})
					if err != nil {
						return err
					}

					if inst.hasBackup {
						err = tx.CreateInstanceBackup(ctx, db.InstanceBackup{Name: inst.name + "/b1", InstanceID: int(id), CreationDate: time.Now()})
						if err != nil {
							return err
						}
					}
				}

				if tt.queryErr {
					_, err = tx.Tx().ExecContext(ctx, "DROP TABLE instances_backups")
					if err != nil {
						return err
					}
				}

				return nil
			})
			require.NoError(t, err)

			load := instance.Load
			instance.Load = func(_ *state.State, args db.InstanceArgs, _ api.Project) (instance.Instance, error) {
				inst, ok := byName[args.Name]
				if !ok {
					return nil, fmt.Errorf("Unexpected instance reload %q", args.Name)
				}

				return inst, nil
			}

			defer func() { instance.Load = load }()

			opts := evacuateOpts{
				s:             s,
				mode:          tt.mode,
				srcMemberName: "none",
				stopInstance: func(_ *state.State, inst instance.Instance, _ string) error {
					current := byName[inst.Name()]
					current.stops++
					current.running = false
					return nil
				},
				migrateInstance: func(_ context.Context, _ *state.State, inst instance.Instance, _ *db.NodeInfo, target *db.NodeInfo, _ string, _ bool, _ *operations.Operation) (bool, error) {
					current := byName[inst.Name()]
					current.moves++
					current.target = target.Name
					if current.name == "failing" {
						return false, errors.New("Injected migration failure")
					}

					return false, nil
				},
				op: &operations.Operation{},
			}

			if tt.mode == "heal" {
				opts.stopInstance = nil
			}

			err = evacuateProjectInstances(ctx, newInstanceLimiter(2), instances, opts)
			if tt.mode == "heal" {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
			}

			for _, inst := range candidates {
				if inst.action == "stop" {
					assert.Equal(t, 1, inst.stops, inst.name)
					assert.Zero(t, inst.moves, inst.name)
					assert.False(t, inst.running, inst.name)
					assert.Empty(t, inst.config["volatile.evacuate.origin"], inst.name)
					continue
				}

				if tt.mode != "heal" && (inst.hasBackup || tt.queryErr) {
					assert.Zero(t, inst.stops, inst.name)
					assert.Zero(t, inst.moves, inst.name)
					assert.Equal(t, runningBefore[inst.name], inst.running, inst.name)
					assert.Empty(t, inst.config["volatile.evacuate.origin"], inst.name)
					assert.ErrorContains(t, err, fmt.Sprintf("instance %q in project %q", inst.name, api.ProjectDefaultName))
					if tt.queryErr {
						assert.ErrorContains(t, err, "failed listing its stored backups")
					} else {
						assert.ErrorContains(t, err, "it has stored backups (b1)")
					}

					continue
				}

				wantStops := 1
				if tt.mode == "heal" {
					wantStops = 0
				}

				assert.Equal(t, wantStops, inst.stops, inst.name)
				assert.Equal(t, 1, inst.moves, inst.name)
				assert.Equal(t, "B", inst.target, inst.name)
				assert.Equal(t, "none", inst.config["volatile.evacuate.origin"], inst.name)
			}

			if tt.ordered {
				assert.ErrorContains(t, err, "Injected migration failure")
			}
		})
	}
}

// TestEvacuationDelaysAfterStartedInstance checks that the boot delay still follows an instance the evacuation started on its target.
func TestEvacuationDelaysAfterStartedInstance(t *testing.T) {
	s, byName := issue349EvacuationFixture(t, true)
	a, b := byName["a"], byName["b"]
	probes := map[string]*issue349DelayProbe{"a": {}, "b": {}}

	// A delay the probe fails to catch then only costs a second.
	a.config["boot.autostart.delay"] = "1"

	opts := evacuateOpts{
		s:             s,
		srcMemberName: "none",
		stopInstance: func(_ *state.State, inst instance.Instance, _ string) error {
			byName[inst.Name()].running = false
			return nil
		},
		migrateInstance: func(_ context.Context, _ *state.State, inst instance.Instance, _ *db.NodeInfo, target *db.NodeInfo, _ string, start bool, _ *operations.Operation) (bool, error) {
			current := byName[inst.Name()]
			current.moves++
			current.target = target.Name
			current.running = start
			probes[inst.Name()].arm()

			return start, nil
		},
		op: &operations.Operation{},
	}

	instances := []instance.Instance{&issue349ProbeInstance{Instance: a, probe: probes["a"]}, &issue349ProbeInstance{Instance: b, probe: probes["b"]}}
	err := evacuateProjectInstances(context.Background(), newInstanceLimiter(2), instances, opts)
	require.NoError(t, err)

	// Only the last instance in the order has nothing to wait for.
	_, reads := probes["a"].counts()
	assert.Equal(t, 1, reads)
	_, reads = probes["b"].counts()
	assert.Zero(t, reads)

	for _, inst := range []*evacuationBackupTestInstance{a, b} {
		assert.Equal(t, 1, inst.moves, inst.name)
		assert.Equal(t, "B", inst.target, inst.name)
		assert.True(t, inst.running, inst.name)
	}
}

// TestEvacuateMigrateInstanceStartOutcome checks that the evacuation callback doesn't report a start it didn't make.
func TestEvacuateMigrateInstanceStartOutcome(t *testing.T) {
	// The instance is already on the target, so the callback has nothing to move.
	inst := &evacuationBackupTestInstance{name: "c1", config: map[string]string{}}
	target := &db.NodeInfo{Name: inst.Location()}
	migrate := evacuateMigrateInstance(nil)

	for _, tt := range []struct {
		action string
		start  bool
	}{
		{action: "live-migrate", start: true},
		{action: "refresh-migrate", start: true},
		{action: "migrate", start: false},
	} {
		started, err := migrate(context.Background(), nil, inst, nil, target, tt.action, tt.start, nil)
		require.NoError(t, err, tt.action)
		assert.False(t, started, tt.action)
	}
}

// TestRestoreClusterMemberFunc checks which instances returned by a restore get started.
func TestRestoreClusterMemberFunc(t *testing.T) {
	tests := []struct {
		name        string
		status      api.StatusCode
		migration   string
		cached      string
		remote      string
		volatileErr error
		migrateErr  string
		startErr    error
		backups     bool
		queryErr    bool

		wantErr     string
		wantStop    bool
		wantMigrate bool
		wantStart   bool
		movePower   string
		startPower  string
		finalPower  string
	}{
		{name: "stopped_running", status: api.Stopped, migration: "migrate", cached: instance.PowerStateStopped, remote: instance.PowerStateRunning, wantMigrate: true, wantStart: true, movePower: instance.PowerStateRunning, startPower: instance.PowerStateRunning, finalPower: instance.PowerStateRunning},
		{name: "stopped_stopped", status: api.Stopped, migration: "migrate", cached: instance.PowerStateRunning, remote: instance.PowerStateStopped, wantMigrate: true, movePower: instance.PowerStateStopped, finalPower: instance.PowerStateStopped},
		{name: "stopped_missing", status: api.Stopped, migration: "migrate", cached: instance.PowerStateRunning, wantMigrate: true},
		{name: "running_cold", status: api.Running, migration: "migrate", remote: instance.PowerStateRunning, wantStop: true, wantMigrate: true, wantStart: true, movePower: instance.PowerStateRunning, startPower: instance.PowerStateRunning, finalPower: instance.PowerStateRunning},
		{name: "running_live", status: api.Running, migration: "live-migrate", remote: instance.PowerStateRunning, wantMigrate: true, movePower: instance.PowerStateRunning, finalPower: instance.PowerStateRunning},
		{name: "running_refresh", status: api.Running, migration: "refresh-migrate", remote: instance.PowerStateRunning, wantMigrate: true, movePower: instance.PowerStateRunning, finalPower: instance.PowerStateRunning},
		{name: "stopped_running_live", status: api.Stopped, migration: "live-migrate", remote: instance.PowerStateRunning, wantMigrate: true, wantStart: true, movePower: instance.PowerStateRunning, startPower: instance.PowerStateRunning, finalPower: instance.PowerStateRunning},
		{name: "stopped_running_refresh", status: api.Stopped, migration: "refresh-migrate", remote: instance.PowerStateRunning, wantMigrate: true, wantStart: true, movePower: instance.PowerStateRunning, startPower: instance.PowerStateRunning, finalPower: instance.PowerStateRunning},
		{name: "running_cold_migration_failure", status: api.Running, migration: "migrate", remote: instance.PowerStateRunning, migrateErr: "Injected migration failure", wantErr: "Injected migration failure", wantStop: true, wantMigrate: true, movePower: instance.PowerStateRunning, finalPower: instance.PowerStateRunning},
		{name: "running_cold_start_failure", status: api.Running, migration: "migrate", remote: instance.PowerStateRunning, startErr: errors.New("Injected start failure"), wantErr: "Injected start failure", wantStop: true, wantMigrate: true, wantStart: true, movePower: instance.PowerStateRunning, startPower: instance.PowerStateRunning, finalPower: instance.PowerStateRunning},
		{name: "running_cold_marker_write_failure", status: api.Running, migration: "migrate", remote: instance.PowerStateRunning, volatileErr: errors.New("Injected write failure"), wantStop: true, wantMigrate: true, wantStart: true, movePower: instance.PowerStateStopped, startPower: instance.PowerStateStopped, finalPower: instance.PowerStateRunning},
		{name: "error_status", status: api.Error, migration: "migrate", remote: instance.PowerStateRunning, wantErr: "is in error state", finalPower: instance.PowerStateRunning},
		{name: "running_cold_backups", status: api.Running, migration: "migrate", remote: instance.PowerStateRunning, backups: true, wantErr: "it has stored backups (b1)", finalPower: instance.PowerStateRunning},
		{name: "running_live_backups", status: api.Running, migration: "live-migrate", remote: instance.PowerStateRunning, backups: true, wantErr: "it has stored backups (b1)", finalPower: instance.PowerStateRunning},
		{name: "stopped_backups", status: api.Stopped, migration: "migrate", remote: instance.PowerStateStopped, backups: true, wantErr: "it has stored backups (b1)", finalPower: instance.PowerStateStopped},
		{name: "backup_query_failure", status: api.Running, migration: "migrate", remote: instance.PowerStateRunning, backups: true, queryErr: true, wantErr: "failed listing its stored backups", finalPower: instance.PowerStateRunning},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s, cleanup := state.NewTestState(t)
			defer cleanup()

			cert := tlstest.TestingKeyPair(t)
			s.Endpoints = &endpoints.Endpoints{}
			s.Endpoints.NetworkUpdateCert(cert)
			s.ServerCert = func() *localtls.CertInfo { return cert }

			record := &restoreTestRecord{status: tt.status, config: map[string]string{"volatile.evacuate.origin": "A"}, volatileErr: tt.volatileErr, migrateErr: tt.migrateErr, startErr: tt.startErr}
			if tt.remote != "" {
				record.config[restoreTestPower] = tt.remote
			}

			server := restoreTestMember(record, cert)
			defer server.Close()

			err := s.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
				_, err := tx.CreateNode("B", server.Listener.Addr().String())
				if err != nil {
					return err
				}

				id, err := dbCluster.CreateInstance(ctx, tx.Tx(), dbCluster.Instance{Project: api.ProjectDefaultName, Name: "c1", Node: "none", Type: instancetype.Container, Architecture: 1, CreationDate: time.Now()})
				if err != nil {
					return err
				}

				if tt.backups {
					err = tx.CreateInstanceBackup(ctx, db.InstanceBackup{Name: "c1/b1", InstanceID: int(id), CreationDate: time.Now()})
					if err != nil {
						return err
					}
				}

				if tt.queryErr {
					_, err = tx.Tx().ExecContext(ctx, "DROP TABLE instances_backups")
				}

				return err
			})
			require.NoError(t, err)

			// The reload after the return sees the record as it is then.
			load := instance.Load
			instance.Load = func(_ *state.State, _ db.InstanceArgs, _ api.Project) (instance.Instance, error) {
				record.mu.Lock()
				defer record.mu.Unlock()

				return &restoreTestInstance{record: record, location: "A", migration: tt.migration, config: maps.Clone(record.config)}, nil
			}

			defer func() { instance.Load = load }()

			// An operation that was never created drops the progress updates and stays out of the operations registry.
			registered := operations.Clone()
			cached := map[string]string{"volatile.evacuate.origin": "A", restoreTestPower: tt.cached}
			err = restoreClusterMemberFunc(&restoreTestInstance{record: record, location: "B", migration: tt.migration, config: cached}, &operations.Operation{}, "A", nil, s)
			if tt.wantErr != "" {
				assert.ErrorContains(t, err, tt.wantErr)
			} else {
				assert.NoError(t, err)
			}

			// Earlier operations may be removed asynchronously.
			for id := range operations.Clone() {
				_, ok := registered[id]
				assert.True(t, ok, "operation %q left registered", id)
			}

			record.mu.Lock()
			defer record.mu.Unlock()

			if tt.backups {
				assert.ErrorContains(t, err, "instance \"c1\" in project \"default\"")
				assert.Equal(t, tt.status, record.status, "running state changed by a refused restore")
			}

			if tt.wantStop {
				assert.Equal(t, 1, record.stops, "stopped on the holding member")
			} else {
				assert.Equal(t, 0, record.stops, "stopped on the holding member")
				assert.Equal(t, 0, record.writes, "power state written")
			}

			if tt.wantMigrate {
				assert.Equal(t, 1, record.migrations, "migrations")
				assert.Equal(t, "A", record.target, "migration target")
				assert.Equal(t, tt.movePower, record.movePower, "power state when the migration was requested")
			} else {
				assert.Equal(t, 0, record.migrations, "migrations")
			}

			if tt.status == api.Running && tt.wantMigrate {
				assert.Equal(t, tt.migration == "live-migrate", record.request.Live, "live migration requested")
				assert.Equal(t, tt.migration == "refresh-migrate", record.request.Refresh, "refresh migration requested")
			}

			if tt.wantMigrate && tt.migrateErr == "" {
				require.NotNil(t, record.update, "config updated after the return")
				assert.NotContains(t, record.update, "volatile.evacuate.origin", "origin left after the return")
			} else {
				assert.Nil(t, record.update, "config updated after the return")
			}

			if tt.wantStart {
				assert.Equal(t, []bool{false}, record.starts, "starts")
				assert.Equal(t, tt.startPower, record.startPower, "power state when started")
			} else {
				assert.Empty(t, record.starts, "starts")
			}

			power, ok := record.config[restoreTestPower]
			assert.Equal(t, tt.finalPower != "", ok, "power state present")
			assert.Equal(t, tt.finalPower, power, "power state")
		})
	}
}
