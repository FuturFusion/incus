package main

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"

	"github.com/lxc/incus/v7/internal/server/db"
	dbCluster "github.com/lxc/incus/v7/internal/server/db/cluster"
	"github.com/lxc/incus/v7/internal/server/endpoints"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/state"
	"github.com/lxc/incus/v7/shared/api"
	localtls "github.com/lxc/incus/v7/shared/tls"
	"github.com/lxc/incus/v7/shared/tls/tlstest"
)

// issue315Record holds persisted configuration and simulated runtime state across instance loads.
type issue315Record struct {
	mu sync.Mutex

	config    map[string]string
	migration string
	running   bool
	starts    []bool
	writes    int
	failFirst bool
	startErr  error
	writeErr  error
}

// issue315Instance keeps loaded configuration separate from the persisted record.
type issue315Instance struct {
	instance.Instance

	name   string
	record *issue315Record
	config map[string]string
}

// Name returns the instance name.
func (i *issue315Instance) Name() string { return i.name }

// Project returns the instance project.
func (i *issue315Instance) Project() api.Project { return api.Project{Name: api.ProjectDefaultName} }

// CanMigrate returns the configured migration action.
func (i *issue315Instance) CanMigrate() string { return i.record.migration }

// LocalConfig returns the loaded copy of the configuration.
func (i *issue315Instance) LocalConfig() map[string]string { return i.config }

// ExpandedConfig returns the loaded copy of the configuration.
func (i *issue315Instance) ExpandedConfig() map[string]string { return i.config }

// IsRunning returns the simulated running state.
func (i *issue315Instance) IsRunning() bool {
	i.record.mu.Lock()
	defer i.record.mu.Unlock()

	return i.record.running
}

// Start simulates driver power writes without counting them as preservation calls.
func (i *issue315Instance) Start(stateful bool) error {
	i.record.mu.Lock()
	defer i.record.mu.Unlock()

	i.record.starts = append(i.record.starts, stateful)
	if i.record.failFirst {
		i.record.failFirst = false
		i.record.config[restoreTestPower] = instance.PowerStateStopped
		i.config[restoreTestPower] = instance.PowerStateStopped
		i.record.running = false
		return i.record.startErr
	}

	i.record.config[restoreTestPower] = instance.PowerStateRunning
	i.config[restoreTestPower] = instance.PowerStateRunning
	i.record.running = true

	return nil
}

// VolatileSet counts a preservation attempt and updates both config copies unless it fails.
func (i *issue315Instance) VolatileSet(changes map[string]string) error {
	i.record.mu.Lock()
	defer i.record.mu.Unlock()

	i.record.writes++
	if i.record.writeErr != nil {
		return i.record.writeErr
	}

	maps.Copy(i.record.config, changes)
	maps.Copy(i.config, changes)

	return nil
}

// issue315TestSuite exercises restore retries through the mock daemon.
type issue315TestSuite struct {
	daemonTestSuite
}

// TestIssue315Suite runs the restore retry regression tests.
func TestIssue315Suite(t *testing.T) {
	suite.Run(t, &issue315TestSuite{})
}

// issue315Restore waits for a restore and returns its final member state and operation error.
func (s *issue315TestSuite) issue315Restore() (int, error) {
	st := s.d.State()
	name := st.ServerName
	req := httptest.NewRequest(http.MethodPost, "/1.0/cluster/members/"+name+"/state", nil)
	req.SetPathValue("name", name)
	resp := restoreClusterMember(s.d, req, false)
	op, err := operations.OperationGetInternal(resp.String())
	s.Require().NoError(err)

	err = resp.Render(httptest.NewRecorder())
	s.Require().NoError(err)
	opErr := op.Wait(context.Background())

	var memberState int
	err = st.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		node, err := tx.GetNodeByName(ctx, name)
		if err != nil {
			return err
		}

		memberState = node.State

		return nil
	})
	s.Require().NoError(err)

	return memberState, opErr
}

// TestRestoreRetryStartsInstances checks that a second restore starts only the intended instances.
func (s *issue315TestSuite) TestRestoreRetryStartsInstances() {
	st := s.d.State()
	name := st.ServerName
	startErr := errors.New("Injected post-start hook failure")
	records := map[string]*issue315Record{
		"c1": {config: map[string]string{restoreTestPower: instance.PowerStateRunning}, migration: "stop", failFirst: true, startErr: startErr},
		"v1": {config: map[string]string{restoreTestPower: instance.PowerStateRunning}, migration: "stateful-stop", failFirst: true, startErr: startErr},
		"c2": {config: map[string]string{restoreTestPower: instance.PowerStateStopped}, migration: "stop"},
	}

	err := st.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		node, err := tx.GetNodeByName(ctx, name)
		if err != nil {
			return err
		}

		err = tx.UpdateNodeStatus(node.ID, db.ClusterMemberStateEvacuated)
		if err != nil {
			return err
		}

		for _, row := range []struct {
			name string
			kind instancetype.Type
		}{
			{name: "c1", kind: instancetype.Container},
			{name: "v1", kind: instancetype.VM},
			{name: "c2", kind: instancetype.Container},
		} {
			_, err = dbCluster.CreateInstance(ctx, tx.Tx(), dbCluster.Instance{Project: api.ProjectDefaultName, Name: row.name, Node: name, Type: row.kind, Architecture: 1, CreationDate: time.Now()})
			if err != nil {
				return err
			}
		}

		return nil
	})
	s.Require().NoError(err)

	load := instance.Load
	instance.Load = func(_ *state.State, args db.InstanceArgs, _ api.Project) (instance.Instance, error) {
		record, ok := records[args.Name]
		if !ok {
			return nil, fmt.Errorf("Unexpected instance %q", args.Name)
		}

		record.mu.Lock()
		defer record.mu.Unlock()

		return &issue315Instance{name: args.Name, record: record, config: maps.Clone(record.config)}, nil
	}

	defer func() { instance.Load = load }()

	memberState, err := s.issue315Restore()
	s.ErrorContains(err, `default/c1: Failed to start instance "c1": Injected post-start hook failure`)
	s.ErrorContains(err, `default/v1: Failed to start instance "v1": Injected post-start hook failure`)
	s.Equal(db.ClusterMemberStateEvacuated, memberState)

	writes := make(map[string]int, len(records))
	for name, record := range records {
		record.mu.Lock()
		writes[name] = record.writes
		if name != "c2" {
			s.False(record.running, name)
			s.Equal(instance.PowerStateRunning, record.config[restoreTestPower], name)
		}

		record.mu.Unlock()
	}

	memberState, err = s.issue315Restore()
	s.NoError(err)
	s.Equal(db.ClusterMemberStateCreated, memberState)

	for _, want := range []struct {
		name    string
		starts  []bool
		power   string
		running bool
	}{
		{name: "c1", starts: []bool{false, false}, power: instance.PowerStateRunning, running: true},
		{name: "v1", starts: []bool{true, true}, power: instance.PowerStateRunning, running: true},
		{name: "c2", power: instance.PowerStateStopped},
	} {
		record := records[want.name]
		record.mu.Lock()
		s.Equal(want.starts, record.starts, want.name)
		s.Equal(want.running, record.running, want.name)
		s.Equal(want.power, record.config[restoreTestPower], want.name)
		s.Equal(writes[want.name], record.writes, "preservation writes during retry for %s", want.name)
		record.mu.Unlock()
	}
}

// issue315ReturnedInstance models completed cleanup of a failed returned start.
type issue315ReturnedInstance struct {
	*restoreTestInstance
}

// Start records STOPPED before returning a simulated post-start failure.
func (i *issue315ReturnedInstance) Start(stateful bool) error {
	err := i.restoreTestInstance.Start(stateful)
	if err != nil {
		i.record.mu.Lock()
		i.record.config[restoreTestPower] = instance.PowerStateStopped
		i.record.status = api.Stopped
		i.record.mu.Unlock()
	}

	return err
}

// TestIssue315ReturnedStartKeepsIntent checks preservation after a failed start on return.
func TestIssue315ReturnedStartKeepsIntent(t *testing.T) {
	startErr := errors.New("Injected post-start hook failure")
	writeErr := errors.New("Injected marker write failure")
	tests := []struct {
		name        string
		status      api.StatusCode
		migration   string
		volatileErr error
		wantPower   string
	}{
		{name: "running-cold", status: api.Running, migration: "migrate", wantPower: instance.PowerStateRunning},
		{name: "stopped-running", status: api.Stopped, migration: "migrate", wantPower: instance.PowerStateRunning},
		{name: "stopped-running-live", status: api.Stopped, migration: "live-migrate", wantPower: instance.PowerStateRunning},
		{name: "stopped-running-refresh", status: api.Stopped, migration: "refresh-migrate", wantPower: instance.PowerStateRunning},
		{name: "write-fails", status: api.Stopped, migration: "migrate", volatileErr: writeErr, wantPower: instance.PowerStateStopped},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s, cleanup := state.NewTestState(t)
			defer cleanup()

			cert := tlstest.TestingKeyPair(t)
			s.Endpoints = &endpoints.Endpoints{}
			s.Endpoints.NetworkUpdateCert(cert)
			s.ServerCert = func() *localtls.CertInfo { return cert }

			record := &restoreTestRecord{
				status:      tt.status,
				config:      map[string]string{"volatile.evacuate.origin": "A", restoreTestPower: instance.PowerStateRunning},
				volatileErr: tt.volatileErr,
				startErr:    startErr,
			}

			server := restoreTestMember(record, cert)
			defer server.Close()

			err := s.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
				_, err := tx.CreateNode("B", server.Listener.Addr().String())
				if err != nil {
					return err
				}

				_, err = dbCluster.CreateInstance(ctx, tx.Tx(), dbCluster.Instance{Project: api.ProjectDefaultName, Name: "c1", Node: "none", Type: instancetype.Container, Architecture: 1, CreationDate: time.Now()})

				return err
			})
			require.NoError(t, err)

			load := instance.Load
			instance.Load = func(_ *state.State, _ db.InstanceArgs, _ api.Project) (instance.Instance, error) {
				record.mu.Lock()
				defer record.mu.Unlock()

				return &issue315ReturnedInstance{restoreTestInstance: &restoreTestInstance{record: record, location: "A", migration: tt.migration, config: maps.Clone(record.config)}}, nil
			}

			defer func() { instance.Load = load }()

			inst := &restoreTestInstance{record: record, location: "B", migration: tt.migration, config: maps.Clone(record.config)}
			err = restoreClusterMemberFunc(inst, &operations.Operation{}, "A", nil, s)
			require.Error(t, err)
			assert.ErrorIs(t, err, startErr)
			assert.ErrorContains(t, err, startErr.Error())
			assert.NotContains(t, err.Error(), writeErr.Error())

			record.mu.Lock()
			defer record.mu.Unlock()

			assert.Equal(t, 1, record.migrations)
			assert.Equal(t, []bool{false}, record.starts)
			assert.NotContains(t, record.config, "volatile.evacuate.origin")
			assert.Equal(t, tt.wantPower, record.config[restoreTestPower])
		})
	}
}

// TestIssue315LocalStartWriteFailure keeps the start error when intent persistence fails.
func TestIssue315LocalStartWriteFailure(t *testing.T) {
	startErr := errors.New("Injected post-start hook failure")
	writeErr := errors.New("Injected marker write failure")
	record := &issue315Record{
		config:    map[string]string{restoreTestPower: instance.PowerStateRunning},
		migration: "stop",
		failFirst: true,
		startErr:  startErr,
		writeErr:  writeErr,
	}

	inst := &issue315Instance{name: "c1", record: record, config: maps.Clone(record.config)}

	err := restoreStartInstance(inst, &operations.Operation{})
	require.Error(t, err)
	assert.ErrorIs(t, err, startErr)
	assert.NotContains(t, err.Error(), writeErr.Error())
}
