package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"time"

	incus "github.com/lxc/incus/v7/client"
	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/instance/operationlock"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/state"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/osarch"
	"github.com/lxc/incus/v7/shared/revert"
)

var errIssue114Receive = errors.New("issue114: receive failed after execution")

// issue114ScopeSource records whether the near-live stops and the rollback restart of the source are marked as migration steps.
type issue114ScopeSource struct {
	*nearLiveTestSource

	failShutdown bool
	stopMarked   []bool
	startMarked  []bool
}

// Shutdown records the mark, then stops like the near-live test source or fails to force the fallback.
func (i *issue114ScopeSource) Shutdown(timeout time.Duration) error {
	i.stopMarked = append(i.stopMarked, operationlock.IsMigrationStop(i.Project().Name, i.Name()))
	if i.failShutdown {
		return errors.New("Injected shutdown failure")
	}

	return i.nearLiveTestSource.Shutdown(timeout)
}

// Stop records the mark of the forced fallback and stops like the near-live test source.
func (i *issue114ScopeSource) Stop(_ bool) error {
	i.stopMarked = append(i.stopMarked, operationlock.IsMigrationStop(i.Project().Name, i.Name()))

	return i.nearLiveTestSource.Shutdown(0)
}

// Start records the mark before failing like the near-live test source.
func (i *issue114ScopeSource) Start(stateful bool) error {
	i.startMarked = append(i.startMarked, operationlock.IsMigrationStop(i.Project().Name, i.Name()))

	return i.nearLiveTestSource.Start(stateful)
}

// TestIssue114NearLiveMarksSourceStops checks that the near-live stop, its forced fallback and the rollback restart of the source are marked as migration steps.
func (s *nearLiveMigrationTestSuite) TestIssue114NearLiveMarksSourceStops() {
	rows := []struct {
		name         string
		failShutdown bool
		stopMarked   []bool
	}{
		{name: "graceful", stopMarked: []bool{true}},
		{name: "forced", failShutdown: true, stopMarked: []bool{true, true}},
	}

	for _, row := range rows {
		s.Run(row.name, func() {
			req := s.Require()
			st := s.d.State()
			instName := "issue114-" + row.name

			source, op, _, err := instance.CreateInternal(st, db.InstanceArgs{Type: instancetype.Container, Name: instName, Ephemeral: true, Config: map[string]string{}}, nil, true, true, false)
			req.NoError(err)
			op.Done(nil)

			tmpName, err := instance.MoveTemporaryName(source)
			req.NoError(err)

			s.createVolumeRecord(instName)
			s.createVolumeRecord(tmpName)

			rendered, _, err := source.Render()
			req.NoError(err)

			targetInstInfo, ok := rendered.(*api.Instance)
			req.True(ok)

			client, err := incus.ConnectIncusUnix(st.OS.GetUnixSocket(), nil)
			req.NoError(err)

			inner := &nearLiveTestSource{Instance: source}
			wrapped := &issue114ScopeSource{nearLiveTestSource: inner, failShutdown: row.failShutdown}
			target := &nearLiveTestTarget{InstanceServer: client, st: st, source: inner, failFinal: true}
			sourceMemberInfo := &db.NodeInfo{Name: "member1", Address: "127.0.0.1:8443"}

			err = migrateInstanceNearLive(context.Background(), st, wrapped, target, targetInstInfo, sourceMemberInfo, nil, &operations.Operation{}, func(api.Operation) {})
			req.ErrorContains(err, "Injected transfer failure")

			req.Equal(row.stopMarked, wrapped.stopMarked)
			req.Equal([]bool{true}, wrapped.startMarked)
			req.False(operationlock.IsMigrationStop(api.ProjectDefaultName, instName))
		})
	}
}

// issue114ReceiveInstance is a live VM target still running after a committed receive failure, recording whether its stop is marked.
type issue114ReceiveInstance struct {
	instance.Instance

	running       bool
	receiveMarked bool
	stopMarked    []bool
}

// MigrateReceive leaves the guest running and fails after the execution was committed.
func (d *issue114ReceiveInstance) MigrateReceive(_ instance.MigrateReceiveArgs) error {
	d.receiveMarked = operationlock.IsMigrationStop(d.Project().Name, d.Name())
	d.running = true

	return fmt.Errorf("%w: %w", instance.ErrMigrationTargetExecutionCommitted, errIssue114Receive)
}

// IsRunning reports the simulated guest state.
func (d *issue114ReceiveInstance) IsRunning() bool {
	return d.running
}

// Stop records the mark without stopping the real instance.
func (d *issue114ReceiveInstance) Stop(_ bool) error {
	d.stopMarked = append(d.stopMarked, operationlock.IsMigrationStop(d.Project().Name, d.Name()))
	d.running = false

	return nil
}

// TestIssue114ReceiveMarksTargetStop checks that the stop of an ephemeral live migration target after a committed failure is marked and keeps it.
func (s *containerTestSuite) TestIssue114ReceiveMarksTargetStop() {
	require := s.Require()
	st := s.d.State()
	st.InstanceTypes = map[instancetype.Type]error{
		instancetype.Container: nil,
		instancetype.VM:        nil,
	}

	architecture, err := osarch.ArchitectureName(st.OS.Architectures[0])
	require.NoError(err)

	name := "issue114-receive"
	req := bug123Request(name, architecture, daemonTestSuiteDefaultStoragePool)
	req.Type = api.InstanceTypeVM
	req.Ephemeral = true
	req.Source.Refresh = false
	req.Source.Live = true

	server, _, cleanup := s.bug123Member(st, false)
	defer cleanup()

	bug123Pull(&req, st, server)
	req.Source.Websockets[api.SecretNameState] = "issue114-state"

	var wrapped *issue114ReceiveInstance
	previousCreate := instance.Create
	instance.Create = func(createState *state.State, args db.InstanceArgs, p api.Project, partial bool, op *operations.Operation) (instance.Instance, revert.Hook, error) {
		created, createCleanup, createErr := previousCreate(createState, args, p, partial, op)
		if createErr != nil || args.Project != api.ProjectDefaultName || args.Name != name {
			return created, createCleanup, createErr
		}

		wrapped = &issue114ReceiveInstance{Instance: created}

		return wrapped, createCleanup, nil
	}

	defer func() { instance.Create = previousCreate }()

	resp := createFromMigration(context.Background(), st, httptest.NewRequest(http.MethodPost, "/1.0/instances", nil), api.ProjectDefaultName, nil, &req)
	require.Equal(http.StatusAccepted, resp.Code(), resp.String())
	require.ErrorIs(s.bug123Wait(resp), errIssue114Receive)

	require.NotNil(wrapped)
	require.True(wrapped.receiveMarked, "The receive began without migration-stop protection")
	require.Equal([]bool{true}, wrapped.stopMarked)
	require.False(wrapped.running)
	require.False(operationlock.IsMigrationStop(api.ProjectDefaultName, name))

	_, err = instance.LoadByProjectAndName(st, api.ProjectDefaultName, name)
	require.NoError(err)
}
