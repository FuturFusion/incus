package main

import (
	"context"
	"errors"
	"net/http"
	"path"
	"testing"
	"time"

	"github.com/stretchr/testify/suite"

	incus "github.com/lxc/incus/v7/client"
	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/state"
	"github.com/lxc/incus/v7/shared/api"
)

type nearLiveMigrationTestSuite struct {
	daemonTestSuite
}

func TestNearLiveMigrationTestSuite(t *testing.T) {
	suite.Run(t, &nearLiveMigrationTestSuite{})
}

// nearLiveTestSource is a running source whose stop is recorded like the stop hook does, whose transfers carry no data and which can't be restarted.
type nearLiveTestSource struct {
	instance.Instance

	stopped  bool
	restarts int
}

// Shutdown records the instance as stopped, as the stop hook does.
func (i *nearLiveTestSource) Shutdown(_ time.Duration) error {
	i.stopped = true

	return i.VolatileSet(map[string]string{"volatile.last_state.power": instance.PowerStateStopped})
}

// IsRunning reports the instance as running until it gets stopped.
func (i *nearLiveTestSource) IsRunning() bool {
	return !i.stopped
}

// MigrateSend succeeds without sending anything, the mock storage can't run a transfer.
func (i *nearLiveTestSource) MigrateSend(_ instance.MigrateSendArgs) error {
	return nil
}

// Start fails, as the restart after a failed migration may.
func (i *nearLiveTestSource) Start(_ bool) error {
	i.restarts++

	return errors.New("Injected restart failure")
}

// nearLiveTestOperation is a finished target operation.
type nearLiveTestOperation struct {
	incus.Operation

	err error
}

// AddHandler does nothing, the operation is already finished.
func (o *nearLiveTestOperation) AddHandler(_ func(api.Operation)) (*incus.EventTarget, error) {
	return nil, nil
}

// Wait returns the operation's result.
func (o *nearLiveTestOperation) Wait() error {
	return o.err
}

// WaitContext returns the operation's result.
func (o *nearLiveTestOperation) WaitContext(_ context.Context) error {
	return o.err
}

// nearLiveTestTarget is the daemon itself as the target member, receiving the copy like the migration sink and refusing to start it.
type nearLiveTestTarget struct {
	incus.InstanceServer

	st        *state.State
	source    *nearLiveTestSource
	failFinal bool

	// Power marker of each copy request.
	requested []string

	// Power marker of the stored copy after each round and before its rename.
	stored []string

	// Whether the source was running at each round.
	sourceRunning []bool
	started       []string
}

// copyMarker returns the stored power marker of the copy.
func (t *nearLiveTestTarget) copyMarker(name string) string {
	inst, err := instance.LoadByProjectAndName(t.st, api.ProjectDefaultName, name)
	if err != nil {
		return "error: " + err.Error()
	}

	return inst.LocalConfig()["volatile.last_state.power"]
}

// CreateInstance lets the source operation run, then creates the copy from the request on the first round and keeps it on refreshes.
func (t *nearLiveTestTarget) CreateInstance(req api.InstancesPost) (incus.Operation, error) {
	t.requested = append(t.requested, req.Config["volatile.last_state.power"])
	t.sourceRunning = append(t.sourceRunning, t.source.IsRunning())

	conn, err := t.GetOperationWebsocket(path.Base(req.Source.Operation), req.Source.Websockets[api.SecretNameControl])
	if err != nil {
		return nil, err
	}

	_ = conn.Close()

	if !req.Source.Refresh {
		_, op, _, err := instance.CreateInternal(t.st, db.InstanceArgs{Project: api.ProjectDefaultName, Type: instancetype.Container, Name: req.Name, Config: req.Config}, nil, true, true, false)
		if err != nil {
			return nil, err
		}

		op.Done(nil)
	}

	t.stored = append(t.stored, t.copyMarker(req.Name))

	if t.failFinal && len(t.requested) == 3 {
		return &nearLiveTestOperation{err: errors.New("Injected transfer failure")}, nil
	}

	return &nearLiveTestOperation{}, nil
}

// RenameInstance records the stored power marker of the copy before renaming it.
func (t *nearLiveTestTarget) RenameInstance(name string, req api.InstancePost) (incus.Operation, error) {
	t.stored = append(t.stored, t.copyMarker(name))

	return t.InstanceServer.RenameInstance(name, req)
}

// UpdateInstanceState refuses to start the instance.
func (t *nearLiveTestTarget) UpdateInstanceState(name string, put api.InstanceStatePut, etag string) (incus.Operation, error) {
	if put.Action == "start" {
		t.started = append(t.started, name)

		return nil, errors.New("Injected start failure")
	}

	return t.InstanceServer.UpdateInstanceState(name, put, etag)
}

// createVolumeRecord adds the storage volume record of a container, which the mock storage doesn't create.
func (s *nearLiveMigrationTestSuite) createVolumeRecord(name string) {
	err := s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		poolID, err := tx.GetStoragePoolID(ctx, daemonTestSuiteDefaultStoragePool)
		if err != nil {
			return err
		}

		_, err = tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, name, "", db.StoragePoolVolumeTypeContainer, poolID, nil, db.StoragePoolVolumeContentTypeFS, time.Now())

		return err
	})
	s.Require().NoError(err)
}

// TestNearLiveMigrationPreservesRestartIntent checks that an instance stopped by a near-live migration stays marked as running if it isn't started again.
func (s *nearLiveMigrationTestSuite) TestNearLiveMigrationPreservesRestartIntent() {
	tests := []struct {
		name       string
		instName   string
		failFinal  bool
		wantErr    string
		wantCopy   bool
		wantStored []string
	}{
		{name: "rollback_restart_failure", instName: "c1", failFinal: true, wantErr: "Injected transfer failure", wantStored: []string{"", "", ""}},
		{name: "target_start_failure", instName: "c2", wantErr: "Injected start failure", wantCopy: true, wantStored: []string{"", "", "", ""}},
	}

	for _, tt := range tests {
		s.Run(tt.name, func() {
			req := s.Require()
			st := s.d.State()
			instName := tt.instName

			source, op, _, err := instance.CreateInternal(st, db.InstanceArgs{Type: instancetype.Container, Name: instName, Config: map[string]string{"volatile.last_state.power": instance.PowerStateRunning, "volatile.evacuate.origin": "member1"}}, nil, true, true, false)
			req.NoError(err)
			op.Done(nil)

			tmpName, err := instance.MoveTemporaryName(source)
			req.NoError(err)

			s.createVolumeRecord(instName)
			s.createVolumeRecord(tmpName)

			source, err = instance.LoadByProjectAndName(st, api.ProjectDefaultName, instName)
			req.NoError(err)

			rendered, _, err := source.Render()
			req.NoError(err)

			targetInstInfo, ok := rendered.(*api.Instance)
			req.True(ok)

			client, err := incus.ConnectIncusUnix(st.OS.GetUnixSocket(), nil)
			req.NoError(err)

			wrapped := &nearLiveTestSource{Instance: source}
			target := &nearLiveTestTarget{InstanceServer: client, st: st, source: wrapped, failFinal: tt.failFinal}
			sourceMemberInfo := &db.NodeInfo{Name: "member1", Address: "127.0.0.1:8443"}

			err = migrateInstanceNearLive(context.Background(), st, wrapped, target, targetInstInfo, sourceMemberInfo, nil, &operations.Operation{}, func(api.Operation) {})
			req.ErrorContains(err, tt.wantErr)

			// No copy was ever marked as running before taking over the instance's name.
			s.Equal([]string{"", "", ""}, target.requested)
			s.Equal([]bool{true, true, false}, target.sourceRunning)
			s.Equal(tt.wantStored, target.stored)

			// The temporary copy goes away, renamed or removed by the rollback, which may not wait for the deletion.
			s.Eventually(func() bool {
				_, err := instance.LoadByProjectAndName(st, api.ProjectDefaultName, tmpName)

				return api.StatusErrorCheck(err, http.StatusNotFound)
			}, 10*time.Second, 50*time.Millisecond)

			inst, err := instance.LoadByProjectAndName(st, api.ProjectDefaultName, instName)
			req.NoError(err)

			if tt.wantCopy {
				s.NotEqual(source.ID(), inst.ID())
				s.Equal([]string{instName}, target.started)
				s.Zero(wrapped.restarts)
			} else {
				s.Equal(source.ID(), inst.ID())
				s.Empty(target.started)
				s.Equal(1, wrapped.restarts)
			}

			s.Equal(instance.PowerStateRunning, inst.LocalConfig()["volatile.last_state.power"])
			s.Equal("member1", inst.LocalConfig()["volatile.evacuate.origin"])
		})
	}
}
