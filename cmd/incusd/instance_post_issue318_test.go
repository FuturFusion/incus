package main

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"path"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/require"

	incus "github.com/lxc/incus/v7/client"
	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/internal/server/db/operationtype"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/shared/api"
)

// issue318RoundTarget answers the round's destination request with the test's behaviour.
type issue318RoundTarget struct {
	incus.InstanceServer

	create func(api.InstancesPost) (incus.Operation, error)
}

// CreateInstance delegates the request to the test's destination behavior.
func (t *issue318RoundTarget) CreateInstance(req api.InstancesPost) (incus.Operation, error) {
	return t.create(req)
}

// issue318GatedSource holds its transfer until the test releases it.
type issue318GatedSource struct {
	*nearLiveTestSource

	entered chan struct{}
	release <-chan struct{}
}

// MigrateSend stays active until the test releases it or its watchdog expires.
func (i *issue318GatedSource) MigrateSend(_ instance.MigrateSendArgs) error {
	close(i.entered)

	select {
	case <-i.release:
		return errors.New("issue318 source stopped")
	case <-time.After(45 * time.Second):
		return errors.New("issue318 source release timed out")
	}
}

// issue318HandlerOperation is a destination operation that refuses a progress handler.
type issue318HandlerOperation struct {
	*nearLiveTestOperation
}

// AddHandler refuses the progress handler after the destination request succeeded.
func (o *issue318HandlerOperation) AddHandler(_ func(api.Operation)) (*incus.EventTarget, error) {
	return nil, errors.New("issue318 handler refused")
}

// issue318WaitContext reports when a connection wait reached its select.
type issue318WaitContext struct {
	context.Context

	waiting chan struct{}
	once    sync.Once
}

// Done signals once that WebSocket reached its connection-wait select.
func (c *issue318WaitContext) Done() <-chan struct{} {
	c.once.Do(func() { close(c.waiting) })

	return c.Context.Done()
}

// TestIssue318MoveRejectsAddedProtectedConfig checks that a protected key added by a move's overrides is refused.
func (s *instanceMoveTestSuite) TestIssue318MoveRejectsAddedProtectedConfig() {
	req := s.Require()
	s.setupMoveSource()
	st := s.d.State()
	baseline := operations.Clone()
	defer s.crossMemberCancelOperations(baseline)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	inst, err := instance.LoadByProjectAndName(st, api.ProjectDefaultName, "c1")
	req.NoError(err)
	before := maps.Clone(inst.LocalConfig())
	beforeID := inst.ID()

	s.execSQL("INSERT INTO projects_config (project_id, key, value) SELECT id, 'restricted', 'true' FROM projects WHERE name = 'default'")
	tmpName, err := instance.MoveTemporaryName(inst)
	req.NoError(err)
	s.createVolumeRecord(tmpName, "poolB")
	s.startDaemonProxy()

	err = migrateInstance(ctx, st, inst, api.InstancePost{
		Pool:      "poolB",
		Migration: true,
		Config:    map[string]string{"volatile.cluster.group": "nowhere"},
	}, nil, nil, "", false, &operations.Operation{}, func(api.Operation) {})
	s.EqualError(err, `Setting "volatile.cluster.group" on container "c1" in project "default" is forbidden`)

	stored, err := instance.LoadByProjectAndName(st, api.ProjectDefaultName, "c1")
	req.NoError(err)
	s.Equal(beforeID, stored.ID())
	s.Equal(map[string]string(before), map[string]string(stored.LocalConfig()))
	s.Equal(daemonTestSuiteDefaultStoragePool, stored.ExpandedDevices()["root"]["pool"])
}

// TestIssue318MoveRejectsChangedProtectedConfig checks that a protected key changed by a move's overrides is refused.
func (s *instanceMoveTestSuite) TestIssue318MoveRejectsChangedProtectedConfig() {
	req := s.Require()
	s.setupMoveSource()
	st := s.d.State()
	baseline := operations.Clone()
	defer s.crossMemberCancelOperations(baseline)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	inst, err := instance.LoadByProjectAndName(st, api.ProjectDefaultName, "c1")
	req.NoError(err)
	req.NoError(inst.VolatileSet(map[string]string{"volatile.cluster.group": "original-group"}))
	before := maps.Clone(inst.LocalConfig())
	beforeID := inst.ID()

	s.execSQL("INSERT INTO projects_config (project_id, key, value) SELECT id, 'restricted', 'true' FROM projects WHERE name = 'default'")
	tmpName, err := instance.MoveTemporaryName(inst)
	req.NoError(err)
	s.createVolumeRecord(tmpName, "poolB")
	s.startDaemonProxy()

	err = migrateInstance(ctx, st, inst, api.InstancePost{
		Pool:      "poolB",
		Migration: true,
		Config:    map[string]string{"volatile.cluster.group": "nowhere"},
	}, nil, nil, "", false, &operations.Operation{}, func(api.Operation) {})
	s.EqualError(err, `Changing "volatile.cluster.group" on container "c1" in project "default" is forbidden`)

	stored, err := instance.LoadByProjectAndName(st, api.ProjectDefaultName, "c1")
	req.NoError(err)
	s.Equal(beforeID, stored.ID())
	s.Equal(map[string]string(before), map[string]string(stored.LocalConfig()))
	s.Equal(daemonTestSuiteDefaultStoragePool, stored.ExpandedDevices()["root"]["pool"])
}

// TestIssue318MovePreservesProtectedConfig checks that a move without overrides keeps the instance's own protected keys.
func (s *instanceMoveTestSuite) TestIssue318MovePreservesProtectedConfig() {
	req := s.Require()
	s.setupMoveSource()
	st := s.d.State()
	baseline := operations.Clone()
	defer s.crossMemberCancelOperations(baseline)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	inst, err := instance.LoadByProjectAndName(st, api.ProjectDefaultName, "c1")
	req.NoError(err)
	req.NoError(inst.VolatileSet(map[string]string{"volatile.cluster.group": "original-group"}))

	s.execSQL("INSERT INTO projects_config (project_id, key, value) SELECT id, 'restricted', 'true' FROM projects WHERE name = 'default'")
	tmpName, err := instance.MoveTemporaryName(inst)
	req.NoError(err)
	s.createVolumeRecord(tmpName, "poolB")
	s.startDaemonProxy()

	err = migrateInstance(ctx, st, inst, api.InstancePost{
		Pool:      "poolB",
		Migration: true,
	}, nil, nil, "", false, &operations.Operation{}, func(api.Operation) {})
	req.NoError(err)

	stored, err := instance.LoadByProjectAndName(st, api.ProjectDefaultName, "c1")
	req.NoError(err)
	s.Equal("original-group", stored.LocalConfig()["volatile.cluster.group"])
	s.Equal("poolB", stored.ExpandedDevices()["root"]["pool"])
}

// TestIssue318MoveAddsNVRAMAfterAuthorization checks that the server's NVRAM reset marker isn't checked as a user override.
func (s *instanceMoveTestSuite) TestIssue318MoveAddsNVRAMAfterAuthorization() {
	req := s.Require()
	st := s.d.State()
	baseline := operations.Clone()
	defer s.crossMemberCancelOperations(baseline)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	st.InstanceTypes = map[instancetype.Type]error{instancetype.Container: nil, instancetype.VM: nil}
	_, err := dbStoragePoolCreateAndUpdateCache(ctx, st, "poolB", "", "mock", map[string]string{})
	req.NoError(err)

	_, createOp, _, err := instance.CreateInternal(st, db.InstanceArgs{
		Type:   instancetype.VM,
		Name:   "v1",
		Config: map[string]string{"security.secureboot": "true"},
	}, nil, true, true, false)
	req.NoError(err)
	createOp.Done(nil)

	err = st.DB.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
		poolID, err := tx.GetStoragePoolID(ctx, daemonTestSuiteDefaultStoragePool)
		if err != nil {
			return err
		}

		_, err = tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, "v1", "", db.StoragePoolVolumeTypeVM, poolID, nil, db.StoragePoolVolumeContentTypeBlock, time.Now())

		return err
	})
	req.NoError(err)

	s.execSQL("INSERT INTO projects_config (project_id, key, value) SELECT id, 'restricted', 'true' FROM projects WHERE name = 'default'")
	inst, err := instance.LoadByProjectAndName(st, api.ProjectDefaultName, "v1")
	req.NoError(err)

	bodies := make(chan []byte, 1)
	s.startFakeMoveTarget(func(body []byte) {
		select {
		case bodies <- body:
		default:
		}
	})

	err = migrateInstance(ctx, st, inst, api.InstancePost{
		Pool:      "poolB",
		Migration: true,
		Config:    map[string]string{"security.secureboot": "false"},
	}, nil, nil, "", false, &operations.Operation{}, func(api.Operation) {})
	req.ErrorContains(err, "Fake copy refused")

	select {
	case body := <-bodies:
		copyReq := api.InstancesPost{}
		req.NoError(json.Unmarshal(body, &copyReq))
		s.Equal("false", copyReq.Config["security.secureboot"])
		s.Equal("true", copyReq.Config["volatile.apply_nvram"])
	case <-time.After(time.Second):
		req.FailNow("No copy request reached the target")
	}
}

// TestIssue318LiveProjectChecksVolatileChanges checks that a live move into a restricted project only checks the volatile keys it changes.
func (s *instanceMoveTestSuite) TestIssue318LiveProjectChecksVolatileChanges() {
	req := s.Require()
	s.setupMoveSource()
	st := s.d.State()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	s.execSQL("INSERT INTO projects (name, description) VALUES ('p2', '')")
	s.execSQL("INSERT INTO projects_config (project_id, key, value) SELECT id, 'restricted', 'true' FROM projects WHERE name = 'p2'")

	inst, err := instance.LoadByProjectAndName(st, api.ProjectDefaultName, "c1")
	req.NoError(err)
	before := maps.Clone(inst.LocalConfig())
	uuid := before["volatile.uuid"]
	req.NotEmpty(uuid)
	req.NotContains(before, "volatile.cluster.group")

	tests := []struct {
		name   string
		config map[string]string
		want   string
	}{
		{name: "carry"},
		{name: "same", config: map[string]string{"volatile.uuid": uuid}},
		{name: "add", config: map[string]string{"volatile.cluster.group": "nowhere"}, want: `Setting "volatile.cluster.group" on container "c1" in project "p2" is forbidden`},
		{name: "change", config: map[string]string{"volatile.uuid": uuid + "-changed"}, want: `Setting "volatile.uuid" on container "c1" in project "p2" is forbidden`},
		{name: "empty", config: map[string]string{"volatile.uuid": ""}, want: `Setting "volatile.uuid" on container "c1" in project "p2" is forbidden`},
		{name: "safe", config: map[string]string{"volatile.apply_template": "copy"}},
	}

	for _, test := range tests {
		s.Run(test.name, func() {
			req := s.Require()
			err := checkProjectMoveLive(ctx, st, inst, "p2", api.InstancePost{
				Project:   "p2",
				Live:      true,
				Migration: true,
				Config:    test.config,
			})
			if test.want == "" {
				s.NoError(err)
			} else {
				s.EqualError(err, test.want)
			}

			req.Equal(map[string]string(before), map[string]string(inst.LocalConfig()))
		})
	}

	s.execSQL("UPDATE projects_config SET value = 'false' WHERE key = 'restricted' AND project_id = (SELECT id FROM projects WHERE name = 'p2')")
	s.Run("unrestricted", func() {
		req := s.Require()
		err := checkProjectMoveLive(ctx, st, inst, "p2", api.InstancePost{
			Project:   "p2",
			Live:      true,
			Migration: true,
			Config:    map[string]string{"volatile.cluster.group": "nowhere"},
		})
		req.NoError(err)
		req.Equal(map[string]string(before), map[string]string(inst.LocalConfig()))
	})
}

// TestIssue318ClusterMoveJoinsSource checks that a refused cluster move cancels and joins its migration source.
func (s *instanceMoveTestSuite) TestIssue318ClusterMoveJoinsSource() {
	req := s.Require()
	s.setupMoveSource()
	st, member := s.crossMemberStartMember(func() {})
	inst, err := instance.LoadByProjectAndName(st, api.ProjectDefaultName, "c1")
	req.NoError(err)

	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	baseline := operations.Clone()
	result := make(chan error, 1)
	done := make(chan struct{})
	defer func() {
		cancel()
		s.crossMemberCancelOperations(baseline)
		select {
		case <-done:
		case <-time.After(time.Minute):
			s.Fail("Cluster move did not return during cleanup")
		}
	}()

	go func() {
		defer close(done)
		result <- migrateInstance(ctx, st, inst, api.InstancePost{Migration: true}, nil, member, "", false, &operations.Operation{}, func(api.Operation) {})
	}()

	select {
	case err = <-result:
		req.ErrorContains(err, "Fake migration refused")
	case <-time.After(10 * time.Second):
		req.FailNow("Cluster move did not return within 10 seconds")
	}

	sources := []*operations.Operation{}
	for id, sourceOp := range operations.Clone() {
		_, existed := baseline[id]
		if existed || sourceOp.Type() != operationtype.InstanceMigrate {
			continue
		}

		sources = append(sources, sourceOp)
	}

	req.Len(sources, 1)
	sourceOp := sources[0]
	s.Equal(api.Cancelled, sourceOp.Status())
	waitCtx, stop := context.WithTimeout(context.Background(), 100*time.Millisecond)
	_ = sourceOp.Wait(waitCtx)
	s.NoError(waitCtx.Err())
	stop()
}

// TestIssue318NearLiveJoinsSourceOnError checks that a failed round cancels its source and waits for the transfer to end.
func (s *nearLiveMigrationTestSuite) TestIssue318NearLiveJoinsSourceOnError() {
	req := s.Require()
	st := s.d.State()
	source, createOp, _, err := instance.CreateInternal(st, db.InstanceArgs{Type: instancetype.Container, Name: "issue318-gated"}, nil, true, true, false)
	req.NoError(err)
	createOp.Done(nil)
	rendered, _, err := source.Render()
	req.NoError(err)
	info, ok := rendered.(*api.Instance)
	req.True(ok)
	client, err := incus.ConnectIncusUnix(st.OS.GetUnixSocket(), nil)
	req.NoError(err)

	tests := []struct {
		name string
		want string
	}{
		{"create", "Failed requesting instance copy on destination: issue318 destination refused"},
		{"handler", "issue318 handler refused"},
		{"context", "Instance copy to destination failed on source: context canceled"},
	}

	for _, test := range tests {
		s.Run(test.name, func() {
			req := s.Require()
			entered := make(chan struct{})
			release := make(chan struct{})
			var releaseOnce sync.Once
			ctx, cancel := context.WithCancel(context.Background())
			baseline := operations.Clone()
			result := make(chan error, 1)
			done := make(chan struct{})
			var control *websocket.Conn
			var readDone chan struct{}
			defer func() {
				cancel()
				releaseOnce.Do(func() { close(release) })
				if control != nil {
					_ = control.Close()
				}

				for id, sourceOp := range operations.Clone() {
					_, existed := baseline[id]
					if existed || sourceOp.Type() != operationtype.InstanceMigrate {
						continue
					}

					_, _ = sourceOp.Cancel()
					waitCtx, stop := context.WithTimeout(context.Background(), time.Minute)
					_ = sourceOp.Wait(waitCtx)
					s.NoError(waitCtx.Err(), "Source cleanup timed out")
					stop()
				}

				select {
				case <-done:
				case <-time.After(time.Minute):
					s.Fail("Near-live round did not return during cleanup")
				}

				if readDone != nil {
					select {
					case <-readDone:
					case <-time.After(5 * time.Second):
						s.Fail("Control reader did not stop")
					}
				}
			}()

			type capture struct {
				op   *operations.Operation
				conn *websocket.Conn
			}

			captured := make(chan capture, 1)
			wrapped := &issue318GatedSource{
				nearLiveTestSource: &nearLiveTestSource{Instance: source},
				entered:            entered,
				release:            release,
			}

			target := &issue318RoundTarget{InstanceServer: client}
			target.create = func(post api.InstancesPost) (incus.Operation, error) {
				sourceOp, err := operations.OperationGetInternal(path.Base(post.Source.Operation))
				if err != nil {
					return nil, err
				}

				conn, err := client.GetOperationWebsocket(sourceOp.ID(), post.Source.Websockets[api.SecretNameControl])
				if err != nil {
					return nil, err
				}

				select {
				case <-entered:
				case <-time.After(5 * time.Second):
					_ = conn.Close()
					return nil, errors.New("Gated source did not start")
				}

				captured <- capture{op: sourceOp, conn: conn}
				if test.name == "create" {
					return nil, errors.New("issue318 destination refused")
				}

				if test.name == "handler" {
					return &issue318HandlerOperation{nearLiveTestOperation: &nearLiveTestOperation{}}, nil
				}

				cancel()
				return &nearLiveTestOperation{}, nil
			}

			go func() {
				defer close(done)
				result <- runNearLiveCopyRound(ctx, st, wrapped, target, "issue318-copy", info, &db.NodeInfo{Name: "member1", Address: "127.0.0.1:8443"}, nil, false, false, &operations.Operation{}, func(api.Operation) {})
			}()

			var sourceOp *operations.Operation
			select {
			case capturedSource := <-captured:
				sourceOp = capturedSource.op
				control = capturedSource.conn
			case <-time.After(10 * time.Second):
				req.FailNow("Gated source did not connect")
			}

			req.NoError(control.SetReadDeadline(time.Now().Add(30 * time.Second)))
			controlResult := make(chan error, 1)
			readDone = make(chan struct{})
			go func() {
				defer close(readDone)
				_, _, err := control.ReadMessage()
				controlResult <- err
			}()

			select {
			case readErr := <-controlResult:
				req.Error(readErr)
			case roundErr := <-result:
				req.FailNow("Round returned before its source was released", "%v", roundErr)
			case <-time.After(5 * time.Second):
				req.FailNow("Source control connection was not closed")
			}

			select {
			case roundErr := <-result:
				req.FailNow("Round returned while its source was held", "%v", roundErr)
			case <-time.After(100 * time.Millisecond):
			}

			releaseOnce.Do(func() { close(release) })
			select {
			case roundErr := <-result:
				s.EqualError(roundErr, test.want)
			case <-time.After(10 * time.Second):
				req.FailNow("Round did not return after its source was released")
			}

			waitCtx, stop := context.WithTimeout(context.Background(), 100*time.Millisecond)
			_ = sourceOp.Wait(waitCtx)
			s.NoError(waitCtx.Err())
			stop()
			s.Equal(api.Cancelled, sourceOp.Status())
		})
	}
}

// TestIssue318NearLiveRefusalClosesSource checks that a refused round ends its unconnected source promptly and for good.
func (s *nearLiveMigrationTestSuite) TestIssue318NearLiveRefusalClosesSource() {
	req := s.Require()
	st := s.d.State()
	source, createOp, _, err := instance.CreateInternal(st, db.InstanceArgs{Type: instancetype.Container, Name: "issue318-unconnected"}, nil, true, true, false)
	req.NoError(err)
	createOp.Done(nil)
	rendered, _, err := source.Render()
	req.NoError(err)
	info, ok := rendered.(*api.Instance)
	req.True(ok)
	client, err := incus.ConnectIncusUnix(st.OS.GetUnixSocket(), nil)
	req.NoError(err)

	ctx, cancel := context.WithCancel(context.Background())
	baseline := operations.Clone()
	result := make(chan error, 1)
	done := make(chan struct{})
	var lateDone chan struct{}
	defer func() {
		cancel()
		for id, sourceOp := range operations.Clone() {
			_, existed := baseline[id]
			if existed || sourceOp.Type() != operationtype.InstanceMigrate {
				continue
			}

			_, _ = sourceOp.Cancel()
			waitCtx, stop := context.WithTimeout(context.Background(), time.Minute)
			_ = sourceOp.Wait(waitCtx)
			s.NoError(waitCtx.Err(), "Source cleanup timed out")
			stop()
		}

		select {
		case <-done:
		case <-time.After(time.Minute):
			s.Fail("Near-live round did not return during cleanup")
		}

		if lateDone != nil {
			select {
			case <-lateDone:
			case <-time.After(10 * time.Second):
				s.Fail("Late connection attempt did not return")
			}
		}
	}()

	type capture struct {
		op     *operations.Operation
		secret string
	}

	captured := make(chan capture, 1)
	target := &issue318RoundTarget{InstanceServer: client}
	target.create = func(post api.InstancesPost) (incus.Operation, error) {
		sourceOp, err := operations.OperationGetInternal(path.Base(post.Source.Operation))
		if err != nil {
			return nil, err
		}

		captured <- capture{op: sourceOp, secret: post.Source.Websockets[api.SecretNameControl]}
		return nil, errors.New("issue318 destination refused")
	}

	go func() {
		defer close(done)
		wrapped := &nearLiveTestSource{Instance: source}
		result <- runNearLiveCopyRound(ctx, st, wrapped, target, "issue318-copy", info, &db.NodeInfo{Name: "member1", Address: "127.0.0.1:8443"}, nil, false, false, &operations.Operation{}, func(api.Operation) {})
	}()

	select {
	case roundErr := <-result:
		s.EqualError(roundErr, "Failed requesting instance copy on destination: issue318 destination refused")
	case <-time.After(10 * time.Second):
		req.FailNow("Unconnected round did not return within 10 seconds")
	}

	var capturedSource capture
	select {
	case capturedSource = <-captured:
	case <-time.After(time.Second):
		req.FailNow("Target did not record the source")
	}

	waitCtx, stop := context.WithTimeout(context.Background(), 100*time.Millisecond)
	_ = capturedSource.op.Wait(waitCtx)
	s.NoError(waitCtx.Err())
	stop()

	lateResult := make(chan error, 1)
	lateDone = make(chan struct{})
	go func() {
		defer close(lateDone)
		conn, err := client.GetOperationWebsocket(capturedSource.op.ID(), capturedSource.secret)
		if conn != nil {
			_ = conn.Close()
		}

		lateResult <- err
	}()

	select {
	case lateErr := <-lateResult:
		s.Error(lateErr, "Late control connection was accepted")
	case <-time.After(10 * time.Second):
		req.FailNow("Late control connection attempt did not return")
	}
}

// TestIssue318ConnectionCloseWakesWaiter checks that closing a migration connection ends a wait for its first connection.
func TestIssue318ConnectionCloseWakesWaiter(t *testing.T) {
	req := require.New(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	waitCtx := &issue318WaitContext{Context: ctx, waiting: make(chan struct{})}
	conn := newMigrationConn("issue318", nil, nil)
	type result struct {
		conn *websocket.Conn
		err  error
	}

	results := make(chan result, 1)
	done := make(chan struct{})
	defer func() {
		cancel()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Error("Connection waiter did not stop during cleanup")
		}
	}()

	go func() {
		defer close(done)
		wsConn, err := conn.WebSocket(waitCtx)
		results <- result{conn: wsConn, err: err}
	}()

	select {
	case <-waitCtx.waiting:
	case <-time.After(2 * time.Second):
		t.Fatal("WebSocket did not reach its connection wait")
	}

	conn.Close()
	conn.Close()
	select {
	case got := <-results:
		req.Nil(got.conn)
		req.EqualError(got.err, "Connection already disconnected")
	case <-time.After(2 * time.Second):
		t.Fatal("Close did not wake the connection waiter")
	}
}
