package main

import (
	"context"
	"fmt"
	"net/http"
	"time"

	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/operationlock"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/shared/api"
)

// issue347SetStateful marks the instance as holding saved state.
func (s *instanceMoveTestSuite) issue347SetStateful(name string) {
	st := s.d.State()

	inst, err := instance.LoadByProjectAndName(st, api.ProjectDefaultName, name)
	s.Req.NoError(err)

	err = st.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		return tx.UpdateInstanceStatefulFlag(ctx, inst.ID(), true)
	})
	s.Req.NoError(err)
}

// issue347RunStatefulMove moves "c1" with saved state to "poolB", renamed to newName unless it's "c1", and checks that the moved instance keeps its saved state.
func (s *instanceMoveTestSuite) issue347RunStatefulMove(newName string, live bool) {
	_, tmpName, backups, req := s.prepareMove(newName)
	s.issue347SetStateful("c1")
	st := s.d.State()

	inst, err := instance.LoadByProjectAndName(st, api.ProjectDefaultName, "c1")
	s.Req.NoError(err)
	s.Req.True(inst.IsStateful())

	req.Live = live

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	done := make(chan error, 1)
	go func() {
		done <- migrateInstance(ctx, st, inst, req, nil, nil, "", false, &operations.Operation{}, func(api.Operation) {})
	}()

	select {
	case err = <-done:
		s.Req.NoError(err)
	case <-ctx.Done():
		s.Req.FailNow("Timed out waiting for the move")
	}

	moved, err := instance.LoadByProjectAndName(st, api.ProjectDefaultName, newName)
	s.Req.NoError(err)
	s.NotEqual(inst.ID(), moved.ID())
	s.True(moved.IsStateful())
	s.Equal("poolB", moved.ExpandedDevices()["root"]["pool"])

	_, err = instance.LoadByProjectAndName(st, api.ProjectDefaultName, tmpName)
	s.True(api.StatusErrorCheck(err, http.StatusNotFound), err)

	if newName != "c1" {
		_, err = instance.LoadByProjectAndName(st, api.ProjectDefaultName, "c1")
		s.True(api.StatusErrorCheck(err, http.StatusNotFound), err)

		for _, backup := range backups {
			s.NoFileExists(s.backupPath(backup.row.Name))
		}
	}

	s.requireMoveBackups(newName, moved.ID(), newName, backups)
	s.requireSnapshotsUnchanged(newName)
	s.Nil(operationlock.Get(api.ProjectDefaultName, "c1"))
	s.Nil(operationlock.Get(api.ProjectDefaultName, newName))
}

// TestIssue347StatefulPoolMove checks that a same-member pool move of an instance with saved state keeps that state.
func (s *instanceMoveTestSuite) TestIssue347StatefulPoolMove() {
	s.issue347RunStatefulMove("c1", true)
}

// TestIssue347StatefulPoolMoveStateless checks the same move when it isn't asked to be live, as with --stateless.
func (s *instanceMoveTestSuite) TestIssue347StatefulPoolMoveStateless() {
	s.issue347RunStatefulMove("c1", false)
}

// TestIssue347StatefulRenamePoolMove checks a same-member pool move with a new name of an instance with saved state.
func (s *instanceMoveTestSuite) TestIssue347StatefulRenamePoolMove() {
	s.issue347RunStatefulMove("c2", false)
}

// TestIssue347StatefulCopyNameControls checks that other stateful copies under another name are still refused.
func (s *instanceMoveTestSuite) TestIssue347StatefulCopyNameControls() {
	client := s.setupMoveSource()
	s.issue347SetStateful("c1")
	st := s.d.State()

	src, err := instance.LoadByProjectAndName(st, api.ProjectDefaultName, "c1")
	s.Req.NoError(err)

	srcTmpName, err := instance.MoveTemporaryName(src)
	s.Req.NoError(err)

	snap, err := instance.LoadByProjectAndName(st, api.ProjectDefaultName, "c1/s1")
	s.Req.NoError(err)
	s.Req.NotEmpty(snap.LocalConfig()["volatile.uuid"])

	snapTmpName, err := instance.MoveTemporaryName(snap)
	s.Req.NoError(err)

	s.Req.NoError(client.CreateProject(api.ProjectsPost{Name: "p2"}))

	for _, tc := range []struct {
		name    string
		project string
		source  string
		target  string
	}{
		{name: "ordinary-name", project: api.ProjectDefaultName, source: "c1", target: "c9"},
		{name: "temporary-name-other-project", project: "p2", source: "c1", target: srcTmpName},
		{name: "snapshot-temporary-name", project: api.ProjectDefaultName, source: "c1/s1", target: snapTmpName},
	} {
		s.Run(tc.name, func() {
			op, err := client.UseProject(tc.project).CreateInstance(api.InstancesPost{
				Name:        tc.target,
				InstancePut: api.InstancePut{Stateful: true},
				Source:      api.InstanceSource{Type: "copy", Source: tc.source, Project: api.ProjectDefaultName},
			})
			s.Require().EqualError(err, fmt.Sprintf("Instance name cannot be changed during stateful copy (%q to %q)", "c1", tc.target))
			s.Require().Nil(op)
		})
	}
}
