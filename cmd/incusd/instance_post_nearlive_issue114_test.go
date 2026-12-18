package main

import (
	"context"
	"errors"
	"fmt"

	incus "github.com/lxc/incus/v7/client"
	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/shared/api"
)

// issue114NearLiveTarget gives the near-live test target an ephemeral copy, which a failed start deletes as the start's cleanup stop does.
type issue114NearLiveTarget struct {
	*nearLiveTestTarget

	startOK bool
	calls   []string
}

// CreateInstance creates the copy as the near-live test target does and makes it ephemeral like its source.
func (t *issue114NearLiveTarget) CreateInstance(req api.InstancesPost) (incus.Operation, error) {
	op, err := t.nearLiveTestTarget.CreateInstance(req)
	if err != nil || req.Source.Refresh {
		return op, err
	}

	err = t.st.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		_, err := tx.Tx().ExecContext(ctx, "UPDATE instances SET ephemeral = 1 WHERE name = ?", req.Name)

		return err
	})
	if err != nil {
		return nil, err
	}

	return op, nil
}

// UpdateInstance records the ephemeral flag asked for and refuses an update without the ETag of a read.
func (t *issue114NearLiveTarget) UpdateInstance(name string, put api.InstancePut, etag string) (incus.Operation, error) {
	t.calls = append(t.calls, fmt.Sprintf("update %s ephemeral=%t", name, put.Ephemeral))
	if etag == "" {
		return nil, errors.New("Missing ETag")
	}

	return t.nearLiveTestTarget.UpdateInstance(name, put, etag)
}

// UpdateInstanceState starts the copy, or refuses the start and deletes the copy if it is ephemeral, as its failed start's stop would.
func (t *issue114NearLiveTarget) UpdateInstanceState(name string, put api.InstanceStatePut, etag string) (incus.Operation, error) {
	t.calls = append(t.calls, put.Action+" "+name)

	if put.Action == "start" && t.startOK {
		return &nearLiveTestOperation{}, nil
	}

	if put.Action == "start" {
		inst, err := instance.LoadByProjectAndName(t.st, api.ProjectDefaultName, name)
		if err == nil && inst.IsEphemeral() {
			err = inst.Delete(true, true)
		}

		if err != nil {
			return nil, err
		}
	}

	return t.nearLiveTestTarget.UpdateInstanceState(name, put, etag)
}

// TestIssue114NearLiveTargetStartKeepsEphemeral checks that the start of the copy, the last one left, never deletes an ephemeral instance.
func (s *nearLiveMigrationTestSuite) TestIssue114NearLiveTargetStartKeepsEphemeral() {
	rows := []struct {
		name    string
		startOK bool
		wantErr string
	}{
		{name: "start-failure", wantErr: "Injected start failure"},
		{name: "start-success", startOK: true},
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

			wrapped := &nearLiveTestSource{Instance: source}
			target := &issue114NearLiveTarget{nearLiveTestTarget: &nearLiveTestTarget{InstanceServer: client, st: st, source: wrapped}, startOK: row.startOK}
			sourceMemberInfo := &db.NodeInfo{Name: "member1", Address: "127.0.0.1:8443"}

			err = migrateInstanceNearLive(context.Background(), st, wrapped, target, targetInstInfo, sourceMemberInfo, nil, &operations.Operation{}, func(api.Operation) {})
			if row.wantErr == "" {
				req.NoError(err)
			} else {
				req.ErrorContains(err, row.wantErr)
			}

			// The copy took over the name and survives its start, ephemeral again.
			inst, err := instance.LoadByProjectAndName(st, api.ProjectDefaultName, instName)
			req.NoError(err, "The start deleted the last copy of the instance")
			req.NotEqual(source.ID(), inst.ID())
			req.True(inst.IsEphemeral())
			req.Equal([]string{"update " + instName + " ephemeral=false", "start " + instName, "update " + instName + " ephemeral=true"}, target.calls)
		})
	}
}
