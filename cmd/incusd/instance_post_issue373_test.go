package main

import (
	"context"
	"encoding/json"
	"maps"
	"net/http"

	"github.com/lxc/incus/v7/internal/server/db"
	dbCluster "github.com/lxc/incus/v7/internal/server/db/cluster"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/shared/api"
)

// issue373CloneDevices returns a deep copy of the request devices, keeping nil maps nil.
func (s *instanceMoveTestSuite) issue373CloneDevices(devices api.DevicesMap) api.DevicesMap {
	cloned := maps.Clone(devices)
	for name, device := range cloned {
		cloned[name] = maps.Clone(device)
	}

	return cloned
}

// issue373SetLocalRoot stores root as the instance's local root device and returns the reloaded instance.
func (s *instanceMoveTestSuite) issue373SetLocalRoot(inst instance.Instance, root map[string]string) instance.Instance {
	st := s.d.State()

	err := st.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		devices, err := dbCluster.APIToDevices(map[string]map[string]string{"root": root})
		if err != nil {
			return err
		}

		return dbCluster.UpdateInstanceDevices(ctx, tx.Tx(), int64(inst.ID()), devices)
	})
	s.Req.NoError(err)

	inst, err = instance.LoadByProjectAndName(st, api.ProjectDefaultName, inst.Name())
	s.Req.NoError(err)
	s.Req.Equal(root, inst.LocalDevices().CloneNative()["root"])

	return inst
}

// issue373RequireMoved moves the instance to "poolB" and requires its root to be want, with the request left unchanged.
func (s *instanceMoveTestSuite) issue373RequireMoved(inst instance.Instance, tmpName string, req api.InstancePost, want map[string]string) {
	st := s.d.State()
	sent := s.issue373CloneDevices(req.Devices)

	err := migrateInstance(context.Background(), st, inst, req, nil, nil, "", false, &operations.Operation{}, func(api.Operation) {})
	s.Req.NoError(err)
	s.Equal(sent, req.Devices)

	moved, err := instance.LoadByProjectAndName(st, api.ProjectDefaultName, "c1")
	s.Req.NoError(err)
	s.NotEqual(inst.ID(), moved.ID())
	s.Equal(want, moved.LocalDevices().CloneNative()["root"])
	s.Equal(want, moved.ExpandedDevices().CloneNative()["root"])

	_, err = instance.LoadByProjectAndName(st, api.ProjectDefaultName, tmpName)
	s.True(api.StatusErrorCheck(err, http.StatusNotFound), err)
}

// issue373StartFakeTarget creates "c1" and serves a move target that refuses every copy, returning the copy requests it gets.
func (s *instanceMoveTestSuite) issue373StartFakeTarget() chan []byte {
	s.setupMoveSource()

	copies := make(chan []byte, 10)
	s.startFakeMoveTarget(func(body []byte) { copies <- body })

	return copies
}

// issue373RequireSourceUnchanged requires "c1" to still be the given instance, with the given devices.
func (s *instanceMoveTestSuite) issue373RequireSourceUnchanged(id int, local map[string]map[string]string, expanded map[string]map[string]string) {
	after, err := instance.LoadByProjectAndName(s.d.State(), api.ProjectDefaultName, "c1")
	s.Req.NoError(err)
	s.Equal(id, after.ID())
	s.Equal(local, after.LocalDevices().CloneNative())
	s.Equal(expanded, after.ExpandedDevices().CloneNative())
}

// TestIssue373ProfileRootOverride checks that a pool move keeps the request's override of a profile-supplied root.
func (s *instanceMoveTestSuite) TestIssue373ProfileRootOverride() {
	inst, tmpName, _, req := s.prepareMove("c1")
	s.Req.NotContains(inst.LocalDevices().CloneNative(), "root")

	// The CLI sends the source's root with the given keys.
	root := inst.ExpandedDevices().CloneNative()["root"]
	s.Req.Equal(map[string]string{"type": "disk", "path": "/", "pool": daemonTestSuiteDefaultStoragePool}, root)
	root["size"] = "10GiB"
	root["limits.read"] = "10MB"
	req.Devices = api.DevicesMap{"root": root}

	s.issue373RequireMoved(inst, tmpName, req, map[string]string{"type": "disk", "path": "/", "pool": "poolB", "size": "10GiB", "limits.read": "10MB"})
}

// TestIssue373LocalRootReplacement checks that a pool move replaces a local root with the request's whole root device.
func (s *instanceMoveTestSuite) TestIssue373LocalRootReplacement() {
	inst, tmpName, _, req := s.prepareMove("c1")
	inst = s.issue373SetLocalRoot(inst, map[string]string{"type": "disk", "path": "/", "pool": daemonTestSuiteDefaultStoragePool, "size": "8GiB"})

	req.Devices = api.DevicesMap{"root": {"type": "disk", "path": "/", "pool": daemonTestSuiteDefaultStoragePool}}

	s.issue373RequireMoved(inst, tmpName, req, map[string]string{"type": "disk", "path": "/", "pool": "poolB"})
}

// TestIssue373NoRootOverride checks that a pool move without a root override keeps the root's own keys.
func (s *instanceMoveTestSuite) TestIssue373NoRootOverride() {
	inst, tmpName, _, req := s.prepareMove("c1")
	inst = s.issue373SetLocalRoot(inst, map[string]string{"type": "disk", "path": "/", "pool": daemonTestSuiteDefaultStoragePool, "size": "8GiB"})
	s.Req.Nil(req.Devices)

	s.issue373RequireMoved(inst, tmpName, req, map[string]string{"type": "disk", "path": "/", "pool": "poolB", "size": "8GiB"})
	s.Nil(req.Devices)
}

// TestIssue373RejectsInvalidRootOverrides checks that a pool move refuses a request device under the root's name that isn't a root disk.
func (s *instanceMoveTestSuite) TestIssue373RejectsInvalidRootOverrides() {
	copies := s.issue373StartFakeTarget()
	st := s.d.State()

	inst, err := instance.LoadByProjectAndName(st, api.ProjectDefaultName, "c1")
	s.Req.NoError(err)

	local := inst.LocalDevices().CloneNative()
	expanded := inst.ExpandedDevices().CloneNative()
	s.Req.NotContains(local, "root")

	for _, override := range []map[string]string{{"size": "10GiB"}, {"type": "none"}, nil} {
		req := api.InstancePost{Pool: "poolB", Migration: true, Devices: api.DevicesMap{"root": override}}
		sent := s.issue373CloneDevices(req.Devices)

		err = migrateInstance(context.Background(), st, inst, req, nil, nil, "", false, &operations.Operation{}, func(api.Operation) {})
		s.ErrorContains(err, `Device "root" must remain a root disk when moving to another storage pool`, override)
		s.Equal(sent, req.Devices)

		select {
		case body := <-copies:
			s.Fail("Unexpected copy request", "override %v: %s", override, body)
		default:
		}

		s.issue373RequireSourceUnchanged(inst.ID(), local, expanded)
	}
}

// TestIssue373DifferentRootNameUnchanged checks that a pool move still moves the instance's own root when the request adds a root disk under another name.
func (s *instanceMoveTestSuite) TestIssue373DifferentRootNameUnchanged() {
	copies := s.issue373StartFakeTarget()
	st := s.d.State()

	inst, err := instance.LoadByProjectAndName(st, api.ProjectDefaultName, "c1")
	s.Req.NoError(err)

	local := inst.LocalDevices().CloneNative()
	expanded := inst.ExpandedDevices().CloneNative()

	otherRoot := map[string]string{"type": "disk", "path": "/", "pool": daemonTestSuiteDefaultStoragePool, "size": "10GiB"}
	req := api.InstancePost{Pool: "poolB", Migration: true, Devices: api.DevicesMap{"otherroot": maps.Clone(otherRoot)}}

	err = migrateInstance(context.Background(), st, inst, req, nil, nil, "", false, &operations.Operation{}, func(api.Operation) {})
	s.Req.ErrorContains(err, "Fake copy refused")
	s.Equal(api.DevicesMap{"otherroot": otherRoot}, req.Devices)
	s.Req.Len(copies, 1)

	var copyReq api.InstancesPost
	s.Req.NoError(json.Unmarshal(<-copies, &copyReq))
	s.Equal(api.DevicesMap{"root": {"type": "disk", "path": "/", "pool": "poolB"}, "otherroot": otherRoot}, copyReq.Devices)

	s.issue373RequireSourceUnchanged(inst.ID(), local, expanded)
}
