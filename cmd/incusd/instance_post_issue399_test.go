package main

import (
	"context"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	incus "github.com/lxc/incus/v7/client"
	clusterRequest "github.com/lxc/incus/v7/internal/server/cluster/request"
	"github.com/lxc/incus/v7/internal/server/db"
	dbCluster "github.com/lxc/incus/v7/internal/server/db/cluster"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/request"
	"github.com/lxc/incus/v7/internal/server/state"
	"github.com/lxc/incus/v7/shared/api"
)

// issue399Running reports the wrapped instance as running.
type issue399Running struct {
	instance.Instance
}

// IsRunning reports the instance as running.
func (i *issue399Running) IsRunning() bool {
	return true
}

// issue399State is the part of an instance record that a refused move must leave unchanged.
type issue399State struct {
	LoadErr  string
	ID       int
	Name     string
	Location string
	Config   map[string]string
	Devices  map[string]map[string]string
	Profiles []string
}

// issue399Create creates the stopped container name with config "user.keep=1" and the given local devices.
func (s *instanceMoveTestSuite) issue399Create(name string, devices map[string]map[string]string) {
	st := s.d.State()

	inst, op, _, err := instance.CreateInternal(st, db.InstanceArgs{Type: instancetype.Container, Name: name, Config: map[string]string{"user.keep": "1"}}, nil, true, true, false)
	s.Req.NoError(err)
	op.Done(nil)

	s.createVolumeRecord(name, daemonTestSuiteDefaultStoragePool)

	err = st.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		dbDevices, err := dbCluster.APIToDevices(devices)
		if err != nil {
			return err
		}

		return dbCluster.UpdateInstanceDevices(ctx, tx.Tx(), int64(inst.ID()), dbDevices)
	})
	s.Req.NoError(err)
}

// issue399Snapshot returns the record of the instance name, or its load error.
func (s *instanceMoveTestSuite) issue399Snapshot(st *state.State, name string) issue399State {
	inst, err := instance.LoadByProjectAndName(st, api.ProjectDefaultName, name)
	if err != nil {
		return issue399State{LoadErr: err.Error()}
	}

	profiles := []string{}
	for _, profile := range inst.Profiles() {
		profiles = append(profiles, profile.Name)
	}

	return issue399State{ID: inst.ID(), Name: inst.Name(), Location: inst.Location(), Config: maps.Clone(inst.LocalConfig()), Devices: inst.LocalDevices().CloneNative(), Profiles: profiles}
}

// issue399CloneRequest returns a deep copy of the overrides of req, keeping nil maps and lists nil.
func issue399CloneRequest(req api.InstancePost) api.InstancePost {
	clone := req
	clone.Config = maps.Clone(req.Config)
	clone.Profiles = slices.Clone(req.Profiles)
	clone.Devices = maps.Clone(req.Devices)
	for name, device := range clone.Devices {
		clone.Devices[name] = maps.Clone(device)
	}

	return clone
}

// TestIssue399SameRecordMoveOverrides checks that a move to another member in the same project refuses the overrides its target would drop, and keeps the others.
func (s *instanceMoveTestSuite) TestIssue399SameRecordMoveOverrides() {
	base := s.d.State()

	_, err := dbStoragePoolCreateAndUpdateCache(context.Background(), base, "poolB", "", "mock", map[string]string{})
	s.Req.NoError(err)

	client, err := incus.ConnectIncusUnix(base.OS.GetUnixSocket(), nil)
	s.Req.NoError(err)
	s.Req.NoError(client.CreateProject(api.ProjectsPost{Name: "p2"}))

	err = base.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		poolID, err := tx.GetStoragePoolID(ctx, daemonTestSuiteDefaultStoragePool)
		if err != nil {
			return err
		}

		_, err = tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, "vol399", "", db.StoragePoolVolumeTypeCustom, poolID, map[string]string{"dependent": "true"}, db.StoragePoolVolumeContentTypeFS, time.Now())

		return err
	})
	s.Req.NoError(err)

	root := map[string]string{"type": "disk", "path": "/", "pool": daemonTestSuiteDefaultStoragePool}
	data := map[string]string{"type": "disk", "source": "/srv/issue399", "path": "/data"}
	dep := map[string]string{"type": "disk", "pool": daemonTestSuiteDefaultStoragePool, "source": "vol399", "path": "/dep", "dependent": "true"}
	s.issue399Create("c399", map[string]map[string]string{"root": root, "data": data})
	s.issue399Create("r399", map[string]map[string]string{"root": root})
	s.issue399Create("p399", map[string]map[string]string{})
	s.issue399Create("d399", map[string]map[string]string{"root": root, "dep": dep})

	var requests atomic.Int64
	st, member := s.crossMemberStartMember(func() { requests.Add(1) })

	var copies atomic.Int64
	s.startFakeMoveTarget(func(_ []byte) { copies.Add(1) })

	baseline := operations.Clone()
	defer s.crossMemberCancelOperations(baseline)

	action := "when moving an instance to another cluster member in the same project"
	refuseConfig := func(key string) string {
		return fmt.Sprintf("Can't change config key %q %s; change it before or after the move", key, action)
	}

	refuseDevice := func(name string) string {
		return fmt.Sprintf("Can't change device %q %s; change it before or after the move", name, action)
	}

	with := func(dev map[string]string, key string, value string) map[string]string {
		clone := maps.Clone(dev)
		clone[key] = value

		return clone
	}

	tests := []struct {
		name     string
		instance string
		running  bool
		req      api.InstancePost
		refusal  string // The expected refusal; the move must not reach the target.
		control  string // Otherwise the error of the fake target the move reached.
		requests int64
		copies   int64
	}{
		{name: "config-new", instance: "c399", req: api.InstancePost{Config: map[string]string{"user.issue399": "yes"}}, refusal: refuseConfig("user.issue399")},
		{name: "config-changed", instance: "c399", req: api.InstancePost{Config: map[string]string{"user.keep": "2"}}, refusal: refuseConfig("user.keep")},
		{name: "profiles-empty", instance: "c399", req: api.InstancePost{Profiles: []string{}}, refusal: "Can't change the profiles " + action + "; change them before or after the move"},
		{name: "root-size", instance: "c399", req: api.InstancePost{Devices: map[string]map[string]string{"root": with(root, "size", "10GiB")}}, refusal: refuseDevice("root")},
		{name: "root-size-pool", instance: "c399", req: api.InstancePost{Pool: "poolB", Devices: map[string]map[string]string{"root": with(root, "size", "10GiB")}}, refusal: refuseDevice("root")},
		{name: "root-pool-device", instance: "c399", req: api.InstancePost{Devices: map[string]map[string]string{"root": with(root, "pool", "poolB")}}, refusal: refuseDevice("root")},
		{name: "profile-root-restated", instance: "p399", req: api.InstancePost{Devices: map[string]map[string]string{"root": root}}, refusal: refuseDevice("root")},
		{name: "new-device", instance: "c399", req: api.InstancePost{Devices: map[string]map[string]string{"issue399-none": {"type": "none"}}}, refusal: refuseDevice("issue399-none")},
		{name: "data-none", instance: "c399", req: api.InstancePost{Devices: map[string]map[string]string{"data": {"type": "none"}}}, refusal: refuseDevice("data")},
		{name: "data-changed", instance: "c399", req: api.InstancePost{Devices: map[string]map[string]string{"data": with(data, "path", "/other")}}, refusal: refuseDevice("data")},
		{name: "live-config", instance: "c399", running: true, req: api.InstancePost{Live: true, Config: map[string]string{"user.issue399": "yes"}}, refusal: refuseConfig("user.issue399")},
		{name: "refresh-stopped-config", instance: "c399", req: api.InstancePost{Refresh: true, Config: map[string]string{"user.issue399": "yes"}}, refusal: refuseConfig("user.issue399")},
		{name: "rename-config", instance: "r399", req: api.InstancePost{Name: "r399-renamed", Config: map[string]string{"user.issue399": "yes"}}, refusal: refuseConfig("user.issue399")},
		{name: "plain", instance: "c399", control: "Fake migration refused", requests: 1},
		{name: "config-equal", instance: "c399", req: api.InstancePost{Config: map[string]string{"user.keep": "1"}}, control: "Fake migration refused", requests: 1},
		{name: "profiles-equal", instance: "c399", req: api.InstancePost{Profiles: []string{"default"}}, control: "Fake migration refused", requests: 1},
		{name: "root-equal", instance: "c399", req: api.InstancePost{Devices: map[string]map[string]string{"root": root}}, control: "Fake migration refused", requests: 1},
		{name: "data-equal", instance: "c399", req: api.InstancePost{Devices: map[string]map[string]string{"data": data}}, control: "Fake migration refused", requests: 1},
		{name: "pool-only", instance: "c399", req: api.InstancePost{Pool: "poolB"}, control: "Fake migration refused", requests: 1},
		{name: "root-pool-unchanged", instance: "c399", req: api.InstancePost{Pool: "poolB", Devices: map[string]map[string]string{"root": root}}, control: "Fake migration refused", requests: 1},
		{name: "root-pool-same", instance: "c399", req: api.InstancePost{Pool: "poolB", Devices: map[string]map[string]string{"root": with(root, "pool", "poolB")}}, control: "Fake migration refused", requests: 1},
		{name: "profile-root-pool", instance: "p399", req: api.InstancePost{Pool: "poolB", Devices: map[string]map[string]string{"root": root}}, control: "Fake migration refused", requests: 1},
		{name: "dependent-changed", instance: "d399", req: api.InstancePost{Devices: map[string]map[string]string{"dep": with(dep, "limits.read", "10MB")}}, control: "Fake migration refused", requests: 1},
		{name: "project-config", instance: "c399", req: api.InstancePost{Project: "p2", Config: map[string]string{"user.issue399": "yes"}}, control: "Fake copy refused", copies: 1},
		{name: "nearlive-config", instance: "c399", running: true, req: api.InstancePost{Refresh: true, Config: map[string]string{"user.issue399": "yes"}}, control: `Near-live migration isn't supported on "mock" storage pools`},
	}

	for _, test := range tests {
		before := s.issue399Snapshot(st, test.instance)
		sent := issue399CloneRequest(test.req)

		inst, err := instance.LoadByProjectAndName(st, api.ProjectDefaultName, test.instance)
		s.Req.NoError(err, test.name)

		if test.running {
			inst = &issue399Running{Instance: inst}
		}

		requestsBefore := requests.Load()
		copiesBefore := copies.Load()

		req := test.req
		req.Migration = true
		err = migrateInstance(context.Background(), st, inst, req, nil, member, "", false, &operations.Operation{}, func(api.Operation) {})
		s.crossMemberCancelOperations(baseline)

		if test.refusal != "" {
			s.EqualError(err, test.refusal, test.name)
			s.Equal(before, s.issue399Snapshot(st, test.instance), test.name)
		} else {
			s.ErrorContains(err, test.control, test.name)
		}

		s.Equal(test.requests, requests.Load()-requestsBefore, test.name)
		s.Equal(test.copies, copies.Load()-copiesBefore, test.name)
		s.Equal(sent, test.req, test.name)
	}
}

// TestIssue399OfflineRelocationOverrides checks that relocating an instance away from an offline member refuses an override it would drop, and keeps an identical one.
func (s *instanceMoveTestSuite) TestIssue399OfflineRelocationOverrides() {
	s.createHealSharedPool()
	s.setupHealInstance("shared", false)

	move := func(body string) (int, string, error) {
		req := httptest.NewRequest(http.MethodPost, "/1.0/instances/c1?target="+s.d.State().ServerName, strings.NewReader(body))
		req.SetPathValue("name", "c1")
		req.Header.Set("User-Agent", clusterRequest.UserAgentClient)

		return s.healTestMove(req.WithContext(context.WithValue(req.Context(), request.CtxProtocol, "cluster")), true)
	}

	before := s.issue399Snapshot(s.d.State(), "c1")
	code, body, err := move(`{"migration": true, "config": {"user.issue399": "yes"}}`)
	s.Req.Equal(http.StatusAccepted, code, body)
	s.EqualError(err, `Can't change config key "user.issue399" when relocating an instance from an offline cluster member; change it after the move`)
	s.Equal(before, s.issue399Snapshot(s.d.State(), "c1"))

	code, body, err = move(`{"migration": true, "devices": {"root": {"type": "disk", "path": "/", "pool": "shared"}}}`)
	s.Req.Equal(http.StatusAccepted, code, body)
	s.NoError(err)

	moved := s.issue399Snapshot(s.d.State(), "c1")
	s.Equal(s.d.State().ServerName, moved.Location)
	s.Equal(before.Devices, moved.Devices)
}

// TestIssue399SharedNearLiveOverrides checks that a near-live move on shared storage, which keeps the instance record, refuses an override it would drop.
func (s *instanceMoveTestSuite) TestIssue399SharedNearLiveOverrides() {
	s.createHealSharedPool()
	inst := s.createDependentInstance("s399", "shared", nil)

	var requests atomic.Int64
	st, member := s.crossMemberStartMember(func() { requests.Add(1) })

	baseline := operations.Clone()
	defer s.crossMemberCancelOperations(baseline)

	// The shared pool is only remote when it is really loaded.
	s.d.os.MockMode = false
	defer func() { s.d.os.MockMode = true }()

	err := migrateInstance(context.Background(), st, &issue399Running{Instance: inst}, api.InstancePost{Migration: true, Refresh: true, Config: map[string]string{"user.issue399": "yes"}}, nil, member, "", false, &operations.Operation{}, func(api.Operation) {})
	s.EqualError(err, `Can't change config key "user.issue399" when moving an instance to another cluster member in the same project; change it before or after the move`)
	s.Equal(int64(0), requests.Load())
}
