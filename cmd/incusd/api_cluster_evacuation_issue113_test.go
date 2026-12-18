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
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/suite"

	incus "github.com/lxc/incus/v7/client"
	"github.com/lxc/incus/v7/internal/server/db"
	dbCluster "github.com/lxc/incus/v7/internal/server/db/cluster"
	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/state"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/osarch"
	localtls "github.com/lxc/incus/v7/shared/tls"
)

// issue113TestSuite covers evacuations whose near-live move fails after its final transfer, and restores refused for dependent volume backups.
type issue113TestSuite struct {
	daemonTestSuite
}

// TestIssue113Suite runs the regression tests of issues 113 and 184.
func TestIssue113Suite(t *testing.T) {
	suite.Run(t, &issue113TestSuite{})
}

// issue113Member is the target cluster member as the evacuation sees it after the move, recording the starts it is asked for.
type issue113Member struct {
	mu sync.Mutex

	startErr string
	starts   []string
	running  map[string]bool
}

// serve runs the member's API for instance starts.
func (m *issue113Member) serve(cert *localtls.CertInfo) *httptest.Server {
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

	mux.HandleFunc("/1.0/instances/{name}", func(w http.ResponseWriter, r *http.Request) {
		m.mu.Lock()
		defer m.mu.Unlock()

		status := api.Stopped
		if m.running[r.PathValue("name")] {
			status = api.Running
		}

		inst := api.Instance{Name: r.PathValue("name"), Status: status.String(), StatusCode: status, Location: "B"}
		restoreTestReply(w, http.StatusOK, api.ResponseRaw{Type: api.SyncResponse, Status: api.Success.String(), StatusCode: int(api.Success), Metadata: inst})
	})

	mux.HandleFunc("PUT /1.0/instances/{name}/state", func(w http.ResponseWriter, r *http.Request) {
		var put api.InstanceStatePut
		err := json.NewDecoder(r.Body).Decode(&put)
		if err != nil || put.Action != "start" {
			http.Error(w, "Invalid start request", http.StatusBadRequest)
			return
		}

		m.mu.Lock()
		defer m.mu.Unlock()

		m.starts = append(m.starts, r.PathValue("name"))
		if m.startErr == "" {
			m.running[r.PathValue("name")] = true
		}

		restoreTestReply(w, http.StatusAccepted, api.ResponseRaw{Type: api.AsyncResponse, Status: api.OperationCreated.String(), StatusCode: int(api.OperationCreated), Operation: "/1.0/operations/start", Metadata: restoreTestOperation("start", m.startErr)})
	})

	getOperation := func(w http.ResponseWriter, r *http.Request) {
		m.mu.Lock()
		defer m.mu.Unlock()

		restoreTestReply(w, http.StatusOK, api.ResponseRaw{Type: api.SyncResponse, Status: api.Success.String(), StatusCode: int(api.Success), Metadata: restoreTestOperation(r.PathValue("id"), m.startErr)})
	}

	mux.HandleFunc("/1.0/operations/{id}", getOperation)
	mux.HandleFunc("/1.0/operations/{id}/wait", getOperation)

	server := httptest.NewUnstartedServer(mux)
	server.TLS = &tls.Config{Certificates: []tls.Certificate{cert.KeyPair()}}
	server.StartTLS()

	return server
}

// result returns the starts asked for and whether the instance runs.
func (m *issue113Member) result(name string) ([]string, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()

	return slices.Clone(m.starts), m.running[name]
}

// issue113Target is the near-live target client: it places the copy on member B, and its rename and start can fail.
type issue113Target struct {
	*nearLiveTestTarget

	member       string
	rename       string
	startPower   string
	devices      map[string]map[string]string
	refuseDelete bool
}

// place records the instance as held by the target member.
func (t *issue113Target) place(name string) error {
	return t.st.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		_, err := tx.Tx().ExecContext(ctx, "UPDATE instances SET node_id = (SELECT id FROM nodes WHERE name = ?) WHERE name = ?", t.member, name)
		if err != nil || t.devices == nil {
			return err
		}

		id, err := dbCluster.GetInstanceID(ctx, tx.Tx(), api.ProjectDefaultName, name)
		if err != nil {
			return err
		}

		devices, err := dbCluster.APIToDevices(t.devices)
		if err != nil {
			return err
		}

		return dbCluster.UpdateInstanceDevices(ctx, tx.Tx(), id, devices)
	})
}

// RenameInstance renames the copy and places it on the target member, failing before the rename or after it committed if set to.
func (t *issue113Target) RenameInstance(name string, req api.InstancePost) (incus.Operation, error) {
	if t.rename == "fail" {
		err := t.place(name)
		if err != nil {
			return nil, err
		}

		return nil, errors.New("Injected rename failure")
	}

	op, err := t.nearLiveTestTarget.RenameInstance(name, req)
	if err != nil {
		return nil, err
	}

	err = op.Wait()
	if err != nil {
		return nil, err
	}

	err = t.place(req.Name)
	if err != nil {
		return nil, err
	}

	if t.rename == "commit" {
		return &nearLiveTestOperation{err: errors.New("Injected failure after the rename committed")}, nil
	}

	return &nearLiveTestOperation{}, nil
}

// DeleteInstance refuses to delete the copy if set to, as a rollback's cleanup may fail.
func (t *issue113Target) DeleteInstance(name string) (incus.Operation, error) {
	if t.refuseDelete {
		return nil, errors.New("Injected copy delete failure")
	}

	return t.nearLiveTestTarget.DeleteInstance(name)
}

// UpdateInstanceState refuses the start, leaving the power marker a failed start's stop would leave if set to.
func (t *issue113Target) UpdateInstanceState(name string, put api.InstanceStatePut, etag string) (incus.Operation, error) {
	if put.Action != "start" || t.startPower == "" {
		return t.nearLiveTestTarget.UpdateInstanceState(name, put, etag)
	}

	t.started = append(t.started, name)

	err := t.st.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		id, err := dbCluster.GetInstanceID(ctx, tx.Tx(), api.ProjectDefaultName, name)
		if err != nil {
			return err
		}

		if t.startPower == "none" {
			return tx.DeleteInstanceConfigKey(ctx, id, "volatile.last_state.power")
		}

		return tx.UpdateInstancePowerState(int(id), t.startPower)
	})
	if err != nil {
		return nil, err
	}

	return nil, errors.New("Injected start failure")
}

// issue113DeleteFailingSource is a near-live source whose delete fails before removing anything.
type issue113DeleteFailingSource struct {
	*nearLiveTestSource
}

// Delete fails without deleting the instance.
func (i *issue113DeleteFailingSource) Delete(_ bool, _ bool) error {
	return errors.New("Injected delete failure")
}

// ForEachDependentDiskType gives the instances of the other restore tests no dependent disks.
func (i *restoreTestInstance) ForEachDependentDiskType(_ func(deviceConfig.DeviceNamed) error) error {
	return nil
}

// issue113RestoreInstance is a restore test instance with one dependent disk.
type issue113RestoreInstance struct {
	*restoreTestInstance

	volume string
}

// ForEachDependentDiskType visits the dependent disk of the instance.
func (i *issue113RestoreInstance) ForEachDependentDiskType(action func(deviceConfig.DeviceNamed) error) error {
	return action(deviceConfig.DeviceNamed{Name: "data", Config: deviceConfig.Device{"type": "disk", "pool": daemonTestSuiteDefaultStoragePool, "source": i.volume, "path": "/mnt", "dependent": "true"}})
}

// evacuation sets the local member up as evacuating with member B as the only target, served by a fake member.
func (s *issue113TestSuite) evacuation() (*state.State, *issue113Member) {
	st := s.d.State()
	member := &issue113Member{running: map[string]bool{}}
	server := member.serve(st.Endpoints.NetworkCert())
	s.T().Cleanup(server.Close)

	err := st.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		err := tx.UpdateNodeStatus(1, db.ClusterMemberStateEvacuating)
		if err != nil {
			return err
		}

		_, err = tx.CreateNode("B", server.Listener.Addr().String())
		if err != nil {
			return err
		}

		err = tx.SetNodeHeartbeat(server.Listener.Addr().String(), time.Now())
		if err != nil {
			return err
		}

		return tx.SetNodeHeartbeat("0.0.0.0", time.Now())
	})
	s.Req.NoError(err)

	return st, member
}

// source creates a running container with its volume records and those of its temporary copy.
func (s *issue113TestSuite) source(st *state.State, name string, config map[string]string) (*nearLiveTestSource, string) {
	req := s.Require()

	arch, err := osarch.ArchitectureGetLocalID()
	req.NoError(err)

	instConfig := map[string]string{"volatile.last_state.power": instance.PowerStateRunning}
	maps.Copy(instConfig, config)

	inst, op, _, err := instance.CreateInternal(st, db.InstanceArgs{Type: instancetype.Container, Name: name, Architecture: arch, Config: instConfig}, nil, true, true, false)
	req.NoError(err)
	op.Done(nil)

	tmpName, err := instance.MoveTemporaryName(inst)
	req.NoError(err)

	err = st.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		poolID, err := tx.GetStoragePoolID(ctx, daemonTestSuiteDefaultStoragePool)
		if err != nil {
			return err
		}

		for _, volName := range []string{name, tmpName} {
			_, err = tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, volName, "", db.StoragePoolVolumeTypeContainer, poolID, nil, db.StoragePoolVolumeContentTypeFS, time.Now())
			if err != nil {
				return err
			}
		}

		return nil
	})
	req.NoError(err)

	inst, err = instance.LoadByProjectAndName(st, api.ProjectDefaultName, name)
	req.NoError(err)

	return &nearLiveTestSource{Instance: inst}, tmpName
}

// options returns evacuation options running the near-live migration for refresh moves and the real evacuation callback for starts on the target, recording each call.
func (s *issue113TestSuite) options(st *state.State, target *issue113Target, calls *[]string) evacuateOpts {
	evacuationCallback := evacuateMigrateInstance(nil)

	return evacuateOpts{
		s:             st,
		srcMemberName: "none",
		stopInstance: func(_ *state.State, _ instance.Instance, _ string) error {
			*calls = append(*calls, "stop")
			return nil
		},
		migrateInstance: func(ctx context.Context, st *state.State, inst instance.Instance, src *db.NodeInfo, dst *db.NodeInfo, action string, start bool, op *operations.Operation) (bool, error) {
			*calls = append(*calls, fmt.Sprintf("%s %s %v", action, inst.Location(), start))
			if action == "refresh-migrate" {
				rendered, _, err := inst.Render()
				if err != nil {
					return false, err
				}

				info, ok := rendered.(*api.Instance)
				if !ok {
					return false, errors.New("Unexpected instance render")
				}

				return false, migrateInstanceNearLive(ctx, st, inst, target, info, src, nil, op, func(api.Operation) {})
			}

			// Only an instance already on the target goes through the real callback, which then just starts it.
			if inst.Location() != dst.Name {
				return false, errors.New("Unexpected migration from the evacuated member")
			}

			return evacuationCallback(ctx, st, inst, src, dst, action, start, op)
		},
		op: &operations.Operation{},
	}
}

// target returns the near-live target client for the source.
func (s *issue113TestSuite) target(st *state.State, source *nearLiveTestSource) *issue113Target {
	client, err := incus.ConnectIncusUnix(st.OS.GetUnixSocket(), nil)
	s.Req.NoError(err)

	return &issue113Target{nearLiveTestTarget: &nearLiveTestTarget{InstanceServer: client, st: st, source: source}, member: "B"}
}

// record returns the location and power marker of the instance, or the lookup error.
func (s *issue113TestSuite) record(st *state.State, name string) (string, string, error) {
	inst, err := instance.LoadByProjectAndName(st, api.ProjectDefaultName, name)
	if err != nil {
		return "", "", err
	}

	return inst.Location(), inst.LocalConfig()["volatile.last_state.power"], nil
}

// TestEvacuationReportsStrandedCopy checks that a copy left under its temporary name is reported, not taken for a deleted instance.
func (s *issue113TestSuite) TestEvacuationReportsStrandedCopy() {
	st, member := s.evacuation()
	source, tmpName := s.source(st, "stranded", nil)
	target := s.target(st, source)
	target.rename = "fail"

	var calls []string
	started, err := evacuateMoveInstanceStep(context.Background(), source, evacuateInstancePlan{action: "refresh-migrate", isRunning: true}, s.options(st, target, &calls))
	s.Req.Error(err)
	s.False(started)
	s.ErrorContains(err, "Injected rename failure")
	s.ErrorContains(err, fmt.Sprintf("%q", tmpName))
	s.ErrorContains(err, `"B"`)
	s.Equal([]string{"refresh-migrate none true"}, calls)
	s.Empty(target.started)

	_, _, err = s.record(st, "stranded")
	s.True(api.StatusErrorCheck(err, http.StatusNotFound), "real name present: %v", err)

	location, power, err := s.record(st, tmpName)
	s.Req.NoError(err)
	s.Equal("B", location)
	s.Empty(power, "temporary copy marked")
	starts, _ := member.result("stranded")
	s.Empty(starts)
}

// TestEvacuationCommittedRename checks that a rename failing after it committed leaves the instance marked, started on its target and the failure reported.
func (s *issue113TestSuite) TestEvacuationCommittedRename() {
	st, member := s.evacuation()

	// A dependent volume recorded on the target only, as after its transfer and the source's cleanup.
	err := st.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		poolID, err := tx.GetStoragePoolID(ctx, daemonTestSuiteDefaultStoragePool)
		if err != nil {
			return err
		}

		volID, err := tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, "data113", "", db.StoragePoolVolumeTypeCustom, poolID, map[string]string{"dependent": "true"}, db.StoragePoolVolumeContentTypeFS, time.Now())
		if err != nil {
			return err
		}

		_, err = tx.Tx().ExecContext(ctx, "UPDATE storage_volumes SET node_id = (SELECT id FROM nodes WHERE name = 'B') WHERE id = ?", volID)

		return err
	})
	s.Req.NoError(err)

	for _, dependent := range []bool{false, true} {
		name := fmt.Sprintf("committed-%v", dependent)
		s.Run(name, func() {
			req := s.Require()
			member.mu.Lock()
			member.starts = nil
			member.mu.Unlock()

			source, tmpName := s.source(st, name, nil)
			target := s.target(st, source)
			target.rename = "commit"
			if dependent {
				target.devices = map[string]map[string]string{"data": {"type": "disk", "pool": daemonTestSuiteDefaultStoragePool, "source": "data113", "path": "/mnt", "dependent": "true"}}
			}

			var calls []string
			started, err := evacuateMoveInstanceStep(context.Background(), source, evacuateInstancePlan{action: "refresh-migrate", isRunning: true}, s.options(st, target, &calls))
			req.Error(err)
			s.True(started, "the start on the target is reported along with the kept copy's error")
			s.ErrorContains(err, "Injected failure after the rename committed")
			s.ErrorContains(err, fmt.Sprintf("%q", tmpName))
			s.ErrorContains(err, `"B"`)
			s.NotContains(err.Error(), "failed listing")
			s.Equal([]string{"refresh-migrate none true", "migrate B true"}, calls)
			s.Empty(target.started)
			starts, running := member.result(name)
			s.Equal([]string{name}, starts)
			s.True(running)

			location, power, err := s.record(st, name)
			req.NoError(err)
			s.Equal("B", location)
			s.Equal(instance.PowerStateRunning, power)
		})
	}
}

// TestEvacuationStartsInstanceLeftOnTarget checks that an instance which a failed move left stopped on its target is started there, whatever its power marker and autostart setting.
func (s *issue113TestSuite) TestEvacuationStartsInstanceLeftOnTarget() {
	st, member := s.evacuation()

	tests := []struct {
		name       string
		config     map[string]string
		startPower string
		startErr   string
	}{
		{name: "stopped-marker", startPower: instance.PowerStateStopped},
		{name: "missing-marker", startPower: "none"},
		{name: "autostart-off", config: map[string]string{"boot.autostart": "false"}},
		{name: "start-fails-again", startPower: instance.PowerStateStopped, startErr: "Injected target member start failure"},
	}

	for _, tt := range tests {
		s.Run(tt.name, func() {
			member.mu.Lock()
			member.starts = nil
			member.startErr = tt.startErr
			member.mu.Unlock()

			source, _ := s.source(st, tt.name, tt.config)
			target := s.target(st, source)
			target.startPower = tt.startPower

			var calls []string
			started, err := evacuateMoveInstanceStep(context.Background(), source, evacuateInstancePlan{action: "refresh-migrate", isRunning: true}, s.options(st, target, &calls))
			s.Equal(tt.startErr == "", started)
			if tt.startErr != "" {
				s.ErrorContains(err, tt.startErr)
			} else {
				s.NoError(err)
				_, running := member.result(tt.name)
				s.True(running)
			}

			s.Equal([]string{tt.name}, target.started)
			s.Equal([]string{"refresh-migrate none true", "migrate B true"}, calls)
			starts, _ := member.result(tt.name)
			s.Equal([]string{tt.name}, starts)
		})
	}
}

// TestEvacuationSourceDeleteFailure checks that a source whose delete failed after the final transfer is not moved again, unlike one whose move failed before it.
func (s *issue113TestSuite) TestEvacuationSourceDeleteFailure() {
	st, member := s.evacuation()

	s.Run("delete-fails", func() {
		req := s.Require()
		source, tmpName := s.source(st, "delete-fails", nil)
		target := s.target(st, source)

		var calls []string
		started, err := evacuateMoveInstanceStep(context.Background(), &issue113DeleteFailingSource{nearLiveTestSource: source}, evacuateInstancePlan{action: "refresh-migrate", isRunning: true}, s.options(st, target, &calls))
		req.Error(err)
		s.False(started)
		s.ErrorContains(err, "Injected delete failure")
		s.ErrorContains(err, fmt.Sprintf("%q", tmpName))
		s.ErrorContains(err, `"B"`)
		s.Equal([]string{"refresh-migrate none true"}, calls)
		s.Empty(target.started)

		location, _, err := s.record(st, "delete-fails")
		req.NoError(err)
		s.Equal("none", location)

		_, _, err = s.record(st, tmpName)
		req.NoError(err)
		starts, _ := member.result("delete-fails")
		s.Empty(starts)
	})

	// The copy outlives a failed rollback, which alone must not stop the source from being moved again.
	s.Run("fails-before-handover", func() {
		source, tmpName := s.source(st, "before-handover", nil)
		target := s.target(st, source)
		target.failFinal = true
		target.refuseDelete = true

		var calls []string
		started, err := evacuateMoveInstanceStep(context.Background(), source, evacuateInstancePlan{action: "refresh-migrate", isRunning: true}, s.options(st, target, &calls))
		s.False(started)
		s.ErrorContains(err, "Unexpected migration from the evacuated member")
		s.Equal([]string{"refresh-migrate none true", "migrate none true"}, calls)

		_, _, err = s.record(st, tmpName)
		s.NoError(err)
	})
}

// TestRestoreRefusesDependentVolumeBackups checks that a restore refuses a return that would delete stored backups of a dependent volume on the member holding the instance, before stopping it.
func (s *issue113TestSuite) TestRestoreRefusesDependentVolumeBackups() {
	st := s.d.State()
	cert := st.Endpoints.NetworkCert()

	arch, err := osarch.ArchitectureGetLocalID()
	s.Req.NoError(err)

	err = st.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		_, err := dbCluster.CreateInstance(ctx, tx.Tx(), dbCluster.Instance{Project: api.ProjectDefaultName, Name: "c1", Node: "none", Type: instancetype.Container, Architecture: arch, CreationDate: time.Now()})

		return err
	})
	s.Req.NoError(err)

	tests := []struct {
		name         string
		holderBackup bool
		originBackup bool
	}{
		{name: "holder-backup", holderBackup: true},
		{name: "no-backup"},
		{name: "origin-backup", originBackup: true},
	}

	for i, tt := range tests {
		s.Run(tt.name, func() {
			req := s.Require()
			volName := fmt.Sprintf("restore%d", i)
			memberName := fmt.Sprintf("holder%d", i)

			record := &restoreTestRecord{status: api.Running, config: map[string]string{"volatile.evacuate.origin": "none", restoreTestPower: instance.PowerStateRunning}}
			if tt.holderBackup {
				record.migrateErr = "Injected refusal of the holding member"
			}

			server := restoreTestMember(record, cert)
			defer server.Close()

			err := st.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
				memberID, err := tx.CreateNode(memberName, server.Listener.Addr().String())
				if err != nil {
					return err
				}

				poolID, err := tx.GetStoragePoolID(ctx, daemonTestSuiteDefaultStoragePool)
				if err != nil {
					return err
				}

				// The volume moved to the holding member with the instance.
				volID, err := tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, volName, "", db.StoragePoolVolumeTypeCustom, poolID, map[string]string{"dependent": "true"}, db.StoragePoolVolumeContentTypeFS, time.Now())
				if err != nil {
					return err
				}

				_, err = tx.Tx().ExecContext(ctx, "UPDATE storage_volumes SET node_id = ? WHERE id = ?", memberID, volID)
				if err != nil {
					return err
				}

				if tt.holderBackup {
					err = tx.CreateStoragePoolVolumeBackup(ctx, db.StoragePoolVolumeBackup{VolumeID: volID, Name: volName + "/b1", CreationDate: time.Now()})
					if err != nil {
						return err
					}
				}

				if !tt.originBackup {
					return nil
				}

				// A same-named volume with a stored backup on the origin, which the return doesn't touch.
				originVolID, err := tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, volName, "", db.StoragePoolVolumeTypeCustom, poolID, map[string]string{"dependent": "true"}, db.StoragePoolVolumeContentTypeFS, time.Now())
				if err != nil {
					return err
				}

				return tx.CreateStoragePoolVolumeBackup(ctx, db.StoragePoolVolumeBackup{VolumeID: originVolID, Name: volName + "/origin", CreationDate: time.Now()})
			})
			req.NoError(err)

			load := instance.Load
			instance.Load = func(_ *state.State, _ db.InstanceArgs, _ api.Project) (instance.Instance, error) {
				record.mu.Lock()
				defer record.mu.Unlock()

				return &restoreTestInstance{record: record, location: "none", migration: "migrate", config: maps.Clone(record.config)}, nil
			}

			defer func() { instance.Load = load }()

			inst := &issue113RestoreInstance{restoreTestInstance: &restoreTestInstance{record: record, location: memberName, migration: "migrate", config: maps.Clone(record.config)}, volume: volName}
			err = restoreClusterMemberFunc(inst, &operations.Operation{}, "none", nil, st)

			record.mu.Lock()
			defer record.mu.Unlock()

			if tt.holderBackup {
				s.ErrorContains(err, fmt.Sprintf("Can't restore instance %q in project %q", "c1", api.ProjectDefaultName))
				s.ErrorContains(err, fmt.Sprintf("which would delete their stored backups (%s/%s: b1)", daemonTestSuiteDefaultStoragePool, volName))
				s.Zero(record.stops, "stopped before the refusal")
				s.Zero(record.migrations)
				s.Equal(api.Running, record.status)

				return
			}

			s.NoError(err)
			s.Equal(1, record.stops)
			s.Equal(1, record.migrations)
			s.Equal([]bool{false}, record.starts)
		})
	}
}
