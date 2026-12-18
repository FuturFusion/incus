package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	clusterRequest "github.com/lxc/incus/v7/internal/server/cluster/request"
	"github.com/lxc/incus/v7/internal/server/db"
	dbCluster "github.com/lxc/incus/v7/internal/server/db/cluster"
	"github.com/lxc/incus/v7/internal/server/db/warningtype"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/request"
	"github.com/lxc/incus/v7/internal/server/state"
	internalUtil "github.com/lxc/incus/v7/internal/util"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/logger"
)

const healTestWarning = "Moved instance away from its offline cluster member; its stored backups stay there"

// healTestLogger records the warnings logged while the daemon runs.
type healTestLogger struct {
	logger.Logger

	mu       sync.Mutex
	warnings []logger.Ctx
}

// Warn records the warning about stored backups left behind and passes everything on.
func (l *healTestLogger) Warn(msg string, args ...logger.Ctx) {
	if msg == healTestWarning {
		l.mu.Lock()
		l.warnings = append(l.warnings, args...)
		l.mu.Unlock()
	}

	l.Logger.Warn(msg, args...)
}

// createHealSharedPool creates the shared pool "shared", backed by fake ceph tools that only report their version.
func (s *instanceMoveTestSuite) createHealSharedPool() {
	binDir := s.T().TempDir()
	for _, name := range []string{"ceph", "rbd"} {
		err := os.WriteFile(filepath.Join(binDir, name), []byte("#!/bin/sh\necho 'ceph version 19.2.0 (0) squid (stable)'\n"), 0o755)
		s.Req.NoError(err)
	}

	s.T().Setenv("PATH", binDir)

	_, err := dbStoragePoolCreateAndUpdateCache(context.Background(), s.d.State(), "shared", "", "ceph", map[string]string{})
	s.Req.NoError(err)

	// The target creates the instance's mount point under the pool's directory.
	s.Req.NoError(os.MkdirAll(internalUtil.VarPath("storage-pools", "shared", "containers"), 0o711))
}

// setupHealInstance creates container "c1" on the pool, held by the offline member "A", with its evacuation origin set and optionally stored backups.
func (s *instanceMoveTestSuite) setupHealInstance(pool string, withBackups bool) (instance.Instance, []moveBackup) {
	st := s.d.State()
	inst := s.createDependentInstance("c1", pool, nil)

	var backups []moveBackup
	if withBackups {
		backups = s.seedMoveBackups(inst)
	}

	s.Req.NoError(inst.VolatileSet(map[string]string{"volatile.evacuate.origin": "A"}))

	err := st.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		local, err := tx.GetNodeByName(ctx, st.ServerName)
		if err != nil {
			return err
		}

		err = tx.SetNodeHeartbeat(local.Address, time.Now())
		if err != nil {
			return err
		}

		_, err = tx.CreateNode("A", "10.0.0.3:8443")
		if err != nil {
			return err
		}

		err = tx.SetNodeHeartbeat("10.0.0.3:8443", time.Now().Add(-time.Hour))
		if err != nil {
			return err
		}

		poolID, err := tx.GetStoragePoolID(ctx, pool)
		if err != nil {
			return err
		}

		return tx.UpdateInstanceNode(ctx, api.ProjectDefaultName, "c1", "c1", "A", poolID, db.StoragePoolVolumeTypeContainer)
	})
	s.Req.NoError(err)

	inst, err = instance.LoadByProjectAndName(st, api.ProjectDefaultName, "c1")
	s.Req.NoError(err)
	s.Req.Equal("A", inst.Location())

	return inst, backups
}

// healTestRequest builds the move of "c1" to the local member, as the healing leader sends it unless changed by the arguments.
func (s *instanceMoveTestSuite) healTestRequest(userAgent string, protocol string, forwardedUser string) *http.Request {
	req := httptest.NewRequest(http.MethodPost, "/1.0/instances/c1?target="+s.d.State().ServerName, strings.NewReader(`{"migration": true}`))
	req.SetPathValue("name", "c1")
	req.Header.Set("User-Agent", userAgent)
	if forwardedUser != "" {
		req.Header.Set(request.HeaderForwardedUsername, forwardedUser)
	}

	return req.WithContext(context.WithValue(req.Context(), request.CtxProtocol, protocol))
}

// healTestMove sends the move to the clustered daemon and returns the status and, for an operation, its result.
func (s *instanceMoveTestSuite) healTestMove(req *http.Request, sharedPool bool) (int, string, error) {
	s.d.serverClustered = true
	defer func() { s.d.serverClustered = false }()

	resp := instancePost(s.d, req)

	// The shared pool is only treated as remote when it is really loaded, also by the operation.
	if sharedPool {
		s.d.os.MockMode = false
		defer func() { s.d.os.MockMode = true }()
	}

	rec := httptest.NewRecorder()
	s.Require().NoError(resp.Render(rec))
	if rec.Code != http.StatusAccepted {
		return rec.Code, rec.Body.String(), nil
	}

	op, err := operations.OperationGetInternal(resp.String())
	s.Require().NoError(err)

	// The fixtures must outlive the operation, so a stuck one is left to the test timeout.
	return rec.Code, rec.Body.String(), op.Wait(context.Background())
}

// healTestWarnings returns the persistent warnings recorded for the instance.
func (s *instanceMoveTestSuite) healTestWarnings(inst instance.Instance) []dbCluster.Warning {
	var all []dbCluster.Warning
	err := s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		var err error
		all, err = dbCluster.GetWarnings(ctx, tx.Tx())

		return err
	})
	s.Req.NoError(err)

	var warnings []dbCluster.Warning
	for _, warning := range all {
		if warning.EntityTypeCode == dbCluster.TypeInstance && warning.EntityID == inst.ID() {
			warnings = append(warnings, warning)
		}
	}

	return warnings
}

// TestHealMovesInstanceWithStoredBackups checks that healing moves a shared-storage instance with stored backups away from an offline member and tells the operator.
func (s *instanceMoveTestSuite) TestHealMovesInstanceWithStoredBackups() {
	s.createHealSharedPool()
	inst, backups := s.setupHealInstance("shared", true)

	warnLog := &healTestLogger{Logger: logger.Log}
	logger.Log = warnLog
	defer func() { logger.Log = warnLog.Logger }()

	code, body, err := s.healTestMove(s.healTestRequest(clusterRequest.UserAgentNotifier, "cluster", ""), true)
	s.Req.Equal(http.StatusAccepted, code, body)
	s.Req.NoError(err)

	moved, err := instance.LoadByProjectAndName(s.d.State(), api.ProjectDefaultName, "c1")
	s.Req.NoError(err)
	s.Equal(s.d.State().ServerName, moved.Location())
	s.NotContains(moved.LocalConfig(), "volatile.evacuate.origin")
	s.requireMoveBackups(inst.Name(), inst.ID(), inst.Name(), backups)

	warnLog.mu.Lock()
	logged := warnLog.warnings
	warnLog.mu.Unlock()
	s.Req.Len(logged, 1)
	s.Equal("A", logged[0]["source"])
	s.Equal(s.d.State().ServerName, logged[0]["target"])
	s.Equal("c1", logged[0]["instance"])
	s.Contains(logged[0]["backups"], "b1")
	s.Contains(logged[0]["backups"], "b2")

	warnings := s.healTestWarnings(inst)
	s.Req.Len(warnings, 1)
	s.Equal("Instance moved away from its stored backups", warningtype.TypeNames[warnings[0].TypeCode])
	s.Equal(s.d.State().ServerName, warnings[0].Node)
	s.Equal(api.ProjectDefaultName, warnings[0].Project)
	s.True(warnings[0].TypeCode.SurvivesRestart())
	s.Contains(warnings[0].LastMessage, `"A"`)
	s.Contains(warnings[0].LastMessage, "b1")
}

// TestHealMovesInstanceWithoutBackups checks that healing an instance without stored backups keeps its evacuation origin and warns about nothing.
func (s *instanceMoveTestSuite) TestHealMovesInstanceWithoutBackups() {
	s.createHealSharedPool()
	inst, _ := s.setupHealInstance("shared", false)

	warnLog := &healTestLogger{Logger: logger.Log}
	logger.Log = warnLog
	defer func() { logger.Log = warnLog.Logger }()

	code, body, err := s.healTestMove(s.healTestRequest(clusterRequest.UserAgentNotifier, "cluster", ""), true)
	s.Req.Equal(http.StatusAccepted, code, body)
	s.Req.NoError(err)

	moved, err := instance.LoadByProjectAndName(s.d.State(), api.ProjectDefaultName, "c1")
	s.Req.NoError(err)
	s.Equal(s.d.State().ServerName, moved.Location())
	s.Equal("A", moved.LocalConfig()["volatile.evacuate.origin"])

	warnLog.mu.Lock()
	logged := warnLog.warnings
	warnLog.mu.Unlock()
	s.Empty(logged)
	s.Empty(s.healTestWarnings(inst))
}

// TestHealRefusesOtherMovesWithStoredBackups checks that only the healing leader's request moves an instance with stored backups away from an offline member.
func (s *instanceMoveTestSuite) TestHealRefusesOtherMovesWithStoredBackups() {
	inst, backups := s.setupHealInstance(daemonTestSuiteDefaultStoragePool, true)

	// A request forwarded by another member keeps its own headers, so a forged empty identity comes before the real one.
	forged := s.healTestRequest(clusterRequest.UserAgentNotifier, "cluster", "")
	forged.Header.Add(request.HeaderForwardedUsername, "")
	forged.Header.Add(request.HeaderForwardedUsername, "admin")

	for name, req := range map[string]*http.Request{
		"client_user_agent":     s.healTestRequest(clusterRequest.UserAgentClient, "cluster", ""),
		"forwarded_user":        s.healTestRequest(clusterRequest.UserAgentNotifier, "cluster", "admin"),
		"forged_forwarded_user": forged,
		"tls_protocol":          s.healTestRequest(clusterRequest.UserAgentNotifier, "tls", ""),
	} {
		s.Run(name, func() {
			code, body, err := s.healTestMove(req, false)
			s.Require().NoError(err)
			s.Equal(http.StatusBadRequest, code)
			s.Contains(body, "Instances with backups cannot be moved")
		})
	}

	current, err := instance.LoadByProjectAndName(s.d.State(), api.ProjectDefaultName, "c1")
	s.Req.NoError(err)
	s.Equal("A", current.Location())
	s.Equal("A", current.LocalConfig()["volatile.evacuate.origin"])
	s.requireMoveBackups(inst.Name(), inst.ID(), inst.Name(), backups)
	s.Empty(s.healTestWarnings(inst))
}

// TestHealRefusesStoredBackupsOnLocalPool checks that the healing request doesn't move an instance with stored backups off a local pool.
func (s *instanceMoveTestSuite) TestHealRefusesStoredBackupsOnLocalPool() {
	inst, backups := s.setupHealInstance(daemonTestSuiteDefaultStoragePool, true)

	code, body, err := s.healTestMove(s.healTestRequest(clusterRequest.UserAgentNotifier, "cluster", ""), false)
	s.Req.Equal(http.StatusAccepted, code, body)
	s.requireStoredBackupsRefusal(err)

	current, err := instance.LoadByProjectAndName(s.d.State(), api.ProjectDefaultName, "c1")
	s.Req.NoError(err)
	s.Equal("A", current.Location())
	s.Equal("A", current.LocalConfig()["volatile.evacuate.origin"])
	s.requireMoveBackups(inst.Name(), inst.ID(), inst.Name(), backups)
	s.Empty(s.healTestWarnings(inst))
}

// TestHealFollowsEvacuationPolicyWithStoredBackups checks that healing moves only the instances with stored backups that their evacuation policy lets it move.
func (s *instanceMoveTestSuite) TestHealFollowsEvacuationPolicyWithStoredBackups() {
	st := s.d.State()
	policies := map[string]string{"kept": "stop", "moved": "migrate"}
	for name := range policies {
		inst := s.createDependentInstance(name, daemonTestSuiteDefaultStoragePool, nil)
		s.seedMoveBackups(inst)
	}

	err := st.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		local, err := tx.GetNodeByName(ctx, st.ServerName)
		if err != nil {
			return err
		}

		err = tx.SetNodeHeartbeat(local.Address, time.Now())
		if err != nil {
			return err
		}

		_, err = tx.CreateNode("A", "10.0.0.3:8443")
		if err != nil {
			return err
		}

		err = tx.SetNodeHeartbeat("10.0.0.3:8443", time.Now().Add(-time.Hour))
		if err != nil {
			return err
		}

		poolID, err := tx.GetStoragePoolID(ctx, daemonTestSuiteDefaultStoragePool)
		if err != nil {
			return err
		}

		for name, policy := range policies {
			id, err := tx.GetInstanceID(ctx, api.ProjectDefaultName, name)
			if err != nil {
				return err
			}

			err = tx.UpdateInstanceConfig(id, map[string]string{"cluster.evacuate": policy})
			if err != nil {
				return err
			}

			err = tx.UpdateInstanceNode(ctx, api.ProjectDefaultName, name, name, "A", poolID, db.StoragePoolVolumeTypeContainer)
			if err != nil {
				return err
			}
		}

		return nil
	})
	s.Req.NoError(err)

	// Healing hands the instances it moves to this callback, which records them instead.
	var mu sync.Mutex
	var dispatched []string
	migrate := func(_ context.Context, _ *state.State, inst instance.Instance, _ *db.NodeInfo, _ *db.NodeInfo, _ string, _ bool, _ *operations.Operation) (bool, error) {
		mu.Lock()
		dispatched = append(dispatched, inst.Name())
		mu.Unlock()

		return false, nil
	}

	err = evacuateClusterMember(context.Background(), st, &operations.Operation{}, "A", "heal", nil, migrate)
	s.Req.NoError(err)
	s.Equal([]string{"moved"}, dispatched)

	kept, err := instance.LoadByProjectAndName(st, api.ProjectDefaultName, "kept")
	s.Req.NoError(err)
	s.Equal("A", kept.Location())
	s.Empty(kept.LocalConfig()["volatile.evacuate.origin"])
}
