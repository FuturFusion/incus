package main

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/suite"

	clusterConfig "github.com/lxc/incus/v7/internal/server/cluster/config"
	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/internal/server/db/operationtype"
	"github.com/lxc/incus/v7/internal/server/operations"
)

// issue277HealTestSuite checks that healing only acts on members that still need it.
type issue277HealTestSuite struct {
	daemonTestSuite
}

// TestIssue277HealTestSuite runs the healing re-check regression tests.
func TestIssue277HealTestSuite(t *testing.T) {
	suite.Run(t, &issue277HealTestSuite{})
}

// runHealTask adds offline members, runs the statements and one healing run as leader, and returns the heal operation's result.
func (s *issue277HealTestSuite) runHealTask(healingThreshold string, members []string, heartbeatAges map[string]time.Duration, statements ...string) error {
	ctx := context.Background()
	st := s.d.State()

	var newConfig *clusterConfig.Config
	var ids []int64
	err := st.DB.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
		attemptIDs := make([]int64, len(members))

		err := tx.UpdateClusterConfig(map[string]string{
			"cluster.healing_delay":     "0",
			"cluster.healing_threshold": healingThreshold,
			"cluster.offline_threshold": "20",
		})
		if err != nil {
			return err
		}

		for i, name := range members {
			// An address without a port skips the ping check.
			address := fmt.Sprintf("192.0.2.%d", i+1)

			attemptIDs[i], err = tx.CreateNode(name, address)
			if err != nil {
				return err
			}

			age, ok := heartbeatAges[name]
			if !ok {
				age = time.Hour
			}

			err = tx.SetNodeHeartbeat(address, time.Now().Add(-age))
			if err != nil {
				return err
			}
		}

		err = tx.SetNodeHeartbeat("0.0.0.0", time.Now())
		if err != nil {
			return err
		}

		// Record every state change made after the fixtures are in place.
		attemptStatements := append(statements,
			"CREATE TABLE issue277_audit (id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT NOT NULL, old_state INTEGER NOT NULL, new_state INTEGER NOT NULL)",
			"CREATE TRIGGER issue277_audit AFTER UPDATE OF state ON nodes BEGIN INSERT INTO issue277_audit (name, old_state, new_state) VALUES (NEW.name, OLD.state, NEW.state); END",
		)

		for _, stmt := range attemptStatements {
			_, err = tx.Tx().ExecContext(ctx, stmt)
			if err != nil {
				return fmt.Errorf("Failed running %q: %w", stmt, err)
			}
		}

		loadedConfig, err := clusterConfig.Load(ctx, tx)
		if err != nil {
			return err
		}

		ids = attemptIDs
		newConfig = loadedConfig

		return nil
	})
	s.Req.NoError(err)
	s.Req.IsIncreasing(ids)

	s.d.globalConfigMu.Lock()
	oldConfig := s.d.globalConfig
	s.d.globalConfig = newConfig
	s.d.globalConfigMu.Unlock()

	defer func() {
		s.d.globalConfigMu.Lock()
		s.d.globalConfig = oldConfig
		s.d.globalConfigMu.Unlock()
	}()

	oldGateway := s.d.gateway
	s.d.gateway = &issue251Gateway{Gateway: oldGateway, leader: st.LocalConfig.ClusterAddress()}
	defer func() { s.d.gateway = oldGateway }()

	before := operations.Clone()

	run, _ := autoHealClusterTask(s.d)
	runCtx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()

	run(runCtx)

	var healOps []*operations.Operation
	for id, op := range operations.Clone() {
		_, existed := before[id]
		if !existed && op.Type() == operationtype.ClusterHeal {
			healOps = append(healOps, op)
		}
	}

	s.Req.Len(healOps, 1)

	waitCtx, waitCancel := context.WithTimeout(ctx, 10*time.Second)
	defer waitCancel()

	return healOps[0].Wait(waitCtx)
}

// readMembers returns the named members and the state changes recorded for each member.
func (s *issue277HealTestSuite) readMembers(names ...string) (map[string]db.NodeInfo, map[string][]string) {
	var infos map[string]db.NodeInfo
	var changes map[string][]string
	err := s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		attemptInfos := make(map[string]db.NodeInfo, len(names))
		for _, name := range names {
			info, err := tx.GetNodeByName(ctx, name)
			if err != nil {
				return err
			}

			attemptInfos[name] = info
		}

		rows, err := tx.Tx().QueryContext(ctx, "SELECT name, old_state, new_state FROM issue277_audit ORDER BY id")
		if err != nil {
			return err
		}

		defer func() { _ = rows.Close() }()

		attemptChanges := map[string][]string{}
		for rows.Next() {
			var name string
			var oldState, newState int

			err := rows.Scan(&name, &oldState, &newState)
			if err != nil {
				return err
			}

			attemptChanges[name] = append(attemptChanges[name], fmt.Sprintf("%d>%d", oldState, newState))
		}

		err = rows.Err()
		if err != nil {
			return err
		}

		infos = attemptInfos
		changes = attemptChanges

		return nil
	})
	s.Req.NoError(err)

	return infos, changes
}

// TestRecoveryWhileOtherMemberHeals checks that members which recovered while an earlier member was healed are left alone.
func (s *issue277HealTestSuite) TestRecoveryWhileOtherMemberHeals() {
	// B and D get a fresh heartbeat and C one past the offline threshold but not the healing one, as soon as A's healing starts.
	err := s.runHealTask("600", []string{"A", "B", "C", "D", "F", "R"}, map[string]time.Duration{"R": time.Minute},
		"UPDATE nodes SET state = 4 WHERE name IN ('D', 'F')",
		"CREATE TRIGGER issue277_recover AFTER UPDATE OF state ON nodes WHEN NEW.name = 'A' AND NEW.state = 3 BEGIN UPDATE nodes SET heartbeat = (SELECT heartbeat FROM nodes WHERE address = '0.0.0.0') WHERE name IN ('B', 'D'); UPDATE nodes SET heartbeat = (SELECT heartbeat FROM nodes WHERE name = 'R') WHERE name = 'C'; END",
	)
	s.Req.NoError(err)

	infos, changes := s.readMembers("A", "B", "C", "D", "F", "R")

	s.False(infos["B"].IsOffline(20*time.Second), "B's heartbeat is fresh")
	s.True(infos["C"].IsOffline(20*time.Second), "C is past the offline threshold")
	s.False(infos["C"].IsOffline(600*time.Second), "C isn't past the healing threshold")
	s.False(infos["D"].IsOffline(20*time.Second), "D's heartbeat is fresh")

	expectedStates := map[string]int{
		"A": db.ClusterMemberStateEvacuated,
		"B": db.ClusterMemberStateCreated,
		"C": db.ClusterMemberStateCreated,
		"D": db.ClusterMemberStateRestoring,
		"F": db.ClusterMemberStateEvacuated,
		"R": db.ClusterMemberStateCreated,
	}

	for name, expected := range expectedStates {
		s.Equal(expected, infos[name].State, "state of member %s", name)
	}

	// Only A and the still offline F were healed, F after reverting its interrupted restore.
	s.Equal(map[string][]string{
		"A": {"0>3", "3>2"},
		"F": {"4>2", "2>3", "3>2"},
	}, changes)
}

// TestRecoveryBeforeRetry checks that a member which recovered during a failed attempt isn't healed again, and that the failure is still reported.
func (s *issue277HealTestSuite) TestRecoveryBeforeRetry() {
	// B's healing fails at its last step, and B gets a fresh heartbeat when its state is reverted.
	err := s.runHealTask("30", []string{"B", "C"}, nil,
		"CREATE TRIGGER issue277_refuse BEFORE UPDATE OF state ON nodes WHEN OLD.name = 'B' AND NEW.state = 2 BEGIN SELECT RAISE(ABORT, 'Test heal of B refused'); END",
		"CREATE TRIGGER issue277_recover AFTER UPDATE OF state ON nodes WHEN NEW.name = 'B' AND OLD.state = 3 AND NEW.state = 0 BEGIN UPDATE nodes SET heartbeat = (SELECT heartbeat FROM nodes WHERE address = '0.0.0.0') WHERE name = 'B'; END",
	)
	s.Req.Error(err)
	s.Contains(err.Error(), "Test heal of B refused")

	infos, changes := s.readMembers("B", "C")

	s.False(infos["B"].IsOffline(30*time.Second), "B's heartbeat is fresh")
	s.Equal(db.ClusterMemberStateCreated, infos["B"].State, "state of member B")
	s.Equal(db.ClusterMemberStateEvacuated, infos["C"].State, "state of member C")

	// One attempt for B, then C is healed.
	s.Equal(map[string][]string{
		"B": {"0>3", "3>0"},
		"C": {"0>3", "3>2"},
	}, changes)
}

// TestMemberRemovedBeforeItsTurn checks that a member removed during the run is reported and the run goes on.
func (s *issue277HealTestSuite) TestMemberRemovedBeforeItsTurn() {
	err := s.runHealTask("30", []string{"A", "B", "C"}, nil,
		"CREATE TRIGGER issue277_remove AFTER UPDATE OF state ON nodes WHEN NEW.name = 'A' AND NEW.state = 3 BEGIN DELETE FROM nodes WHERE name = 'B'; END",
	)
	s.Req.Error(err)
	s.Contains(err.Error(), "Cluster member not found")

	infos, changes := s.readMembers("A", "C")

	s.Equal(db.ClusterMemberStateEvacuated, infos["A"].State, "state of member A")
	s.Equal(db.ClusterMemberStateEvacuated, infos["C"].State, "state of member C")
	s.Equal(map[string][]string{
		"A": {"0>3", "3>2"},
		"C": {"0>3", "3>2"},
	}, changes)
}
