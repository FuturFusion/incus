package main

import (
	"context"
	"fmt"
	"testing"
	"time"

	cowsqlcluster "github.com/cowsql/go-cowsql/cluster"
	"github.com/stretchr/testify/suite"

	clusterConfig "github.com/lxc/incus/v7/internal/server/cluster/config"
	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/internal/server/db/operationtype"
	"github.com/lxc/incus/v7/internal/server/operations"
)

// issue251Gateway reports the given address as the cluster leader.
type issue251Gateway struct {
	cowsqlcluster.Gateway

	leader string
}

// LeaderAddress returns the configured leader address.
func (g *issue251Gateway) LeaderAddress() (string, error) {
	return g.leader, nil
}

// issue251HealTestSuite exercises automatic healing after member failures.
type issue251HealTestSuite struct {
	daemonTestSuite
}

// TestIssue251HealTestSuite runs the automatic healing regression test.
func TestIssue251HealTestSuite(t *testing.T) {
	suite.Run(t, &issue251HealTestSuite{})
}

// TestHealGoesOnAfterFailingMembers checks that members whose heal keeps failing don't keep later offline members unhealed.
func (s *issue251HealTestSuite) TestHealGoesOnAfterFailingMembers() {
	ctx := context.Background()
	st := s.d.State()

	// Offline members in id order, with the refusal of their state changes (none for members that heal).
	members := []struct {
		name    string
		refusal string
	}{
		{name: "S", refusal: errInstanceStorageInUse.Error() + " (test S)"},
		{name: "A", refusal: "Test heal of A refused"},
		{name: "B"},
		{name: "C", refusal: "Test heal of C refused"},
		{name: "D"},
	}

	var newConfig *clusterConfig.Config
	var ids []int64
	err := st.DB.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
		attemptIDs := make([]int64, len(members))

		err := tx.UpdateClusterConfig(map[string]string{"cluster.healing_threshold": "30"})
		if err != nil {
			return err
		}

		for i, member := range members {
			// An address without a port skips the ping check.
			address := fmt.Sprintf("192.0.2.%d", i+1)

			attemptIDs[i], err = tx.CreateNode(member.name, address)
			if err != nil {
				return err
			}

			err = tx.SetNodeHeartbeat(address, time.Now().Add(-time.Hour))
			if err != nil {
				return err
			}

			if member.refusal == "" {
				continue
			}

			_, err = tx.Tx().ExecContext(ctx, fmt.Sprintf("CREATE TRIGGER issue251_refuse_%s BEFORE UPDATE OF state ON nodes WHEN OLD.name = '%s' BEGIN SELECT RAISE(ABORT, '%s'); END", member.name, member.name, member.refusal))
			if err != nil {
				return err
			}
		}

		err = tx.SetNodeHeartbeat("0.0.0.0", time.Now())
		if err != nil {
			return err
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

	// The operation still reports the first ordinary failure, and only that one.
	healErr := healOps[0].Wait(waitCtx)
	s.Req.Error(healErr)
	s.Contains(healErr.Error(), "Test heal of A refused")
	s.NotContains(healErr.Error(), "Test heal of C refused")
	s.NotContains(healErr.Error(), "(test S)")

	var states map[string]int
	err = st.DB.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
		attemptStates := make(map[string]int, len(members))
		for _, member := range members {
			info, err := tx.GetNodeByName(ctx, member.name)
			if err != nil {
				return err
			}

			attemptStates[member.name] = info.State
		}

		states = attemptStates

		return nil
	})
	s.Req.NoError(err)

	for _, member := range members {
		expected := db.ClusterMemberStateEvacuated
		if member.refusal != "" {
			expected = db.ClusterMemberStateCreated
		}

		s.Equal(expected, states[member.name], "state of member %s", member.name)
	}
}
