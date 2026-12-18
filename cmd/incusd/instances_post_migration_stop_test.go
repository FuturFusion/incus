package main

import (
	"errors"
	"fmt"

	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/shared/api"
)

var errIssue115Receive = errors.New("issue115: receive failed after execution")

// TestIssue115CreateFromMigrationStopsRunningTarget checks that a failed live receive doesn't leave its guest running on the target.
func (s *containerTestSuite) TestIssue115CreateFromMigrationStopsRunningTarget() {
	rows := []struct {
		row  bug110MigrationCase
		stop bool
	}{
		{
			row: bug110MigrationCase{
				name:                "issue115-running",
				live:                true,
				instanceType:        api.InstanceTypeVM,
				failDeviceUpdate:    true,
				runningAfterReceive: true,
			},
			stop: true,
		},
		{
			row: bug110MigrationCase{
				name:                "issue115-ephemeral",
				live:                true,
				instanceType:        api.InstanceTypeVM,
				failDeviceUpdate:    true,
				runningAfterReceive: true,
				ephemeral:           true,
			},
		},
		{
			row: bug110MigrationCase{
				name:                "issue115-cluster-local",
				live:                true,
				instanceType:        api.InstanceTypeVM,
				failDeviceUpdate:    true,
				runningAfterReceive: true,
				clusterMove:         true,
			},
			stop: true,
		},
		{
			row: bug110MigrationCase{
				name:                "issue115-committed",
				live:                true,
				instanceType:        api.InstanceTypeVM,
				receiveErr:          fmt.Errorf("%w: %w", instance.ErrMigrationTargetExecutionCommitted, errIssue115Receive),
				runningAfterReceive: true,
			},
			stop: true,
		},
	}

	for _, r := range rows {
		s.Run(r.row.name, func() {
			require := s.Require()
			observed := s.bug110CreateFromMigrationRow(r.row)

			require.ErrorIs(observed.err, instance.ErrMigrationTargetExecutionCommitted)
			require.ErrorContains(observed.err, bug110CommittedText)
			if r.row.receiveErr != nil {
				require.ErrorIs(observed.err, errIssue115Receive)
			} else {
				require.ErrorContains(observed.err, bug110DeviceUpdateFailure)
			}

			require.NoError(observed.loadErr, "The failed migration deleted the target instance")
			require.Equal(observed.createdID, observed.retainedID)
			require.Zero(observed.cleanupCalls, "Creation rollback invoked the driver cleanup")

			if r.stop {
				require.Equal(1, observed.stopCalls, "The running target wasn't stopped")
				require.False(observed.stopStateful)
				require.False(observed.running)
			} else {
				require.Zero(observed.stopCalls, "The ephemeral target was stopped, which deletes it")
				require.True(observed.running)
			}
		})
	}
}
