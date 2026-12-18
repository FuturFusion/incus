package main

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/shared/api"
)

func (s *containerTestSuite) TestBug110CreateFromMigrationCommittedSentinel() {
	require := s.Require()
	injected := errors.New("bug110: failure after target execution")

	observed := s.bug110CreateFromMigrationRow(bug110MigrationCase{
		name:         "live-vm-committed-receive-error",
		live:         true,
		instanceType: api.InstanceTypeVM,
		receiveErr:   fmt.Errorf("%w: %w", instance.ErrMigrationTargetExecutionCommitted, injected),
	})

	require.NoError(observed.loadErr)
	require.Equal(observed.createdID, observed.retainedID)
	require.Zero(observed.cleanupCalls)

	ctx, cancel := context.WithTimeout(context.Background(), bug123Timeout)
	defer cancel()

	opErr := observed.operation.Wait(ctx)
	require.ErrorIs(opErr, instance.ErrMigrationTargetExecutionCommitted)
	require.ErrorIs(opErr, injected)
	require.Equal(1, strings.Count(opErr.Error(), bug110CommittedText))
}
