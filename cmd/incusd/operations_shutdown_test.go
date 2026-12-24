package main

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/suite"

	"github.com/lxc/incus/v7/internal/server/db/operationtype"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/shared/api"
)

type operationsShutdownSuite struct {
	daemonTestSuite
}

// TestWaitForOperationsCancelling checks that the shutdown waits for the cleanup of the operations it cancels.
func TestWaitForOperationsCancelling(t *testing.T) {
	suite.Run(t, &operationsShutdownSuite{})
}

// TestCleanup cancels an operation whose cleanup takes longer than one status check.
func (s *operationsShutdownSuite) TestCleanup() {
	cancelled := make(chan struct{})
	cleanup := make(chan struct{})

	run := func(op *operations.Operation) error {
		<-cancelled
		<-cleanup

		return context.Canceled
	}

	cancel := func(op *operations.Operation) error {
		close(cancelled)

		return nil
	}

	op, err := operations.OperationCreate(s.d.State(), api.ProjectDefaultName, operations.OperationClassTask, operationtype.ImageDownload, nil, nil, run, cancel, nil, nil)
	s.Req.NoError(err)
	s.Req.NoError(op.Start())

	done := make(chan struct{})
	go func() {
		waitForOperations(context.Background(), s.d.db.Cluster, time.Minute)
		close(done)
	}()

	<-cancelled

	select {
	case <-done:
		s.Fail("The shutdown did not wait for the cancelled operation")
	case <-time.After(2500 * time.Millisecond):
	}

	close(cleanup)

	select {
	case <-done:
	case <-time.After(10 * time.Second):
		s.Fail("The shutdown did not end after the cancelled operation")
	}
}
