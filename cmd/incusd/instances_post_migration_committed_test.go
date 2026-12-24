package main

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"

	clusterRequest "github.com/lxc/incus/v7/internal/server/cluster/request"
	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/instance/operationlock"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/request"
	"github.com/lxc/incus/v7/internal/server/state"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/osarch"
	"github.com/lxc/incus/v7/shared/revert"
)

const (
	bug110CommittedText       = "The instance may already have run on the migration target, so migration rollback was skipped and manual reconciliation is required"
	bug110DeviceUpdateFailure = "bug110: device update failed"
)

var errBug110Receive = errors.New("bug110: receive failed before execution")

type bug110MigrationCase struct {
	name                string
	live                bool
	instanceType        api.InstanceType
	receiveErr          error
	failDeviceUpdate    bool
	runningAfterReceive bool
	ephemeral           bool
	clusterMove         bool
}

type bug110CreationObservation struct {
	operation    *operations.Operation
	err          error
	loadErr      error
	createdID    int
	retainedID   int
	cleanupCalls int
	receiveCalls int
	receiveLive  bool
	running      bool
	stopCalls    int
	stopStateful bool
}

type bug110ReceiveInstance struct {
	instance.Instance
	receive      func(instance.MigrateReceiveArgs) error
	running      bool
	stopCalls    int
	stopStateful bool
}

// MigrateReceive substitutes only the receive outcome while retaining the real instance creation and cleanup.
func (d *bug110ReceiveInstance) MigrateReceive(args instance.MigrateReceiveArgs) error {
	return d.receive(args)
}

// IsRunning reports the simulated state after receiving the instance.
func (d *bug110ReceiveInstance) IsRunning() bool {
	return d.running
}

// Stop records the request without stopping the real instance.
func (d *bug110ReceiveInstance) Stop(stateful bool) error {
	d.stopCalls++
	d.stopStateful = stateful
	d.running = false

	return nil
}

// bug110CreateFromMigrationRow runs a real creation operation with a substituted receive outcome.
func (s *containerTestSuite) bug110CreateFromMigrationRow(row bug110MigrationCase) bug110CreationObservation {
	s.T().Helper()
	require := s.Require()
	st := s.d.State()
	st.InstanceTypes = map[instancetype.Type]error{
		instancetype.Container: nil,
		instancetype.VM:        nil,
	}

	architecture, err := osarch.ArchitectureName(st.OS.Architectures[0])
	require.NoError(err)

	name := "bug110-" + row.name
	req := bug123Request(name, architecture, daemonTestSuiteDefaultStoragePool)
	req.Type = row.instanceType
	req.Ephemeral = row.ephemeral
	req.Source.Refresh = false
	req.Source.Live = row.live

	if row.failDeviceUpdate {
		req.Devices["data"] = map[string]string{
			"type":      "disk",
			"pool":      daemonTestSuiteDefaultStoragePool,
			"source":    "bug110-data",
			"path":      "/mnt",
			"dependent": "true",
		}
	}

	if row.live && row.instanceType == api.InstanceTypeContainer {
		criuDir := s.T().TempDir()
		err = os.WriteFile(filepath.Join(criuDir, "criu"), []byte("#!/bin/sh\nexit 0\n"), 0o755)
		require.NoError(err)
		s.T().Setenv("PATH", criuDir+":"+os.Getenv("PATH"))
	}

	server, _, cleanup := s.bug123Member(st, false)
	defer cleanup()

	bug123Pull(&req, st, server)
	if row.live {
		req.Source.Websockets[api.SecretNameState] = "bug110-state"
	}

	if row.failDeviceUpdate {
		defer func() {
			dropErr := st.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
				_, err := tx.Tx().ExecContext(ctx, "DROP TRIGGER IF EXISTS bug110_device_update_failure")
				return err
			})
			s.Require().NoError(dropErr)
		}()
	}

	var wrapped *bug110ReceiveInstance
	var receivedArgs instance.MigrateReceiveArgs

	observed := bug110CreationObservation{}
	previousCreate := instance.Create
	instance.Create = func(createState *state.State, args db.InstanceArgs, p api.Project, partial bool, op *operations.Operation) (instance.Instance, revert.Hook, error) {
		created, createCleanup, createErr := previousCreate(createState, args, p, partial, op)
		if createErr != nil || args.Project != api.ProjectDefaultName || args.Name != name {
			return created, createCleanup, createErr
		}

		observed.createdID = created.ID()
		wrapped = &bug110ReceiveInstance{
			Instance: created,
			receive: func(receiveArgs instance.MigrateReceiveArgs) error {
				observed.receiveCalls++
				observed.receiveLive = receiveArgs.Live
				receivedArgs = receiveArgs
				wrapped.running = row.runningAfterReceive

				if row.failDeviceUpdate {
					return st.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
						_, err := tx.Tx().ExecContext(ctx, "CREATE TRIGGER bug110_device_update_failure BEFORE INSERT ON instances_devices WHEN NEW.name = 'data' BEGIN SELECT RAISE(ABORT, '"+bug110DeviceUpdateFailure+"'); END")
						return err
					})
				}

				return row.receiveErr
			},
		}

		return wrapped, func() {
			observed.cleanupCalls++
			createCleanup()
		}, nil
	}

	defer func() { instance.Create = previousCreate }()

	r := httptest.NewRequest(http.MethodPost, "/1.0/instances", nil)
	if row.clusterMove {
		// Use a distinct source name to retain the instance.Create wrapper.
		req.Source.Source = name + "-source"
		r.Header.Set("User-Agent", clusterRequest.UserAgentNotifier)
		r = r.WithContext(context.WithValue(r.Context(), request.CtxForwardedProtocol, ""))
	}

	resp := createFromMigration(context.Background(), st, r, api.ProjectDefaultName, nil, &req)
	require.Equal(http.StatusAccepted, resp.Code(), resp.String())

	op, err := operations.OperationGetInternal(resp.String())
	require.NoError(err)
	observed.operation = op
	observed.err = s.bug123Wait(resp)

	require.NotNil(wrapped)
	observed.running = wrapped.running
	observed.stopCalls = wrapped.stopCalls
	observed.stopStateful = wrapped.stopStateful

	require.Equal(1, observed.receiveCalls)
	require.Equal(row.live, observed.receiveLive)
	require.Nil(operationlock.Get(api.ProjectDefaultName, name), "Migration left the instance operation lock held")

	if row.clusterMove {
		require.Equal(req.Source.Source, receivedArgs.ClusterMoveSourceName)
		require.Empty(receivedArgs.StoragePool)
	}

	retained, loadErr := instance.LoadByProjectAndName(st, api.ProjectDefaultName, name)
	observed.loadErr = loadErr
	if loadErr == nil {
		observed.retainedID = retained.ID()
	}

	return observed
}

func (s *containerTestSuite) TestBug110CreateFromMigrationCommittedFailure() {
	rows := []bug110MigrationCase{
		{
			name:             "live-vm-device-update",
			live:             true,
			instanceType:     api.InstanceTypeVM,
			failDeviceUpdate: true,
		},
		{
			name:         "live-vm-receive-error",
			live:         true,
			instanceType: api.InstanceTypeVM,
			receiveErr:   errBug110Receive,
		},
		{
			name:             "cold-vm-device-update",
			instanceType:     api.InstanceTypeVM,
			failDeviceUpdate: true,
		},
		{
			name:             "live-container-device-update",
			live:             true,
			instanceType:     api.InstanceTypeContainer,
			failDeviceUpdate: true,
		},
	}

	for _, row := range rows {
		s.Run(row.name, func() {
			require := s.Require()
			observed := s.bug110CreateFromMigrationRow(row)
			require.Error(observed.err)
			require.Zero(observed.stopCalls, "A target that isn't running was stopped")

			if row.receiveErr != nil {
				require.ErrorIs(observed.err, row.receiveErr)
			} else {
				require.ErrorContains(observed.err, bug110DeviceUpdateFailure)
			}

			if row.name == "live-vm-device-update" {
				require.NoError(observed.loadErr, "Creation rollback deleted the committed target instance")
				require.Equal(observed.createdID, observed.retainedID)
				require.Zero(observed.cleanupCalls, "Creation rollback invoked the driver cleanup")
				require.ErrorContains(observed.err, bug110CommittedText)
				return
			}

			require.ErrorContains(observed.loadErr, "Instance not found")
			require.Equal(1, observed.cleanupCalls)
			require.NotContains(observed.err.Error(), bug110CommittedText)
		})
	}
}
