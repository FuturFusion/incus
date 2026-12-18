package drivers

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/auth"
	"github.com/lxc/incus/v7/internal/server/db"
	dbCluster "github.com/lxc/incus/v7/internal/server/db/cluster"
	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/internal/server/events"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/drivers/qmp"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/instance/operationlock"
	"github.com/lxc/incus/v7/internal/server/state"
	storagePools "github.com/lxc/incus/v7/internal/server/storage"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/logger"
	"github.com/lxc/incus/v7/shared/osarch"
)

// issue114Instance creates an instance of the driver with a database record whose stop hook runs on a mock pool.
func issue114Instance(t *testing.T, driver string, name string, ephemeral bool, wrapPool func(storagePools.Pool) storagePools.Pool) (instance.Instance, *state.State) {
	t.Helper()

	if driver == "lxc" && os.Geteuid() != 0 {
		t.Skip("The container stop hook changes the ownership of the instance path")
	}

	t.Setenv("INCUS_DIR", t.TempDir())

	s, cleanup := state.NewTestState(t)
	t.Cleanup(cleanup)
	s.Events = events.NewServer(false, false, nil)

	authorizer, err := auth.LoadAuthorizer(context.Background(), auth.DriverAllow, logger.Log, nil)
	require.NoError(t, err)
	s.Authorizer = authorizer

	previousRemoteDrivers := db.StorageRemoteDriverNames
	db.StorageRemoteDriverNames = func() []string { return nil }
	t.Cleanup(func() { db.StorageRemoteDriverNames = previousRemoteDrivers })

	instType := instancetype.VM
	if driver == "lxc" {
		instType = instancetype.Container
	}

	var id int64
	err = s.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		_, err := tx.CreateStoragePool(ctx, "pool1", "", "mock", nil)
		if err != nil {
			return err
		}

		err = tx.StoragePoolCreated("pool1")
		if err != nil {
			return err
		}

		id, err = dbCluster.CreateInstance(ctx, tx.Tx(), dbCluster.Instance{Project: api.ProjectDefaultName, Name: name, Node: "none", Type: instType, Architecture: osarch.ARCH_64BIT_INTEL_X86, Ephemeral: ephemeral, CreationDate: time.Now()})

		return err
	})
	require.NoError(t, err)

	pool, err := storagePools.LoadByName(s, "pool1")
	require.NoError(t, err)

	if wrapPool != nil {
		pool = wrapPool(pool)
	}

	rootDisk := deviceConfig.Devices{"root": {"type": "disk", "path": "/", "pool": "pool1"}}
	c := common{
		state:           s,
		id:              int(id),
		name:            name,
		project:         api.Project{Name: api.ProjectDefaultName},
		dbType:          instType,
		architecture:    osarch.ARCH_64BIT_INTEL_X86,
		ephemeral:       ephemeral,
		localConfig:     map[string]string{},
		expandedConfig:  map[string]string{},
		localDevices:    rootDisk,
		expandedDevices: rootDisk.Clone(),
		logger:          logger.AddContext(logger.Ctx{"instance": name}),
		storagePool:     pool,
	}

	t.Cleanup(func() { operationlock.Get(api.ProjectDefaultName, name).Done(nil) })

	if driver == "lxc" {
		d := &lxc{common: c}
		require.NoError(t, os.MkdirAll(d.Path(), 0o700))

		return d, s
	}

	return &qemu{common: c}, s
}

// issue114StartStopHook starts the instance's stop hook and returns a function waiting for its end.
func issue114StartStopHook(t *testing.T, inst instance.Instance) func() {
	t.Helper()

	switch d := inst.(type) {
	case *qemu:
		done := make(chan error, 1)
		go func() { done <- d.onStop("stop", qmp.EventVMShutdownReasonQuit) }()

		return func() {
			select {
			case err := <-done:
				require.NoError(t, err)
			case <-time.After(30 * time.Second):
				t.Fatal("The stop hook didn't finish")
			}
		}

	case *lxc:
		require.NoError(t, d.onStop(map[string]string{"target": "stop"}))

		// The container hook finishes in the background and completes its operation lock last.
		op := operationlock.Get(d.Project().Name, d.Name())

		return func() {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()

			require.NoError(t, op.Wait(ctx))
		}
	}

	t.Fatalf("Unexpected instance type %T", inst)

	return nil
}

// issue114Exists returns whether the instance still has its database record, failing on any lookup error but "not found".
func issue114Exists(t *testing.T, s *state.State, name string) bool {
	t.Helper()

	var lookupErr error
	err := s.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		_, lookupErr = dbCluster.GetInstanceID(ctx, tx.Tx(), api.ProjectDefaultName, name)

		return nil
	})
	require.NoError(t, err)

	if lookupErr != nil {
		require.Truef(t, api.StatusErrorCheck(lookupErr, http.StatusNotFound), "Unexpected instance lookup error: %v", lookupErr)

		return false
	}

	return true
}

// TestIssue114StopHookKeepsMigratingEphemeral checks that a stop under the instance's own migration lock keeps an ephemeral instance.
func TestIssue114StopHookKeepsMigratingEphemeral(t *testing.T) {
	rows := []struct {
		name      string
		ephemeral bool
		lock      operationlock.Action
		kept      bool
	}{
		{name: "migrate-lock", ephemeral: true, lock: operationlock.ActionMigrate, kept: true},
		{name: "stop-lock", ephemeral: true, lock: operationlock.ActionStop},
		{name: "instance-initiated", ephemeral: true},
		{name: "persistent", lock: operationlock.ActionStop, kept: true},
	}

	for _, driver := range []string{"qemu", "lxc"} {
		for i, row := range rows {
			t.Run(driver+"/"+row.name, func(t *testing.T) {
				name := fmt.Sprintf("i114-%s-%d", driver, i)
				inst, s := issue114Instance(t, driver, name, row.ephemeral, nil)

				if row.lock != "" {
					_, err := operationlock.Create(api.ProjectDefaultName, name, nil, row.lock, false, false)
					require.NoError(t, err)
				}

				issue114StartStopHook(t, inst)()

				require.Equal(t, row.kept, issue114Exists(t, s, name))
			})
		}
	}
}
