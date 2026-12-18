package drivers

import (
	"context"
	"fmt"
	"maps"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/auth"
	"github.com/lxc/incus/v7/internal/server/db"
	dbCluster "github.com/lxc/incus/v7/internal/server/db/cluster"
	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/internal/server/events"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/instance/operationlock"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/state"
	storagePools "github.com/lxc/incus/v7/internal/server/storage"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/logger"
	"github.com/lxc/incus/v7/shared/osarch"
)

// issue344BackupPool records the ephemeral flag passed to each backup refresh.
type issue344BackupPool struct {
	storagePools.Pool
	flags []bool
}

// UpdateInstanceBackupFile records the flag before delegating to the storage pool.
func (p *issue344BackupPool) UpdateInstanceBackupFile(inst instance.Instance, snapshot bool, op *operations.Operation) error {
	p.flags = append(p.flags, inst.IsEphemeral())
	return p.Pool.UpdateInstanceBackupFile(inst, snapshot, op)
}

// issue344StoredInstance holds the database state checked by the ephemeral tests.
type issue344StoredInstance struct {
	record   dbCluster.Instance
	config   map[string]string
	devices  map[string]dbCluster.Device
	profiles []dbCluster.Profile
}

// issue344ReadStoredInstance reads the instance row and its associated settings.
func issue344ReadStoredInstance(t *testing.T, d *qemu) issue344StoredInstance {
	t.Helper()

	var stored issue344StoredInstance
	err := d.state.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		record, err := dbCluster.GetInstance(ctx, tx.Tx(), d.project.Name, d.name)
		if err != nil {
			return err
		}

		stored.record = *record
		stored.config, err = dbCluster.GetInstanceConfig(ctx, tx.Tx(), d.id)
		if err != nil {
			return err
		}

		stored.devices, err = dbCluster.GetInstanceDevices(ctx, tx.Tx(), d.id)
		if err != nil {
			return err
		}

		stored.profiles, err = dbCluster.GetInstanceProfiles(ctx, tx.Tx(), d.id)
		return err
	})
	require.NoError(t, err)

	return stored
}

// issue344RejectEphemeralUpdates installs a failing trigger and returns its error marker.
func issue344RejectEphemeralUpdates(t *testing.T, d *qemu) string {
	t.Helper()

	const marker = "issue344 ephemeral update rejected"
	statement := fmt.Sprintf("CREATE TRIGGER issue344_reject_ephemeral BEFORE UPDATE OF ephemeral ON instances WHEN NEW.id = %d BEGIN SELECT RAISE(ABORT, '%s'); END", d.id, marker)
	err := d.state.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		_, err := tx.Tx().ExecContext(ctx, statement)
		return err
	})
	require.NoError(t, err)

	return marker
}

// newIssue344QemuFixture creates a fake running VM with a database record and mock pool.
func newIssue344QemuFixture(t *testing.T, name string, ephemeral bool, config map[string]string) (*qemu, *bug107Monitor) {
	t.Helper()

	d, model := newBug107Fixture(t, name)
	s, cleanup := state.NewTestState(t)
	t.Cleanup(cleanup)
	s.Events = events.NewServer(false, false, nil)
	s.OS.Architectures = []int{osarch.ARCH_64BIT_INTEL_X86}

	authorizer, err := auth.LoadAuthorizer(context.Background(), auth.DriverAllow, logger.Log, nil)
	require.NoError(t, err)
	s.Authorizer = authorizer

	previousRemoteDrivers := db.StorageRemoteDriverNames
	db.StorageRemoteDriverNames = func() []string { return nil }
	t.Cleanup(func() { db.StorageRemoteDriverNames = previousRemoteDrivers })

	rootDisk := deviceConfig.Devices{"root": {"type": "disk", "path": "/", "pool": "pool1"}}
	devices, err := dbCluster.APIToDevices(rootDisk.CloneNative())
	require.NoError(t, err)

	var id int64
	created := time.Now().UTC()
	err = s.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		_, err := tx.CreateStoragePool(ctx, "pool1", "", "mock", nil)
		if err != nil {
			return err
		}

		err = tx.StoragePoolCreated("pool1")
		if err != nil {
			return err
		}

		id, err = dbCluster.CreateInstance(ctx, tx.Tx(), dbCluster.Instance{
			Project:      api.ProjectDefaultName,
			Name:         name,
			Node:         "none",
			Type:         instancetype.VM,
			Architecture: osarch.ARCH_64BIT_INTEL_X86,
			Ephemeral:    ephemeral,
			CreationDate: created,
		})
		if err != nil {
			return err
		}

		err = dbCluster.UpdateInstanceConfig(ctx, tx.Tx(), id, config)
		if err != nil {
			return err
		}

		return dbCluster.UpdateInstanceDevices(ctx, tx.Tx(), id, devices)
	})
	require.NoError(t, err)

	pool, err := storagePools.LoadByName(s, "pool1")
	require.NoError(t, err)

	d.storagePool = pool
	d.state = s
	d.id = int(id)
	d.dbType = instancetype.VM
	d.architecture = osarch.ARCH_64BIT_INTEL_X86
	d.creationDate = created
	d.ephemeral = ephemeral
	d.localConfig = maps.Clone(config)
	d.expandedConfig = maps.Clone(config)
	d.localDevices = rootDisk
	d.expandedDevices = rootDisk.Clone()

	model.mu.Lock()
	model.status = "running"
	model.fail = map[string]error{}
	model.quit = make(chan struct{}, 1)
	model.mu.Unlock()

	t.Cleanup(func() {
		model.mu.Lock()
		model.beforeReply = nil
		model.mu.Unlock()

		operationlock.Get(d.project.Name, d.name).Done(nil)
	})

	return d, model
}

// TestQemuRestartEphemeralPreservesStopState checks that restart keeps separate stop-handler writes.
func TestQemuRestartEphemeralPreservesStopState(t *testing.T) {
	for _, ephemeral := range []bool{true, false} {
		name := "non-ephemeral"
		if ephemeral {
			name = "ephemeral"
		}

		t.Run(name, func(t *testing.T) {
			d, model := newIssue344QemuFixture(t, "restart-"+name, ephemeral, map[string]string{
				"security.protection.start": "true",
				"volatile.eth0.host_name":   "old-host",
				"volatile.last_state.ready": "true",
			})
			backupPool := &issue344BackupPool{Pool: d.storagePool}
			d.storagePool = backupPool
			stopWrite := make(chan error, 1)

			model.mu.Lock()
			model.beforeReply = func(command bug107Command) bool {
				if command.Execute != "quit" {
					return true
				}

				err := d.state.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
					return tx.UpdateInstanceConfig(d.id, map[string]string{
						"volatile.eth0.host_name":   "",
						"volatile.last_state.ready": "false",
					})
				})
				select {
				case stopWrite <- err:
				default:
				}

				return true
			}

			model.mu.Unlock()

			err := bug109Run(t, d, model, func() error { return d.Restart(0) })
			require.EqualError(t, err, "Instance has startup protection enabled")

			select {
			case err := <-stopWrite:
				require.NoError(t, err)

			default:
				t.Fatal("The stop-handler database write did not run")
			}

			stored := issue344ReadStoredInstance(t, d)
			require.Equal(t, "false", stored.config["volatile.last_state.ready"])
			require.NotContains(t, stored.config, "volatile.eth0.host_name")
			require.Equal(t, "true", stored.config["security.protection.start"])
			require.Equal(t, ephemeral, stored.record.Ephemeral)
			require.Equal(t, ephemeral, d.IsEphemeral())

			if ephemeral {
				require.Equal(t, []bool{true}, backupPool.flags)
			} else {
				require.Empty(t, backupPool.flags)
			}
		})
	}
}

// TestQemuRestartEphemeralOffFailureReleasesOperation checks cleanup when disabling ephemeral fails.
func TestQemuRestartEphemeralOffFailureReleasesOperation(t *testing.T) {
	d, model := newIssue344QemuFixture(t, "restart-off-failure", true, map[string]string{
		"security.protection.start": "true",
		"volatile.last_state.ready": "true",
	})
	before := issue344ReadStoredInstance(t, d)
	marker := issue344RejectEphemeralUpdates(t, d)

	err := bug109Run(t, d, model, func() error { return d.Restart(0) })
	require.ErrorContains(t, err, marker)
	require.Equal(t, before, issue344ReadStoredInstance(t, d))
	require.True(t, d.IsEphemeral())
	require.Empty(t, bug107Commands(issue63Commands(model), "quit"))
	require.Nil(t, operationlock.Get(d.project.Name, d.name))
}
