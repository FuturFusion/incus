package drivers

import (
	"context"
	"maps"
	"os"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/db"
	dbCluster "github.com/lxc/incus/v7/internal/server/db/cluster"
	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/shared/logger"
)

const (
	issue363StartError = "Instance has startup protection enabled"
	issue363StateError = "Stateful snapshot restore requested but snapshot is stateless"
)

// issue363BackupPool records backup refreshes and runs a patch before each one.
type issue363BackupPool struct {
	issue344BackupPool
	patch func(instance.Instance) error
}

// UpdateInstanceBackupFile runs the patch before delegating.
func (p *issue363BackupPool) UpdateInstanceBackupFile(inst instance.Instance, snapshot bool, op *operations.Operation) error {
	if p.patch != nil {
		err := p.patch(inst)
		if err != nil {
			return err
		}
	}

	return p.issue344BackupPool.UpdateInstanceBackupFile(inst, snapshot, op)
}

// issue363RuntimeConfig returns a config with a running power state and readiness.
func issue363RuntimeConfig(value string, generation string) map[string]string {
	return map[string]string{
		"security.protection.start": "true",
		"user.state":                value,
		"volatile.uuid.generation":  generation,
		"volatile.last_state.power": instance.PowerStateRunning,
		"volatile.last_state.ready": "true",
	}
}

// issue363SeedInstance writes the description, config and devices to the database and the receiver.
func issue363SeedInstance(t *testing.T, c *common, config map[string]string) {
	t.Helper()

	devices, err := dbCluster.APIToDevices(c.localDevices.CloneNative())
	require.NoError(t, err)

	err = c.state.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		record, err := dbCluster.GetInstance(ctx, tx.Tx(), c.project.Name, c.name)
		if err != nil {
			return err
		}

		record.Description = "old description"
		err = dbCluster.UpdateInstance(ctx, tx.Tx(), c.project.Name, c.name, *record)
		if err != nil {
			return err
		}

		err = dbCluster.UpdateInstanceConfig(ctx, tx.Tx(), int64(c.id), config)
		if err != nil {
			return err
		}

		return dbCluster.UpdateInstanceDevices(ctx, tx.Tx(), int64(c.id), devices)
	})
	require.NoError(t, err)

	c.description = "old description"
	c.localConfig = maps.Clone(config)
	c.expandedConfig = maps.Clone(config)
}

// issue363StopWrite makes the fake monitor record the stop state in the database at quit, as the stop handler does.
func issue363StopWrite(t *testing.T, d *qemu, model *bug107Monitor) {
	t.Helper()

	model.mu.Lock()
	model.beforeReply = func(command bug107Command) bool {
		if command.Execute != "quit" {
			return true
		}

		err := d.state.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
			return tx.UpdateInstanceConfig(d.id, map[string]string{
				"volatile.last_state.power": instance.PowerStateStopped,
				"volatile.last_state.ready": "false",
			})
		})
		if err != nil {
			t.Errorf("Failed recording simulated stop: %v", err)
		}

		return true
	}

	model.mu.Unlock()
}

// issue363Instance returns a fake running VM or a stopped instance of the driver with the given config.
func issue363Instance(t *testing.T, driver string, name string, running bool, ephemeral bool, config map[string]string) (instance.Instance, *common, *bug107Monitor) {
	t.Helper()

	var inst instance.Instance
	var model *bug107Monitor
	if running {
		require.Equal(t, "qemu", driver)
		d, monitor := newIssue344QemuFixture(t, name, ephemeral, config)
		inst = d
		model = monitor
		issue363StopWrite(t, d, model)
	} else {
		inst, _ = issue114Instance(t, driver, name, ephemeral, nil)
	}

	var c *common
	switch d := inst.(type) {
	case *qemu:
		c = &d.common
	case *lxc:
		c = &d.common
	default:
		t.Fatalf("Unexpected instance type %T", inst)
	}

	issue363SeedInstance(t, c, config)
	return inst, c, model
}

// issue363Snapshot returns the fields of a snapshot of the instance with its own config.
func issue363Snapshot(c *common, config map[string]string, stateful bool) common {
	return common{
		state:           c.state,
		name:            c.name + "/snap0",
		isSnapshot:      true,
		project:         c.project,
		dbType:          c.dbType,
		architecture:    c.architecture,
		description:     "snapshot description",
		stateful:        stateful,
		localConfig:     config,
		expandedConfig:  maps.Clone(config),
		localDevices:    c.localDevices.Clone(),
		expandedDevices: c.expandedDevices.Clone(),
		logger:          logger.AddContext(logger.Ctx{"instance": c.name + "/snap0"}),
		storagePool:     c.storagePool,
	}
}

// issue363Source returns a snapshot object of the instance's driver.
func issue363Source(t *testing.T, inst instance.Instance, c *common, config map[string]string, stateful bool) instance.Instance {
	t.Helper()

	snapshot := issue363Snapshot(c, config, stateful)
	switch inst.(type) {
	case *qemu:
		return &qemu{common: snapshot}
	case *lxc:
		return &lxc{common: snapshot}
	default:
		t.Fatalf("Unexpected instance type %T", inst)
		return nil
	}
}

// issue363Restore runs Restore, completing the stop of a running VM.
func issue363Restore(t *testing.T, inst instance.Instance, model *bug107Monitor, source instance.Instance, stateful bool, diskOnly bool) error {
	t.Helper()

	// The steps of a restore only share its lock through its API operation.
	inst.SetOperation(issue36Operation(t))

	if model == nil {
		return inst.Restore(source, stateful, diskOnly)
	}

	d, ok := inst.(*qemu)
	require.True(t, ok)

	return bug109Run(t, d, model, func() error { return d.Restore(source, stateful, diskOnly) })
}

// issue363ReadStoredInstance reads the stored instance record, config and devices.
func issue363ReadStoredInstance(t *testing.T, c *common) issue344StoredInstance {
	t.Helper()

	var stored issue344StoredInstance
	err := c.state.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		record, err := dbCluster.GetInstance(ctx, tx.Tx(), c.project.Name, c.name)
		if err != nil {
			return err
		}

		stored.record = *record
		stored.config, err = dbCluster.GetInstanceConfig(ctx, tx.Tx(), c.id)
		if err != nil {
			return err
		}

		stored.devices, err = dbCluster.GetInstanceDevices(ctx, tx.Tx(), c.id)
		return err
	})
	require.NoError(t, err)

	return stored
}

// TestQemuRestoreRunningEphemeralKeepsRestoredState checks that restoring a running ephemeral VM keeps what the restore installed.
func TestQemuRestoreRunningEphemeralKeepsRestoredState(t *testing.T) {
	rows := []struct {
		name      string
		ephemeral bool
		diskOnly  bool
		running   bool
	}{
		{"full-running-ephemeral", true, false, true},
		{"disk-only-running-ephemeral", true, true, true},
		{"full-running", false, false, true},
		{"full-stopped-ephemeral", true, false, false},
	}

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			oldConfig := issue363RuntimeConfig("old", "g-old")
			if !row.running {
				oldConfig["volatile.last_state.power"] = instance.PowerStateStopped
				oldConfig["volatile.last_state.ready"] = "false"
			}

			inst, c, model := issue363Instance(t, "qemu", "issue363-"+row.name, row.running, row.ephemeral, oldConfig)
			d, ok := inst.(*qemu)
			require.True(t, ok)

			pool := &issue363BackupPool{issue344BackupPool: issue344BackupPool{Pool: c.storagePool}}
			patched := false
			pool.patch = func(current instance.Instance) error {
				if patched || current.LocalConfig()["user.state"] != "snap" {
					return nil
				}

				err := c.state.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
					return tx.UpdateInstanceConfig(c.id, map[string]string{"volatile.eth0.host_name": "new-host"})
				})
				if err != nil {
					return err
				}

				patched = true
				return nil
			}

			c.storagePool = pool
			sourceConfig := issue363RuntimeConfig("snap", "g-new")
			wantSource := maps.Clone(sourceConfig)
			source := &qemu{common: issue363Snapshot(c, sourceConfig, false)}
			source.localDevices = deviceConfig.Devices{
				"root": {"type": "disk", "path": "/", "pool": "pool1"},
				"eth9": {"type": "none"},
			}

			source.expandedDevices = source.localDevices.Clone()
			wantConfig := maps.Clone(sourceConfig)
			wantDescription := source.Description()
			wantDevices := source.LocalDevices().Clone()
			wantEphemeral := false
			wantFlags := []bool{false}
			if row.diskOnly {
				wantConfig = maps.Clone(oldConfig)
				wantDescription = d.Description()
				wantDevices = d.LocalDevices().Clone()
			}

			if row.running {
				wantEphemeral = row.ephemeral
				if row.ephemeral {
					wantFlags = []bool{false, true}
				}
			}

			wantConfig["volatile.uuid.generation"] = "g-new"
			wantConfig["volatile.last_state.power"] = instance.PowerStateStopped
			wantConfig["volatile.last_state.ready"] = "false"

			err := issue363Restore(t, inst, model, source, false, row.diskOnly)
			if row.running {
				require.EqualError(t, err, issue363StartError)
				require.Len(t, bug107Commands(issue63Commands(model), "quit"), 1)
			} else {
				require.NoError(t, err)
			}

			stored := issue344ReadStoredInstance(t, d)
			require.Equal(t, wantConfig, d.LocalConfig())
			wantStoredConfig := maps.Clone(wantConfig)
			if !row.diskOnly {
				wantStoredConfig["volatile.eth0.host_name"] = "new-host"
			}

			require.Equal(t, !row.diskOnly, patched)
			require.Equal(t, wantStoredConfig, stored.config)
			require.Equal(t, wantDescription, stored.record.Description)
			require.Equal(t, wantDescription, d.Description())
			require.Equal(t, wantDevices.CloneNative(), dbCluster.DevicesToAPI(stored.devices))
			require.Equal(t, wantDevices, d.LocalDevices())
			require.Equal(t, wantEphemeral, stored.record.Ephemeral)
			require.Equal(t, wantEphemeral, d.IsEphemeral())
			require.Equal(t, wantFlags, pool.flags)
			require.Equal(t, wantSource, source.LocalConfig())
		})
	}
}

// TestRestoreStatelessResetsRuntimeState checks readiness reset and preservation of power unless Restore stops the instance.
func TestRestoreStatelessResetsRuntimeState(t *testing.T) {
	rows := []struct {
		name           string
		driver         string
		running        bool
		diskOnly       bool
		sourceStateful bool
		power          string
	}{
		{"qemu-running-full", "qemu", true, false, false, instance.PowerStateRunning},
		{"qemu-running-disk-only", "qemu", true, true, false, instance.PowerStateRunning},
		{"qemu-stopped-full", "qemu", false, false, false, instance.PowerStateStopped},
		{"qemu-stopped-disk-only", "qemu", false, true, false, instance.PowerStateStopped},
		{"qemu-stopped-full-stateful-snapshot", "qemu", false, false, true, instance.PowerStateStopped},
		{"lxc-stopped-full", "lxc", false, false, false, instance.PowerStateStopped},
		{"lxc-stopped-disk-only", "lxc", false, true, false, instance.PowerStateStopped},
		{"lxc-stopped-full-stateful-snapshot", "lxc", false, false, true, instance.PowerStateStopped},
		{"qemu-stopped-full-evacuated", "qemu", false, false, false, instance.PowerStateRunning},
		{"qemu-stopped-disk-only-evacuated", "qemu", false, true, false, instance.PowerStateRunning},
		{"lxc-stopped-full-evacuated", "lxc", false, false, false, instance.PowerStateRunning},
		{"lxc-stopped-disk-only-evacuated", "lxc", false, true, false, instance.PowerStateRunning},
		{"qemu-stopped-full-no-power", "qemu", false, false, false, ""},
		{"qemu-stopped-disk-only-no-power", "qemu", false, true, false, ""},
		{"lxc-stopped-full-no-power", "lxc", false, false, false, ""},
		{"lxc-stopped-disk-only-no-power", "lxc", false, true, false, ""},
	}

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			oldConfig := issue363RuntimeConfig("old", "g-old")
			if row.power == "" {
				delete(oldConfig, "volatile.last_state.power")
			} else {
				oldConfig["volatile.last_state.power"] = row.power
			}

			sourceConfig := issue363RuntimeConfig("snap", "g-new")
			if !row.running && row.power == instance.PowerStateRunning {
				// Use a stopped snapshot to distinguish the evacuation marker from snapshot power.
				oldConfig["volatile.last_state.ready"] = "false"
				sourceConfig["volatile.last_state.power"] = instance.PowerStateStopped
			}

			inst, c, model := issue363Instance(t, row.driver, "issue363-"+row.name, row.running, false, oldConfig)
			wantSource := maps.Clone(sourceConfig)
			source := issue363Source(t, inst, c, sourceConfig, row.sourceStateful)

			err := issue363Restore(t, inst, model, source, false, row.diskOnly)
			if row.running {
				require.EqualError(t, err, issue363StartError)
				require.Len(t, bug107Commands(issue63Commands(model), "quit"), 1)
			} else {
				require.NoError(t, err)
			}

			wantValue := "snap"
			if row.diskOnly {
				wantValue = "old"
			}

			wantPower := row.power
			if row.running {
				wantPower = instance.PowerStateStopped
			}

			stored := issue363ReadStoredInstance(t, c)
			for _, config := range []map[string]string{stored.config, inst.LocalConfig()} {
				if wantPower == "" {
					require.NotContains(t, config, "volatile.last_state.power")
				} else {
					require.Equal(t, wantPower, config["volatile.last_state.power"])
				}

				require.Equal(t, "false", config["volatile.last_state.ready"])
				require.Equal(t, wantValue, config["user.state"])
				require.Equal(t, "g-new", config["volatile.uuid.generation"])
			}

			require.Equal(t, wantSource, source.LocalConfig())
		})
	}
}

// TestRestoreStatefulKeepsSnapshotReadiness checks that a stateful restore keeps the snapshot's runtime state.
func TestRestoreStatefulKeepsSnapshotReadiness(t *testing.T) {
	rows := []struct {
		name      string
		driver    string
		running   bool
		ephemeral bool
		ready     bool
	}{
		{"qemu-stopped-ready", "qemu", false, false, true},
		{"qemu-stopped-no-ready", "qemu", false, false, false},
		{"qemu-running-ready", "qemu", true, false, true},
		{"qemu-running-ephemeral-ready", "qemu", true, true, true},
		{"lxc-stopped-ready", "lxc", false, false, true},
	}

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			oldConfig := issue363RuntimeConfig("old", "g-old")
			if !row.running {
				oldConfig["volatile.last_state.power"] = instance.PowerStateStopped
			}

			if row.ready {
				oldConfig["volatile.last_state.ready"] = "false"
			}

			if row.ephemeral {
				delete(oldConfig, "volatile.last_state.ready")
			}

			oldConfig["migration.stateful"] = "true"
			inst, c, model := issue363Instance(t, row.driver, "issue363-"+row.name, row.running, row.ephemeral, oldConfig)
			sourceConfig := issue363RuntimeConfig("snap", "g-new")
			sourceConfig["migration.stateful"] = "true"
			if !row.ready {
				delete(sourceConfig, "volatile.last_state.ready")
			}

			wantSource := maps.Clone(sourceConfig)
			source := issue363Source(t, inst, c, sourceConfig, true)
			err := issue363Restore(t, inst, model, source, true, false)
			if row.driver == "lxc" {
				require.EqualError(t, err, issue363StateError)
			} else {
				require.EqualError(t, err, issue363StartError)
			}

			stored := issue363ReadStoredInstance(t, c)
			for _, config := range []map[string]string{stored.config, inst.LocalConfig()} {
				require.Equal(t, instance.PowerStateRunning, config["volatile.last_state.power"])
				if row.ready {
					require.Equal(t, "true", config["volatile.last_state.ready"])
				} else {
					require.NotContains(t, config, "volatile.last_state.ready")
				}

				require.Equal(t, "snap", config["user.state"])
				require.Equal(t, "g-new", config["volatile.uuid.generation"])
			}

			require.Equal(t, wantSource, source.LocalConfig())
		})
	}
}

// TestRestoreRefusesStatefulRestoreOfStatelessSnapshot checks that a stateful restore of a stateless snapshot changes nothing.
func TestRestoreRefusesStatefulRestoreOfStatelessSnapshot(t *testing.T) {
	rows := []struct {
		name       string
		driver     string
		running    bool
		ephemeral  bool
		checkpoint bool
	}{
		{"qemu-stopped", "qemu", false, false, false},
		{"qemu-stopped-checkpoint", "qemu", false, false, true},
		{"qemu-running", "qemu", true, false, false},
		{"qemu-running-ephemeral", "qemu", true, true, false},
		{"lxc-stopped", "lxc", false, false, false},
		{"lxc-stopped-checkpoint", "lxc", false, false, true},
	}

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			oldConfig := issue363RuntimeConfig("old", "g-old")
			oldConfig["migration.stateful"] = "true"
			if !row.running {
				oldConfig["volatile.last_state.power"] = instance.PowerStateStopped
				oldConfig["volatile.last_state.ready"] = "false"
			}

			inst, c, model := issue363Instance(t, row.driver, "issue363-"+row.name, row.running, row.ephemeral, oldConfig)
			pool := &issue344BackupPool{Pool: c.storagePool}
			c.storagePool = pool
			sourceConfig := issue363RuntimeConfig("snap", "g-new")
			sourceConfig["migration.stateful"] = "true"
			source := issue363Source(t, inst, c, sourceConfig, false)
			checkpoint := []byte("leftover checkpoint")
			if row.checkpoint {
				if row.driver == "lxc" {
					require.NoError(t, os.MkdirAll(c.StatePath(), 0o700))
					t.Setenv("PATH", t.TempDir())
				} else {
					require.NoError(t, os.MkdirAll(c.Path(), 0o700))
					require.NoError(t, os.WriteFile(c.StatePath(), checkpoint, 0o600))
				}
			}

			before := issue363ReadStoredInstance(t, c)
			oldDevices := inst.LocalDevices().Clone()
			oldDescription := inst.Description()
			require.False(t, inst.IsStateful())
			require.False(t, before.record.Stateful)

			err := issue363Restore(t, inst, model, source, true, false)
			require.EqualError(t, err, issue363StateError)
			after := issue363ReadStoredInstance(t, c)
			require.Equal(t, before.record, after.record)
			require.Equal(t, before.config, after.config)
			require.Equal(t, before.devices, after.devices)
			require.Equal(t, oldConfig, inst.LocalConfig())
			require.Equal(t, oldDevices, inst.LocalDevices())
			require.Equal(t, oldDescription, inst.Description())
			require.Equal(t, row.ephemeral, inst.IsEphemeral())
			require.False(t, inst.IsStateful())
			require.Empty(t, pool.flags)
			if model != nil {
				require.Empty(t, bug107Commands(issue63Commands(model), "quit"))
			}

			if row.checkpoint {
				info, err := os.Stat(c.StatePath())
				require.NoError(t, err)
				require.Equal(t, row.driver == "lxc", info.IsDir())
				if row.driver == "qemu" {
					content, err := os.ReadFile(c.StatePath())
					require.NoError(t, err)
					require.Equal(t, checkpoint, content)
				}
			}
		})
	}
}
