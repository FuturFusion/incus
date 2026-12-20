package drivers

import (
	"context"
	"errors"
	"os"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/db"
	dbCluster "github.com/lxc/incus/v7/internal/server/db/cluster"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/operationlock"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/state"
	storagePools "github.com/lxc/incus/v7/internal/server/storage"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/revert"
)

// issue585Run is a call in its own goroutine.
type issue585Run struct {
	err  error
	done chan struct{}
}

// issue585Go runs call in its own goroutine, which ends before the test's clean-up.
func issue585Go(t *testing.T, call func() error) *issue585Run {
	t.Helper()

	r := &issue585Run{done: make(chan struct{})}
	t.Cleanup(func() { _ = r.wait(t) })
	go func() {
		defer close(r.done)
		r.err = call()
	}()

	return r
}

// waits returns true once a call is parked on the snapshots lock, or false once this call ended or got as far as writing a backup file.
func (r *issue585Run) waits(t *testing.T) bool {
	t.Helper()

	buf := make([]byte, 4<<20)
	for deadline := time.Now().Add(time.Minute); time.Now().Before(deadline); time.Sleep(time.Millisecond) {
		select {
		case <-r.done:
			return false
		default:
		}

		for _, stack := range strings.Split(string(buf[:runtime.Stack(buf, true)]), "\n\n") {
			status, frames, _ := strings.Cut(stack, "\n")
			if !strings.Contains(status, "[select") || !strings.HasPrefix(frames, "github.com/lxc/incus/v7/internal/server/locking.Lock(") {
				continue
			}

			if strings.Contains(frames, ".lockSnapshots(") {
				return true
			}

			if strings.Contains(frames, ".updateBackupFileLock(") {
				return false
			}
		}
	}

	t.Error("The call neither waits nor ends")

	return false
}

// wait returns the result of the call.
func (r *issue585Run) wait(t *testing.T) error {
	t.Helper()

	select {
	case <-r.done:
		return r.err
	case <-time.After(time.Minute):
		require.Fail(t, "The call doesn't end")
		return nil
	}
}

// issue585Instance returns a stopped instance, or a running VM, with the record of its volume in the mock pool.
func issue585Instance(t *testing.T, driver string, name string, running bool, config map[string]string) (instance.Instance, *common, *bug107Monitor) {
	t.Helper()

	inst, c, model := issue363Instance(t, driver, name, running, false, config)
	volType := db.StoragePoolVolumeTypeContainer
	contentType := db.StoragePoolVolumeContentTypeFS
	if driver == "qemu" {
		volType = db.StoragePoolVolumeTypeVM
		contentType = db.StoragePoolVolumeContentTypeBlock
	}

	err := c.state.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		poolID, err := tx.GetStoragePoolID(ctx, "pool1")
		if err != nil {
			return err
		}

		_, err = tx.CreateStoragePoolVolume(ctx, c.project.Name, c.name, "", volType, poolID, nil, contentType, time.Now())

		return err
	})
	require.NoError(t, err)

	return inst, c, model
}

// issue585Snapshots returns the config of each snapshot record of the instance.
func issue585Snapshots(t *testing.T, c *common) map[string]map[string]string {
	t.Helper()

	snapshots := map[string]map[string]string{}
	err := c.state.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		records, err := dbCluster.GetInstanceSnapshots(ctx, tx.Tx(), dbCluster.InstanceSnapshotFilter{Project: &c.project.Name, Instance: &c.name})
		if err != nil {
			return err
		}

		for _, record := range records {
			snapshots[record.Name], err = dbCluster.GetInstanceSnapshotConfig(ctx, tx.Tx(), record.ID)
			if err != nil {
				return err
			}
		}

		return nil
	})
	require.NoError(t, err)

	return snapshots
}

// issue585Pool is a pool with hooks for the backup file and for the deletion of a snapshot.
type issue585Pool struct {
	storagePools.Pool
	onBackupFile func() error
	onDelete     func(name string)
}

// UpdateInstanceBackupFile runs the hook first.
func (p *issue585Pool) UpdateInstanceBackupFile(inst instance.Instance, snapshots bool, op *operations.Operation) error {
	err := p.onBackupFile()
	if err != nil {
		return err
	}

	return p.Pool.UpdateInstanceBackupFile(inst, snapshots, op)
}

// DeleteInstanceSnapshot runs the hook first.
func (p *issue585Pool) DeleteInstanceSnapshot(inst instance.Instance, cleanupDependencies bool, op *operations.Operation) error {
	p.onDelete(inst.Name())
	return p.Pool.DeleteInstanceSnapshot(inst, cleanupDependencies, op)
}

// TestIssue585CreationWaitsForDeletion checks that a creation adds no record and saves no state before a deletion updated the backup file, and then goes on with the instance as it is.
func TestIssue585CreationWaitsForDeletion(t *testing.T) {
	for _, tt := range []struct {
		name     string
		driver   string
		stateful bool
		wantErr  string
	}{
		{name: "lxc", driver: "lxc"},
		{name: "qemu", driver: "qemu"},
		// The change during the wait makes the stateful snapshots fail before their state save.
		{name: "lxc-stateful", driver: "lxc", stateful: true, wantErr: "Stateful snapshots require that the instance has migration.stateful"},
		{name: "qemu-stateful", driver: "qemu", stateful: true, wantErr: "Stateful snapshot requires migration.stateful"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			running := tt.stateful && tt.driver == "qemu"
			config := map[string]string{"user.state": "old", "limits.memory": "64MiB", "migration.stateful": "true"}
			if running {
				config["volatile.vm.definition"] = "pc"
			}

			inst, c, model := issue585Instance(t, tt.driver, "issue585-"+tt.name, running, config)
			if running {
				require.NoError(t, os.MkdirAll(inst.Path(), 0o700))
				model.mu.Lock()
				model.fail["migrate"] = errors.New("Unexpected state save")
				model.mu.Unlock()
			}

			// Only the operation moving the instance may create snapshots now.
			op := &operations.Operation{}
			release, err := operationlock.ReserveCrossMemberMoveForOperation(c.project.Name, c.name, op)
			require.NoError(t, err)
			t.Cleanup(release)

			inst.SetOperation(op)
			require.NoError(t, inst.Snapshot("snap0", time.Time{}, false))
			snapshot, err := instance.LoadByProjectAndName(c.state, c.project.Name, c.name+"/snap0")
			require.NoError(t, err)

			// The creation starts while the deletion writes the parent's backup file, its last step.
			var creation *issue585Run
			var recorded map[string]map[string]string
			waited := false
			pool := &issue585Pool{Pool: c.storagePool}
			pool.onBackupFile = func() error {
				creation = issue585Go(t, func() error { return inst.Snapshot("snap1", time.Time{}, tt.stateful) })
				waited = creation.waits(t)
				recorded = issue585Snapshots(t, c)

				return c.state.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
					return tx.UpdateInstanceConfig(c.id, map[string]string{"user.state": "new", "migration.stateful": "false"})
				})
			}

			parentLoaded := atomic.Bool{}
			load := instance.Load
			t.Cleanup(func() { instance.Load = load })
			instance.Load = func(s *state.State, args db.InstanceArgs, p api.Project) (instance.Instance, error) {
				loaded, err := load(s, args, p)
				if err == nil && args.Name == c.name && parentLoaded.CompareAndSwap(false, true) {
					switch parent := loaded.(type) {
					case *lxc:
						parent.storagePool = pool
					case *qemu:
						parent.storagePool = pool
					}
				}

				return loaded, err
			}

			require.NoError(t, snapshot.Delete(false, true))
			err = creation.wait(t)
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
			} else {
				require.NoError(t, err)
				require.Equal(t, "new", issue585Snapshots(t, c)["snap1"]["user.state"])
			}

			if running {
				require.Empty(t, bug107Commands(issue63Commands(model), "migrate"), "State save")
			}

			require.True(t, waited, "The creation didn't wait")
			require.Empty(t, recorded, "Snapshot records during the deletion")
		})
	}
}

// TestIssue585FailedCreationExcludesDeletion checks that a failed creation removes its snapshot, and resumes the guest, before a waiting deletion starts.
func TestIssue585FailedCreationExcludesDeletion(t *testing.T) {
	for _, driver := range []string{"lxc", "qemu"} {
		t.Run(driver, func(t *testing.T) {
			vm := driver == "qemu"
			config := map[string]string{}
			if vm {
				config = map[string]string{"limits.memory": "64MiB", "migration.stateful": "true", "volatile.vm.definition": "pc"}
			}

			inst, c, model := issue585Instance(t, driver, "issue585-failed-"+driver, vm, config)
			require.NoError(t, os.MkdirAll(inst.Path(), 0o700))
			require.NoError(t, inst.Snapshot("snap0", time.Time{}, false))

			deleted := []string{}
			resumes := -1
			pool := &issue585Pool{Pool: c.storagePool}
			pool.onDelete = func(name string) {
				deleted = append(deleted, name)
				if name == c.name+"/snap0" {
					resumes = issue63Count(model, "cont")
				}
			}

			// The pool sees the deletions of VM snapshots, a container loads its own.
			load, create := instance.Load, instance.Create
			t.Cleanup(func() { instance.Load, instance.Create = load, create })
			usePool := func(inst instance.Instance) {
				d, ok := inst.(*qemu)
				if ok && d.isSnapshot {
					d.storagePool = pool
				}
			}

			instance.Load = func(s *state.State, args db.InstanceArgs, p api.Project) (instance.Instance, error) {
				inst, err := load(s, args, p)
				usePool(inst)

				return inst, err
			}

			instance.Create = func(s *state.State, args db.InstanceArgs, p api.Project, partialDeviceValidation bool, op *operations.Operation) (instance.Instance, revert.Hook, error) {
				inst, cleanup, err := create(s, args, p, partialDeviceValidation, op)
				usePool(inst)

				return inst, cleanup, err
			}

			snapshot, err := instance.LoadByProjectAndName(c.state, c.project.Name, c.name+"/snap0")
			require.NoError(t, err)

			var deletion *issue585Run
			waited, refreshed := false, false
			errBackupFile := errors.New("No space left on device")
			pool.onBackupFile = func() error {
				if deletion != nil {
					refreshed = true
					return nil
				}

				deletion = issue585Go(t, func() error { return snapshot.Delete(false, true) })
				waited = deletion.waits(t)

				return errBackupFile
			}

			c.storagePool = pool

			var logs *issue163Log
			if vm {
				logs = issue585StateSave(t, inst, model)
			}

			creation := issue585Go(t, func() error { return inst.Snapshot("snap1", time.Time{}, vm) })
			require.ErrorIs(t, creation.wait(t), errBackupFile)
			require.NoError(t, deletion.wait(t))
			require.True(t, waited, "The deletion didn't wait")
			require.True(t, refreshed, "The rollback didn't refresh the backup file")
			require.Empty(t, issue585Snapshots(t, c), "Snapshot records")

			if vm {
				require.Equal(t, []string{c.name + "/snap1", c.name + "/snap0"}, deleted, "Deletions")
				require.Equal(t, 1, resumes, "Resumes before the waiting deletion")

				select {
				case <-logs.resynced:
				case <-time.After(time.Minute):
					require.Fail(t, "The guest clock wasn't resynced")
				}
			}
		})
	}
}

// issue585StateSave makes state saves of a fake running VM complete, and ends its monitor at the clock resync after the resume.
func issue585StateSave(t *testing.T, inst instance.Instance, model *bug107Monitor) *issue163Log {
	t.Helper()

	d, ok := inst.(*qemu)
	require.True(t, ok)

	monitor, err := d.qmpConnect()
	require.NoError(t, err)

	logs := &issue163Log{Logger: d.logger, resynced: make(chan struct{}), stop: func() {
		_ = os.Remove(d.monitorPath())
		monitor.Disconnect()
	}}
	d.logger = logs

	model.mu.Lock()
	model.beforeReply = func(command bug107Command) bool {
		if command.Execute == "migrate" {
			model.mu.Lock()
			model.migration = "completed"
			model.stateSaved()
			model.mu.Unlock()
		}

		return true
	}

	model.mu.Unlock()

	return logs
}
