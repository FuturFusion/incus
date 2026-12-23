package drivers

import (
	"context"
	"encoding/json"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/db"
	dbCluster "github.com/lxc/incus/v7/internal/server/db/cluster"
	"github.com/lxc/incus/v7/internal/server/events"
	"github.com/lxc/incus/v7/internal/server/locking"
	"github.com/lxc/incus/v7/shared/api"
)

// issue785Parked returns true once a goroutine waits for the snapshots lock, or false after ten seconds.
func issue785Parked() bool {
	buf := make([]byte, 4<<20)
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(time.Millisecond) {
		for _, stack := range strings.Split(string(buf[:runtime.Stack(buf, true)]), "\n\n") {
			status, frames, _ := strings.Cut(stack, "\n")
			if strings.Contains(status, "[select") && strings.HasPrefix(frames, "github.com/lxc/incus/v7/internal/server/locking.Lock(") && strings.Contains(frames, ".lockSnapshots(") {
				return true
			}
		}
	}

	return false
}

// TestIssue785DeletionWaitsForSnapshotCreation checks that the deletion of an instance waits for a running creation of one of its
// snapshots, and then deletes the snapshot that the creation recorded meanwhile before the instance (issue 785).
func TestIssue785DeletionWaitsForSnapshotCreation(t *testing.T) {
	for _, driver := range []string{"qemu", "lxc"} {
		t.Run(driver, func(t *testing.T) {
			inst, c, _ := issue585Instance(t, driver, "issue785-"+driver, false, map[string]string{})

			var mu sync.Mutex
			actions := []string{}
			c.state.Events = events.NewServer(false, false, func(e api.Event) {
				event := api.EventLifecycle{}
				if e.Type == api.EventTypeLifecycle && json.Unmarshal(e.Metadata, &event) == nil {
					mu.Lock()
					actions = append(actions, event.Action)
					mu.Unlock()
				}
			})

			// A creation is under way when the deletion comes.
			unlock, _, err := c.lockSnapshots()
			require.NoError(t, err)
			t.Cleanup(unlock)
			deletion := issue585Go(t, func() error { return inst.Delete(true, true) })
			require.True(t, deletion.waits(t), "The deletion didn't wait for the creation")

			// The creation records its snapshot and ends.
			err = c.state.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
				_, err := dbCluster.CreateInstanceSnapshot(ctx, tx.Tx(), dbCluster.InstanceSnapshot{Project: c.project.Name, Instance: c.name, Name: "snap0", CreationDate: time.Now()})
				if err != nil {
					return err
				}

				poolID, err := tx.GetStoragePoolID(ctx, "pool1")
				if err != nil {
					return err
				}

				volType := db.StoragePoolVolumeTypeContainer
				if driver == "qemu" {
					volType = db.StoragePoolVolumeTypeVM
				}

				_, err = tx.CreateStorageVolumeSnapshot(ctx, c.project.Name, c.name+"/snap0", "", volType, poolID, nil, time.Now(), time.Time{})

				return err
			})
			require.NoError(t, err)
			unlock()

			require.NoError(t, deletion.wait(t))
			require.False(t, issue114Exists(t, c.state, c.name))

			mu.Lock()
			defer mu.Unlock()
			require.Equal(t, []string{api.EventLifecycleInstanceSnapshotDeleted, api.EventLifecycleInstanceDeleted}, actions)
		})
	}
}

// TestIssue785EphemeralStopWaitsForSnapshotCreation checks that the stop hook of an ephemeral instance deletes it only once a running
// creation of one of its snapshots has ended (issue 785).
func TestIssue785EphemeralStopWaitsForSnapshotCreation(t *testing.T) {
	for _, driver := range []string{"qemu", "lxc"} {
		t.Run(driver, func(t *testing.T) {
			name := fmt.Sprintf("i785-%s", driver)
			inst, s := issue114Instance(t, driver, name, true, nil)
			locker, ok := inst.(interface {
				lockSnapshots() (locking.UnlockFunc, bool, error)
			})
			require.True(t, ok)

			unlock, _, err := locker.lockSnapshots()
			require.NoError(t, err)
			t.Cleanup(unlock)
			wait := issue114StartStopHook(t, inst)
			require.True(t, issue785Parked(), "The stop hook didn't wait for the creation")
			require.True(t, issue114Exists(t, s, name), "The ephemeral instance was deleted during the creation")

			unlock()
			wait()
			require.False(t, issue114Exists(t, s, name))
		})
	}
}
