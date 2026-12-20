package drivers

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/operations"
	storagePools "github.com/lxc/incus/v7/internal/server/storage"
	"github.com/lxc/incus/v7/shared/logger"
)

// issue597Log records the errors the instance logs.
type issue597Log struct {
	logger.Logger
	errors []string
}

// Error records the message with its context.
func (l *issue597Log) Error(msg string, args ...logger.Ctx) {
	l.errors = append(l.errors, fmt.Sprint(msg, args))
}

// TestIssue597RefusedRollbackKeepsSnapshot checks that a snapshot whose creation failed keeps its record when it can't be deleted, so that it can be deleted later.
func TestIssue597RefusedRollbackKeepsSnapshot(t *testing.T) {
	for _, driver := range []string{"lxc", "qemu"} {
		for _, refused := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/refused=%v", driver, refused), func(t *testing.T) {
				inst, c, _ := issue585Instance(t, driver, fmt.Sprintf("issue597-%s-%v", driver, refused), false, map[string]string{"limits.memory": "64MiB"})
				logs := &issue597Log{Logger: c.logger}
				c.logger = logs

				// A deletion starts with the warnings of the snapshot.
				rename := func(from string, to string) {
					err := c.state.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
						_, err := tx.Tx().ExecContext(ctx, "ALTER TABLE "+from+" RENAME TO "+to)
						return err
					})
					require.NoError(t, err)
				}

				errBackupFile := errors.New("No space left on device")
				writes := 0
				c.storagePool = &issue585Pool{Pool: c.storagePool, onBackupFile: func() error {
					writes++
					if writes > 1 {
						return nil
					}

					if refused {
						rename("warnings", "warnings_away")
					}

					return errBackupFile
				}}

				err := inst.Snapshot("s1", time.Time{}, false)
				require.ErrorIs(t, err, errBackupFile)
				require.Equal(t, 2, writes, "The backup file is written again after the rollback")

				if !refused {
					require.Empty(t, issue585Snapshots(t, c))
					require.Empty(t, logs.errors)

					return
				}

				rename("warnings_away", "warnings")
				require.Contains(t, issue585Snapshots(t, c), "s1", "The snapshot can't be deleted without its record")
				require.Len(t, logs.errors, 1)
				require.Contains(t, logs.errors[0], "Failed deleting the snapshot of a failed creation, it's kept for a later deletion")
				require.Contains(t, logs.errors[0], "s1")

				err = inst.Snapshot("s1", time.Time{}, false)
				require.ErrorContains(t, err, "Failed creating instance snapshot record \"s1\"")
				require.ErrorContains(t, err, "already exists")
				require.Contains(t, issue585Snapshots(t, c), "s1")

				snapshot, err := instance.LoadByProjectAndName(c.state, c.project.Name, c.name+"/s1")
				require.NoError(t, err)
				err = snapshot.Delete(false, true)
				require.NoError(t, err)
				require.Empty(t, issue585Snapshots(t, c))
			})
		}
	}
}

// TestIssue597CreationKeepsDiskUnmounted checks that a creation ends without a mount of the whole disk, which fails while the deletion of an earlier snapshot waits for its retry.
func TestIssue597CreationKeepsDiskUnmounted(t *testing.T) {
	for _, driver := range []string{"lxc", "qemu"} {
		t.Run(driver, func(t *testing.T) {
			inst, c, _ := issue363Instance(t, driver, "issue597-unmounted-"+driver, false, false, map[string]string{"limits.memory": "64MiB"})
			issue580DirVolumes(t, c, driver, 16<<20)
			for _, snapshots := range []bool{false, true} {
				err := os.MkdirAll(filepath.Dir(storagePools.InstancePath(c.dbType, c.project.Name, c.name, snapshots)), 0o700)
				require.NoError(t, err)
			}

			pool, err := storagePools.LoadByName(c.state, "pool1")
			require.NoError(t, err)
			volType, err := storagePools.InstanceTypeToVolumeType(c.dbType)
			require.NoError(t, err)
			vol := pool.GetVolume(volType, storagePools.InstanceContentType(inst), c.name, nil)

			written := false
			c.storagePool = &issue585Pool{Pool: c.storagePool, onBackupFile: func() error {
				written = true
				require.False(t, vol.MountInUse(), "The disk is mounted")

				return nil
			}}

			err = inst.Snapshot("s1", time.Time{}, false)
			require.NoError(t, err)
			require.True(t, written)
		})
	}
}

// issue597Pool counts the mounts of an instance.
type issue597Pool struct {
	storagePools.Pool
	mounts   int // With all its layers.
	requests int // For its files.
	open     int // Requests that haven't unmounted.
}

// MountInstance counts the mount.
func (p *issue597Pool) MountInstance(inst instance.Instance, op *operations.Operation) (*storagePools.MountInfo, error) {
	p.mounts++
	return p.Pool.MountInstance(inst, op)
}

// MountInstanceFiles counts the mount and its unmount.
func (p *issue597Pool) MountInstanceFiles(inst instance.Instance, op *operations.Operation) (func() error, error) {
	p.requests++
	p.open++

	return func() error { p.open--; return nil }, nil
}

// TestIssue597MetadataImageLeavesLayersAlone checks that the removal of a disk's metadata image mounts the VM's volume only.
func TestIssue597MetadataImageLeavesLayersAlone(t *testing.T) {
	inst, c, _ := issue585Instance(t, "qemu", "issue597-metadata", false, map[string]string{"limits.memory": "64MiB"})
	pool := &issue597Pool{Pool: c.storagePool}
	c.storagePool = pool

	d, ok := inst.(*qemu)
	require.True(t, ok)

	path := d.savedImageMetadataPath("data")
	err := os.MkdirAll(filepath.Dir(path), 0o700)
	require.NoError(t, err)
	err = os.WriteFile(path, nil, 0o600)
	require.NoError(t, err)

	err = d.removeImageMetadata("data")
	require.NoError(t, err)
	require.NoFileExists(t, path)
	require.Zero(t, pool.mounts)
	require.Equal(t, 1, pool.requests)
	require.Zero(t, pool.open)
}
