package backup_test

import (
	"context"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/backup"
	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/internal/server/db/cluster"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/project"
	"github.com/lxc/incus/v7/internal/server/state"
	internalUtil "github.com/lxc/incus/v7/internal/util"
	"github.com/lxc/incus/v7/shared/api"
)

// renameTestBackup is the part of a stored backup that the rename tests use.
type renameTestBackup interface {
	Name() string
	Rename(newName string) error
}

// renameTestKind describes the stored backups of one owner type for the rename tests.
type renameTestKind struct {
	// table is the database table of the backup records.
	table string

	// owner and otherOwner are the names of the backups' owner and of another owner.
	owner      string
	otherOwner string

	// path returns the archive path of a backup.
	path func(name string) string

	// create creates the owner with backup records of the given names and returns their IDs.
	create func(t *testing.T, c *db.Cluster, names ...string) []int64

	// load returns the backup object of a record.
	load func(s *state.State, id int64, name string) renameTestBackup
}

// renameTestExec runs a statement on the test database.
func renameTestExec(t *testing.T, c *db.Cluster, stmt string) {
	err := c.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		_, err := tx.Tx().ExecContext(ctx, stmt)
		return err
	})
	require.NoError(t, err)
}

// renameTestContent returns the content of a file, or "" if it is missing.
func renameTestContent(t *testing.T, path string) string {
	content, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return ""
	}

	require.NoError(t, err)

	return string(content)
}

// runRenameIntegrity checks that a backup rename never replaces another archive and restores the archive when the record rename fails.
func runRenameIntegrity(t *testing.T, kind renameTestKind) {
	name := func(owner string, backupName string) string {
		return owner + "/" + backupName
	}

	t.Run("existing_backup", func(t *testing.T) {
		s, c, _ := newScopeTestState(t)
		src, dst := name(kind.owner, "backup0"), name(kind.owner, "backup1")
		ids := kind.create(t, c, src, dst)
		scopeTestWriteFile(t, kind.path(src))
		scopeTestWriteFile(t, kind.path(dst))

		b := kind.load(s, ids[0], src)
		err := b.Rename(dst)

		assert.Equal(t, kind.path(src), renameTestContent(t, kind.path(src)))
		assert.Equal(t, kind.path(dst), renameTestContent(t, kind.path(dst)))
		assert.Equal(t, src, scopeTestRowName(t, c, kind.table, ids[0]))
		assert.Equal(t, dst, scopeTestRowName(t, c, kind.table, ids[1]))
		assert.Equal(t, src, b.Name())
		require.True(t, api.StatusErrorCheck(err, http.StatusConflict), err)
		require.EqualError(t, err, `Backup "`+dst+`" already exists`)
	})

	t.Run("orphan_destination", func(t *testing.T) {
		s, c, _ := newScopeTestState(t)
		src, dst := name(kind.owner, "backup0"), name(kind.owner, "backup1")
		ids := kind.create(t, c, src)
		scopeTestWriteFile(t, kind.path(src))
		scopeTestWriteFile(t, kind.path(dst))

		b := kind.load(s, ids[0], src)
		err := b.Rename(dst)

		assert.Equal(t, kind.path(src), renameTestContent(t, kind.path(src)))
		assert.Equal(t, kind.path(dst), renameTestContent(t, kind.path(dst)))
		assert.Equal(t, src, scopeTestRowName(t, c, kind.table, ids[0]))
		assert.Equal(t, src, b.Name())

		var destinationCount int
		queryErr := c.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
			return tx.Tx().QueryRowContext(ctx, "SELECT COUNT(*) FROM "+kind.table+" WHERE name=?", dst).Scan(&destinationCount)
		})
		require.NoError(t, queryErr)
		assert.Zero(t, destinationCount)

		require.True(t, api.StatusErrorCheck(err, http.StatusConflict), err)
		require.EqualError(t, err, `Backup "`+dst+`" already exists`)
	})

	t.Run("database_failure", func(t *testing.T) {
		s, c, _ := newScopeTestState(t)
		src, dst := name(kind.owner, "backup0"), name(kind.otherOwner, "backup0")
		ids := kind.create(t, c, src)
		scopeTestWriteFile(t, kind.path(src))
		renameTestExec(t, c, "CREATE TRIGGER issue224_fail_backup_rename BEFORE UPDATE OF name ON "+kind.table+" BEGIN SELECT RAISE(ABORT, 'issue224 forced rename failure'); END")

		b := kind.load(s, ids[0], src)
		err := b.Rename(dst)

		assert.Equal(t, kind.path(src), renameTestContent(t, kind.path(src)))
		assert.NoFileExists(t, kind.path(dst))
		assert.NoDirExists(t, filepath.Dir(kind.path(dst)))
		assert.Equal(t, src, scopeTestRowName(t, c, kind.table, ids[0]))
		assert.Equal(t, src, b.Name())
		require.ErrorContains(t, err, "issue224 forced rename failure")
	})

	t.Run("parent_round_trip", func(t *testing.T) {
		s, c, _ := newScopeTestState(t)
		src, dst := name(kind.owner, "backup0"), name(kind.otherOwner, "backup0")
		ids := kind.create(t, c, src)
		scopeTestWriteFile(t, kind.path(src))

		b := kind.load(s, ids[0], src)
		for _, step := range [][2]string{{src, dst}, {dst, src}} {
			require.NoError(t, b.Rename(step[1]))
			require.Equal(t, step[1], scopeTestRowName(t, c, kind.table, ids[0]))
			require.Equal(t, step[1], b.Name())
			require.Equal(t, kind.path(src), renameTestContent(t, kind.path(step[1])))
			require.NoFileExists(t, kind.path(step[0]))
			require.NoDirExists(t, filepath.Dir(kind.path(step[0])))
		}
	})
}

// TestInstanceBackupRenameIntegrity checks that an instance backup rename never replaces another archive and restores the archive when the record rename fails.
func TestInstanceBackupRenameIntegrity(t *testing.T) {
	runRenameIntegrity(t, renameTestKind{
		table:      "instances_backups",
		owner:      "c1",
		otherOwner: "c2",
		path: func(name string) string {
			return internalUtil.VarPath("backups", "instances", project.Instance(api.ProjectDefaultName, name))
		},
		create: func(t *testing.T, c *db.Cluster, names ...string) []int64 {
			ids := make([]int64, len(names))
			err := c.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
				instID, err := cluster.CreateInstance(ctx, tx.Tx(), cluster.Instance{Project: api.ProjectDefaultName, Name: "c1", Node: "none", Type: instancetype.Container, Architecture: 1, CreationDate: time.Now()})
				if err != nil {
					return err
				}

				for i, name := range names {
					result, err := tx.Tx().ExecContext(ctx, "INSERT INTO instances_backups (instance_id, name, creation_date, expiry_date) VALUES (?, ?, ?, 0)", instID, name, time.Now().Unix())
					if err != nil {
						return err
					}

					ids[i], err = result.LastInsertId()
					if err != nil {
						return err
					}
				}

				return nil
			})
			require.NoError(t, err)

			return ids
		},
		load: func(s *state.State, id int64, name string) renameTestBackup {
			return backup.NewInstanceBackup(s, scopeTestInstance{project: api.ProjectDefaultName}, int(id), name, time.Now(), time.Time{}, false, false, false)
		},
	})
}

// TestVolumeBackupRenameIntegrity checks that a custom volume backup rename never replaces another archive and restores the archive when the record rename fails.
func TestVolumeBackupRenameIntegrity(t *testing.T) {
	runRenameIntegrity(t, renameTestKind{
		table:      "storage_volumes_backups",
		owner:      "v",
		otherOwner: "w",
		path: func(name string) string {
			return internalUtil.VarPath("backups", "custom", "pool1", project.StorageVolume(api.ProjectDefaultName, name))
		},
		create: func(t *testing.T, c *db.Cluster, names ...string) []int64 {
			ids := make([]int64, len(names))
			err := c.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
				poolID, err := tx.CreateStoragePool(ctx, "pool1", "", "dir", nil)
				if err != nil {
					return err
				}

				volID, err := tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, "v", "", db.StoragePoolVolumeTypeCustom, poolID, nil, db.StoragePoolVolumeContentTypeFS, time.Now())
				if err != nil {
					return err
				}

				for i, name := range names {
					result, err := tx.Tx().ExecContext(ctx, "INSERT INTO storage_volumes_backups (storage_volume_id, name, creation_date, expiry_date) VALUES (?, ?, ?, 0)", volID, name, time.Now().Unix())
					if err != nil {
						return err
					}

					ids[i], err = result.LastInsertId()
					if err != nil {
						return err
					}
				}

				return nil
			})
			require.NoError(t, err)

			return ids
		},
		load: func(s *state.State, id int64, name string) renameTestBackup {
			return backup.NewVolumeBackup(s, api.ProjectDefaultName, "pool1", "v", int(id), name, time.Now(), time.Time{}, false, false)
		},
	})
}
