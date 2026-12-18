package backup_test

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/backup"
	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/internal/server/project"
	internalUtil "github.com/lxc/incus/v7/internal/util"
	"github.com/lxc/incus/v7/shared/api"
)

// TestBucketBackupScope checks that renaming and deleting a bucket backup change only its own bucket's record.
func TestBucketBackupScope(t *testing.T) {
	type owner struct {
		project string
		pool    string
		member  string
	}

	// Same-named buckets the schema allows side by side; an empty member is a pool-wide bucket.
	pairs := []struct {
		name   string
		owners [2]owner
	}{
		{name: "member", owners: [2]owner{{api.ProjectDefaultName, "local", "none"}, {api.ProjectDefaultName, "local", "member2"}}},
		{name: "pool", owners: [2]owner{{api.ProjectDefaultName, "remote1", ""}, {api.ProjectDefaultName, "remote2", ""}}},
		{name: "project", owners: [2]owner{{api.ProjectDefaultName, "remote1", ""}, {"p2", "remote2", ""}}},
		{name: "remote", owners: [2]owner{{api.ProjectDefaultName, "local", "none"}, {api.ProjectDefaultName, "remote1", ""}}},
	}

	for _, pair := range pairs {
		// Each owner is the target once, so a lookup that picks either same-named record is caught.
		for _, order := range [][2]int{{0, 1}, {1, 0}} {
			for _, action := range []string{"rename", "delete"} {
				target, other := pair.owners[order[0]], pair.owners[order[1]]

				t.Run(pair.name+"-"+target.project+"-"+target.pool+"-"+target.member+"-"+action, func(t *testing.T) {
					s, c, member2 := newScopeTestState(t)
					memberIDs := map[string]int64{"none": c.GetNodeID(), "member2": member2}

					// Each owner has a bucket "logs" with a backup "logs/backup0", the target's created last.
					var ids []int64
					err := c.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
						createdIDs := make([]int64, 2)

						for _, pool := range []string{"local", "remote1", "remote2"} {
							_, err := tx.CreateStoragePool(ctx, pool, "", "dir", nil)
							if err != nil {
								return err
							}
						}

						for i, o := range []owner{other, target} {
							poolID, err := tx.GetStoragePoolID(ctx, o.pool)
							if err != nil {
								return err
							}

							if o.member != "" {
								tx.NodeID(memberIDs[o.member])
							}

							bucketID, err := tx.CreateStoragePoolBucket(ctx, poolID, o.project, o.member != "", api.StorageBucketsPost{Name: "logs"})
							if err != nil {
								return err
							}

							result, err := tx.Tx().ExecContext(ctx, "INSERT INTO storage_buckets_backups (storage_bucket_id, name, creation_date, expiry_date) VALUES (?, 'logs/backup0', ?, 0)", bucketID, time.Now().Unix())
							if err != nil {
								return err
							}

							createdIDs[1-i], err = result.LastInsertId()
							if err != nil {
								return err
							}
						}

						ids = createdIDs
						return nil
					})
					require.NoError(t, err)

					// The request runs on the target bucket's member.
					if target.member != "" {
						c.NodeID(memberIDs[target.member])
					}

					path := func(o owner, name string) string {
						return internalUtil.VarPath("backups", "buckets", o.pool, project.StorageBucket(o.project, name))
					}

					// The other owner's archive is on this member unless it is the same-named bucket of another member.
					otherFile := path(other, "logs/backup0")
					otherIsHere := path(target, "logs/backup0") != otherFile
					scopeTestWriteFile(t, path(target, "logs/backup0"))
					if otherIsHere {
						scopeTestWriteFile(t, otherFile)
					}

					b := backup.NewBucketBackup(s, target.project, target.pool, "logs", int(ids[0]), "logs/backup0", time.Now(), time.Time{})

					if action == "rename" {
						require.NoError(t, b.Rename("logs/renamed"))
						require.Equal(t, "logs/renamed", scopeTestRowName(t, c, "storage_buckets_backups", ids[0]))
						require.FileExists(t, path(target, "logs/renamed"))
					} else {
						require.NoError(t, b.Delete())
						require.Empty(t, scopeTestRowName(t, c, "storage_buckets_backups", ids[0]))
					}

					require.NoFileExists(t, path(target, "logs/backup0"))
					require.Equal(t, "logs/backup0", scopeTestRowName(t, c, "storage_buckets_backups", ids[1]))
					if otherIsHere {
						content, err := os.ReadFile(otherFile)
						require.NoError(t, err)
						require.Equal(t, otherFile, string(content))
					}
				})
			}
		}
	}
}
