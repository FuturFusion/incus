package backup_test

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/backup"
	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/internal/server/db/cluster"
	"github.com/lxc/incus/v7/internal/server/events"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/project"
	"github.com/lxc/incus/v7/internal/server/state"
	internalUtil "github.com/lxc/incus/v7/internal/util"
	"github.com/lxc/incus/v7/shared/api"
)

// scopeTestInstance is the instance of an instance backup in the scope tests.
type scopeTestInstance struct {
	project string
}

// Name returns the instance name.
func (i scopeTestInstance) Name() string {
	return "c1"
}

// Project returns the instance's project.
func (i scopeTestInstance) Project() api.Project {
	return api.Project{Name: i.project}
}

// Operation returns no operation.
func (i scopeTestInstance) Operation() *operations.Operation {
	return nil
}

// newScopeTestState returns a state with a test database that has a project "p2" and a member "member2", and its own INCUS_DIR.
func newScopeTestState(t *testing.T) (*state.State, *db.Cluster, int64) {
	t.Setenv("INCUS_DIR", t.TempDir())

	remoteDrivers := db.StorageRemoteDriverNames
	db.StorageRemoteDriverNames = func() []string { return []string{"ceph"} }
	t.Cleanup(func() { db.StorageRemoteDriverNames = remoteDrivers })

	c, cleanup := db.NewTestCluster(t)
	t.Cleanup(cleanup)

	var member2 int64
	err := c.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		_, err := cluster.CreateProject(ctx, tx.Tx(), cluster.Project{Name: "p2"})
		if err != nil {
			return err
		}

		member2, err = tx.CreateNode("member2", "192.0.2.2:8443")

		return err
	})
	require.NoError(t, err)

	return &state.State{DB: &db.DB{Cluster: c}, Events: events.NewServer(false, false, nil)}, c, member2
}

// scopeTestRowName returns the name of the backup record with the given ID in the table, or "" if it is gone.
func scopeTestRowName(t *testing.T, c *db.Cluster, table string, id int64) string {
	var name string
	err := c.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		err := tx.Tx().QueryRowContext(ctx, "SELECT name FROM "+table+" WHERE id=?", id).Scan(&name)
		if errors.Is(err, sql.ErrNoRows) {
			name = ""
			return nil
		}

		return err
	})
	require.NoError(t, err)

	return name
}

// scopeTestWriteFile writes a backup file.
func scopeTestWriteFile(t *testing.T, path string) {
	require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o700))
	require.NoError(t, os.WriteFile(path, []byte(path), 0o600))
}

// TestVolumeBackupScope checks that renaming and deleting a custom volume backup change only its own volume's record.
func TestVolumeBackupScope(t *testing.T) {
	type owner struct {
		project   string
		pool      string
		onMember2 bool
	}

	local := owner{project: api.ProjectDefaultName, pool: "pool1"}
	decoys := []struct {
		name  string
		owner owner
	}{
		{name: "pool", owner: owner{project: api.ProjectDefaultName, pool: "pool2"}},
		{name: "project", owner: owner{project: "p2", pool: "pool1"}},
		{name: "member", owner: owner{project: api.ProjectDefaultName, pool: "pool1", onMember2: true}},
		{name: "remote", owner: owner{project: api.ProjectDefaultName, pool: "remote"}},
	}

	for _, decoy := range decoys {
		// Each owner is the target once, so a lookup that picks either same-named record is caught.
		for _, owners := range [][2]owner{{local, decoy.owner}, {decoy.owner, local}} {
			t.Run(decoy.name, func(t *testing.T) {
				s, c, member2 := newScopeTestState(t)
				localID := c.GetNodeID()

				memberID := func(o owner) int64 {
					if o.onMember2 {
						return member2
					}

					return localID
				}

				// Each owner has a custom volume "v" with a backup "v/backup0", the target's created last.
				ids := make([]int64, 2)
				err := c.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
					for _, pool := range []struct{ name, driver string }{{"pool1", "dir"}, {"pool2", "dir"}, {"remote", "ceph"}} {
						_, err := tx.CreateStoragePool(ctx, pool.name, "", pool.driver, nil)
						if err != nil {
							return err
						}
					}

					for i := 1; i >= 0; i-- {
						poolID, err := tx.GetStoragePoolID(ctx, owners[i].pool)
						if err != nil {
							return err
						}

						tx.NodeID(memberID(owners[i]))
						volID, err := tx.CreateStoragePoolVolume(ctx, owners[i].project, "v", "", db.StoragePoolVolumeTypeCustom, poolID, nil, db.StoragePoolVolumeContentTypeFS, time.Now())
						if err != nil {
							return err
						}

						result, err := tx.Tx().ExecContext(ctx, "INSERT INTO storage_volumes_backups (storage_volume_id, name, creation_date, expiry_date) VALUES (?, 'v/backup0', ?, 0)", volID, time.Now().Unix())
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

				target, other := owners[0], owners[1]
				c.NodeID(memberID(target))

				path := func(o owner, name string) string {
					return internalUtil.VarPath("backups", "custom", o.pool, project.StorageVolume(o.project, name))
				}

				// The other owner's file is on this member unless it is the same-named volume of another member.
				otherFile := path(other, "v/backup0")
				otherIsHere := path(target, "v/backup0") != otherFile
				scopeTestWriteFile(t, path(target, "v/backup0"))
				if otherIsHere {
					scopeTestWriteFile(t, otherFile)
				}

				b := backup.NewVolumeBackup(s, target.project, target.pool, "v", int(ids[0]), "v/backup0", time.Now(), time.Time{}, false, false)

				require.NoError(t, b.Rename("v/renamed"))
				require.Equal(t, "v/renamed", scopeTestRowName(t, c, "storage_volumes_backups", ids[0]))
				require.Equal(t, "v/backup0", scopeTestRowName(t, c, "storage_volumes_backups", ids[1]))
				require.FileExists(t, path(target, "v/renamed"))

				// The same object renames it back.
				require.NoError(t, b.Rename("v/backup0"))
				require.Equal(t, "v/backup0", scopeTestRowName(t, c, "storage_volumes_backups", ids[0]))
				require.Equal(t, "v/backup0", b.Name())
				require.FileExists(t, path(target, "v/backup0"))

				require.NoError(t, b.Delete())
				require.Empty(t, scopeTestRowName(t, c, "storage_volumes_backups", ids[0]))
				require.Equal(t, "v/backup0", scopeTestRowName(t, c, "storage_volumes_backups", ids[1]))
				if otherIsHere {
					content, err := os.ReadFile(otherFile)
					require.NoError(t, err)
					require.Equal(t, otherFile, string(content))
				}
			})
		}
	}
}

// TestInstanceBackupScope checks that renaming and deleting an instance backup change only its own instance's record.
func TestInstanceBackupScope(t *testing.T) {
	// Each project's instance is the target once, so a lookup that picks either same-named record is caught.
	for _, projects := range [][2]string{{api.ProjectDefaultName, "p2"}, {"p2", api.ProjectDefaultName}} {
		t.Run(projects[0], func(t *testing.T) {
			s, c, _ := newScopeTestState(t)

			// Each project has an instance "c1" with a backup "c1/backup0", the target's created last.
			ids := make([]int64, 2)
			err := c.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
				for i := 1; i >= 0; i-- {
					instID, err := cluster.CreateInstance(ctx, tx.Tx(), cluster.Instance{Project: projects[i], Name: "c1", Node: "none", Type: instancetype.Container, Architecture: 1, CreationDate: time.Now()})
					if err != nil {
						return err
					}

					result, err := tx.Tx().ExecContext(ctx, "INSERT INTO instances_backups (instance_id, name, creation_date, expiry_date) VALUES (?, 'c1/backup0', ?, 0)", instID, time.Now().Unix())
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

			path := func(projectName string, name string) string {
				return internalUtil.VarPath("backups", "instances", project.Instance(projectName, name))
			}

			otherFile := path(projects[1], "c1/backup0")
			scopeTestWriteFile(t, path(projects[0], "c1/backup0"))
			scopeTestWriteFile(t, otherFile)

			b := backup.NewInstanceBackup(s, scopeTestInstance{project: projects[0]}, int(ids[0]), "c1/backup0", time.Now(), time.Time{}, false, false, false)

			require.NoError(t, b.Rename("c1/renamed"))
			require.Equal(t, "c1/renamed", scopeTestRowName(t, c, "instances_backups", ids[0]))
			require.Equal(t, "c1/backup0", scopeTestRowName(t, c, "instances_backups", ids[1]))

			// Delete while both records have the same name again.
			require.NoError(t, b.Rename("c1/backup0"))
			require.Equal(t, "c1/backup0", scopeTestRowName(t, c, "instances_backups", ids[0]))

			require.NoError(t, b.Delete())
			require.Empty(t, scopeTestRowName(t, c, "instances_backups", ids[0]))
			require.Equal(t, "c1/backup0", scopeTestRowName(t, c, "instances_backups", ids[1]))

			content, err := os.ReadFile(otherFile)
			require.NoError(t, err)
			require.Equal(t, otherFile, string(content))
		})
	}
}
