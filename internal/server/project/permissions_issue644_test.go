package project_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/internal/server/db/cluster"
	"github.com/lxc/incus/v7/internal/server/project"
	"github.com/lxc/incus/v7/shared/api"
)

// A volume moved within its project still counts the volumes of the same name on other cluster members.
func TestAllowVolumeMove_SameNameOnOtherMember(t *testing.T) {
	remoteDrivers := db.StorageRemoteDriverNames
	db.StorageRemoteDriverNames = func() []string { return nil }
	t.Cleanup(func() { db.StorageRemoteDriverNames = remoteDrivers })

	rows := []struct {
		limit   string
		refused string
	}{
		// 20GiB in use, a move keeps it at 20GiB.
		{limit: "15GiB", refused: `Reached maximum aggregate value "15GiB" for "limits.disk"`},
		{limit: "25GiB"},
	}

	for _, row := range rows {
		t.Run(row.limit, func(t *testing.T) {
			tx, cleanup := db.NewTestClusterTx(t)
			t.Cleanup(cleanup)

			ctx := context.Background()
			pa, err := tx.CreateStoragePool(ctx, "pa", "", "dir", nil)
			require.NoError(t, err)

			_, err = tx.CreateStoragePool(ctx, "pb", "", "dir", nil)
			require.NoError(t, err)

			member2, err := tx.CreateNode("member2", "10.0.0.2:8443")
			require.NoError(t, err)

			id, err := cluster.CreateProject(ctx, tx.Tx(), cluster.Project{Name: "p1"})
			require.NoError(t, err)

			err = cluster.CreateProjectConfig(ctx, tx.Tx(), id, map[string]string{"features.storage.volumes": "true", "limits.disk": row.limit})
			require.NoError(t, err)

			// Volume "v" on the local pool "pa" of both members.
			config := map[string]string{"size": "10GiB"}
			volumeID, err := tx.CreateStoragePoolVolume(ctx, "p1", "v", "", db.StoragePoolVolumeTypeCustom, pa, config, db.StoragePoolVolumeContentTypeFS, time.Now())
			require.NoError(t, err)

			otherID, err := tx.CreateStoragePoolVolume(ctx, "p1", "v-member2", "", db.StoragePoolVolumeTypeCustom, pa, config, db.StoragePoolVolumeContentTypeFS, time.Now())
			require.NoError(t, err)

			_, err = tx.Tx().Exec("UPDATE storage_volumes SET node_id=?, name='v' WHERE id=?", member2, otherID)
			require.NoError(t, err)

			vol := &api.StorageVolume{Name: "v", StorageVolumePut: api.StorageVolumePut{Config: config}}
			err = project.AllowVolumeMove(tx, "p1", volumeID, "p1", "pb", vol, "v")
			if row.refused == "" {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, row.refused)
			}
		})
	}
}
