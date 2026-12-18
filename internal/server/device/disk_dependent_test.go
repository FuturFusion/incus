package device

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/internal/server/db/cluster"
	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/state"
	storagePools "github.com/lxc/incus/v7/internal/server/storage"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/util"
)

// backfillTestInstance is the instance the dependent disk is attached to.
type backfillTestInstance struct {
	instance.Instance
}

// Name returns the instance name.
func (i *backfillTestInstance) Name() string {
	return "c1"
}

// Project returns the default project.
func (i *backfillTestInstance) Project() api.Project {
	return api.Project{Name: api.ProjectDefaultName}
}

// backfillTestPool records whether the volume was flagged dependent when each of its snapshots was created.
type backfillTestPool struct {
	storagePools.Pool

	cluster *db.Cluster
	id      int64
	flagged map[string]bool
	calls   int
}

// ID returns the pool ID.
func (p *backfillTestPool) ID() int64 {
	return p.id
}

// CreateCustomVolumeSnapshot records the volume's dependent flag as stored at the time of the call.
func (p *backfillTestPool) CreateCustomVolumeSnapshot(projectName string, volName string, newSnapshotName string, _ time.Time, _ bool, _ *operations.Operation) error {
	dependent, err := volumeDependent(p.cluster, p.id, projectName, volName)
	if err != nil {
		return err
	}

	p.calls++
	p.flagged[newSnapshotName] = dependent

	return nil
}

// volumeDependent returns whether the stored custom volume is flagged dependent.
func volumeDependent(c *db.Cluster, poolID int64, projectName string, volName string) (bool, error) {
	var dbVolume *db.StorageVolume
	err := c.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		var err error
		dbVolume, err = tx.GetStoragePoolVolume(ctx, poolID, projectName, db.StoragePoolVolumeTypeCustom, volName, true)

		return err
	})
	if err != nil {
		return false, err
	}

	return util.IsTrue(dbVolume.Config["dependent"]), nil
}

// TestDiskUpdateDependentConfigBackfillsBeforeFlagging checks that attaching a dependent disk backfills the volume snapshots before flagging the volume.
func TestDiskUpdateDependentConfigBackfillsBeforeFlagging(t *testing.T) {
	c, cleanup := db.NewTestCluster(t)
	t.Cleanup(cleanup)

	previousRemoteDrivers := db.StorageRemoteDriverNames
	db.StorageRemoteDriverNames = func() []string { return nil }
	t.Cleanup(func() { db.StorageRemoteDriverNames = previousRemoteDrivers })

	var poolID int64
	created := time.Unix(1700000000, 0).UTC()
	err := c.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		var err error
		poolID, err = tx.CreateStoragePool(ctx, "pool1", "", "dir", nil)
		if err != nil {
			return err
		}

		_, err = tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, "data", "", db.StoragePoolVolumeTypeCustom, poolID, map[string]string{}, db.StoragePoolVolumeContentTypeBlock, created)
		if err != nil {
			return err
		}

		_, err = cluster.CreateInstance(ctx, tx.Tx(), cluster.Instance{
			Project: api.ProjectDefaultName, Name: "c1", Node: "none", Type: instancetype.VM, Architecture: 1,
		})
		if err != nil {
			return err
		}

		for _, name := range []string{"s0", "s1"} {
			_, err = cluster.CreateInstanceSnapshot(ctx, tx.Tx(), cluster.InstanceSnapshot{
				Project: api.ProjectDefaultName, Instance: "c1", Name: name, CreationDate: created,
			})
			if err != nil {
				return err
			}
		}

		return nil
	})
	require.NoError(t, err)

	pool := &backfillTestPool{cluster: c, id: poolID, flagged: map[string]bool{}}
	d := &disk{
		deviceCommon: deviceCommon{
			inst:   &backfillTestInstance{},
			name:   "data",
			config: deviceConfig.Device{"type": "disk", "pool": "pool1", "source": "data", "path": "/mnt", "dependent": "true"},
			state:  &state.State{DB: &db.DB{Cluster: c}},
		},
		pool: pool,
	}

	_, err = d.updateDependentConfig()
	require.NoError(t, err)

	// Every instance snapshot was backfilled once while the volume wasn't flagged yet.
	require.Equal(t, 2, pool.calls)
	require.Equal(t, map[string]bool{"s0": false, "s1": false}, pool.flagged)

	dependent, err := volumeDependent(c, poolID, api.ProjectDefaultName, "data")
	require.NoError(t, err)
	require.True(t, dependent)
}
