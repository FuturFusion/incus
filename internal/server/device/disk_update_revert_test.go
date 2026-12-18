package device

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/db"
	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/shared/api"
)

// shiftRollbackTestVolume changes another key of the volume, as a later step of the same request can.
func shiftRollbackTestVolume(t *testing.T, f *rollbackTestFixture) {
	t.Helper()

	err := f.cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		volume, err := tx.GetStoragePoolVolume(ctx, f.poolID, api.ProjectDefaultName, db.StoragePoolVolumeTypeCustom, "data", true)
		if err != nil {
			return err
		}

		volume.Config["volatile.idmap.last"] = "shifted"

		return tx.UpdateStoragePoolVolume(ctx, api.ProjectDefaultName, "data", db.StoragePoolVolumeTypeCustom, f.poolID, volume.Description, volume.Config)
	})
	require.NoError(t, err)
}

// TestDiskRevertUpdate checks that reverting a completed update deletes its backfill and restores only the dependent flag, once.
func TestDiskRevertUpdate(t *testing.T) {
	f := newRollbackTestFixture(t, rollbackTestConfig(""), nil, []string{"s0", "s1"})

	d := f.newDisk("true")
	require.NoError(t, d.Update(deviceConfig.Devices{"data": rollbackTestDevice("")}, false))
	config, _, snapshots := f.volume(t)
	require.Equal(t, rollbackTestConfig("true"), config)
	require.Equal(t, []string{"data/s0", "data/s1"}, snapshots)

	shiftRollbackTestVolume(t, f)
	d.RevertUpdate()
	d.RevertUpdate()

	want := rollbackTestConfig("")
	want["volatile.idmap.last"] = "shifted"

	config, _, snapshots = f.volume(t)
	require.Equal(t, want, config)
	require.Empty(t, snapshots)
	require.Equal(t, rollbackTestReversed(f.pool.created), f.pool.deleted)
}

// TestDiskRevertUpdateWithoutChange checks that reverting an update that kept the dependent flag changes nothing.
func TestDiskRevertUpdateWithoutChange(t *testing.T) {
	f := newRollbackTestFixture(t, rollbackTestConfig("true"), []string{"keep"}, []string{"s0"})

	d := f.newDisk("true")
	require.NoError(t, d.Update(deviceConfig.Devices{"data": rollbackTestDevice("true")}, false))
	d.RevertUpdate()

	config, _, snapshots := f.volume(t)
	require.Equal(t, rollbackTestConfig("true"), config)
	require.Equal(t, []string{"data/keep"}, snapshots)
	require.Empty(t, f.pool.created)
	require.Empty(t, f.pool.deleted)
}

// TestDiskRevertRemove checks that reverting a dependent detach restores only the flag and keeps the snapshots, once.
func TestDiskRevertRemove(t *testing.T) {
	f := newRollbackTestFixture(t, rollbackTestConfig("true"), []string{"keep"}, []string{"s0"})

	d := f.newDisk("true")
	require.NoError(t, d.Remove(true))
	config, _, snapshots := f.volume(t)
	require.Equal(t, rollbackTestConfig(""), config)
	require.Equal(t, []string{"data/keep"}, snapshots)

	shiftRollbackTestVolume(t, f)
	d.RevertRemove()
	config, _, _ = f.volume(t)
	require.Equal(t, "true", config["dependent"])

	// A consumed hook must not overwrite a later flag change.
	f.exec(t, "UPDATE storage_volumes_config SET value = 'false' WHERE key = 'dependent'")
	d.RevertRemove()

	want := rollbackTestConfig("false")
	want["volatile.idmap.last"] = "shifted"

	config, _, snapshots = f.volume(t)
	require.Equal(t, want, config)
	require.Equal(t, []string{"data/keep"}, snapshots)
	require.Empty(t, f.pool.created)
	require.Empty(t, f.pool.deleted)
}

// TestDiskRevertRemoveWithoutCleanup checks that reverting a removal that kept the volume's dependent state changes nothing.
func TestDiskRevertRemoveWithoutCleanup(t *testing.T) {
	f := newRollbackTestFixture(t, rollbackTestConfig("true"), []string{"keep"}, []string{"s0"})

	d := f.newDisk("true")
	require.NoError(t, d.Remove(false))
	d.RevertRemove()

	config, _, snapshots := f.volume(t)
	require.Equal(t, rollbackTestConfig("true"), config)
	require.Equal(t, []string{"data/keep"}, snapshots)
}
