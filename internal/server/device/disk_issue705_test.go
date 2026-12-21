//go:build linux

package device

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/db"
	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/state"
	storagePools "github.com/lxc/incus/v7/internal/server/storage"
	storageDrivers "github.com/lxc/incus/v7/internal/server/storage/drivers"
	"github.com/lxc/incus/v7/shared/api"
)

// issue705Driver is the driver of a local pool.
type issue705Driver struct {
	storageDrivers.Driver
}

// Info returns nothing special.
func (d *issue705Driver) Info() storageDrivers.Info {
	return storageDrivers.Info{Name: "lvmcluster"}
}

// Config returns no source.
func (d *issue705Driver) Config() map[string]string {
	return nil
}

// issue705Pool has the qcow2 volume "data" with one snapshot.
type issue705Pool struct {
	backfillTestPool
	path string
}

// Name returns the name of the pool.
func (p *issue705Pool) Name() string {
	return "pool1"
}

// Driver returns the pool's driver.
func (p *issue705Pool) Driver() storageDrivers.Driver {
	return &issue705Driver{}
}

// MountCustomVolume returns the devices and the names of the volume and its layer.
func (p *issue705Pool) MountCustomVolume(projectName string, volName string, op *operations.Operation) (*storagePools.MountInfo, error) {
	return &storagePools.MountInfo{BackingPath: []string{"/dev/dm-2"}, VolumePaths: []string{"/dev/vg/data", "/dev/vg/data-snap0"}}, nil
}

// UnmountCustomVolume does nothing.
func (p *issue705Pool) UnmountCustomVolume(projectName string, volName string, op *operations.Operation) (bool, error) {
	return true, nil
}

// GetCustomVolumeDisk returns the path of the volume's device.
func (p *issue705Pool) GetCustomVolumeDisk(projectName string, volName string) (string, error) {
	return p.path, nil
}

// TestIssue705AttachedVolumeNames checks that an attached volume comes with the names its devices are checked against when the VM opens them.
func TestIssue705AttachedVolumeNames(t *testing.T) {
	c, cleanup := db.NewTestCluster(t)
	t.Cleanup(cleanup)

	previousRemoteDrivers := db.StorageRemoteDriverNames
	db.StorageRemoteDriverNames = func() []string { return nil }
	t.Cleanup(func() { db.StorageRemoteDriverNames = previousRemoteDrivers })

	pool := &issue705Pool{path: filepath.Join(t.TempDir(), "device")}
	err := os.WriteFile(pool.path, nil, 0o600)
	require.NoError(t, err)

	err = c.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		var err error
		pool.id, err = tx.CreateStoragePool(ctx, "pool1", "", "dir", nil)
		if err != nil {
			return err
		}

		_, err = tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, "data", "", db.StoragePoolVolumeTypeCustom, pool.id, nil, db.StoragePoolVolumeContentTypeBlock, time.Now())

		return err
	})
	require.NoError(t, err)

	d := &disk{
		deviceCommon: deviceCommon{
			inst:   &rollbackTestInstance{},
			name:   "data",
			config: deviceConfig.Device{"type": "disk", "pool": "pool1", "source": "data"},
			state:  &state.State{DB: &db.DB{Cluster: c}},
		},
		pool: pool,
	}

	runConf, err := d.startVM()
	require.NoError(t, err)
	t.Cleanup(runConf.Revert)
	require.Len(t, runConf.Mounts, 1)
	require.Equal(t, []string{"/dev/dm-2"}, runConf.Mounts[0].BackingPath)
	require.Equal(t, []string{"/dev/vg/data", "/dev/vg/data-snap0"}, runConf.Mounts[0].VolumePaths)
}
