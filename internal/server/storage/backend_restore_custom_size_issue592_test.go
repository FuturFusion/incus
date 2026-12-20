//go:build linux && cgo && !agent

package storage

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/auth"
	"github.com/lxc/incus/v7/internal/server/db"
	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/internal/server/events"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/response"
	"github.com/lxc/incus/v7/internal/server/state"
	"github.com/lxc/incus/v7/internal/server/storage/drivers"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/logger"
)

// issue592Driver is the dir driver with failures of a restore and of a resize.
type issue592Driver struct {
	drivers.Driver

	later      []string // Snapshots to delete before a restore works.
	restoreErr error
	quotaErr   error
	quotas     []string // Sizes asked for.
	unsafe     bool     // Whether an unsafe resize was asked for.
}

// RestoreVolume restores the volume unless it has to fail.
func (d *issue592Driver) RestoreVolume(vol drivers.Volume, snapshotName string, op *operations.Operation) error {
	if len(d.later) > 0 {
		err := drivers.ErrDeleteSnapshots{Snapshots: d.later}
		d.later = nil
		return err
	}

	if d.restoreErr != nil {
		return d.restoreErr
	}

	return d.Driver.RestoreVolume(vol, snapshotName, op)
}

// SetVolumeQuota resizes the volume unless it has to fail.
func (d *issue592Driver) SetVolumeQuota(vol drivers.Volume, size string, allowUnsafeResize bool, op *operations.Operation) error {
	d.quotas = append(d.quotas, size)
	d.unsafe = d.unsafe || allowUnsafeResize
	if d.quotaErr != nil {
		return d.quotaErr
	}

	return d.Driver.SetVolumeQuota(vol, size, allowUnsafeResize, op)
}

// issue592Events counts the events of restored volumes.
func issue592Events(s *state.State) *int {
	restored := 0
	s.Events = events.NewServer(false, false, func(event api.Event) {
		if bytes.Contains(event.Metadata, []byte(`"`+api.EventLifecycleStorageVolumeRestored+`"`)) {
			restored++
		}
	})

	return &restored
}

// issue592Size is the size of the volume when its snapshot is taken.
const issue592Size = 4 * 1024 * 1024

// issue592Fixture returns a pool with a mock driver, a real dir pool and the count of the restored volumes.
func issue592Fixture(t *testing.T) (*backend, *backend, *int) {
	t.Helper()

	t.Setenv("INCUS_DIR", t.TempDir())
	s, cleanup := state.NewTestState(t)
	t.Cleanup(cleanup)
	restored := issue592Events(s)

	var err error
	s.Authorizer, err = auth.LoadAuthorizer(context.Background(), auth.DriverAllow, logger.Log, nil)
	require.NoError(t, err)

	previousRemoteDrivers := db.StorageRemoteDriverNames
	db.StorageRemoteDriverNames = func() []string { return nil }
	t.Cleanup(func() { db.StorageRemoteDriverNames = previousRemoteDrivers })

	err = s.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		for _, name := range []string{"rootpool", "pool"} {
			_, err := tx.CreateStoragePool(ctx, name, "", "dir", nil)
			if err != nil {
				return err
			}

			err = tx.StoragePoolCreated(name)
			if err != nil {
				return err
			}
		}

		return nil
	})
	require.NoError(t, err)

	for _, dir := range []string{"custom", "custom-snapshots"} {
		require.NoError(t, os.MkdirAll(filepath.Join(drivers.GetPoolMountPath("pool"), dir), 0o700))
	}

	load := func(name string) *backend {
		var poolID int64
		var info *api.StoragePool
		var members map[int64]db.StoragePoolNode
		err := s.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
			var err error
			poolID, info, members, err = tx.GetStoragePoolInAnyState(ctx, name)

			return err
		})
		require.NoError(t, err)

		pool, err := LoadByRecord(s, poolID, *info, members)
		require.NoError(t, err)
		b, ok := pool.(*backend)
		require.True(t, ok)

		return b
	}

	rootPool := load("rootpool")
	s.OS.MockMode = false

	return rootPool, load("pool"), restored
}

// issue592Volume creates the block volume "vol" with the snapshots "s0" and "s1", gives it the configuration and returns its file, the snapshots' data and its current data.
func issue592Volume(t *testing.T, b *backend, snapConfig map[string]string, config map[string]string) (file string, old []byte, current []byte) {
	t.Helper()

	const project = api.ProjectDefaultName
	old = bytes.Repeat([]byte{0x11}, issue592Size)
	current = bytes.Repeat([]byte{0x22}, issue592Size)
	file = filepath.Join(drivers.GetVolumeMountPath("pool", drivers.VolumeTypeCustom, "default_vol"), "root.img")
	require.NoError(t, b.CreateCustomVolume(project, "vol", "", snapConfig, drivers.ContentTypeBlock, nil))
	require.NoError(t, os.WriteFile(file, old, 0o600))
	require.NoError(t, b.CreateCustomVolumeSnapshot(project, "vol", "s0", time.Time{}, false, nil))
	require.NoError(t, b.CreateCustomVolumeSnapshot(project, "vol", "s1", time.Time{}, false, nil))
	require.NoError(t, os.WriteFile(file, current, 0o600))

	err := b.state.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		return tx.UpdateStoragePoolVolume(ctx, project, "vol", db.StoragePoolVolumeTypeCustom, b.ID(), "", config)
	})
	require.NoError(t, err)

	return file, old, current
}

// TestIssue592RestoreCustomVolume checks the size, the data and the event after a restore of a custom block volume.
func TestIssue592RestoreCustomVolume(t *testing.T) {
	rows := []struct {
		name       string
		size       string // Configured size at the restore.
		keepSize   bool   // The caller doesn't want the configured size applied.
		later      bool
		quotaErr   error
		restoreErr error
		wantSize   int
		wantQuotas []string
	}{
		{name: "grown", size: "8MiB", wantSize: 2 * issue592Size, wantQuotas: []string{"8MiB"}},
		{name: "after-retry", size: "8MiB", later: true, wantSize: 2 * issue592Size, wantQuotas: []string{"8MiB"}},
		{name: "not-applied", size: "8MiB", keepSize: true, wantSize: issue592Size},
		{name: "unset", wantSize: issue592Size},
		{name: "smaller", size: "2MiB", wantSize: issue592Size, wantQuotas: []string{"2MiB"}},
		{name: "resize-failed", size: "8MiB", quotaErr: errors.New("Resize failed"), wantSize: issue592Size, wantQuotas: []string{"8MiB"}},
		{name: "restore-failed", size: "8MiB", restoreErr: errors.New("Restore failed")},
	}

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			_, b, restored := issue592Fixture(t)
			d := &issue592Driver{Driver: b.driver, quotaErr: row.quotaErr, restoreErr: row.restoreErr}
			b.driver = d

			config := map[string]string{}
			if row.size != "" {
				config["size"] = row.size
			}

			const project = api.ProjectDefaultName
			file, old, current := issue592Volume(t, b, map[string]string{"size": strconv.Itoa(issue592Size)}, config)
			if row.later {
				d.later = []string{"s1"}
			}

			d.quotas = nil
			err := b.RestoreCustomVolume(project, "vol", "s0", !row.keepSize, nil)
			data, readErr := os.ReadFile(file)
			require.NoError(t, readErr)
			if row.restoreErr != nil {
				require.ErrorIs(t, err, row.restoreErr)
				require.Zero(t, *restored)
				require.True(t, bytes.Equal(current, data))
				require.Empty(t, d.quotas)
				return
			}

			require.NoError(t, err)
			require.Equal(t, 1, *restored)
			require.Equal(t, row.wantSize, len(data))
			require.True(t, bytes.Equal(old, data[:issue592Size]))

			_, err = VolumeDBGet(b, project, "vol/s1", drivers.VolumeTypeCustom)
			require.Equal(t, row.later, response.IsNotFoundError(err))

			vol, err := VolumeDBGet(b, project, "vol", drivers.VolumeTypeCustom)
			require.NoError(t, err)
			require.Equal(t, row.size, vol.Config["size"])
			require.Equal(t, row.wantQuotas, d.quotas)
			require.False(t, d.unsafe)
		})
	}
}

// TestIssue592RestoreQcow2CustomVolume checks that the image of a restored custom volume gets the configured size, and only if its volume has room for it.
func TestIssue592RestoreQcow2CustomVolume(t *testing.T) {
	for _, row := range []struct {
		name     string
		quotaErr error
		want     int
	}{
		{name: "grown", want: issue580Large},
		{name: "volume-failed", quotaErr: errors.New("Resize failed"), want: issue580Small},
	} {
		t.Run(row.name, func(t *testing.T) {
			b, d := newIssue580Fixture(t)
			restored := issue592Events(b.state)
			d.sizes["default_vol"] = issue580Large
			d.quotaErr = row.quotaErr
			d.setImage(t, "default_vol@s0", issue580Small, "")
			d.setImage(t, "default_vol", issue580Large, "default_vol@s0")

			require.NoError(t, b.RestoreCustomVolume(api.ProjectDefaultName, "vol", "s0", true, nil))
			require.Equal(t, 1, *restored)
			require.Equal(t, row.want, d.imageSize(t, "default_vol"))
			require.Equal(t, int64(issue580Large), d.sizes["default_vol"])
		})
	}
}

// TestIssue592RestoreInstanceDependentVolume checks that an instance restore gives a dependent volume its configured size.
func TestIssue592RestoreInstanceDependentVolume(t *testing.T) {
	rootPool, b, restored := issue592Fixture(t)
	file, old, _ := issue592Volume(t, b, map[string]string{"size": strconv.Itoa(issue592Size), "dependent": "true"}, map[string]string{"size": "8MiB", "dependent": "true"})

	err := b.state.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		created := time.Unix(1700000000, 0).UTC()
		_, err := tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, "v1", "", db.StoragePoolVolumeTypeVM, rootPool.ID(), nil, db.StoragePoolVolumeContentTypeBlock, created)
		if err != nil {
			return err
		}

		_, err = tx.CreateStorageVolumeSnapshot(ctx, api.ProjectDefaultName, "v1/s0", "", db.StoragePoolVolumeTypeVM, rootPool.ID(), nil, created.Add(time.Hour), time.Time{})

		return err
	})
	require.NoError(t, err)
	require.NoError(t, os.MkdirAll(drivers.GetVolumeMountPath("rootpool", drivers.VolumeTypeVM, "v1"), 0o700))

	devices := deviceConfig.Devices{
		"root": {"type": "disk", "path": "/", "pool": "rootpool"},
		"data": {"type": "disk", "pool": "pool", "source": "vol", "dependent": "true"},
	}

	snapshot := &dependentRestoreTestInstance{name: "v1/s0", snapshot: true, devices: devices}
	current := &dependentRestoreTestInstance{name: "v1", snapshots: []instance.Instance{snapshot}, devices: devices}

	require.NoError(t, rootPool.RestoreInstanceSnapshot(current, snapshot, nil))
	require.Equal(t, 1, *restored)
	data, err := os.ReadFile(file)
	require.NoError(t, err)
	require.Equal(t, 2*issue592Size, len(data))
	require.True(t, bytes.Equal(old, data[:issue592Size]))
}
