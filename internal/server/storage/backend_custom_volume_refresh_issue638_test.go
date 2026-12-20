//go:build linux && cgo && !agent

package storage

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/project"
	"github.com/lxc/incus/v7/internal/server/storage/drivers"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/logger"
)

// issue638RefreshDriver records which source snapshots a refresh copies.
type issue638RefreshDriver struct {
	*customVolumeRefreshDriver

	copied []string
}

// RefreshVolume records the source snapshots and stops the refresh.
func (d *issue638RefreshDriver) RefreshVolume(vol drivers.Volume, srcVol drivers.Volume, srcSnapshots []drivers.Volume, allowInconsistent bool, op *operations.Operation) error {
	for _, snapshot := range srcSnapshots {
		d.copied = append(d.copied, snapshot.Name())
	}

	return d.customVolumeRefreshDriver.RefreshVolume(vol, srcVol, srcSnapshots, allowInconsistent, op)
}

// ValidateVolume accepts the records of the snapshots the refresh copies (this pool has no driver config).
func (d *issue638RefreshDriver) ValidateVolume(vol drivers.Volume, removeUnknownKeys bool) error {
	return nil
}

// TestIssue638CustomRefreshSnapshotWithoutVolume checks that only a missing snapshot is selected for copying.
func TestIssue638CustomRefreshSnapshotWithoutVolume(t *testing.T) {
	for _, stored := range []bool{false, true} {
		name := "missing"
		if stored {
			name = "intact"
		}

		t.Run(name, func(t *testing.T) {
			t.Setenv("INCUS_DIR", t.TempDir())
			b, _ := customVolumeRefreshNewFixture(t, customVolumeRefreshCase{name: name})

			// Use a real directory driver to check snapshot presence on storage.
			b.state.OS.MockMode = false
			dirDriver, err := drivers.Load(b.state, "dir", "refreshpool", nil, logger.Log, nil, nil)
			require.NoError(t, err)

			d := &issue638RefreshDriver{customVolumeRefreshDriver: &customVolumeRefreshDriver{Driver: dirDriver}}
			b.driver = d

			// The source and the target both record s1 with the same date.
			created := time.Unix(1700000000, 0).UTC()
			err = b.state.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
				for _, snapshot := range []string{"src/s1", "dst/s1"} {
					_, err := tx.CreateStorageVolumeSnapshot(ctx, api.ProjectDefaultName, snapshot, "", db.StoragePoolVolumeTypeCustom, b.id, map[string]string{}, created, time.Time{})
					if err != nil {
						return err
					}
				}

				return nil
			})
			require.NoError(t, err)

			if stored {
				require.NoError(t, os.MkdirAll(drivers.GetVolumeMountPath(b.name, drivers.VolumeTypeCustom, project.StorageVolume(api.ProjectDefaultName, "dst/s1")), 0o711))
			}

			err = b.RefreshCustomVolume(api.ProjectDefaultName, "", "dst", "", nil, "refreshpool", "src", true, false, nil)
			require.EqualError(t, err, errCustomVolumeRefreshDriverReached.Error())
			require.Contains(t, d.calls, "refresh default_dst")

			// A snapshot without volume is copied again, an intact one is not.
			if stored {
				require.Empty(t, d.copied)
			} else {
				require.Equal(t, []string{"default_src/s1"}, d.copied)
			}
		})
	}
}
