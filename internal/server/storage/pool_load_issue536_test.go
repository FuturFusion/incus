//go:build linux && cgo && !agent

package storage

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/internal/server/db/cluster"
	"github.com/lxc/incus/v7/internal/server/state"
	"github.com/lxc/incus/v7/internal/server/storage/drivers"
	"github.com/lxc/incus/v7/shared/api"
)

func TestIssue536VolumeIDLookup(t *testing.T) {
	t.Setenv("INCUS_DIR", t.TempDir())

	s, cleanup := state.NewTestState(t)
	t.Cleanup(cleanup)

	previousRemoteDrivers := db.StorageRemoteDriverNames
	db.StorageRemoteDriverNames = func() []string { return nil }
	t.Cleanup(func() { db.StorageRemoteDriverNames = previousRemoteDrivers })

	tests := []struct {
		name         string
		projectName  string
		volumeName   string
		snapshotName string
		volumeType   drivers.VolumeType
		dbType       int
		contentType  int
		volumeID     int64
		snapshotID   int64
	}{
		{
			name:         "vm1",
			projectName:  api.ProjectDefaultName,
			volumeName:   "vm1",
			snapshotName: "nightly_backup",
			volumeType:   drivers.VolumeTypeVM,
			dbType:       db.StoragePoolVolumeTypeVM,
			contentType:  db.StoragePoolVolumeContentTypeBlock,
		},
		{
			name:         "prod_vm1",
			projectName:  "prod",
			volumeName:   "vm1",
			snapshotName: "nightly_backup",
			volumeType:   drivers.VolumeTypeVM,
			dbType:       db.StoragePoolVolumeTypeVM,
			contentType:  db.StoragePoolVolumeContentTypeBlock,
		},
		{
			name:         "c1",
			projectName:  api.ProjectDefaultName,
			volumeName:   "c1",
			snapshotName: "snap_x",
			volumeType:   drivers.VolumeTypeContainer,
			dbType:       db.StoragePoolVolumeTypeContainer,
			contentType:  db.StoragePoolVolumeContentTypeFS,
		},
		{
			name:         "default_data",
			projectName:  api.ProjectDefaultName,
			volumeName:   "data",
			snapshotName: "snap_x",
			volumeType:   drivers.VolumeTypeCustom,
			dbType:       db.StoragePoolVolumeTypeCustom,
			contentType:  db.StoragePoolVolumeContentTypeFS,
		},
	}

	var poolID int64
	err := s.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		var err error

		poolID, err = tx.CreateStoragePool(ctx, "issue536", "", "dir", nil)
		if err != nil {
			return err
		}

		_, err = cluster.CreateProject(ctx, tx.Tx(), cluster.Project{Name: "prod"})
		if err != nil {
			return err
		}

		created := time.Unix(1700000000, 0).UTC()
		for i := range tests {
			tt := &tests[i]
			tt.volumeID, err = tx.CreateStoragePoolVolume(ctx, tt.projectName, tt.volumeName, "", tt.dbType, poolID, nil, tt.contentType, created)
			if err != nil {
				return err
			}

			snapshotName := drivers.GetSnapshotVolumeName(tt.volumeName, tt.snapshotName)
			tt.snapshotID, err = tx.CreateStorageVolumeSnapshot(ctx, tt.projectName, snapshotName, "", tt.dbType, poolID, nil, created, time.Time{})
			if err != nil {
				return err
			}
		}

		return nil
	})
	require.NoError(t, err)

	lookup := volIDFuncMake(s, poolID)
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Run("volume", func(t *testing.T) {
				id, err := lookup(tt.volumeType, tt.name)
				require.NoError(t, err)
				require.Equal(t, tt.volumeID, id)
			})

			t.Run(tt.snapshotName, func(t *testing.T) {
				snapshotName := drivers.GetSnapshotVolumeName(tt.name, tt.snapshotName)
				id, err := lookup(tt.volumeType, snapshotName)
				require.NoError(t, err)
				require.Equal(t, tt.snapshotID, id)
			})
		})
	}

	t.Run("missing-snapshot", func(t *testing.T) {
		_, err := lookup(drivers.VolumeTypeVM, "vm1/missing_snapshot")
		require.Error(t, err)
		require.True(t, api.StatusErrorCheck(err, http.StatusNotFound))
	})
}
