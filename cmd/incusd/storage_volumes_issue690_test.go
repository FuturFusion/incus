package main

import (
	"context"
	"maps"
	"net/http"
	"time"

	incus "github.com/lxc/incus/v7/client"
	"github.com/lxc/incus/v7/internal/server/db"
	dbCluster "github.com/lxc/incus/v7/internal/server/db/cluster"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/state"
	"github.com/lxc/incus/v7/shared/api"
)

// TestInUseConflict checks that changing or unsetting security.shifted of a custom volume that a running instance uses, or restoring one of its
// snapshots, is refused as a conflict and changes nothing (issue 690). It is in the 644 suite for its real dir pools.
func (s *issue644Suite) TestInUseConflict() {
	s.run(func(client incus.InstanceServer) {
		err := client.CreateStoragePoolVolume("pa", api.StorageVolumesPost{Name: "data", Type: "custom", ContentType: "filesystem", StorageVolumePut: api.StorageVolumePut{Config: api.ConfigMap{"security.shifted": "true"}}})
		s.Req.NoError(err)

		// A block volume with a snapshot for the restore, as the snapshot of a filesystem volume needs rsync.
		s.create(client, "pa", "blk", "10MiB", true)

		// A running instance uses the volumes.
		err = s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
			localName, err := tx.GetLocalNodeName(ctx)
			if err != nil {
				return err
			}

			instID, err := dbCluster.CreateInstance(ctx, tx.Tx(), dbCluster.Instance{Project: api.ProjectDefaultName, Name: "c1", Node: localName, Type: instancetype.Container, Architecture: 1, CreationDate: time.Now()})
			if err != nil {
				return err
			}

			devices, err := dbCluster.APIToDevices(map[string]map[string]string{"data": {"type": "disk", "pool": "pa", "source": "data", "path": "/mnt"}, "blk": {"type": "disk", "pool": "pa", "source": "blk"}})
			if err != nil {
				return err
			}

			return dbCluster.CreateInstanceDevices(ctx, tx.Tx(), instID, devices)
		})
		s.Req.NoError(err)

		previousLoad := instance.Load
		instance.Load = func(_ *state.State, _ db.InstanceArgs, _ api.Project) (instance.Instance, error) {
			return &customVolumeRefreshAPIInstance{running: true}, nil
		}

		defer func() { instance.Load = previousLoad }()

		vol, etag, err := client.GetStoragePoolVolume("pa", "custom", "data")
		s.Req.NoError(err)

		notShifted := api.StorageVolumePut{Description: vol.Description, Config: maps.Clone(vol.Config)}
		notShifted.Config["security.shifted"] = "false"
		unshifted := api.StorageVolumePut{Description: vol.Description, Config: maps.Clone(vol.Config)}
		delete(unshifted.Config, "security.shifted")
		_, blkEtag, err := client.GetStoragePoolVolume("pa", "custom", "blk")
		s.Req.NoError(err)

		for _, tt := range []struct {
			name   string
			volume string
			etag   string
			put    api.StorageVolumePut
			want   string
		}{
			{name: "shifted", volume: "data", etag: etag, put: notShifted, want: "Cannot modify shifting with running instances using the volume"},
			{name: "unset shifted", volume: "data", etag: etag, put: unshifted, want: "Cannot modify shifting with running instances using the volume"},
			{name: "restore", volume: "blk", etag: blkEtag, put: api.StorageVolumePut{Restore: "s0"}, want: "Cannot restore custom volume used by running instances"},
		} {
			err = client.UpdateStoragePoolVolume("pa", "custom", tt.volume, tt.put, tt.etag)
			s.True(api.StatusErrorCheck(err, http.StatusConflict), "%s: %v", tt.name, err)
			s.ErrorContains(err, tt.want, tt.name)
		}

		after, _, err := client.GetStoragePoolVolume("pa", "custom", "data")
		s.Req.NoError(err)
		s.Equal(vol.Config, after.Config)
	})
}
