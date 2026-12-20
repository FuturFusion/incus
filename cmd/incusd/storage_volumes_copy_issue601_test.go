package main

import (
	"context"
	"time"

	"github.com/lxc/incus/v7/internal/server/db"
	storagePools "github.com/lxc/incus/v7/internal/server/storage"
	"github.com/lxc/incus/v7/shared/api"
)

// TestIssue601CopySource checks that a copy of a qcow2 custom volume keeps its snapshots from being deleted, renamed, restored or pruned, and that other volumes aren't reserved.
func (s *issue525Suite) TestIssue601CopySource() {
	s.setupDirPool()
	s.realStorage(s.issue601CopySource)
}

// issue601CopySource is the body of TestIssue601CopySource, run with the real dir pool.
func (s *issue525Suite) issue601CopySource() {
	req := s.Require()
	s.issue587Setup()
	s.createBlockVolume("other")
	pool, err := storagePools.LoadByName(s.d.State(), issue525Pool)
	req.NoError(err)
	req.NoError(pool.CreateCustomVolumeSnapshot(api.ProjectDefaultName, "other", "snap0", time.Time{}, false, nil))

	// Volume "v" is recorded as a qcow2 volume once its snapshots exist, so that only the reservation is tested.
	err = s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		vol, err := tx.GetStoragePoolVolume(ctx, pool.ID(), api.ProjectDefaultName, db.StoragePoolVolumeTypeCustom, "v", true)
		if err != nil {
			return err
		}

		_, err = tx.Tx().ExecContext(ctx, "INSERT INTO storage_volumes_config (storage_volume_id, key, value) VALUES (?, 'block.type', 'qcow2')", vol.ID)
		return err
	})
	req.NoError(err)

	client := s.issue587Client()
	refusal := `Custom volume "v" on pool "dirpool" is being copied, it can't be restored or refreshed and its snapshots can't be deleted or renamed`

	// A copy of a snapshot reserves its volume.
	release, err := reserveCustomVolumeCopySource(s.d.State(), api.ProjectDefaultName, issue525Pool, "v/snap0")
	req.NoError(err)
	s.T().Cleanup(release)

	req.EqualError(liveMoveWait(client.DeleteStoragePoolVolumeSnapshot(issue525Pool, "custom", "v", "snap0")), refusal)
	req.EqualError(liveMoveWait(client.RenameStoragePoolVolumeSnapshot(issue525Pool, "custom", "v", "snap0", api.StorageVolumeSnapshotPost{Name: "renamed"})), refusal)
	req.EqualError(client.UpdateStoragePoolVolume(issue525Pool, "custom", "v", api.StorageVolumePut{Restore: "snap0"}, ""), refusal)

	// The expiry skips the volume and leaves its expired snapshot for a later run.
	s.issue587Prune()
	names, err := client.GetStoragePoolVolumeSnapshotNames(issue525Pool, "custom", "v")
	req.NoError(err)
	req.Len(names, 2)

	// A volume of another format isn't reserved by its copy.
	releaseOther, err := reserveCustomVolumeCopySource(s.d.State(), api.ProjectDefaultName, issue525Pool, "other")
	req.NoError(err)
	req.NoError(liveMoveWait(client.DeleteStoragePoolVolumeSnapshot(issue525Pool, "custom", "other", "snap0")))
	releaseOther()

	// Once the copy ends, the volume can be changed again.
	release()
	release()
	req.Empty(customVolumeCopies)
	releaseChange, err := reserveCustomVolumeChange(customVolumeSnapshotKey{projectName: api.ProjectDefaultName, poolName: issue525Pool, volumeName: "v"})
	req.NoError(err)
	releaseChange()
}
