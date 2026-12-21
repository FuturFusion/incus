package main

import (
	"context"
	"strings"
	"time"

	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/internal/server/instance/operationlock"
	storagePools "github.com/lxc/incus/v7/internal/server/storage"
	"github.com/lxc/incus/v7/shared/api"
)

// TestIssue601CopySource checks that a copy of a custom volume, of qcow2 or another format, keeps its snapshots from being deleted, renamed, restored or pruned.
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
	release, err := reserveCustomVolumeCopySource(api.ProjectDefaultName, issue525Pool, "v/snap0")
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

	// A volume of another format is reserved by its copy too.
	releaseOther, err := reserveCustomVolumeCopySource(api.ProjectDefaultName, issue525Pool, "other")
	req.NoError(err)
	s.T().Cleanup(releaseOther)
	otherRefusal := strings.Replace(refusal, `"v"`, `"other"`, 1)
	req.EqualError(client.UpdateStoragePoolVolume(issue525Pool, "custom", "other", api.StorageVolumePut{Restore: "snap0"}, ""), otherRefusal)
	req.EqualError(liveMoveWait(client.DeleteStoragePoolVolumeSnapshot(issue525Pool, "custom", "other", "snap0")), otherRefusal)
	releaseOther()
	req.NoError(liveMoveWait(client.DeleteStoragePoolVolumeSnapshot(issue525Pool, "custom", "other", "snap0")))

	// Once the copy ends, the volume can be changed again.
	release()
	release()
	req.Empty(customVolumeCopies)
	releaseChange, err := reserveCustomVolumeChange(customVolumeSnapshotKey{projectName: api.ProjectDefaultName, poolName: issue525Pool, volumeName: "v"})
	req.NoError(err)
	releaseChange()
}

// TestIssue601SnapshotRenameDuringCopy checks that an instance snapshot isn't renamed while a copy reads the instance's qcow2 layers.
func (s *issue190Suite) TestIssue601SnapshotRenameDuringCopy() {
	const pool = "rcpool"
	req := s.Require()
	poolID := s.dirPool(pool, nil)
	s.container(api.ProjectDefaultName, "c1", pool, poolID, nil, nil, true)
	s.snapshot("c1", "s0", pool, poolID, nil)
	client := s.issue587Client()

	release, err := operationlock.ReserveCopySource(api.ProjectDefaultName, "c1")
	req.NoError(err)
	s.T().Cleanup(release)

	req.EqualError(liveMoveWait(client.RenameInstanceSnapshot("c1", "s0", api.InstanceSnapshotPost{Name: "s1"})), "Instance snapshots can't be changed while the instance is being copied")
	release()
	req.NoError(liveMoveWait(client.RenameInstanceSnapshot("c1", "s0", api.InstanceSnapshotPost{Name: "s1"})))
}
