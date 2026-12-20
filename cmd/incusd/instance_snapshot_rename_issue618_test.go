package main

import (
	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/internal/server/instance/operationlock"
	"github.com/lxc/incus/v7/shared/api"
)

// TestIssue618SnapshotRenameDuringBackup checks that an instance snapshot isn't renamed while the instance is backed up, as the backup would then miss it.
func (s *issue190Suite) TestIssue618SnapshotRenameDuringBackup() {
	const pool = "rpool"
	req := s.Require()
	poolID := s.dirPool(pool, nil)
	s.container(api.ProjectDefaultName, "c1", pool, poolID, nil, nil, true)
	s.snapshot("c1", "s0", pool, poolID, deviceConfig.Devices{})
	client := s.issue587Client()

	release, err := operationlock.ReserveBackupCreation(api.ProjectDefaultName, "c1")
	req.NoError(err)
	s.T().Cleanup(release)

	req.EqualError(liveMoveWait(client.RenameInstanceSnapshot("c1", "s0", api.InstanceSnapshotPost{Name: "s1"})), "Instance snapshots can't be changed while the instance is busy creating backups")
	names, err := client.GetInstanceSnapshotNames("c1")
	req.NoError(err)
	req.Equal([]string{"s0"}, names)

	// Once the backup ends, the rename goes ahead.
	release()
	req.NoError(liveMoveWait(client.RenameInstanceSnapshot("c1", "s0", api.InstanceSnapshotPost{Name: "s1"})))
	names, err = client.GetInstanceSnapshotNames("c1")
	req.NoError(err)
	req.Equal([]string{"s1"}, names)
}
