package main

import (
	incus "github.com/lxc/incus/v7/client"
	"github.com/lxc/incus/v7/shared/api"
)

// TestIssue670CopyDuringChange checks that a custom volume that isn't qcow2 isn't copied while it's being changed, and that it can still be refreshed from its own snapshot.
func (s *issue525Suite) TestIssue670CopyDuringChange() {
	s.setupDirPool()
	s.realStorage(s.issue670CopyDuringChange)
}

// issue670CopyDuringChange is the body of TestIssue670CopyDuringChange, run with the real dir pool.
func (s *issue525Suite) issue670CopyDuringChange() {
	req := s.Require()
	old, current := s.issue587Setup()
	s.createBlockVolume("target")
	client := s.issue587Client()
	copyVolume := func(source string, target string, refresh bool) error {
		args := &incus.StoragePoolVolumeCopyArgs{Name: target, VolumeOnly: true, Refresh: refresh}
		op, err := client.CopyStoragePoolVolume(issue525Pool, client, issue525Pool, api.StorageVolume{Name: source, Type: "custom", ContentType: "block"}, args)
		if err != nil {
			return err
		}

		return op.Wait()
	}

	release, err := reserveCustomVolumeChange(customVolumeSnapshotKey{projectName: api.ProjectDefaultName, poolName: issue525Pool, volumeName: "v"})
	req.NoError(err)
	s.T().Cleanup(release)

	refusal := `Custom volume "v" on pool "dirpool" can't be copied while it's being restored or refreshed, or its snapshots are being deleted or renamed`
	req.EqualError(copyVolume("v", "new", false), refusal)
	req.EqualError(copyVolume("v/snap0", "target", true), refusal)
	req.False(s.volumeExists("new"))

	release()
	req.NoError(copyVolume("v", "new", false))
	req.NoError(copyVolume("v/snap0", "target", true))
	req.True(s.issue587VolumeHolds(current))

	// The refresh changes the volume it reads the snapshot of, and isn't refused by its own reservation.
	req.NoError(copyVolume("v/snap0", "v", true))
	req.True(s.issue587VolumeHolds(old))
	req.Empty(customVolumeCopies)
	req.Empty(customVolumeChanges)
}
