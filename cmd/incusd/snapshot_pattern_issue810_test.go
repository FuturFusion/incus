package main

import (
	"context"
	"os"
	"path/filepath"
	"time"

	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/shared/api"
)

// TestIssue810ScheduledInstancePattern checks that a scheduled instance snapshot whose name from snapshots.pattern begins
// with a hyphen isn't made, and that the next instance of the batch still gets its snapshot (issue 810).
func (s *containerTestSuite) TestIssue810ScheduledInstancePattern() {
	st := s.d.State()

	scheduled := func(name string, pattern string) instance.Instance {
		config := issue616Schedule()
		config["snapshots.pattern"] = pattern

		return s.snapshotScheduleInstance(name, config, true)
	}

	snapshotNames := func(inst instance.Instance) []string {
		snaps, err := inst.Snapshots()
		s.Require().NoError(err)

		names := []string{}
		for _, snap := range snaps {
			names = append(names, snap.Name())
		}

		return names
	}

	bad := scheduled("c810a", "-snap%d")
	good := scheduled("c810b", "daily-%d_")

	err := autoCreateInstanceSnapshots(context.Background(), st, []instance.Instance{bad, good}, nil)
	s.EqualError(err, `Scheduled snapshot name "-snap0" from snapshots.pattern for instance "c810a" (project "default") can't begin with a hyphen`)
	s.Equal([]string{}, snapshotNames(bad))
	s.Equal([]string{"c810b/daily-0_"}, snapshotNames(good))
}

// TestIssue810ScheduledVolumePattern checks on a dir pool that a scheduled custom volume snapshot whose name from
// snapshots.pattern begins with a hyphen isn't made, while the other patterns, after it in the batch, still give
// their snapshots (issue 810).
func (s *storageVolumesSnapshotTestSuite) TestIssue810ScheduledVolumePattern() {
	ctx := context.Background()
	poolID, err := dbStoragePoolCreateAndUpdateCache(ctx, s.d.State(), "dirpool810", "", "dir", map[string]string{"source": s.T().TempDir()})
	s.Require().NoError(err)

	poolPath := filepath.Join(os.Getenv("INCUS_DIR"), "storage-pools", "dirpool810")
	for _, dir := range []string{"custom", "custom-snapshots"} {
		s.Require().NoError(os.MkdirAll(filepath.Join(poolPath, dir), 0o711))
	}

	// The refused volumes come first, so that the accepted ones show that the batch goes on.
	patterns := []struct {
		volume  string
		pattern string
	}{
		{"vneg", "-snap%d"},
		{"vnegidx", "-%d"},
		{"vsnap", "snap%d"},
		{"vdot", "snap_%d."},
		{"vfixed", "backup"},
		{"vdate", "{{ creation_date }}"},
	}

	err = s.d.State().DB.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
		err := tx.StoragePoolCreated("dirpool810")
		if err != nil {
			return err
		}

		for _, p := range patterns {
			_, err = tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, p.volume, "", db.StoragePoolVolumeTypeCustom, poolID, map[string]string{"snapshots.pattern": p.pattern}, db.StoragePoolVolumeContentTypeBlock, time.Now().Add(-2*time.Hour))
			if err != nil {
				return err
			}
		}

		return nil
	})
	s.Require().NoError(err)

	for _, p := range patterns {
		volumePath := filepath.Join(poolPath, "custom", "default_"+p.volume)
		s.Require().NoError(os.MkdirAll(volumePath, 0o711))
		s.Require().NoError(os.WriteFile(filepath.Join(volumePath, "root.img"), make([]byte, 8192), 0o600))
	}

	var volumes []db.StorageVolumeArgs
	err = s.d.State().DB.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
		items, err := tx.GetStoragePoolVolumesWithType(ctx, db.StoragePoolVolumeTypeCustom, true)
		if err != nil {
			return err
		}

		byName := map[string]db.StorageVolumeArgs{}
		for _, item := range items {
			byName[item.Name] = item
		}

		// A retried transaction starts the list again.
		volumes = nil
		for _, p := range patterns {
			volumes = append(volumes, byName[p.volume])
		}

		return nil
	})
	s.Require().NoError(err)

	err = s.withoutMockMode(func() error {
		return autoCreateCustomVolumeSnapshots(ctx, s.d.State(), volumes, nil)
	})

	s.EqualError(err, `Scheduled snapshot name "-snap0" from snapshots.pattern for volume "vneg" (project "default", pool "dirpool810") can't begin with a hyphen`+"\n"+
		`Scheduled snapshot name "-0" from snapshots.pattern for volume "vnegidx" (project "default", pool "dirpool810") can't begin with a hyphen`)
	s.False(s.snapshotRecordExists("dirpool810", "vneg/-snap0"))
	s.False(s.snapshotRecordExists("dirpool810", "vnegidx/-0"))
	s.True(s.snapshotRecordExists("dirpool810", "vsnap/snap0"))
	s.True(s.snapshotRecordExists("dirpool810", "vdot/snap_0."))
	s.True(s.snapshotRecordExists("dirpool810", "vfixed/backup"))

	// The plain date gives a name with spaces, which the dir driver accepts.
	err = s.d.State().DB.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
		snaps, err := tx.GetLocalStoragePoolVolumeSnapshotsWithType(ctx, api.ProjectDefaultName, "vdate", db.StoragePoolVolumeTypeCustom, poolID)
		if err != nil {
			return err
		}

		s.Require().Len(snaps, 1)
		_, snapName, _ := api.GetParentAndSnapshotName(snaps[0].Name)
		s.Regexp(`^\d{4}-\d{2}-\d{2} `, snapName)

		return nil
	})
	s.Require().NoError(err)
}
