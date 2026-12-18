package main

import (
	"context"
	"time"

	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/shared/api"
)

// TestAutoCreateInstanceSnapshotsItemFailures checks that a failing instance doesn't end the scheduled snapshot batch.
func (s *containerTestSuite) TestAutoCreateInstanceSnapshotsItemFailures() {
	st := s.d.State()

	// create adds a container, with the storage volume record that the mock storage doesn't create if volumeRecord is set.
	create := func(name string, config map[string]string, volumeRecord bool) instance.Instance {
		_, op, _, err := instance.CreateInternal(st, db.InstanceArgs{Type: instancetype.Container, Name: name, Config: config}, nil, true, true, false)
		s.Require().NoError(err)
		op.Done(nil)

		if volumeRecord {
			err = st.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
				poolID, err := tx.GetStoragePoolID(ctx, daemonTestSuiteDefaultStoragePool)
				if err != nil {
					return err
				}

				_, err = tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, name, "", db.StoragePoolVolumeTypeContainer, poolID, nil, db.StoragePoolVolumeContentTypeFS, time.Now())

				return err
			})
			s.Require().NoError(err)
		}

		inst, err := instance.LoadByProjectAndName(st, api.ProjectDefaultName, name)
		s.Require().NoError(err)

		return inst
	}

	// snapshotNames returns the names of the instance's snapshots.
	snapshotNames := func(inst instance.Instance) []string {
		snaps, err := inst.Snapshots()
		s.Require().NoError(err)

		names := []string{}
		for _, snap := range snaps {
			names = append(names, snap.Name())
		}

		return names
	}

	// c1 fails in storage (no volume record), c2 has no usable snapshot name, c4 renders a snapshot name with a space.
	c1 := create("c1", nil, false)
	c2 := create("c2", map[string]string{"snapshots.pattern": "snap%d-%d"}, true)
	c3 := create("c3", nil, true)
	c4 := create("c4", map[string]string{"snapshots.pattern": "daily 1"}, true)

	err := autoCreateInstanceSnapshots(context.Background(), st, []instance.Instance{c1, c2, c3, c4})
	s.EqualError(err, `Error creating snapshot "snap0" for instance "c1" (project "default"): Failed getting instance pool: Instance storage pool not found`+"\n"+
		`Error retrieving next snapshot name for instance "c2" (project "default"): Snapshot pattern may contain '%d' only once`+"\n"+
		`Error creating snapshot "daily 1" for instance "c4" (project "default"): Failed creating instance snapshot record "daily 1": Invalid instance snapshot name: Cannot contain space or / characters`)
	s.Equal([]string{}, snapshotNames(c1))
	s.Equal([]string{}, snapshotNames(c2))
	s.Equal([]string{"c3/snap0"}, snapshotNames(c3))
	s.Equal([]string{}, snapshotNames(c4))

	// A cancelled batch stops before the next instance.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	err = autoCreateInstanceSnapshots(ctx, st, []instance.Instance{c3})
	s.ErrorIs(err, context.Canceled)
	s.Equal([]string{"c3/snap0"}, snapshotNames(c3))
}
