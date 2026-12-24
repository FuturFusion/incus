package main

import (
	"context"
	"maps"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/operations"
	storagePools "github.com/lxc/incus/v7/internal/server/storage"
)

// A disk-only container restore takes the snapshot's on-disk idmap with its rootfs and keeps the rest of the current config.
func (s *containerTestSuite) TestRestoreDiskOnlyKeepsSnapshotIdmap() {
	st := s.d.State()
	shiftedIdmap := `[{"Isuid":true,"Isgid":true,"Hostid":1000000,"Nsid":0,"Maprange":65536}]`

	for _, test := range []struct {
		name          string
		snapshotIdmap string
		currentIdmap  string
	}{
		{name: "shifted-snapshot", snapshotIdmap: shiftedIdmap, currentIdmap: "[]"},
		{name: "unshifted-snapshot", snapshotIdmap: "[]", currentIdmap: shiftedIdmap},
		{name: "snapshot-without-key", currentIdmap: shiftedIdmap},
	} {
		s.T().Run(test.name, func(t *testing.T) {
			req := require.New(t)
			name := test.name
			c, op, _, err := instance.CreateInternal(st, db.InstanceArgs{Type: instancetype.Container, Name: name, Config: map[string]string{"user.current": "current"}}, nil, true, true, false)
			req.NoError(err)
			op.Done(nil)

			defer func() {
				err := c.Delete(true, true)
				req.NoError(err)
			}()

			poolName, err := c.StoragePool()
			req.NoError(err)

			pool, err := storagePools.LoadByName(st, poolName)
			req.NoError(err)

			err = st.DB.Cluster.Transaction(context.TODO(), func(ctx context.Context, tx *db.ClusterTx) error {
				_, err = tx.CreateStoragePoolVolume(ctx, c.Project().Name, c.Name(), "", db.StoragePoolVolumeTypeContainer, pool.ID(), nil, db.StoragePoolVolumeContentTypeFS, time.Now())
				return err
			})
			req.NoError(err)

			err = c.VolatileSet(map[string]string{
				"volatile.last_state.idmap": test.currentIdmap,
				"volatile.idmap.base":       "1000000",
				"volatile.idmap.current":    shiftedIdmap,
				"volatile.idmap.next":       shiftedIdmap,
				"volatile.uuid.generation":  "11111111-1111-4111-8111-111111111111",
			})
			req.NoError(err)

			snapshotConfig := map[string]string{
				"user.snapshot":            "snapshot",
				"volatile.idmap.base":      "0",
				"volatile.idmap.current":   "[]",
				"volatile.idmap.next":      "[]",
				"volatile.uuid.generation": "22222222-2222-4222-8222-222222222222",
			}

			if test.snapshotIdmap != "" {
				snapshotConfig["volatile.last_state.idmap"] = test.snapshotIdmap
			}

			snap, op, _, err := instance.CreateInternal(st, db.InstanceArgs{Type: instancetype.Container, Name: name + "/snap0", Snapshot: true, Config: snapshotConfig}, nil, true, true, false)
			req.NoError(err)
			op.Done(nil)

			snapshotIdmap, snapshotHasIdmap := snap.LocalConfig()["volatile.last_state.idmap"]
			req.Equal(test.snapshotIdmap, snapshotIdmap)
			req.Equal(test.snapshotIdmap != "", snapshotHasIdmap)

			currentConfig := maps.Clone(c.LocalConfig())
			snapshotGeneration := snap.LocalConfig()["volatile.uuid.generation"]

			err = instanceSnapRestore(st, "default", name, "snap0", false, true, &operations.Operation{})
			req.NoError(err)

			after, err := instance.LoadByProjectAndName(st, "default", name)
			req.NoError(err)

			afterConfig := after.LocalConfig()
			lastIdmap, hasIdmap := afterConfig["volatile.last_state.idmap"]
			req.Equal(test.snapshotIdmap, lastIdmap)
			req.Equal(test.snapshotIdmap != "", hasIdmap)
			req.Equal(currentConfig["user.current"], afterConfig["user.current"])

			_, hasSnapshotUserKey := afterConfig["user.snapshot"]
			req.False(hasSnapshotUserKey)

			generation := afterConfig["volatile.uuid.generation"]
			req.NotEmpty(generation)
			req.NotEqual(currentConfig["volatile.uuid.generation"], generation)
			req.NotEqual(snapshotGeneration, generation)

			for _, key := range []string{"volatile.idmap.base", "volatile.idmap.current", "volatile.idmap.next"} {
				want, wantPresent := currentConfig[key]
				got, gotPresent := afterConfig[key]
				req.Equal(wantPresent, gotPresent, key)
				req.Equal(want, got, key)
			}
		})
	}
}
