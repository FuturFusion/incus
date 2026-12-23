package main

import (
	incus "github.com/lxc/incus/v7/client"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/units"
)

// TestMoveNearLimit checks that a move within a project counts the volume once (issue 683). It is in the 644 suite for its real dir pools.
func (s *issue644Suite) TestMoveNearLimit() {
	s.run(func(client incus.InstanceServer) {
		// p1 uses 250MiB of 300MiB, so there is no room for a second "small".
		err := client.CreateProject(api.ProjectsPost{Name: "p1", ProjectPut: api.ProjectPut{Config: api.ConfigMap{"features.storage.volumes": "true", "limits.disk": "300MiB"}}})
		s.Req.NoError(err)

		p1 := client.UseProject("p1")
		s.create(p1, "pa", "small", "100MiB", true)
		s.create(p1, "pa", "other", "150MiB", false)

		vol, _, err := p1.GetStoragePoolVolume("pa", "custom", "small")
		s.Req.NoError(err)

		move, err := p1.MoveStoragePoolVolume("pb", p1, "pa", *vol, &incus.StoragePoolVolumeMoveArgs{StoragePoolVolumeCopyArgs: incus.StoragePoolVolumeCopyArgs{Name: "small"}})
		s.Req.NoError(err)
		s.Req.NoError(move.Wait())

		// The move records the size of the block device in bytes.
		recorded, file := s.sizes(p1, "pb", "p1", "small")
		size, err := units.ParseByteSizeString(recorded)
		s.Req.NoError(err)
		s.EqualValues(100*1024*1024, size)
		s.EqualValues(100, file)

		snapshots, err := p1.GetStoragePoolVolumeSnapshotNames("pb", "custom", "small")
		s.Req.NoError(err)
		s.Equal([]string{"s0"}, snapshots)

		names, err := p1.GetStoragePoolVolumeNames("pa")
		s.Req.NoError(err)
		s.Equal([]string{"custom/other"}, names)

		// A copy and a move from another project still count in full.
		cp, err := p1.CopyStoragePoolVolume("pa", p1, "pb", *vol, &incus.StoragePoolVolumeCopyArgs{Name: "copy"})
		if err == nil {
			err = cp.Wait()
		}

		s.ErrorContains(err, `Reached maximum aggregate value "300MiB"`)

		s.create(client, "pa", "foreign", "100MiB", false)
		vol, _, err = client.GetStoragePoolVolume("pa", "custom", "foreign")
		s.Req.NoError(err)

		move, err = client.MoveStoragePoolVolume("pb", client, "pa", *vol, &incus.StoragePoolVolumeMoveArgs{StoragePoolVolumeCopyArgs: incus.StoragePoolVolumeCopyArgs{Name: "foreign"}, Project: "p1"})
		if err == nil {
			err = move.Wait()
		}

		s.ErrorContains(err, `Reached maximum aggregate value "300MiB"`)
	})
}

// TestRefreshNearLimit checks that a refresh counts the volume it writes into once, and no other volume of that name (issue 701).
func (s *issue644Suite) TestRefreshNearLimit() {
	s.run(func(client incus.InstanceServer) {
		s.create(client, "pa", "same", "100MiB", false)
		s.create(client, "pa", "bigger", "200MiB", false)

		// p1 uses 200MiB of 250MiB, by two volumes of the same name.
		err := client.CreateProject(api.ProjectsPost{Name: "p1", ProjectPut: api.ProjectPut{Config: api.ConfigMap{"features.storage.volumes": "true", "limits.disk": "250MiB"}}})
		s.Req.NoError(err)

		p1 := client.UseProject("p1")
		for _, pool := range []string{"pa", "pb"} {
			s.create(p1, pool, "replica", "100MiB", true)
		}

		for _, pool := range []string{"pa", "pb"} {
			// 200MiB for the replica don't fit, and the refused refresh keeps its snapshot.
			err = s.refresh(p1, pool, client, "pa", "bigger", "replica", "")
			s.ErrorContains(err, `Reached maximum aggregate value "250MiB"`, pool)

			snapshots, err := p1.GetStoragePoolVolumeSnapshotNames(pool, "custom", "replica")
			s.Req.NoError(err)
			s.Equal([]string{"s0"}, snapshots, pool)

			// The same size fits, as nothing grows.
			err = s.refresh(p1, pool, client, "pa", "same", "replica", "")
			s.NoError(err, pool)

			recorded, file := s.sizes(p1, pool, "p1", "replica")
			s.Equal("100MiB", recorded, pool)
			s.EqualValues(100, file, pool)
		}
	})
}
