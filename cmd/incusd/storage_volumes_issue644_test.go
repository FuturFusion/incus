package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/suite"

	incus "github.com/lxc/incus/v7/client"
	"github.com/lxc/incus/v7/internal/rsync"
	"github.com/lxc/incus/v7/internal/server/db"
	internalUtil "github.com/lxc/incus/v7/internal/util"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/archive"
)

// issue644Suite checks the size of custom volumes after a restore and a refresh, through the API and with real dir pools.
type issue644Suite struct {
	daemonTestSuite
}

// TestIssue644VolumeSizes runs the issue 644 tests (issues 645 and 647).
func TestIssue644VolumeSizes(t *testing.T) {
	suite.Run(t, &issue644Suite{})
}

// run calls f with a client and two dir pools, "pa" and "pb", using the real storage drivers.
func (s *issue644Suite) run(f func(client incus.InstanceServer)) {
	ctx := context.Background()
	st := s.d.State()

	for _, pool := range []string{"pa", "pb"} {
		_, err := dbStoragePoolCreateAndUpdateCache(ctx, st, pool, "", "dir", map[string]string{"source": s.T().TempDir()})
		s.Req.NoError(err)

		err = st.DB.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
			return tx.StoragePoolCreated(pool)
		})
		s.Req.NoError(err)

		for _, dir := range []string{"custom", "custom-snapshots"} {
			err := os.MkdirAll(internalUtil.VarPath("storage-pools", pool, dir), 0o711)
			s.Req.NoError(err)
		}
	}

	client, err := incus.ConnectIncusUnix(st.OS.GetUnixSocket(), nil)
	s.Req.NoError(err)

	mockMode, archiveWrapper, rsyncWrapper := s.d.os.MockMode, archive.RunWrapper, rsync.RunWrapper
	s.d.os.MockMode, archive.RunWrapper, rsync.RunWrapper = false, nil, nil

	defer func() {
		s.d.os.MockMode, archive.RunWrapper, rsync.RunWrapper = mockMode, archiveWrapper, rsyncWrapper
	}()

	f(client)
}

// create creates a block volume of the given size, with a snapshot "s0" if asked.
func (s *issue644Suite) create(client incus.InstanceServer, pool string, name string, size string, snapshot bool) {
	err := client.CreateStoragePoolVolume(pool, api.StorageVolumesPost{Name: name, Type: "custom", ContentType: "block", StorageVolumePut: api.StorageVolumePut{Config: api.ConfigMap{"size": size}}})
	s.Req.NoError(err)

	if snapshot {
		op, err := client.CreateStoragePoolVolumeSnapshot(pool, "custom", name, api.StorageVolumeSnapshotsPost{Name: "s0"})
		s.Req.NoError(err)
		s.Req.NoError(op.Wait())
	}
}

// sizes returns the recorded size of a block volume and the size of its file in MiB.
func (s *issue644Suite) sizes(client incus.InstanceServer, pool string, project string, name string) (string, int64) {
	vol, _, err := client.GetStoragePoolVolume(pool, "custom", name)
	s.Req.NoError(err)

	info, err := os.Stat(filepath.Join(internalUtil.VarPath("storage-pools", pool, "custom", project+"_"+name), "root.img"))
	s.Req.NoError(err)

	return vol.Config["size"], info.Size() >> 20
}

// refresh refreshes the volume "name" of the client's project from a source volume, as the CLI does, with the size given.
func (s *issue644Suite) refresh(client incus.InstanceServer, pool string, source incus.InstanceServer, sourcePool string, sourceName string, name string, size string) error {
	vol, _, err := source.GetStoragePoolVolume(sourcePool, "custom", sourceName)
	s.Req.NoError(err)

	if size != "" {
		vol.Config["size"] = size
	}

	op, err := client.CopyStoragePoolVolume(pool, source, sourcePool, *vol, &incus.StoragePoolVolumeCopyArgs{Name: name, Refresh: true})
	if err != nil {
		return err
	}

	return op.Wait()
}

// TestRestore checks that a restore whose size change is refused leaves the volume at its recorded size.
func (s *issue644Suite) TestRestore() {
	s.run(func(client incus.InstanceServer) {
		for _, row := range []struct {
			name    string
			size    string
			refused string
			want    string
		}{
			// A refused update keeps the recorded size.
			{name: "refused", size: "100MiB", refused: "cannot be shrunk", want: "300MiB"},
			// A restore with another size still works (issue 587).
			{name: "resized", size: "250MiB", want: "250MiB"},
		} {
			// The snapshot is from before a grow.
			s.create(client, "pa", row.name, "200MiB", true)
			vol, etag, err := client.GetStoragePoolVolume("pa", "custom", row.name)
			s.Req.NoError(err)

			vol.Config["size"] = "300MiB"
			err = client.UpdateStoragePoolVolume("pa", "custom", row.name, vol.Writable(), etag)
			s.Req.NoError(err)

			err = client.UpdateStoragePoolVolume("pa", "custom", row.name, api.StorageVolumePut{Restore: "s0", Config: api.ConfigMap{"size": row.size}}, "")
			if row.refused == "" {
				s.NoError(err, row.name)
			} else {
				s.ErrorContains(err, row.refused, row.name)
			}

			recorded, file := s.sizes(client, "pa", "default", row.name)
			s.Equal(row.want, recorded, row.name)
			s.Equal(row.want, fmt.Sprintf("%dMiB", file), row.name)
		}
	})
}

// TestRefresh checks that a refreshed volume keeps its recorded size when the source is smaller.
func (s *issue644Suite) TestRefresh() {
	s.run(func(client incus.InstanceServer) {
		for _, row := range []struct {
			name     string
			pool     string
			snapshot bool
		}{
			{name: "same-pool", pool: "pa"},
			{name: "same-pool-snapshots", pool: "pa", snapshot: true},
			{name: "cross-pool", pool: "pb"},
		} {
			s.create(client, "pa", row.name+"-src", "100MiB", row.snapshot)
			s.create(client, row.pool, row.name, "300MiB", row.snapshot)

			err := s.refresh(client, row.pool, client, "pa", row.name+"-src", row.name, "")
			s.Req.NoError(err, row.name)

			recorded, file := s.sizes(client, row.pool, "default", row.name)
			s.Equal("300MiB", recorded, row.name)
			s.EqualValues(300, file, row.name)
		}
	})
}

// TestRefreshLimit checks that a refresh can't take a project beyond its disk limit.
func (s *issue644Suite) TestRefreshLimit() {
	s.run(func(client incus.InstanceServer) {
		s.create(client, "pa", "big", "300MiB", false)

		// p1 uses 200MiB of 500MiB: 100MiB grows to 300MiB, so a further 250MiB doesn't fit any more.
		err := client.CreateProject(api.ProjectsPost{Name: "p1", ProjectPut: api.ProjectPut{Config: api.ConfigMap{"features.storage.volumes": "true", "limits.disk": "500MiB"}}})
		s.Req.NoError(err)

		p1 := client.UseProject("p1")
		s.create(p1, "pa", "small", "100MiB", false)
		s.create(p1, "pb", "other", "100MiB", false)

		err = s.refresh(p1, "pa", client, "pa", "big", "small", "")
		s.Req.NoError(err)

		recorded, file := s.sizes(p1, "pa", "p1", "small")
		s.Equal("300MiB", recorded)
		s.EqualValues(300, file)

		err = p1.CreateStoragePoolVolume("pa", api.StorageVolumesPost{Name: "more", Type: "custom", ContentType: "block", StorageVolumePut: api.StorageVolumePut{Config: api.ConfigMap{"size": "250MiB"}}})
		s.ErrorContains(err, `Reached maximum aggregate value "500MiB"`)

		// p2 uses 200MiB of 350MiB. Across pools the volume gets the source's 300MiB device, which doesn't fit, also when the request asks for less.
		err = client.CreateProject(api.ProjectsPost{Name: "p2", ProjectPut: api.ProjectPut{Config: api.ConfigMap{"features.storage.volumes": "true", "limits.disk": "350MiB"}}})
		s.Req.NoError(err)

		p2 := client.UseProject("p2")
		s.create(p2, "pb", "small", "100MiB", true)
		s.create(p2, "pa", "other", "100MiB", false)

		err = s.refresh(p2, "pb", client, "pa", "big", "small", "10MiB")
		s.ErrorContains(err, `Reached maximum aggregate value "350MiB"`)

		// The refused refresh changed nothing, also not the snapshot that the source doesn't have.
		recorded, file = s.sizes(p2, "pb", "p2", "small")
		s.Equal("100MiB", recorded)
		s.EqualValues(100, file)

		snapshots, err := p2.GetStoragePoolVolumeSnapshotNames("pb", "custom", "small")
		s.Req.NoError(err)
		s.Equal([]string{"s0"}, snapshots)
	})
}
