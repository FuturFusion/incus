package main

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"time"

	"golang.org/x/sys/unix"

	incus "github.com/lxc/incus/v7/client"
	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/internal/server/endpoints"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/state"
	storagePools "github.com/lxc/incus/v7/internal/server/storage"
	internalUtil "github.com/lxc/incus/v7/internal/util"
	"github.com/lxc/incus/v7/shared/api"
	localtls "github.com/lxc/incus/v7/shared/tls"
	"github.com/lxc/incus/v7/shared/tls/tlstest"
)

// issue699Key is the reservation key of volume "v".
var issue699Key = customVolumeSnapshotKey{projectName: api.ProjectDefaultName, poolName: issue525Pool, volumeName: "v"}

// issue699Run calls f with the real dir pool, volume "v" with the snapshots "snap0" and "snap1", a project "p2" and a function moving the volume there.
func (s *issue525Suite) issue699Run(f func(client incus.InstanceServer, move func() error)) {
	s.setupDirPool()
	s.realStorage(func() {
		s.issue587Setup()
		client := s.issue587Client()
		s.Require().NoError(client.CreateProject(api.ProjectsPost{Name: "p2", ProjectPut: api.ProjectPut{Config: map[string]string{"features.storage.volumes": "true"}}}))

		f(client, func() error {
			op, err := client.MoveStoragePoolVolume(issue525Pool, client, issue525Pool, api.StorageVolume{Name: "v", Type: "custom"}, &incus.StoragePoolVolumeMoveArgs{StoragePoolVolumeCopyArgs: incus.StoragePoolVolumeCopyArgs{Name: "v"}, Project: "p2"})
			if err != nil {
				return err
			}

			return op.Wait()
		})
	})
}

// issue699Snapshots returns the snapshots of volume "v" in a project, and whether the volume exists there.
func (s *issue525Suite) issue699Snapshots(client incus.InstanceServer, projectName string) ([]string, bool) {
	_, _, err := client.UseProject(projectName).GetStoragePoolVolume(issue525Pool, "custom", "v")
	if err != nil {
		s.Require().True(api.StatusErrorCheck(err, http.StatusNotFound), err)
		return nil, false
	}

	names, err := client.UseProject(projectName).GetStoragePoolVolumeSnapshotNames(issue525Pool, "custom", "v")
	s.Require().NoError(err)

	return names, true
}

// TestIssue699MoveExclusions checks that a move, and a deletion, of a volume and what would lose data with them exclude each other.
func (s *issue525Suite) TestIssue699MoveExclusions() {
	s.issue699Run(func(client incus.InstanceServer, move func() error) {
		req := s.Require()
		both := []string{"snap0", "snap1"}
		reserve := func(f func(...customVolumeSnapshotKey) (func(), error)) func() {
			release, err := f(issue699Key)
			req.NoError(err)
			s.T().Cleanup(release)
			return release
		}

		for _, row := range []struct {
			reserve func(...customVolumeSnapshotKey) (func(), error)
			move    string
			remove  string
		}{
			{reserveCustomVolumeBackup, "can't be moved while it's being backed up", "is being backed up, "},
			{reserveCustomVolumeCopy, "can't be moved while it's being copied", "is being copied, "},
			{reserveCustomVolumeSnapshotCreation, "can't be moved while a snapshot of it is being created", ""},
			{reserveCustomVolumeChange, "can't be copied while it's being restored or refreshed, or its snapshots are being deleted or renamed", ""},
		} {
			release := reserve(row.reserve)
			req.EqualError(move(), `Custom volume "v" on pool "dirpool" `+row.move)
			if row.remove != "" {
				err := client.DeleteStoragePoolVolume(issue525Pool, "custom", "v")
				req.ErrorContains(err, row.remove)
				req.True(api.StatusErrorCheck(err, http.StatusConflict))
			}

			release()
			names, _ := s.issue699Snapshots(client, api.ProjectDefaultName)
			req.Equal(both, names)
			_, exists := s.issue699Snapshots(client, "p2")
			req.False(exists)
			req.Empty(customVolumeMoves)
		}

		release := reserve(func(keys ...customVolumeSnapshotKey) (func(), error) {
			return reserveCustomVolumeMove(s.d.State(), keys[0].projectName, keys[0].poolName, &api.StorageVolume{Name: keys[0].volumeName, Type: "custom"})
		})
		resp, err := issue587Export(client, "storage-pools/"+issue525Pool+"/volumes/custom/v", `{}`)
		req.NoError(err)
		body, err := io.ReadAll(resp.Body)
		req.NoError(err)
		req.NoError(resp.Body.Close())
		req.Equal(http.StatusConflict, resp.StatusCode)
		req.Contains(string(body), "can't be backed up while it's being moved")
		req.ErrorContains(move(), "is already being moved")
		req.ErrorContains(client.DeleteStoragePoolVolume(issue525Pool, "custom", "v"), "is being copied, ")

		// A requested snapshot is refused and a scheduled one is put off (issue 734).
		err = liveMoveWait(client.CreateStoragePoolVolumeSnapshot(issue525Pool, "custom", "v", api.StorageVolumeSnapshotsPost{Name: "during"}))
		req.EqualError(err, `Snapshots of custom volume "v" on pool "dirpool" can't be created while it's being moved`)
		waiting := map[customVolumeSnapshotKey]time.Time{issue699Key: time.Now()}
		volumes := []db.StorageVolumeArgs{{Name: "v", ProjectName: api.ProjectDefaultName, PoolName: issue525Pool, Config: map[string]string{}}}
		req.NoError(autoCreateCustomVolumeSnapshots(context.Background(), s.d.State(), volumes, waiting))
		req.Contains(waiting, issue699Key)
		names, _ := s.issue699Snapshots(client, api.ProjectDefaultName)
		req.Equal(both, names)
		release()

		req.NoError(move())
		names, _ = s.issue699Snapshots(client, "p2")
		req.Equal(both, names)
		_, exists := s.issue699Snapshots(client, api.ProjectDefaultName)
		req.False(exists)
		req.Empty(customVolumeMoves)
		req.Empty(customVolumeCopies)

		// A plain deletion still works.
		req.NoError(client.UseProject("p2").DeleteStoragePoolVolume(issue525Pool, "custom", "v"))
		req.Empty(customVolumeChanges)
	})
}

// TestIssue699SourceDeletionFails checks that a move keeps the complete copy when the source loses only some of its snapshots.
func (s *issue525Suite) TestIssue699SourceDeletionFails() {
	s.issue699Run(func(client incus.InstanceServer, move func() error) {
		req := s.Require()

		// A mount point keeps the second snapshot from being deleted.
		busy := filepath.Join(internalUtil.VarPath("storage-pools", issue525Pool, "custom-snapshots", "default_v", "snap1"), "busy")
		req.NoError(os.Mkdir(busy, 0o700))
		req.NoError(unix.Mount("tmpfs", busy, "tmpfs", 0, ""))
		defer func() { _ = unix.Unmount(busy, unix.MNT_DETACH) }()

		req.ErrorContains(move(), "Storage volume moved but failed deleting source: ")
		names, _ := s.issue699Snapshots(client, "p2")
		req.Equal([]string{"snap0", "snap1"}, names)
		names, _ = s.issue699Snapshots(client, api.ProjectDefaultName)
		req.Equal([]string{"snap1"}, names)
	})
}

// TestIssue734SnapshotOnOtherMember checks that a move keeps its source when another cluster member expired a snapshot and created one meanwhile.
func (s *issue525Suite) TestIssue734SnapshotOnOtherMember() {
	s.issue699Run(func(client incus.InstanceServer, move func() error) {
		req := s.Require()

		// The copy waits before it's complete.
		copied, resume := s.setupGate().hold()
		defer resume()
		moved := make(chan error, 1)
		go func() { moved <- move() }()
		select {
		case <-copied:
		case <-time.After(time.Minute):
			req.FailNow("The move didn't copy the volume")
		}

		// The new volume gets no snapshot before its data.
		err := liveMoveWait(client.UseProject("p2").CreateStoragePoolVolumeSnapshot(issue525Pool, "custom", "v", api.StorageVolumeSnapshotsPost{Name: "early"}))
		req.ErrorContains(err, "can't be created while a copy or refresh writes to it")

		// The other member doesn't have this member's reservations.
		pool, err := storagePools.LoadByName(s.d.State(), issue525Pool)
		req.NoError(err)
		req.NoError(pool.DeleteCustomVolumeSnapshot(api.ProjectDefaultName, "v/snap0", nil))
		req.NoError(pool.CreateCustomVolumeSnapshot(api.ProjectDefaultName, "v", "during", time.Time{}, false, nil))
		resume()
		req.EqualError(<-moved, `Custom volume "v" on pool "dirpool" isn't moved as another cluster member created a snapshot of it meanwhile`)
		names, _ := s.issue699Snapshots(client, api.ProjectDefaultName)
		req.Equal([]string{"snap1", "during"}, names)
		_, exists := s.issue699Snapshots(client, "p2")
		req.False(exists)
	})
}

// TestIssue699MemberMove checks that the move of a volume to another cluster member and its backups and snapshots exclude each other.
func (s *issue525Suite) TestIssue699MemberMove() {
	s.setupDirPool()
	req := s.Require()
	s.realStorage(func() {
		s.issue587Setup()
		m := s.issue525NewMember("issue699", func(m *issue525Member, post api.StorageVolumesPost) error {
			for _, reserve := range []func(...customVolumeSnapshotKey) (func(), error){reserveCustomVolumeBackup, reserveCustomVolumeSnapshotCreation} {
				release, err := reserve(issue699Key)
				if err == nil {
					release()
					return errors.New("The move doesn't reserve its volume")
				}
			}

			err := issue525Sink(s.d.State(), post)
			if err != nil {
				return err
			}

			// The source was sent, but the destination hasn't finished yet.
			srcOp, err := issue525SourceOp(post)
			if err == nil {
				_ = s.waitOp(srcOp)
			}

			release, err := reserveCustomVolumeRefresh(issue699Key)
			if err == nil {
				release()
				return errors.New("The move doesn't keep refreshes out")
			}

			m.finish(nil)
			return nil
		})

		cert := tlstest.TestingKeyPair(s.T())
		st := s.d.State()
		st.Endpoints = &endpoints.Endpoints{}
		st.Endpoints.NetworkUpdateCert(cert)
		st.ServerCert = func() *localtls.CertInfo { return cert }

		pool, err := storagePools.LoadByName(st, issue525Pool)
		req.NoError(err)
		r := httptest.NewRequest(http.MethodPost, "/1.0/storage-pools/"+issue525Pool+"/volumes/custom/v", nil)
		srcMember := db.NodeInfo{Name: "m1", Address: "127.0.0.1:8443", Heartbeat: time.Now()}
		newMember := db.NodeInfo{Name: "m2", Address: m.server.Listener.Addr().String(), Heartbeat: time.Now()}
		move, err := storageVolumePostClusteringMigrate(st, r, pool, api.ProjectDefaultName, "v", issue525Pool, "", "v", srcMember, newMember, true)
		req.NoError(err)

		release, err := reserveCustomVolumeBackup(issue699Key)
		req.NoError(err)
		s.T().Cleanup(release)
		req.EqualError(move(&operations.Operation{}), `Custom volume "v" on pool "dirpool" can't be moved while it's being backed up`)
		release()

		req.NoError(move(&operations.Operation{}))
		req.False(s.volumeExists("v"))
		req.Empty(customVolumeMoves)
	})
}

// TestIssue699ContainerStart checks that no container starts with a volume that is being moved, and that no volume of a running one is moved.
func (s *issue190Suite) TestIssue699ContainerStart() {
	req := s.Require()
	client, _ := s.issue727Setup("upool")
	start := func() error {
		return liveMoveWait(client.UpdateInstanceState("c1", api.InstanceStatePut{Action: "start"}, ""))
	}

	reserve := func(location string) (func(), error) {
		return reserveCustomVolumeMove(s.d.State(), api.ProjectDefaultName, "upool", &api.StorageVolume{Name: "v1", Type: "custom", Location: location})
	}

	release, err := reserve("")
	req.NoError(err)
	req.EqualError(start(), `Can't start the instance while its custom volume "v1" on pool "upool" is being refreshed, restored or moved`)

	// Without the move the start can't succeed here for another reason.
	release()
	req.ErrorContains(start(), "shared mounts")

	// A refused move of a volume in use leaves no reservation.
	load := instance.Load
	defer func() { instance.Load = load }()
	instance.Load = func(*state.State, db.InstanceArgs, api.Project) (instance.Instance, error) {
		return &customVolumeRefreshAPIInstance{running: true}, nil
	}

	_, err = reserve("")
	req.ErrorContains(err, `Cannot move custom volume "v1"`)
	req.Empty(customVolumeMoves)
	req.Empty(customVolumeCopies)

	// The instance doesn't use the volume of this name on another member.
	release, err = reserve("m2")
	req.NoError(err)
	release()
}
