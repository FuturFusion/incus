package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"golang.org/x/sys/unix"

	incus "github.com/lxc/incus/v7/client"
	"github.com/lxc/incus/v7/internal/server/db"
	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/operationlock"
	internalUtil "github.com/lxc/incus/v7/internal/util"
	"github.com/lxc/incus/v7/shared/api"
)

// issue696HoldDD makes copies of block volumes wait until the returned function is called, and returns a function that waits for one to begin.
func (s *issue525Suite) issue696HoldDD() (func(), func()) {
	dd, err := exec.LookPath("dd")
	s.Require().NoError(err)
	bin := s.T().TempDir()
	hold := filepath.Join(bin, "hold")
	script := fmt.Sprintf("#!/bin/sh\n[ ! -e %[1]q ] || : > %[1]q.reached\nwhile [ -e %[1]q ]; do sleep 0.01; done\nexec %[2]q \"$@\"\n", hold, dd)
	s.Require().NoError(os.WriteFile(filepath.Join(bin, "dd"), []byte(script), 0o755))
	s.Require().NoError(os.WriteFile(hold, nil, 0o600))
	s.T().Setenv("PATH", bin+":"+os.Getenv("PATH"))

	letGo := sync.OnceFunc(func() { _ = os.Remove(hold) })
	s.T().Cleanup(letGo)

	return func() {
		s.Require().Eventually(func() bool {
			_, err := os.Stat(hold + ".reached")
			return err == nil
		}, 30*time.Second, 10*time.Millisecond)
	}, letGo
}

// issue696Setup creates block volume "src" and its replica "v" with the snapshot "own" and the expired snapshot "expired", and returns a volume-only refresh of the replica.
func (s *issue525Suite) issue696Setup() (incus.InstanceServer, func() error) {
	s.TearDownTest()
	s.SetupTest()
	s.setupDirPool()
	client := s.issue587Client()
	s.realStorage(func() {
		for name, data := range map[string]byte{"src": 0x33, "v": 0x22} {
			s.createBlockVolume(name)
			s.Require().NoError(os.WriteFile(issue525VolumeFile(name), bytes.Repeat([]byte{data}, issue525Size), 0o600))
		}

		s.issue538CreateSnapshot("v", "own")
		s.issue538CreateSnapshot("v", "expired")
	})

	s.Require().NoError(s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		_, err := tx.Tx().ExecContext(ctx, "UPDATE storage_volumes_snapshots SET expiry_date = ? WHERE name = 'expired'", time.Now().UTC().Add(-time.Minute))
		return err
	}))

	return client, func() error {
		vol, _, err := client.GetStoragePoolVolume(issue525Pool, "custom", "src")
		if err != nil {
			return err
		}

		op, err := client.CopyStoragePoolVolume(issue525Pool, client, issue525Pool, *vol, &incus.StoragePoolVolumeCopyArgs{Name: "v", VolumeOnly: true, Refresh: true})
		if err != nil {
			return err
		}

		return issue587Within(op.Wait)
	}
}

// issue696Names returns the names of the replica's snapshots.
func (s *issue525Suite) issue696Names(client incus.InstanceServer) []string {
	names, err := client.GetStoragePoolVolumeSnapshotNames(issue525Pool, "custom", "v")
	s.Require().NoError(err)

	return names
}

// issue696Refused checks that nothing changes the replica's data or snapshots while it is refreshed.
func (s *issue525Suite) issue696Refused(client incus.InstanceServer) {
	req := s.Require()
	const refusal = `Custom volume "v" on pool "dirpool" is being refreshed, it can't be restored and its snapshots can't be deleted or renamed`
	req.EqualError(liveMoveWait(client.CreateStoragePoolVolumeSnapshot(issue525Pool, "custom", "v", api.StorageVolumeSnapshotsPost{Name: "manual"})),
		`Snapshots of custom volume "v" on pool "dirpool" can't be created while a copy or refresh writes to it`)
	req.EqualError(liveMoveWait(client.DeleteStoragePoolVolumeSnapshot(issue525Pool, "custom", "v", "own")), refusal)
	req.EqualError(liveMoveWait(client.RenameStoragePoolVolumeSnapshot(issue525Pool, "custom", "v", "own", api.StorageVolumeSnapshotPost{Name: "renamed"})), refusal)
	req.EqualError(client.UpdateStoragePoolVolume(issue525Pool, "custom", "v", api.StorageVolumePut{Restore: "own"}, ""), refusal)

	// The expiry leaves the snapshot to a later run, and the schedule takes none.
	run, _ := pruneExpiredAndAutoCreateCustomVolumeSnapshotsTask(s.d)
	run(context.Background())
	req.ElementsMatch([]string{"own", "expired"}, s.issue696Names(client))
}

// TestIssue696VolumeRefresh checks that a refresh of a custom volume and changes of the volume's snapshots refuse each other.
func (s *issue525Suite) TestIssue696VolumeRefresh() {
	s.Run("refresh first", func() {
		req := s.Require()
		client, refresh := s.issue696Setup()
		s.realStorage(func() {
			vol, etag, err := client.GetStoragePoolVolume(issue525Pool, "custom", "v")
			req.NoError(err)
			vol.Config["snapshots.schedule"] = "* * * * *"
			req.NoError(client.UpdateStoragePoolVolume(issue525Pool, "custom", "v", vol.Writable(), etag))

			reached, letGo := s.issue696HoldDD()
			refreshed := make(chan error, 1)
			go func() { refreshed <- refresh() }()
			reached()
			s.issue696Refused(client)

			letGo()
			req.NoError(<-refreshed)
			data, err := os.ReadFile(issue525VolumeFile("v"))
			req.NoError(err)
			req.True(bytes.Equal(bytes.Repeat([]byte{0x33}, issue525Size), data))

			// The ended refresh lets everything go on.
			run, _ := pruneExpiredAndAutoCreateCustomVolumeSnapshotsTask(s.d)
			run(context.Background())
			req.ElementsMatch([]string{"own", "snap0"}, s.issue696Names(client))
			req.NoError(liveMoveWait(client.DeleteStoragePoolVolumeSnapshot(issue525Pool, "custom", "v", "own")))
		})
	})

	s.Run("refresh from another server", func() {
		req := s.Require()
		client, _ := s.issue696Setup()
		s.realStorage(func() {
			op, src := s.startSink("v", true)
			req.EqualError(liveMoveWait(client.CreateStoragePoolVolumeSnapshot(issue525Pool, "custom", "v", api.StorageVolumeSnapshotsPost{Name: "manual"})),
				`Snapshots of custom volume "v" on pool "dirpool" can't be created while a copy or refresh writes to it`)

			// A transfer that fails lets the snapshots go on.
			req.NoError(src.ctrl.Close())
			req.NoError(src.fs.Close())
			req.Error(issue587Within(func() error { return op.Wait(context.Background()) }))
			req.NoError(liveMoveWait(client.CreateStoragePoolVolumeSnapshot(issue525Pool, "custom", "v", api.StorageVolumeSnapshotsPost{Name: "manual"})))
		})
	})

	s.Run("snapshot first", func() {
		req := s.Require()
		client, refresh := s.issue696Setup()
		s.realStorage(func() {
			reached, letGo := s.issue696HoldDD()
			op, err := client.CreateStoragePoolVolumeSnapshot(issue525Pool, "custom", "v", api.StorageVolumeSnapshotsPost{Name: "manual"})
			req.NoError(err)
			reached()

			refreshed := make(chan error, 1)
			go func() { refreshed <- refresh() }()
			select {
			case err = <-refreshed:
				req.EqualError(err, `Custom volume "v" on pool "dirpool" can't be refreshed while a snapshot of it is being created`)
			case <-time.After(5 * time.Second):
				req.Fail("The refresh wasn't refused")
			}

			letGo()
			req.NoError(liveMoveWait(op, nil))
			data, err := os.ReadFile(issue538SnapshotFile("v", "manual"))
			req.NoError(err)
			req.True(bytes.Equal(bytes.Repeat([]byte{0x22}, issue525Size), data))
			req.NoError(refresh())
		})
	})

	s.Run("change first", func() {
		req := s.Require()
		client, refresh := s.issue696Setup()
		s.realStorage(func() {
			release, err := reserveCustomVolumeChange(customVolumeSnapshotKey{projectName: api.ProjectDefaultName, poolName: issue525Pool, volumeName: "v"})
			req.NoError(err)
			defer release()
			req.EqualError(refresh(), `Custom volume "v" on pool "dirpool" can't be refreshed while it's being restored, or its snapshots are being deleted or renamed`)
			release()
			req.NoError(refresh())
			req.ElementsMatch([]string{"own", "expired"}, s.issue696Names(client))
		})
	})
}

// TestIssue696InstanceRefresh checks that an instance's snapshots aren't changed while the instance or one of its dependent volumes is refreshed.
func (s *issue190Suite) TestIssue696InstanceRefresh() {
	const pool = "spool"
	req := s.Require()
	flagged := map[string]string{"dependent": "true"}
	poolID := s.dirPool(pool, nil)
	s.customVolume(api.ProjectDefaultName, pool, poolID, "src", nil, nil)
	s.customVolume(api.ProjectDefaultName, pool, poolID, "v1", flagged, map[string]map[string]string{"s0": flagged, "s1": flagged})
	devices := deviceConfig.Devices{"data1": issue190Disk(pool, "v1")}
	inst := s.container(api.ProjectDefaultName, "c1", pool, poolID, devices, nil, true)
	s.snapshot("c1", "s0", pool, poolID, devices)
	s.snapshot("c1", "s1", pool, poolID, devices)
	req.NoError(os.MkdirAll(filepath.Dir(inst.Path()), 0o711))
	req.NoError(os.Symlink(internalUtil.VarPath("storage-pools", pool, "containers", "c1"), inst.Path()))
	client := s.issue587Client()

	restore := s.realStorage()
	s.T().Cleanup(restore)
	bin, _, _ := strings.Cut(os.Getenv("PATH"), ":")
	req.NoError(os.WriteFile(filepath.Join(bin, "rsync"), []byte(issue587Rsync), 0o755))

	names := func() []string {
		names, err := client.GetInstanceSnapshotNames("c1")
		req.NoError(err)

		return names
	}

	changes := map[string]func() error{
		"create": func() error {
			return liveMoveWait(client.CreateInstanceSnapshot("c1", api.InstanceSnapshotsPost{Name: "s2"}))
		},
		"delete": func() error { return liveMoveWait(client.DeleteInstanceSnapshot("c1", "s0")) },
		"rename": func() error {
			return liveMoveWait(client.RenameInstanceSnapshot("c1", "s0", api.InstanceSnapshotPost{Name: "s2"}))
		},
		"restore": func() error {
			return liveMoveWait(client.UpdateInstance("c1", api.InstancePut{Restore: "s0"}, ""))
		},
	}

	// The snapshot s1 has expired, and each run of the task finds a new one due.
	snap, err := instance.LoadByProjectAndName(s.d.State(), api.ProjectDefaultName, "c1/s1")
	req.NoError(err)
	req.NoError(s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		err := tx.UpdateInstanceSnapshot(snap.ID(), "", time.Now().Add(-time.Minute))
		if err != nil {
			return err
		}

		return tx.CreateInstanceConfig(ctx, inst.ID(), map[string]string{"snapshots.schedule": "* * * * *", "snapshots.schedule.stopped": "true"})
	}))
	// A new task looks at the current minute again.
	run := func() {
		task, _ := pruneExpiredAndAutoCreateInstanceSnapshotsTask(s.d)
		task(context.Background())
	}

	release, err := operationlock.ReserveRefresh(api.ProjectDefaultName, "c1")
	req.NoError(err)
	s.T().Cleanup(release)
	for name, change := range changes {
		refusal := "Instance snapshots can't be changed while the instance is being refreshed"
		if name == "restore" {
			refusal = "Instance snapshots can't be restored while the instance is being refreshed"
		}

		req.EqualError(change(), refusal, name)
	}

	run()
	req.ElementsMatch([]string{"s0", "s1"}, names())

	// A change of a snapshot's properties doesn't touch the data.
	req.NoError(liveMoveWait(client.UpdateInstanceSnapshot("c1", "s0", api.InstanceSnapshotPut{ExpiresAt: time.Now().Add(time.Hour)}, "")))
	release()

	// The dependent volume is refreshed alone.
	hold := filepath.Join(bin, "hold")
	req.NoError(unix.Mkfifo(hold, 0o600))
	refreshed := make(chan error, 1)
	go func() {
		vol, _, err := client.GetStoragePoolVolume(pool, "custom", "src")
		if err != nil {
			refreshed <- err
			return
		}

		op, err := client.CopyStoragePoolVolume(pool, client, pool, *vol, &incus.StoragePoolVolumeCopyArgs{Name: "v1", VolumeOnly: true, Refresh: true})
		if err != nil {
			refreshed <- err
			return
		}

		refreshed <- op.Wait()
	}()

	finish := sync.OnceValue(func() error {
		return errors.Join(issue587FinishRestore(hold, []byte("go\n"), refreshed), os.Remove(hold))
	})
	defer func() { _ = finish() }()
	req.Eventually(func() bool {
		_, err := os.Stat(hold + ".reached")
		return err == nil
	}, 30*time.Second, 10*time.Millisecond)

	for name, change := range changes {
		refusal := `Custom volume "v1" on pool "spool" is being refreshed, it can't be restored and its snapshots can't be deleted or renamed`
		if name == "create" {
			refusal = `Snapshots of custom volume "v1" on pool "spool" can't be created while a copy or refresh writes to it`
		}

		req.EqualError(change(), refusal, name)
	}

	run()
	req.ElementsMatch([]string{"s0", "s1"}, names())

	req.NoError(finish())
	run()
	req.ElementsMatch([]string{"s0", "snap0"}, names())
	req.NoError(changes["create"]())
}
