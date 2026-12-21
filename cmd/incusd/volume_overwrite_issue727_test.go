package main

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"golang.org/x/sys/unix"

	incus "github.com/lxc/incus/v7/client"
	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	internalUtil "github.com/lxc/incus/v7/internal/util"
	"github.com/lxc/incus/v7/shared/api"
)

// issue727Hold makes the next copy of files wait, and returns a function that waits for it to begin and one that lets it go on and returns its result.
func (s *issue190Suite) issue727Hold(bin string, run func() error) (func(), func() error) {
	hold := filepath.Join(bin, "hold")
	s.Require().NoError(unix.Mkfifo(hold, 0o600))
	result := make(chan error, 1)
	go func() { result <- run() }()

	finish := sync.OnceValue(func() error {
		return errors.Join(issue587FinishRestore(hold, []byte("go\n"), result), os.Remove(hold), os.Remove(hold+".reached"))
	})
	s.T().Cleanup(func() { _ = finish() })

	return func() {
		s.Require().Eventually(func() bool {
			_, err := os.Stat(hold + ".reached")
			return err == nil
		}, 30*time.Second, 10*time.Millisecond)
	}, finish
}

// issue727Setup creates container "c1", with volume "v1" attached that has the snapshot "s0", and volume "src", and returns the folder of the stand-in for rsync.
func (s *issue190Suite) issue727Setup(pool string) (incus.InstanceServer, string) {
	req := s.Require()
	poolID := s.dirPool(pool, nil)
	s.customVolume(api.ProjectDefaultName, pool, poolID, "src", nil, nil)
	s.customVolume(api.ProjectDefaultName, pool, poolID, "v1", nil, map[string]map[string]string{"s0": nil})
	disk := issue190Disk(pool, "v1")
	delete(disk, "dependent")
	inst := s.container(api.ProjectDefaultName, "c1", pool, poolID, deviceConfig.Devices{"data1": disk}, nil, true)
	req.NoError(os.MkdirAll(filepath.Dir(inst.Path()), 0o711))
	req.NoError(os.Symlink(internalUtil.VarPath("storage-pools", pool, "containers", "c1"), inst.Path()))
	client := s.issue587Client()

	restore := s.realStorage()
	s.T().Cleanup(restore)
	bin, _, _ := strings.Cut(os.Getenv("PATH"), ":")
	req.NoError(os.WriteFile(filepath.Join(bin, "rsync"), []byte(issue587Rsync), 0o755))

	return client, bin
}

// TestIssue727ContainerStart checks that a container isn't started while a volume attached to it is refreshed or restored.
func (s *issue190Suite) TestIssue727ContainerStart() {
	const pool = "upool"
	client, bin := s.issue727Setup(pool)
	start := func() error {
		return liveMoveWait(client.UpdateInstanceState("c1", api.InstanceStatePut{Action: "start"}, ""))
	}

	const refusal = `Can't start the instance while its custom volume "v1" on pool "upool" is being refreshed, restored or moved`

	for name, overwrite := range map[string]func() error{
		"refresh": func() error {
			vol, _, err := client.GetStoragePoolVolume(pool, "custom", "src")
			if err != nil {
				return err
			}

			op, err := client.CopyStoragePoolVolume(pool, client, pool, *vol, &incus.StoragePoolVolumeCopyArgs{Name: "v1", VolumeOnly: true, Refresh: true})
			if err != nil {
				return err
			}

			return op.Wait()
		},
		"restore": func() error {
			return client.UpdateStoragePoolVolume(pool, "custom", "v1", api.StorageVolumePut{Restore: "s0"}, "")
		},
	} {
		s.Run(name, func() {
			reached, finish := s.issue727Hold(bin, overwrite)
			reached()
			s.Require().EqualError(start(), refusal)
			s.Require().NoError(finish())

			// Nothing keeps the start any more, which can't succeed here for another reason.
			s.Require().ErrorContains(start(), "shared mounts")
		})
	}
}

// TestIssue753VolumeFirstCopy checks that a custom volume that is still being copied gets no snapshot.
func (s *issue525Suite) TestIssue753VolumeFirstCopy() {
	const refusal = `Snapshots of custom volume "new" on pool "dirpool" can't be created while a copy or refresh writes to it`
	setup := func() incus.InstanceServer {
		s.TearDownTest()
		s.SetupTest()
		s.setupDirPool()

		return s.issue587Client()
	}

	snapshot := func(client incus.InstanceServer) error {
		return liveMoveWait(client.CreateStoragePoolVolumeSnapshot(issue525Pool, "custom", "new", api.StorageVolumeSnapshotsPost{Name: "manual"}))
	}

	s.Run("copy", func() {
		req := s.Require()
		client := setup()
		s.realStorage(func() {
			s.createBlockVolume("src")
			req.NoError(os.WriteFile(issue525VolumeFile("src"), bytes.Repeat([]byte{0x33}, issue525Size), 0o600))
			vol, _, err := client.GetStoragePoolVolume(issue525Pool, "custom", "src")
			req.NoError(err)
			vol.Config["snapshots.schedule"] = "* * * * *" // Only the copy has it.
			run := func() []string {
				task, _ := pruneExpiredAndAutoCreateCustomVolumeSnapshotsTask(s.d)
				task(context.Background())
				names, err := client.GetStoragePoolVolumeSnapshotNames(issue525Pool, "custom", "new")
				req.NoError(err)

				return names
			}

			reached, letGo := s.issue696HoldDD()
			copied := make(chan error, 1)
			go func() {
				op, err := client.CopyStoragePoolVolume(issue525Pool, client, issue525Pool, *vol, &incus.StoragePoolVolumeCopyArgs{Name: "new", VolumeOnly: true})
				if err == nil {
					err = issue587Within(op.Wait)
				}

				copied <- err
			}()
			reached()

			req.EqualError(snapshot(client), refusal)
			req.Empty(run())
			letGo()
			req.NoError(<-copied)
			req.Equal([]string{"snap0"}, run())
			data, err := os.ReadFile(issue538SnapshotFile("new", "snap0"))
			req.NoError(err)
			req.True(bytes.Equal(bytes.Repeat([]byte{0x33}, issue525Size), data))
		})
	})

	s.Run("receive", func() {
		client := setup()
		s.realStorage(func() {
			op, src := s.startSink("new", false)
			s.Require().Eventually(func() bool { return s.volumeExists("new") }, 30*time.Second, 10*time.Millisecond)
			s.Require().EqualError(snapshot(client), refusal)
			_ = src.ctrl.Close()
			_ = src.fs.Close()
			s.Require().Error(issue587Within(func() error { return op.Wait(context.Background()) }))
		})
	})
}
