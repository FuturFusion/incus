package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strconv"
	"time"

	incus "github.com/lxc/incus/v7/client"
	"github.com/lxc/incus/v7/internal/server/db"
	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/instance/operationlock"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/response"
	"github.com/lxc/incus/v7/internal/server/state"
	storagePools "github.com/lxc/incus/v7/internal/server/storage"
	internalUtil "github.com/lxc/incus/v7/internal/util"
	"github.com/lxc/incus/v7/shared/api"
)

// issue708State returns the daemon's state with support for virtual machines, which the build host may lack.
func (s *issue190Suite) issue708State() *state.State {
	st := s.d.State()
	st.InstanceTypes = map[instancetype.Type]error{instancetype.Container: nil, instancetype.VM: nil}

	return st
}

// issue708Instance creates an instance or a snapshot of src with its volume on pool "srcpool".
func (s *issue190Suite) issue708Instance(instType instancetype.Type, name string, src instance.Instance, expiry time.Time) instance.Instance {
	req := s.Require()
	st := s.issue708State()
	args := db.InstanceArgs{Type: instType, Name: name, Project: api.ProjectDefaultName, Snapshot: src != nil, ExpiryDate: expiry, Devices: issue708Devices()}
	inst, op, _, err := instance.CreateInternal(st, args, nil, true, true, false)
	req.NoError(err)
	pool, err := storagePools.LoadByName(st, "srcpool")
	req.NoError(err)
	if src != nil {
		err = pool.CreateInstanceSnapshot(inst, src, nil)
	} else {
		err = pool.CreateInstance(inst, nil)
	}

	op.Done(err)
	req.NoError(err)

	return inst
}

// issue708Devices returns the root disk of an instance on pool "srcpool".
func issue708Devices() deviceConfig.Devices {
	return deviceConfig.Devices{"root": deviceConfig.Device{"type": "disk", "path": "/", "pool": "srcpool", "size": "4MiB"}}
}

// issue708Copy copies an instance, or refreshes the existing instance of that name, without snapshots.
func (s *issue190Suite) issue708Copy(source instance.Instance, name string, refresh bool) error {
	args := db.InstanceArgs{Type: source.Type(), Name: name, Project: api.ProjectDefaultName, Devices: issue708Devices()}
	_, err := instanceCreateAsCopy(s.issue708State(), instanceCreateAsCopyOpts{sourceInstance: source, targetInstance: args, instanceOnly: true, refresh: refresh}, &operations.Operation{})

	return err
}

// TestIssue708CopySource checks that a copy of an instance and a restore, a refresh or a snapshot deletion of it refuse each other on a pool of any driver, and that a refresh from the instance's own snapshot doesn't refuse itself.
func (s *issue190Suite) TestIssue708CopySource() {
	for _, instType := range []instancetype.Type{instancetype.Container, instancetype.VM} {
		s.Run(instType.String(), func() {
			s.TearDownTest()
			s.SetupTest()
			req := s.Require()
			s.dirPool("srcpool", nil)
			file := internalUtil.VarPath("storage-pools", "srcpool", "containers", "i1", "rootfs", "data")
			if instType == instancetype.VM {
				for _, dir := range []string{"virtual-machines", "virtual-machines-snapshots"} {
					req.NoError(os.MkdirAll(internalUtil.VarPath("storage-pools", "srcpool", dir), 0o711))
				}

				file = internalUtil.VarPath("storage-pools", "srcpool", "virtual-machines", "i1", "root.img")
			}

			restoreStorage := s.realStorage()
			defer restoreStorage()
			write := func(b byte) []byte {
				data := bytes.Repeat([]byte{b}, 4*1024*1024)
				req.NoError(os.MkdirAll(filepath.Dir(file), 0o755))
				req.NoError(os.WriteFile(file, data, 0o600))

				return data
			}

			i1 := s.issue708Instance(instType, "i1", nil, time.Time{})
			old := write(1)
			snap := s.issue708Instance(instType, "i1/s0", i1, time.Now().Add(-time.Minute))
			current := write(2)
			other := s.issue708Instance(instType, "other", nil, time.Time{})
			restore := func() error {
				return instanceSnapRestore(s.issue708State(), api.ProjectDefaultName, "i1", "s0", false, false, &operations.Operation{})
			}

			holds := func(expected []byte) {
				data, err := os.ReadFile(file)
				req.NoError(err)
				req.True(bytes.Equal(expected, data))
			}

			// While a copy reads the instance or its snapshot, nothing changes them and the expiry leaves the snapshot for a later run.
			for _, source := range []instance.Instance{i1, snap} {
				release, err := reserveInstanceCopySource(source)
				req.NoError(err)
				req.EqualError(restore(), "Instance snapshots can't be restored while the instance is being copied")
				req.ErrorContains(s.issue708Copy(other, "i1", true), "Instance can't be refreshed while the instance is being copied")
				_, err = operationlock.ReserveSnapshotDeletion(api.ProjectDefaultName, "i1")
				req.EqualError(err, "Instance snapshots can't be changed while the instance is being copied")
				req.NoError(pruneExpiredInstanceSnapshot(s.issue708State(), snap))
				_, err = instance.LoadByProjectAndName(s.d.State(), api.ProjectDefaultName, "i1/s0")
				req.NoError(err)
				release()
				holds(current)
			}

			// While the instance is changed, it isn't copied.
			for _, change := range []struct {
				reserve func(string, string) (func(), error)
				refusal string
			}{
				{reserve: operationlock.ReserveSnapshotRestore, refusal: "Instance can't be copied while the instance is being restored from a snapshot"},
				{reserve: operationlock.ReserveRefresh, refusal: "Instance can't be copied while the instance is being refreshed"},
			} {
				release, err := change.reserve(api.ProjectDefaultName, "i1")
				req.NoError(err)
				req.EqualError(s.issue708Copy(i1, "copy", false), change.refusal)
				release()
			}

			// A refresh from the instance's own snapshot isn't refused by its own reservation, but by the deletion of that snapshot.
			deletion, err := operationlock.Create(api.ProjectDefaultName, "i1/s0", nil, operationlock.ActionDelete, false, false)
			req.NoError(err)
			req.EqualError(s.issue708Copy(snap, "i1", true), `Snapshot "i1/s0" can't be copied: Instance is busy running a "delete" operation`)
			deletion.Done(nil)
			req.NoError(s.issue708Copy(snap, "i1", true))
			holds(old)

			// Nothing stays reserved.
			req.NoError(s.issue708Copy(i1, "copy", false))
			write(2)
			req.NoError(restore())
			holds(old)
			req.NoError(pruneExpiredInstanceSnapshot(s.issue708State(), snap))
			_, err = instance.LoadByProjectAndName(s.d.State(), api.ProjectDefaultName, "i1/s0")
			req.True(response.IsNotFoundError(err))
		})
	}
}

// TestIssue708CopySourceVolumes checks that a copy of an instance keeps its dependent volumes unchanged, whatever their format.
func (s *issue190Suite) TestIssue708CopySourceVolumes() {
	req := s.Require()
	poolID := s.dirPool("srcpool", nil)
	s.customVolume(api.ProjectDefaultName, "srcpool", poolID, "v1", map[string]string{"dependent": "true"}, nil)
	inst := s.container(api.ProjectDefaultName, "c1", "srcpool", poolID, deviceConfig.Devices{"data": issue190Disk("srcpool", "v1")}, nil, true)
	key := customVolumeSnapshotKey{projectName: api.ProjectDefaultName, poolName: "srcpool", volumeName: "v1"}

	release, err := reserveInstanceCopySource(inst)
	req.NoError(err)
	_, err = reserveCustomVolumeChange(key)
	req.EqualError(err, `Custom volume "v1" on pool "srcpool" is being copied, it can't be restored or refreshed and its snapshots can't be deleted or renamed`)
	release()

	// A copy refused for a volume leaves the instance free.
	releaseChange, err := reserveCustomVolumeChange(key)
	req.NoError(err)
	_, err = reserveInstanceCopySource(inst)
	req.EqualError(err, `Custom volume "v1" on pool "srcpool" can't be copied while it's being restored or refreshed, or its snapshots are being deleted or renamed`)
	releaseChange()
	releaseRestore, err := operationlock.ReserveSnapshotRestore(api.ProjectDefaultName, "c1")
	req.NoError(err)
	releaseRestore()
}

// TestIssue724RefreshFromSnapshot checks that a refresh of an instance from a snapshot, its own or another instance's, keeps the instance's snapshots, and that a refresh from itself is refused.
func (s *issue190Suite) TestIssue724RefreshFromSnapshot() {
	req := s.Require()
	poolID := s.dirPool("srcpool", nil)
	for _, name := range []string{"c1", "c2"} {
		s.container(api.ProjectDefaultName, name, "srcpool", poolID, nil, nil, true)
		s.snapshot(name, name+"-snap", "srcpool", poolID, nil)
	}

	client := s.issue587Client()
	refresh := func(source string) error {
		post := api.InstancesPost{Name: "c1", Type: api.InstanceTypeContainer, Source: api.InstanceSource{Type: "copy", Source: source, Refresh: true}}
		op, err := client.CreateInstance(post)

		return liveMoveWait(op, err)
	}

	holds := func(data string) {
		req.Equal(data, s.read(internalUtil.VarPath("storage-pools", "srcpool", "containers", "c1", "rootfs", "marker")))
		names, err := client.GetInstanceSnapshotNames("c1")
		req.NoError(err)
		req.Equal([]string{"c1-snap"}, names)
	}

	restoreStorage := s.realStorage()
	defer restoreStorage()
	req.EqualError(refresh("c1"), `Instance "c1" can't be refreshed from itself`)
	holds("root c1")
	req.NoError(refresh("c2/c2-snap"))
	holds("root c2/c2-snap")
	req.NoError(refresh("c1/c1-snap"))
	holds("root c1/c1-snap")
}

// TestIssue724VolumeRefreshFromSnapshot checks that a refresh of a custom volume from a snapshot, its own or another volume's, keeps the volume's snapshots, and that a refresh from itself is refused.
func (s *issue525Suite) TestIssue724VolumeRefreshFromSnapshot() {
	s.setupDirPool()
	s.realStorage(func() {
		req := s.Require()
		old, current := s.issue587Setup()
		s.createBlockVolume("w")
		other := bytes.Repeat([]byte{0x33}, issue525Size)
		req.NoError(os.WriteFile(issue525VolumeFile("w"), other, 0o600))
		pool, err := storagePools.LoadByName(s.d.State(), issue525Pool)
		req.NoError(err)
		req.NoError(pool.CreateCustomVolumeSnapshot(api.ProjectDefaultName, "w", "snap0", time.Time{}, false, nil))
		client := s.issue587Client()

		// The request of "incus storage volume copy --refresh", which has no way to ask for the volume only when its source is a snapshot.
		refreshInto := func(target incus.InstanceServer, source string) error {
			volume := api.StorageVolume{Name: source, Type: "custom", ContentType: "block"}
			op, err := target.CopyStoragePoolVolume(issue525Pool, client, issue525Pool, volume, &incus.StoragePoolVolumeCopyArgs{Name: "v", Refresh: true})
			if err != nil {
				return err
			}

			return op.Wait()
		}

		refresh := func(source string) error {
			return refreshInto(client, source)
		}

		holds := func(data []byte) {
			req.True(s.issue587VolumeHolds(data))
			names, err := client.GetStoragePoolVolumeSnapshotNames(issue525Pool, "custom", "v")
			req.NoError(err)
			req.Equal([]string{"snap0", "snap1"}, names)
		}

		req.EqualError(refresh("v"), `Custom volume "v" can't be refreshed from itself`)
		holds(current)

		// Volume "v" of a project without volumes of its own is the same volume, that of a project with its own is another one.
		for _, name := range []string{"shares-volumes", "own-volumes"} {
			config := map[string]string{"features.storage.volumes": strconv.FormatBool(name == "own-volumes"), "features.images": "false", "features.profiles": "false"}
			req.NoError(client.CreateProject(api.ProjectsPost{Name: name, ProjectPut: api.ProjectPut{Config: config}}))
		}

		req.EqualError(refreshInto(client.UseProject("shares-volumes"), "v"), `Custom volume "v" can't be refreshed from itself`)
		holds(current)
		// The first refresh creates the volume, the second one writes into it.
		copied := internalUtil.VarPath("storage-pools", issue525Pool, "custom", "own-volumes_v", "root.img")
		req.NoError(refreshInto(client.UseProject("own-volumes"), "v"))
		req.NoError(os.WriteFile(copied, other, 0o600))
		req.NoError(refreshInto(client.UseProject("own-volumes"), "v"))
		content, err := os.ReadFile(copied)
		req.NoError(err)
		req.True(bytes.Equal(current, content))
		holds(current)
		req.NoError(refresh("w/snap0"))
		holds(other)
		req.NoError(refresh("v/snap0"))
		holds(old)
	})
}
