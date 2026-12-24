package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/suite"

	"github.com/lxc/incus/v7/internal/rsync"
	"github.com/lxc/incus/v7/internal/server/db"
	dbCluster "github.com/lxc/incus/v7/internal/server/db/cluster"
	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/project"
	"github.com/lxc/incus/v7/internal/server/response"
	storagePools "github.com/lxc/incus/v7/internal/server/storage"
	"github.com/lxc/incus/v7/internal/server/storage/drivers"
	internalUtil "github.com/lxc/incus/v7/internal/util"
	"github.com/lxc/incus/v7/shared/api"
)

type refreshIntegritySuite struct {
	daemonTestSuite
}

func TestRefreshIntegrity(t *testing.T) {
	suite.Run(t, &refreshIntegritySuite{})
}

func (s *refreshIntegritySuite) dirPool(name string) int64 {
	path := internalUtil.VarPath("storage-pools", name)
	for _, dir := range []string{"containers", "containers-snapshots", "custom", "custom-snapshots"} {
		s.Require().NoError(os.MkdirAll(filepath.Join(path, dir), 0o711))
	}

	id, err := dbStoragePoolCreateAndUpdateCache(context.Background(), s.d.State(), name, "", "dir", map[string]string{"source": path})
	s.Require().NoError(err)
	return id
}

func (s *refreshIntegritySuite) write(path string, data []byte) {
	s.Require().NoError(os.MkdirAll(filepath.Dir(path), 0o711))
	s.Require().NoError(os.WriteFile(path, data, 0o600))
}

func (s *refreshIntegritySuite) data(path string, expected []byte) {
	data, err := os.ReadFile(path)
	s.Require().NoError(err)
	s.Require().Equal(expected, data)
}

func refreshIntegrityRoot(pool, name string) string {
	return filepath.Join(drivers.GetVolumeMountPath(pool, drivers.VolumeTypeContainer, project.Instance(api.ProjectDefaultName, name)), "rootfs", "marker")
}

func refreshIntegrityDisk(name string) deviceConfig.Device {
	return deviceConfig.Device{"type": "disk", "path": "/mnt", "pool": "dpool", "source": name, "dependent": "true"}
}

func refreshIntegrityCustomPath(name string) string {
	return filepath.Join(drivers.GetVolumeMountPath("dpool", drivers.VolumeTypeCustom, project.StorageVolume(api.ProjectDefaultName, name)), "marker")
}

func (s *refreshIntegritySuite) customVolume(poolID int64, name string, marker byte, snapshot bool) {
	config := map[string]string{"dependent": "true"}
	err := s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		if snapshot {
			_, err := tx.CreateStorageVolumeSnapshot(ctx, api.ProjectDefaultName, name, "", db.StoragePoolVolumeTypeCustom, poolID, config, time.Unix(1700000000, 0).UTC(), time.Time{})
			return err
		}

		_, err := tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, name, "", db.StoragePoolVolumeTypeCustom, poolID, config, db.StoragePoolVolumeContentTypeFS, time.Unix(1700000000, 0).UTC())
		return err
	})
	s.Require().NoError(err)
	s.write(refreshIntegrityCustomPath(name), []byte{marker})
}

func (s *refreshIntegritySuite) container(name, pool string, poolID int64, volume string) instance.Instance {
	st := s.d.State()
	root := deviceConfig.Device{"type": "disk", "path": "/", "pool": pool}
	inst, op, _, err := instance.CreateInternal(st, db.InstanceArgs{Type: instancetype.Container, Name: name, Project: api.ProjectDefaultName, Devices: deviceConfig.Devices{"root": root}}, nil, true, true, false)
	s.Require().NoError(err)
	op.Done(nil)

	err = st.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		_, err := tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, name, "", db.StoragePoolVolumeTypeContainer, poolID, map[string]string{}, db.StoragePoolVolumeContentTypeFS, time.Now().UTC())
		if err != nil {
			return err
		}

		devices, err := dbCluster.APIToDevices(map[string]map[string]string{"root": root, "data": refreshIntegrityDisk(volume)})
		if err != nil {
			return err
		}

		return dbCluster.UpdateInstanceDevices(ctx, tx.Tx(), int64(inst.ID()), devices)
	})
	s.Require().NoError(err)
	s.write(refreshIntegrityRoot(pool, name), []byte("root "+name))

	// The instance's directories link to its volumes, as its creation leaves them.
	snapshotsPath := internalUtil.VarPath("storage-pools", pool, "containers-snapshots", name)
	s.Require().NoError(os.MkdirAll(snapshotsPath, 0o711))
	s.Require().NoError(os.MkdirAll(internalUtil.VarPath("containers"), 0o711))
	s.Require().NoError(os.MkdirAll(internalUtil.VarPath("snapshots"), 0o711))
	s.Require().NoError(os.Symlink(filepath.Dir(filepath.Dir(refreshIntegrityRoot(pool, name))), internalUtil.VarPath("containers", name)))
	s.Require().NoError(os.Symlink(snapshotsPath, internalUtil.VarPath("snapshots", name)))

	inst, err = instance.LoadByProjectAndName(st, api.ProjectDefaultName, name)
	s.Require().NoError(err)
	return inst
}

func (s *refreshIntegritySuite) snapshot(inst instance.Instance, pool string, poolID int64, name string) instance.Instance {
	fullName := inst.Name() + "/" + name
	created := time.Unix(1700000000, 0).UTC()
	_, op, _, err := instance.CreateInternal(s.d.State(), db.InstanceArgs{
		Type: instancetype.Container, Name: fullName, Project: api.ProjectDefaultName,
		Snapshot: true, Devices: inst.LocalDevices().Clone(), CreationDate: created,
	}, nil, true, true, true)
	s.Require().NoError(err)
	op.Done(nil)

	err = s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		_, err := tx.CreateStorageVolumeSnapshot(ctx, api.ProjectDefaultName, fullName, "", db.StoragePoolVolumeTypeContainer, poolID, map[string]string{}, created, time.Time{})
		return err
	})
	s.Require().NoError(err)
	s.write(refreshIntegrityRoot(pool, fullName), []byte("snapshot "+fullName))
	snap, err := instance.LoadByProjectAndName(s.d.State(), api.ProjectDefaultName, fullName)
	s.Require().NoError(err)
	return snap
}

// The stand-in copies local paths and uses the migration socket only to pass the source path.
func (s *refreshIntegritySuite) realStorage() func() {
	previousMode := s.d.os.MockMode
	previousWrapper := rsync.RunWrapper
	s.d.os.MockMode = false
	rsync.RunWrapper = func(cmd *exec.Cmd, source, destination string) (func(), error) {
		cmd.Path = "/bin/sh"
		cmd.Err = nil
		if source != "" && destination == "" {
			var address string
			for _, field := range strings.Fields(cmd.Args[len(cmd.Args)-1]) {
				if strings.HasPrefix(field, "@incusd/") {
					address = field
				}
			}

			conn, err := net.Dial("unix", address)
			if err != nil {
				return nil, err
			}

			go func() {
				defer func() { _ = conn.Close() }()
				_, _ = fmt.Fprintln(conn, source)
				_ = conn.(*net.UnixConn).CloseWrite()
				_, _ = io.Copy(io.Discard, conn)
			}()

			cmd.Args = []string{"sh", "-c", "exit 0"}
		} else if source == "" {
			cmd.Args = []string{"sh", "-c", "IFS= read -r source && cp -a \"$source\"/. \"$1\"/", "refresh-rsync", destination}
		} else {
			cmd.Args = []string{"sh", "-c", "mkdir -p \"$2\" && cp -a \"$1\"/. \"$2\"/", "refresh-rsync", source, destination}
		}

		return func() {}, nil
	}

	return func() {
		s.d.os.MockMode = previousMode
		rsync.RunWrapper = previousWrapper
	}
}

func (s *refreshIntegritySuite) prepare(crossPool, targetVolume bool) (instance.Instance, instance.Instance, int64) {
	rootID := s.dirPool("rpool")
	dataID := s.dirPool("dpool")
	sourcePool := "rpool"
	sourceID := rootID
	if crossPool {
		sourcePool = "sourcepool"
		sourceID = s.dirPool(sourcePool)
	}

	s.customVolume(dataID, "srcvol", 'S', false)
	s.customVolume(dataID, "srcvol/s1", 'T', true)
	if targetVolume {
		s.customVolume(dataID, "dstvol", 'D', false)
	}

	source := s.container("src", sourcePool, sourceID, "srcvol")
	s.snapshot(source, sourcePool, sourceID, "s1")
	target := s.container("v2", "rpool", rootID, "dstvol")
	return source, target, rootID
}

func (s *refreshIntegritySuite) refresh(source, target instance.Instance, instanceOnly bool) error {
	_, err := instanceCreateAsCopy(s.d.State(), instanceCreateAsCopyOpts{
		sourceInstance: source,
		targetInstance: db.InstanceArgs{Name: target.Name(), Project: api.ProjectDefaultName, Type: instancetype.Container, Devices: target.LocalDevices()},
		refresh:        true, instanceOnly: instanceOnly,
	}, &operations.Operation{})
	return err
}

func (s *refreshIntegritySuite) rootSnapshot(name string, present bool) {
	_, err := instance.LoadByProjectAndName(s.d.State(), api.ProjectDefaultName, name)
	if present {
		s.Require().NoError(err)
	} else {
		s.Require().True(response.IsNotFoundError(err), "%v", err)
	}

	pool, err := storagePools.LoadByName(s.d.State(), "rpool")
	s.Require().NoError(err)
	_, err = storagePools.VolumeDBGet(pool, api.ProjectDefaultName, name, drivers.VolumeTypeContainer)
	if present {
		s.Require().NoError(err)
		_, err = os.Stat(refreshIntegrityRoot("rpool", name))
		s.Require().NoError(err)
	} else {
		s.Require().True(response.IsNotFoundError(err), "%v", err)
		_, err = os.Stat(filepath.Dir(filepath.Dir(refreshIntegrityRoot("rpool", name))))
		s.Require().ErrorIs(err, os.ErrNotExist)
	}
}

type refreshIntegrityFailure struct {
	instance.Instance
	running        bool
	templateError  bool
	templateErrors *int
	backupErrors   *int
}

func (i *refreshIntegrityFailure) IsRunning() bool {
	return i.running || i.Instance.IsRunning()
}

func (i *refreshIntegrityFailure) DeferTemplateApply(trigger instance.TemplateTrigger) error {
	if i.templateErrors != nil && *i.templateErrors > 0 {
		(*i.templateErrors)--
		return errors.New("injected template failure")
	}

	if i.templateError {
		return errors.New("injected template failure")
	}

	return i.Instance.DeferTemplateApply(trigger)
}

func (i *refreshIntegrityFailure) UpdateBackupFile() error {
	if i.backupErrors != nil && *i.backupErrors > 0 {
		(*i.backupErrors)--
		return errors.New("injected backup failure")
	}

	return i.Instance.UpdateBackupFile()
}

func (s *refreshIntegritySuite) TestPreflightPreservesTarget() {
	for _, name := range []string{"running", "running_instance_only", "missing_source_snapshot"} {
		s.Run(name, func() {
			s.TearDownTest()
			s.SetupTest()
			source, target, rootID := s.prepare(false, true)
			s.snapshot(target, "rpool", rootID, "target-only")

			// The target-only snapshot holds its dependent volume's snapshot, as a refresh deletes both.
			var dataID int64
			err := s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
				var err error
				dataID, err = tx.GetStoragePoolID(ctx, "dpool")
				return err
			})
			s.Require().NoError(err)
			s.customVolume(dataID, "dstvol/target-only", 'X', true)
			var restoreLoad func()
			if name == "missing_source_snapshot" {
				source, err = instance.LoadByProjectAndName(s.d.State(), api.ProjectDefaultName, "src/s1")
				s.Require().NoError(err)
			} else {
				s.container("other", "rpool", rootID, "dstvol")
				restoreLoad = bug123WrapLoad("other", func(inst instance.Instance) instance.Instance {
					return &refreshIntegrityFailure{Instance: inst, running: true}
				})
				defer restoreLoad()
			}

			restore := s.realStorage()
			defer restore()
			if name == "missing_source_snapshot" {
				pool, err := storagePools.LoadByName(s.d.State(), "dpool")
				s.Require().NoError(err)
				s.Require().NoError(storagePools.VolumeDBDelete(pool, api.ProjectDefaultName, "srcvol/s1", drivers.VolumeTypeCustom))
			}

			err = s.refresh(source, target, name != "running")
			if name == "missing_source_snapshot" {
				s.Require().ErrorContains(err, "Failed generating volume refresh config")
			} else {
				s.Require().ErrorContains(err, "while it is used by running instance")
			}

			s.rootSnapshot("v2/target-only", true)
			s.data(refreshIntegrityRoot("rpool", "v2/target-only"), []byte("snapshot v2/target-only"))
			s.data(refreshIntegrityRoot("rpool", "v2"), []byte("root v2"))
			s.data(refreshIntegrityCustomPath("dstvol"), []byte{'D'})
		})
	}
}

func (s *refreshIntegritySuite) TestRefreshCleanupAndCommit() {
	for _, name := range []string{"dependent_failure", "template_failure", "backup_failure", "success", "cross_pool_retry", "cross_pool_receiver_tail", "missing_target_dependent"} {
		s.Run(name, func() {
			s.TearDownTest()
			s.SetupTest()
			crossPool := name == "cross_pool_retry" || name == "cross_pool_receiver_tail" || name == "missing_target_dependent"
			source, target, _ := s.prepare(crossPool, name != "missing_target_dependent")
			backupErrors := 0
			if name == "backup_failure" {
				backupErrors = 1
			}

			templateErrors := 0
			if name == "cross_pool_retry" {
				templateErrors = 1
			}

			restoreLoad := bug123WrapLoad("v2", func(inst instance.Instance) instance.Instance {
				return &refreshIntegrityFailure{Instance: inst, templateError: name == "template_failure", templateErrors: &templateErrors, backupErrors: &backupErrors}
			})
			defer restoreLoad()

			if name == "dependent_failure" {
				// The target's dependent volume can't be written.
				dstPath := filepath.Dir(refreshIntegrityCustomPath("dstvol"))
				s.Require().NoError(os.RemoveAll(dstPath))
				s.write(dstPath, []byte("blocked"))
			}

			if name == "cross_pool_receiver_tail" {
				// The receiver fails creating the instance symlink, after receiving the root volume.
				s.Require().NoError(os.Remove(internalUtil.VarPath("containers", "v2")))
				s.write(filepath.Join(internalUtil.VarPath("containers", "v2"), "obstruction"), []byte("keep"))
			}

			restore := s.realStorage()
			defer restore()
			err := s.refresh(source, target, false)
			// Data and records first, then the error text.
			switch name {
			case "dependent_failure":
				s.rootSnapshot("v2/s1", false)
				s.Require().ErrorContains(err, `Failed refreshing dependent volume "dstvol" of instance "v2" after refreshing the root volume, that volume may be partially refreshed: `)
			case "cross_pool_receiver_tail":
				s.rootSnapshot("v2/s1", false)
				s.Require().ErrorContains(err, "Create instance volume from copy failed, dependent volumes may already be refreshed: ")
				s.Require().ErrorContains(err, "Failed to remove symlink")
			default:
				s.rootSnapshot("v2/s1", true)
				s.data(refreshIntegrityRoot("rpool", "v2/s1"), []byte("snapshot src/s1"))
				s.data(refreshIntegrityCustomPath("dstvol"), []byte{'S'})
				s.data(refreshIntegrityCustomPath("dstvol/s1"), []byte{'T'})
				if name == "success" || name == "missing_target_dependent" {
					s.Require().NoError(err)
				} else {
					s.Require().ErrorContains(err, "Failed completing the refresh of instance \"v2\" after refreshing its volumes")
				}
			}

			s.data(refreshIntegrityRoot("rpool", "v2"), []byte("root src"))
			if name == "cross_pool_retry" {
				s.Require().NoError(s.refresh(source, target, false))
				s.rootSnapshot("v2/s1", true)
				pool, err := storagePools.LoadByName(s.d.State(), "dpool")
				s.Require().NoError(err)
				snaps, err := storagePools.VolumeDBSnapshotsGet(pool, api.ProjectDefaultName, "dstvol", drivers.VolumeTypeCustom)
				s.Require().NoError(err)
				s.Require().Len(snaps, 1)
				s.Require().Equal("dstvol/s1", snaps[0].Name)
				s.data(refreshIntegrityCustomPath("dstvol/s1"), []byte{'T'})
			}
		})
	}
}

func (s *refreshIntegritySuite) TestCopyFailureDeletesInstance() {
	source, _, _ := s.prepare(false, true)

	// The copy's dependent volume can't be written.
	s.write(filepath.Dir(refreshIntegrityCustomPath("copyvol")), []byte("blocked"))
	restore := s.realStorage()
	defer restore()

	_, err := instanceCreateAsCopy(s.d.State(), instanceCreateAsCopyOpts{
		sourceInstance: source, instanceOnly: true,
		targetInstance: db.InstanceArgs{
			Name: "copy", Project: api.ProjectDefaultName, Type: instancetype.Container,
			Devices: deviceConfig.Devices{"root": {"type": "disk", "path": "/", "pool": "rpool"}, "data": refreshIntegrityDisk("copyvol")},
		},
	}, &operations.Operation{})
	s.Require().Error(err)

	_, err = instance.LoadByProjectAndName(s.d.State(), api.ProjectDefaultName, "copy")
	s.Require().True(response.IsNotFoundError(err), "%v", err)
	pool, err := storagePools.LoadByName(s.d.State(), "rpool")
	s.Require().NoError(err)
	_, err = storagePools.VolumeDBGet(pool, api.ProjectDefaultName, "copy", drivers.VolumeTypeContainer)
	s.Require().True(response.IsNotFoundError(err), "%v", err)
}

// TestSnapshotUsesTargetProfiles checks the snapshots of a refresh with the profiles of the target, as they're loaded with later.
func (s *refreshIntegritySuite) TestSnapshotUsesTargetProfiles() {
	source, target, _ := s.prepare(false, true)
	err := s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		id, err := dbCluster.GetProjectID(ctx, tx.Tx(), api.ProjectDefaultName)
		if err != nil {
			return err
		}

		err = dbCluster.CreateProjectConfig(ctx, tx.Tx(), id, map[string]string{"restricted": "true", "restricted.snapshots": "allow", "restricted.containers.privilege": "isolated"})
		if err != nil {
			return err
		}

		id, err = dbCluster.CreateProfile(ctx, tx.Tx(), dbCluster.Profile{Project: api.ProjectDefaultName, Name: "isolated"})
		if err != nil {
			return err
		}

		err = dbCluster.CreateProfileConfig(ctx, tx.Tx(), id, map[string]string{"security.idmap.isolated": "true"})
		if err != nil {
			return err
		}

		return dbCluster.UpdateInstanceProfiles(ctx, tx.Tx(), target.ID(), api.ProjectDefaultName, []string{"isolated"})
	})
	s.Require().NoError(err)

	target, err = instance.LoadByProjectAndName(s.d.State(), api.ProjectDefaultName, "v2")
	s.Require().NoError(err)

	restore := s.realStorage()
	defer restore()
	s.Require().NoError(s.refresh(source, target, false))
	s.rootSnapshot("v2/s1", true)
}

// TestForbiddenSnapshotPreservesTarget checks that a refresh whose snapshots the project forbids deletes nothing.
func (s *refreshIntegritySuite) TestForbiddenSnapshotPreservesTarget() {
	for name, config := range map[string]map[string]string{
		"snapshots blocked":       {"restricted": "true"},
		"snapshot with a bad key": {"restricted": "true", "restricted.snapshots": "allow"},
	} {
		s.Run(name, func() {
			s.TearDownTest()
			s.SetupTest()
			source, target, rootID := s.prepare(false, true)
			s.snapshot(target, "rpool", rootID, "target-only")

			err := s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
				dataID, err := tx.GetStoragePoolID(ctx, "dpool")
				if err != nil {
					return err
				}

				_, err = tx.CreateStorageVolumeSnapshot(ctx, api.ProjectDefaultName, "dstvol/target-only", "", db.StoragePoolVolumeTypeCustom, dataID, map[string]string{"dependent": "true"}, time.Unix(1700000000, 0).UTC(), time.Time{})
				if err != nil {
					return err
				}

				_, err = tx.Tx().ExecContext(ctx, "INSERT INTO instances_snapshots_config (instance_snapshot_id, key, value) SELECT id, 'security.nesting', 'true' FROM instances_snapshots WHERE instance_id = ? AND name = 's1'", source.ID())
				if err != nil {
					return err
				}

				id, err := dbCluster.GetProjectID(ctx, tx.Tx(), api.ProjectDefaultName)
				if err != nil {
					return err
				}

				return dbCluster.CreateProjectConfig(ctx, tx.Tx(), id, config)
			})
			s.Require().NoError(err)

			source, err = instance.LoadByProjectAndName(s.d.State(), api.ProjectDefaultName, "src")
			s.Require().NoError(err)
			target, err = instance.LoadByProjectAndName(s.d.State(), api.ProjectDefaultName, "v2")
			s.Require().NoError(err)

			restore := s.realStorage()
			defer restore()
			err = s.refresh(source, target, false)
			if config["restricted.snapshots"] == "" {
				s.Require().ErrorContains(err, "napshot")
			} else {
				s.Require().ErrorContains(err, "Container nesting is forbidden")
			}

			s.rootSnapshot("v2/target-only", true)
			s.data(refreshIntegrityRoot("rpool", "v2/target-only"), []byte("snapshot v2/target-only"))
			s.data(refreshIntegrityRoot("rpool", "v2"), []byte("root v2"))
		})
	}
}
