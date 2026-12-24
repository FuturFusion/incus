//go:build linux

package drivers

import (
	"context"
	"errors"
	"io"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/lxc/incus/v7/internal/migration"
	"github.com/lxc/incus/v7/internal/rsync"
	"github.com/lxc/incus/v7/internal/server/auth"
	"github.com/lxc/incus/v7/internal/server/db"
	dbCluster "github.com/lxc/incus/v7/internal/server/db/cluster"
	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/internal/server/events"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/project"
	"github.com/lxc/incus/v7/internal/server/state"
	storagePools "github.com/lxc/incus/v7/internal/server/storage"
	storageDrivers "github.com/lxc/incus/v7/internal/server/storage/drivers"
	"github.com/lxc/incus/v7/internal/server/storage/memorypipe"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/logger"
	"github.com/lxc/incus/v7/shared/osarch"
)

var errIssue444AckLost = errors.New("issue444 success response lost")

// issue444Receive describes one receive into an instance on two real dir pools.
type issue444Receive struct {
	lxc         bool
	sameName    bool                            // A same-name cluster move into the existing record, else a new record.
	storagePool string                          // The receive's StoragePool argument.
	rootDevices deviceConfig.Devices            // The receiving instance's local devices.
	profiles    map[string]deviceConfig.Devices // Devices of the profiles, by profile name; the instance uses "default".
	snapshot    *migration.Snapshot             // An offered snapshot, if any.
	failAck     bool                            // Fail the final success acknowledgement.
	beforeAck   func(t *testing.T, s *state.State)
}

// issue444Volumes returns the members holding a record of the volume name on the pool, "" for a pool-wide one.
func issue444Volumes(t *testing.T, s *state.State, pool string, volumeType int, name string) []string {
	t.Helper()

	locations := []string{}
	err := s.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		poolID, err := tx.GetStoragePoolID(ctx, pool)
		if err != nil {
			return err
		}

		projectName := api.ProjectDefaultName
		volumes, err := tx.GetStoragePoolVolumes(ctx, poolID, false, db.StorageVolumeFilter{Type: &volumeType, Project: &projectName, Name: &name})
		if err != nil {
			return err
		}

		for _, volume := range volumes {
			locations = append(locations, volume.Location)
		}

		return nil
	})
	require.NoError(t, err)

	return locations
}

// issue444Run runs one real MigrateReceive of the instance "vm1" and returns its state and error.
func issue444Run(t *testing.T, row issue444Receive) (*state.State, error) {
	t.Helper()

	t.Setenv("INCUS_DIR", t.TempDir())
	s, cleanup := state.NewTestState(t)
	t.Cleanup(cleanup)
	s.Events = events.NewServer(false, false, nil)
	s.OS.Architectures = []int{osarch.ARCH_64BIT_INTEL_X86}
	s.ServerClustered = row.sameName
	s.ServerName = "none"
	authorizer, err := auth.LoadAuthorizer(context.Background(), auth.DriverAllow, logger.Log, nil)
	require.NoError(t, err)
	s.Authorizer = authorizer

	previousRemoteDrivers := db.StorageRemoteDriverNames
	db.StorageRemoteDriverNames = func() []string { return []string{"ceph"} }
	t.Cleanup(func() { db.StorageRemoteDriverNames = previousRemoteDrivers })

	previousWrapper := rsync.RunWrapper
	rsync.RunWrapper = func(cmd *exec.Cmd, _, _ string) (func(), error) {
		cmd.Path = "/bin/sh"
		cmd.Args = []string{"sh", "-c", "cat > /dev/null"}
		cmd.Err = nil
		return func() {}, nil
	}

	t.Cleanup(func() { rsync.RunWrapper = previousWrapper })

	instType := instancetype.VM
	volType := storageDrivers.VolumeTypeVM
	dbVolType := db.StoragePoolVolumeTypeVM
	dbContent := db.StoragePoolVolumeContentTypeBlock
	if row.lxc {
		instType = instancetype.Container
		volType = storageDrivers.VolumeTypeContainer
		dbVolType = db.StoragePoolVolumeTypeContainer
		dbContent = db.StoragePoolVolumeContentTypeFS
	}

	// A same-name move receives into the source member's record, a copy into its own new record.
	owner := "none"
	if row.sameName {
		owner = "m1"
	}

	var instID int64
	err = s.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		memberID, err := tx.CreateNode("m1", "192.0.2.1:8443")
		if err != nil {
			return err
		}

		poolIDs := map[string]int64{}
		for _, name := range []string{"pool1", "pool2"} {
			poolIDs[name], err = tx.CreateStoragePool(ctx, name, "", "dir", nil)
			if err != nil {
				return err
			}

			err = tx.StoragePoolCreated(name)
			if err != nil {
				return err
			}
		}

		for name, devices := range row.profiles {
			var profileID int64
			if name == "default" {
				profile, err := dbCluster.GetProfile(ctx, tx.Tx(), api.ProjectDefaultName, name)
				if err != nil {
					return err
				}

				profileID = int64(profile.ID)
			} else {
				profileID, err = dbCluster.CreateProfile(ctx, tx.Tx(), dbCluster.Profile{Project: api.ProjectDefaultName, Name: name})
				if err != nil {
					return err
				}
			}

			dbDevices, err := dbCluster.APIToDevices(devices.CloneNative())
			if err != nil {
				return err
			}

			err = dbCluster.UpdateProfileDevices(ctx, tx.Tx(), profileID, dbDevices)
			if err != nil {
				return err
			}
		}

		// The source member's root volume on pool1.
		if row.sameName {
			rootID, err := tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, "vm1", "", dbVolType, poolIDs["pool1"], nil, dbContent, time.Now())
			if err != nil {
				return err
			}

			_, err = tx.Tx().ExecContext(ctx, "UPDATE storage_volumes SET node_id = ? WHERE id = ?", memberID, rootID)
			if err != nil {
				return err
			}
		}

		dbDevices, err := dbCluster.APIToDevices(row.rootDevices.CloneNative())
		if err != nil {
			return err
		}

		instID, err = dbCluster.CreateInstance(ctx, tx.Tx(), dbCluster.Instance{Project: api.ProjectDefaultName, Name: "vm1", Node: owner, Type: instType, Architecture: osarch.ARCH_64BIT_INTEL_X86, CreationDate: time.Now()})
		if err != nil {
			return err
		}

		err = dbCluster.UpdateInstanceProfiles(ctx, tx.Tx(), int(instID), api.ProjectDefaultName, []string{"default"})
		if err != nil {
			return err
		}

		return dbCluster.CreateInstanceDevices(ctx, tx.Tx(), instID, dbDevices)
	})
	require.NoError(t, err)

	var profiles []api.Profile
	err = s.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		profiles, err = tx.GetProfiles(ctx, api.ProjectDefaultName, []string{"default"})
		return err
	})
	require.NoError(t, err)

	s.OS.MockMode = false
	for _, pool := range []string{"pool1", "pool2"} {
		require.NoError(t, os.MkdirAll(filepath.Dir(storageDrivers.GetVolumeMountPath(pool, volType, project.Instance(api.ProjectDefaultName, "vm1"))), 0o711))
		require.NoError(t, os.MkdirAll(storageDrivers.GetVolumeTypeSnapshotsDir(pool, volType), 0o711))
	}

	for _, snapshot := range []bool{false, true} {
		require.NoError(t, os.MkdirAll(filepath.Dir(storagePools.InstancePath(instType, api.ProjectDefaultName, "vm1", snapshot)), 0o711))
	}

	config := map[string]string{"volatile.apply_template": "copy"}
	base := common{
		state:           s,
		id:              int(instID),
		name:            "vm1",
		node:            owner,
		project:         api.Project{Name: api.ProjectDefaultName},
		dbType:          instType,
		architecture:    osarch.ARCH_64BIT_INTEL_X86,
		localConfig:     config,
		expandedConfig:  config,
		localDevices:    row.rootDevices,
		expandedDevices: db.ExpandInstanceDevices(row.rootDevices, profiles),
		profiles:        profiles,
		logger:          logger.AddContext(logger.Ctx{"instance": "vm1"}),
		op:              &operations.Operation{},
	}

	// A new record's pool comes from its root device, as the receiving handler loads it.
	if !row.sameName {
		_, rootDevice, _ := issue444RootKey(base.expandedDevices)
		base.storagePool, err = storagePools.LoadByName(s, rootDevice["pool"])
		require.NoError(t, err)
	}

	var inst instance.Instance = &qemu{common: base}
	if row.lxc {
		inst = &lxc{common: base}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	// The source sends an rsync stream per volume, snapshots first, followed by the block data of a VM.
	srcConn, dstConn := memorypipe.NewPipePair(ctx)
	senderDone := make(chan error, 1)
	go func() {
		copies := 1
		if row.snapshot != nil {
			copies = 2
		}

		var sendErr error
		for range copies {
			sendErr = srcConn.Close()
			if sendErr == nil {
				_, sendErr = io.Copy(io.Discard, srcConn)
			}

			if sendErr == nil && !row.lxc {
				_, sendErr = srcConn.Write(make([]byte, 8192))
				if sendErr == nil {
					sendErr = srcConn.Close()
				}
			}

			if sendErr != nil {
				break
			}
		}

		senderDone <- sendErr
	}()

	release := make(chan struct{})
	closeRelease := func() {
		select {
		case <-release:
		default:
			close(release)
		}
	}

	controlDone := make(chan struct{})
	args := instance.MigrateReceiveArgs{
		AllowDependentVolumes: true,
		MigrateArgs: instance.MigrateArgs{
			ControlSend: func(message proto.Message) error {
				switch message := message.(type) {
				case *migration.MigrationHeader:
					return nil
				case *migration.MigrationControl:
					if !message.GetSuccess() {
						return nil
					}

					if row.beforeAck != nil {
						row.beforeAck(t, s)
					}

					if row.failAck {
						return errIssue444AckLost
					}

					closeRelease()
					return nil
				default:
					return errors.New("Unexpected migration control message")
				}
			},
			ControlReceive: func(message proto.Message, handshake bool) error {
				if handshake {
					offer, ok := message.(*migration.MigrationHeader)
					if !ok {
						return errors.New("Unexpected migration handshake message")
					}

					offer.Fs = migration.MigrationFSType_BLOCK_AND_RSYNC.Enum()
					if row.lxc {
						offer.Fs = migration.MigrationFSType_RSYNC.Enum()
					}

					if row.snapshot != nil {
						offer.Snapshots = []*migration.Snapshot{row.snapshot}
						offer.SnapshotNames = []string{row.snapshot.GetName()}
					}

					return nil
				}

				defer close(controlDone)

				select {
				case <-release:
				case <-ctx.Done():
				}

				return errors.New("issue444 control closed")
			},
			FilesystemConn: func(context.Context) (io.ReadWriteCloser, error) { return dstConn, nil },
			Disconnect:     func() {},
			Snapshots:      row.snapshot != nil,
			StoragePool:    row.storagePool,
		},
	}

	if row.sameName {
		args.ClusterMoveSourceName = "vm1"
	}

	receiveErr := inst.MigrateReceive(args)
	closeRelease()

	if row.profiles != nil {
		assert.Equal(t, row.profiles["default"].CloneNative(), deviceConfig.NewDevices(profiles[0].Devices).CloneNative(), "Parent profile devices in memory")
	}

	select {
	case err := <-senderDone:
		assert.NoError(t, err)
	case <-time.After(30 * time.Second):
		t.Fatal("Source side did not finish")
	}

	select {
	case <-controlDone:
	case <-time.After(30 * time.Second):
		t.Fatal("Control receiver did not finish")
	}

	return s, receiveErr
}

// issue444RootKey returns the root disk device of the devices.
func issue444RootKey(devices deviceConfig.Devices) (string, map[string]string, error) {
	for name, device := range devices {
		if device["type"] == "disk" && device["path"] == "/" {
			return name, device, nil
		}
	}

	return "", nil, errors.New("No root disk device")
}

// TestIssue444ReceivePoolOverride checks that a same-name move receives into the requested pool.
func TestIssue444ReceivePoolOverride(t *testing.T) {
	if os.Geteuid() != 0 {
		t.Skip("Mounting requires root")
	}

	rows := []struct {
		name        string
		lxc         bool
		storagePool string
		target      string
	}{
		{name: "lxc-override", lxc: true, storagePool: "pool2", target: "pool2"},
		{name: "qemu-override", storagePool: "pool2", target: "pool2"},
		{name: "lxc-no-override", lxc: true, target: "pool1"},
	}

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			s, err := issue444Run(t, issue444Receive{
				lxc:         row.lxc,
				sameName:    true,
				storagePool: row.storagePool,
				rootDevices: deviceConfig.Devices{"root": {"type": "disk", "path": "/", "pool": "pool1"}},
			})
			require.NoError(t, err)

			volType := db.StoragePoolVolumeTypeVM
			storageType := storageDrivers.VolumeTypeVM
			if row.lxc {
				volType = db.StoragePoolVolumeTypeContainer
				storageType = storageDrivers.VolumeTypeContainer
			}

			pool1 := []string{"m1"}
			pool2 := []string{}
			if row.target == "pool1" {
				pool1 = append(pool1, "none")
			} else {
				pool2 = append(pool2, "none")
			}

			assert.ElementsMatch(t, pool1, issue444Volumes(t, s, "pool1", volType, "vm1"), "pool1 records")
			assert.ElementsMatch(t, pool2, issue444Volumes(t, s, "pool2", volType, "vm1"), "pool2 records")
			assert.DirExists(t, storageDrivers.GetVolumeMountPath(row.target, storageType, project.Instance(api.ProjectDefaultName, "vm1")))
		})
	}
}

// TestIssue444LxcReceiveStoragePoolLateFailure checks that a container's failed storage move removes what it received into the requested pool.
func TestIssue444LxcReceiveStoragePoolLateFailure(t *testing.T) {
	if os.Geteuid() != 0 {
		t.Skip("Mounting requires root")
	}

	volPath := ""
	observed := []string{}
	s, err := issue444Run(t, issue444Receive{
		lxc:         true,
		sameName:    true,
		storagePool: "pool2",
		rootDevices: deviceConfig.Devices{"root": {"type": "disk", "path": "/", "pool": "pool1"}},
		failAck:     true,
		beforeAck: func(t *testing.T, s *state.State) {
			observed = issue444Volumes(t, s, "pool2", db.StoragePoolVolumeTypeContainer, "vm1")
			volPath = storageDrivers.GetVolumeMountPath("pool2", storageDrivers.VolumeTypeContainer, project.Instance(api.ProjectDefaultName, "vm1"))
			assert.DirExists(t, volPath)
		},
	})
	require.ErrorIs(t, err, errIssue444AckLost)

	assert.Equal(t, []string{"none"}, observed, "Received into pool2")
	assert.Empty(t, issue444Volumes(t, s, "pool2", db.StoragePoolVolumeTypeContainer, "vm1"), "pool2 records after the failure")
	assert.Equal(t, []string{"m1"}, issue444Volumes(t, s, "pool1", db.StoragePoolVolumeTypeContainer, "vm1"), "pool1 records after the failure")
	if volPath != "" {
		assert.NoDirExists(t, volPath)
	}
}

// issue442Snapshot returns an offered snapshot of the profiles, with local devices; only VM offers carry a size.
func issue442Snapshot(vm bool, profiles []string, devices map[string]map[string]string) *migration.Snapshot {
	snapshot := &migration.Snapshot{
		Name:         new("snap0"),
		Profiles:     profiles,
		Architecture: new(int32(osarch.ARCH_64BIT_INTEL_X86)),
		Stateful:     new(false),
		Ephemeral:    new(false),
		CreationDate: new(time.Now().Unix()),
		LastUsedDate: new(int64(0)),
		ExpiryDate:   new(int64(0)),
	}

	for name, config := range devices {
		device := &migration.Device{Name: new(name)}
		for key, value := range config {
			device.Config = append(device.Config, &migration.Config{Key: new(key), Value: new(value)})
		}

		snapshot.LocalDevices = append(snapshot.LocalDevices, device)
	}

	if vm {
		migration.SetSnapshotConfigValue(snapshot, "size", "8192")
	}

	return snapshot
}

// TestIssue442ReceiveSnapshotRootPool checks that a received snapshot's root names the pool its volume is received into.
func TestIssue442ReceiveSnapshotRootPool(t *testing.T) {
	if os.Geteuid() != 0 {
		t.Skip("Mounting requires root")
	}

	// The profile's root has a non-literal name; the copy's local root overrides it under that name, as a valid instance must.
	profilePool1 := deviceConfig.Devices{"rootdisk": {"type": "disk", "path": "/", "pool": "pool1", "size": "12GiB"}}
	profilePool2 := deviceConfig.Devices{"rootdisk": {"type": "disk", "path": "/", "pool": "pool2", "size": "12GiB"}}
	parentRoot := deviceConfig.Devices{"rootdisk": {"type": "disk", "path": "/", "pool": "pool2"}}
	rows := []struct {
		name        string
		lxc         bool
		storagePool string
		profiles    map[string]deviceConfig.Devices
		offered     []string
		local       map[string]map[string]string
		want        map[string]string // The snapshot's local root "rootdisk", nil for none.
	}{
		{name: "inherited-mismatch", profiles: map[string]deviceConfig.Devices{"default": profilePool1}, offered: []string{"default"}, want: map[string]string{"type": "disk", "path": "/", "pool": "pool2", "size": "12GiB"}},
		{name: "inherited-match", profiles: map[string]deviceConfig.Devices{"default": profilePool2}, offered: []string{"default"}},
		{name: "local-mismatch", profiles: map[string]deviceConfig.Devices{"default": profilePool1}, offered: []string{"default"}, local: map[string]map[string]string{"rootdisk": {"type": "disk", "path": "/", "pool": "pool1", "size": "5GiB"}}, want: map[string]string{"type": "disk", "path": "/", "pool": "pool2", "size": "5GiB"}},
		{name: "offered-profiles-differ", profiles: map[string]deviceConfig.Devices{"default": profilePool1, "other": {"rootdisk": {"type": "disk", "path": "/", "pool": "pool2", "size": "20GiB"}}}, offered: []string{"other"}, want: map[string]string{"type": "disk", "path": "/", "pool": "pool2", "size": "12GiB"}},
		{name: "lxc-inherited-mismatch", lxc: true, storagePool: "pool2", profiles: map[string]deviceConfig.Devices{"default": profilePool1}, offered: []string{"default"}, want: map[string]string{"type": "disk", "path": "/", "pool": "pool2", "size": "12GiB"}},
		{name: "lxc-offered-profiles-differ", lxc: true, profiles: map[string]deviceConfig.Devices{"default": profilePool1, "other": {"rootdisk": {"type": "disk", "path": "/", "pool": "pool2", "size": "20GiB"}}}, offered: []string{"other"}, want: map[string]string{"type": "disk", "path": "/", "pool": "pool2", "size": "12GiB"}},
	}

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			// Every offered snapshot also has an unrelated local device, which must stay as it is.
			local := map[string]map[string]string{"extra": {"type": "none"}}
			maps.Copy(local, row.local)

			s, err := issue444Run(t, issue444Receive{
				lxc:         row.lxc,
				storagePool: row.storagePool,
				rootDevices: parentRoot.Clone(),
				profiles:    row.profiles,
				snapshot:    issue442Snapshot(!row.lxc, row.offered, local),
			})
			require.NoError(t, err)

			snap, err := instance.LoadByProjectAndName(s, api.ProjectDefaultName, "vm1/snap0")
			require.NoError(t, err)
			assert.Equal(t, map[string]string{"type": "none"}, map[string]string(snap.LocalDevices()["extra"]), "Unrelated local device")

			volType := db.StoragePoolVolumeTypeVM
			if row.lxc {
				volType = db.StoragePoolVolumeTypeContainer
			}

			assert.Equal(t, []string{"none"}, issue444Volumes(t, s, "pool2", volType, "vm1/snap0"), "Snapshot volume record on pool2")

			localKey, localRoot, _ := issue444RootKey(snap.LocalDevices())
			if row.want == nil {
				assert.Empty(t, localKey, "No local root")
			} else {
				assert.Equal(t, "rootdisk", localKey)
				assert.Equal(t, row.want, localRoot)
			}

			_, expandedRoot, err := issue444RootKey(snap.ExpandedDevices())
			require.NoError(t, err)
			assert.Equal(t, "pool2", expandedRoot["pool"], "The snapshot's effective root")

			// The profiles keep their own root devices.
			var profiles []api.Profile
			err = s.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
				profiles, err = tx.GetProfiles(ctx, api.ProjectDefaultName, []string{"default"})
				return err
			})
			require.NoError(t, err)
			assert.Equal(t, row.profiles["default"].CloneNative(), deviceConfig.NewDevices(profiles[0].Devices).CloneNative(), "Parent profile devices in the database")
		})
	}
}
