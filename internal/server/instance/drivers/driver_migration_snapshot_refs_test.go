//go:build linux

package drivers

import (
	"context"
	"encoding/json"
	"errors"
	"io"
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
	backupConfig "github.com/lxc/incus/v7/internal/server/backup/config"
	"github.com/lxc/incus/v7/internal/server/db"
	dbCluster "github.com/lxc/incus/v7/internal/server/db/cluster"
	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/internal/server/events"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	localMigration "github.com/lxc/incus/v7/internal/server/migration"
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

// snapshotRefsRow is one receive of TestMigrationReceiveSnapshotVolumeRefs.
type snapshotRefsRow struct {
	name     string
	lxc      bool   // A container instead of a VM.
	received string // Name the dependent volume is received under.
	target   string // Pool the dependent volume is received into.
}

// TestMigrationReceiveSnapshotVolumeRefs checks that a received snapshot's disks use the names their dependent volumes are received under.
func TestMigrationReceiveSnapshotVolumeRefs(t *testing.T) {
	if os.Geteuid() != 0 {
		t.Skip("Mounting requires root")
	}

	rows := []snapshotRefsRow{
		{name: "vm-rename", received: "vol1-copy", target: "pool2"},
		{name: "vm-pool", received: "vol1", target: "pool2"},
		{name: "container-rename", lxc: true, received: "vol1-copy", target: "pool2"},
		{name: "container-pool", lxc: true, received: "vol1", target: "pool2"},
	}

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			snapshotRefsRunRow(t, row)
		})
	}
}

// snapshotRefsDevices reads the local devices of the instance snapshot vm1/snap0.
func snapshotRefsDevices(s *state.State) (map[string]dbCluster.Device, error) {
	var devices map[string]dbCluster.Device

	err := s.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		projectName := api.ProjectDefaultName
		instanceName := "vm1"
		snapshots, err := dbCluster.GetInstanceSnapshots(ctx, tx.Tx(), dbCluster.InstanceSnapshotFilter{Project: &projectName, Instance: &instanceName})
		if err != nil {
			return err
		}

		if len(snapshots) != 1 {
			return errors.New("Expected one instance snapshot")
		}

		devices, err = dbCluster.GetInstanceSnapshotDevices(ctx, tx.Tx(), snapshots[0].ID)

		return err
	})

	return devices, err
}

// snapshotRefsRunRow copies an instance with a dependent disk and a snapshot onto this member and checks the snapshot record's disk.
func snapshotRefsRunRow(t *testing.T, row snapshotRefsRow) {
	t.Setenv("INCUS_DIR", t.TempDir())

	s, cleanup := state.NewTestState(t)
	t.Cleanup(cleanup)
	s.Events = events.NewServer(false, false, nil)
	s.ServerClustered = true
	s.ServerName = "none"
	s.OS.Architectures = []int{osarch.ARCH_64BIT_INTEL_X86}
	authorizer, err := auth.LoadAuthorizer(context.Background(), auth.DriverAllow, logger.Log, nil)
	require.NoError(t, err)
	s.Authorizer = authorizer

	previousRemoteDrivers := db.StorageRemoteDriverNames
	db.StorageRemoteDriverNames = func() []string { return nil }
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
	rootStorageType := storageDrivers.VolumeTypeVM
	if row.lxc {
		instType = instancetype.Container
		rootStorageType = storageDrivers.VolumeTypeContainer
	}

	// The new record names the received volume, the source's snapshot still names the source's.
	targetDevices := deviceConfig.Devices{
		"root":  {"type": "disk", "path": "/", "pool": "pool1"},
		"disk1": {"type": "disk", "path": "/mnt/data", "pool": row.target, "source": row.received, "dependent": "true"},
	}

	var instID int64
	err = s.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		for _, name := range []string{"pool1", "pool2"} {
			_, err := tx.CreateStoragePool(ctx, name, "", "dir", nil)
			if err != nil {
				return err
			}

			err = tx.StoragePoolCreated(name)
			if err != nil {
				return err
			}
		}

		dbDevices, err := dbCluster.APIToDevices(targetDevices.CloneNative())
		if err != nil {
			return err
		}

		instID, err = dbCluster.CreateInstance(ctx, tx.Tx(), dbCluster.Instance{
			Project:      api.ProjectDefaultName,
			Name:         "vm1",
			Node:         "none",
			Type:         instType,
			Architecture: osarch.ARCH_64BIT_INTEL_X86,
			CreationDate: time.Now(),
		})
		if err != nil {
			return err
		}

		return dbCluster.CreateInstanceDevices(ctx, tx.Tx(), instID, dbDevices)
	})
	require.NoError(t, err)

	s.OS.MockMode = false
	for _, path := range []string{
		storageDrivers.GetVolumeMountPath("pool1", rootStorageType, project.Instance(api.ProjectDefaultName, "vm1")),
		storageDrivers.GetVolumeMountPath("pool1", rootStorageType, project.Instance(api.ProjectDefaultName, "vm1/snap0")),
		storageDrivers.GetVolumeMountPath(row.target, storageDrivers.VolumeTypeCustom, project.StorageVolume(api.ProjectDefaultName, row.received)),
		storageDrivers.GetVolumeMountPath(row.target, storageDrivers.VolumeTypeCustom, project.StorageVolume(api.ProjectDefaultName, row.received+"/snap0")),
		storagePools.InstancePath(instType, api.ProjectDefaultName, "vm1", false),
		storagePools.InstancePath(instType, api.ProjectDefaultName, "vm1", true),
	} {
		require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o711))
	}

	pool, err := storagePools.LoadByName(s, "pool1")
	require.NoError(t, err)

	config := map[string]string{"volatile.apply_template": "copy"}
	base := common{
		state:           s,
		id:              int(instID),
		name:            "vm1",
		node:            "none",
		project:         api.Project{Name: api.ProjectDefaultName},
		dbType:          instType,
		architecture:    osarch.ARCH_64BIT_INTEL_X86,
		localConfig:     config,
		expandedConfig:  config,
		localDevices:    targetDevices,
		expandedDevices: targetDevices.Clone(),
		logger:          logger.AddContext(logger.Ctx{"instance": "vm1"}),
		op:              &operations.Operation{},
		storagePool:     pool,
	}

	var inst instance.Instance = &qemu{common: base}
	if row.lxc {
		inst = &lxc{common: base}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	info, err := json.Marshal(localMigration.Info{Config: &backupConfig.Config{DependentVolumes: []*backupConfig.Config{{
		Volume: &api.StorageVolume{Name: "vol1", Type: "custom", ContentType: "filesystem", StorageVolumePut: api.StorageVolumePut{Config: map[string]string{"dependent": "true"}}},
	}}}})
	require.NoError(t, err)

	volInfo, err := json.Marshal(localMigration.Info{})
	require.NoError(t, err)

	srcConn, dstConn := memorypipe.NewPipePair(ctx)
	senderDone := make(chan error, 1)
	go func() {
		// Index headers, the dependent volume's snapshot and volume, then the root's.
		sendErr := issue321SendFrame(srcConn, info)
		if sendErr == nil {
			sendErr = issue321SendFrame(srcConn, volInfo)
		}

		for range 2 {
			if sendErr == nil {
				sendErr = issue321SendFrame(srcConn, nil)
			}
		}

		for range 2 {
			if sendErr == nil {
				sendErr = issue321SendFrame(srcConn, nil)
			}

			if sendErr == nil && !row.lxc {
				sendErr = issue321WriteFrame(srcConn, make([]byte, 8192))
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

	// The source's snapshot holds the dependent disk under its source name.
	snapshotDevice := func(name string, config map[string]string) *migration.Device {
		device := &migration.Device{Name: proto.String(name)}
		for key, value := range config {
			device.Config = append(device.Config, &migration.Config{Key: proto.String(key), Value: proto.String(value)})
		}

		return device
	}

	var received map[string]dbCluster.Device
	var receivedErr error
	controlDone := make(chan struct{})
	args := instance.MigrateReceiveArgs{
		AllowDependentVolumes: true,
		MigrateArgs: instance.MigrateArgs{
			ControlSend: func(message proto.Message) error {
				switch message := message.(type) {
				case *migration.MigrationHeader:
					return nil
				case *migration.MigrationControl:
					// Read the snapshot record while the receive still holds it.
					if message.GetSuccess() {
						received, receivedErr = snapshotRefsDevices(s)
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

					offer.IndexHeaderVersion = new(localMigration.IndexHeaderVersion)

					volHeader := localMigration.TypesToHeader(localMigration.Type{FSType: migration.MigrationFSType_RSYNC})
					volume := localMigration.DependentVolumeFromHeader(volHeader, "vol1", "pool1", "filesystem", 0, "disk1")
					volume.Snapshots = []*migration.Snapshot{{Name: new("snap0")}}

					snapshot := &migration.Snapshot{
						Name:         new("snap0"),
						Architecture: proto.Int32(int32(osarch.ARCH_64BIT_INTEL_X86)),
						LocalDevices: []*migration.Device{
							snapshotDevice("root", map[string]string{"type": "disk", "path": "/", "pool": "pool1"}),
							snapshotDevice("disk1", map[string]string{"type": "disk", "path": "/mnt/data", "pool": "pool1", "source": "vol1", "dependent": "true"}),
						},
					}

					// Only a VM's snapshot carries the size of its block volume.
					if !row.lxc {
						migration.SetSnapshotConfigValue(snapshot, "size", "8192")
					}

					offer.Snapshots = []*migration.Snapshot{snapshot}
					offer.SnapshotNames = []string{"snap0"}
					offer.DependentVolumes = []*migration.DependentVolume{volume}

					return nil
				}

				defer close(controlDone)

				select {
				case <-release:
				case <-ctx.Done():
				}

				return errors.New("Snapshot refs control closed")
			},
			FilesystemConn: func(context.Context) (io.ReadWriteCloser, error) { return dstConn, nil },
			Disconnect:     func() {},
			Snapshots:      true,
		},
	}

	// A copy receives into a new record on a pool the target handler names.
	args.StoragePool = "pool1"

	err = inst.MigrateReceive(args)
	closeRelease()
	require.NoError(t, err)

	select {
	case sendErr := <-senderDone:
		assert.NoError(t, sendErr)
	case <-time.After(30 * time.Second):
		t.Fatal("Source side did not finish")
	}

	select {
	case <-controlDone:
	case <-time.After(30 * time.Second):
		t.Fatal("Control receiver did not finish")
	}

	require.NoError(t, receivedErr)
	require.Contains(t, received, "disk1")
	assert.Equal(t, row.target, received["disk1"].Config["pool"], "pool of the snapshot's disk")
	assert.Equal(t, row.received, received["disk1"].Config["source"], "source of the snapshot's disk")
	assert.Equal(t, "true", received["disk1"].Config["dependent"], "dependent flag of the snapshot's disk")

	// The record is kept after the receive.
	stored, err := snapshotRefsDevices(s)
	require.NoError(t, err)
	assert.Equal(t, row.received, stored["disk1"].Config["source"], "stored source of the snapshot's disk")
}
