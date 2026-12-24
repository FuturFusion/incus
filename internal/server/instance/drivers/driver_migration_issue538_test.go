//go:build linux

package drivers

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"testing"
	"time"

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

type issue538ReceiveFixture struct {
	state    *state.State
	inst     instance.Instance
	rootType storageDrivers.VolumeType
	created  time.Time
}

// issue538VolumePath names either the instance root or its dependent custom volume.
func issue538VolumePath(volType storageDrivers.VolumeType, name string) string {
	storageName := project.Instance(api.ProjectDefaultName, name)
	if volType == storageDrivers.VolumeTypeCustom {
		storageName = project.StorageVolume(api.ProjectDefaultName, name)
	}

	return storageDrivers.GetVolumeMountPath("pool1", volType, storageName)
}

// issue538ReceiveSetup supplies all records and paths needed by real snapshot deletion.
func issue538ReceiveSetup(t *testing.T, container bool, snapshots []string) *issue538ReceiveFixture {
	t.Helper()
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
	rsync.RunWrapper = func(cmd *exec.Cmd, source string, destination string) (func(), error) {
		if source == "" {
			cmd.Path = "/bin/sh"
			cmd.Args = []string{"sh", "-c", "cat > \"$1/issue538-head\"", "issue538", destination}
			cmd.Err = nil
		}

		return func() {}, nil
	}

	t.Cleanup(func() { rsync.RunWrapper = previousWrapper })

	instType := instancetype.VM
	rootType := storageDrivers.VolumeTypeVM
	rootDBType := db.StoragePoolVolumeTypeVM
	rootContentType := db.StoragePoolVolumeContentTypeBlock
	rootConfig := map[string]string{"size": "8192"}
	if container {
		instType = instancetype.Container
		rootType = storageDrivers.VolumeTypeContainer
		rootDBType = db.StoragePoolVolumeTypeContainer
		rootContentType = db.StoragePoolVolumeContentTypeFS
		rootConfig = map[string]string{}
	}

	devices := deviceConfig.Devices{
		"root":  {"type": "disk", "path": "/", "pool": "pool1"},
		"disk1": {"type": "disk", "path": "/mnt/data", "pool": "pool1", "source": "vol1", "dependent": "true"},
	}

	config := map[string]string{"volatile.apply_template": "copy"}
	created := time.Unix(1700000000, 0).UTC()
	var instID int64
	err = s.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		poolID, err := tx.CreateStoragePool(ctx, "pool1", "", "dir", nil)
		if err != nil {
			return err
		}

		err = tx.StoragePoolCreated("pool1")
		if err != nil {
			return err
		}

		dbDevices, err := dbCluster.APIToDevices(devices.CloneNative())
		if err != nil {
			return err
		}

		instID, err = dbCluster.CreateInstance(ctx, tx.Tx(), dbCluster.Instance{
			Project:      api.ProjectDefaultName,
			Name:         "vm1",
			Node:         "none",
			Type:         instType,
			Architecture: osarch.ARCH_64BIT_INTEL_X86,
			CreationDate: created,
		})
		if err != nil {
			return err
		}

		err = dbCluster.CreateInstanceDevices(ctx, tx.Tx(), instID, dbDevices)
		if err != nil {
			return err
		}

		err = dbCluster.CreateInstanceConfig(ctx, tx.Tx(), instID, config)
		if err != nil {
			return err
		}

		for _, name := range snapshots {
			snapshotID, err := dbCluster.CreateInstanceSnapshot(ctx, tx.Tx(), dbCluster.InstanceSnapshot{
				Project:      api.ProjectDefaultName,
				Instance:     "vm1",
				Name:         name,
				CreationDate: created,
			})
			if err != nil {
				return err
			}

			err = dbCluster.CreateInstanceSnapshotDevices(ctx, tx.Tx(), snapshotID, dbDevices)
			if err != nil {
				return err
			}

			err = dbCluster.CreateInstanceSnapshotConfig(ctx, tx.Tx(), snapshotID, config)
			if err != nil {
				return err
			}
		}

		volumes := []struct {
			name    string
			volType int
			content int
			config  map[string]string
		}{
			{name: "vm1", volType: rootDBType, content: rootContentType, config: rootConfig},
			{name: "vol1", volType: db.StoragePoolVolumeTypeCustom, content: db.StoragePoolVolumeContentTypeFS, config: map[string]string{"dependent": "true"}},
		}

		for _, volume := range volumes {
			_, err = tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, volume.name, "", volume.volType, poolID, volume.config, volume.content, created)
			if err != nil {
				return err
			}

			for _, snapshot := range snapshots {
				_, err = tx.CreateStorageVolumeSnapshot(ctx, api.ProjectDefaultName, volume.name+"/"+snapshot, "", volume.volType, poolID, volume.config, created, time.Time{})
				if err != nil {
					return err
				}
			}
		}

		return nil
	})
	require.NoError(t, err)

	s.OS.MockMode = false
	for _, volume := range []struct {
		name    string
		volType storageDrivers.VolumeType
	}{
		{name: "vm1", volType: rootType},
		{name: "vol1", volType: storageDrivers.VolumeTypeCustom},
	} {
		for _, snapshot := range append([]string{""}, snapshots...) {
			name := volume.name
			marker := "OLD\n"
			if snapshot != "" {
				name += "/" + snapshot
				marker = "SAVED\n"
			}

			path := issue538VolumePath(volume.volType, name)
			require.NoError(t, os.MkdirAll(path, 0o711))
			require.NoError(t, os.WriteFile(filepath.Join(path, "issue538-head"), []byte(marker), 0o600))
			switch volume.volType {
			case storageDrivers.VolumeTypeVM:
				require.NoError(t, os.WriteFile(filepath.Join(path, "root.img"), bytes.Repeat([]byte("O"), 8192), 0o600))
			case storageDrivers.VolumeTypeContainer:
				require.NoError(t, os.MkdirAll(filepath.Join(path, "rootfs"), 0o711))
			}
		}
	}

	instPath := storagePools.InstancePath(instType, api.ProjectDefaultName, "vm1", false)
	require.NoError(t, os.MkdirAll(filepath.Dir(instPath), 0o711))
	require.NoError(t, os.Symlink(issue538VolumePath(rootType, "vm1"), instPath))
	snapshotPath := storagePools.InstancePath(instType, api.ProjectDefaultName, "vm1", true)
	require.NoError(t, os.MkdirAll(filepath.Dir(snapshotPath), 0o711))
	require.NoError(t, os.Symlink(filepath.Dir(issue538VolumePath(rootType, "vm1/snap0")), snapshotPath))

	pool, err := storagePools.LoadByName(s, "pool1")
	require.NoError(t, err)
	base := common{
		state:           s,
		id:              int(instID),
		name:            "vm1",
		node:            "none",
		project:         api.Project{Name: api.ProjectDefaultName},
		dbType:          instType,
		architecture:    osarch.ARCH_64BIT_INTEL_X86,
		creationDate:    created,
		localConfig:     config,
		expandedConfig:  config,
		localDevices:    devices,
		expandedDevices: devices.Clone(),
		logger:          logger.AddContext(logger.Ctx{"instance": "vm1"}),
		op:              &operations.Operation{},
		storagePool:     pool,
	}

	var inst instance.Instance = &qemu{common: base}
	if container {
		inst = &lxc{common: base}
	}

	return &issue538ReceiveFixture{state: s, inst: inst, rootType: rootType, created: created}
}

// checkSnapshot checks the instance record, both volume records and the stored data.
func (f *issue538ReceiveFixture) checkSnapshot(t *testing.T, name string, kept bool) {
	t.Helper()
	err := f.state.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		projectName := api.ProjectDefaultName
		instanceName := "vm1"
		snapshots, err := dbCluster.GetInstanceSnapshots(ctx, tx.Tx(), dbCluster.InstanceSnapshotFilter{Project: &projectName, Instance: &instanceName, Name: &name})
		if err != nil {
			return err
		}

		require.Equal(t, kept, len(snapshots) == 1, "Instance snapshot %s", name)
		return nil
	})
	require.NoError(t, err)
	pool, err := storagePools.LoadByName(f.state, "pool1")
	require.NoError(t, err)

	for _, volume := range []struct {
		name    string
		volType storageDrivers.VolumeType
	}{
		{name: "vm1/" + name, volType: f.rootType},
		{name: "vol1/" + name, volType: storageDrivers.VolumeTypeCustom},
	} {
		_, err := storagePools.VolumeDBGet(pool, api.ProjectDefaultName, volume.name, volume.volType)
		path := issue538VolumePath(volume.volType, volume.name)
		if !kept {
			require.True(t, api.StatusErrorCheck(err, 404), "Snapshot record %s: %v", volume.name, err)
			require.NoDirExists(t, path)
			continue
		}

		require.NoError(t, err)
		data, err := os.ReadFile(filepath.Join(path, "issue538-head"))
		require.NoError(t, err)
		require.Equal(t, "SAVED\n", string(data))
		if volume.volType == storageDrivers.VolumeTypeVM {
			data, err = os.ReadFile(filepath.Join(path, "root.img"))
			require.NoError(t, err)
			require.Equal(t, bytes.Repeat([]byte("O"), 8192), data)
		}
	}
}

// offerSnapshot builds a valid instance snapshot with second-resolution dates.
func (f *issue538ReceiveFixture) offerSnapshot(name string, created time.Time) *migration.Snapshot {
	snapshot := &migration.Snapshot{
		Name:         proto.String(name),
		Architecture: proto.Int32(int32(osarch.ARCH_64BIT_INTEL_X86)),
		CreationDate: proto.Int64(created.Unix()),
	}

	for name, config := range f.inst.LocalDevices() {
		device := &migration.Device{Name: proto.String(name)}
		for key, value := range config {
			device.Config = append(device.Config, &migration.Config{Key: proto.String(key), Value: proto.String(value)})
		}

		snapshot.LocalDevices = append(snapshot.LocalDevices, device)
	}

	if f.rootType == storageDrivers.VolumeTypeVM {
		migration.SetSnapshotConfigValue(snapshot, "size", "8192")
	}

	return snapshot
}

func TestIssue786RefusedRefreshKeepsSnapshot(t *testing.T) {
	f := issue538ReceiveSetup(t, false, []string{"extra"})
	f.inst.ExpandedDevices()["root"]["size"] = "8192"
	f.checkSnapshot(t, "extra", true)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	_, dstConn := memorypipe.NewPipePair(ctx)
	err := f.inst.MigrateReceive(instance.MigrateReceiveArgs{
		AllowDependentVolumes: true,
		MigrateArgs: instance.MigrateArgs{
			ControlReceive: func(message proto.Message, handshake bool) error {
				offer, ok := message.(*migration.MigrationHeader)
				if !ok || !handshake {
					return errors.New("Unexpected migration control message")
				}

				offer.Fs = migration.MigrationFSType_BLOCK_AND_RSYNC.Enum()
				offer.IndexHeaderVersion = new(localMigration.IndexHeaderVersion)
				offer.VolumeSize = proto.Int64(8 << 20)
				header := localMigration.TypesToHeader(localMigration.Type{FSType: migration.MigrationFSType_RSYNC})
				offer.DependentVolumes = []*migration.DependentVolume{localMigration.DependentVolumeFromHeader(header, "vol1", "pool1", "filesystem", 0, "disk1")}
				return nil
			},
			ControlSend: func(proto.Message) error {
				return errors.New("Unexpected migration response")
			},
			FilesystemConn: func(context.Context) (io.ReadWriteCloser, error) { return dstConn, nil },
			Disconnect:     cancel,
			Snapshots:      true,
		},
		Refresh: true,
	})

	f.checkSnapshot(t, "extra", true)
	require.EqualError(t, err, "The configured target instance root disk size is smaller than the migration source")
}

// TestIssue538InstanceRefreshSnapshots exercises both real instance receive implementations.
func TestIssue538InstanceRefreshSnapshots(t *testing.T) {
	if os.Geteuid() != 0 {
		t.Skip("Mounting requires root")
	}

	for _, container := range []bool{false, true} {
		kind := "vm"
		if container {
			kind = "container"
		}

		rows := []struct {
			name          string
			only          bool
			selectionOnly bool
			excludeOlder  bool
		}{
			{name: "instance-only", only: true},
			{name: "snapshot-mode"},
			{name: "include-older", selectionOnly: true},
			{name: "exclude-older", selectionOnly: true, excludeOlder: true},
		}

		for _, row := range rows {
			t.Run(kind+"/"+row.name, func(t *testing.T) {
				snapshots := []string{"snap0"}
				if row.selectionOnly {
					snapshots = append(snapshots, "T")
				}

				f := issue538ReceiveSetup(t, container, snapshots)
				for _, snapshot := range snapshots {
					f.checkSnapshot(t, snapshot, true)
				}

				ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
				defer cancel()
				srcConn, dstConn := memorypipe.NewPipePair(ctx)
				info, err := json.Marshal(localMigration.Info{Config: &backupConfig.Config{DependentVolumes: []*backupConfig.Config{{
					Volume: &api.StorageVolume{Name: "vol1", Type: "custom", ContentType: "filesystem", StorageVolumePut: api.StorageVolumePut{Config: map[string]string{"dependent": "true"}}},
				}}}})
				require.NoError(t, err)
				volInfo, err := json.Marshal(localMigration.Info{})
				require.NoError(t, err)
				newData := bytes.Repeat([]byte("N"), 8192)
				senderDone := make(chan error, 1)
				if !row.selectionOnly {
					go func() {
						sendErr := issue321SendFrame(srcConn, info)
						if sendErr == nil {
							sendErr = issue321SendFrame(srcConn, volInfo)
						}

						for range 2 {
							if sendErr == nil {
								sendErr = issue321SendFrame(srcConn, []byte("REFRESHED\n"))
							}
						}

						if sendErr == nil && !container {
							sendErr = issue321WriteFrame(srcConn, newData)
						}

						senderDone <- sendErr
					}()
				}

				release := make(chan struct{})
				closeRelease := sync.OnceFunc(func() { close(release) })
				defer closeRelease()
				controlDone := make(chan struct{})
				var header *migration.MigrationHeader
				acknowledged := false
				args := instance.MigrateReceiveArgs{
					AllowDependentVolumes: true,
					MigrateArgs: instance.MigrateArgs{
						ControlSend: func(message proto.Message) error {
							switch message := message.(type) {
							case *migration.MigrationHeader:
								clone, ok := proto.Clone(message).(*migration.MigrationHeader)
								if !ok {
									return errors.New("Unexpected migration response header")
								}

								header = clone
							case *migration.MigrationControl:
								acknowledged = message.GetSuccess()
								closeRelease()
							default:
								return errors.New("Unexpected migration response")
							}

							return nil
						},
						ControlReceive: func(message proto.Message, handshake bool) error {
							if handshake {
								offer, ok := message.(*migration.MigrationHeader)
								if !ok {
									return errors.New("Unexpected migration offer")
								}

								offer.Fs = migration.MigrationFSType_BLOCK_AND_RSYNC.Enum()
								if container {
									offer.Fs = migration.MigrationFSType_RSYNC.Enum()
								}

								offer.IndexHeaderVersion = new(localMigration.IndexHeaderVersion)
								offer.VolumeSize = proto.Int64(8192)
								if row.selectionOnly {
									offer.Snapshots = []*migration.Snapshot{
										f.offerSnapshot("snap0", f.created),
										f.offerSnapshot("S", f.created.Add(-time.Hour)),
									}

									offer.SnapshotNames = []string{"snap0", "S"}
								}

								volHeader := localMigration.TypesToHeader(localMigration.Type{FSType: migration.MigrationFSType_RSYNC})
								volume := localMigration.DependentVolumeFromHeader(volHeader, "vol1", "pool1", "filesystem", 0, "disk1")
								volume.Snapshots = offer.Snapshots
								offer.DependentVolumes = []*migration.DependentVolume{volume}
								return nil
							}

							defer close(controlDone)
							if row.selectionOnly {
								control, ok := message.(*migration.MigrationControl)
								if !ok {
									return errors.New("Unexpected migration control")
								}

								control.Success = proto.Bool(false)
								control.Message = proto.String("issue538 source failure")
								return nil
							}

							select {
							case <-release:
							case <-ctx.Done():
							}

							return errors.New("issue538 source closed")
						},
						FilesystemConn: func(context.Context) (io.ReadWriteCloser, error) { return dstConn, nil },
						Disconnect: func() {
							if row.selectionOnly {
								cancel()
							}
						},
						StoragePool: "pool1",
						Snapshots:   !row.only,
					},
					Refresh:             true,
					RefreshExcludeOlder: row.excludeOlder,
				}

				err = f.inst.MigrateReceive(args)
				closeRelease()
				require.NotNil(t, header, "Reconciliation failed before the response: %v", err)
				select {
				case <-controlDone:
				case <-time.After(30 * time.Second):
					t.Fatal("Control receiver did not finish")
				}

				if row.selectionOnly {
					require.ErrorContains(t, err, "issue538 source failure")
					require.False(t, acknowledged)
					if row.excludeOlder {
						require.Empty(t, header.GetSnapshots())
						require.Empty(t, header.GetSnapshotNames())
					} else {
						require.Equal(t, []string{"S"}, header.GetSnapshotNames())
						require.Len(t, header.GetSnapshots(), 1)
						require.Equal(t, "S", header.GetSnapshots()[0].GetName())
					}

					f.checkSnapshot(t, "snap0", true)
					f.checkSnapshot(t, "T", false)
					return
				}

				require.NoError(t, err)
				require.True(t, acknowledged)
				require.Empty(t, header.GetSnapshots())
				require.Empty(t, header.GetSnapshotNames())
				select {
				case sendErr := <-senderDone:
					require.NoError(t, sendErr)
				case <-ctx.Done():
					t.Fatal("Source did not finish")
				}

				f.checkSnapshot(t, "snap0", row.only)
				for _, path := range []string{issue538VolumePath(f.rootType, "vm1"), issue538VolumePath(storageDrivers.VolumeTypeCustom, "vol1")} {
					data, err := os.ReadFile(filepath.Join(path, "issue538-head"))
					require.NoError(t, err)
					require.Equal(t, "REFRESHED\n", string(data))
				}

				if !container {
					data, err := os.ReadFile(filepath.Join(issue538VolumePath(f.rootType, "vm1"), "root.img"))
					require.NoError(t, err)
					require.Equal(t, newData, data)
				}
			})
		}
	}
}
