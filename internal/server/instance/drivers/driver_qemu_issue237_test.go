//go:build linux

package drivers

import (
	"context"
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

// issue237ReceiveLocations returns the member of each volume record with the name, an empty string for a shared one.
func issue237ReceiveLocations(t *testing.T, s *state.State, poolID int64, volumeType int, name string) []string {
	t.Helper()

	projectName := api.ProjectDefaultName
	locations := []string{}
	err := s.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		volumes, err := tx.GetStoragePoolVolumes(ctx, poolID, false, db.StorageVolumeFilter{Type: &volumeType, Project: &projectName, Name: &name})
		if err != nil {
			return err
		}

		for _, volume := range volumes {
			locations = append(locations, volume.Location)
		}

		return nil
	})
	require.NoError(t, err, "Reading %s", name)

	return locations
}

// TestIssue237QemuReceiveRollback checks that a failed same-name cluster move into a member-local root pool keeps the source's shared dependent snapshots.
func TestIssue237QemuReceiveRollback(t *testing.T) {
	if os.Geteuid() != 0 {
		t.Skip("Mounting requires root")
	}

	rows := []struct {
		name        string
		contentType int
	}{
		{name: "filesystem", contentType: db.StoragePoolVolumeContentTypeFS},
		{name: "block", contentType: db.StoragePoolVolumeContentTypeBlock},
	}

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			t.Setenv("INCUS_DIR", t.TempDir())
			binDir := t.TempDir()
			logPath := filepath.Join(t.TempDir(), "rbd.log")
			require.NoError(t, os.WriteFile(logPath, nil, 0o600))
			script := "#!/bin/sh\necho \"${0##*/} $*\" >> \"$ISSUE237_RBD_LOG\"\ncase \"$*\" in\n*--version*) echo 'ceph version 19.2.0 (0) squid (stable)';;\nesac\nexit 0\n"
			for _, name := range []string{"ceph", "rbd"} {
				require.NoError(t, os.WriteFile(filepath.Join(binDir, name), []byte(script), 0o755))
			}

			t.Setenv("ISSUE237_RBD_LOG", logPath)
			t.Setenv("PATH", binDir+":"+os.Getenv("PATH"))

			s, cleanup := state.NewTestState(t)
			t.Cleanup(cleanup)
			s.Events = events.NewServer(false, false, nil)
			s.ServerClustered = true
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

			devices := deviceConfig.Devices{
				"root":  {"type": "disk", "path": "/", "pool": "pool1"},
				"disk1": {"type": "disk", "path": "/mnt/data", "pool": "shared", "source": "vol1", "dependent": "true"},
			}

			sharedConfig := map[string]string{"dependent": "true"}
			if row.contentType == db.StoragePoolVolumeContentTypeBlock {
				delete(devices["disk1"], "path")
				sharedConfig["block.type"] = "raw"
			}

			var rootPoolID, sharedPoolID int64
			err = s.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
				memberID, err := tx.CreateNode("m1", "192.0.2.1:8443")
				if err != nil {
					return err
				}

				rootPoolID, err = tx.CreateStoragePool(ctx, "pool1", "", "dir", nil)
				if err != nil {
					return err
				}

				err = tx.StoragePoolCreated("pool1")
				if err != nil {
					return err
				}

				sharedPoolID, err = tx.CreateStoragePool(ctx, "shared", "", "ceph", map[string]string{})
				if err != nil {
					return err
				}

				err = tx.StoragePoolCreated("shared")
				if err != nil {
					return err
				}

				rootID, err := tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, "vm1", "", db.StoragePoolVolumeTypeVM, rootPoolID, nil, db.StoragePoolVolumeContentTypeBlock, time.Now())
				if err != nil {
					return err
				}

				_, err = tx.CreateStorageVolumeSnapshot(ctx, api.ProjectDefaultName, "vm1/snap0", "", db.StoragePoolVolumeTypeVM, rootPoolID, nil, time.Now(), time.Time{})
				if err != nil {
					return err
				}

				_, err = tx.Tx().ExecContext(ctx, "UPDATE storage_volumes SET node_id = ? WHERE id = ?", memberID, rootID)
				if err != nil {
					return err
				}

				_, err = tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, "vol1", "", db.StoragePoolVolumeTypeCustom, sharedPoolID, sharedConfig, row.contentType, time.Now())
				if err != nil {
					return err
				}

				_, err = tx.CreateStorageVolumeSnapshot(ctx, api.ProjectDefaultName, "vol1/snap0", "", db.StoragePoolVolumeTypeCustom, sharedPoolID, sharedConfig, time.Now(), time.Time{})
				if err != nil {
					return err
				}

				dbDevices, err := dbCluster.APIToDevices(devices.CloneNative())
				if err != nil {
					return err
				}

				instID, err := dbCluster.CreateInstance(ctx, tx.Tx(), dbCluster.Instance{
					Project:      api.ProjectDefaultName,
					Name:         "vm1",
					Node:         "m1",
					Type:         instancetype.VM,
					Architecture: osarch.ARCH_64BIT_INTEL_X86,
					CreationDate: time.Now(),
				})
				if err != nil {
					return err
				}

				err = dbCluster.CreateInstanceDevices(ctx, tx.Tx(), instID, dbDevices)
				if err != nil {
					return err
				}

				snapID, err := dbCluster.CreateInstanceSnapshot(ctx, tx.Tx(), dbCluster.InstanceSnapshot{
					Project:      api.ProjectDefaultName,
					Instance:     "vm1",
					Name:         "snap0",
					CreationDate: time.Now(),
				})
				if err != nil {
					return err
				}

				return dbCluster.CreateInstanceSnapshotDevices(ctx, tx.Tx(), snapID, dbDevices)
			})
			require.NoError(t, err)

			s.OS.MockMode = false
			for _, path := range []string{
				storageDrivers.GetVolumeMountPath("pool1", storageDrivers.VolumeTypeVM, project.Instance(api.ProjectDefaultName, "vm1")),
				storageDrivers.GetVolumeMountPath("pool1", storageDrivers.VolumeTypeVM, project.Instance(api.ProjectDefaultName, "vm1/snap0")),
				storagePools.InstancePath(instancetype.VM, api.ProjectDefaultName, "vm1", false),
				storagePools.InstancePath(instancetype.VM, api.ProjectDefaultName, "vm1", true),
				storageDrivers.GetVolumeMountPath("shared", storageDrivers.VolumeTypeCustom, project.StorageVolume(api.ProjectDefaultName, "vol1")),
			} {
				require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o711))
			}

			pool, err := storagePools.LoadByName(s, "pool1")
			require.NoError(t, err)
			d := &qemu{common: common{
				state:           s,
				name:            "vm1",
				node:            "m1",
				project:         api.Project{Name: api.ProjectDefaultName},
				dbType:          instancetype.VM,
				architecture:    osarch.ARCH_64BIT_INTEL_X86,
				localConfig:     map[string]string{},
				expandedConfig:  map[string]string{},
				localDevices:    devices,
				expandedDevices: devices.Clone(),
				logger:          logger.AddContext(logger.Ctx{"instance": "vm1"}),
				op:              &operations.Operation{},
				storagePool:     pool,
			}}

			ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			defer cancel()

			srcConn, dstConn := memorypipe.NewPipePair(ctx)
			senderDone := make(chan error, 1)
			go func() {
				data := make([]byte, 8192)
				var sendErr error
				for range 2 {
					sendErr = srcConn.Close()
					if sendErr == nil {
						_, sendErr = io.Copy(io.Discard, srcConn)
					}

					if sendErr == nil {
						_, sendErr = srcConn.Write(data)
					}

					if sendErr == nil {
						sendErr = srcConn.Close()
					}

					if sendErr != nil {
						break
					}
				}

				senderDone <- sendErr
			}()

			release := make(chan struct{})
			controlDone := make(chan struct{})
			sendErr := errors.New("issue237 success response lost")
			injected := false
			args := instance.MigrateReceiveArgs{
				AllowDependentVolumes: true,
				MigrateArgs: instance.MigrateArgs{
					ControlSend: func(message proto.Message) error {
						switch message := message.(type) {
						case *migration.MigrationHeader:
							return nil
						case *migration.MigrationControl:
							if !message.GetSuccess() {
								return errors.New("Migration failed before the injected send error: " + message.GetMessage())
							}

							injected = true
							return sendErr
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
							snapshot := &migration.Snapshot{Name: new("snap0")}
							migration.SetSnapshotConfigValue(snapshot, "size", "8192")
							offer.Snapshots = []*migration.Snapshot{snapshot}
							offer.SnapshotNames = []string{"snap0"}
							return nil
						}

						defer close(controlDone)

						select {
						case <-release:
						case <-ctx.Done():
						}

						return errors.New("issue237 control closed")
					},
					FilesystemConn:        func(context.Context) (io.ReadWriteCloser, error) { return dstConn, nil },
					Disconnect:            func() {},
					Snapshots:             true,
					ClusterMoveSourceName: "vm1",
				},
			}

			err = d.MigrateReceive(args)
			close(release)
			assert.ErrorIs(t, err, sendErr)
			assert.True(t, injected, "The final success send must reach the injected failure")

			select {
			case err := <-senderDone:
				assert.NoError(t, err)
			case <-ctx.Done():
				t.Fatal("Source side did not finish")
			}

			select {
			case <-controlDone:
			case <-ctx.Done():
				t.Fatal("Control receiver did not finish")
			}

			assert.Equal(t, []string{"m1"}, issue237ReceiveLocations(t, s, rootPoolID, db.StoragePoolVolumeTypeVM, "vm1"))
			assert.Equal(t, []string{"m1"}, issue237ReceiveLocations(t, s, rootPoolID, db.StoragePoolVolumeTypeVM, "vm1/snap0"))
			assert.Equal(t, []string{""}, issue237ReceiveLocations(t, s, sharedPoolID, db.StoragePoolVolumeTypeCustom, "vol1"))
			assert.Equal(t, []string{""}, issue237ReceiveLocations(t, s, sharedPoolID, db.StoragePoolVolumeTypeCustom, "vol1/snap0"))

			projectName := api.ProjectDefaultName
			instanceName := "vm1"
			err = s.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
				inst, err := dbCluster.GetInstance(ctx, tx.Tx(), projectName, instanceName)
				if err != nil {
					return err
				}

				assert.Equal(t, "m1", inst.Node)
				snapshots, err := dbCluster.GetInstanceSnapshots(ctx, tx.Tx(), dbCluster.InstanceSnapshotFilter{Project: &projectName, Instance: &instanceName})
				if err != nil {
					return err
				}

				if assert.Len(t, snapshots, 1) {
					assert.Equal(t, "snap0", snapshots[0].Name)
				}

				return nil
			})
			require.NoError(t, err)

			logData, err := os.ReadFile(logPath)
			require.NoError(t, err)
			assert.NotContains(t, string(logData), " snap rm ")
			assert.NotContains(t, string(logData), " snap unprotect ")
		})
	}
}
