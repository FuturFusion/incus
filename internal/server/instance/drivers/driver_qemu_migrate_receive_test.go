//go:build linux

package drivers

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/lxc/incus/v7/internal/migration"
	"github.com/lxc/incus/v7/internal/rsync"
	"github.com/lxc/incus/v7/internal/server/auth"
	"github.com/lxc/incus/v7/internal/server/db"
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
)

// errIssue170SendFailed identifies the injected failure of the final success response.
var errIssue170SendFailed = errors.New("issue170: success response lost")

// issue170Volume returns the root volume record and block data of vm1, or nil data when the volume is gone.
func issue170Volume(t *testing.T, s *state.State) (bool, []byte) {
	t.Helper()

	recordExists := false
	err := s.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		poolID, err := tx.GetStoragePoolID(ctx, "pool1")
		if err != nil {
			return err
		}

		_, err = tx.GetStoragePoolVolume(ctx, poolID, api.ProjectDefaultName, db.StoragePoolVolumeTypeVM, "vm1", true)
		if err == nil {
			recordExists = true
			return nil
		}

		if api.StatusErrorCheck(err, 404) {
			return nil
		}

		return err
	})
	require.NoError(t, err)

	data, err := os.ReadFile(filepath.Join(storageDrivers.GetVolumeMountPath("pool1", storageDrivers.VolumeTypeVM, project.Instance(api.ProjectDefaultName, "vm1")), "root.img"))
	if errors.Is(err, os.ErrNotExist) {
		return recordExists, nil
	}

	require.NoError(t, err)

	return recordExists, data
}

// TestIssue170MigrateReceiveFailureRootCleanup checks that a failed refresh keeps the existing root while a failed copy removes the root it created.
func TestIssue170MigrateReceiveFailureRootCleanup(t *testing.T) {
	if os.Geteuid() != 0 {
		t.Skip("Mounting requires root")
	}

	for _, refresh := range []bool{true, false} {
		name := "create"
		if refresh {
			name = "refresh"
		}

		t.Run(name, func(t *testing.T) {
			t.Setenv("INCUS_DIR", t.TempDir())

			s, cleanup := state.NewTestState(t)
			t.Cleanup(cleanup)
			s.Events = events.NewServer(false, false, nil)

			authorizer, err := auth.LoadAuthorizer(context.Background(), auth.DriverAllow, logger.Log, nil)
			require.NoError(t, err)
			s.Authorizer = authorizer

			previousRemoteDrivers := db.StorageRemoteDriverNames
			db.StorageRemoteDriverNames = func() []string { return nil }
			t.Cleanup(func() { db.StorageRemoteDriverNames = previousRemoteDrivers })

			// The receive of the config filesystem only has to consume the rsync session.
			previousWrapper := rsync.RunWrapper
			rsync.RunWrapper = func(cmd *exec.Cmd, source string, destination string) (func(), error) {
				cmd.Path = "/bin/sh"
				cmd.Args = []string{"sh", "-c", "cat > /dev/null"}
				cmd.Err = nil
				return func() {}, nil
			}

			t.Cleanup(func() { rsync.RunWrapper = previousWrapper })

			err = s.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
				poolID, err := tx.CreateStoragePool(ctx, "pool1", "", "dir", nil)
				if err != nil {
					return err
				}

				err = tx.StoragePoolCreated("pool1")
				if err != nil {
					return err
				}

				if refresh {
					_, err = tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, "vm1", "", db.StoragePoolVolumeTypeVM, poolID, map[string]string{}, db.StoragePoolVolumeContentTypeBlock, time.Now())
				}

				return err
			})
			require.NoError(t, err)

			s.OS.MockMode = false

			volPath := storageDrivers.GetVolumeMountPath("pool1", storageDrivers.VolumeTypeVM, project.Instance(api.ProjectDefaultName, "vm1"))
			require.NoError(t, os.MkdirAll(filepath.Dir(volPath), 0o711))
			require.NoError(t, os.MkdirAll(filepath.Dir(storagePools.InstancePath(instancetype.VM, api.ProjectDefaultName, "vm1", false)), 0o711))

			if refresh {
				require.NoError(t, os.MkdirAll(volPath, 0o711))
				require.NoError(t, os.WriteFile(filepath.Join(volPath, "root.img"), bytes.Repeat([]byte("O"), 8192), 0o600))
			}

			pool, err := storagePools.LoadByName(s, "pool1")
			require.NoError(t, err)

			rootDisk := deviceConfig.Devices{"root": {"type": "disk", "path": "/", "pool": "pool1"}}
			d := &qemu{common: common{
				state:           s,
				name:            "vm1",
				project:         api.Project{Name: api.ProjectDefaultName},
				dbType:          instancetype.VM,
				localConfig:     map[string]string{"volatile.apply_template": "copy"},
				expandedConfig:  map[string]string{"volatile.apply_template": "copy"},
				localDevices:    rootDisk,
				expandedDevices: rootDisk.Clone(),
				logger:          logger.AddContext(logger.Ctx{"instance": "vm1"}),
				op:              &operations.Operation{},
				storagePool:     pool,
			}}

			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()

			newData := bytes.Repeat([]byte("N"), 8192)
			srcConn, dstConn := memorypipe.NewPipePair(ctx)

			// The source side: an empty rsync session, then the block data.
			senderDone := make(chan error, 1)
			go func() {
				err := srcConn.Close()
				if err == nil {
					_, err = io.Copy(io.Discard, srcConn)
				}

				if err == nil {
					_, err = srcConn.Write(newData)
				}

				if err == nil {
					err = srcConn.Close()
				}

				senderDone <- err
			}()

			release := make(chan struct{})
			injected := false
			args := instance.MigrateReceiveArgs{
				AllowDependentVolumes: true,
				MigrateArgs: instance.MigrateArgs{
					ControlSend: func(m proto.Message) error {
						switch msg := m.(type) {
						case *migration.MigrationHeader:
							return nil
						case *migration.MigrationControl:
							if !msg.GetSuccess() {
								return errors.New("Migration failed before the injected send error")
							}

							injected = true
							return errIssue170SendFailed
						default:
							return errors.New("Unexpected migration control message")
						}
					},
					ControlReceive: func(m proto.Message, handshake bool) error {
						if handshake {
							offer, ok := m.(*migration.MigrationHeader)
							if !ok {
								return errors.New("Unexpected migration handshake message")
							}

							offer.Fs = migration.MigrationFSType_BLOCK_AND_RSYNC.Enum()
							return nil
						}

						select {
						case <-release:
						case <-ctx.Done():
						}

						return errors.New("issue170: control closed")
					},
					FilesystemConn: func(context.Context) (io.ReadWriteCloser, error) { return dstConn, nil },
					Disconnect:     func() {},
					StoragePool:    "pool1",
				},
				Refresh: refresh,
			}

			err = d.MigrateReceive(args)
			close(release)
			require.ErrorIs(t, err, errIssue170SendFailed)
			require.True(t, injected, "The final success send did not reach the injected failure")

			select {
			case err = <-senderDone:
				require.NoError(t, err)
			case <-ctx.Done():
				t.Fatal("Source side did not finish")
			}

			recordExists, data := issue170Volume(t, s)
			if refresh {
				require.True(t, recordExists, "A failed refresh deleted the existing root volume record")
				require.NotNil(t, data, "A failed refresh deleted the existing root volume")
				require.True(t, bytes.Equal(newData, data), "The refreshed root volume does not hold the received data")
			} else {
				require.False(t, recordExists, "A failed copy kept the root volume record it created")
				require.Nil(t, data, "A failed copy kept the root volume it created")
			}
		})
	}
}
