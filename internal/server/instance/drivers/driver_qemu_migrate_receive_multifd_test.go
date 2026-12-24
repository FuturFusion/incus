//go:build linux

package drivers

import (
	"context"
	"errors"
	"io"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	"github.com/lxc/incus/v7/internal/migration"
	"github.com/lxc/incus/v7/internal/server/auth"
	"github.com/lxc/incus/v7/internal/server/db"
	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/internal/server/events"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/state"
	storagePools "github.com/lxc/incus/v7/internal/server/storage"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/logger"
	"github.com/lxc/incus/v7/shared/osarch"
)

// errMultifdResponse stops the receive once the target sent its response to the offer.
var errMultifdResponse = errors.New("Multifd test: response captured")

// TestMigrateReceiveParallelChannelsNeedSameUUID checks UUID-aware parallel state channel negotiation.
func TestMigrateReceiveParallelChannelsNeedSameUUID(t *testing.T) {
	const targetUUID = "6c1a2f0e-8b3d-4c55-9a77-0d2e5f4b3a10"
	const otherUUID = "0f9b7d21-3e6a-4f08-b2c4-71d5a8e9c6f3"

	tests := []struct {
		name      string
		offerUUID string // An empty value omits the UUID from the offer.
		pull      bool   // A true value provides the extra state connection callback.
		multifd   bool
	}{
		{name: "move", offerUUID: targetUUID, pull: true, multifd: true},
		{name: "copy", offerUUID: otherUUID, pull: true, multifd: false},
		{name: "older-source", offerUUID: "", pull: true, multifd: true},
		{name: "push", offerUUID: targetUUID, pull: false, multifd: false},
	}

	t.Setenv("INCUS_DIR", t.TempDir())

	s, cleanup := state.NewTestState(t)
	t.Cleanup(cleanup)
	s.Events = events.NewServer(false, false, nil)
	s.OS.Architectures = []int{osarch.ARCH_64BIT_INTEL_X86}

	authorizer, err := auth.LoadAuthorizer(context.Background(), auth.DriverAllow, logger.Log, nil)
	require.NoError(t, err)
	s.Authorizer = authorizer

	err = s.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		_, err := tx.CreateStoragePool(ctx, "pool1", "", "dir", nil)
		if err != nil {
			return err
		}

		return tx.StoragePoolCreated("pool1")
	})
	require.NoError(t, err)

	pool, err := storagePools.LoadByName(s, "pool1")
	require.NoError(t, err)

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rootDisk := deviceConfig.Devices{"root": {"type": "disk", "path": "/", "pool": "pool1"}}
			d := &qemu{common: common{
				state:           s,
				name:            "vm1",
				project:         api.Project{Name: api.ProjectDefaultName},
				dbType:          instancetype.VM,
				architecture:    osarch.ARCH_64BIT_INTEL_X86,
				localConfig:     map[string]string{"volatile.uuid": targetUUID},
				expandedConfig:  map[string]string{"migration.stateful": "true"},
				localDevices:    rootDisk,
				expandedDevices: rootDisk.Clone(),
				logger:          logger.AddContext(logger.Ctx{"instance": "vm1"}),
				op:              &operations.Operation{},
				storagePool:     pool,
			}}

			// Encode the live offer before appending its optional UUID as wire field 18.
			offer, err := proto.Marshal(&migration.MigrationHeader{
				Fs:              migration.MigrationFSType_BLOCK_AND_RSYNC.Enum(),
				Criu:            migration.CRIUType_VM_QEMU.Enum(),
				MultifdChannels: proto.Uint32(4),
				DirtyBitmaps:    proto.Bool(true),
			})
			require.NoError(t, err)

			if tt.offerUUID != "" {
				offer = protowire.AppendTag(offer, 18, protowire.BytesType)
				offer = protowire.AppendString(offer, tt.offerUUID)
			}

			filesystemConn, filesystemSource := net.Pipe()
			t.Cleanup(func() {
				_ = filesystemConn.Close()
				_ = filesystemSource.Close()
			})

			deadline := time.Now().Add(30 * time.Second)
			require.NoError(t, filesystemConn.SetDeadline(deadline))
			require.NoError(t, filesystemSource.SetDeadline(deadline))

			var response *migration.MigrationHeader
			args := instance.MigrateReceiveArgs{
				AllowDependentVolumes: true,
				MigrateArgs: instance.MigrateArgs{
					ControlSend: func(message proto.Message) error {
						header, ok := message.(*migration.MigrationHeader)
						if ok && response == nil {
							clone, cloned := proto.Clone(header).(*migration.MigrationHeader)
							if cloned {
								response = clone
							}
						}

						return errMultifdResponse
					},
					ControlReceive: func(message proto.Message, handshake bool) error {
						if !handshake {
							return errors.New("Unexpected migration control message")
						}

						return proto.Unmarshal(offer, message)
					},
					FilesystemConn: func(context.Context) (io.ReadWriteCloser, error) { return filesystemConn, nil },
					StateConn: func(context.Context) (io.ReadWriteCloser, error) {
						return nil, errors.New("Unexpected state connection")
					},
					Disconnect: func() { _ = filesystemConn.Close() },
					Live:       true,
				},
			}

			if tt.pull {
				args.StateConnExtra = func(context.Context, int) ([]io.ReadWriteCloser, error) {
					return nil, errors.New("Unexpected extra state connections")
				}
			}

			err = d.MigrateReceive(args)
			require.ErrorIs(t, err, errMultifdResponse)
			require.NotNil(t, response, "No response to the migration offer")
			require.Equal(t, migration.CRIUType_VM_QEMU, response.GetCriu(), "Live state transfer not accepted")
			require.True(t, response.GetDirtyBitmaps(), "Dirty bitmaps refused")

			if tt.multifd {
				require.Equal(t, min(uint32(4), qemuMigrationChannels()), response.GetMultifdChannels(), "Parallel state channels refused")
			} else {
				require.Zero(t, response.GetMultifdChannels(), "Parallel state channels accepted")
			}
		})
	}
}
