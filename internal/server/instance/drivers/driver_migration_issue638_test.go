//go:build linux

package drivers

import (
	"context"
	"errors"
	"io"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/lxc/incus/v7/internal/migration"
	"github.com/lxc/incus/v7/internal/server/instance"
	localMigration "github.com/lxc/incus/v7/internal/server/migration"
	"github.com/lxc/incus/v7/internal/server/storage/memorypipe"
)

// TestIssue638RefreshResendsSnapshotWithoutVolume checks that a refresh requests a missing snapshot again.
func TestIssue638RefreshResendsSnapshotWithoutVolume(t *testing.T) {
	if os.Geteuid() != 0 {
		t.Skip("Mounting requires root")
	}

	for _, container := range []bool{false, true} {
		for _, excludeOlder := range []bool{false, true} {
			name := "vm"
			if container {
				name = "container"
			}

			if excludeOlder {
				name += "/exclude-older"
			}

			t.Run(name, func(t *testing.T) {
				f := issue538ReceiveSetup(t, container, []string{"snap0", "snap1"})

				// snap1's data never arrived: both records stay, its volume is not on storage.
				require.NoError(t, os.RemoveAll(issue538VolumePath(f.rootType, "vm1/snap1")))

				ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
				defer cancel()
				_, dstConn := memorypipe.NewPipePair(ctx)

				release := make(chan struct{})
				closeRelease := sync.OnceFunc(func() { close(release) })
				defer closeRelease()
				controlDone := make(chan struct{})
				var header *migration.MigrationHeader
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

								// The source has both snapshots, with the dates the target recorded.
								offer.Snapshots = []*migration.Snapshot{f.offerSnapshot("snap0", f.created), f.offerSnapshot("snap1", f.created)}
								offer.SnapshotNames = []string{"snap0", "snap1"}

								volHeader := localMigration.TypesToHeader(localMigration.Type{FSType: migration.MigrationFSType_RSYNC})
								volume := localMigration.DependentVolumeFromHeader(volHeader, "vol1", "pool1", "filesystem", 0, "disk1")
								volume.Snapshots = offer.Snapshots
								offer.DependentVolumes = []*migration.DependentVolume{volume}
								return nil
							}

							// The source stops once it has the response, so nothing is transferred.
							defer close(controlDone)
							control, ok := message.(*migration.MigrationControl)
							if !ok {
								return errors.New("Unexpected migration control")
							}

							control.Success = proto.Bool(false)
							control.Message = proto.String("Issue 638 source stopped")
							return nil
						},
						FilesystemConn: func(context.Context) (io.ReadWriteCloser, error) { return dstConn, nil },
						Disconnect:     cancel,
						StoragePool:    "pool1",
						Snapshots:      true,
					},
					Refresh:             true,
					RefreshExcludeOlder: excludeOlder,
				}

				err := f.inst.MigrateReceive(args)
				closeRelease()
				require.NotNil(t, header, "Reconciliation failed before the response: %v", err)
				select {
				case <-controlDone:
				case <-time.After(30 * time.Second):
					t.Fatal("Control receiver did not finish")
				}

				require.ErrorContains(t, err, "Issue 638 source stopped")

				// The snapshot without data is requested again, the intact one is kept as it is.
				require.Equal(t, []string{"snap1"}, header.GetSnapshotNames())
				require.Len(t, header.GetSnapshots(), 1)
				require.Equal(t, "snap1", header.GetSnapshots()[0].GetName())
				f.checkSnapshot(t, "snap0", true)

				// Its stale records went before the transfer started.
				f.checkSnapshot(t, "snap1", false)
			})
		}
	}
}
