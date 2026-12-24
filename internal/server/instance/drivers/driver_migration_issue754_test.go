//go:build linux

package drivers

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/lxc/incus/v7/internal/migration"
	backupConfig "github.com/lxc/incus/v7/internal/server/backup/config"
	"github.com/lxc/incus/v7/internal/server/instance"
	localMigration "github.com/lxc/incus/v7/internal/server/migration"
	"github.com/lxc/incus/v7/internal/server/storage/memorypipe"
	"github.com/lxc/incus/v7/shared/api"
)

// TestIssue754RefreshLostAtTheEnd checks that a refresh that loses its source after the last volume keeps the new snapshot with its volumes.
func TestIssue754RefreshLostAtTheEnd(t *testing.T) {
	if os.Geteuid() != 0 {
		t.Skip("Mounting requires root")
	}

	for _, container := range []bool{false, true} {
		name := "vm"
		if container {
			name = "container"
		}

		t.Run(name, func(t *testing.T) {
			f := issue538ReceiveSetup(t, container, []string{"snap0"})

			// The pool copies a volume into its new snapshot with rsync.
			bin := t.TempDir()
			require.NoError(t, os.WriteFile(filepath.Join(bin, "rsync"), []byte("#!/bin/sh\nwhile [ $# -gt 2 ]; do shift; done\ncp -a \"$1/.\" \"$2\"\n"), 0o700))
			t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))

			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			srcConn, dstConn := memorypipe.NewPipePair(ctx)
			info, err := json.Marshal(localMigration.Info{Config: &backupConfig.Config{
				VolumeSnapshots: []*api.StorageVolumeSnapshot{{Name: "snap1"}},
				DependentVolumes: []*backupConfig.Config{{
					Volume: &api.StorageVolume{Name: "vol1", Type: "custom", ContentType: "filesystem", StorageVolumePut: api.StorageVolumePut{Config: map[string]string{"dependent": "true"}}},
				}},
			}})
			require.NoError(t, err)
			volInfo, err := json.Marshal(localMigration.Info{})
			require.NoError(t, err)

			// The dependent volume and then the root volume, each with snap1 first.
			senderDone := make(chan error, 1)
			go func() {
				frames := []func() error{
					func() error { return issue321SendFrame(srcConn, info) },
					func() error { return issue321SendFrame(srcConn, volInfo) },
				}

				for _, block := range []bool{false, !container} {
					for _, state := range []string{"SAVED\n", "REFRESHED\n"} {
						frames = append(frames, func() error { return issue321SendFrame(srcConn, []byte(state)) })
						if block {
							frames = append(frames, func() error { return issue321WriteFrame(srcConn, bytes.Repeat([]byte("O"), 8192)) })
						}
					}
				}

				var sendErr error
				for _, send := range frames {
					sendErr = send()
					if sendErr != nil {
						break
					}
				}

				senderDone <- sendErr
			}()

			lost := make(chan struct{})
			closeLost := sync.OnceFunc(func() { close(lost) })
			defer closeLost()
			args := instance.MigrateReceiveArgs{
				AllowDependentVolumes: true,
				MigrateArgs: instance.MigrateArgs{
					ControlSend: func(message proto.Message) error {
						_, isControl := message.(*migration.MigrationControl)
						if !isControl {
							return nil
						}

						closeLost()
						return errors.New("Issue 754 source lost")
					},
					ControlReceive: func(message proto.Message, handshake bool) error {
						if !handshake {
							<-lost
							return errors.New("Issue 754 source lost")
						}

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
						offer.Snapshots = []*migration.Snapshot{f.offerSnapshot("snap0", f.created), f.offerSnapshot("snap1", f.created.Add(time.Hour))}
						offer.SnapshotNames = []string{"snap0", "snap1"}
						volHeader := localMigration.TypesToHeader(localMigration.Type{FSType: migration.MigrationFSType_RSYNC})
						volume := localMigration.DependentVolumeFromHeader(volHeader, "vol1", "pool1", "filesystem", 0, "disk1")
						volume.Snapshots = offer.Snapshots
						offer.DependentVolumes = []*migration.DependentVolume{volume}

						return nil
					},
					FilesystemConn: func(context.Context) (io.ReadWriteCloser, error) { return dstConn, nil },
					Disconnect:     func() {},
					StoragePool:    "pool1",
					Snapshots:      true,
				},
				Refresh: true,
			}

			err = f.inst.MigrateReceive(args)
			require.ErrorContains(t, err, "Issue 754 source lost")
			select {
			case sendErr := <-senderDone:
				require.NoError(t, sendErr)
			case <-ctx.Done():
				t.Fatal("Source did not finish")
			}

			f.checkSnapshot(t, "snap0", true)
			f.checkSnapshot(t, "snap1", true)
		})
	}
}
