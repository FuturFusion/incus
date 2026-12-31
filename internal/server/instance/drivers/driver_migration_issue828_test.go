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
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/lxc/incus/v7/internal/migration"
	backupConfig "github.com/lxc/incus/v7/internal/server/backup/config"
	"github.com/lxc/incus/v7/internal/server/db"
	dbCluster "github.com/lxc/incus/v7/internal/server/db/cluster"
	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/internal/server/instance"
	localMigration "github.com/lxc/incus/v7/internal/server/migration"
	"github.com/lxc/incus/v7/internal/server/project"
	storagePools "github.com/lxc/incus/v7/internal/server/storage"
	storageDrivers "github.com/lxc/incus/v7/internal/server/storage/drivers"
	"github.com/lxc/incus/v7/internal/server/storage/memorypipe"
	"github.com/lxc/incus/v7/shared/api"
)

// issue828BlockPath returns the image of a custom block volume on a dir pool.
func issue828BlockPath(poolName string, volName string) string {
	return filepath.Join(storageDrivers.GetVolumeMountPath(poolName, storageDrivers.VolumeTypeCustom, project.StorageVolume(api.ProjectDefaultName, volName)), "root.img")
}

// issue828AddBlockDisks gives vm1 the dependent block disks disk2 and disk3 (vol2 and vol3 of 1MiB on pool2), and pool2 a 3MiB project limit.
func issue828AddBlockDisks(t *testing.T, f *issue538ReceiveFixture) {
	t.Helper()

	disks := map[string]map[string]string{
		"disk2": {"type": "disk", "pool": "pool2", "source": "vol2", "dependent": "true"},
		"disk3": {"type": "disk", "pool": "pool2", "source": "vol3", "dependent": "true"},
	}

	err := f.state.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		_, err := tx.CreateStoragePool(ctx, "pool2", "", "dir", nil)
		if err != nil {
			return err
		}

		err = tx.StoragePoolCreated("pool2")
		if err != nil {
			return err
		}

		dbDevices, err := dbCluster.APIToDevices(disks)
		if err != nil {
			return err
		}

		err = dbCluster.CreateInstanceDevices(ctx, tx.Tx(), int64(f.inst.ID()), dbDevices)
		if err != nil {
			return err
		}

		projectID, err := dbCluster.GetProjectID(ctx, tx.Tx(), api.ProjectDefaultName)
		if err != nil {
			return err
		}

		return dbCluster.CreateProjectConfig(ctx, tx.Tx(), projectID, map[string]string{"limits.disk.pool.pool2": "3MiB"})
	})
	require.NoError(t, err)

	require.NoError(t, os.MkdirAll(filepath.Join(storageDrivers.GetPoolMountPath("pool2"), "custom"), 0o711))
	pool, err := storagePools.LoadByName(f.state, "pool2")
	require.NoError(t, err)

	for name, disk := range disks {
		require.NoError(t, pool.CreateCustomVolume(api.ProjectDefaultName, disk["source"], "", map[string]string{"size": "1MiB"}, storageDrivers.ContentTypeBlock, nil))
		require.NoError(t, os.WriteFile(issue828BlockPath("pool2", disk["source"]), bytes.Repeat([]byte("O"), 1<<20), 0o600))
		f.inst.LocalDevices()[name] = deviceConfig.Device(disk)
		f.inst.ExpandedDevices()[name] = deviceConfig.Device(disk)
	}
}

// TestIssue828RefusedRefreshKeepsDependent checks refusal ordering and preservation of the target's data.
func TestIssue828RefusedRefreshKeepsDependent(t *testing.T) {
	if os.Geteuid() != 0 {
		t.Skip("Mounting requires root")
	}

	rows := []struct {
		name         string
		snapshots    bool
		combined     bool
		denyVolumes  bool
		noDependents bool
		keep         string
		err          string
	}{
		{name: "instance-only", err: "The configured target instance root disk size is smaller than the migration source"},
		{name: "nothing-to-remove", snapshots: true, err: "The configured target instance root disk size is smaller than the migration source"},
		{name: "combined-growth", combined: true, err: `Reached maximum aggregate value "3MiB" for "limits.disk.pool.pool2"`},
		{name: "combined-growth-snapshots", snapshots: true, combined: true, err: `Reached maximum aggregate value "3MiB" for "limits.disk.pool.pool2"`},
		{name: "no-dependents", snapshots: true, noDependents: true, keep: "extra", err: "The configured target instance root disk size is smaller than the migration source"},
		{name: "dependent-permission-denied", combined: true, denyVolumes: true, err: `Not allowed to create dependent volumes in project "default"`},
		{name: "dependent-permission-denied-one", denyVolumes: true, err: `Not allowed to create dependent volumes in project "default"`},
		{name: "dependent-permission-denied-snapshots", snapshots: true, combined: true, denyVolumes: true, keep: "extra", err: `Not allowed to create dependent volumes in project "default"`},
		{name: "root-size-without-permission", snapshots: true, denyVolumes: true, noDependents: true, keep: "extra", err: "The configured target instance root disk size is smaller than the migration source"},
	}

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			var targetSnapshots []string
			if row.keep != "" {
				targetSnapshots = []string{row.keep}
			}

			f := issue538ReceiveSetup(t, false, targetSnapshots)

			// The source's root grew past the replica's, or its two dependent disks grew past the limit together.
			volumeSize := int64(8 << 20)
			blockType := localMigration.TypesToHeader(localMigration.Type{FSType: migration.MigrationFSType_BLOCK_AND_RSYNC})
			fsType := localMigration.TypesToHeader(localMigration.Type{FSType: migration.MigrationFSType_RSYNC})
			offered := []*migration.DependentVolume{localMigration.DependentVolumeFromHeader(fsType, "vol1", "pool1", "filesystem", 0, "disk1")}
			infoVolumes := []*backupConfig.Config{{
				Volume: &api.StorageVolume{Name: "vol1", Type: "custom", ContentType: "filesystem", StorageVolumePut: api.StorageVolumePut{Config: map[string]string{"dependent": "true"}}},
			}}

			if row.combined {
				issue828AddBlockDisks(t, f)
				volumeSize = 8192
				offered = nil
				infoVolumes = nil
				for _, name := range []string{"vol2", "vol3"} {
					offered = append(offered, localMigration.DependentVolumeFromHeader(blockType, name, "pool2", "block", 2<<20, "disk"+name[3:]))
					infoVolumes = append(infoVolumes, &backupConfig.Config{
						Volume: &api.StorageVolume{Name: name, Type: "custom", ContentType: "block", StorageVolumePut: api.StorageVolumePut{Config: map[string]string{"size": "2MiB"}}},
					})
				}
			} else {
				f.inst.ExpandedDevices()["root"]["size"] = "8192"
			}

			// The source offers no dependent volumes and omits the target's own snapshot.
			if row.noDependents {
				offered = nil
				infoVolumes = nil
			}

			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			srcConn, dstConn := memorypipe.NewPipePair(ctx)
			info, err := json.Marshal(localMigration.Info{Config: &backupConfig.Config{DependentVolumes: infoVolumes}})
			require.NoError(t, err)
			volInfo, err := json.Marshal(localMigration.Info{})
			require.NoError(t, err)

			// The source sends what a real one sends, so a late refusal finds data already written.
			senderDone := make(chan error, 1)
			go func() {
				sendErr := issue321SendFrame(srcConn, info)
				for range offered {
					if sendErr == nil {
						sendErr = issue321SendFrame(srcConn, volInfo)
					}

					if sendErr == nil && row.combined {
						sendErr = issue321WriteFrame(srcConn, bytes.Repeat([]byte("N"), 2<<20))
					} else if sendErr == nil {
						sendErr = issue321SendFrame(srcConn, []byte("REFRESHED\n"))
					}
				}

				if sendErr == nil {
					sendErr = issue321SendFrame(srcConn, []byte("REFRESHED\n"))
				}

				if sendErr == nil {
					sendErr = issue321WriteFrame(srcConn, bytes.Repeat([]byte("N"), 8192))
				}

				senderDone <- sendErr
			}()

			headers := 0
			err = f.inst.MigrateReceive(instance.MigrateReceiveArgs{
				AllowDependentVolumes: !row.denyVolumes,
				MigrateArgs: instance.MigrateArgs{
					ControlSend: func(message proto.Message) error {
						_, ok := message.(*migration.MigrationHeader)
						if ok {
							headers++
						}

						return nil
					},
					ControlReceive: func(message proto.Message, handshake bool) error {
						if !handshake {
							<-ctx.Done()
							return errors.New("Issue 828 source closed")
						}

						offer, ok := message.(*migration.MigrationHeader)
						if !ok {
							return errors.New("Unexpected migration offer")
						}

						offer.Fs = migration.MigrationFSType_BLOCK_AND_RSYNC.Enum()
						offer.IndexHeaderVersion = new(localMigration.IndexHeaderVersion)
						offer.VolumeSize = proto.Int64(volumeSize)
						offer.DependentVolumes = offered
						return nil
					},
					FilesystemConn: func(context.Context) (io.ReadWriteCloser, error) { return dstConn, nil },
					Disconnect:     cancel,
					StoragePool:    "pool1",
					Snapshots:      row.snapshots,
				},
				Refresh: true,
			})
			cancel()
			select {
			case sendErr := <-senderDone:
				// The target refuses while the source still sends, so a send error is expected and not asserted.
				t.Logf("Source finished: %v", sendErr)
			case <-time.After(30 * time.Second):
				t.Fatal("Source did not finish")
			}

			require.ErrorContains(t, err, row.err)

			// Nothing was written.
			data, err := os.ReadFile(filepath.Join(issue538VolumePath(storageDrivers.VolumeTypeCustom, "vol1"), "issue538-head"))
			require.NoError(t, err)
			require.Equal(t, "OLD\n", string(data), "The refused refresh changed the dependent volume")
			data, err = os.ReadFile(filepath.Join(issue538VolumePath(storageDrivers.VolumeTypeVM, "vm1"), "root.img"))
			require.NoError(t, err)
			require.True(t, bytes.Equal(bytes.Repeat([]byte("O"), 8192), data), "The refused refresh changed the root volume")
			if row.combined {
				pool, err := storagePools.LoadByName(f.state, "pool2")
				require.NoError(t, err)
				for _, name := range []string{"vol2", "vol3"} {
					data, err := os.ReadFile(issue828BlockPath("pool2", name))
					require.NoError(t, err)
					require.True(t, bytes.Equal(bytes.Repeat([]byte("O"), 1<<20), data), "The refused refresh changed %s", name)
					vol, err := storagePools.VolumeDBGet(pool, api.ProjectDefaultName, name, storageDrivers.VolumeTypeCustom)
					require.NoError(t, err)
					require.Equal(t, "1MiB", vol.Config["size"], "The refused refresh grew %s", name)
				}
			}

			if row.keep != "" {
				f.checkSnapshot(t, row.keep, true)
			}

			require.Zero(t, headers, "The refresh answered the source before it was refused")
		})
	}
}
