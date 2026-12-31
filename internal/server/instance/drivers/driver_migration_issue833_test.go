//go:build linux

package drivers

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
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
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	localMigration "github.com/lxc/incus/v7/internal/server/migration"
	"github.com/lxc/incus/v7/internal/server/operations"
	storagePools "github.com/lxc/incus/v7/internal/server/storage"
	storageDrivers "github.com/lxc/incus/v7/internal/server/storage/drivers"
	"github.com/lxc/incus/v7/internal/server/storage/memorypipe"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/logger"
	"github.com/lxc/incus/v7/shared/osarch"
)

// issue833Offer is a dependent volume the source offers: the source's device name, pool and volume.
type issue833Offer struct {
	device string
	pool   string
	name   string
}

// issue833Disk9 is the source's dependent disk disk9 on volume vol9.
var issue833Disk9 = deviceConfig.Device{"type": "disk", "path": "/mnt/nine", "pool": "pool1", "source": "vol9", "dependent": "true"}

// issue833Receive runs the migration sink of inst for a source that offers vols and sends their data, and reports
// whether the target answered the source's offer.
func issue833Receive(t *testing.T, inst instance.Instance, refresh bool, clusterMove string, snapshots bool, vols ...issue833Offer) (bool, error) {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	srcConn, dstConn := memorypipe.NewPipePair(ctx)
	configs := []*backupConfig.Config{}
	for _, vol := range vols {
		configs = append(configs, &backupConfig.Config{Volume: &api.StorageVolume{Name: vol.name, Type: "custom", ContentType: "filesystem", StorageVolumePut: api.StorageVolumePut{Config: map[string]string{"dependent": "true"}}}})
	}

	info, err := json.Marshal(localMigration.Info{Config: &backupConfig.Config{DependentVolumes: configs}})
	require.NoError(t, err)
	volInfo, err := json.Marshal(localMigration.Info{})
	require.NoError(t, err)

	container := inst.Type() == instancetype.Container
	senderDone := make(chan error, 1)
	go func() {
		sendErr := issue321SendFrame(srcConn, info)
		for _, vol := range vols {
			for _, frame := range [][]byte{volInfo, []byte("DATA " + vol.name + "\n")} {
				if sendErr == nil {
					sendErr = issue321SendFrame(srcConn, frame)
				}
			}
		}

		if sendErr == nil {
			sendErr = issue321SendFrame(srcConn, []byte("ROOT\n"))
		}

		if sendErr == nil && !container {
			sendErr = issue321WriteFrame(srcConn, bytes.Repeat([]byte("N"), 8192))
		}

		senderDone <- sendErr
	}()

	release := make(chan struct{})
	closeRelease := sync.OnceFunc(func() { close(release) })
	defer closeRelease()
	var answered atomic.Bool
	err = inst.MigrateReceive(instance.MigrateReceiveArgs{
		AllowDependentVolumes: true,
		MigrateArgs: instance.MigrateArgs{
			ControlSend: func(message proto.Message) error {
				switch message.(type) {
				case *migration.MigrationHeader:
					answered.Store(true)
				case *migration.MigrationControl:
					closeRelease()
				}

				return nil
			},
			ControlReceive: func(message proto.Message, handshake bool) error {
				if !handshake {
					select {
					case <-release:
					case <-ctx.Done():
					}

					return errors.New("Issue 833 source closed")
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
				volHeader := localMigration.TypesToHeader(localMigration.Type{FSType: migration.MigrationFSType_RSYNC})
				for _, vol := range vols {
					offer.DependentVolumes = append(offer.DependentVolumes, localMigration.DependentVolumeFromHeader(volHeader, vol.name, vol.pool, "filesystem", 0, vol.device))
				}

				return nil
			},
			FilesystemConn:        func(context.Context) (io.ReadWriteCloser, error) { return dstConn, nil },
			Disconnect:            cancel,
			StoragePool:           "pool1",
			Snapshots:             snapshots,
			ClusterMoveSourceName: clusterMove,
		},
		Refresh: refresh,
	})
	closeRelease()
	cancel()
	select {
	case sendErr := <-senderDone:
		// A refusing target closes the connections while the source still sends, so a send error isn't asserted.
		t.Logf("Source finished: %v", sendErr)
	case <-time.After(30 * time.Second):
		t.Fatal("Source did not finish")
	}

	return answered.Load(), err
}

// issue838Target creates vm2, the new instance of a migration, with a root disk plus local, and profile as the
// devices a profile adds.
func issue838Target(t *testing.T, f *issue538ReceiveFixture, container bool, local deviceConfig.Devices, profile deviceConfig.Devices) instance.Instance {
	t.Helper()

	devices := deviceConfig.Devices{"root": {"type": "disk", "path": "/", "pool": "pool1"}}
	maps.Copy(devices, local.Clone())
	instType := instancetype.VM
	if container {
		instType = instancetype.Container
	}

	var id int64
	err := f.state.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		var err error
		id, err = dbCluster.CreateInstance(ctx, tx.Tx(), dbCluster.Instance{Project: api.ProjectDefaultName, Name: "vm2", Node: "none", Type: instType, Architecture: osarch.ARCH_64BIT_INTEL_X86, CreationDate: f.created})
		if err != nil {
			return err
		}

		dbDevices, err := dbCluster.APIToDevices(devices.CloneNative())
		if err != nil {
			return err
		}

		return dbCluster.CreateInstanceDevices(ctx, tx.Tx(), id, dbDevices)
	})
	require.NoError(t, err)

	pool, err := storagePools.LoadByName(f.state, "pool1")
	require.NoError(t, err)
	expanded := devices.Clone()
	maps.Copy(expanded, profile.Clone())
	config := map[string]string{"volatile.apply_template": "copy"}
	base := common{
		state:           f.state,
		id:              int(id),
		name:            "vm2",
		node:            "none",
		project:         api.Project{Name: api.ProjectDefaultName},
		dbType:          instType,
		architecture:    osarch.ARCH_64BIT_INTEL_X86,
		creationDate:    f.created,
		localConfig:     config,
		expandedConfig:  config,
		localDevices:    devices,
		expandedDevices: expanded,
		logger:          logger.AddContext(logger.Ctx{"instance": "vm2"}),
		op:              &operations.Operation{},
		storagePool:     pool,
	}

	if container {
		return &lxc{common: base}
	}

	return &qemu{common: base}
}

// issue833Absent checks that pool1 has neither a record nor data of the volume.
func issue833Absent(t *testing.T, f *issue538ReceiveFixture, volType storageDrivers.VolumeType, name string) {
	t.Helper()

	pool, err := storagePools.LoadByName(f.state, "pool1")
	require.NoError(t, err)
	_, err = storagePools.VolumeDBGet(pool, api.ProjectDefaultName, name, volType)
	require.True(t, api.StatusErrorCheck(err, http.StatusNotFound), "Volume record %s: %v", name, err)
	require.NoDirExists(t, issue538VolumePath(volType, name))
}

// issue833Data returns the data the harness's receiving rsync wrote into the volume.
func issue833Data(t *testing.T, volType storageDrivers.VolumeType, name string) string {
	t.Helper()

	data, err := os.ReadFile(filepath.Join(issue538VolumePath(volType, name), "issue538-head"))
	require.NoError(t, err)
	return string(data)
}

// issue833Devices gives the fixture's instance extra local devices and devices from a profile.
func issue833Devices(t *testing.T, f *issue538ReceiveFixture, local deviceConfig.Devices, profile deviceConfig.Devices) {
	t.Helper()

	var c *common
	switch inst := f.inst.(type) {
	case *qemu:
		c = &inst.common
	case *lxc:
		c = &inst.common
	}

	require.NotNil(t, c)
	maps.Copy(c.localDevices, local.Clone())
	maps.Copy(c.expandedDevices, local.Clone())
	maps.Copy(c.expandedDevices, profile.Clone())
}

// TestIssue833RefreshRefusesUnboundDisk checks that a refresh through migration refuses an offered dependent disk the
// replica doesn't have, before it answers the source and before it changes anything.
func TestIssue833RefreshRefusesUnboundDisk(t *testing.T) {
	if os.Geteuid() != 0 {
		t.Skip("Mounting requires root")
	}

	for _, container := range []bool{false, true} {
		for _, snapshots := range []bool{false, true} {
			name := map[bool]string{false: "vm", true: "container"}[container] + map[bool]string{false: "/instance-only", true: "/snapshots"}[snapshots]
			t.Run(name, func(t *testing.T) {
				f := issue538ReceiveSetup(t, container, []string{"snap0"})
				answered, err := issue833Receive(t, f.inst, true, "", snapshots, issue833Offer{"disk1", "pool1", "vol1"}, issue833Offer{"disk9", "pool1", "vol9"})
				require.ErrorContains(t, err, `Cannot refresh instance "vm1": dependent disk "disk9" is missing on the target, add it to the target first or copy without --refresh`)
				require.False(t, answered, "The target answered the source before it refused")
				issue833Absent(t, f, storageDrivers.VolumeTypeCustom, "vol9")
				require.Equal(t, "OLD\n", issue833Data(t, storageDrivers.VolumeTypeCustom, "vol1"))
				require.Equal(t, "OLD\n", issue833Data(t, f.rootType, "vm1"))
				f.checkSnapshot(t, "snap0", true)
			})
		}
	}
}

// TestIssue838CreationRefusesUnboundDisk checks that a creation through migration refuses an offered dependent disk
// the new instance doesn't have, before it answers the source and before it creates anything.
func TestIssue838CreationRefusesUnboundDisk(t *testing.T) {
	if os.Geteuid() != 0 {
		t.Skip("Mounting requires root")
	}

	for _, row := range []struct {
		name      string
		container bool
		local     deviceConfig.Devices
	}{
		{name: "vm"},
		{name: "container", container: true},
		{name: "vm/none", local: deviceConfig.Devices{"disk9": {"type": "none"}}},
	} {
		t.Run(row.name, func(t *testing.T) {
			f := issue538ReceiveSetup(t, row.container, nil)
			target := issue838Target(t, f, row.container, row.local, nil)
			answered, err := issue833Receive(t, target, false, "", false, issue833Offer{"disk9", "pool1", "vol9"})
			require.ErrorContains(t, err, `Cannot create instance "vm2": dependent disk "disk9" of the source has no matching disk on the target, add one with -d disk9,pool=pool1 or use a profile that provides it`)
			require.False(t, answered, "The target answered the source before it refused")
			issue833Absent(t, f, storageDrivers.VolumeTypeCustom, "vol9")
			issue833Absent(t, f, f.rootType, "vm2")
		})
	}
}

// TestIssue833BoundDisksReceived checks that refreshes and creations whose target binds every offered dependent disk,
// and cluster moves, are received as before.
func TestIssue833BoundDisksReceived(t *testing.T) {
	if os.Geteuid() != 0 {
		t.Skip("Mounting requires root")
	}

	vol1 := issue833Offer{"disk1", "pool1", "vol1"}
	vol9 := issue833Offer{"disk9", "pool1", "vol9"}
	requested := issue833Offer{"disk9", "srcpool", "vol9"}
	disk9 := deviceConfig.Devices{"disk9": issue833Disk9}
	other := deviceConfig.Devices{"other": issue833Disk9}
	for _, row := range []struct {
		name        string
		container   bool
		refresh     bool
		clusterMove string
		local       deviceConfig.Devices
		profile     deviceConfig.Devices
		existing    bool
		offers      []issue833Offer
	}{
		{name: "refresh/vm/bound", refresh: true, offers: []issue833Offer{vol1}},
		{name: "refresh/container/bound", container: true, refresh: true, offers: []issue833Offer{vol1}},
		{name: "refresh/vm/other-name", refresh: true, local: other, existing: true, offers: []issue833Offer{vol1, vol9}},
		{name: "refresh/vm/requested", refresh: true, local: disk9, offers: []issue833Offer{vol1, requested}},
		{name: "refresh/vm/cluster-move", refresh: true, clusterMove: "member2", offers: []issue833Offer{vol1, vol9}},
		{name: "create/vm/local", local: disk9, offers: []issue833Offer{vol9}},
		{name: "create/container/local", container: true, local: disk9, offers: []issue833Offer{vol9}},
		{name: "create/vm/profile", profile: disk9, offers: []issue833Offer{vol9}},
		{name: "create/vm/other-name", local: other, offers: []issue833Offer{vol9}},
		{name: "create/vm/requested", local: disk9, offers: []issue833Offer{requested}},
		{name: "create/vm/cluster-move", clusterMove: "member2", offers: []issue833Offer{vol9}},
		{name: "create/container/cluster-move", container: true, clusterMove: "member2", offers: []issue833Offer{vol9}},
	} {
		t.Run(row.name, func(t *testing.T) {
			f := issue538ReceiveSetup(t, row.container, nil)
			target := f.inst
			name := "vm1"
			if row.refresh {
				issue833Devices(t, f, row.local, row.profile)
			} else {
				target = issue838Target(t, f, row.container, row.local, row.profile)
				name = "vm2"
			}

			// The volume vol9 of the replica's disk "other", as its record and its device.
			if row.existing {
				err := f.state.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
					dbDevices, err := dbCluster.APIToDevices(row.local.CloneNative())
					if err != nil {
						return err
					}

					err = dbCluster.CreateInstanceDevices(ctx, tx.Tx(), int64(target.ID()), dbDevices)
					if err != nil {
						return err
					}

					poolID, err := tx.GetStoragePoolID(ctx, "pool1")
					if err != nil {
						return err
					}

					_, err = tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, "vol9", "", db.StoragePoolVolumeTypeCustom, poolID, map[string]string{"dependent": "true"}, db.StoragePoolVolumeContentTypeFS, f.created)
					return err
				})
				require.NoError(t, err)
				path := issue538VolumePath(storageDrivers.VolumeTypeCustom, "vol9")
				require.NoError(t, os.MkdirAll(path, 0o711))
				require.NoError(t, os.WriteFile(filepath.Join(path, "issue538-head"), []byte("OLD\n"), 0o600))
			}

			answered, err := issue833Receive(t, target, row.refresh, row.clusterMove, false, row.offers...)
			require.NoError(t, err)
			require.True(t, answered)
			for _, offer := range row.offers {
				require.Equal(t, "DATA "+offer.name+"\n", issue833Data(t, storageDrivers.VolumeTypeCustom, offer.name), "Volume %s", offer.name)
			}

			require.Equal(t, "ROOT\n", issue833Data(t, f.rootType, name))
		})
	}
}

// TestIssue837ContainerSendsOfferedConfigs checks that the container sender's index header holds the configs of the
// offered dependent volumes only, as the target matches them to the offer by position.
func TestIssue837ContainerSendsOfferedConfigs(t *testing.T) {
	if os.Geteuid() != 0 {
		t.Skip("Mounting requires root")
	}

	for _, row := range []struct {
		name        string
		clusterMove string
		skip        []string
		want        []string
	}{
		{name: "cluster-move", clusterMove: "vm1", skip: []string{"disk1"}, want: []string{"vol2"}},
		{name: "copy", want: []string{"vol1", "vol2"}},
	} {
		t.Run(row.name, func(t *testing.T) {
			f := issue538ReceiveSetup(t, true, nil)
			disk2 := deviceConfig.Devices{"disk2": {"type": "disk", "path": "/mnt/two", "pool": "pool1", "source": "vol2", "dependent": "true"}}
			issue833Devices(t, f, disk2, nil)
			err := f.state.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
				poolID, err := tx.GetStoragePoolID(ctx, "pool1")
				if err != nil {
					return err
				}

				err = tx.UpdateStoragePoolVolume(ctx, api.ProjectDefaultName, "vol1", db.StoragePoolVolumeTypeCustom, poolID, "", map[string]string{"dependent": "true", "user.note": "vol1"})
				if err != nil {
					return err
				}

				_, err = tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, "vol2", "", db.StoragePoolVolumeTypeCustom, poolID, map[string]string{"dependent": "true", "user.note": "vol2"}, db.StoragePoolVolumeContentTypeFS, f.created)
				return err
			})
			require.NoError(t, err)

			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			srcConn, dstConn := memorypipe.NewPipePair(ctx)
			var offered []*migration.DependentVolume
			sendDone := make(chan error, 1)
			go func() {
				defer cancel()
				sendDone <- f.inst.MigrateSend(instance.MigrateSendArgs{
					MigrateArgs: instance.MigrateArgs{
						ControlSend: func(message proto.Message) error {
							offer, ok := message.(*migration.MigrationHeader)
							if ok {
								offered = offer.GetDependentVolumes()
							}

							return nil
						},
						ControlReceive: func(message proto.Message, handshake bool) error {
							if !handshake {
								<-ctx.Done()
								return errors.New("Issue 837 target closed")
							}

							response, ok := message.(*migration.MigrationHeader)
							if !ok {
								return errors.New("Unexpected migration response")
							}

							response.Fs = migration.MigrationFSType_RSYNC.Enum()
							response.IndexHeaderVersion = new(localMigration.IndexHeaderVersion)
							response.DependentVolumes = offered
							return nil
						},
						FilesystemConn:        func(context.Context) (io.ReadWriteCloser, error) { return srcConn, nil },
						Disconnect:            cancel,
						ClusterMoveSourceName: row.clusterMove,
					},
					SkipDependentVolumes: row.skip,
				})
			}()

			// The index header is the first frame the sender writes.
			frame, err := io.ReadAll(dstConn)
			cancel()
			select {
			case sendErr := <-sendDone:
				t.Logf("Sender finished: %v", sendErr)
			case <-time.After(30 * time.Second):
				t.Fatal("Sender did not finish")
			}

			require.NoError(t, err)
			info := localMigration.Info{}
			require.NoError(t, json.Unmarshal(frame, &info))
			require.NotNil(t, info.Config)
			offeredNames := []string{}
			for _, vol := range offered {
				offeredNames = append(offeredNames, vol.GetName())
			}

			sentNames := []string{}
			for _, volConfig := range info.Config.DependentVolumes {
				sentNames = append(sentNames, volConfig.Volume.Name)
				require.Equal(t, volConfig.Volume.Name, volConfig.Volume.Config["user.note"], "Volume %s was sent with another volume's config", volConfig.Volume.Name)
			}

			require.Equal(t, row.want, offeredNames)
			require.Equal(t, offeredNames, sentNames, "The index header doesn't match the offer by position")
		})
	}
}

// issue838Stream is a storage connection that keeps what the sender writes and ends the transfer at its first frame.
type issue838Stream struct {
	bytes.Buffer
}

// Close ends the transfer.
func (s *issue838Stream) Close() error {
	return io.ErrClosedPipe
}

// TestIssue838MoveRefusalKeepsSource connects the real container sender to the real sink of a new instance that lacks
// the source's dependent disk: the refusal reaches the sender before it sends anything, and the source keeps its
// instance, volumes and data, as a cross-server move then stops before it deletes the source.
func TestIssue838MoveRefusalKeepsSource(t *testing.T) {
	if os.Geteuid() != 0 {
		t.Skip("Mounting requires root")
	}

	f := issue538ReceiveSetup(t, true, nil)
	target := issue838Target(t, f, true, nil, nil)
	var stream issue838Stream
	var offer proto.Message
	var refusal error
	conn := func(context.Context) (io.ReadWriteCloser, error) { return &stream, nil }
	err := f.inst.MigrateSend(instance.MigrateSendArgs{
		Move: true,
		MigrateArgs: instance.MigrateArgs{
			FilesystemConn: conn,
			Disconnect:     func() {},
			ControlSend: func(message proto.Message) error {
				offer = message
				return nil
			},
			ControlReceive: func(proto.Message, bool) error {
				refusal = target.MigrateReceive(instance.MigrateReceiveArgs{
					AllowDependentVolumes: true,
					MigrateArgs: instance.MigrateArgs{
						StoragePool:    "pool1",
						FilesystemConn: conn,
						Disconnect:     func() {},
						ControlReceive: func(message proto.Message, _ bool) error {
							proto.Merge(message, offer)
							return nil
						},
						ControlSend: func(proto.Message) error { return errors.New("Unexpected answer to the source") },
					},
				})

				return refusal
			},
		},
	})
	require.ErrorContains(t, refusal, `Cannot create instance "vm2": dependent disk "disk1" of the source has no matching disk on the target`)
	require.ErrorIs(t, err, refusal)
	require.Zero(t, stream.Len(), "The source sent data after the refusal")
	err = f.state.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		_, err := dbCluster.GetInstance(ctx, tx.Tx(), api.ProjectDefaultName, "vm1")
		return err
	})
	require.NoError(t, err)
	pool, err := storagePools.LoadByName(f.state, "pool1")
	require.NoError(t, err)
	for _, vol := range []struct {
		name    string
		volType storageDrivers.VolumeType
	}{{name: "vm1", volType: f.rootType}, {name: "vol1", volType: storageDrivers.VolumeTypeCustom}} {
		_, err = storagePools.VolumeDBGet(pool, api.ProjectDefaultName, vol.name, vol.volType)
		require.NoError(t, err)
		require.Equal(t, "OLD\n", issue833Data(t, vol.volType, vol.name))
	}
}
