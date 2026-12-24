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
	"runtime"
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
	"github.com/lxc/incus/v7/internal/server/instance/operationlock"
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

// issue321Row is one receive of TestIssue321MigrationReceiveRollback.
type issue321Row struct {
	name      string
	lxc       bool   // A container instead of a VM.
	received  string // Target name of the dependent volume, another name is a device override.
	target    string // Target pool of the dependent volume, "pool2" is a device override.
	rootPool  string // "pool1" is member-local, "shared" is a shared pool.
	copy      bool   // A receive into a new record instead of a same-name cluster move.
	refresh   bool   // A refresh into existing volumes.
	follow    bool   // The volume follows the instance instead of being dependent.
	snapshots bool   // With an instance snapshot and an unrelated target volume at the original identity.
	live      string // "" for a cold receive, "start-fails" or "committed" for a live one.
	deleted   bool   // The received volume must be deleted.
	retry     bool   // A second receive must succeed.

	headerV0     bool // A version-zero offer with an existing target volume.
	noConfig     bool // A version-one index header without the source config, with an existing target volume.
	noDependents bool // An offer without dependent volumes.
}

// issue321SendFrame sends one migration frame and reads the target's answer frame.
func issue321SendFrame(conn io.ReadWriteCloser, data []byte) error {
	if len(data) > 0 {
		_, err := conn.Write(data)
		if err != nil {
			return err
		}
	}

	err := conn.Close()
	if err != nil {
		return err
	}

	_, err = io.Copy(io.Discard, conn)
	return err
}

// issue321WriteFrame sends one migration frame without an answer.
func issue321WriteFrame(conn io.ReadWriteCloser, data []byte) error {
	_, err := conn.Write(data)
	if err != nil {
		return err
	}

	return conn.Close()
}

// TestIssue321MigrationReceiveRollback checks that a failed receive deletes the dependent volumes it created, and only those.
func TestIssue321MigrationReceiveRollback(t *testing.T) {
	if os.Geteuid() != 0 {
		t.Skip("Mounting requires root")
	}

	rows := []issue321Row{
		{name: "same-name", received: "vol1", target: "pool1", rootPool: "pool1", deleted: true, retry: true},
		{name: "override", received: "vol1-copy", target: "pool2", rootPool: "pool1", snapshots: true, deleted: true},
		{name: "copy", received: "vol1", target: "pool1", rootPool: "pool1", copy: true, deleted: true},
		{name: "follow", received: "vol1", target: "pool1", rootPool: "pool1", follow: true, deleted: true},
		{name: "shared-root", received: "vol1", target: "pool1", rootPool: "shared", deleted: true},
		{name: "live", received: "vol1", target: "pool1", rootPool: "pool1", live: "start-fails", deleted: true},
		{name: "container", lxc: true, received: "vol1", target: "pool1", rootPool: "pool1", deleted: true},
		{name: "container-override", lxc: true, received: "vol1-copy", target: "pool2", rootPool: "pool1", snapshots: true, deleted: true},
		{name: "refresh", received: "vol1", target: "pool1", rootPool: "pool1", refresh: true},
		{name: "committed", received: "vol1", target: "pool1", rootPool: "pool1", live: "committed"},
		{name: "shared-root-live", received: "vol1", target: "pool1", rootPool: "shared", live: "start-fails"},
		{name: "header-v0", received: "vol1", target: "pool1", rootPool: "pool1", copy: true, headerV0: true},
		{name: "header-no-config", received: "vol1", target: "pool1", rootPool: "pool1", copy: true, noConfig: true},
		{name: "header-v0-no-dependents", received: "vol1", target: "pool1", rootPool: "pool1", copy: true, headerV0: true, noDependents: true},
	}

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			issue321RunRow(t, row)
		})
	}
}

// issue321RunRow receives an instance with one member-local dependent volume and checks the target's volumes.
func issue321RunRow(t *testing.T, row issue321Row) {
	t.Setenv("INCUS_DIR", t.TempDir())

	// Fake ceph tools for the shared root pool.
	binDir := t.TempDir()
	logPath := filepath.Join(t.TempDir(), "rbd.log")
	require.NoError(t, os.WriteFile(logPath, nil, 0o600))
	script := "#!/bin/sh\necho \"${0##*/} $*\" >> \"$ISSUE321_RBD_LOG\"\ncase \"$*\" in\n*--version*) echo 'ceph version 19.2.0 (0) squid (stable)';;\nesac\nexit 0\n"
	for _, name := range []string{"ceph", "rbd"} {
		require.NoError(t, os.WriteFile(filepath.Join(binDir, name), []byte(script), 0o755))
	}

	t.Setenv("ISSUE321_RBD_LOG", logPath)
	t.Setenv("PATH", binDir+":"+os.Getenv("PATH"))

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
	rootVolType := db.StoragePoolVolumeTypeVM
	rootContent := db.StoragePoolVolumeContentTypeBlock
	rootStorageType := storageDrivers.VolumeTypeVM
	if row.lxc {
		instType = instancetype.Container
		rootVolType = db.StoragePoolVolumeTypeContainer
		rootContent = db.StoragePoolVolumeContentTypeFS
		rootStorageType = storageDrivers.VolumeTypeContainer
	}

	diskConfig := map[string]string{"type": "disk", "path": "/mnt/data", "pool": "pool1", "source": "vol1"}
	volConfig := map[string]string{"dependent": "true"}
	if row.follow {
		volConfig = map[string]string{"migration.follow_instance": "true"}
	} else {
		diskConfig["dependent"] = "true"
	}

	// The instance record names the source's volume; the target device may override it.
	sourceDevices := deviceConfig.Devices{"root": {"type": "disk", "path": "/", "pool": row.rootPool}, "disk1": diskConfig}
	targetDevices := sourceDevices.Clone()
	targetDevices["disk1"]["source"] = row.received
	targetDevices["disk1"]["pool"] = row.target

	// The source member holds the instance, unless this member does (refresh, new record).
	owner := "m1"
	if row.refresh || row.copy {
		owner = "none"
	}

	var poolID, targetPoolID int64
	var instID int64
	err = s.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		otherID, err := tx.CreateNode("m1", "192.0.2.1:8443")
		if err != nil {
			return err
		}

		ownerID := otherID
		if owner == "none" {
			local, err := tx.GetNodeByName(ctx, "none")
			if err != nil {
				return err
			}

			ownerID = local.ID
		}

		poolID, err = tx.CreateStoragePool(ctx, "pool1", "", "dir", nil)
		if err != nil {
			return err
		}

		err = tx.StoragePoolCreated("pool1")
		if err != nil {
			return err
		}

		pool2ID, err := tx.CreateStoragePool(ctx, "pool2", "", "dir", nil)
		if err != nil {
			return err
		}

		err = tx.StoragePoolCreated("pool2")
		if err != nil {
			return err
		}

		targetPoolID = poolID
		if row.target == "pool2" {
			targetPoolID = pool2ID
		}

		sharedPoolID, err := tx.CreateStoragePool(ctx, "shared", "", "ceph", map[string]string{})
		if err != nil {
			return err
		}

		err = tx.StoragePoolCreated("shared")
		if err != nil {
			return err
		}

		// A new record has no volumes yet.
		if !row.copy {
			rootPoolID := poolID
			if row.rootPool == "shared" {
				rootPoolID = sharedPoolID
			}

			rootID, err := tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, "vm1", "", rootVolType, rootPoolID, nil, rootContent, time.Now())
			if err != nil {
				return err
			}

			volID, err := tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, "vol1", "", db.StoragePoolVolumeTypeCustom, poolID, volConfig, db.StoragePoolVolumeContentTypeFS, time.Now())
			if err != nil {
				return err
			}

			if row.snapshots {
				_, err = tx.CreateStorageVolumeSnapshot(ctx, api.ProjectDefaultName, "vm1/snap0", "", rootVolType, rootPoolID, nil, time.Now(), time.Time{})
				if err != nil {
					return err
				}

				_, err = tx.CreateStorageVolumeSnapshot(ctx, api.ProjectDefaultName, "vol1/snap0", "", db.StoragePoolVolumeTypeCustom, poolID, volConfig, time.Now(), time.Time{})
				if err != nil {
					return err
				}
			}

			ids := []int64{volID}
			if row.rootPool != "shared" {
				ids = append(ids, rootID)
			}

			for _, id := range ids {
				_, err = tx.Tx().ExecContext(ctx, "UPDATE storage_volumes SET node_id = ? WHERE id = ?", ownerID, id)
				if err != nil {
					return err
				}
			}
		}

		// An unrelated volume of this member at the original identity.
		if row.snapshots || row.headerV0 || row.noConfig {
			_, err = tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, "vol1", "", db.StoragePoolVolumeTypeCustom, poolID, nil, db.StoragePoolVolumeContentTypeFS, time.Now())
			if err != nil {
				return err
			}
		}

		if row.snapshots {
			_, err = tx.CreateStorageVolumeSnapshot(ctx, api.ProjectDefaultName, "vol1/snap0", "", db.StoragePoolVolumeTypeCustom, poolID, nil, time.Now(), time.Time{})
			if err != nil {
				return err
			}
		}

		recordDevices := sourceDevices
		if row.copy {
			recordDevices = targetDevices
		}

		dbDevices, err := dbCluster.APIToDevices(recordDevices.CloneNative())
		if err != nil {
			return err
		}

		instID, err = dbCluster.CreateInstance(ctx, tx.Tx(), dbCluster.Instance{
			Project:      api.ProjectDefaultName,
			Name:         "vm1",
			Node:         owner,
			Type:         instType,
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

		if !row.snapshots {
			return nil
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
	customPath := func(poolName string, name string) string {
		return storageDrivers.GetVolumeMountPath(poolName, storageDrivers.VolumeTypeCustom, project.StorageVolume(api.ProjectDefaultName, name))
	}

	for _, path := range []string{
		storageDrivers.GetVolumeMountPath(row.rootPool, rootStorageType, project.Instance(api.ProjectDefaultName, "vm1")),
		storageDrivers.GetVolumeMountPath(row.rootPool, rootStorageType, project.Instance(api.ProjectDefaultName, "vm1/snap0")),
		customPath(row.target, row.received),
		customPath(row.target, row.received+"/snap0"),
		storagePools.InstancePath(instType, api.ProjectDefaultName, "vm1", false),
		storagePools.InstancePath(instType, api.ProjectDefaultName, "vm1", true),
	} {
		require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o711))
	}

	// A refresh needs the existing volumes on storage, the unrelated volume needs its own.
	if row.refresh {
		rootPath := storageDrivers.GetVolumeMountPath("pool1", rootStorageType, project.Instance(api.ProjectDefaultName, "vm1"))
		require.NoError(t, os.MkdirAll(rootPath, 0o711))
		require.NoError(t, os.WriteFile(filepath.Join(rootPath, "root.img"), nil, 0o600))
	}

	if row.refresh || row.snapshots || row.headerV0 || row.noConfig {
		require.NoError(t, os.MkdirAll(customPath("pool1", "vol1"), 0o711))
	}

	if row.snapshots {
		require.NoError(t, os.MkdirAll(customPath("pool1", "vol1/snap0"), 0o711))
	}

	pool, err := storagePools.LoadByName(s, row.rootPool)
	require.NoError(t, err)

	config := map[string]string{"volatile.apply_template": "copy", "migration.stateful": "true"}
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

	sendErr := errors.New("issue321 success response lost")
	startErr := errors.New("issue321 start failed")

	// receive runs one receive, failing its final acknowledgement when asked to.
	receive := func(failAck bool) error {
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer cancel()

		info, err := json.Marshal(localMigration.Info{Config: &backupConfig.Config{DependentVolumes: []*backupConfig.Config{{
			Volume: &api.StorageVolume{Name: "vol1", Type: "custom", ContentType: "filesystem", StorageVolumePut: api.StorageVolumePut{Config: volConfig}},
		}}}})
		require.NoError(t, err)

		volInfo, err := json.Marshal(localMigration.Info{})
		require.NoError(t, err)

		srcConn, dstConn := memorypipe.NewPipePair(ctx)
		senderDone := make(chan error, 1)
		go func() {
			// Index headers, then the dependent volume, then the root unless it stays on shared storage.
			copies := 1
			if row.snapshots {
				copies = 2
			}

			// A version-zero source sends no index header, a config-less one only the root's; neither sends dependent frames.
			var sendErr error
			if row.noConfig {
				sendErr = issue321SendFrame(srcConn, volInfo)
			} else if !row.headerV0 {
				sendErr = issue321SendFrame(srcConn, info)
				if sendErr == nil {
					sendErr = issue321SendFrame(srcConn, volInfo)
				}

				for range copies {
					if sendErr == nil {
						sendErr = issue321SendFrame(srcConn, nil)
					}
				}
			}

			if row.rootPool != "shared" {
				for range copies {
					if sendErr == nil {
						sendErr = issue321SendFrame(srcConn, nil)
					}

					if sendErr == nil && !row.lxc {
						sendErr = issue321WriteFrame(srcConn, make([]byte, 8192))
					}
				}
			}

			senderDone <- sendErr
		}()

		// A live receive waits on its start lock, which fails it or lets it commit.
		startDone := make(chan error, 1)
		if row.live != "" {
			startLock, err := operationlock.Create(api.ProjectDefaultName, "vm1", nil, operationlock.ActionStart, false, false)
			require.NoError(t, err)
			defer startLock.Done(context.Canceled)

			go func() {
				stack := make([]byte, 1<<20)
				for {
					n := runtime.Stack(stack, true)
					if bytes.Contains(stack[:n], []byte("operationlock.createWaitGet(")) {
						if row.live == "committed" {
							startLock.Done(nil)
						} else {
							startLock.Done(startErr)
						}

						startDone <- nil
						return
					}

					select {
					case <-time.After(10 * time.Millisecond):
					case <-ctx.Done():
						startDone <- ctx.Err()
						return
					}
				}
			}()
		} else {
			startDone <- nil
		}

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

						if failAck {
							return sendErr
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
						if row.headerV0 {
							offer.IndexHeaderVersion = new(uint32)
						}

						volHeader := localMigration.TypesToHeader(localMigration.Type{FSType: migration.MigrationFSType_RSYNC})
						volume := localMigration.DependentVolumeFromHeader(volHeader, "vol1", "pool1", "filesystem", 0, "disk1")
						if row.snapshots {
							snapshot := &migration.Snapshot{Name: new("snap0")}
							migration.SetSnapshotConfigValue(snapshot, "size", "8192")
							offer.Snapshots = []*migration.Snapshot{snapshot}
							offer.SnapshotNames = []string{"snap0"}
							volume.Snapshots = []*migration.Snapshot{{Name: new("snap0")}}
						}

						if !row.noDependents {
							offer.DependentVolumes = []*migration.DependentVolume{volume}
						}

						return nil
					}

					defer close(controlDone)

					select {
					case <-release:
					case <-ctx.Done():
					}

					return errors.New("issue321 control closed")
				},
				FilesystemConn: func(context.Context) (io.ReadWriteCloser, error) { return dstConn, nil },
				Disconnect:     func() {},
				Live:           row.live != "",
				Snapshots:      row.snapshots,
			},
		}

		// The target handler names its own pool for a receive that isn't a cluster move.
		if row.refresh || row.copy {
			args.Refresh = row.refresh
			args.StoragePool = row.rootPool
		} else {
			args.ClusterMoveSourceName = "vm1"
		}

		err = inst.MigrateReceive(args)
		closeRelease()

		// An early refusal can leave the source blocked before it finishes sending.
		refused := err != nil && !errors.Is(err, sendErr) && !errors.Is(err, startErr)
		if refused {
			cancel()
		}

		for _, done := range []chan error{senderDone, startDone} {
			select {
			case doneErr := <-done:
				if !refused {
					assert.NoError(t, doneErr)
				}

			case <-time.After(30 * time.Second):
				t.Fatal("Source side did not finish")
			}
		}

		select {
		case <-controlDone:
		case <-time.After(30 * time.Second):
			t.Fatal("Control receiver did not finish")
		}

		return err
	}

	err = receive(true)
	if (row.headerV0 || row.noConfig) && !row.noDependents {
		assert.ErrorContains(t, err, "Bad dependent volume definition found in index header")
	} else {
		switch row.live {
		case "start-fails":
			assert.ErrorIs(t, err, startErr)
		case "committed":
			assert.NoError(t, err)
		default:
			assert.ErrorIs(t, err, sendErr)
		}
	}

	// The source member's volume and an unrelated volume of this member always stay.
	locations := []string{}
	if !row.copy && !row.refresh {
		locations = append(locations, "m1")
	}

	if row.refresh || row.snapshots || (!row.deleted && row.received == "vol1") {
		locations = append(locations, "none")
	}

	assert.Equal(t, locations, issue237ReceiveLocations(t, s, poolID, db.StoragePoolVolumeTypeCustom, "vol1"), "vol1 records")

	if row.snapshots {
		assert.Equal(t, []string{"m1", "none"}, issue237ReceiveLocations(t, s, poolID, db.StoragePoolVolumeTypeCustom, "vol1/snap0"), "vol1/snap0 records")
		assert.DirExists(t, customPath("pool1", "vol1/snap0"))
	}

	if row.refresh || row.snapshots {
		assert.DirExists(t, customPath("pool1", "vol1"))
	}

	if row.deleted {
		if row.received != "vol1" || row.target != "pool1" {
			assert.Empty(t, issue237ReceiveLocations(t, s, targetPoolID, db.StoragePoolVolumeTypeCustom, row.received), "received records")
			assert.Empty(t, issue237ReceiveLocations(t, s, targetPoolID, db.StoragePoolVolumeTypeCustom, row.received+"/snap0"), "received snapshot records")
		}

		_, err = os.Lstat(customPath(row.target, row.received))
		assert.ErrorIs(t, err, os.ErrNotExist, "The received dependent volume must be deleted from storage")
	} else {
		assert.DirExists(t, customPath(row.target, row.received))
	}

	// A retry receives the volume again.
	if row.retry {
		require.NoError(t, receive(false))
		assert.Equal(t, []string{"m1", "none"}, issue237ReceiveLocations(t, s, poolID, db.StoragePoolVolumeTypeCustom, "vol1"), "vol1 records after the retry")
	}
}
