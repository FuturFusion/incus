//go:build linux

package drivers

import (
	"context"
	"errors"
	"io"
	"maps"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	internalInstance "github.com/lxc/incus/v7/internal/instance"
	"github.com/lxc/incus/v7/internal/migration"
	"github.com/lxc/incus/v7/internal/server/auth"
	"github.com/lxc/incus/v7/internal/server/db"
	dbCluster "github.com/lxc/incus/v7/internal/server/db/cluster"
	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/internal/server/events"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/network"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/state"
	storagePools "github.com/lxc/incus/v7/internal/server/storage"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/logger"
	"github.com/lxc/incus/v7/shared/osarch"
)

var errIssue38Header = errors.New("issue38: response header reached")

// issue38Conn is a filesystem connection that counts its reads.
type issue38Conn struct {
	reads atomic.Int64
}

func (c *issue38Conn) Read(p []byte) (int, error) {
	c.reads.Add(1)
	return 0, io.EOF
}

func (c *issue38Conn) Write(p []byte) (int, error) {
	return len(p), nil
}

func (c *issue38Conn) Close() error {
	return nil
}

// issue38Receive describes one receive into the instance "vm1" on a mock pool.
type issue38Receive struct {
	lxc            bool
	arch           int                  // The instance's architecture, x86_64 if zero.
	profileConfig  map[string]string    // Config of the default profile.
	profileDevices deviceConfig.Devices // Devices of the default profile.
	devices        deviceConfig.Devices // Local devices besides the root disk.
	noProfiles     bool                 // The instance has no profiles.
	live           bool
	stateOffer     bool                // The offer includes the QEMU state transfer.
	refresh        bool                // A refresh of an instance with the snapshot "old0" that the source doesn't have.
	sameName       bool                // A cluster same-name move.
	snapshot       *migration.Snapshot // An offered snapshot, if any.
	headerErr      error               // Returned by the response header send.
}

// issue38Result records what a receive did.
type issue38Result struct {
	err     error
	offers  int
	headers int
	reads   int64
	success bool
	state   *state.State
}

// issue38Run runs one real MigrateReceive of the instance "vm1".
func issue38Run(t *testing.T, row issue38Receive) issue38Result {
	t.Helper()

	t.Setenv("INCUS_DIR", t.TempDir())
	s, cleanup := state.NewTestState(t)
	t.Cleanup(cleanup)
	s.Events = events.NewServer(false, false, nil)
	s.OS.Architectures = []int{osarch.ARCH_64BIT_INTEL_X86, osarch.ARCH_32BIT_INTEL_X86}
	authorizer, err := auth.LoadAuthorizer(context.Background(), auth.DriverAllow, logger.Log, nil)
	require.NoError(t, err)
	s.Authorizer = authorizer

	previousRemoteDrivers := db.StorageRemoteDriverNames
	db.StorageRemoteDriverNames = func() []string { return nil }
	t.Cleanup(func() { db.StorageRemoteDriverNames = previousRemoteDrivers })

	instType := instancetype.VM
	if row.lxc {
		instType = instancetype.Container
	}

	arch := row.arch
	if arch == 0 {
		arch = osarch.ARCH_64BIT_INTEL_X86
	}

	config := map[string]string{"volatile.apply_template": "copy"}
	devices := deviceConfig.Devices{"root": {"type": "disk", "path": "/", "pool": "pool1"}}
	maps.Copy(devices, row.devices)

	profileNames := []string{"default"}
	if row.noProfiles {
		profileNames = []string{}
	}

	var instID int64
	err = s.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		poolID, err := tx.CreateStoragePool(ctx, "pool1", "", "mock", nil)
		if err != nil {
			return err
		}

		err = tx.StoragePoolCreated("pool1")
		if err != nil {
			return err
		}

		profile, err := dbCluster.GetProfile(ctx, tx.Tx(), api.ProjectDefaultName, "default")
		if err != nil {
			return err
		}

		err = dbCluster.UpdateProfileConfig(ctx, tx.Tx(), int64(profile.ID), row.profileConfig)
		if err != nil {
			return err
		}

		profileDevices, err := dbCluster.APIToDevices(row.profileDevices.CloneNative())
		if err != nil {
			return err
		}

		err = dbCluster.UpdateProfileDevices(ctx, tx.Tx(), int64(profile.ID), profileDevices)
		if err != nil {
			return err
		}

		instID, err = dbCluster.CreateInstance(ctx, tx.Tx(), dbCluster.Instance{Project: api.ProjectDefaultName, Name: "vm1", Node: "none", Type: instType, Architecture: arch, CreationDate: time.Now()})
		if err != nil {
			return err
		}

		err = dbCluster.UpdateInstanceProfiles(ctx, tx.Tx(), int(instID), api.ProjectDefaultName, profileNames)
		if err != nil {
			return err
		}

		dbDevices, err := dbCluster.APIToDevices(devices.CloneNative())
		if err != nil {
			return err
		}

		err = dbCluster.CreateInstanceDevices(ctx, tx.Tx(), instID, dbDevices)
		if err != nil {
			return err
		}

		// The refreshed instance has a snapshot, with its volume, that the source doesn't offer.
		if row.refresh {
			_, err = dbCluster.CreateInstanceSnapshot(ctx, tx.Tx(), dbCluster.InstanceSnapshot{Project: api.ProjectDefaultName, Instance: "vm1", Name: "old0", CreationDate: time.Now().Add(-time.Hour)})
			if err != nil {
				return err
			}

			_, err = tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, "vm1", "", db.StoragePoolVolumeTypeVM, poolID, nil, db.StoragePoolVolumeContentTypeBlock, time.Now())
			if err != nil {
				return err
			}

			_, err = tx.CreateStorageVolumeSnapshot(ctx, api.ProjectDefaultName, "vm1/old0", "", db.StoragePoolVolumeTypeVM, poolID, nil, time.Now(), time.Time{})
			if err != nil {
				return err
			}
		}

		return nil
	})
	require.NoError(t, err)

	var profiles []api.Profile
	err = s.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		var err error

		profiles, err = tx.GetProfiles(ctx, api.ProjectDefaultName, profileNames)

		return err
	})
	require.NoError(t, err)

	pool, err := storagePools.LoadByName(s, "pool1")
	require.NoError(t, err)

	base := common{
		state:           s,
		id:              int(instID),
		name:            "vm1",
		node:            "none",
		project:         api.Project{Name: api.ProjectDefaultName},
		dbType:          instType,
		architecture:    arch,
		localConfig:     config,
		expandedConfig:  db.ExpandInstanceConfig(config, profiles),
		localDevices:    devices,
		expandedDevices: db.ExpandInstanceDevices(devices, profiles),
		profiles:        profiles,
		logger:          logger.AddContext(logger.Ctx{"instance": "vm1"}),
		op:              &operations.Operation{},
		storagePool:     pool,
	}

	var inst instance.Instance = &qemu{common: base}
	if row.lxc {
		inst = &lxc{common: base}
	}

	// The control reader returns once the receive sent its success response or disconnected.
	released := make(chan struct{})
	release := sync.OnceFunc(func() { close(released) })
	t.Cleanup(release)

	result := issue38Result{state: s}
	conn := &issue38Conn{}
	args := instance.MigrateReceiveArgs{
		AllowDependentVolumes: true,
		MigrateArgs: instance.MigrateArgs{
			ControlSend: func(m proto.Message) error {
				switch msg := m.(type) {
				case *migration.MigrationHeader:
					result.headers++
					return row.headerErr
				case *migration.MigrationControl:
					if msg.GetSuccess() {
						result.success = true
						release()
					}

					return nil
				default:
					return errors.New("Unexpected migration control message")
				}
			},
			ControlReceive: func(m proto.Message, handshake bool) error {
				if !handshake {
					select {
					case <-released:
					case <-time.After(30 * time.Second):
					}

					return errors.New("issue38: control closed")
				}

				result.offers++
				offer, ok := m.(*migration.MigrationHeader)
				if !ok {
					return errors.New("Unexpected migration handshake message")
				}

				offer.Fs = migration.MigrationFSType_BLOCK_AND_RSYNC.Enum()
				if row.lxc {
					offer.Fs = migration.MigrationFSType_RSYNC.Enum()
				}

				if row.stateOffer {
					offer.Criu = migration.CRIUType_VM_QEMU.Enum()
				}

				if row.snapshot != nil {
					offer.Snapshots = []*migration.Snapshot{row.snapshot}
					offer.SnapshotNames = []string{row.snapshot.GetName()}
				} else if row.refresh {
					offer.Snapshots = []*migration.Snapshot{}
					offer.SnapshotNames = []string{}
				}

				return nil
			},
			FilesystemConn: func(context.Context) (io.ReadWriteCloser, error) { return conn, nil },
			Disconnect:     release,
			Snapshots:      row.snapshot != nil || row.refresh,
			Live:           row.live,
		},
		Refresh: row.refresh,
	}

	if row.sameName {
		args.ClusterMoveSourceName = "vm1"
	}

	result.err = inst.MigrateReceive(args)
	result.reads = conn.reads.Load()

	return result
}

// issue38Snapshots returns the names of the snapshot records.
func issue38Snapshots(t *testing.T, s *state.State) []string {
	t.Helper()

	var names []string
	err := s.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		snapshots, err := dbCluster.GetInstanceSnapshots(ctx, tx.Tx())
		if err != nil {
			return err
		}

		names = make([]string, 0, len(snapshots))
		for _, snapshot := range snapshots {
			names = append(names, snapshot.Name)
		}

		return nil
	})
	require.NoError(t, err)

	return names
}

// TestIssue38MigrateReceivePreflight checks that a live receive refuses a target that can't start the instance before it accepts any data.
func TestIssue38MigrateReceivePreflight(t *testing.T) {
	require.True(t, network.InterfaceExists("lo"), "The fixture needs the interface lo")
	require.False(t, network.InterfaceExists("issue38missing0"), "The fixture needs a missing interface")

	stateful := map[string]string{"migration.stateful": "true"}
	protected := map[string]string{"migration.stateful": "true", "security.protection.start": "true"}
	missing := deviceConfig.Devices{"eth0": {"type": "nic", "nictype": "bridged", "parent": "issue38missing0"}}
	missingAttached := deviceConfig.Devices{"eth0": {"type": "nic", "nictype": "bridged", "parent": "issue38missing0", "attached": "true"}}
	parentErr := `Parent device "issue38missing0" of device "eth0" doesn't exist`
	protectionErr := "Instance has startup protection enabled"
	statefulErr := "Stateful start requires migration.stateful to be set to true"

	rows := []struct {
		name    string
		receive issue38Receive
		wantErr string // Empty if the receive must reach its response header.
	}{
		{name: "architecture", receive: issue38Receive{arch: osarch.ARCH_64BIT_ARMV8_LITTLE_ENDIAN, profileConfig: stateful, live: true, stateOffer: true}, wantErr: "Requested architecture isn't supported by this host"},
		{name: "protection", receive: issue38Receive{profileConfig: protected, live: true, stateOffer: true}, wantErr: protectionErr},
		{name: "stateful-missing", receive: issue38Receive{live: true}, wantErr: statefulErr},
		{name: "stateful-false", receive: issue38Receive{profileConfig: map[string]string{"migration.stateful": "false"}, live: true, stateOffer: true}, wantErr: statefulErr},
		{name: "bridge-parent-missing", receive: issue38Receive{profileConfig: stateful, profileDevices: missing, live: true, stateOffer: true}, wantErr: parentErr},
		{name: "bridge-parent-missing-attached", receive: issue38Receive{profileConfig: stateful, profileDevices: missingAttached, live: true, stateOffer: true}, wantErr: parentErr},
		{name: "same-name-move-protection", receive: issue38Receive{profileConfig: protected, live: true, stateOffer: true, sameName: true}, wantErr: protectionErr},
		{name: "refresh-protection", receive: issue38Receive{profileConfig: protected, live: true, stateOffer: true, refresh: true}, wantErr: protectionErr},
		{name: "compatible", receive: issue38Receive{arch: osarch.ARCH_32BIT_INTEL_X86, profileConfig: stateful, live: true, stateOffer: true, devices: deviceConfig.Devices{
			"eth0": {"type": "nic", "nictype": "bridged", "parent": "lo"},
			"eth1": {"type": "nic", "nictype": "bridged", "parent": "issue38missing0", "attached": "false"},
			"eth2": {"type": "nic", "nictype": "macvlan", "parent": "issue38missing0"},
			"eth3": {"type": "nic", "nictype": "bridged", "network": "issue38missing0"},
			"misc": {"type": "none", "nictype": "bridged", "parent": "issue38missing0"},
		}}},
		{name: "not-live-protection", receive: issue38Receive{profileConfig: map[string]string{"security.protection.start": "true"}}},
	}

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			row.receive.headerErr = errIssue38Header
			result := issue38Run(t, row.receive)

			assert.Equal(t, 1, result.offers, "Offers received")
			assert.Zero(t, result.reads, "Filesystem reads")
			if row.wantErr == "" {
				assert.ErrorIs(t, result.err, errIssue38Header)
				assert.Equal(t, 1, result.headers, "Response headers sent")
			} else {
				assert.EqualError(t, result.err, row.wantErr)
				assert.Zero(t, result.headers, "Response headers sent")
			}

			if row.receive.refresh {
				assert.Equal(t, []string{"old0"}, issue38Snapshots(t, result.state), "Target snapshots")
			}
		})
	}
}

// issue38Snapshot returns an offered snapshot of the profile "source-only", which the target doesn't have.
func issue38Snapshot(vm bool) *migration.Snapshot {
	snapshot := &migration.Snapshot{
		Name:         new("snap0"),
		Profiles:     []string{"source-only"},
		Architecture: new(int32(osarch.ARCH_64BIT_INTEL_X86)),
		Stateful:     new(false),
		Ephemeral:    new(false),
		CreationDate: new(time.Now().Unix()),
		LastUsedDate: new(int64(0)),
		ExpiryDate:   new(int64(0)),
	}

	localDevices := map[string]map[string]string{
		"root":  {"type": "disk", "path": "/", "pool": "srcpool"},
		"extra": {"type": "none"},
	}

	for name, config := range localDevices {
		device := &migration.Device{Name: new(name)}
		for key, value := range config {
			device.Config = append(device.Config, &migration.Config{Key: new(key), Value: new(value)})
		}

		snapshot.LocalDevices = append(snapshot.LocalDevices, device)
	}

	// Only VM offers carry the volume size.
	if vm {
		migration.SetSnapshotConfigValue(snapshot, "size", "8192")
	}

	return snapshot
}

// TestIssue455MigrateReceiveSnapshotProfiles checks that a received snapshot doesn't need the source's profiles on the target.
func TestIssue455MigrateReceiveSnapshotProfiles(t *testing.T) {
	rows := []struct {
		name       string
		lxc        bool
		noProfiles bool
	}{
		{name: "qemu-source-profile-missing"},
		{name: "lxc-source-profile-missing", lxc: true},
		{name: "qemu-profile-less-parent", noProfiles: true},
	}

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			result := issue38Run(t, issue38Receive{lxc: row.lxc, noProfiles: row.noProfiles, snapshot: issue38Snapshot(!row.lxc)})
			require.NoError(t, result.err)
			assert.Equal(t, 1, result.headers, "Response headers sent")
			assert.True(t, result.success, "Success response sent")

			snap, err := instance.LoadByProjectAndName(result.state, api.ProjectDefaultName, "vm1/snap0")
			require.NoError(t, err)
			assert.Equal(t, map[string]string{"type": "none"}, map[string]string(snap.LocalDevices()["extra"]), "Unrelated local device")

			_, root, err := internalInstance.GetRootDiskDevice(snap.ExpandedDevices().CloneNative())
			require.NoError(t, err)
			assert.Equal(t, "pool1", root["pool"], "The snapshot's root names the pool it's received into")
		})
	}
}
