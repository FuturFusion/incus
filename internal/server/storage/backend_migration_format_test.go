//go:build linux && cgo && !agent

package storage

import (
	"context"
	"errors"
	"io"
	"maps"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/migration"
	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/internal/server/db/cluster"
	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	localMigration "github.com/lxc/incus/v7/internal/server/migration"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/state"
	"github.com/lxc/incus/v7/internal/server/storage/drivers"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/logger"
)

var (
	errDriverReceiver = errors.New("Driver receiver called")
	errQcow2Receiver  = errors.New("Qcow2 receiver called")
)

// migrationDispatchDriver reports chosen pool properties and records the calls of the driver's own migration receiver.
type migrationDispatchDriver struct {
	drivers.Driver

	targetFormat string
	remote       bool
	received     []drivers.Volume
}

// Info returns the embedded driver's info with the chosen pool properties.
func (d *migrationDispatchDriver) Info() drivers.Info {
	info := d.Driver.Info()
	info.TargetFormat = d.targetFormat
	info.Remote = d.remote

	return info
}

// CreateVolumeFromMigration records the volume and stops the migration.
func (d *migrationDispatchDriver) CreateVolumeFromMigration(vol drivers.Volume, conn io.ReadWriteCloser, volTargetArgs localMigration.VolumeTargetArgs, preFiller *drivers.VolumeFiller, op *operations.Operation) error {
	d.received = append(d.received, vol)

	return errDriverReceiver
}

// migrationTestInstance is a VM providing only what the migration receiver uses before it picks its receive path.
type migrationTestInstance struct {
	instance.Instance
}

// Project returns the default project.
func (i *migrationTestInstance) Project() api.Project {
	return api.Project{Name: api.ProjectDefaultName}
}

// ID returns the instance ID.
func (i *migrationTestInstance) ID() int {
	return 1
}

// Name returns the instance name.
func (i *migrationTestInstance) Name() string {
	return "vol"
}

// Type returns the VM type.
func (i *migrationTestInstance) Type() instancetype.Type {
	return instancetype.VM
}

// IsRunning reports the VM as stopped.
func (i *migrationTestInstance) IsRunning() bool {
	return false
}

// IsSnapshot returns false.
func (i *migrationTestInstance) IsSnapshot() bool {
	return false
}

// ExpandedDevices returns a root disk on the test pool.
func (i *migrationTestInstance) ExpandedDevices() deviceConfig.Devices {
	return deviceConfig.Devices{"root": deviceConfig.Device{"type": "disk", "path": "/", "pool": "dispatch"}}
}

// Snapshots returns no snapshots.
func (i *migrationTestInstance) Snapshots() ([]instance.Instance, error) {
	return nil, nil
}

type migrationDispatchCase struct {
	name           string
	targetFormat   string
	remote         bool
	volConfig      map[string]string
	clusterMoveSrc string
	wantDriver     bool
}

var migrationDispatchCases = []migrationDispatchCase{
	{name: "raw", targetFormat: drivers.BlockVolumeTypeQcow2, remote: true, volConfig: map[string]string{"block.type": drivers.BlockVolumeTypeRaw}, wantDriver: true},
	{name: "qcow2", targetFormat: drivers.BlockVolumeTypeQcow2, remote: true, volConfig: map[string]string{"block.type": drivers.BlockVolumeTypeQcow2}, wantDriver: false},
	{name: "other_driver", volConfig: map[string]string{}, wantDriver: true},
	{name: "remote_member_move", targetFormat: drivers.BlockVolumeTypeQcow2, remote: true, volConfig: map[string]string{"block.type": drivers.BlockVolumeTypeQcow2}, clusterMoveSrc: "node1", wantDriver: true},
}

// newMigrationDispatchTestBackend returns a backend on a mock driver holding the block volume "vol" of the given type.
func newMigrationDispatchTestBackend(t *testing.T, tc migrationDispatchCase, volType int) (*backend, *migrationDispatchDriver) {
	t.Helper()

	s, cleanup := state.NewTestState(t)
	t.Cleanup(cleanup)

	previousRemoteDrivers := db.StorageRemoteDriverNames
	db.StorageRemoteDriverNames = func() []string { return nil }
	t.Cleanup(func() { db.StorageRemoteDriverNames = previousRemoteDrivers })

	var poolID int64
	err := s.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		var err error
		poolID, err = tx.CreateStoragePool(ctx, "dispatch", "", "dir", nil)
		if err != nil {
			return err
		}

		if volType == db.StoragePoolVolumeTypeVM {
			_, err = cluster.CreateInstance(ctx, tx.Tx(), cluster.Instance{
				Project: api.ProjectDefaultName, Name: "vol", Node: "none", Type: instancetype.VM, Architecture: 1,
			})
			if err != nil {
				return err
			}
		}

		_, err = tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, "vol", "", volType, poolID, maps.Clone(tc.volConfig), db.StoragePoolVolumeContentTypeBlock, time.Unix(1700000000, 0).UTC())
		return err
	})
	require.NoError(t, err)

	driver, err := drivers.Load(s, "dir", "dispatch", nil, logger.Log, nil, nil)
	require.NoError(t, err)

	d := &migrationDispatchDriver{Driver: driver, targetFormat: tc.targetFormat, remote: tc.remote}

	return &backend{id: poolID, name: "dispatch", state: s, driver: d, logger: logger.Log}, d
}

// TestCreateCustomVolumeFromMigrationBlockType checks that a custom block volume is received in the format of its own block.type, not the pool's.
func TestCreateCustomVolumeFromMigrationBlockType(t *testing.T) {
	for _, tc := range migrationDispatchCases {
		t.Run(tc.name, func(t *testing.T) {
			b, d := newMigrationDispatchTestBackend(t, tc, db.StoragePoolVolumeTypeCustom)

			err := b.CreateCustomVolumeFromMigration(api.ProjectDefaultName, nil, localMigration.VolumeTargetArgs{
				AllowDependentVolumes: true,
				Name:                  "vol",
				ContentType:           string(drivers.ContentTypeBlock),
				Refresh:               true,
				MigrationType:         localMigration.Type{FSType: migration.MigrationFSType_BLOCK_AND_RSYNC},
				ClusterMoveSourceName: tc.clusterMoveSrc,
			}, nil)

			if !tc.wantDriver {
				// The qcow2 receiver stops at its instance lookup on the mock pool.
				require.Empty(t, d.received)
				require.ErrorContains(t, err, "Pool is not a backend")
				return
			}

			require.ErrorIs(t, err, errDriverReceiver)
			require.Len(t, d.received, 1)
			require.Equal(t, drivers.VolumeTypeCustom, d.received[0].Type())
			require.Equal(t, drivers.ContentTypeBlock, d.received[0].ContentType())
			require.Equal(t, tc.volConfig["block.type"], d.received[0].Config()["block.type"])
		})
	}
}

// TestCreateInstanceFromMigrationBlockType checks that a VM volume is received in the format of its own block.type, not the pool's.
func TestCreateInstanceFromMigrationBlockType(t *testing.T) {
	for _, tc := range migrationDispatchCases {
		t.Run(tc.name, func(t *testing.T) {
			b, d := newMigrationDispatchTestBackend(t, tc, db.StoragePoolVolumeTypeVM)

			// The qcow2 receiver loads the instance first, stop it there.
			loadCalls := 0
			previousLoad := instance.Load
			instance.Load = func(s *state.State, args db.InstanceArgs, p api.Project) (instance.Instance, error) {
				loadCalls++
				return nil, errQcow2Receiver
			}

			t.Cleanup(func() { instance.Load = previousLoad })

			err := b.CreateInstanceFromMigration(&migrationTestInstance{}, nil, localMigration.VolumeTargetArgs{
				AllowDependentVolumes: true,
				Refresh:               true,
				MigrationType:         localMigration.Type{FSType: migration.MigrationFSType_BLOCK_AND_RSYNC},
				ClusterMoveSourceName: tc.clusterMoveSrc,
			}, nil)

			if !tc.wantDriver {
				require.Empty(t, d.received)
				require.Equal(t, 1, loadCalls)
				require.ErrorIs(t, err, errQcow2Receiver)
				return
			}

			require.ErrorIs(t, err, errDriverReceiver)
			require.Zero(t, loadCalls)
			require.Len(t, d.received, 1)
			require.Equal(t, drivers.VolumeTypeVM, d.received[0].Type())
			require.Equal(t, drivers.ContentTypeBlock, d.received[0].ContentType())
			require.Equal(t, tc.volConfig["block.type"], d.received[0].Config()["block.type"])
		})
	}
}
