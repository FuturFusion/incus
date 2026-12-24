//go:build linux && cgo && !agent

package storage

import (
	"context"
	"errors"
	"io"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	incus "github.com/lxc/incus/v7/client"
	"github.com/lxc/incus/v7/internal/migration"
	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/internal/server/db/cluster"
	"github.com/lxc/incus/v7/internal/server/events"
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
	errCustomVolumeRefreshDriverReached = errors.New("Refresh reached the driver")
	errCustomVolumeRefreshUnreachable   = errors.New("Cluster member unreachable")
	errCustomVolumeRefreshQueryFailed   = errors.New("Instance query failed")
)

// customVolumeRefreshDriver records the driver calls of a refresh and stops it at the data transfer.
type customVolumeRefreshDriver struct {
	drivers.Driver

	calls []string
}

// RefreshVolume records the call and stops the refresh.
func (d *customVolumeRefreshDriver) RefreshVolume(vol drivers.Volume, srcVol drivers.Volume, srcSnapshots []drivers.Volume, allowInconsistent bool, op *operations.Operation) error {
	d.calls = append(d.calls, "refresh "+vol.Name())

	return errCustomVolumeRefreshDriverReached
}

// DeleteVolumeSnapshot records the call and succeeds, so that snapshot pruning really removes the record.
func (d *customVolumeRefreshDriver) DeleteVolumeSnapshot(snapVol drivers.Volume, op *operations.Operation) error {
	d.calls = append(d.calls, "delete "+snapVol.Name())

	return nil
}

// CreateVolumeFromMigration records the call and stops the receive.
func (d *customVolumeRefreshDriver) CreateVolumeFromMigration(vol drivers.Volume, conn io.ReadWriteCloser, volTargetArgs localMigration.VolumeTargetArgs, preFiller *drivers.VolumeFiller, op *operations.Operation) error {
	d.calls = append(d.calls, "receive "+vol.Name())

	return errCustomVolumeRefreshDriverReached
}

// customVolumeRefreshInstance is a consumer instance as this member sees it.
type customVolumeRefreshInstance struct {
	instance.Instance

	running bool
}

// IsRunning returns whether the instance runs as seen from this member.
func (i *customVolumeRefreshInstance) IsRunning() bool {
	return i.running
}

// customVolumeRefreshServer is the cluster member hosting a remote consumer.
type customVolumeRefreshServer struct {
	incus.InstanceServer

	status api.StatusCode
	err    error
}

// GetInstance returns the instance with the member's status, or the member's error.
func (srv *customVolumeRefreshServer) GetInstance(name string) (*api.Instance, string, error) {
	if srv.err != nil {
		return nil, "", srv.err
	}

	return &api.Instance{Name: name, Status: srv.status.String(), StatusCode: srv.status}, "", nil
}

// customVolumeRefreshCase describes the consumer of the destination volume "dst" and the expected outcome.
type customVolumeRefreshCase struct {
	name          string
	consumer      string // How "dst" is attached: "", "device" or "profile".
	remote        bool   // The consumer is on cluster member "node2".
	running       bool   // Whether the consumer runs as seen from this member.
	remoteStatus  api.StatusCode
	remoteErr     error // Failure to connect to the member.
	queryErr      error // Failure of the member's answer.
	noDestination bool
	migration     bool
	wantErr       string // Empty when the refresh must reach the driver.
	wantConflict  bool
}

const customVolumeRefreshLocalError = `Cannot refresh custom volume "dst" in project "default" on pool "refreshpool" while it is used by running instance "c1" in project "default"`

var customVolumeRefreshCases = []customVolumeRefreshCase{
	{name: "no_consumer"},
	{name: "local_stopped", consumer: "device"},
	{name: "local_running", consumer: "device", running: true, wantErr: customVolumeRefreshLocalError, wantConflict: true},
	{name: "profile_running", consumer: "profile", running: true, wantErr: customVolumeRefreshLocalError, wantConflict: true},
	{name: "remote_stopped", consumer: "device", remote: true, remoteStatus: api.Stopped},
	{name: "remote_error_status", consumer: "device", remote: true, remoteStatus: api.Error},
	{name: "remote_running", consumer: "device", remote: true, remoteStatus: api.Running, wantErr: customVolumeRefreshLocalError + ` on cluster member "node2"`, wantConflict: true},
	{name: "remote_frozen", consumer: "device", remote: true, remoteStatus: api.Frozen, wantErr: customVolumeRefreshLocalError + ` on cluster member "node2"`, wantConflict: true},
	{name: "remote_unreachable", consumer: "device", remote: true, remoteErr: errCustomVolumeRefreshUnreachable, wantErr: `Failed checking whether instance "c1" in project "default" on cluster member "node2" is running: Cluster member unreachable`},
	{name: "remote_query_error", consumer: "device", remote: true, queryErr: errCustomVolumeRefreshQueryFailed, wantErr: `Failed checking whether instance "c1" in project "default" on cluster member "node2" is running: Instance query failed`},
	{name: "missing_destination", noDestination: true},
	{name: "migration_no_consumer", migration: true},
	{name: "migration_local_running", consumer: "device", running: true, migration: true, wantErr: customVolumeRefreshLocalError, wantConflict: true},
}

// customVolumeRefreshNewFixture returns a backend on a pool-wide pool holding "src" and "dst" (with the snapshot "dst/only"), and the consumer of the case.
func customVolumeRefreshNewFixture(t *testing.T, tc customVolumeRefreshCase) (*backend, *customVolumeRefreshDriver) {
	t.Helper()

	s, cleanup := state.NewTestState(t)
	t.Cleanup(cleanup)

	s.Events = events.NewServer(false, false, nil)

	previousRemoteDrivers := db.StorageRemoteDriverNames
	db.StorageRemoteDriverNames = func() []string { return []string{"lvmcluster"} }
	t.Cleanup(func() { db.StorageRemoteDriverNames = previousRemoteDrivers })

	previousLoad := instance.Load
	instance.Load = func(st *state.State, args db.InstanceArgs, p api.Project) (instance.Instance, error) {
		return &customVolumeRefreshInstance{running: tc.running}, nil
	}

	t.Cleanup(func() { instance.Load = previousLoad })

	previousConnect := ConnectIfInstanceIsRemote
	ConnectIfInstanceIsRemote = func(st *state.State, projectName string, instName string, r *http.Request) (incus.InstanceServer, error) {
		// The real helper opens a transaction: one made inside the consumer enumeration would wait for the only connection.
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		err := st.DB.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error { return nil })
		if err != nil {
			return nil, err
		}

		if tc.remoteErr != nil {
			return nil, tc.remoteErr
		}

		return &customVolumeRefreshServer{status: tc.remoteStatus, err: tc.queryErr}, nil
	}

	t.Cleanup(func() { ConnectIfInstanceIsRemote = previousConnect })

	var poolID int64
	var localName string
	err := s.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		var err error

		localName, err = tx.GetLocalNodeName(ctx)
		if err != nil {
			return err
		}

		_, err = tx.CreateNode("node2", "192.0.2.2:8443")
		if err != nil {
			return err
		}

		poolID, err = tx.CreateStoragePool(ctx, "refreshpool", "", "lvmcluster", nil)
		if err != nil {
			return err
		}

		created := time.Unix(1700000000, 0).UTC()
		_, err = tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, "src", "", db.StoragePoolVolumeTypeCustom, poolID, map[string]string{}, db.StoragePoolVolumeContentTypeFS, created)
		if err != nil {
			return err
		}

		if !tc.noDestination {
			_, err = tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, "dst", "", db.StoragePoolVolumeTypeCustom, poolID, map[string]string{}, db.StoragePoolVolumeContentTypeFS, created)
			if err != nil {
				return err
			}

			_, err = tx.CreateStorageVolumeSnapshot(ctx, api.ProjectDefaultName, "dst/only", "", db.StoragePoolVolumeTypeCustom, poolID, map[string]string{}, created.Add(time.Hour), time.Time{})
			if err != nil {
				return err
			}
		}

		if tc.consumer == "" {
			return nil
		}

		member := localName
		if tc.remote {
			member = "node2"
		}

		devices, err := cluster.APIToDevices(map[string]map[string]string{"data": {"type": "disk", "pool": "refreshpool", "source": "dst", "path": "/mnt"}})
		if err != nil {
			return err
		}

		instID, err := cluster.CreateInstance(ctx, tx.Tx(), cluster.Instance{Project: api.ProjectDefaultName, Name: "c1", Node: member, Type: instancetype.VM, Architecture: 1, CreationDate: created})
		if err != nil {
			return err
		}

		if tc.consumer == "device" {
			return cluster.CreateInstanceDevices(ctx, tx.Tx(), instID, devices)
		}

		profileID, err := cluster.CreateProfile(ctx, tx.Tx(), cluster.Profile{Project: api.ProjectDefaultName, Name: "data"})
		if err != nil {
			return err
		}

		err = cluster.CreateProfileDevices(ctx, tx.Tx(), profileID, devices)
		if err != nil {
			return err
		}

		return cluster.UpdateInstanceProfiles(ctx, tx.Tx(), int(instID), api.ProjectDefaultName, []string{"data"})
	})
	require.NoError(t, err)

	if tc.remote {
		s.ServerClustered = true
		s.ServerName = localName
	}

	driver, err := drivers.Load(s, "dir", "refreshpool", nil, logger.Log, nil, nil)
	require.NoError(t, err)

	d := &customVolumeRefreshDriver{Driver: driver}

	return &backend{id: poolID, name: "refreshpool", state: s, driver: d, logger: logger.Log}, d
}

// TestCustomVolumeRefreshInUse checks that a refresh is refused before it writes anything when a running instance uses the destination volume.
func TestCustomVolumeRefreshInUse(t *testing.T) {
	for _, tc := range customVolumeRefreshCases {
		t.Run(tc.name, func(t *testing.T) {
			b, d := customVolumeRefreshNewFixture(t, tc)

			var err error
			if tc.migration {
				err = b.CreateCustomVolumeFromMigration(api.ProjectDefaultName, nil, localMigration.VolumeTargetArgs{
					AllowDependentVolumes: true,
					Name:                  "dst",
					ContentType:           string(drivers.ContentTypeFS),
					Refresh:               true,
					MigrationType:         localMigration.Type{FSType: migration.MigrationFSType_RSYNC},
				}, nil)
			} else {
				err = b.RefreshCustomVolume(api.ProjectDefaultName, "", "dst", "", nil, "refreshpool", "src", !tc.noDestination, false, nil)
			}

			if tc.wantErr == "" {
				require.EqualError(t, err, errCustomVolumeRefreshDriverReached.Error())
				require.NotEmpty(t, d.calls)
				return
			}

			require.EqualError(t, err, tc.wantErr)
			require.Equal(t, tc.wantConflict, api.StatusErrorCheck(err, http.StatusConflict))
			require.Empty(t, d.calls)

			// Snapshot pruning must not have run either.
			_, err = VolumeDBGet(b, api.ProjectDefaultName, "dst/only", drivers.VolumeTypeCustom)
			require.NoError(t, err)
		})
	}
}
