package cluster

import (
	"context"
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/db"
	dbCluster "github.com/lxc/incus/v7/internal/server/db/cluster"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/state"
	"github.com/lxc/incus/v7/shared/api"
)

// testRemoteMemberAddress is the address of the remote member in the routing tests. The tests mark it unavailable,
// so a decision to route a request there fails at once in Connect, before any network or certificate use.
const testRemoteMemberAddress = "192.0.2.122:8443"

// TestConnectIfVolumeIsRemoteSnapshotRouting checks that an untargeted request for a snapshot of a pool-wide custom
// volume is routed to the member of the instance that uses the parent volume, like a request for the volume itself.
func TestConnectIfVolumeIsRemoteSnapshotRouting(t *testing.T) {
	previousRemoteDrivers := db.StorageRemoteDriverNames
	db.StorageRemoteDriverNames = func() []string { return []string{"ceph"} }
	t.Cleanup(func() { db.StorageRemoteDriverNames = previousRemoteDrivers })

	listenersLock.Lock()
	_, hasListener := listeners[testRemoteMemberAddress]
	previousUnavailable, hadUnavailable := listenersUnavailable[testRemoteMemberAddress]
	listenersUnavailable[testRemoteMemberAddress] = true
	listenersLock.Unlock()

	t.Cleanup(func() {
		listenersLock.Lock()
		defer listenersLock.Unlock()

		if hadUnavailable {
			listenersUnavailable[testRemoteMemberAddress] = previousUnavailable
		} else {
			delete(listenersUnavailable, testRemoteMemberAddress)
		}
	})

	require.False(t, hasListener, "Unexpected event listener for %q", testRemoteMemberAddress)

	errUnavailable := "Target cluster member is unavailable"

	tests := []struct {
		name            string
		driver          string   // "ceph" gives pool-wide volumes, "dir" member-local ones.
		instanceMembers []string // Each listed member ("local" or "remote") has an instance using vol1.
		remoteVolume    bool     // Move vol1 and its snapshot to the remote member, then create a new local vol1.
		volumeName      string
		wantErr         string
		wantNotFound    bool
	}{
		{name: "pool-wide snapshot attached on remote member", driver: "ceph", instanceMembers: []string{"remote"}, volumeName: "vol1/snap0", wantErr: errUnavailable},
		{name: "pool-wide volume attached on remote member", driver: "ceph", instanceMembers: []string{"remote"}, volumeName: "vol1", wantErr: errUnavailable},
		{name: "pool-wide snapshot unattached", driver: "ceph", volumeName: "vol1/snap0"},
		{name: "pool-wide snapshot attached on local member", driver: "ceph", instanceMembers: []string{"local"}, volumeName: "vol1/snap0"},
		{name: "pool-wide snapshot attached on local and remote members", driver: "ceph", instanceMembers: []string{"local", "remote"}, volumeName: "vol1/snap0"},
		{name: "pool-wide missing snapshot", driver: "ceph", instanceMembers: []string{"remote"}, volumeName: "vol1/missing", wantNotFound: true},
		{name: "member-local snapshot on local member", driver: "dir", instanceMembers: []string{"remote"}, volumeName: "vol1/snap0"},
		{name: "member-local snapshot only on remote member", driver: "dir", remoteVolume: true, volumeName: "vol1/snap0", wantErr: errUnavailable},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c, cleanup := db.NewTestCluster(t)
			defer cleanup()

			var localName string
			err := c.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
				var err error
				localName, err = tx.GetLocalNodeName(ctx)
				if err != nil {
					return err
				}

				remoteID, err := tx.CreateNode("remote", testRemoteMemberAddress)
				if err != nil {
					return err
				}

				poolID, err := tx.CreateStoragePool(ctx, "pool1", "", tt.driver, map[string]string{})
				if err != nil {
					return err
				}

				volumeID, err := tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, "vol1", "", db.StoragePoolVolumeTypeCustom, poolID, map[string]string{}, db.StoragePoolVolumeContentTypeBlock, time.Now())
				if err != nil {
					return err
				}

				_, err = tx.CreateStorageVolumeSnapshot(ctx, api.ProjectDefaultName, "vol1/snap0", "", db.StoragePoolVolumeTypeCustom, poolID, map[string]string{}, time.Now(), time.Time{})
				if err != nil {
					return err
				}

				if tt.remoteVolume {
					_, err = tx.Tx().ExecContext(ctx, "UPDATE storage_volumes SET node_id = ? WHERE id = ?", remoteID, volumeID)
					if err != nil {
						return err
					}

					_, err = tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, "vol1", "", db.StoragePoolVolumeTypeCustom, poolID, map[string]string{}, db.StoragePoolVolumeContentTypeBlock, time.Now())
					if err != nil {
						return err
					}
				}

				for i, member := range tt.instanceMembers {
					node := localName
					if member == "remote" {
						node = "remote"
					}

					instanceID, err := dbCluster.CreateInstance(ctx, tx.Tx(), dbCluster.Instance{Project: api.ProjectDefaultName, Name: fmt.Sprintf("vm%d", i), Node: node, Type: instancetype.VM, Architecture: 1, CreationDate: time.Now()})
					if err != nil {
						return err
					}

					devices, err := dbCluster.APIToDevices(map[string]map[string]string{"data": {"type": "disk", "pool": "pool1", "source": "vol1", "path": "/mnt"}})
					if err != nil {
						return err
					}

					err = dbCluster.CreateInstanceDevices(ctx, tx.Tx(), instanceID, devices)
					if err != nil {
						return err
					}
				}

				return nil
			})
			require.NoError(t, err)

			s := &state.State{DB: &db.DB{Cluster: c}, ServerName: localName, ServerClustered: true}

			client, err := ConnectIfVolumeIsRemote(s, "pool1", api.ProjectDefaultName, tt.volumeName, db.StoragePoolVolumeTypeCustom, nil, nil, nil)
			require.Nil(t, client)

			switch {
			case tt.wantNotFound:
				require.True(t, api.StatusErrorCheck(err, http.StatusNotFound), "Expected a not found error, got: %v", err)
			case tt.wantErr != "":
				require.EqualError(t, err, tt.wantErr)
			default:
				require.NoError(t, err)
			}
		})
	}
}
