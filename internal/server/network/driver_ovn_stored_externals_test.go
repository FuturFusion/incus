//go:build linux && cgo && !agent

package network

import (
	"context"
	"maps"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/db"
	dbCluster "github.com/lxc/incus/v7/internal/server/db/cluster"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/instance/operationlock"
	"github.com/lxc/incus/v7/internal/server/state"
	"github.com/lxc/incus/v7/shared/api"
)

// storedExternalsInstance is an instance of which only the name is asked.
type storedExternalsInstance struct {
	instance.Instance

	name string
}

// Name returns the instance's name.
func (i *storedExternalsInstance) Name() string { return i.name }

// A restricted project without allowed subnets keeps the external addresses and routes its NICs have.
func TestOVNInstanceDeviceStoredExternals(t *testing.T) {
	c, cleanup := db.NewTestCluster(t)
	defer cleanup()

	err := c.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		for name, devices := range map[string]map[string]dbCluster.Device{
			"c1": {
				"eth0":  {Name: "eth0", Type: dbCluster.TypeNIC, Config: map[string]string{"network": "ovn1", "ipv4.routes.external": "10.0.1.0/30, 10.0.2.0/30"}},
				"eth1":  {Name: "eth1", Type: dbCluster.TypeNIC, Config: map[string]string{"network": "ovn1", "ipv4.address.external": "10.0.3.1"}},
				"other": {Name: "other", Type: dbCluster.TypeNIC, Config: map[string]string{"network": "ovn2", "ipv4.routes.external": "10.0.4.0/30"}},
			},
			"c2": {
				"eth0": {Name: "eth0", Type: dbCluster.TypeNIC, Config: map[string]string{"network": "ovn1", "ipv4.routes.external": "10.0.5.0/30"}},
			},
		} {
			id, err := dbCluster.CreateInstance(ctx, tx.Tx(), dbCluster.Instance{Project: api.ProjectDefaultName, Name: name, Node: "none", Type: instancetype.Container, Architecture: 1, CreationDate: time.Now()})
			if err != nil {
				return err
			}

			err = dbCluster.CreateInstanceDevices(ctx, tx.Tx(), id, devices)
			if err != nil {
				return err
			}
		}

		return nil
	})
	require.NoError(t, err)

	c1 := &storedExternalsInstance{name: "c1"}

	for _, tt := range []struct {
		name       string
		inst       instance.Instance
		device     string
		creating   bool
		serverName string
		want       []string
	}{
		{name: "nic", inst: c1, device: "eth0", serverName: "none", want: []string{"10.0.1.0/30", "10.0.2.0/30"}},
		{name: "address", inst: c1, device: "eth1", serverName: "none", want: []string{"10.0.3.1"}},
		{name: "other-network", inst: c1, device: "other", serverName: "none"},
		{name: "unknown-instance", device: "eth0", serverName: "none", want: []string{"10.0.1.0/30", "10.0.2.0/30", "10.0.5.0/30"}},
		{name: "unknown-instance-and-nic", serverName: "none"},
		{name: "restore", inst: c1, serverName: "none", want: []string{"10.0.1.0/30", "10.0.2.0/30", "10.0.3.1"}},
		{name: "being-created", inst: c1, device: "eth0", creating: true, serverName: "none"},
		{name: "move-target", inst: c1, device: "eth0", creating: true, serverName: "target", want: []string{"10.0.1.0/30", "10.0.2.0/30"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			n := &ovn{common: common{name: "ovn1", project: api.ProjectDefaultName, state: &state.State{DB: &db.DB{Cluster: c}, ServerName: tt.serverName}}}

			if tt.creating {
				op, err := operationlock.Create(api.ProjectDefaultName, "c1", nil, operationlock.ActionCreate, false, false)
				require.NoError(t, err)
				defer op.Done(nil)
			}

			stored, err := n.instanceDeviceStoredExternals(api.ProjectDefaultName, tt.inst, tt.device)
			require.NoError(t, err)
			require.Equal(t, tt.want, slices.Sorted(maps.Keys(stored)))
		})
	}
}
