//go:build linux && cgo && !agent

package device

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/db"
	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/state"
	"github.com/lxc/incus/v7/shared/api"
)

// sriovValidationInstance is a VM config reader for SR-IOV NIC validation.
type sriovValidationInstance struct {
	instance.ConfigReader
}

// Type returns the VM instance type.
func (sriovValidationInstance) Type() instancetype.Type {
	return instancetype.VM
}

// TestNICSRIOVValidateNetworkType checks the error for a managed network of another type.
func TestNICSRIOVValidateNetworkType(t *testing.T) {
	c, cleanup := db.NewTestCluster(t)
	t.Cleanup(cleanup)

	err := c.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		for _, n := range []struct {
			name    string
			netType db.NetworkType
			config  map[string]string
		}{
			{name: "br326", netType: db.NetworkTypeBridge, config: map[string]string{}},
			{name: "mv326", netType: db.NetworkTypeMacvlan, config: map[string]string{"parent": "eth0"}},
			{name: "sr326", netType: db.NetworkTypeSriov, config: map[string]string{"parent": "eth0"}},
		} {
			_, err := tx.CreateNetwork(ctx, api.ProjectDefaultName, n.name, "", n.netType, n.config)
			if err != nil {
				return err
			}
		}

		return nil
	})
	require.NoError(t, err)

	validateNIC := func(networkName string) (*nicSRIOV, error) {
		d := &nicSRIOV{deviceCommon: deviceCommon{
			config: deviceConfig.Device{"type": "nic", "network": networkName},
			state:  &state.State{DB: &db.DB{Cluster: c}},
		}}

		return d, d.validateConfig(sriovValidationInstance{}, false)
	}

	t.Run("bridge", func(t *testing.T) {
		_, err := validateNIC("br326")
		require.EqualError(t, err, "Specified network must be of type sriov")
	})

	t.Run("macvlan", func(t *testing.T) {
		_, err := validateNIC("mv326")
		require.EqualError(t, err, "Specified network must be of type sriov")
	})

	t.Run("sriov", func(t *testing.T) {
		d, err := validateNIC("sr326")
		require.NoError(t, err)
		require.Equal(t, "eth0", d.config["parent"])
	})
}
