//go:build linux && cgo && !agent

package device

import (
	"context"
	"errors"
	"fmt"
	"testing"

	cowsqlCluster "github.com/cowsql/go-cowsql/cluster"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/cluster/request"
	"github.com/lxc/incus/v7/internal/server/db"
	addressset "github.com/lxc/incus/v7/internal/server/network/address-set"
	"github.com/lxc/incus/v7/shared/api"
)

// A member-down refusal of an address-set update must leave the local firewall and the OVN sets untouched.
func TestIssue334BridgedAddressSetUpdateMemberDown(t *testing.T) {
	peerDown := errors.New("peer node 192.0.2.9:8443 is down")

	ovnAddresses := func(t *testing.T, f *ovnSharedACLFixture) ([]string, bool) {
		t.Helper()
		set, found := f.snapshot(t).sets[fmt.Sprintf("incus_set%d_ip4", f.setIDs["db"])]
		return set.Addresses, found
	}

	appliedAddresses := func(record *bridgedSharedACLFirewall, table string, name string) ([]string, bool) {
		for _, call := range record.sets {
			if call.table != table {
				continue
			}

			for _, set := range call.sets {
				if set.Name == name {
					return set.Addresses, true
				}
			}
		}

		return nil, false
	}

	tests := []struct {
		name       string
		network    bool // Set db used by bridge br0 (inet) and OVN ovn1, else set tset used by an instance NIC on br0 (bridge).
		down       bool
		clientType request.ClientType
	}{
		{name: "network-and-ovn/down", network: true, down: true, clientType: request.ClientTypeNormal},
		{name: "instance-nic/down", down: true, clientType: request.ClientTypeNormal},
		{name: "network-and-ovn/up", network: true, clientType: request.ClientTypeNormal},
		{name: "instance-nic/up", clientType: request.ClientTypeNormal},
		{name: "notified", down: true, clientType: request.ClientTypeNotifier},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f, record := bridgedSharedACLSetup(t)
			projectName, setName, table := "tenant", "tset", "bridge"
			if tt.network {
				projectName, setName, table = api.ProjectDefaultName, "db", "inet"
				err := f.s.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
					_, bridge, _, err := tx.GetNetworkInAnyState(ctx, api.ProjectDefaultName, "br0")
					if err != nil {
						return err
					}

					bridge.Config["security.acls"] = "acl-z"
					return tx.UpdateNetwork(ctx, api.ProjectDefaultName, "br0", bridge.Description, bridge.Config)
				})
				require.NoError(t, err)
				addresses, found := ovnAddresses(t, f)
				require.True(t, found)
				require.Equal(t, []string{"10.27.9.2/32"}, addresses)
			} else {
				bridgedSharedACLAddressSet(t, f, "instance")
			}

			entry, err := addressset.LoadByName(f.s, projectName, setName)
			require.NoError(t, err)
			before := entry.Info().NetworkAddressSetPut
			require.Equal(t, []string{"10.27.9.2"}, before.Addresses)
			put := before
			if tt.clientType == request.ClientTypeNormal {
				put.Addresses = []string{"10.27.9.77"}
			}

			gateway := &parentACLGateway{}
			if tt.down {
				gateway.err = peerDown
			}

			f.s.Cluster = gateway
			*record = bridgedSharedACLFirewall{}
			err = entry.Update(&put, tt.clientType)

			// A normal update with a member down is refused and keeps the old addresses everywhere.
			refused := tt.down && tt.clientType == request.ClientTypeNormal
			expected := put
			if refused {
				assert.EqualError(t, err, peerDown.Error())
				expected = before
			} else {
				assert.NoError(t, err)
			}

			reloaded, err := addressset.LoadByName(f.s, projectName, setName)
			require.NoError(t, err)
			assert.Equal(t, expected, entry.Info().NetworkAddressSetPut)
			assert.Equal(t, expected, reloaded.Info().NetworkAddressSetPut)

			if refused {
				assert.Empty(t, record.sets)
			} else {
				addresses, found := appliedAddresses(record, table, setName)
				assert.True(t, found, "No %s firewall application of %s", table, setName)
				assert.Equal(t, expected.Addresses, addresses)
			}

			if tt.network {
				addresses, found := ovnAddresses(t, f)
				assert.True(t, found)
				assert.Equal(t, []string{expected.Addresses[0] + "/32"}, addresses)
			}

			if tt.clientType == request.ClientTypeNormal {
				assert.Equal(t, []cowsqlCluster.NotifierPolicy{cowsqlCluster.NotifyAll}, gateway.policies)
			} else {
				assert.Empty(t, gateway.policies)
			}

			sends := 0
			if !tt.down {
				sends = 1
			}

			assert.Equal(t, sends, gateway.sends)
		})
	}
}
