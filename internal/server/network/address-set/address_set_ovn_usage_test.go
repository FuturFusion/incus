//go:build linux && cgo && !agent

package addressset

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/db"
	dbCluster "github.com/lxc/incus/v7/internal/server/db/cluster"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/logger"
)

// Only the identity methods are needed for the NIC exclusion.
type ovnAddressSetUsageInstance struct {
	instance.Instance
}

func (ovnAddressSetUsageInstance) Name() string {
	return "c1"
}

func (ovnAddressSetUsageInstance) Project() api.Project {
	return api.Project{Name: api.ProjectDefaultName}
}

func TestOVNAddressSetIsUsed(t *testing.T) {
	tests := []struct {
		name           string
		networkACLs    string
		nics           []string
		profile        bool
		bridge         bool
		excludeNetwork bool
		keepACLs       []string
		wantUsed       bool
	}{
		{name: "departing_nic", nics: []string{"eth0"}},
		{name: "kept_replacement", nics: []string{"eth0"}, keepACLs: []string{"acl-b"}, wantUsed: true},
		{name: "other_nic_same_network", nics: []string{"eth0", "eth1"}, wantUsed: true},
		{name: "network_assignment", networkACLs: "acl-a", wantUsed: true},
		{name: "profile_nic", nics: []string{"eth0"}, profile: true, wantUsed: true},
		{name: "ovn_scope", networkACLs: "acl-a", nics: []string{"eth1"}, profile: true, bridge: true},
		{name: "excluded_network", networkACLs: "acl-a", excludeNetwork: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := newTestState(t)
			err := s.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
				_, err := dbCluster.CreateNetworkAddressSet(ctx, tx.Tx(), dbCluster.NetworkAddressSet{
					Project:   api.ProjectDefaultName,
					Name:      "web",
					Addresses: []string{"10.67.1.20"},
				})
				if err != nil {
					return err
				}

				for _, name := range []string{"acl-a", "acl-b"} {
					_, err = dbCluster.CreateNetworkACL(ctx, tx.Tx(), dbCluster.NetworkACL{
						Project: api.ProjectDefaultName,
						Name:    name,
						Ingress: []api.NetworkACLRule{{Action: "allow", Source: "$web", State: "enabled"}},
					})
					if err != nil {
						return err
					}
				}

				networkType := db.NetworkTypeOVN
				if tt.bridge {
					networkType = db.NetworkTypeBridge
				}

				_, err = tx.CreateNetwork(ctx, api.ProjectDefaultName, "netA", "", networkType, map[string]string{"security.acls": tt.networkACLs})
				if err != nil {
					return err
				}

				if tt.bridge {
					_, err = dbCluster.CreateNetworkACL(ctx, tx.Tx(), dbCluster.NetworkACL{
						Project: api.ProjectDefaultName,
						Name:    "acl-subject",
						Ingress: []api.NetworkACLRule{{Action: "allow", Source: "acl-a", State: "enabled"}},
					})
					if err != nil {
						return err
					}

					_, err = tx.CreateNetwork(ctx, api.ProjectDefaultName, "netB", "", db.NetworkTypeOVN, map[string]string{"security.acls": "acl-subject"})
					if err != nil {
						return err
					}
				}

				if tt.profile {
					id, err := dbCluster.CreateProfile(ctx, tx.Tx(), dbCluster.Profile{Project: api.ProjectDefaultName, Name: "c1"})
					if err != nil {
						return err
					}

					err = dbCluster.CreateProfileDevices(ctx, tx.Tx(), id, map[string]dbCluster.Device{
						"eth0": {
							Name:   "eth0",
							Type:   dbCluster.TypeNIC,
							Config: map[string]string{"network": "netA", "security.acls": "acl-a"},
						},
					})
					if err != nil {
						return err
					}
				}

				if len(tt.nics) == 0 {
					return nil
				}

				id, err := dbCluster.CreateInstance(ctx, tx.Tx(), dbCluster.Instance{
					Project:      api.ProjectDefaultName,
					Name:         "c1",
					Node:         "none",
					Type:         instancetype.Container,
					Architecture: 1,
					CreationDate: time.Now(),
				})
				if err != nil {
					return err
				}

				devices := map[string]dbCluster.Device{}
				for _, name := range tt.nics {
					devices[name] = dbCluster.Device{
						Name:   name,
						Type:   dbCluster.TypeNIC,
						Config: map[string]string{"network": "netA", "security.acls": "acl-a"},
					}
				}

				return dbCluster.CreateInstanceDevices(ctx, tx.Tx(), id, devices)
			})
			require.NoError(t, err)

			var ignoreUsageType any = ovnAddressSetUsageInstance{}
			ignoreUsageNicName := "eth0"
			if tt.excludeNetwork {
				ignoreUsageType = &api.Network{Name: "netA"}
				ignoreUsageNicName = ""
			}

			used, err := ovnAddressSetIsUsed(s, api.ProjectDefaultName, "web", ignoreUsageType, ignoreUsageNicName, tt.keepACLs)
			assert.NoError(t, err)
			assert.Equal(t, tt.wantUsed, used)
		})
	}

	t.Run("invalid_exclusion", func(t *testing.T) {
		err := OVNDeleteAddressSetsViaACLs(nil, logger.AddContext(logger.Ctx{}), nil, api.ProjectDefaultName, nil, &api.Network{Name: "netA"}, "eth0")
		assert.ErrorContains(t, err, "ignoreUsageNicName")
	})
}
