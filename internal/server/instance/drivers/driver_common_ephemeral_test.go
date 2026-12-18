package drivers

import (
	"context"
	"database/sql"
	"maps"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/db"
	dbCluster "github.com/lxc/incus/v7/internal/server/db/cluster"
	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/shared/api"
)

// TestSetEphemeralPreservesInstanceState checks that only the stored and local ephemeral flags change.
func TestSetEphemeralPreservesInstanceState(t *testing.T) {
	tests := []struct {
		name      string
		stored    bool
		local     bool
		requested bool
		fail      bool
	}{
		{name: "enable", stored: false, local: false, requested: true},
		{name: "disable", stored: true, local: true, requested: false},
		{name: "already-set-locally", stored: false, local: true, requested: true},
		{name: "database-failure", stored: false, local: false, requested: true, fail: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			inst, s := issue114Instance(t, "qemu", "ephemeral-helper", tt.stored, nil)
			d, ok := inst.(*qemu)
			require.True(t, ok)

			storedConfig := map[string]string{"user.state": "database", "volatile.last_state.ready": "false"}
			storedDevices := deviceConfig.Devices{
				"root": {"type": "disk", "path": "/", "pool": "pool1"},
				"data": {"type": "disk", "path": "/data", "source": "/stored"},
			}

			devices, err := dbCluster.APIToDevices(storedDevices.CloneNative())
			require.NoError(t, err)

			err = s.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
				record, err := dbCluster.GetInstance(ctx, tx.Tx(), d.project.Name, d.name)
				if err != nil {
					return err
				}

				record.Description = "database description"
				record.Stateful = true
				record.ExpiryDate = sql.NullTime{Time: time.Date(2030, time.January, 1, 0, 0, 0, 0, time.UTC), Valid: true}
				err = dbCluster.UpdateInstance(ctx, tx.Tx(), d.project.Name, d.name, *record)
				if err != nil {
					return err
				}

				err = dbCluster.UpdateInstanceConfig(ctx, tx.Tx(), int64(d.id), storedConfig)
				if err != nil {
					return err
				}

				err = dbCluster.UpdateInstanceDevices(ctx, tx.Tx(), int64(d.id), devices)
				if err != nil {
					return err
				}

				_, err = dbCluster.CreateProfile(ctx, tx.Tx(), dbCluster.Profile{
					Project:     d.project.Name,
					Name:        "stored-profile",
					Description: "database profile",
				})
				if err != nil {
					return err
				}

				return dbCluster.UpdateInstanceProfiles(ctx, tx.Tx(), d.id, d.project.Name, []string{"stored-profile"})
			})
			require.NoError(t, err)

			before := issue344ReadStoredInstance(t, d)
			staleConfig := map[string]string{"user.state": "receiver", "volatile.last_state.ready": "true"}
			staleDevices := deviceConfig.Devices{"stale": {"type": "disk", "path": "/stale", "source": "/receiver"}}
			staleProfiles := []api.Profile{{Name: "receiver-profile"}}
			d.ephemeral = tt.local
			d.description = "receiver description"
			d.architecture = 0
			d.localConfig = maps.Clone(staleConfig)
			d.expandedConfig = maps.Clone(staleConfig)
			d.localDevices = staleDevices.Clone()
			d.expandedDevices = staleDevices.Clone()
			d.profiles = staleProfiles

			marker := ""
			if tt.fail {
				marker = issue344RejectEphemeralUpdates(t, d)
			}

			err = d.setEphemeral(tt.requested)
			expected := before
			expectedLocal := tt.local
			if tt.fail {
				require.ErrorContains(t, err, marker)
			} else {
				require.NoError(t, err)
				expected.record.Ephemeral = tt.requested
				expectedLocal = tt.requested
			}

			require.Equal(t, expected, issue344ReadStoredInstance(t, d))
			require.Equal(t, expectedLocal, d.IsEphemeral())
			require.Equal(t, staleConfig, d.LocalConfig())
			require.Equal(t, staleConfig, d.ExpandedConfig())
			require.Equal(t, staleDevices, d.LocalDevices())
			require.Equal(t, staleProfiles, d.Profiles())
			require.Equal(t, "receiver description", d.Description())
			require.Zero(t, d.Architecture())
		})
	}
}
