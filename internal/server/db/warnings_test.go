//go:build linux && cgo && !agent

package db_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/db"
	dbCluster "github.com/lxc/incus/v7/internal/server/db/cluster"
	"github.com/lxc/incus/v7/internal/server/db/warningtype"
)

// TestResolveWarningsByNodeAndProjectAndTypeAndEntity checks that repeated resolution preserves the resolution time.
func TestResolveWarningsByNodeAndProjectAndTypeAndEntity(t *testing.T) {
	for _, status := range []warningtype.Status{warningtype.StatusResolved, warningtype.StatusNew, warningtype.StatusAcknowledged} {
		t.Run(warningtype.Statuses[status], func(t *testing.T) {
			ctx := context.Background()
			tx, cleanup := db.NewTestClusterTx(t)
			defer cleanup()

			err := tx.UpsertWarning(ctx, "none", "", dbCluster.TypeNode, 1, warningtype.OfflineClusterMember, "msg")
			require.NoError(t, err)

			warnings, err := dbCluster.GetWarnings(ctx, tx.Tx())
			require.NoError(t, err)
			require.Len(t, warnings, 1)
			require.Equal(t, warningtype.StatusNew, warnings[0].Status)
			uuid := warnings[0].UUID

			resolve := func() error {
				return tx.ResolveWarningsByNodeAndProjectAndTypeAndEntity(ctx, "none", "", warningtype.OfflineClusterMember, dbCluster.TypeNode, 1)
			}

			old := time.Date(2000, time.January, 1, 0, 0, 0, 0, time.UTC)
			switch status {
			case warningtype.StatusResolved:
				require.NoError(t, resolve())
				_, err = tx.Tx().ExecContext(ctx, "UPDATE warnings SET updated_date = ? WHERE uuid = ?", old, uuid)
				require.NoError(t, err)

			case warningtype.StatusAcknowledged:
				require.NoError(t, tx.UpdateWarningStatus(uuid, warningtype.StatusAcknowledged))
			}

			require.NoError(t, resolve())
			warnings, err = dbCluster.GetWarnings(ctx, tx.Tx(), dbCluster.WarningFilter{UUID: &uuid})
			require.NoError(t, err)
			require.Len(t, warnings, 1)
			require.Equal(t, warningtype.StatusResolved, warnings[0].Status)
			if status == warningtype.StatusResolved {
				require.True(t, warnings[0].UpdatedDate.Equal(old))
			}
		})
	}
}
