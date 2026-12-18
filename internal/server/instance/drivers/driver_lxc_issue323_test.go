package drivers

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	liblxc "github.com/lxc/go-lxc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/internal/server/instance"
)

// TestIssue323LxcReceiveStartSnapshot checks that a container restored as a migration target takes no @startup snapshot while a stateful start does.
func TestIssue323LxcReceiveStartSnapshot(t *testing.T) {
	rows := []struct {
		name      string
		function  string
		dumpDir   string
		fail      bool
		snapshots int
	}{
		{name: "migration-failure", function: "migration", dumpDir: "final", fail: true},
		{name: "migration-success", function: "migration", dumpDir: "final"},
		{name: "snapshot-control", function: "snapshot", snapshots: 1},
	}

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			// A stateful container keeps its state directory through startCommon.
			fixture := issue395NewRestoreFixture(t, "lxc", "issue323-"+row.name, true, false, row.fail)
			d, ok := fixture.inst.(*lxc)
			require.True(t, ok)
			d.expandedConfig["snapshots.schedule"] = "@startup"

			stateDir := d.StatePath()
			if row.dumpDir != "" {
				stateDir = filepath.Join(d.StatePath(), row.dumpDir)
				require.NoError(t, os.MkdirAll(stateDir, 0o700))
				require.NoError(t, os.WriteFile(filepath.Join(stateDir, issue395SentinelName), []byte("checkpoint\n"), 0o600))
			}

			err := d.migrate(&instance.CriuMigrationArgs{Cmd: liblxc.MIGRATE_RESTORE, StateDir: d.StatePath(), Function: row.function, DumpDir: row.dumpDir})
			if row.fail {
				assert.ErrorContains(t, err, "forkmigrate")
			} else {
				assert.NoError(t, err)
			}

			calls, err := os.ReadFile(fixture.callsPath)
			require.NoError(t, err)
			args := strings.Split(strings.TrimSpace(string(calls)), "\n")
			if assert.Len(t, args, 6, "One restore call") {
				assert.Equal(t, "forkmigrate", args[0])
				assert.Equal(t, stateDir, args[4])
			}

			var snapshots int
			err = d.state.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
				return tx.Tx().QueryRowContext(ctx, "SELECT count(*) FROM instances_snapshots").Scan(&snapshots)
			})
			require.NoError(t, err)
			assert.Equal(t, row.snapshots, snapshots, "Instance snapshot records")
		})
	}
}
