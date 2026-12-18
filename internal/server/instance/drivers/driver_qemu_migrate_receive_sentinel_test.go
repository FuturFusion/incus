//go:build linux

package drivers

import (
	"errors"
	"os"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/instance"
)

func TestBug110MigrateReceiveCommittedSentinel(t *testing.T) {
	if os.Geteuid() != 0 {
		t.Skip("Mounting requires root")
	}

	for _, row := range []string{"final-send", "source-disconnect", "start-fails-before-release", "live-success"} {
		t.Run(row, func(t *testing.T) {
			_, receiveErr := bug110MigrateReceiveRow(t, row)

			switch row {
			case "final-send", "source-disconnect":
				require.True(t, errors.Is(receiveErr, instance.ErrMigrationTargetExecutionCommitted))

			case "start-fails-before-release":
				require.ErrorIs(t, receiveErr, errBug110Start)
				require.False(t, errors.Is(receiveErr, instance.ErrMigrationTargetExecutionCommitted))

			case "live-success":
				require.NoError(t, receiveErr)
				require.False(t, errors.Is(receiveErr, instance.ErrMigrationTargetExecutionCommitted))
			}
		})
	}
}
