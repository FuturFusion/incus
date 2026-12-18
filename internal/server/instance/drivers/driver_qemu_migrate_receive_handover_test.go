//go:build linux

package drivers

import (
	"bytes"
	"os"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestIssue115MigrateReceiveHandOverDone checks that a target whose guest started is done when only the source conversation fails.
func TestIssue115MigrateReceiveHandOverDone(t *testing.T) {
	if os.Geteuid() != 0 {
		t.Skip("Mounting requires root")
	}

	for _, row := range []string{"final-send", "source-disconnect"} {
		t.Run(row, func(t *testing.T) {
			observed, receiveErr := bug110MigrateReceiveRow(t, row)
			require.NoError(t, receiveErr)

			require.True(t, observed.recordExists, "Receive deleted the root volume record")
			require.True(t, observed.directoryExists, "Receive deleted the root volume directory")
			require.True(t, bytes.Equal(bytes.Repeat([]byte("N"), 8192), observed.data), "The root volume does not hold the received data")

			if row == "final-send" {
				require.Len(t, observed.controls, 1)
				require.True(t, observed.controls[0].success)
				require.Empty(t, observed.controls[0].message)
			} else {
				require.Empty(t, observed.controls, "Receive reported a failure to a source that already ended")
			}
		})
	}
}
