//go:build linux

package drivers

import (
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/instance/drivers/qmp"
)

// TestIssue835AfterRollback checks the restart decision after the sender has rolled back.
func TestIssue835AfterRollback(t *testing.T) {
	for _, tc := range []struct {
		name      string
		stop      bool
		releaseAt int
		probeErr  error
		wantErr   error
	}{
		{name: "stop", stop: true},
		{name: "released", releaseAt: 1, wantErr: errIssue835Mount},
		{name: "probe-error", probeErr: errors.New("probe failed"), wantErr: errIssue835Locked},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := issue835VM(t)
			pool := issue835Wrap(t, d)
			pool.held = true
			pool.releaseAt = tc.releaseAt
			pool.probeErr = tc.probeErr

			var live *qemuLiveMigration
			live = d.liveMigrationTrack(func() {
				live.rolledBack = true
				d.liveMigrationDone(live)
			}, nil)

			target, reason := "reboot", "guest-reset"
			if tc.stop {
				target, reason = "stop", qmp.EventVMShutdownReasonGuestShutdown
			}

			started := time.Now()
			err := d.onStop(target, reason)
			elapsed := time.Since(started)
			require.True(t, live.rolledBack)
			require.Equal(t, 1, pool.unmounts)
			if tc.stop {
				require.NoError(t, err)
				require.Zero(t, pool.probes)
				require.Zero(t, pool.mounts)
				require.Less(t, elapsed, 750*time.Millisecond)
				return
			}

			require.ErrorIs(t, err, tc.wantErr)
			require.Equal(t, 1, pool.mounts)
			require.Equal(t, 1, pool.probes)
			require.Less(t, elapsed, 750*time.Millisecond)
		})
	}
}
