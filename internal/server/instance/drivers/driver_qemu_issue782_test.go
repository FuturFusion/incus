package drivers

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/instance/operationlock"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/shared/api"
)

// TestIssue782StopDuringRestart checks a stop of a VM whose QEMU is gone while a restart of it is under way: it waits for the restart by the stop
// hook or by another request, and answers "already stopped" only once that restart has ended and left the VM stopped. The restart's own stop
// doesn't wait, and a restart that doesn't end in time is refused (issue 782).
func TestIssue782StopDuringRestart(t *testing.T) {
	otherRequest := new(operations.Operation)
	for i, tc := range []struct {
		name      string
		restart   bool          // A restart is under way.
		initiated bool          // It is the stop hook's (a guest reboot or boot.autorestart).
		other     bool          // It was asked by another request than the stop's.
		end       time.Duration // When it ends, 0 for not within the stop's wait.
		endErr    error         // How it ends.
		shutdown  bool          // Shutdown with a timeout of 2 s instead of Stop.
		want      error
		waits     bool // The stop waits for the restart to end, or for its own deadline.
	}{
		{name: "no-restart", want: ErrInstanceIsStopped},
		{name: "own-restart", restart: true, want: ErrInstanceIsStopped},
		{name: "stop-hook-restart-fails", restart: true, initiated: true, end: time.Second, endErr: errors.New("Injected start failure"), want: ErrInstanceIsStopped, waits: true},
		{name: "shutdown-stop-hook-restart-fails", restart: true, initiated: true, end: time.Second, endErr: errors.New("Injected start failure"), shutdown: true, want: ErrInstanceIsStopped, waits: true},
		{name: "user-restart-stop-phase-ends", restart: true, other: true, end: time.Second, want: errRestartInProgress, waits: true},
		{name: "user-restart-fails", restart: true, other: true, end: time.Second, endErr: errors.New("Injected start failure"), want: ErrInstanceIsStopped, waits: true},
		{name: "shutdown-restart-hangs", restart: true, initiated: true, shutdown: true, want: errRestartInProgress, waits: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			name := fmt.Sprintf("i782-%d", i)
			inst, _ := issue114Instance(t, "qemu", name, false, nil)
			d, ok := inst.(*qemu)
			require.True(t, ok)

			if tc.restart {
				var apiOp *operations.Operation
				if tc.other {
					apiOp = otherRequest
				}

				op, err := operationlock.Create(api.ProjectDefaultName, name, apiOp, operationlock.ActionRestart, false, false)
				require.NoError(t, err)
				op.SetInstanceInitiated(tc.initiated)
				if tc.end > 0 {
					go func() {
						time.Sleep(tc.end)
						op.Done(tc.endErr)
					}()
				}
			}

			start := time.Now()
			var err error
			if tc.shutdown {
				err = d.Shutdown(2 * time.Second)
			} else {
				err = d.Stop(false)
			}

			took := time.Since(start)
			require.ErrorIs(t, err, tc.want)

			// The answer comes once the restart ended (after 1 s) or the 2 s of a shutdown ran out, never after the 60 s of a stop's wait.
			switch {
			case !tc.waits:
				require.Less(t, took, 400*time.Millisecond)
			case tc.end > 0:
				require.GreaterOrEqual(t, took, 900*time.Millisecond, "The stop didn't wait for the restart")
				require.Less(t, took, 5*time.Second)
			default:
				require.GreaterOrEqual(t, took, 1900*time.Millisecond, "The shutdown didn't wait for the restart")
				require.Less(t, took, 5*time.Second)
			}
		})
	}
}
