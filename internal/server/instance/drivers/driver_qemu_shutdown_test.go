package drivers

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/lxc/incus/v7/internal/server/instance/operationlock"
)

// TestIssue73ShutdownDisconnectWaitsForStopHook checks that a monitor disconnect leaves the stop operation to the stop hook.
func TestIssue73ShutdownDisconnectWaitsForStopHook(t *testing.T) {
	for _, tt := range []struct {
		name     string
		command  string
		hookDone bool
	}{
		{name: "powerdown", command: "system_powerdown"},
		{name: "query_block", command: "query-block"},
		{name: "powerdown_hook_done", command: "system_powerdown", hookDone: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			d, model := newIssue63Fixture(t, false)
			monitor, err := d.qmpConnect()
			if err != nil {
				t.Fatal(err)
			}

			projectName := d.Project().Name
			instanceName := d.Name()

			// The lock of a first shutdown still waiting for the guest.
			stopOp, err := operationlock.Create(projectName, instanceName, nil, operationlock.ActionStop, true, false)
			if err != nil {
				t.Fatal(err)
			}

			stopOp.SetInstanceInitiated(true)

			injected := make(chan *operationlock.InstanceOperation, 1)
			model.mu.Lock()
			model.status = "running"
			model.beforeReply = func(command bug107Command) bool {
				if command.Execute != tt.command {
					return true
				}

				// QEMU goes away without answering.
				held := operationlock.Get(projectName, instanceName)
				_ = os.Remove(d.monitorPath())
				_ = os.Remove(d.pidFilePath())
				monitor.Disconnect()

				select {
				case injected <- held:
				default:
				}

				return false
			}

			model.mu.Unlock()

			timeout := time.Millisecond
			if tt.hookDone {
				timeout = 30 * time.Second
			}

			done := make(chan error, 1)
			finished := make(chan struct{})
			t.Cleanup(func() {
				_ = os.Remove(d.monitorPath())
				monitor.Disconnect()
				stopOp.Done(nil)
				select {
				case <-finished:
				case <-time.After(20 * time.Second):
					t.Error("Shutdown goroutine did not finish during cleanup")
				}
			})

			go func() {
				defer close(finished)
				done <- d.Shutdown(timeout)
			}()

			watchdog := time.NewTimer(20 * time.Second)
			defer watchdog.Stop()

			select {
			case held := <-injected:
				if held != stopOp {
					t.Fatalf("Shutdown held %q at the disconnect, want the stop operation", held.Action())
				}

			case <-watchdog.C:
				t.Fatal("Timed out waiting for the monitor disconnect")
			}

			if tt.hookDone {
				// Play the stop hook completing the operation it inherited.
				stopOp.Done(nil)
			}

			var shutdownErr error
			select {
			case shutdownErr = <-done:
			case <-watchdog.C:
				t.Fatal("Timed out waiting for Shutdown")
			}

			currentOp := operationlock.Get(projectName, instanceName)
			if tt.hookDone {
				if shutdownErr != nil {
					t.Errorf("Shutdown failed after the stop hook completed: %v", shutdownErr)
				}

				if currentOp != nil {
					t.Errorf("Shutdown left a %q operation behind", currentOp.Action())
				}

				return
			}

			if !errors.Is(shutdownErr, context.DeadlineExceeded) {
				t.Errorf("Shutdown returned %v before the stop hook completed, want the wait deadline", shutdownErr)
			}

			if currentOp != stopOp {
				t.Error("Shutdown completed the stop operation that the stop hook inherits")
			}
		})
	}
}
