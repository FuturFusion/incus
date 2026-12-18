package drivers

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/operationlock"
	"github.com/lxc/incus/v7/internal/server/operations"
	storagePools "github.com/lxc/incus/v7/internal/server/storage"
	"github.com/lxc/incus/v7/shared/api"
)

// issue114BlockingPool holds the stop hook in its unmount until released.
type issue114BlockingPool struct {
	storagePools.Pool

	entered chan struct{}
	release chan struct{}
}

// UnmountInstance signals the hook's arrival and waits for the release.
func (p *issue114BlockingPool) UnmountInstance(inst instance.Instance, op *operations.Operation) error {
	close(p.entered)
	<-p.release

	return p.Pool.UnmountInstance(inst, op)
}

// TestIssue114StopHookKeepsScopedEphemeral checks that a stop marked as a migration step keeps an ephemeral instance, and only while marked.
func TestIssue114StopHookKeepsScopedEphemeral(t *testing.T) {
	for _, driver := range []string{"qemu", "lxc"} {
		for i, row := range []string{"marked", "nested", "released"} {
			t.Run(driver+"/"+row, func(t *testing.T) {
				name := fmt.Sprintf("i114s-%s-%d", driver, i)
				inst, s := issue114Instance(t, driver, name, true, nil)

				release := operationlock.ReserveMigrationStop(api.ProjectDefaultName, name)
				t.Cleanup(release)

				switch row {
				case "nested":
					operationlock.ReserveMigrationStop(api.ProjectDefaultName, name)()
				case "released":
					release()
					release()
				}

				issue114StartStopHook(t, inst)()
				release()

				require.Equal(t, row != "released", issue114Exists(t, s, name))
				require.False(t, operationlock.IsMigrationStop(api.ProjectDefaultName, name))
			})
		}
	}
}

// TestIssue114StopHookKeepsPendingScopedStop checks that a hook entered while the stop was marked keeps the instance after the mark ends.
func TestIssue114StopHookKeepsPendingScopedStop(t *testing.T) {
	for _, driver := range []string{"qemu", "lxc"} {
		t.Run(driver, func(t *testing.T) {
			name := "i114p-" + driver
			pool := &issue114BlockingPool{entered: make(chan struct{}), release: make(chan struct{})}
			inst, s := issue114Instance(t, driver, name, true, func(p storagePools.Pool) storagePools.Pool {
				pool.Pool = p

				return pool
			})

			release := operationlock.ReserveMigrationStop(api.ProjectDefaultName, name)
			t.Cleanup(release)

			wait := issue114StartStopHook(t, inst)

			select {
			case <-pool.entered:
			case <-time.After(30 * time.Second):
				close(pool.release)
				t.Fatal("The stop hook didn't reach the unmount")
			}

			release()
			close(pool.release)
			wait()

			require.True(t, issue114Exists(t, s, name))
		})
	}
}
