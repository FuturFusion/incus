package drivers

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/operationlock"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/state"
	storagePools "github.com/lxc/incus/v7/internal/server/storage"
	"github.com/lxc/incus/v7/shared/api"
)

// issue764Pool records, when the stop hook unmounts and deletes the VM, whether its stop operation says the process ended and whether a fresh load counts it as running.
type issue764Pool struct {
	storagePools.Pool
	s     *state.State
	steps []string
}

func (p *issue764Pool) record(step string, inst instance.Instance) {
	fresh, err := instance.LoadByProjectAndName(p.s, inst.Project().Name, inst.Name())
	running := err == nil && fresh.IsRunning()
	ended := operationlock.Get(inst.Project().Name, inst.Name()).ProcessEnded()
	p.steps = append(p.steps, fmt.Sprintf("%s running=%v ended=%v", step, running, ended))
}

// UnmountInstance records the step before unmounting.
func (p *issue764Pool) UnmountInstance(inst instance.Instance, op *operations.Operation) error {
	p.record("unmount", inst)
	return p.Pool.UnmountInstance(inst, op)
}

// DeleteInstance records the step before deleting.
func (p *issue764Pool) DeleteInstance(inst instance.Instance, op *operations.Operation) error {
	p.record("delete", inst)
	return p.Pool.DeleteInstance(inst, op)
}

// TestIssue764StopMarksOnlyTheDeletion checks that the stop hook tells only the deletion of an ephemeral VM that its process ended, while the VM's status stays as it was
// during the stop (issue 764).
func TestIssue764StopMarksOnlyTheDeletion(t *testing.T) {
	for _, ephemeral := range []bool{true, false} {
		t.Run(fmt.Sprintf("ephemeral=%v", ephemeral), func(t *testing.T) {
			name := fmt.Sprintf("i764-%v", ephemeral)
			pool := &issue764Pool{}
			inst, s := issue114Instance(t, "qemu", name, ephemeral, func(p storagePools.Pool) storagePools.Pool {
				pool.Pool = p
				return pool
			})

			pool.s = s
			_, err := operationlock.Create(api.ProjectDefaultName, name, nil, operationlock.ActionStop, false, false)
			require.NoError(t, err)

			issue114StartStopHook(t, inst)()

			want := []string{"unmount running=true ended=false"}
			if ephemeral {
				want = append(want, "delete running=true ended=true")
			}

			require.Equal(t, want, pool.steps)
			require.Equal(t, !ephemeral, issue114Exists(t, s, name))
		})
	}
}
