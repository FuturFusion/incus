//go:build linux && cgo && !agent

package storage

import (
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/instance/operationlock"
	"github.com/lxc/incus/v7/shared/api"
)

// issue764Instance is a VM that counts as running while its stop operation is on, after its QEMU ended.
type issue764Instance struct {
	*issue153Instance
}

// Qcow2BlockCount fails as for a QEMU that has ended.
func (i *issue764Instance) Qcow2BlockCount(string) (int, error) {
	return 0, errors.New("dial unix qemu.monitor: connect: no such file or directory")
}

// TestIssue764DeleteAfterProcessEnded checks that the deletion of a qcow2 snapshot within a stop takes the stopped path once the stop saw the VM's process end, and the running
// path before (issue 764).
func TestIssue764DeleteAfterProcessEnded(t *testing.T) {
	for _, ended := range []bool{false, true} {
		t.Run(fmt.Sprintf("ended=%v", ended), func(t *testing.T) {
			f := issue609Fixture(t, map[string]string{"disk": "snap2", "snap2": "snap1", "snap1": "snap0"})
			inst := &issue764Instance{issue153Instance: &issue153Instance{name: "i764"}}

			op, err := operationlock.Create(api.ProjectDefaultName, inst.Name(), nil, operationlock.ActionStop, false, false)
			require.NoError(t, err)
			t.Cleanup(func() { op.Done(nil) })
			if ended {
				op.SetProcessEnded()
			}

			err = f.b.qcow2DeleteSnapshot(issue609Volume(f, ""), issue609Volume(f, "snap0"), api.ProjectDefaultName, inst, "", nil)
			if !ended {
				require.ErrorContains(t, err, "Failed checking running qcow2 block chain")
				require.Empty(t, f.d.readTrace(t))
				return
			}

			require.NoError(t, err)
			require.Equal(t, []string{"lock default_vol/snap0", "lock default_vol/snap1", "commit default_vol/snap1", "release default_vol/snap1", "release default_vol/snap0", "cleanup default_vol/snap0 default_vol/snap1"}, f.d.readTrace(t))
		})
	}
}
