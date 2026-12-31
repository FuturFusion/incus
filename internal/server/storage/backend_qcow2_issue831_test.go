//go:build linux && cgo && !agent

package storage

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/state"
	"github.com/lxc/incus/v7/shared/api"
)

// issue831Instance counts cleanups of the running instance's block export.
type issue831Instance struct {
	*issue274Instance
	path     string
	cleanups int
}

// ExportQcow2Block records the selected node and returns an export for the local attach.
func (i *issue831Instance) ExportQcow2Block(name string, index int) (func(), string, error) {
	_, _, err := i.issue274Instance.ExportQcow2Block(name, index)
	if err != nil {
		return nil, "", err
	}

	return func() { i.cleanups++ }, i.path, nil
}

// TestQcow2Issue831AttachFailure checks that a failed local attach releases the export exactly once.
func TestQcow2Issue831AttachFailure(t *testing.T) {
	f := issue274NewFixture(t, false)
	nbdLog := issue443SetPath(t)
	f.inst.errExport = nil
	inst := &issue831Instance{issue274Instance: f.inst, path: filepath.Join(t.TempDir(), "snap2")}

	mockMode := f.b.state.OS.MockMode
	f.b.state.OS.MockMode = false
	t.Cleanup(func() { f.b.state.OS.MockMode = mockMode })

	previousLoad := instance.Load
	instance.Load = func(_ *state.State, _ db.InstanceArgs, _ api.Project) (instance.Instance, error) {
		return inst, nil
	}

	t.Cleanup(func() { instance.Load = previousLoad })

	conn := &issue274Conn{}
	err := f.b.MigrateCustomVolume(api.ProjectDefaultName, conn, issue274SourceArgs("vol/snap2"), nil)
	require.ErrorContains(t, err, "Fake qemu-nbd refuses")

	args, err := os.ReadFile(nbdLog)
	require.NoError(t, err)
	require.Contains(t, string(args), " "+inst.path+"\n")
	require.Equal(t, []string{"export:snap2"}, inst.selections)
	require.Zero(t, conn.writes)
	require.Equal(t, 1, inst.cleanups)
}
