//go:build linux && cgo && !agent

package storage

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/storage/drivers"
	"github.com/lxc/incus/v7/shared/api"
)

// issue635FlagDriver records whether the volume a refresh hands to the driver has reconciled snapshots.
type issue635FlagDriver struct {
	drivers.Driver

	reconciled []bool
}

// RefreshVolume records the volume's flag and goes on with the wrapped driver.
func (d *issue635FlagDriver) RefreshVolume(vol drivers.Volume, srcVol drivers.Volume, srcSnapshots []drivers.Volume, allowInconsistent bool, op *operations.Operation) error {
	d.reconciled = append(d.reconciled, vol.SnapshotsReconciled())

	return d.Driver.RefreshVolume(vol, srcVol, srcSnapshots, allowInconsistent, op)
}

// TestRefreshSnapshotsReconciled checks that only a refresh that reconciled the target's snapshots with the source's says so to the driver.
func TestRefreshSnapshotsReconciled(t *testing.T) {
	for _, snapshots := range []bool{false, true} {
		t.Run(fmt.Sprintf("custom_volume_snapshots_%t", snapshots), func(t *testing.T) {
			b, d := customVolumeRefreshNewFixture(t, customVolumeRefreshCase{name: "no_consumer"})
			rec := &issue635FlagDriver{Driver: d}
			b.driver = rec

			err := b.RefreshCustomVolume(api.ProjectDefaultName, "", "dst", "", nil, "refreshpool", "src", snapshots, false, nil)
			require.ErrorIs(t, err, errCustomVolumeRefreshDriverReached)
			require.Equal(t, []bool{snapshots}, rec.reconciled)
		})
	}

	t.Run("instance_with_new_snapshots", func(t *testing.T) {
		f := newRefresh545Fixture(t)
		f.driver.refreshErr = errRefresh545Root
		rec := &issue635FlagDriver{Driver: f.driver}
		f.root.driver = rec

		err := f.root.RefreshInstance(f.target, f.src, f.src.snapshots, false, &operations.Operation{})
		require.ErrorIs(t, err, errRefresh545Root)
		require.Equal(t, []bool{true}, rec.reconciled)
	})

	t.Run("instance_without_new_snapshots", func(t *testing.T) {
		f := newRefresh545Fixture(t)
		f.driver.refreshErr = errRefresh545Root
		rec := &issue635FlagDriver{Driver: f.driver}
		f.root.driver = rec

		err := f.root.RefreshInstance(f.target, f.src, nil, false, &operations.Operation{})
		require.ErrorIs(t, err, errRefresh545Root)
		require.Equal(t, []bool{false}, rec.reconciled)
	})
}
