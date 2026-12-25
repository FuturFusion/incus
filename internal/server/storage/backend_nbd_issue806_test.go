//go:build linux && cgo && !agent

package storage

import (
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/storage/drivers"
)

// TestIssue806ExportHoldsSnapshotsLock checks that the offline export of a qcow2 volume holds the lock of the volume's snapshots
// while the volume is activated, so no snapshot change can replace the volume's head under qemu-nbd, that the export of a raw
// volume doesn't, and that the lock is released with the export (issue 806).
func TestIssue806ExportHoldsSnapshotsLock(t *testing.T) {
	for _, tc := range []struct {
		name   string
		config map[string]string
		locked bool
	}{
		{name: "qcow2", config: map[string]string{"block.type": drivers.BlockVolumeTypeQcow2}, locked: true},
		{name: "raw", locked: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newIssue486Fixture(t)
			f.vol = drivers.NewVolume(f.d, "p486", drivers.VolumeTypeCustom, drivers.ContentTypeBlock, "default_v1", tc.config, nil)

			var locked atomic.Bool
			f.d.hook = func() error {
				locked.Store(VolumeSnapshotsLocked("p486", drivers.VolumeTypeCustom, "default_v1"))
				return errIssue486Activation
			}

			_, _, err := f.b.connectOfflineNBD(f.vol, true)
			issue486RequireStatus(t, err, http.StatusInternalServerError, "qemu-nbd failed: Failed when running qemu-nbd: activation failed")
			require.ErrorIs(t, f.taskResult(t), errIssue486Activation)
			require.Equal(t, tc.locked, locked.Load())

			// The worker releases the lock once its task returned.
			require.Eventually(t, func() bool {
				return !VolumeSnapshotsLocked("p486", drivers.VolumeTypeCustom, "default_v1")
			}, 5*time.Second, 10*time.Millisecond)
		})
	}
}

// TestIssue806ExportWaitsForSnapshotChange checks that the offline export of a qcow2 volume doesn't activate the volume while a
// change of its snapshots holds their lock, as a deletion replaces the head after it released it, and goes on once the change
// ends (issue 806).
func TestIssue806ExportWaitsForSnapshotChange(t *testing.T) {
	f := newIssue486Fixture(t)
	f.vol = drivers.NewVolume(f.d, "p486", drivers.VolumeTypeCustom, drivers.ContentTypeBlock, "default_v1", map[string]string{"block.type": drivers.BlockVolumeTypeQcow2}, nil)

	var activated atomic.Bool
	f.d.hook = func() error {
		activated.Store(true)
		return errIssue486Activation
	}

	// A snapshot change holds the lock.
	unlock, err := LockVolumeSnapshots("p486", drivers.VolumeTypeCustom, "default_v1")
	require.NoError(t, err)

	released := false
	t.Cleanup(func() {
		if !released {
			unlock()
		}
	})

	done := make(chan error, 1)
	go func() {
		_, _, err := f.b.connectOfflineNBD(f.vol, true)
		done <- err
	}()

	time.Sleep(500 * time.Millisecond)
	require.False(t, activated.Load(), "The export activated the volume during a change of its snapshots")

	released = true
	unlock()

	select {
	case err := <-done:
		issue486RequireStatus(t, err, http.StatusInternalServerError, "qemu-nbd failed: Failed when running qemu-nbd: activation failed")
	case <-time.After(15 * time.Second):
		require.FailNow(t, "The export didn't go on after the change of the snapshots")
	}

	require.True(t, activated.Load())
	require.ErrorIs(t, f.taskResult(t), errIssue486Activation)
}
