package storage

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/storage/drivers"
)

// TestIssue768LockVolumeSnapshots checks that the lock an image export takes holds off the deletions of that volume's snapshots only.
func TestIssue768LockVolumeSnapshots(t *testing.T) {
	b := &backend{name: "issue768"}

	type result struct {
		unlock func()
		err    error
	}

	acquire := func(name string, export bool) <-chan result {
		ch := make(chan result, 1)
		go func() {
			var r result
			if export {
				r.unlock, r.err = LockVolumeSnapshots(b.name, drivers.VolumeTypeVM, name)
			} else {
				r.unlock, r.err = b.lockVolumeSnapshots(drivers.VolumeTypeVM, name)
			}

			ch <- r
		}()

		return ch
	}

	wait := func(ch <-chan result) func() {
		t.Helper()

		select {
		case r := <-ch:
			require.NoError(t, r.err)
			return r.unlock
		case <-time.After(10 * time.Second):
			t.Fatal("Lock acquisition timed out")
			return nil
		}
	}

	unlock := wait(acquire("default_vm", true))
	defer func() { unlock() }()

	require.True(t, VolumeSnapshotsLocked(b.name, drivers.VolumeTypeVM, "default_vm"))
	require.False(t, VolumeSnapshotsLocked(b.name, drivers.VolumeTypeVM, "default_other"))
	require.False(t, VolumeSnapshotsLocked(b.name, drivers.VolumeTypeCustom, "default_vm"))

	taken := acquire("default_vm", false)
	wait(acquire("default_other", false))()

	select {
	case r := <-taken:
		require.NoError(t, r.err)
		r.unlock()
		t.Fatal("Deletion bypassed the export lock")
	case <-time.After(200 * time.Millisecond):
	}

	unlock()
	unlock = func() {}

	wait(taken)()
}
