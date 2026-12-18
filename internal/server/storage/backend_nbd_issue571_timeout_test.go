//go:build linux && cgo && !agent

package storage

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/locking"
)

// TestIssue571RootExportLockTimeout checks that a timed-out export leaves the holder's lock intact.
func TestIssue571RootExportLockTimeout(t *testing.T) {
	original := nbdRootDiskLockTimeout
	require.Equal(t, 30*time.Second, original)
	nbdRootDiskLockTimeout = 250 * time.Millisecond
	t.Cleanup(func() { nbdRootDiskLockTimeout = original })

	f := issue571Setup(t, true)
	unlock, released := locking.TryLock(f.inst.lockName())
	require.NotNil(t, unlock)
	defer unlock()

	start := time.Now()
	err := issue571Result(t, f.export(false))
	elapsed := time.Since(start)
	require.EqualError(t, err, fmt.Sprintf("NBD operation for instance %s already in progress", f.inst.Name()))
	require.GreaterOrEqual(t, elapsed, nbdRootDiskLockTimeout)
	require.Less(t, elapsed, 5*time.Second)
	require.Zero(t, f.inst.connects.Load())

	select {
	case <-released:
		t.Fatal("The timed-out export released the holder's lock")
	default:
	}
}
