//go:build linux && cgo && !agent

package storage

import (
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// issue486ShortTimeouts shortens both offline NBD bounds for the test.
func issue486ShortTimeouts(t *testing.T, bound time.Duration) {
	t.Helper()

	prepare := offlineNBDPrepareTimeout
	socket := offlineNBDSocketTimeout
	offlineNBDPrepareTimeout = bound
	offlineNBDSocketTimeout = bound

	t.Cleanup(func() {
		offlineNBDPrepareTimeout = prepare
		offlineNBDSocketTimeout = socket
	})
}

// TestIssue486OfflineNBDPreparationTimeout checks that a volume preparation that never ends is refused as retryable.
func TestIssue486OfflineNBDPreparationTimeout(t *testing.T) {
	issue486ShortTimeouts(t, time.Second)
	f := newIssue486Fixture(t)
	issue486FakeQemuNBD(t, "exit 0")
	f.d.gate = make(chan struct{})
	release := sync.OnceFunc(func() { close(f.d.gate) })
	t.Cleanup(release)

	// Release the gate even if the request never returns on its own.
	time.AfterFunc(5*time.Second, release)

	start := time.Now()
	conn, disconnect, err := f.b.connectOfflineNBD(f.vol, true)
	require.Less(t, time.Since(start), 5*time.Second)
	require.Nil(t, conn)
	require.Nil(t, disconnect)
	issue486RequireStatus(t, err, http.StatusServiceUnavailable, "Timeout preparing volume for qemu-nbd")

	release()
	require.EqualError(t, f.taskResult(t), "Request timed out before qemu-nbd could be started")
	entries, err := os.ReadDir(f.runDir)
	require.NoError(t, err)
	require.Empty(t, entries)
}

// TestIssue486OfflineNBDSocketTimeoutKillsProcess checks that a qemu-nbd without a socket is refused as retryable and killed.
func TestIssue486OfflineNBDSocketTimeoutKillsProcess(t *testing.T) {
	issue486ShortTimeouts(t, time.Second)
	f := newIssue486Fixture(t)
	pidFile := filepath.Join(t.TempDir(), "qemu-nbd.pid")
	t.Setenv("ISSUE486_PID", pidFile)
	issue486FakeQemuNBD(t, "echo $$ > \"$ISSUE486_PID\"\nexec sleep 10")

	start := time.Now()
	conn, disconnect, err := f.b.connectOfflineNBD(f.vol, true)
	require.Less(t, time.Since(start), 5*time.Second)
	require.Nil(t, conn)
	require.Nil(t, disconnect)
	issue486RequireStatus(t, err, http.StatusServiceUnavailable, "Timeout waiting for qemu-nbd socket")
	require.ErrorContains(t, f.taskResult(t), "signal: killed")

	data, err := os.ReadFile(pidFile)
	require.NoError(t, err)
	pid, err := strconv.Atoi(strings.TrimSpace(string(data)))
	require.NoError(t, err)
	require.ErrorIs(t, syscall.Kill(pid, 0), syscall.ESRCH)
	entries, err := os.ReadDir(f.runDir)
	require.NoError(t, err)
	require.Empty(t, entries)
}

// TestIssue486OfflineNBDSocketPhaseOwnAllowance checks that a slow preparation does not shorten the wait for an error delayed by driver cleanup.
func TestIssue486OfflineNBDSocketPhaseOwnAllowance(t *testing.T) {
	issue486ShortTimeouts(t, 3*time.Second)
	f := newIssue486Fixture(t)
	f.d.delay = 2 * time.Second
	f.d.afterDelay = 1500 * time.Millisecond
	issue486FakeQemuNBD(t, "exit 1")

	conn, disconnect, err := f.b.connectOfflineNBD(f.vol, true)
	require.Nil(t, conn)
	require.Nil(t, disconnect)
	issue486RequireStatus(t, err, http.StatusInternalServerError, "qemu-nbd failed: Failed when running qemu-nbd: Failed when running qemu-nbd: exit status 1")
	require.ErrorContains(t, f.taskResult(t), "exit status 1")
}
