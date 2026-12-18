package drivers

import (
	"sync"
	"testing"
	"time"

	"github.com/lxc/incus/v7/internal/server/locking"
)

// TestIssue568SessionWaitIsBounded checks that a new session refuses once its wait for a held lock runs out.
func TestIssue568SessionWaitIsBounded(t *testing.T) {
	d, model := newIssue160Fixture(t)

	timeout := nbdAllDisksLockTimeout
	nbdAllDisksLockTimeout = 200 * time.Millisecond
	t.Cleanup(func() { nbdAllDisksLockTimeout = timeout })

	unlock, _ := locking.TryLock(issue568LockName(d))
	if unlock == nil {
		t.Fatal("Invalid fixture: the instance's NBD lock is already held")
	}

	releaseHolder := sync.OnceFunc(unlock)
	t.Cleanup(releaseHolder)

	boundary := issue160Boundary(model)
	start := time.Now()
	result := issue568Await(t, issue568Connect(t, d, false, releaseHolder), "the refusal")
	elapsed := time.Since(start)

	if result.err == nil {
		issue568Release(result)
		t.Fatal("The session started while another operation held the lock")
	}

	if result.err.Error() != "NBD operation for instance v already in progress" {
		t.Errorf("Refusal = %q, want the lock's refusal", result.err)
	}

	if elapsed < 200*time.Millisecond {
		t.Errorf("The session was refused after %v, before its wait ran out", elapsed)
	}

	if len(issue160Commands(model, boundary, "query-block-exports")) != 0 {
		t.Error("The refused session talked to QEMU")
	}

	if !issue568LockHeld(d) {
		t.Error("The refused session released the other operation's lock")
	}

	releaseHolder()
	if issue568LockHeld(d) {
		t.Error("The lock is still held after its holder released it")
	}

	issue568NoSession(t, d)
}
