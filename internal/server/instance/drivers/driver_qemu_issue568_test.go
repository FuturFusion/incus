package drivers

import (
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lxc/incus/v7/internal/server/locking"
	"github.com/lxc/incus/v7/internal/server/project"
	"github.com/lxc/incus/v7/shared/api"
)

// issue568Watchdog bounds every wait of these tests, so a regression fails instead of hanging.
const issue568Watchdog = 10 * time.Second

// issue568Result is the outcome of a ConnectNBDAllDisks call made in another goroutine.
type issue568Result struct {
	conn    net.Conn
	release func()
	err     error
}

// issue568Gate holds the reply to one QMP command until it is opened.
type issue568Gate struct {
	reached chan struct{}
	opened  chan struct{}
	open    func()
}

// issue568LockName returns the name of the instance's NBD operation lock.
func issue568LockName(d *qemu) string {
	return fmt.Sprintf("NBDInstanceOperation_%s", project.Instance(d.Project().Name, d.Name()))
}

// issue568LockHeld reports whether someone holds the instance's NBD operation lock, without keeping it.
func issue568LockHeld(d *qemu) bool {
	unlock, _ := locking.TryLock(issue568LockName(d))
	if unlock == nil {
		return true
	}

	unlock()
	return false
}

// issue568Connect owns its worker and result until both have been cleaned up.
func issue568Connect(t *testing.T, d *qemu, reuse bool, unblock func()) chan issue568Result {
	t.Helper()

	results := make(chan issue568Result, 1)
	done := make(chan struct{})
	var result issue568Result
	go func() {
		conn, release, err := d.ConnectNBDAllDisks(reuse)
		if release != nil {
			release = sync.OnceFunc(release)
		}

		result = issue568Result{conn: conn, release: release, err: err}
		results <- result
		close(done)
	}()

	t.Cleanup(func() {
		unblock()
		issue568Wait(t, done, "the connection worker during cleanup")
		released := make(chan struct{})
		go func() {
			defer close(released)
			issue568Release(result)
		}()

		issue568Wait(t, released, "the connection release during cleanup")
	})

	return results
}

// issue568Await returns the result of a call, failing the test if it doesn't end in time.
func issue568Await(t *testing.T, results chan issue568Result, what string) issue568Result {
	t.Helper()

	select {
	case result := <-results:
		return result
	case <-time.After(issue568Watchdog):
		t.Fatalf("Timed out waiting for %s", what)
	}

	return issue568Result{}
}

// issue568Release closes a session connection and releases it, as the API's upgrade response does.
func issue568Release(result issue568Result) {
	if result.conn != nil {
		_ = result.conn.Close()
	}

	if result.release != nil {
		result.release()
	}
}

// issue568Wait waits for a channel to close, failing the test if it doesn't in time.
func issue568Wait(t *testing.T, ch chan struct{}, what string) {
	t.Helper()

	select {
	case <-ch:
	case <-time.After(issue568Watchdog):
		t.Fatalf("Timed out waiting for %s", what)
	}
}

// issue568GateReply holds the reply to the first command named execute on node until the gate opens.
func issue568GateReply(t *testing.T, model *bug107Monitor, execute string, node string) *issue568Gate {
	t.Helper()

	gate := &issue568Gate{reached: make(chan struct{}), opened: make(chan struct{})}
	gate.open = sync.OnceFunc(func() { close(gate.opened) })

	// Registered after the fixture, so it runs before the fixture's cleanup waits for the fake monitor.
	t.Cleanup(gate.open)

	var hit atomic.Bool
	model.mu.Lock()
	model.beforeReply = func(command bug107Command) bool {
		if command.Execute == execute && command.Arguments.NodeName == node && hit.CompareAndSwap(false, true) {
			close(gate.reached)
			<-gate.opened
		}

		return true
	}

	model.mu.Unlock()

	return gate
}

// issue568LastTeardownNode returns the node of the last command of the fixture session's teardown.
func issue568LastTeardownNode(d *qemu) string {
	return ephemeralSnapshotName(d.blockNodeName("root"))
}

// issue568ServeReuse serves the session's NBD socket for reuse connections, the fake monitor keeps no listener.
func issue568ServeReuse(t *testing.T, d *qemu) func() {
	t.Helper()

	err := os.Remove(d.nbdPath())
	if err != nil {
		t.Fatal(err)
	}

	listener, err := net.Listen("unix", d.nbdPath())
	if err != nil {
		t.Fatal(err)
	}

	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}

			_ = conn.Close()
		}
	}()

	stop := sync.OnceFunc(func() { _ = listener.Close() })
	t.Cleanup(stop)

	return stop
}

// issue568NoSession checks that no session of the fixture instance is left registered.
func issue568NoSession(t *testing.T, d *qemu) {
	t.Helper()

	nbdSessionsMu.Lock()
	session := nbdSessions[d.id]
	nbdSessionsMu.Unlock()

	if session != nil {
		t.Errorf("A session of the instance is still registered with %d connections", session.connections)
	}
}

// TestIssue568NewSessionWaitsForLock checks that a new session waits for the instance's NBD lock instead of refusing.
func TestIssue568NewSessionWaitsForLock(t *testing.T) {
	d, model := newIssue160Fixture(t)

	unlock, _ := locking.TryLock(issue568LockName(d))
	if unlock == nil {
		t.Fatal("Invalid fixture: the instance's NBD lock is already held")
	}

	releaseHolder := sync.OnceFunc(unlock)
	t.Cleanup(releaseHolder)

	boundary := issue160Boundary(model)
	results := issue568Connect(t, d, false, releaseHolder)

	// The session must not start, nor be refused, while another operation holds the lock.
	select {
	case result := <-results:
		issue568Release(result)
		t.Fatalf("The session ended while the lock was held (err: %v), want a wait", result.err)
	case <-time.After(300 * time.Millisecond):
	}

	if len(issue160Commands(model, boundary, "query-block-exports")) != 0 {
		t.Error("The session started setting up while the lock was held")
	}

	releaseHolder()
	result := issue568Await(t, results, "the session once the lock was released")
	if result.err != nil {
		t.Fatalf("The session failed once the lock was released: %v", result.err)
	}

	issue568Release(result)
	if issue568LockHeld(d) {
		t.Error("The lock is still held after the session ended")
	}

	issue568NoSession(t, d)
}

// TestIssue568NewSessionWaitsForTeardown checks that the session holds the lock through its teardown and a new session follows it.
func TestIssue568NewSessionWaitsForTeardown(t *testing.T) {
	d, model := newIssue160Fixture(t)

	firstResult := issue568Await(t, issue568Connect(t, d, false, func() {}), "the first session")
	first, release, err := firstResult.conn, firstResult.release, firstResult.err
	if err != nil {
		t.Fatal(err)
	}

	gate := issue568GateReply(t, model, "blockdev-del", issue568LastTeardownNode(d))

	// Close the only connection, its release tears the session down.
	released := make(chan struct{})
	go func() {
		defer close(released)
		issue568Release(issue568Result{conn: first, release: release})
	}()

	issue568Wait(t, gate.reached, "the end of the teardown")
	if !issue568LockHeld(d) {
		t.Error("The instance's NBD lock is free while the session's teardown is running")
	}

	results := issue568Connect(t, d, false, gate.open)
	gate.open()
	issue568Wait(t, released, "the release of the first session")

	result := issue568Await(t, results, "the new session")
	if result.err != nil {
		t.Fatalf("The new session after the teardown failed: %v", result.err)
	}

	issue568Release(result)
	if issue568LockHeld(d) {
		t.Error("The lock is still held after the new session ended")
	}

	issue568NoSession(t, d)
}

// TestIssue568OwnerClosesFirst checks that the session keeps the lock when its first connection closes before a reused one.
func TestIssue568OwnerClosesFirst(t *testing.T) {
	d, model := newIssue160Fixture(t)

	ownerResult := issue568Await(t, issue568Connect(t, d, false, func() {}), "the owner connection")
	owner, ownerRelease, err := ownerResult.conn, ownerResult.release, ownerResult.err
	if err != nil {
		t.Fatal(err)
	}

	stopServing := issue568ServeReuse(t, d)
	reusedResult := issue568Await(t, issue568Connect(t, d, true, func() { issue568Release(ownerResult) }), "the reused connection")
	reused, reusedRelease, err := reusedResult.conn, reusedResult.release, reusedResult.err
	if err != nil {
		t.Fatal(err)
	}

	boundary := issue160Boundary(model)
	issue568Release(issue568Result{conn: owner, release: ownerRelease})
	if len(issue160Commands(model, boundary, "nbd-server-stop")) != 0 {
		t.Fatal("Releasing the first connection stopped the shared session")
	}

	if !issue568LockHeld(d) {
		t.Error("The instance's NBD lock is free while a reused connection keeps the session")
	}

	stopServing()
	gate := issue568GateReply(t, model, "blockdev-del", issue568LastTeardownNode(d))

	released := make(chan struct{})
	go func() {
		defer close(released)
		issue568Release(issue568Result{conn: reused, release: reusedRelease})
	}()

	issue568Wait(t, gate.reached, "the end of the teardown")
	if !issue568LockHeld(d) {
		t.Error("The instance's NBD lock is free while the last connection's teardown is running")
	}

	results := issue568Connect(t, d, false, gate.open)
	gate.open()
	issue568Wait(t, released, "the release of the reused connection")

	result := issue568Await(t, results, "the new session")
	if result.err != nil {
		t.Fatalf("The new session after the teardown failed: %v", result.err)
	}

	issue568Release(result)
	if issue568LockHeld(d) {
		t.Error("The lock is still held after the new session ended")
	}

	issue568NoSession(t, d)
}

// TestIssue568TeardownOutsideSessionsLock checks that one instance's teardown doesn't hold up another instance's release.
func TestIssue568TeardownOutsideSessionsLock(t *testing.T) {
	first := &qemu{common: common{id: 5681}}
	second := &qemu{common: common{id: 5682}}

	firstReached := make(chan struct{})
	firstOpened := make(chan struct{})
	openFirst := sync.OnceFunc(func() { close(firstOpened) })
	secondStopped := make(chan struct{})

	nbdSessionsMu.Lock()
	nbdSessions[first.id] = &nbdSession{connections: 1, stop: func() {
		close(firstReached)
		<-firstOpened
	}}

	nbdSessions[second.id] = &nbdSession{connections: 1, stop: func() { close(secondStopped) }}
	nbdSessionsMu.Unlock()

	t.Cleanup(func() {
		openFirst()

		nbdSessionsMu.Lock()
		delete(nbdSessions, first.id)
		delete(nbdSessions, second.id)
		nbdSessionsMu.Unlock()
	})

	firstDone := make(chan struct{})
	go func() {
		defer close(firstDone)
		first.releaseNBDSession()
	}()

	issue568Wait(t, firstReached, "the first instance's teardown")

	secondDone := make(chan struct{})
	go func() {
		defer close(secondDone)
		second.releaseNBDSession()
	}()

	select {
	case <-secondDone:
	case <-time.After(5 * time.Second):
		t.Error("The second instance's release waited for the first instance's teardown")
	}

	openFirst()
	issue568Wait(t, firstDone, "the first instance's release")
	issue568Wait(t, secondDone, "the second instance's release")
	issue568Wait(t, secondStopped, "the second instance's teardown")
}

// TestIssue568ReusedClosesFirst checks that the session lives until its last connection, here the first one.
func TestIssue568ReusedClosesFirst(t *testing.T) {
	d, model := newIssue160Fixture(t)

	ownerResult := issue568Await(t, issue568Connect(t, d, false, func() {}), "the owner connection")
	owner, ownerRelease, err := ownerResult.conn, ownerResult.release, ownerResult.err
	if err != nil {
		t.Fatal(err)
	}

	stopServing := issue568ServeReuse(t, d)
	reusedResult := issue568Await(t, issue568Connect(t, d, true, func() { issue568Release(ownerResult) }), "the reused connection")
	reused, reusedRelease, err := reusedResult.conn, reusedResult.release, reusedResult.err
	if err != nil {
		t.Fatal(err)
	}

	boundary := issue160Boundary(model)
	issue568Release(issue568Result{conn: reused, release: reusedRelease})
	if len(issue160Commands(model, boundary, "nbd-server-stop")) != 0 {
		t.Error("Releasing the reused connection stopped the session")
	}

	nbdSessionsMu.Lock()
	session := nbdSessions[d.id]
	nbdSessionsMu.Unlock()

	if session == nil || session.connections != 1 {
		t.Error("The session doesn't keep its first connection after the reused one closed")
	}

	stopServing()
	issue568Release(issue568Result{conn: owner, release: ownerRelease})
	if len(issue160Commands(model, boundary, "nbd-server-stop")) != 1 || len(issue160Commands(model, boundary, "blockdev-del")) != 4 {
		t.Error("Releasing the last connection didn't tear the session down")
	}

	if issue568LockHeld(d) {
		t.Error("The lock is still held after the session ended")
	}

	issue568NoSession(t, d)
}

// TestIssue568ReuseWithoutSession checks that a reuse request never starts a session.
func TestIssue568ReuseWithoutSession(t *testing.T) {
	d, model := newIssue160Fixture(t)

	boundary := issue160Boundary(model)
	result := issue568Await(t, issue568Connect(t, d, true, func() {}), "the absent-session refusal")
	conn, release, err := result.conn, result.release, result.err
	if conn != nil || release != nil {
		issue568Release(issue568Result{conn: conn, release: release})
	}

	if !api.StatusErrorCheck(err, http.StatusBadRequest) || err.Error() != "No NBD session is currently active" {
		t.Errorf("Reuse without a session returned %v, want the 400 without a session", err)
	}

	if len(issue160Commands(model, boundary, "nbd-server-start")) != 0 {
		t.Error("Reuse without a session started an NBD server")
	}

	if issue568LockHeld(d) {
		t.Error("Reuse without a session left the lock held")
	}

	issue568NoSession(t, d)
}

// TestIssue568FailedSetupReleasesLock checks that a failed set-up releases the lock, after its rollback.
func TestIssue568FailedSetupReleasesLock(t *testing.T) {
	tests := []struct {
		name    string
		execute string
		err     string
		stopped bool // The failure comes after the NBD server started and the snapshots were taken.
	}{
		{name: "early", execute: "query-named-block-nodes", err: "Failed fetching block nodes names: GenericError: injected"},
		{name: "late", execute: "block-export-add", err: `Failed adding disk "data" to NBD server: GenericError: injected`, stopped: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			d, model := newIssue160Fixture(t)
			model.mu.Lock()
			model.fail = map[string]error{tt.execute: errors.New("injected")}
			model.mu.Unlock()

			boundary := issue160Boundary(model)
			result := issue568Await(t, issue568Connect(t, d, false, func() {}), "the setup failure")
			conn, release, err := result.conn, result.release, result.err
			if conn != nil || release != nil {
				issue568Release(issue568Result{conn: conn, release: release})
				t.Fatal("The failed set-up returned a connection or a release")
			}

			if err == nil || err.Error() != tt.err {
				t.Errorf("Set-up error = %v, want %q", err, tt.err)
			}

			want := 0
			if tt.stopped {
				want = 1
			}

			starts := len(issue160Commands(model, boundary, "nbd-server-start"))
			stops := len(issue160Commands(model, boundary, "nbd-server-stop"))
			if starts != want || stops != want {
				t.Errorf("Failed setup: %d starts and %d stops, want %d of each", starts, stops, want)
			}

			if issue568LockHeld(d) {
				t.Error("The failed set-up left the lock held")
			}

			issue568NoSession(t, d)
		})
	}
}

// TestIssue568FailedSetupKeepsLockThroughRollback checks that a failed set-up releases the lock only after its rollback.
func TestIssue568FailedSetupKeepsLockThroughRollback(t *testing.T) {
	d, model := newIssue160Fixture(t)
	model.mu.Lock()
	model.fail = map[string]error{"block-export-add": errors.New("injected")}
	model.mu.Unlock()

	gate := issue568GateReply(t, model, "blockdev-del", issue568LastTeardownNode(d))
	results := issue568Connect(t, d, false, gate.open)

	issue568Wait(t, gate.reached, "the end of the rollback")
	if !issue568LockHeld(d) {
		t.Error("The instance's NBD lock is free while the failed set-up is rolled back")
	}

	gate.open()
	result := issue568Await(t, results, "the failed set-up")
	if result.err == nil {
		issue568Release(result)
		t.Fatal("The set-up succeeded despite the injected failure")
	}

	if issue568LockHeld(d) {
		t.Error("The failed set-up left the lock held")
	}

	issue568NoSession(t, d)
}

// TestIssue568ExistingExportRefused checks that another NBD export still refuses a new session.
func TestIssue568ExistingExportRefused(t *testing.T) {
	d, model := newIssue160Fixture(t)

	model.mu.Lock()
	model.beforeReply = func(command bug107Command) bool {
		if command.Execute != "query-block-exports" {
			return true
		}

		_ = json.NewEncoder(model.conn).Encode(map[string]any{"id": command.ID, "return": []map[string]string{{"node-name": "other", "type": "nbd", "id": "other"}}})
		return false
	}

	model.mu.Unlock()

	boundary := issue160Boundary(model)
	result := issue568Await(t, issue568Connect(t, d, false, func() {}), "the existing-export refusal")
	conn, release, err := result.conn, result.release, result.err
	if conn != nil || release != nil {
		issue568Release(issue568Result{conn: conn, release: release})
	}

	if err == nil || err.Error() != "Another NBD operation is already in progress for: other" {
		t.Errorf("Set-up error = %v, want the existing export's refusal", err)
	}

	if len(issue160Commands(model, boundary, "nbd-server-start")) != 0 {
		t.Error("The refused session started an NBD server")
	}

	if issue568LockHeld(d) {
		t.Error("The refused session left the lock held")
	}

	issue568NoSession(t, d)
}
