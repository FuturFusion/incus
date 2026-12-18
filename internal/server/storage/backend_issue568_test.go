//go:build linux && cgo && !agent

package storage

import (
	"errors"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/locking"
	"github.com/lxc/incus/v7/internal/server/project"
	"github.com/lxc/incus/v7/shared/api"
)

// issue568Name is the name of the test instance.
const issue568Name = "issue568"

// issue568LockName returns the name of the test instance's NBD operation lock.
func issue568LockName() string {
	return fmt.Sprintf("NBDInstanceOperation_%s", project.Instance(api.ProjectDefaultName, issue568Name))
}

// issue568Instance is a running VM whose all-disks NBD session takes the instance's NBD lock, as the qemu driver does.
type issue568Instance struct {
	instance.Instance

	reuses int
}

// IsRunning returns true.
func (i *issue568Instance) IsRunning() bool {
	return true
}

// Project returns the default project.
func (i *issue568Instance) Project() api.Project {
	return api.Project{Name: api.ProjectDefaultName}
}

// Name returns the instance name.
func (i *issue568Instance) Name() string {
	return issue568Name
}

// ConnectNBDAllDisks starts a session holding the instance's NBD lock, or counts a reused connection.
func (i *issue568Instance) ConnectNBDAllDisks(reuse bool) (net.Conn, func(), error) {
	if reuse {
		i.reuses++
		return nil, func() {}, nil
	}

	unlock, _ := locking.TryLock(issue568LockName())
	if unlock == nil {
		return nil, nil, errors.New("The instance's NBD lock is already held")
	}

	return nil, unlock, nil
}

// TestIssue568AllDisksNBDLeavesLockToSession checks that the backend leaves the instance's NBD lock to the session.
func TestIssue568AllDisksNBDLeavesLockToSession(t *testing.T) {
	b := &backend{}
	inst := &issue568Instance{}

	_, release, err := b.GetInstanceAllDisksNBD(inst, false)
	if err != nil {
		t.Fatalf("New session failed: %v", err)
	}

	_, reuseRelease, err := b.GetInstanceAllDisksNBD(inst, true)
	if err != nil || inst.reuses != 1 {
		t.Errorf("Reused connection: err %v, %d reuses, want the instance's reuse", err, inst.reuses)
	}

	if reuseRelease != nil {
		reuseRelease()
	}

	release()
	unlock, _ := locking.TryLock(issue568LockName())
	if unlock == nil {
		t.Fatal("The instance's NBD lock is still held after the session ended")
	}

	unlock()
}

// TestIssue568OtherNBDOperationsRefuseAtOnce checks that the other NBD operations still refuse a held lock at once.
func TestIssue568OtherNBDOperationsRefuseAtOnce(t *testing.T) {
	unlock, _ := locking.TryLock(issue568LockName())
	if unlock == nil {
		t.Fatal("Invalid fixture: the instance's NBD lock is already held")
	}

	done := make(chan struct{})
	var lockErr error
	go func() {
		defer close(done)
		release, err := nbdOperationLock(api.ProjectDefaultName, issue568Name)
		lockErr = err
		if release != nil {
			release()
		}
	}()

	defer func() {
		unlock()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			t.Error("The lock caller did not finish after releasing its holder")
		}
	}()

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("The other NBD operation waited instead of refusing promptly")
	}

	if lockErr == nil || lockErr.Error() != "NBD operation for instance issue568 already in progress" {
		t.Errorf("Lock error = %v, want the refusal", lockErr)
	}

	probe, _ := locking.TryLock(issue568LockName())
	if probe != nil {
		probe()
		t.Error("The refusal released the existing holder's lock")
	}
}
