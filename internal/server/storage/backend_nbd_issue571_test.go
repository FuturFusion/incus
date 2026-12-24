//go:build linux && cgo && !agent

package storage

import (
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/db"
	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/locking"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/project"
	"github.com/lxc/incus/v7/internal/server/storage/drivers"
	"github.com/lxc/incus/v7/shared/api"
)

// issue571Driver exposes a regular file online and refuses offline activation.
type issue571Driver struct {
	drivers.Driver

	path        string
	activations atomic.Int32
}

// MountVolume makes the existing image available.
func (d *issue571Driver) MountVolume(drivers.Volume, *operations.Operation) error {
	return nil
}

// UnmountVolume leaves the image in place.
func (d *issue571Driver) UnmountVolume(drivers.Volume, bool, *operations.Operation) (bool, error) {
	return false, nil
}

// GetVolumeDiskPath returns the test image.
func (d *issue571Driver) GetVolumeDiskPath(drivers.Volume) (string, error) {
	return d.path, nil
}

// ActivateTask fails before the offline worker can start qemu-nbd.
func (d *issue571Driver) ActivateTask(drivers.Volume, func(string, *operations.Operation) error, *operations.Operation) error {
	d.activations.Add(1)
	return errors.New("issue571 activation failed")
}

// issue571Instance models a VM that can start during a lock wait or block during teardown.
type issue571Instance struct {
	instance.Instance

	name       string
	running    atomic.Bool
	firstCheck sync.Once
	checked    chan struct{}
	rootLookup func()
	connects   atomic.Int32
	connectErr error
	teardown   func()
}

// Name returns the test VM's name.
func (i *issue571Instance) Name() string {
	return i.name
}

// Project returns the test VM's project.
func (i *issue571Instance) Project() api.Project {
	return api.Project{Name: api.ProjectDefaultName}
}

// ExpandedDevices returns the VM's root disk.
func (i *issue571Instance) ExpandedDevices() deviceConfig.Devices {
	if i.rootLookup != nil {
		i.rootLookup()
	}

	return deviceConfig.Devices{"root": {"type": "disk", "path": "/", "pool": "issue571"}}
}

// IsRunning signals the first check only after sampling the state.
func (i *issue571Instance) IsRunning() bool {
	running := i.running.Load()
	i.firstCheck.Do(func() { close(i.checked) })
	return running
}

// ConnectNBD gives the first export an optional teardown gate.
func (i *issue571Instance) ConnectNBD(string, int64, bool) (net.Conn, func(), error) {
	call := i.connects.Add(1)
	if i.connectErr != nil {
		return nil, nil, i.connectErr
	}

	conn, peer := net.Pipe()
	return conn, func() {
		if call == 1 && i.teardown != nil {
			i.teardown()
		}

		_ = peer.Close()
	}, nil
}

// lockName returns the operation lock shared by the VM's NBD exports.
func (i *issue571Instance) lockName() string {
	return fmt.Sprintf("NBDInstanceOperation_%s", project.Instance(i.Project().Name, i.Name()))
}

// requireUnlocked checks that an export left the lock available.
func (i *issue571Instance) requireUnlocked(t *testing.T) {
	t.Helper()
	unlock, _ := locking.TryLock(i.lockName())
	require.NotNil(t, unlock)
	unlock()
}

// issue571Fixture pairs the root volume backend with its VM and driver.
type issue571Fixture struct {
	pool *backend
	inst *issue571Instance
	d    *issue571Driver
}

// issue571Setup creates an independent VM and a 1 MiB root disk.
func issue571Setup(t *testing.T, running bool) *issue571Fixture {
	t.Helper()
	d := &issue571Driver{path: filepath.Join(t.TempDir(), "disk.img")}
	require.NoError(t, os.WriteFile(d.path, make([]byte, 1<<20), 0o600))

	inst := &issue571Instance{name: strings.ReplaceAll(t.Name(), "/", "-"), checked: make(chan struct{})}
	inst.running.Store(running)

	// The export takes the disk's format from the volume record.
	pool, _ := newBlockFormatTestBackend(t, db.StoragePoolVolumeTypeVM, nil)
	pool.driver = d
	addBlockFormatTestVolume(t, pool, inst.name, db.StoragePoolVolumeTypeVM, db.StoragePoolVolumeContentTypeBlock, nil)
	return &issue571Fixture{pool: pool, inst: inst, d: d}
}

// export closes a successful connection and runs the backend's cleanup before reporting completion.
func (f *issue571Fixture) export(writable bool) <-chan error {
	done := make(chan error, 1)
	go func() {
		conn, cleanup, err := f.pool.GetInstanceNBD(f.inst, writable)
		if err == nil {
			_ = conn.Close()
			cleanup()
		}

		done <- err
	}()

	return done
}

// issue571Pending checks that the caller stays blocked while the test holds the lock.
func issue571Pending(t *testing.T, started <-chan struct{}, done <-chan error) {
	t.Helper()
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("Export did not reach the initial checks")
	}

	select {
	case err := <-done:
		t.Fatalf("Root export returned while the lock was held: %v", err)
	case <-time.After(500 * time.Millisecond):
	}
}

// issue571Result bounds the wait for an export and its cleanup.
func issue571Result(t *testing.T, done <-chan error) error {
	t.Helper()
	select {
	case err := <-done:
		return err
	case <-time.After(5 * time.Second):
		t.Fatal("Timed out waiting for root export")
		return nil
	}
}

// TestIssue571RootExportWaitsForPreviousTeardown checks that the lock covers the entire disconnect.
func TestIssue571RootExportWaitsForPreviousTeardown(t *testing.T) {
	f := issue571Setup(t, true)
	disconnecting := make(chan struct{})
	gate := make(chan struct{})
	release := sync.OnceFunc(func() { close(gate) })
	defer release()
	f.inst.teardown = func() {
		close(disconnecting)
		<-gate
	}

	first := f.export(false)
	select {
	case <-disconnecting:
	case err := <-first:
		t.Fatalf("First export finished before teardown: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("First export did not reach teardown")
	}

	lookup := make(chan struct{})
	f.inst.rootLookup = sync.OnceFunc(func() { close(lookup) })
	second := f.export(false)
	issue571Pending(t, lookup, second)
	require.Equal(t, int32(1), f.inst.connects.Load())
	release()
	require.NoError(t, issue571Result(t, first))
	require.NoError(t, issue571Result(t, second))
	require.Equal(t, int32(2), f.inst.connects.Load())
	f.inst.requireUnlocked(t)
}

// TestIssue571WritableRejectsVMStartedWhileWaiting checks the writable guard after acquisition.
func TestIssue571WritableRejectsVMStartedWhileWaiting(t *testing.T) {
	f := issue571Setup(t, false)
	unlock, _ := locking.TryLock(f.inst.lockName())
	require.NotNil(t, unlock)
	release := sync.OnceFunc(unlock)
	defer release()

	done := f.export(true)
	issue571Pending(t, f.inst.checked, done)
	f.inst.running.Store(true)
	release()
	require.EqualError(t, issue571Result(t, done), "Writable NBD requires the instance be stopped")
	require.Zero(t, f.inst.connects.Load())
	require.Zero(t, f.d.activations.Load())
	f.inst.requireUnlocked(t)
}

// TestIssue571RootExportSetupAndEarlyRefusal checks failed setup and the pre-lock writable guard.
func TestIssue571RootExportSetupAndEarlyRefusal(t *testing.T) {
	t.Run("online connection failure", func(t *testing.T) {
		f := issue571Setup(t, true)
		f.inst.connectErr = errors.New("issue571 connection failed")
		require.ErrorIs(t, issue571Result(t, f.export(false)), f.inst.connectErr)
		require.Equal(t, int32(1), f.inst.connects.Load())
		f.inst.requireUnlocked(t)
	})

	t.Run("offline activation failure", func(t *testing.T) {
		f := issue571Setup(t, false)
		require.ErrorContains(t, issue571Result(t, f.export(false)), "issue571 activation failed")
		require.Equal(t, int32(1), f.d.activations.Load())
		f.inst.requireUnlocked(t)
	})

	t.Run("running writable refusal", func(t *testing.T) {
		f := issue571Setup(t, true)
		unlock, _ := locking.TryLock(f.inst.lockName())
		require.NotNil(t, unlock)
		defer unlock()

		require.EqualError(t, issue571Result(t, f.export(true)), "Writable NBD requires the instance be stopped")
		require.Zero(t, f.inst.connects.Load())
		require.Zero(t, f.d.activations.Load())
	})
}
