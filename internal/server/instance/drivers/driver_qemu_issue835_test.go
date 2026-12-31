//go:build linux

package drivers

import (
	"context"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/lxc/incus/v7/internal/migration"
	"github.com/lxc/incus/v7/internal/server/events"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/instance/operationlock"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/project"
	storagePools "github.com/lxc/incus/v7/internal/server/storage"
	"github.com/lxc/incus/v7/shared/osarch"
	"github.com/lxc/incus/v7/shared/revert"
)

// The mount reports either the original activation failure or a distinct error after activation.
var (
	errIssue835Locked = errors.New("Failed to activate LVM logical volume \"vg/vm\": LV locked by other host")
	errIssue835Mount  = errors.New("restart reached the unlocked mount")
)

// issue835Pool records the stop and restart while the receiver releases its volumes.
type issue835Pool struct {
	storagePools.Pool
	held      bool
	releaseAt int
	delegate  bool
	probeErr  error
	probes    int
	unmounts  int
	mounts    int
	unmounted time.Time
}

// UnmountInstance lets the hook finish its local cleanup.
func (p *issue835Pool) UnmountInstance(instance.Instance, *operations.Operation) error {
	p.unmounts++
	p.unmounted = time.Now()
	return nil
}

// IsInstanceLocked either checks the real pool or releases the simulated lock on the selected probe.
func (p *issue835Pool) IsInstanceLocked(inst instance.Instance, op *operations.Operation) (bool, error) {
	p.probes++
	if p.unmounts != 1 {
		p.probeErr = errors.New("lock probe before local unmount")
	} else if p.delegate {
		p.held, p.probeErr = p.Pool.IsInstanceLocked(inst, op)
	} else if p.probes == p.releaseAt {
		p.held = false
	}

	return p.held, p.probeErr
}

// MountInstance ends the start at the first activation attempt.
func (p *issue835Pool) MountInstance(instance.Instance, *operations.Operation) (*storagePools.MountInfo, error) {
	p.mounts++
	if p.held {
		return nil, errIssue835Locked
	}

	return nil, errIssue835Mount
}

// issue835Wrap intercepts the hook's mounts and avoids loading a host module for a start that never opens a vsock.
func issue835Wrap(t *testing.T, d *qemu) *issue835Pool {
	t.Helper()

	bin := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(bin, "modprobe"), []byte("#!/bin/sh\nexit 0\n"), 0o755))
	t.Setenv("PATH", bin+":"+os.Getenv("PATH"))

	pool := &issue835Pool{Pool: d.storagePool}
	d.storagePool = pool
	return pool
}

// issue835VM equips the monitor fixture for startup validation and lifecycle events.
func issue835VM(t *testing.T) *qemu {
	t.Helper()

	d, _ := newIssue63Fixture(t, false)
	d.dbType = instancetype.VM
	d.architecture = osarch.ARCH_64BIT_INTEL_X86
	d.state.OS.Architectures = []int{d.architecture}
	d.state.ShutdownCtx = context.Background()
	d.state.Events = events.NewServer(false, false, nil)
	return d
}

// TestIssue835LiveSend aborts a real cluster send while it waits for the negotiated state connection.
func TestIssue835LiveSend(t *testing.T) {
	for _, tc := range []struct {
		name     string
		delegate bool
		probes   int
	}{
		{name: "receiver-releases", probes: 2},
		{name: "dir", delegate: true, probes: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d, _ := issue323QemuFixture(t, false)
			delete(d.localConfig, "snapshots.schedule")
			delete(d.expandedConfig, "snapshots.schedule")

			local, peer := net.Pipe()
			entered := make(chan struct{})
			aborted := make(chan struct{})
			sent := make(chan struct{})
			errState := errors.New("state connection aborted")
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			var sendErr error
			t.Cleanup(func() {
				cancel()
				_ = local.Close()
				_ = peer.Close()
				issue568Wait(t, sent, "sender cleanup")
				d.stopStorageLock()
			})

			go func() {
				defer close(sent)
				sendErr = d.MigrateSend(instance.MigrateSendArgs{
					Move: true,
					MigrateArgs: instance.MigrateArgs{
						Live:                  true,
						ClusterMoveSourceName: d.Name(),
						FilesystemConn: func(context.Context) (io.ReadWriteCloser, error) {
							return local, nil
						},
						ControlSend: func(proto.Message) error { return nil },
						ControlReceive: func(msg proto.Message, _ bool) error {
							proto.Merge(msg, &migration.MigrationHeader{
								Fs:   migration.MigrationFSType_BLOCK_AND_RSYNC.Enum(),
								Criu: migration.CRIUType_VM_QEMU.Enum(),
							})
							return nil
						},
						StateConn: func(context.Context) (io.ReadWriteCloser, error) {
							close(entered)
							select {
							case <-aborted:
								return nil, errState
							case <-ctx.Done():
								return nil, ctx.Err()
							}
						},
					},
				})
			}()

			select {
			case <-entered:
			case <-sent:
				t.Fatalf("Send ended before StateConn: %v", sendErr)
			case <-ctx.Done():
				t.Fatal("Timed out waiting for StateConn")
			}

			pool := issue835Wrap(t, d)
			pool.delegate = tc.delegate
			pool.held = !tc.delegate
			pool.releaseAt = 2

			qemuLiveMigrationsMu.Lock()
			live := qemuLiveMigrations[project.Instance(d.Project().Name, d.Name())]
			if live != nil {
				abort := live.cancel
				live.cancel = func() {
					abort()
					close(aborted)
				}
			}

			qemuLiveMigrationsMu.Unlock()
			require.NotNil(t, live)

			hook := make(chan error, 1)
			go func() { hook <- d.onStop("reboot", "guest-reset") }()
			select {
			case err := <-hook:
				assert.ErrorIs(t, err, errIssue835Mount)
			case <-ctx.Done():
				t.Fatal("Timed out waiting for the reboot hook")
			}

			elapsed := time.Since(pool.unmounted)
			issue568Wait(t, sent, "MigrateSend after the hook")
			require.ErrorIs(t, sendErr, errState)
			require.Equal(t, 1, pool.unmounts)
			require.Equal(t, 1, pool.mounts)
			require.NoError(t, pool.probeErr)
			require.Equal(t, tc.probes, pool.probes)
			if tc.delegate {
				require.Less(t, elapsed, 750*time.Millisecond)
			} else {
				require.GreaterOrEqual(t, elapsed, time.Second)
			}
		})
	}
}

// TestIssue835NoRollback checks that a reboot only polls after a confirmed rollback.
func TestIssue835NoRollback(t *testing.T) {
	for _, name := range []string{"ordinary", "handed-over", "cleanup-without-rollback"} {
		t.Run(name, func(t *testing.T) {
			d := issue835VM(t)
			pool := issue835Wrap(t, d)
			switch name {
			case "handed-over":
				issue63Track(t, d, true)
			case "cleanup-without-rollback":
				var live *qemuLiveMigration
				live = d.liveMigrationTrack(func() { d.liveMigrationDone(live) }, nil)
			}

			started := time.Now()
			err := d.onStop("reboot", "guest-reset")
			require.ErrorIs(t, err, errIssue835Mount)
			require.Equal(t, 0, pool.probes)
			require.Equal(t, 1, pool.mounts)
			require.Less(t, time.Since(started), 750*time.Millisecond)
		})
	}
}

// TestIssue835SendResult checks which outcomes allow the outer send reverter to run.
func TestIssue835SendResult(t *testing.T) {
	for _, tc := range []struct {
		name      string
		committed bool
		unknown   error
		calls     int
	}{
		{name: "committed", committed: true},
		{name: "unknown", unknown: errMigrationOutcomeUnknown},
		{name: "known-failure", calls: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := issue835VM(t)
			op, err := operationlock.Create(d.Project().Name, d.Name(), nil, operationlock.ActionMigrate, false, false)
			require.NoError(t, err)

			calls := 0
			r := revert.New()
			r.Add(func() { calls++ })
			err = d.finishMigrationSend(op, r, errors.New("control failed"), tc.committed, tc.unknown, true)
			r.Fail()
			require.Equal(t, tc.calls, calls)
			switch {
			case tc.committed:
				require.NoError(t, err)
			case tc.unknown != nil:
				require.ErrorIs(t, err, tc.unknown)
			default:
				require.EqualError(t, err, "Instance stopped during the live migration")
			}
		})
	}
}
