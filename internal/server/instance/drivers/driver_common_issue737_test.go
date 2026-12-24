//go:build linux

package drivers

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/internal/server/db/cluster"
	"github.com/lxc/incus/v7/internal/server/device"
	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/internal/server/locking"
	storageDrivers "github.com/lxc/incus/v7/internal/server/storage/drivers"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/revert"
)

// issue737VM is a VM that runs hooks instead of starting and stopping its devices.
type issue737VM struct {
	*qemu
	onStart func(name string) error
	onStop  func(name string)
}

// deviceStart runs the hook only.
func (v *issue737VM) deviceStart(dev device.Device, instanceRunning bool) (*deviceConfig.RunConfig, error) {
	return nil, v.onStart(dev.Name())
}

// deviceStop runs the hook only.
func (v *issue737VM) deviceStop(dev device.Device, instanceRunning bool, stopHookNetnsPath string) error {
	v.onStop(dev.Name())
	return nil
}

// attach adds the qcow2 volume "a" as disk2, "b" as disk7 and the raw volume as disk3 to the VM.
func (v *issue737VM) attach(running bool, locks *revert.Reverter) (revert.Hook, error) {
	devices := deviceConfig.Devices{"disk2": v.expandedDevices["disk2"], "disk3": v.expandedDevices["disk3"], "disk7": v.expandedDevices["disk1"]}
	cleanup, _, _, err := v.devicesUpdate(v, nil, devices, nil, nil, running, true, locks)

	return cleanup, err
}

// issue737Fixture returns the VM and the names of the locks on the snapshots of "a", "b" and the raw volume.
func issue737Fixture(t *testing.T) (*issue737VM, []string) {
	t.Helper()

	d, _, lockNames := issue705Fixture(t)
	vm := &issue737VM{qemu: d, onStart: func(string) error { return nil }, onStop: func(string) {}}

	return vm, append(lockNames[1:], storageDrivers.OperationLockName("VolumeSnapshots", "pool1", storageDrivers.VolumeTypeCustom, "", "default_raw"))
}

// TestIssue737AttachKeepsSnapshotChangesOut checks that the snapshots of a volume attached to a running VM can't change from before its device is started until the caller has recorded the update.
func TestIssue737AttachKeepsSnapshotChangesOut(t *testing.T) {
	for _, running := range []bool{true, false} {
		t.Run(map[bool]string{true: "running", false: "stopped"}[running], func(t *testing.T) {
			vm, lockNames := issue737Fixture(t)
			held := func() []bool {
				return []bool{issue705Held(lockNames[0]), issue705Held(lockNames[1]), issue705Held(lockNames[2])}
			}

			atStart := map[string][]bool{}
			vm.onStart = func(name string) error {
				atStart[name] = held()
				return nil
			}

			locks := revert.New()
			cleanup, err := vm.attach(running, locks)
			require.NoError(t, err)
			if !running {
				require.Empty(t, atStart)
				require.Equal(t, []bool{false, false, false}, held())
				return
			}

			require.Equal(t, map[string][]bool{"disk2": {true, false, false}, "disk3": {true, false, false}, "disk7": {true, true, false}}, atStart)
			require.Equal(t, []bool{true, true, false}, held(), "The VM isn't recorded as the user of the volumes yet")
			locks.Fail()
			require.Equal(t, []bool{false, false, false}, held())

			// A later release, or a late revert, leaves the locks of others alone.
			unlock, _ := locking.TryLock(lockNames[0])
			require.NotNil(t, unlock)
			defer unlock()
			locks.Fail()
			cleanup()
			require.True(t, issue705Held(lockNames[0]))
		})
	}
}

// TestIssue737FailedAttach checks that a failed update stops the devices it has attached before it gives their volumes back.
func TestIssue737FailedAttach(t *testing.T) {
	for _, failing := range []string{"disk2", "disk7", "update"} {
		t.Run(failing, func(t *testing.T) {
			vm, lockNames := issue737Fixture(t)
			errStart := errors.New("The device can't be started")
			vm.onStart = func(name string) error {
				if name == failing {
					return errStart
				}

				return nil
			}

			stopped := []string{}
			vm.onStop = func(name string) {
				stopped = append(stopped, name)
				require.Equal(t, name != "disk3", issue705Held(map[string]string{"disk2": lockNames[0], "disk7": lockNames[1], "disk3": lockNames[2]}[name]), name)
			}

			locks := revert.New()
			defer locks.Fail()

			cleanup, err := vm.attach(true, locks)
			if failing == "update" {
				// The update fails after its devices are attached.
				require.NoError(t, err)
				cleanup()
			} else {
				require.ErrorIs(t, err, errStart)
			}

			require.Equal(t, map[string][]string{"disk2": {}, "disk7": {"disk3", "disk2"}, "update": {"disk7", "disk3", "disk2"}}[failing], stopped)
			for _, lockName := range lockNames {
				require.False(t, issue705Held(lockName))
			}
		})
	}
}

// TestIssue737VolumeTwice checks that an update which attaches a volume twice, the second time as a dependent disk, is refused instead of waiting for itself.
func TestIssue737VolumeTwice(t *testing.T) {
	vm, lockNames := issue737Fixture(t)

	// The dependent disk gets a snapshot for each one of the VM.
	err := vm.state.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		_, err := cluster.CreateInstanceSnapshot(ctx, tx.Tx(), cluster.InstanceSnapshot{Project: api.ProjectDefaultName, Instance: "vm1", Name: "snap0", CreationDate: time.Now()})
		return err
	})
	require.NoError(t, err)

	devices := deviceConfig.Devices{"disk2": vm.expandedDevices["disk2"], "disk8": vm.expandedDevices["disk2"].Clone()}
	devices["disk8"]["dependent"] = "true"
	update := issue585Go(t, func() error {
		locks := revert.New()
		defer locks.Fail()

		_, _, _, err := vm.devicesUpdate(vm, nil, devices, nil, nil, true, true, locks)
		return err
	})

	require.ErrorContains(t, update.wait(t), `Failed to add device "disk8": Its volume is already attached as device "disk2"`)
	require.False(t, issue705Held(lockNames[0]))
}

// TestIssue737AttachWaits checks that an attach waits for a change of the volume's snapshots, but neither for ever nor longer than the daemon runs.
func TestIssue737AttachWaits(t *testing.T) {
	for _, ending := range []string{"change", "time", "daemon"} {
		t.Run(ending, func(t *testing.T) {
			vm, lockNames := issue737Fixture(t)
			started := false
			vm.onStart = func(string) error {
				started = true
				return nil
			}

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			vm.state.ShutdownCtx = ctx
			if ending == "time" {
				previous := attachedVolumeWait
				attachedVolumeWait = 600 * time.Millisecond
				t.Cleanup(func() { attachedVolumeWait = previous })
			}

			unlock, _ := locking.TryLock(lockNames[0])
			require.NotNil(t, unlock)
			defer unlock()

			locks := revert.New()
			attach := issue585Go(t, func() error {
				_, err := vm.attach(true, locks)
				return err
			})

			select {
			case <-attach.done:
				require.Fail(t, "The attach didn't wait")
			case <-time.After(300 * time.Millisecond):
			}

			require.False(t, started)
			switch ending {
			case "change":
				unlock()
				require.NoError(t, attach.wait(t))
				require.True(t, started)
			case "time":
				require.ErrorContains(t, attach.wait(t), `The snapshots of the volume of device "disk2" are still being changed, try again later`)
				require.False(t, started)
			case "daemon":
				cancel()
				require.ErrorIs(t, attach.wait(t), context.Canceled)
				require.False(t, started)
			}

			locks.Fail()
			require.Equal(t, ending != "change", issue705Held(lockNames[0]))
			require.False(t, issue705Held(lockNames[1]))
		})
	}
}
