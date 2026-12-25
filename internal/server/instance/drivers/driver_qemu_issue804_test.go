//go:build linux

package drivers

import (
	"context"
	"errors"
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"

	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	storagePools "github.com/lxc/incus/v7/internal/server/storage"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/revert"
)

// issue804Free returns whether the VM's NBD lock can be taken at once, and gives it back.
func issue804Free(d *qemu) bool {
	unlock, err := storagePools.NBDOperationLock(d.Project().Name, d.Name(), 0)
	if err != nil {
		return false
	}

	unlock()

	return true
}

// issue804Hold takes the VM's NBD lock as a backup or an NBD export does, until the test ends.
func issue804Hold(t *testing.T, d *qemu) {
	t.Helper()

	unlock, err := storagePools.NBDOperationLock(d.Project().Name, d.Name(), 0)
	require.NoError(t, err)
	t.Cleanup(unlock)
}

// issue804HookedVM returns a running VM with the agent's disk "cd" and the device "old", whose device starts and stops only run the hooks.
func issue804HookedVM(t *testing.T) *issue737VM {
	t.Helper()

	d, _ := issue763VM(t, "agent:config")
	d.state.ShutdownCtx = context.Background()
	for _, devices := range []deviceConfig.Devices{d.expandedDevices, d.localDevices} {
		devices["old"] = deviceConfig.Device{"type": "none"}
	}

	return &issue737VM{qemu: d, onStart: func(string) error { return nil }, onStop: func(string) {}}
}

// TestIssue804RemovalRefused checks that a disk of a running VM isn't detached while a backup or an NBD export holds the VM's disks, and that nothing changes then.
func TestIssue804RemovalRefused(t *testing.T) {
	d, model := issue763VM(t, "agent:config")
	issue804Hold(t, d)

	model.mu.Lock()
	sent := len(model.commands)
	model.mu.Unlock()

	locks := revert.New()
	defer locks.Fail()
	_, _, kept, err := d.devicesUpdate(d, deviceConfig.Devices{"cd": d.expandedDevices["cd"]}, nil, nil, d.expandedDevices.Clone(), true, true, locks)
	require.True(t, api.StatusErrorCheck(err, http.StatusConflict), "Not a conflict: %v", err)
	require.EqualError(t, err, `Disk "cd" can't be removed from the running instance while a backup, an NBD export or another storage operation uses its disks`)
	require.Empty(t, kept)

	model.mu.Lock()
	defer model.mu.Unlock()
	for _, command := range model.commands[sent:] {
		require.NotContains(t, []string{"device_del", "remove-fd", "blockdev-del"}, command)
	}

	require.Contains(t, model.devices, qemuDeviceIDPrefix+"cd")
}

// TestIssue804LockForRemovalsOnly checks that an update holds the VM's NBD lock from before its first removal until after its last, not for its additions, and gives it back after a failed removal.
func TestIssue804LockForRemovalsOnly(t *testing.T) {
	removals := func(v *issue737VM) deviceConfig.Devices {
		return deviceConfig.Devices{"old": v.expandedDevices["old"], "cd": v.expandedDevices["cd"]}
	}

	additions := deviceConfig.Devices{"n": {"type": "none"}}

	t.Run("free", func(t *testing.T) {
		v := issue804HookedVM(t)
		var stops []string
		var freeAtStop []bool
		var held func()
		t.Cleanup(func() {
			if held != nil {
				held()
			}
		})

		v.onStop = func(name string) {
			stops = append(stops, name)
			freeAtStop = append(freeAtStop, issue804Free(v.qemu))
		}

		v.onStart = func(name string) error {
			unlock, err := storagePools.NBDOperationLock(v.Project().Name, v.Name(), 0)
			if err == nil {
				held = unlock
			}

			return nil
		}

		locks := revert.New()
		defer locks.Fail()
		_, _, _, err := v.devicesUpdate(v, removals(v), additions, nil, v.expandedDevices.Clone(), true, true, locks)
		require.NoError(t, err)
		require.Equal(t, []string{"old", "cd"}, stops)
		require.Equal(t, []bool{false, false}, freeAtStop, "The lock wasn't held at each removal")
		require.NotNil(t, held, "The addition didn't get the lock")

		// The update's late release leaves the lock of the next holder alone.
		require.False(t, issue804Free(v.qemu))
		held()
		held = nil
		require.True(t, issue804Free(v.qemu))
	})

	t.Run("held", func(t *testing.T) {
		v := issue804HookedVM(t)
		issue804Hold(t, v.qemu)
		var hooks []string
		v.onStop = func(name string) { hooks = append(hooks, "stop "+name) }
		v.onStart = func(name string) error {
			hooks = append(hooks, "start "+name)
			return nil
		}

		locks := revert.New()
		defer locks.Fail()
		_, _, _, err := v.devicesUpdate(v, removals(v), additions, nil, v.expandedDevices.Clone(), true, true, locks)
		require.True(t, api.StatusErrorCheck(err, http.StatusConflict), "Not a conflict: %v", err)
		require.Empty(t, hooks)
	})

	t.Run("failed-removal", func(t *testing.T) {
		d, model := issue763VM(t, "agent:config")
		model.mu.Lock()
		model.memory = func(command string, _ map[string]any) (any, bool, error) {
			if command == "device_del" {
				return nil, true, errors.New("Device busy")
			}

			return nil, false, nil
		}

		model.mu.Unlock()

		locks := revert.New()
		defer locks.Fail()
		_, _, _, err := d.devicesUpdate(d, deviceConfig.Devices{"cd": d.expandedDevices["cd"]}, nil, nil, d.expandedDevices.Clone(), true, true, locks)
		require.ErrorContains(t, err, "Device busy")
		require.True(t, issue804Free(d))
	})
}

// TestIssue804EjectDuringBackup checks that the guest's eject of the agent or cloud-init disk still works while a backup or an NBD export holds the VM's disks.
func TestIssue804EjectDuringBackup(t *testing.T) {
	for _, source := range []string{"agent:config", "cloud-init:config"} {
		t.Run(source, func(t *testing.T) {
			d, model := issue763VM(t, source)
			issue804Hold(t, d)

			require.NoError(t, d.detachDisk(qemuDeviceIDPrefix+"cd"))
			require.Equal(t, "true", d.localConfig["volatile.vm.needs_reset"])

			model.mu.Lock()
			defer model.mu.Unlock()
			require.NotContains(t, model.devices, qemuDeviceIDPrefix+"cd")
		})
	}
}

// TestIssue804OtherChangesDuringBackup checks that adding a device, removing a filesystem share and removing a disk of a stopped VM aren't refused while a backup or an NBD export holds the VM's disks.
func TestIssue804OtherChangesDuringBackup(t *testing.T) {
	update := func(t *testing.T, running bool, prepare func(v *issue737VM) (deviceConfig.Devices, deviceConfig.Devices)) []string {
		t.Helper()

		v := issue804HookedVM(t)
		remove, add := prepare(v)
		issue804Hold(t, v.qemu)
		var hooks []string
		v.onStop = func(name string) { hooks = append(hooks, "stop "+name) }
		v.onStart = func(name string) error {
			hooks = append(hooks, "start "+name)
			return nil
		}

		locks := revert.New()
		defer locks.Fail()
		_, _, _, err := v.devicesUpdate(v, remove, add, nil, v.expandedDevices.Clone(), running, true, locks)
		require.NoError(t, err)

		return hooks
	}

	t.Run("add", func(t *testing.T) {
		hooks := update(t, true, func(v *issue737VM) (deviceConfig.Devices, deviceConfig.Devices) {
			return nil, deviceConfig.Devices{"n": {"type": "none"}}
		})

		require.Equal(t, []string{"start n"}, hooks)
	})

	t.Run("share", func(t *testing.T) {
		source := t.TempDir()
		hooks := update(t, true, func(v *issue737VM) (deviceConfig.Devices, deviceConfig.Devices) {
			v.expandedConfig["migration.stateful"] = "false"
			return deviceConfig.Devices{"share": {"type": "disk", "source": source, "path": "/mnt/share"}}, nil
		})

		require.Equal(t, []string{"stop share"}, hooks)
	})

	t.Run("stopped", func(t *testing.T) {
		hooks := update(t, false, func(v *issue737VM) (deviceConfig.Devices, deviceConfig.Devices) {
			return deviceConfig.Devices{"cd": v.expandedDevices["cd"]}, nil
		})

		require.Empty(t, hooks)
	})
}
