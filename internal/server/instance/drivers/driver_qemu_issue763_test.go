package drivers

import (
	"errors"
	"net"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/internal/server/instance/drivers/qmp"
)

// issue763VM returns a running VM whose QEMU model holds the disk "cd" with the given source, one of the instance's own devices.
func issue763VM(t *testing.T, source string) (*qemu, *issue581QEMU) {
	t.Helper()

	newIssue581Env(t)
	devices := deviceConfig.Devices{
		"cd":   {"type": "disk", "source": source},
		"root": {"type": "disk", "path": "/"},
	}

	d, model := newIssue581VM(t, "a", nil)
	require.NoError(t, issue581Boot(t, d, model, issue581BootState, devices))
	require.Contains(t, model.devices, qemuDeviceIDPrefix+"cd")
	d.expandedDevices = devices.Clone()
	d.localDevices = devices.Clone()

	return d, model
}

// TestIssue763EjectSetsResetFirst checks that the guest's eject of the agent or cloud-init disk records the need for a full reset before QEMU takes the disk out, as the guest
// can restart right after its eject, and that a failed removal keeps that record (issue 763).
func TestIssue763EjectSetsResetFirst(t *testing.T) {
	for _, tc := range []struct {
		name    string
		source  string
		failDel bool
	}{
		{name: "agent", source: "agent:config"},
		{name: "cloud-init", source: "cloud-init:config"},
		{name: "removal-fails", source: "agent:config", failDel: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d, model := issue763VM(t, tc.source)

			// Runs under the model's lock, after the detach sent the command.
			flagAtRemoval := "not removed"
			model.mu.Lock()
			model.memory = func(command string, _ map[string]any) (any, bool, error) {
				if command != "device_del" {
					return nil, false, nil
				}

				flagAtRemoval = d.localConfig["volatile.vm.needs_reset"]
				if tc.failDel {
					return nil, true, errors.New("Device busy")
				}

				return nil, false, nil
			}

			model.mu.Unlock()

			err := d.detachDisk(qemuDeviceIDPrefix + "cd")

			model.mu.Lock()
			defer model.mu.Unlock()
			require.Equal(t, "true", flagAtRemoval)
			require.Equal(t, "true", d.localConfig["volatile.vm.needs_reset"])
			if tc.failDel {
				require.ErrorContains(t, err, "Device busy")
				require.Contains(t, model.devices, qemuDeviceIDPrefix+"cd")
				return
			}

			require.NoError(t, err)
			require.NotContains(t, model.devices, qemuDeviceIDPrefix+"cd")
		})
	}
}

// TestIssue763ResetRecordedDuringWait checks the guest's eject while QEMU still reports the disk's block node in use, so that the detach waits
// 2 seconds before it tries again: the reset is already recorded during that wait, so a guest restart then is a full one (issue 763).
func TestIssue763ResetRecordedDuringWait(t *testing.T) {
	d, model := issue763VM(t, "agent:config")

	// Runs under the model's lock, on the server's goroutine after the detach sent the command.
	var flags []string
	model.mu.Lock()
	model.memory = func(command string, _ map[string]any) (any, bool, error) {
		switch command {
		case "query-named-block-nodes":
			return []map[string]string{{"node-name": d.blockNodeName("cd")}}, true, nil
		case "blockdev-del":
			flags = append(flags, d.localConfig["volatile.vm.needs_reset"])
			if len(flags) == 1 {
				return nil, true, errors.New("Node is in use")
			}
		}

		return nil, false, nil
	}

	model.mu.Unlock()

	require.NoError(t, d.detachDisk(qemuDeviceIDPrefix+"cd"))

	model.mu.Lock()
	defer model.mu.Unlock()
	require.Equal(t, []string{"true", "true"}, flags)
	require.NotContains(t, model.devices, qemuDeviceIDPrefix+"cd")
}

// TestIssue763DetachEndsWhenQEMUIsGone checks that the wait for a block node ends at once when the old QEMU is gone, as when the guest's full
// restart took over during that wait, without connecting to the new QEMU on the same monitor path (issue 763).
func TestIssue763DetachEndsWhenQEMUIsGone(t *testing.T) {
	d, _ := issue763VM(t, "agent:config")
	oldMonitor, err := d.qmpConnect()
	require.NoError(t, err)

	// The full restart ends the old QEMU, and a new one listens on the same path.
	oldMonitor.Disconnect()
	require.NoError(t, os.Remove(d.monitorPath()))
	listener, err := net.Listen("unix", d.monitorPath())
	require.NoError(t, err)
	t.Cleanup(func() { _ = listener.Close() })

	start := time.Now()
	err = d.detachBlockDeviceAndWait(oldMonitor, d.blockNodeName("cd"))
	elapsed := time.Since(start)

	// Any connection of the detach is queued by now.
	require.NoError(t, listener.(*net.UnixListener).SetDeadline(time.Now().Add(100*time.Millisecond)))
	conn, acceptErr := listener.Accept()
	if acceptErr == nil {
		_ = conn.Close()
	}

	require.ErrorIs(t, err, qmp.ErrMonitorDisconnect)
	require.Less(t, elapsed, 5*time.Second)
	require.Error(t, acceptErr, "The detach connected to the new QEMU")
}
