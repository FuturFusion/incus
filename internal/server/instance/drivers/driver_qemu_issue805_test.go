package drivers

import (
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/shared/api"
)

// issue805Disk tracks the guest's disk and its block node under the QEMU model's lock.
type issue805Disk struct {
	node     string
	unplugs  int
	attempts int
	lastBusy time.Time
	deleted  bool
}

// issue805VM returns a running VM whose QEMU keeps the disk "cd" and reports its block node in use until the test lets the guest release
// it, with the wait for such a node shortened to 3 s: longer than one 2 s retry, so that a limit counted from each retry can't pass.
func issue805VM(t *testing.T) (*qemu, *issue581QEMU, *issue805Disk) {
	t.Helper()

	d, model := issue763VM(t, "agent:config")
	wait := qemuBlockInUseWait
	qemuBlockInUseWait = 3 * time.Second
	t.Cleanup(func() { qemuBlockInUseWait = wait })

	id := qemuDeviceIDPrefix + "cd"
	disk := &issue805Disk{node: d.blockNodeName("cd")}
	model.mu.Lock()
	defer model.mu.Unlock()

	// Runs under the model's lock.
	model.memory = func(command string, args map[string]any) (any, bool, error) {
		_, attached := model.devices[id]
		switch command {
		case "query-named-block-nodes":
			if !disk.deleted {
				return []map[string]string{{"node-name": disk.node}}, true, nil
			}

		case "device_del":
			if issue581Arg(args, "id") == id {
				disk.unplugs++
				if !attached {
					return nil, true, errors.New("Device '" + id + "' not found")
				}

				// The guest doesn't answer the unplug: QEMU keeps the device.
				return map[string]any{}, true, nil
			}

		case "blockdev-del":
			if issue581Arg(args, "node-name") == disk.node {
				// The fourth attempt succeeds, so a detach without a limit fails the test instead of hanging it.
				if attached {
					disk.attempts++
					if disk.attempts <= 3 {
						disk.lastBusy = time.Now()
						return nil, true, errors.New("Node " + disk.node + " is in use")
					}
				}

				disk.deleted = true
				return map[string]any{}, true, nil
			}
		}

		return nil, false, nil
	}

	return d, model, disk
}

// issue805Timeout returns the error of a detach that gave up on the node.
func issue805Timeout(node string) string {
	return "Disk still in use after 3s, the guest may not have released it yet (try again, or remove the disk while the instance is stopped): GenericError: Node " + node + " is in use"
}

// TestIssue805InUseEndsAtLimit checks that the detach stops retrying a block node that QEMU keeps reporting in use, as for a disk whose guest
// never answers the unplug, and that its error says so without reading as a busy node to try again (issue 805).
func TestIssue805InUseEndsAtLimit(t *testing.T) {
	d, model, disk := issue805VM(t)
	monitor, err := d.qmpConnect()
	require.NoError(t, err)

	start := time.Now()
	err = d.detachBlockDeviceAndWait(monitor, disk.node)
	end := time.Now()
	require.EqualError(t, err, issue805Timeout(disk.node))
	require.False(t, api.StatusErrorCheck(err, http.StatusLocked))
	require.True(t, end.Sub(start) >= qemuBlockInUseWait)

	model.mu.Lock()
	defer model.mu.Unlock()
	require.True(t, disk.attempts >= 1 && disk.attempts <= 3)
	require.False(t, disk.deleted)

	// The detach must try the node once more before giving up, without sleeping after the last refusal.
	if disk.attempts > 1 {
		require.Less(t, end.Sub(disk.lastBusy), 2*time.Second)
	}
}

// TestIssue805RemovalEndsAtLimit checks a removal whose guest doesn't answer the unplug: the update fails at the limit, QEMU keeps the device,
// nothing plugs it in again and the device keeps its state, and once the guest has released the disk the next removal completes (issue 805).
func TestIssue805RemovalEndsAtLimit(t *testing.T) {
	d, model, disk := issue805VM(t)
	id := qemuDeviceIDPrefix + "cd"
	const key = "volatile.cd.io.bus"
	d.localConfig[key] = "virtio-scsi"
	d.expandedConfig[key] = "virtio-scsi"
	old := d.expandedDevices.Clone()
	remove := deviceConfig.Devices{"cd": old["cd"]}

	model.mu.Lock()
	start := len(model.commands)
	model.mu.Unlock()

	_, _, kept, err := d.devicesUpdate(d, remove, nil, nil, old, true, true, nil)
	require.EqualError(t, err, `Failed to stop device "cd": `+issue805Timeout(disk.node))
	require.Empty(t, kept)
	require.Equal(t, "virtio-scsi", d.localConfig[key])
	require.Equal(t, "virtio-scsi", d.expandedConfig[key])

	func() {
		model.mu.Lock()
		defer model.mu.Unlock()
		require.Equal(t, 1, disk.unplugs)
		require.True(t, disk.attempts >= 1 && disk.attempts <= 3)
		require.False(t, disk.deleted)
		require.Contains(t, model.devices, id)
		require.NotContains(t, model.commands[start:], "device_add")

		// The guest answers the unplug, which leaves the block node for the next removal.
		delete(model.devices, id)
	}()

	_, _, kept, err = d.devicesUpdate(d, remove, nil, nil, old, true, true, nil)
	require.NoError(t, err)
	require.Equal(t, []string{`removed "cd"`}, kept)
	require.NotContains(t, d.localConfig, key)
	require.NotContains(t, d.expandedConfig, key)

	model.mu.Lock()
	defer model.mu.Unlock()
	require.Equal(t, 2, disk.unplugs)
	require.True(t, disk.deleted)
	require.NotContains(t, model.commands[start:], "device_add")
}
