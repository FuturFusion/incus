//go:build linux && cgo && !agent

package device

import (
	"errors"
	"maps"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/internal/server/network"
)

// TestNICOVNPostStopVDPA checks that the vDPA stop path of an OVN NIC releases the VF mutex on every exit.
func TestNICOVNPostStopVDPA(t *testing.T) {
	type vdpaStopRecords struct {
		deleted  []string
		held     []bool
		setCalls []map[string]string
	}

	origDelete := nicOVNDeleteVDPADevice
	t.Cleanup(func() { nicOVNDeleteVDPADevice = origDelete })

	hostName := "i319none"
	require.False(t, network.InterfaceExists(hostName))

	requireFree := func(t *testing.T) {
		t.Helper()
		require.True(t, network.SRIOVVirtualFunctionMutex.TryLock(), "VF mutex is held")
		network.SRIOVVirtualFunctionMutex.Unlock()
	}

	stop := func(t *testing.T, d *nicOVN) error {
		t.Helper()
		done := make(chan error, 1)
		go func() { done <- d.postStop() }()

		select {
		case err := <-done:
			return err
		case <-time.After(10 * time.Second):
			t.Fatal("postStop did not return: VF mutex deadlock")
		}

		return nil
	}

	run := func(t *testing.T, volatile map[string]string, deleteErr error) (*vdpaStopRecords, error) {
		t.Helper()
		rec := &vdpaStopRecords{}
		nicOVNDeleteVDPADevice = func(name string) error {
			rec.deleted = append(rec.deleted, name)
			held := !network.SRIOVVirtualFunctionMutex.TryLock()
			if !held {
				network.SRIOVVirtualFunctionMutex.Unlock()
			}

			rec.held = append(rec.held, held)

			return deleteErr
		}

		d := &nicOVN{deviceCommon: deviceCommon{
			name:        "eth0",
			config:      deviceConfig.Device{"type": "nic", "network": "ovn0", "acceleration": "vdpa"},
			volatileGet: func() map[string]string { return maps.Clone(volatile) },
			volatileSet: func(m map[string]string) error {
				rec.setCalls = append(rec.setCalls, m)
				return nil
			},
		}}

		requireFree(t)
		err := stop(t, d)
		requireFree(t)

		require.Len(t, rec.setCalls, 1)
		require.Contains(t, rec.setCalls[0], "last_state.vdpa.name")
		require.Equal(t, "", rec.setCalls[0]["last_state.vdpa.name"])

		return rec, err
	}

	errDelete := errors.New("delete failed")
	named := map[string]string{"last_state.vdpa.name": "vdpa319", "host_name": hostName}

	t.Run("missing_name", func(t *testing.T) {
		rec, err := run(t, map[string]string{"host_name": hostName}, nil)
		require.EqualError(t, err, "Failed to find PCI slot name for vDPA device")
		require.Empty(t, rec.deleted)
	})

	t.Run("delete_error", func(t *testing.T) {
		rec, err := run(t, named, errDelete)
		require.True(t, err == errDelete)
		require.Equal(t, []string{"vdpa319"}, rec.deleted)
		require.Equal(t, []bool{true}, rec.held)
	})

	// Last, so that a deadlock cannot hold the VF mutex in front of the other cases.
	t.Run("delete_success", func(t *testing.T) {
		rec, err := run(t, named, nil)
		require.Error(t, err)
		require.True(t, strings.HasPrefix(err.Error(), "Failed to bring down the host interface \"i319none\": "), err.Error())
		require.Equal(t, []string{"vdpa319"}, rec.deleted)
		require.Equal(t, []bool{true}, rec.held)
	})
}
