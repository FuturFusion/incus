package drivers

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"

	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	storagePools "github.com/lxc/incus/v7/internal/server/storage"
	"github.com/lxc/incus/v7/shared/api"
)

// TestAttachAndVolumeOverwrite checks that attaching a volume to a running VM and replacing the volume's content refuse
// each other, in both orders, as they would otherwise wait for each other's locks forever.
func TestAttachAndVolumeOverwrite(t *testing.T) {
	d, _, _ := issue705Fixture(t)
	devices := deviceConfig.Devices{
		"data": {"type": "disk", "pool": "pool1", "source": "vol"},
		"nic":  {"type": "nic", "network": "net1"},
	}

	overwrite, err := storagePools.ReserveCustomVolumeOverwrite("pool1", api.ProjectDefaultName, "vol")
	require.NoError(t, err)

	_, err = storagePools.ReserveAttachedDevices(d, devices)
	require.EqualError(t, err, `Can't attach custom volume "vol" on pool "pool1" while it is being created, refreshed, restored or moved`)
	require.True(t, api.StatusErrorCheck(err, http.StatusConflict))

	overwrite()

	attached, err := storagePools.ReserveAttachedDevices(d, devices)
	require.NoError(t, err)

	_, err = storagePools.ReserveCustomVolumeOverwrite("pool1", api.ProjectDefaultName, "vol")
	require.True(t, api.StatusErrorCheck(err, http.StatusConflict))

	// Other volumes aren't affected, and an ended attach keeps nothing.
	other, err := storagePools.ReserveCustomVolumeOverwrite("pool1", api.ProjectDefaultName, "other")
	require.NoError(t, err)
	other()
	attached()

	overwrite, err = storagePools.ReserveCustomVolumeOverwrite("pool1", api.ProjectDefaultName, "vol")
	require.NoError(t, err)
	overwrite()
}
