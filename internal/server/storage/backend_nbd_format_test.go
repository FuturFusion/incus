//go:build linux && cgo && !agent

package storage

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/db"
	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/shared/api"
)

// nbdFormatTestInstance is a stopped VM with a root disk.
type nbdFormatTestInstance struct {
	blockFormatTestInstance
}

// Project returns the default project.
func (i *nbdFormatTestInstance) Project() api.Project {
	return api.Project{Name: api.ProjectDefaultName}
}

// ExpandedDevices returns the root disk.
func (i *nbdFormatTestInstance) ExpandedDevices() deviceConfig.Devices {
	return deviceConfig.Devices{"root": {"type": "disk", "path": "/", "pool": "dispatch"}}
}

// TestOfflineNBDRunsPendingFormatCheck checks that an offline NBD export, which trusts the declared format, first runs the
// volume's pending format check and isn't started when that fails.
func TestOfflineNBDRunsPendingFormatCheck(t *testing.T) {
	errRepair := errors.New("Repair refused")

	for name, volType := range map[string]int{"instance": db.StoragePoolVolumeTypeVM, "custom": db.StoragePoolVolumeTypeCustom} {
		t.Run(name, func(t *testing.T) {
			b, d := newBlockFormatTestBackend(t, volType, map[string]string{"block.type": "raw", testFormatCheckKey: "true"})
			d.repairError = errRepair

			var err error
			if volType == db.StoragePoolVolumeTypeVM {
				inst := &nbdFormatTestInstance{blockFormatTestInstance{name: "vol", path: t.TempDir()}}
				_, _, err = b.GetInstanceNBD(inst, false)
			} else {
				// The lookup of the instance using the volume needs the recorded pool.
				b.state.OS.MockMode = false
				_, _, err = b.GetCustomVolumeNBD(api.ProjectDefaultName, "vol", false)
			}

			require.ErrorIs(t, err, errRepair)
			require.Equal(t, 1, d.repaired)
		})
	}
}
