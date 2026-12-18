package drivers

import (
	"maps"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/shared/logger"
)

// TestGenericRunFillerTargetFormat checks that a filler is asked for the format of the volume's own block.type, not the pool's.
func TestGenericRunFillerTargetFormat(t *testing.T) {
	tests := []struct {
		name       string
		driver     string // One of "lvmcluster", "lvm" or "dir".
		volType    VolumeType
		poolConfig map[string]string
		volConfig  map[string]string
		want       []string // Accepted formats.
	}{
		{name: "lvmcluster_raw_VM", driver: "lvmcluster", volType: VolumeTypeVM, volConfig: map[string]string{"block.type": BlockVolumeTypeRaw}, want: []string{BlockVolumeTypeRaw}},
		{name: "lvmcluster_raw_custom_block", driver: "lvmcluster", volType: VolumeTypeCustom, volConfig: map[string]string{"block.type": BlockVolumeTypeRaw}, want: []string{BlockVolumeTypeRaw}},
		{name: "lvmcluster_pool_default_raw", driver: "lvmcluster", volType: VolumeTypeVM, poolConfig: map[string]string{"volume.block.type": BlockVolumeTypeRaw}, want: []string{BlockVolumeTypeRaw}},
		{name: "lvmcluster_qcow2_VM", driver: "lvmcluster", volType: VolumeTypeVM, volConfig: map[string]string{"block.type": BlockVolumeTypeQcow2}, want: []string{BlockVolumeTypeQcow2}},
		{name: "lvmcluster_qcow2_custom_block", driver: "lvmcluster", volType: VolumeTypeCustom, volConfig: map[string]string{"block.type": BlockVolumeTypeQcow2}, want: []string{BlockVolumeTypeQcow2}},
		{name: "lvmcluster_default_qcow2", driver: "lvmcluster", volType: VolumeTypeVM, want: []string{BlockVolumeTypeQcow2}},
		{name: "plain_lvm_VM", driver: "lvm", volType: VolumeTypeVM, want: []string{BlockVolumeTypeRaw}},
		{name: "dir_VM", driver: "dir", volType: VolumeTypeVM, want: []string{"", BlockVolumeTypeRaw}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			poolConfig := map[string]string{}
			maps.Copy(poolConfig, tt.poolConfig)

			volConfig := map[string]string{}
			maps.Copy(volConfig, tt.volConfig)

			var d Driver
			if tt.driver == "dir" {
				dirDriver := &dir{}
				dirDriver.init(nil, "pool", poolConfig, logger.Log, nil, nil)
				d = dirDriver
			} else {
				lvmDriver := &lvm{clustered: tt.driver == "lvmcluster"}
				lvmDriver.init(nil, "pool", poolConfig, logger.Log, nil, nil)
				d = lvmDriver
			}

			vol := NewVolume(d, "pool", tt.volType, ContentTypeBlock, "vol", volConfig, poolConfig)
			require.NoError(t, d.FillVolumeConfig(vol))

			calls := 0
			gotFormat := ""
			filler := &VolumeFiller{
				Fill: func(vol Volume, rootBlockPath string, allowUnsafeResize bool, targetIsZero bool, targetFormat string) (int64, error) {
					calls++
					gotFormat = targetFormat
					return 4096, nil
				},
			}

			err := genericRunFiller(d, vol, "unused-device", filler, false)
			require.NoError(t, err)
			require.Equal(t, 1, calls)
			require.Contains(t, tt.want, gotFormat)
			require.Equal(t, int64(4096), filler.Size)
		})
	}
}
