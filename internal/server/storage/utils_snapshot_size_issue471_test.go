//go:build linux && cgo && !agent

package storage

import (
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/internal/server/storage/drivers"
	"github.com/lxc/incus/v7/shared/api"
)

// TestIssue471SnapshotSizeUsesParentFormat checks that a snapshot recorded without block.type is mounted and sized in its parent's format.
func TestIssue471SnapshotSizeUsesParentFormat(t *testing.T) {
	const size = 4 * 1024 * 1024

	qcow2Config := map[string]string{"block.type": drivers.BlockVolumeTypeQcow2}
	tests := []struct {
		name       string
		volType    int
		parent     map[string]string
		snapConfig map[string]string
		active     bool
		qcow2      bool
	}{
		{name: "custom_inactive", volType: db.StoragePoolVolumeTypeCustom, parent: qcow2Config, snapConfig: map[string]string{}, qcow2: true},
		{name: "custom_active", volType: db.StoragePoolVolumeTypeCustom, parent: qcow2Config, snapConfig: map[string]string{}, active: true, qcow2: true},
		{name: "vm_inactive", volType: db.StoragePoolVolumeTypeVM, parent: qcow2Config, snapConfig: map[string]string{}, qcow2: true},
		{name: "vm_active", volType: db.StoragePoolVolumeTypeVM, parent: qcow2Config, snapConfig: map[string]string{}, active: true, qcow2: true},
		{name: "keyed", volType: db.StoragePoolVolumeTypeCustom, parent: qcow2Config, snapConfig: qcow2Config, qcow2: true},
		{name: "raw_parent", volType: db.StoragePoolVolumeTypeCustom, parent: map[string]string{"block.type": drivers.BlockVolumeTypeRaw}, snapConfig: map[string]string{}, active: true},
		{name: "keyless_parent", volType: db.StoragePoolVolumeTypeCustom, parent: map[string]string{}, snapConfig: map[string]string{}, active: true},
	}

	t.Run("filesystem", func(t *testing.T) {
		got, err := CalculateVolumeSnapshotSize(api.ProjectDefaultName, nil, drivers.ContentTypeFS, drivers.VolumeTypeCustom, "vol", "snap0")
		require.NoError(t, err)
		require.Zero(t, got)
	})

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			b, _ := newBlockFormatTestBackend(t, tc.volType, tc.parent)
			issue471AddSnapshot(t, b.id, b.state, "vol/snap0", tc.volType, tc.snapConfig, time.Unix(1700000001, 0).UTC())

			path := filepath.Join(t.TempDir(), "snap0.img")
			issue471Image(t, path, make([]byte, size), "")
			physical := issue471Pad(t, path)

			d := &issue471SnapshotDriver{Driver: b.driver, path: path, active: tc.active}
			b.driver = d

			volumeType := drivers.VolumeTypeCustom
			if tc.volType == db.StoragePoolVolumeTypeVM {
				volumeType = drivers.VolumeTypeVM
			}

			got, err := CalculateVolumeSnapshotSize(api.ProjectDefaultName, b, drivers.ContentTypeBlock, volumeType, "vol", "snap0")
			require.NoError(t, err)
			require.Len(t, d.mounted, 1)
			require.Equal(t, tc.qcow2, d.mounted[0] == drivers.BlockVolumeTypeQcow2)
			require.Equal(t, d.mounted, d.unmounted)

			if tc.qcow2 {
				require.Equal(t, int64(size), got)
			} else {
				require.Equal(t, physical, got)
			}

			dbVol, err := VolumeDBGet(b, api.ProjectDefaultName, "vol/snap0", volumeType)
			require.NoError(t, err)
			require.EqualValues(t, tc.snapConfig, dbVol.Config)
		})
	}
}
