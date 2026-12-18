package drivers

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/shared/logger"
)

// TestIssue216LVMClusterSnapshotSharedCheck checks that the lvmcluster snapshot refusal reads the volume's own security.shared, not the pool default.
func TestIssue216LVMClusterSnapshotSharedCheck(t *testing.T) {
	const (
		sharedErr = `Snapshots of shared custom storage volumes aren't supported on "lvmcluster"`
		rawErr    = `Snapshots of raw block volumes aren't supported on "lvmcluster"`
	)

	poolShared := map[string]string{"volume.security.shared": "true"}

	tests := []struct {
		name       string
		poolConfig map[string]string
		vol        testLVMVolume
		parent     string // Parent volume name, set when the snapshot must pass both refusals and reach the exclusive lock.
		wantErr    string // Exact refusal, set when the snapshot must be refused before any LVM command.
	}{
		{name: "custom_qcow2_pool_shared", poolConfig: poolShared, vol: testLVMVolume{VolumeTypeCustom, ContentTypeBlock, "vol/snap0", map[string]string{"block.type": BlockVolumeTypeQcow2}}, parent: "vol"},
		{name: "vm_qcow2_pool_shared", poolConfig: poolShared, vol: testLVMVolume{VolumeTypeVM, ContentTypeBlock, "vm/snap0", map[string]string{"block.type": BlockVolumeTypeQcow2}}, parent: "vm"},
		{name: "dependent_qcow2_pool_shared", poolConfig: poolShared, vol: testLVMVolume{VolumeTypeCustom, ContentTypeBlock, "vol/snap0", map[string]string{"block.type": BlockVolumeTypeQcow2, "dependent": "true"}}, parent: "vol"},
		{name: "raw_pool_shared", poolConfig: poolShared, vol: testLVMVolume{VolumeTypeCustom, ContentTypeBlock, "vol/snap0", map[string]string{"block.type": BlockVolumeTypeRaw}}, wantErr: rawErr},
		{name: "qcow2_own_false_pool_shared", poolConfig: poolShared, vol: testLVMVolume{VolumeTypeCustom, ContentTypeBlock, "vol/snap0", map[string]string{"block.type": BlockVolumeTypeQcow2, "security.shared": "false"}}, parent: "vol"},
		{name: "qcow2_own_empty_pool_shared", poolConfig: poolShared, vol: testLVMVolume{VolumeTypeCustom, ContentTypeBlock, "vol/snap0", map[string]string{"block.type": BlockVolumeTypeQcow2, "security.shared": ""}}, parent: "vol"},
		{name: "raw_own_shared_pool_shared", poolConfig: poolShared, vol: testLVMVolume{VolumeTypeCustom, ContentTypeBlock, "vol/snap0", map[string]string{"block.type": BlockVolumeTypeRaw, "security.shared": "true"}}, wantErr: sharedErr},
		{name: "qcow2_no_pool_default", vol: testLVMVolume{VolumeTypeCustom, ContentTypeBlock, "vol/snap0", map[string]string{"block.type": BlockVolumeTypeQcow2}}, parent: "vol"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newFakeLVM(t, "-1:-1")
			f.setFlag(t, "fail-ey")

			d := newTestLVM(true, tt.poolConfig, logger.Log)
			snapVol, _ := tt.vol.newVolume(d)

			err := d.CreateVolumeSnapshot(snapVol, nil)
			if tt.wantErr != "" {
				require.EqualError(t, err, tt.wantErr)
				require.Nil(t, f.requests(t))
				return
			}

			// Both refusals passed, so the snapshot fails at the injected exclusive lock of its parent.
			parentPath := d.lvmPath(d.config["lvm.vg_name"], tt.vol.volType, tt.vol.contentType, tt.parent)
			require.ErrorContains(t, err, "Failed to acquire exclusive lock on LVM logical volume")
			require.ErrorContains(t, err, "injected exclusive activation failure")
			require.Equal(t, lvmRequests(parentPath, "fail:ey"), f.requests(t))
		})
	}
}
