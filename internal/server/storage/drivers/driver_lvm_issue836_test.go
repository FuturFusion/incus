//go:build linux

package drivers

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	"github.com/lxc/incus/v7/internal/server/migration"
	"github.com/lxc/incus/v7/shared/logger"
)

// issue836Fixture is a qcow2 VM on a clustered LVM pool whose fake lvdisplay and lvchange keep each logical volume's activation.
type issue836Fixture struct {
	d      *lvm
	block  Volume
	config Volume
	dir    string
}

// newIssue836Fixture installs the fake commands. An active logical volume resolves to the device number.
func newIssue836Fixture(t *testing.T, devNum string, blockMode string, configMode string) *issue836Fixture {
	t.Helper()

	t.Setenv("INCUS_DIR", t.TempDir())
	dir := t.TempDir()
	for _, command := range []string{"lvdisplay", "lvchange"} {
		require.NoError(t, os.WriteFile(filepath.Join(dir, command), []byte(qcow2CopyCommands), 0o755))
	}

	t.Setenv("INCUS_LVM_QCOW2_COPY_STATE", dir)
	t.Setenv("PATH", dir)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "devnum"), []byte(devNum+"\n"), 0o600))

	d := newTestLVM(true, nil, logger.Log)
	block := NewVolume(d, d.name, VolumeTypeVM, ContentTypeBlock, "vm", map[string]string{"block.type": BlockVolumeTypeQcow2}, d.config)
	f := &issue836Fixture{d: d, block: block, config: block.NewVMBlockFilesystemVolume(), dir: dir}
	f.setMode(t, f.block, blockMode)
	f.setMode(t, f.config, configMode)
	require.NoError(t, os.MkdirAll(f.config.MountPath(), 0o711))

	return f
}

// stateFile returns the file in which the fake commands keep the activation of the volume's logical volume.
func (f *issue836Fixture) stateFile(vol Volume) string {
	return filepath.Join(f.dir, "lv-"+filepath.Base(f.d.lvmPath("vg", vol.volType, vol.contentType, vol.name)))
}

// setMode activates the logical volume with an lvchange mode, or deactivates it with "".
func (f *issue836Fixture) setMode(t *testing.T, vol Volume, mode string) {
	t.Helper()

	data := ""
	if mode != "" {
		data = mode + "\n"
	}

	require.NoError(t, os.WriteFile(f.stateFile(vol), []byte(data), 0o600))
}

// mode returns the lvchange mode the logical volume is active with, "" while inactive.
func (f *issue836Fixture) mode(t *testing.T, vol Volume) string {
	t.Helper()

	data, err := os.ReadFile(f.stateFile(vol))
	require.NoError(t, err)

	return strings.TrimSpace(string(data))
}

// changes returns the lvchange calls as "change <mode> <logical volume>".
func (f *issue836Fixture) changes(t *testing.T) []string {
	t.Helper()

	data, err := os.ReadFile(filepath.Join(f.dir, "events"))
	if os.IsNotExist(err) {
		return nil
	}

	require.NoError(t, err)

	return strings.Split(strings.TrimSpace(string(data)), "\n")
}

// TestIssue836FailedLiveMoveReleasesConfigVolume checks that the rollback of a live move's target that failed before its start mounted the VM deactivates the VM's config volume as well as its block volume.
func TestIssue836FailedLiveMoveReleasesConfigVolume(t *testing.T) {
	device := testBlockDevices(t)[0]
	f := newIssue836Fixture(t, device.number, "", "")

	// The target activates both logical volumes shared, as the source uses them until the move completes.
	err := f.d.CreateVolumeFromMigration(f.block, nil, migration.VolumeTargetArgs{ClusterMoveSourceName: "vm", Live: true}, nil, nil)
	require.NoError(t, err)
	require.Equal(t, "sy", f.mode(t, f.block))
	require.Equal(t, "sy", f.mode(t, f.config))

	// The receive's rollback unmounts the instance.
	unmounted, err := f.d.UnmountVolume(f.block, false, nil)
	require.NoError(t, err)
	require.True(t, unmounted)
	require.Empty(t, f.mode(t, f.block))
	require.Empty(t, f.mode(t, f.config), "The VM's config volume stays active on the target")
}

// TestIssue836ConfigVolumeKeptWhileUsed checks that an unmount leaves the config volume of a VM active while it is used or kept, and changes nothing for an inactive VM.
func TestIssue836ConfigVolumeKeptWhileUsed(t *testing.T) {
	tests := []struct {
		name          string
		blockMode     string
		configMode    string
		snapshotMount bool // The config of a qcow2 snapshot is mounted from the VM's config volume.
		unmountConfig bool // Unmount the config volume itself rather than the block volume.
		keepBlockDev  bool
		wantUnmounted bool
		wantBlockMode string
		wantChanges   []string
	}{
		{
			name:          "Snapshot config mounted from the config volume",
			blockMode:     "ey",
			configMode:    "ey",
			snapshotMount: true,
			wantUnmounted: true,
			wantChanges:   []string{"change n vg/virtual-machines_vm.block"},
		},
		{
			name:          "Block device kept, as for a filesystem shrink",
			blockMode:     "ey",
			configMode:    "ey",
			unmountConfig: true,
			keepBlockDev:  true,
			wantBlockMode: "ey",
		},
		{
			name: "Inactive VM",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			device := testBlockDevices(t)[0]
			f := newIssue836Fixture(t, device.number, tt.blockMode, tt.configMode)

			if tt.snapshotMount {
				snapConfig, err := f.config.NewSnapshot("snap0")
				require.NoError(t, err)
				require.NoError(t, os.MkdirAll(snapConfig.MountPath(), 0o700))

				// A tmpfs mounted with the device as its source stands for the snapshot config's mount of the config volume.
				require.NoError(t, unix.Mount(device.path, snapConfig.MountPath(), "tmpfs", 0, "size=64k"))
				t.Cleanup(func() { _ = unix.Unmount(snapConfig.MountPath(), unix.MNT_DETACH) })
			}

			vol := f.block
			if tt.unmountConfig {
				vol = f.config
			}

			unmounted, err := f.d.UnmountVolume(vol, tt.keepBlockDev, nil)
			require.NoError(t, err)
			require.Equal(t, tt.wantUnmounted, unmounted)
			require.Equal(t, tt.wantBlockMode, f.mode(t, f.block))
			require.Equal(t, tt.configMode, f.mode(t, f.config))
			require.Equal(t, tt.wantChanges, f.changes(t))
		})
	}
}

// TestIssue836ConfigVolumeKeptWhileReferenced checks that the config volume of a VM stays active while a mount reference remains, and that its release reports no unmount.
func TestIssue836ConfigVolumeKeptWhileReferenced(t *testing.T) {
	device := testBlockDevices(t)[0]
	f := newIssue836Fixture(t, device.number, "", "sy")
	f.config.MountRefCountIncrement()
	f.config.MountRefCountIncrement()
	t.Cleanup(func() {
		for f.config.MountInUse() {
			f.config.MountRefCountDecrement()
		}
	})

	unmounted, err := f.d.UnmountVolume(f.config, false, nil)
	require.NoError(t, err)
	require.False(t, unmounted)
	require.Equal(t, "sy", f.mode(t, f.config))
	require.True(t, f.config.MountInUse())

	unmounted, err = f.d.UnmountVolume(f.config, false, nil)
	require.NoError(t, err)
	require.False(t, unmounted)
	require.Empty(t, f.mode(t, f.config), "The VM's config volume stays active once its last reference is gone")
	require.False(t, f.config.MountInUse())
}
