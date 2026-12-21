package drivers

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestIssue710CheckVolumeDevice checks that an open device is only accepted for the volume that has it.
func TestIssue710CheckVolumeDevice(t *testing.T) {
	image, err := os.Create(filepath.Join(t.TempDir(), "root.img"))
	require.NoError(t, err)
	defer func() { _ = image.Close() }()

	// An image file has no device number, but a file isn't taken for the device of an LVM volume.
	require.NoError(t, CheckVolumeDevice(image, image.Name()))
	require.ErrorContains(t, CheckVolumeDevice(image, "/dev/vg/lv"), "isn't a block device")

	_, err = exec.LookPath("dmsetup")
	if os.Geteuid() != 0 || err != nil {
		t.Skip("Device-mapper devices need root and dmsetup")
	}

	// The names have the characters that LVM and device-mapper escape.
	vgName := fmt.Sprintf("issue710-%d", os.Getpid())
	const lvName = "virtual-machines_vm--1.block"
	name := lvmDeviceName(vgName, lvName)
	require.Equal(t, fmt.Sprintf("issue710--%d-virtual--machines_vm----1.block", os.Getpid()), name)
	out, err := exec.Command("dmsetup", "create", name, "--table", "0 2048 zero").CombinedOutput()
	if err != nil {
		t.Skipf("Device-mapper isn't available: %s", out)
	}

	t.Cleanup(func() { _ = exec.Command("dmsetup", "remove", "--retry", name).Run() })
	device, err := os.Open(filepath.Join("/dev/mapper", name))
	require.NoError(t, err)
	defer func() { _ = device.Close() }()

	require.NoError(t, CheckVolumeDevice(device, "/dev/"+vgName+"/"+lvName))

	// Nothing can free the number of an open device.
	require.Error(t, exec.Command("dmsetup", "remove", name).Run())
	require.NoError(t, CheckVolumeDevice(device, "/dev/"+vgName+"/"+lvName))

	// The error doesn't name the volume that has the device.
	require.EqualError(t, CheckVolumeDevice(device, "/dev/"+vgName+"/virtual-machines_vm--1-snap0.block"),
		fmt.Sprintf("Device %q isn't volume %q any more", "/dev/mapper/"+name, vgName+"/virtual-machines_vm--1-snap0.block"))
}
