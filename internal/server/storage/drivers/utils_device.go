package drivers

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"golang.org/x/sys/unix"

	"github.com/lxc/incus/v7/internal/linux"
	"github.com/lxc/incus/v7/shared/logger"
)

// CheckVolumeDevice checks that an open device is the LVM volume at volumePath ("/dev/<vg>/<lv>", see GetQcow2BackingFilePath).
// The number in a path like "/dev/dm-5" can go to another volume once its own is deactivated, but not while the device is open.
func CheckVolumeDevice(device *os.File, volumePath string) error {
	volume, ok := strings.CutPrefix(volumePath, "/dev/")
	if !ok {
		return nil // A volume in an image file has no device number.
	}

	var stat unix.Stat_t
	err := unix.Fstat(int(device.Fd()), &stat)
	if err != nil {
		return fmt.Errorf("Failed checking device %q of volume %q: %w", device.Name(), volume, err)
	}

	if stat.Mode&unix.S_IFMT != unix.S_IFBLK {
		return fmt.Errorf("%q of volume %q isn't a block device", device.Name(), volume)
	}

	rdev := uint64(stat.Rdev)
	content, err := os.ReadFile(filepath.Join("/sys/dev/block", fmt.Sprintf("%d:%d", unix.Major(rdev), unix.Minor(rdev)), "dm", "name"))
	if err != nil {
		return fmt.Errorf("Failed checking device %q of volume %q: %w", device.Name(), volume, err)
	}

	vgName, lvName := filepath.Split(volume)
	name := strings.TrimSpace(string(content))
	if name != lvmDeviceName(filepath.Clean(vgName), lvName) {
		// The name of another volume is only for the server's log.
		logger.Error("Refused a device that isn't the volume's any more", logger.Ctx{"device": device.Name(), "volume": volume, "found": name})
		return fmt.Errorf("Device %q isn't volume %q any more", device.Name(), volume)
	}

	return nil
}

// lvmDeviceName returns the device-mapper name of a logical volume.
func lvmDeviceName(vgName string, lvName string) string {
	return fmt.Sprintf("%s-%s", linux.PathNameEncode(vgName), linux.PathNameEncode(lvName))
}
