//go:build linux

package drivers

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"golang.org/x/sys/unix"
)

var testBlockDevicesOnce = sync.OnceValues(newTestBlockDevices)

// errNoTestLoopDevice marks a machine, or a user, that can't have a loop device: the test is skipped then, any other failure fails it.
var errNoTestLoopDevice = errors.New("No loop device")

// testBlockDevice is a block device that fake logical volumes resolve to.
type testBlockDevice struct {
	number string // major:minor, as in /sys/dev/block.
	path   string
	file   *os.File // Kept open, and reachable so that it isn't collected: the last close clears the loop device.
}

// testBlockDevices returns two loop devices on empty files that only this test process uses, for fake logical volumes to resolve to.
// The machine's own devices come and go, or get mounted, with other work on it; these stay until the process ends. It skips without root
// or loop devices.
func testBlockDevices(t *testing.T) []testBlockDevice {
	t.Helper()

	if os.Geteuid() != 0 {
		t.Skip("Creating a loop device to stand for a logical volume needs root")
	}

	devices, err := testBlockDevicesOnce()
	if errors.Is(err, errNoTestLoopDevice) {
		t.Skipf("No loop device to stand for a logical volume: %v", err)
	} else if err != nil {
		t.Fatalf("Failed setting up a loop device to stand for a logical volume: %v", err)
	}

	return devices
}

// newTestBlockDevices sets up the loop devices. They are cleared automatically once the process closes them, at its end.
func newTestBlockDevices() (devices []testBlockDevice, retErr error) {
	control, err := os.OpenFile("/dev/loop-control", os.O_RDWR, 0)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", errNoTestLoopDevice, err)
	}

	defer func() { _ = control.Close() }()

	// A device set up before a failure is cleared at once.
	defer func() {
		if retErr != nil {
			for _, device := range devices {
				_ = device.file.Close()
			}
		}
	}()

	for attempt := 0; len(devices) < 2; attempt++ {
		if attempt >= 20 {
			return devices, fmt.Errorf("%w: every free loop device was taken meanwhile", errNoTestLoopDevice)
		}

		index, err := unix.IoctlRetInt(int(control.Fd()), unix.LOOP_CTL_GET_FREE)
		if err != nil {
			return devices, fmt.Errorf("%w: %w", errNoTestLoopDevice, err)
		}

		device, err := newTestLoopDevice(fmt.Sprintf("/dev/loop%d", index))
		if errors.Is(err, unix.EBUSY) {
			continue // Another process configured it first.
		} else if err != nil {
			return devices, err
		}

		devices = append(devices, *device)
	}

	return devices, nil
}

// newTestLoopDevice attaches an empty file to the loop device and keeps the device open for the rest of the process.
func newTestLoopDevice(path string) (*testBlockDevice, error) {
	backing, err := os.CreateTemp("", "incus-test-loop-")
	if err != nil {
		return nil, err
	}

	defer func() { _ = backing.Close() }()
	defer func() { _ = os.Remove(backing.Name()) }()

	err = backing.Truncate(1024 * 1024)
	if err != nil {
		return nil, err
	}

	device, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", errNoTestLoopDevice, err)
	}

	config := unix.LoopConfig{Fd: uint32(backing.Fd()), Info: unix.LoopInfo64{Flags: unix.LO_FLAGS_AUTOCLEAR}}
	err = unix.IoctlLoopConfigure(int(device.Fd()), &config)
	if err != nil {
		_ = device.Close()

		// Kernels before 5.8 don't know LOOP_CONFIGURE.
		if errors.Is(err, unix.ENOTTY) || errors.Is(err, unix.EINVAL) {
			return nil, fmt.Errorf("%w: %w", errNoTestLoopDevice, err)
		}

		return nil, err
	}

	stat := unix.Stat_t{}
	err = unix.Fstat(int(device.Fd()), &stat)
	if err != nil {
		_ = device.Close()
		return nil, err
	}

	number := fmt.Sprintf("%d:%d", unix.Major(stat.Rdev), unix.Minor(stat.Rdev))
	target, err := os.Readlink(filepath.Join("/sys/dev/block", number))
	if err != nil {
		_ = device.Close()
		return nil, err
	}

	return &testBlockDevice{number: number, path: filepath.Join("/dev", filepath.Base(target)), file: device}, nil
}
