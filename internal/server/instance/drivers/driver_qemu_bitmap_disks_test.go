package drivers

import (
	"fmt"
	"testing"

	internalInstance "github.com/lxc/incus/v7/internal/instance"
	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/shared/api"
)

// issue262Call runs fn and turns a panic into an error, so a test fails instead of aborting.
func issue262Call(fn func() error) (err error) {
	defer func() {
		r := recover()
		if r != nil {
			err = fmt.Errorf("Panic: %v", r)
		}
	}()

	return fn()
}

// issue262HasBitmap reports whether the current top node of the given fake device holds the named bitmap.
func issue262HasBitmap(model *bug107Monitor, device string, name string) bool {
	model.mu.Lock()
	defer model.mu.Unlock()

	node, ok := model.nodes[model.devices[device]]
	if !ok {
		return false
	}

	_, ok = node.bitmaps[name]

	return ok
}

// TestIssue262InstanceBitmapsSkipDisksWithoutBlockNode checks that instance-wide bitmaps leave out dependent disks without a block node.
func TestIssue262InstanceBitmapsSkipDisksWithoutBlockNode(t *testing.T) {
	d, model := newIssue160Fixture(t)
	d.expandedDevices["data"]["required"] = "false"
	d.expandedDevices["share"] = deviceConfig.Device{"type": "disk", "pool": "test", "source": "share", "dependent": "true", "path": "/mnt/share"}
	// The ISO sorts before data, so stopping at the first disk without a block node would miss data.
	d.expandedDevices["cdrom"] = deviceConfig.Device{"type": "disk", "pool": "test", "source": "cdrom", "dependent": "true", "attached": "false"}
	d.expandedDevices["optional"] = deviceConfig.Device{"type": "disk", "pool": "test", "source": "optional", "dependent": "true", "required": "false"}
	d.expandedDevices["legacy"] = deviceConfig.Device{"type": "disk", "pool": "test", "source": "legacy", "dependent": "true", "optional": "true"}

	// Collect the disks as instanceBitmapsPost does.
	rootDiskName, _, err := internalInstance.GetRootDiskDevice(d.ExpandedDevices().CloneNative())
	if err != nil {
		t.Fatal(err)
	}

	devNames := []string{rootDiskName}
	err = d.ForEachDependentDiskType(func(dev deviceConfig.DeviceNamed) error {
		devNames = append(devNames, dev.Name)

		return nil
	})
	if err != nil {
		t.Fatal(err)
	}

	if len(devNames) != 6 {
		t.Fatalf("Invalid fixture: disks %q", devNames)
	}

	err = issue262Call(func() error {
		return d.CreateBitmap(devNames, api.StorageVolumeBitmapsPost{Name: "inc0", Persistent: true})
	})
	if err != nil {
		t.Fatalf("Instance-wide bitmap creation for %q failed: %v", devNames, err)
	}

	for _, device := range []string{"dev-root", "dev-data"} {
		if !issue262HasBitmap(model, device, "inc0") {
			t.Errorf("Disk %q has no bitmap", device)
		}
	}
}

// TestIssue262BitmapsRefuseDiskWithoutBlockNode checks that requests needing a disk without a block node fail cleanly.
func TestIssue262BitmapsRefuseDiskWithoutBlockNode(t *testing.T) {
	dependent := deviceConfig.Device{"type": "disk", "pool": "test", "source": "optional", "dependent": "true", "required": "false"}
	independent := deviceConfig.Device{"type": "disk", "pool": "test", "source": "optional", "required": "false"}
	missing := `No block device found for disk "optional"`

	tests := []struct {
		name string
		dev  deviceConfig.Device // The disk without a block node, added as "optional".
		root bool                // The root disk's node is gone.
		call func(d *qemu) error
		want string
	}{
		{
			name: "root-missing",
			root: true,
			call: func(d *qemu) error {
				return d.CreateBitmap([]string{"root", "data"}, api.StorageVolumeBitmapsPost{Name: "inc0", Persistent: true})
			},
			want: `No block device found for root disk "root"`,
		},
		{
			name: "create",
			dev:  dependent,
			call: func(d *qemu) error {
				return d.CreateBitmap([]string{"optional"}, api.StorageVolumeBitmapsPost{Name: "inc0", Persistent: true})
			},
			want: missing,
		},
		{
			name: "get",
			dev:  independent,
			call: func(d *qemu) error {
				bitmaps, err := d.GetBitmaps("optional")
				if bitmaps != nil {
					return fmt.Errorf("Unexpected bitmaps %v (error %v)", bitmaps, err)
				}

				return err
			},
			want: missing,
		},
		{
			name: "delete",
			dev:  dependent,
			call: func(d *qemu) error {
				return d.DeleteBitmap("optional", "inc0")
			},
			want: missing,
		},
		{
			name: "nbd",
			dev:  independent,
			call: func(d *qemu) error {
				conn, cleanup, err := d.ConnectNBD("optional", 0, false)
				if cleanup != nil {
					cleanup()
				}

				if conn != nil || cleanup != nil {
					return fmt.Errorf("Unexpected connection or cleanup (error %v)", err)
				}

				return err
			},
			want: `Failed fetching bitmaps for "optional": ` + missing,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			d, model := newIssue160Fixture(t)
			if tt.dev != nil {
				d.expandedDevices["optional"] = tt.dev
			}

			if tt.root {
				model.mu.Lock()
				delete(model.nodes, d.blockNodeName("root"))
				delete(model.devices, "dev-root")
				model.mu.Unlock()
			}

			boundary := issue160Boundary(model)
			err := issue262Call(func() error { return tt.call(d) })
			if err == nil || err.Error() != tt.want {
				t.Errorf("Error = %v, want %q", err, tt.want)
			}

			if len(issue160Commands(model, boundary, "transaction")) != 0 {
				t.Error("Refused request sent a bitmap transaction")
			}

			if issue262HasBitmap(model, "dev-data", "inc0") {
				t.Error("Refused request created a bitmap on data")
			}
		})
	}
}
