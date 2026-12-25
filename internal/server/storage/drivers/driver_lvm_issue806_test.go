//go:build linux

package drivers

import (
	"encoding/binary"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/shared/logger"
)

// issue806Wrapper records every LVM command and can fail one activation or garble one device lookup before it runs the
// fake command of qcow2CopyCommands.
const issue806Wrapper = `#!/bin/sh
state="$INCUS_LVM_QCOW2_COPY_STATE"
name="${0##*/}"
last=
for arg in "$@"; do
	last="$arg"
done

printf '%s %s\n' "$name" "$*" >> "$state/trace"
lv="${last##*/}"
if [ "$name" = lvchange ] && [ "$2" = sy ] && [ -f "$state/fail-change-$lv" ]; then
	exit 1
fi

if [ "$name" = lvdisplay ] && [ -s "$state/lv-$lv" ] && [ -s "$state/garble-display-$lv" ]; then
	: > "$state/garble-display-$lv"
	echo garbled
	exit 0
fi

exec "$state/real/$name" "$@"
`

// issue806LV is a fake logical volume: a name below the volume, empty for the volume itself, and whether it starts active.
type issue806LV struct {
	name   string
	active bool
}

// issue806Fixture is a fake LVM driver with one volume, the state of its fake logical volumes and a loop device for its head.
type issue806Fixture struct {
	d      *lvm
	vol    Volume
	state  string
	device string
}

// newIssue806Fixture sets up the fake LVM commands for the volume "vol" and its logical volumes, with its head on a loop device of
// this test whose qcow2 header names a backing file or not.
func newIssue806Fixture(t *testing.T, volType VolumeType, contentType ContentType, config map[string]string, backing bool, lvs []issue806LV) *issue806Fixture {
	t.Helper()

	if os.Geteuid() != 0 {
		t.Skip("Creating a loop device to stand for a logical volume needs root")
	}

	// The head's header is written, so the test uses loop devices of its own.
	devices, err := newTestBlockDevices()
	if errors.Is(err, errNoTestLoopDevice) {
		t.Skipf("No loop device to stand for a logical volume: %v", err)
	}

	require.NoError(t, err)
	t.Cleanup(func() {
		for _, device := range devices {
			_ = device.file.Close()
		}
	})

	header := make([]byte, 104)
	binary.BigEndian.PutUint32(header[0:4], 0x514649fb)
	binary.BigEndian.PutUint32(header[4:8], 3)
	binary.BigEndian.PutUint32(header[20:24], 16)
	binary.BigEndian.PutUint64(header[24:32], 1024*1024)
	binary.BigEndian.PutUint32(header[100:104], 104)
	if backing {
		binary.BigEndian.PutUint64(header[8:16], 104)
	}

	_, err = devices[0].file.WriteAt(header, 0)
	require.NoError(t, err)

	state := t.TempDir()
	require.NoError(t, os.Mkdir(filepath.Join(state, "real"), 0o755))
	for _, command := range []string{"lvs", "lvdisplay", "lvchange", "qemu-img"} {
		require.NoError(t, os.WriteFile(filepath.Join(state, "real", command), []byte(qcow2CopyCommands), 0o755))
		require.NoError(t, os.WriteFile(filepath.Join(state, command), []byte(issue806Wrapper), 0o755))
	}

	t.Setenv("INCUS_LVM_QCOW2_COPY_STATE", state)
	t.Setenv("PATH", state)

	f := &issue806Fixture{d: newTestLVM(true, nil, logger.Log), state: state, device: devices[0].path}
	f.vol = NewVolume(f.d, f.d.name, volType, contentType, "vol", config, f.d.config)

	names := []string{}
	for _, lv := range lvs {
		name := f.lvName(lv.name)
		data := ""
		if lv.active {
			data = "sy\n"
		}

		require.NoError(t, os.WriteFile(filepath.Join(state, "lv-"+name), []byte(data), 0o644))
		names = append(names, name)
	}

	files := map[string]string{"devnum": devices[0].number + "\n", "lv-names": strings.Join(names, "\n") + "\n", "events": "", "fail-info": "\n", "trace": ""}
	for name, contents := range files {
		require.NoError(t, os.WriteFile(filepath.Join(state, name), []byte(contents), 0o644))
	}

	return f
}

// lvName returns the logical volume name of the volume itself (empty name) or of one of its snapshots.
func (f *issue806Fixture) lvName(snapName string) string {
	name := f.vol.name
	if snapName != "" {
		name = GetSnapshotVolumeName(name, snapName)
	}

	return filepath.Base(f.d.lvmPath("vg", f.vol.volType, f.vol.contentType, name))
}

// mode returns the activation mode of a logical volume, empty while inactive.
func (f *issue806Fixture) mode(t *testing.T, snapName string) string {
	t.Helper()

	data, err := os.ReadFile(filepath.Join(f.state, "lv-"+f.lvName(snapName)))
	require.NoError(t, err)

	return strings.TrimSpace(string(data))
}

// snapshot returns the volume of one of the volume's snapshots.
func (f *issue806Fixture) snapshot(snapName string) Volume {
	return NewVolume(f.d, f.d.name, f.vol.volType, f.vol.contentType, GetSnapshotVolumeName(f.vol.name, snapName), f.vol.config, f.d.config)
}

// trace returns the LVM commands run so far.
func (f *issue806Fixture) trace(t *testing.T) []string {
	t.Helper()

	data, err := os.ReadFile(filepath.Join(f.state, "trace"))
	require.NoError(t, err)

	return strings.Split(strings.TrimSpace(string(data)), "\n")
}

// TestIssue806LayersActiveForTask checks that a task on a stopped qcow2 volume with a backing file finds its snapshots' volumes
// active and referenced, in shared mode on a clustered pool, and that afterwards everything this activated is inactive again
// (issue 806).
func TestIssue806LayersActiveForTask(t *testing.T) {
	for _, tc := range []struct {
		name     string
		volType  VolumeType
		headMode string
	}{
		{name: "custom", volType: VolumeTypeCustom, headMode: "sy"},
		{name: "vm", volType: VolumeTypeVM, headMode: "ey"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newIssue806Fixture(t, tc.volType, ContentTypeBlock, map[string]string{"block.type": BlockVolumeTypeQcow2}, true, []issue806LV{{name: ""}, {name: "s0"}, {name: "s1"}, {name: "s2"}})

			ran := false
			err := f.d.ActivateTask(f.vol, func(devPath string, _ *operations.Operation) error {
				ran = true
				require.Equal(t, f.device, devPath)
				require.Equal(t, tc.headMode, f.mode(t, ""))
				for _, snapName := range []string{"s0", "s1", "s2"} {
					require.Equal(t, "sy", f.mode(t, snapName), "Snapshot %s during the task", snapName)
					require.True(t, f.snapshot(snapName).MountInUse(), "Snapshot %s has no reference during the task", snapName)
				}

				return nil
			}, nil)
			require.NoError(t, err)
			require.True(t, ran)

			for _, snapName := range []string{"", "s0", "s1", "s2"} {
				require.Empty(t, f.mode(t, snapName), "Volume %q after the task", snapName)
				if snapName != "" {
					require.False(t, f.snapshot(snapName).MountInUse(), "Snapshot %s keeps a reference", snapName)
				}
			}
		})
	}
}

// TestIssue806KeepsOthersLayers checks that s0 retains its existing activation, s1 outlives the task while mounted,
// and s2 stays active until the task drops its last reference.
func TestIssue806KeepsOthersLayers(t *testing.T) {
	config := map[string]string{"block.type": BlockVolumeTypeQcow2}
	f := newIssue806Fixture(t, VolumeTypeCustom, ContentTypeBlock, config, true, []issue806LV{{name: ""}, {name: "s0", active: true}, {name: "s1"}, {name: "s2"}})

	// A failure before the explicit unmount must not leave s1's reference to the next test.
	unmounted := false
	err := f.d.ActivateTask(f.vol, func(devPath string, _ *operations.Operation) error {
		require.NoError(t, f.d.MountVolumeSnapshot(f.snapshot("s2"), nil))
		_, err := f.d.UnmountVolumeSnapshot(f.snapshot("s2"), nil)
		require.ErrorIs(t, err, ErrInUse)
		require.Equal(t, "sy", f.mode(t, "s2"), "The other user's unmount deactivated a layer of the task")
		require.True(t, f.snapshot("s0").MountInUse())
		require.NoError(t, f.d.MountVolumeSnapshot(f.snapshot("s1"), nil))
		t.Cleanup(func() {
			if !unmounted {
				_, _ = f.d.UnmountVolumeSnapshot(f.snapshot("s1"), nil)
			}
		})

		return nil
	}, nil)
	require.NoError(t, err)

	require.Equal(t, "sy", f.mode(t, "s0"), "A snapshot active before the task was deactivated")
	require.False(t, f.snapshot("s0").MountInUse())
	require.Equal(t, "sy", f.mode(t, "s1"), "The other user's mounted snapshot was deactivated")
	require.Empty(t, f.mode(t, "s2"))
	require.Empty(t, f.mode(t, ""))

	unmounted = true
	_, err = f.d.UnmountVolumeSnapshot(f.snapshot("s1"), nil)
	require.NoError(t, err)
	require.Empty(t, f.mode(t, "s1"))
}

// TestIssue806MountEndingDuringTask checks that a layer another user mounted before the task and unmounted during it is
// deactivated when the task drops the last reference, as that user's unmount would have done (issue 806).
func TestIssue806MountEndingDuringTask(t *testing.T) {
	config := map[string]string{"block.type": BlockVolumeTypeQcow2}
	f := newIssue806Fixture(t, VolumeTypeCustom, ContentTypeBlock, config, true, []issue806LV{{name: ""}, {name: "s0"}})

	// A failure before the unmount must not leave s0's reference to the next test.
	unmounted := false
	require.NoError(t, f.d.MountVolumeSnapshot(f.snapshot("s0"), nil))
	t.Cleanup(func() {
		if !unmounted {
			_, _ = f.d.UnmountVolumeSnapshot(f.snapshot("s0"), nil)
		}
	})

	err := f.d.ActivateTask(f.vol, func(devPath string, _ *operations.Operation) error {
		unmounted = true
		_, err := f.d.UnmountVolumeSnapshot(f.snapshot("s0"), nil)
		require.ErrorIs(t, err, ErrInUse)
		require.Equal(t, "sy", f.mode(t, "s0"), "The other user's unmount deactivated a layer of the task")

		return nil
	}, nil)
	require.NoError(t, err)

	require.False(t, f.snapshot("s0").MountInUse())
	require.Empty(t, f.mode(t, "s0"), "A layer whose mount ended during the task stayed active")
	require.Empty(t, f.mode(t, ""))
}

// TestIssue806FailureReleasesAll checks that a failure after the volume's activation, a layer that can't be activated or a device
// that can't be resolved, skips the task and leaves nothing active that the task activated (issue 806).
func TestIssue806FailureReleasesAll(t *testing.T) {
	config := map[string]string{"block.type": BlockVolumeTypeQcow2}
	for _, tc := range []struct {
		name   string
		inject func(f *issue806Fixture) error
	}{
		{name: "layer", inject: func(f *issue806Fixture) error {
			return os.WriteFile(filepath.Join(f.state, "fail-change-"+f.lvName("s1")), nil, 0o644)
		}},
		{name: "device", inject: func(f *issue806Fixture) error {
			return os.WriteFile(filepath.Join(f.state, "garble-display-"+f.lvName("")), []byte("1"), 0o644)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newIssue806Fixture(t, VolumeTypeCustom, ContentTypeBlock, config, true, []issue806LV{{name: ""}, {name: "s0"}, {name: "s1"}, {name: "s2"}})
			require.NoError(t, tc.inject(f))

			err := f.d.ActivateTask(f.vol, func(devPath string, _ *operations.Operation) error {
				t.Fatal("The task ran after a failure")
				return nil
			}, nil)
			require.Error(t, err)

			for _, snapName := range []string{"", "s0", "s1", "s2"} {
				require.Empty(t, f.mode(t, snapName), "Volume %q after the failure", snapName)
				if snapName != "" {
					require.False(t, f.snapshot(snapName).MountInUse(), "Snapshot %s keeps a reference", snapName)
				}
			}
		})
	}
}

// TestIssue806NoLayerWork checks that a qcow2 volume without a backing file, a raw block volume and a VM's config filesystem run no
// snapshot listing and no activation beyond the volume's own (issue 806).
func TestIssue806NoLayerWork(t *testing.T) {
	for _, tc := range []struct {
		name        string
		volType     VolumeType
		contentType ContentType
		config      map[string]string
		backing     bool
	}{
		{name: "standalone", volType: VolumeTypeCustom, contentType: ContentTypeBlock, config: map[string]string{"block.type": BlockVolumeTypeQcow2}},
		{name: "raw", volType: VolumeTypeCustom, contentType: ContentTypeBlock, config: map[string]string{"block.type": BlockVolumeTypeRaw}, backing: true},
		{name: "config-fs", volType: VolumeTypeVM, contentType: ContentTypeFS, config: map[string]string{"block.type": BlockVolumeTypeQcow2}, backing: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newIssue806Fixture(t, tc.volType, tc.contentType, tc.config, tc.backing, []issue806LV{{name: ""}, {name: "s0"}})

			err := f.d.ActivateTask(f.vol, func(devPath string, _ *operations.Operation) error {
				require.Empty(t, f.mode(t, "s0"))
				return nil
			}, nil)
			require.NoError(t, err)

			commands := []string{}
			for _, line := range f.trace(t) {
				require.NotContains(t, line, f.lvName("s0"), "Snapshot work: %q", line)
				commands = append(commands, strings.Fields(line)[0])
			}

			require.Equal(t, []string{"lvdisplay", "lvchange", "lvdisplay", "lvdisplay", "lvchange"}, commands)
		})
	}
}

// TestIssue806Errors checks the errors: an already active volume is refused without any layer work, a task's error is returned
// unchanged, a failing deactivation of the volume wins over it, and a failing release of a layer is reported with it while the
// other layers are still released (issue 806).
func TestIssue806Errors(t *testing.T) {
	config := map[string]string{"block.type": BlockVolumeTypeQcow2}
	taskErr := errors.New("Task failed")
	for _, tc := range []struct {
		name   string
		active bool
		garble string
		check  func(t *testing.T, f *issue806Fixture, err error)
	}{
		{name: "active", active: true, check: func(t *testing.T, f *issue806Fixture, err error) {
			require.EqualError(t, err, "Volume is already active, can't run exclusive activation task")
			require.Equal(t, []string{"lvdisplay -qq -c vg/" + f.lvName("")}, f.trace(t))
			require.Equal(t, "sy", f.mode(t, ""))
		}},
		{name: "task", check: func(t *testing.T, f *issue806Fixture, err error) {
			require.Same(t, taskErr, err)
			require.Empty(t, f.mode(t, ""))
		}},
		{name: "head-cleanup", garble: "", check: func(t *testing.T, f *issue806Fixture, err error) {
			require.EqualError(t, err, "Bad lvdisplay output")
			require.Equal(t, "sy", f.mode(t, ""))
		}},
		{name: "layer-cleanup", garble: "s1", check: func(t *testing.T, f *issue806Fixture, err error) {
			require.ErrorIs(t, err, taskErr)
			require.ErrorContains(t, err, "Bad lvdisplay output")
			require.Equal(t, "sy", f.mode(t, "s1"))
			require.Empty(t, f.mode(t, "s0"))
			require.Empty(t, f.mode(t, "s2"))
			require.Empty(t, f.mode(t, ""))
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newIssue806Fixture(t, VolumeTypeCustom, ContentTypeBlock, config, true, []issue806LV{{name: "", active: tc.active}, {name: "s0"}, {name: "s1"}, {name: "s2"}})

			err := f.d.ActivateTask(f.vol, func(devPath string, _ *operations.Operation) error {
				if tc.name == "head-cleanup" || tc.name == "layer-cleanup" {
					// The next lookup of that volume, during the release, gets output it can't parse.
					require.NoError(t, os.WriteFile(filepath.Join(f.state, "garble-display-"+f.lvName(tc.garble)), []byte("1"), 0o644))
				}

				return taskErr
			}, nil)
			tc.check(t, f, err)

			for _, snapName := range []string{"s0", "s1", "s2"} {
				require.False(t, f.snapshot(snapName).MountInUse(), "Snapshot %s keeps a reference", snapName)
			}
		})
	}
}
