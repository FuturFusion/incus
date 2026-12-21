//go:build linux && cgo && !agent

package storage

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/state"
	"github.com/lxc/incus/v7/internal/server/storage/drivers"
	"github.com/lxc/incus/v7/shared/api"
)

// issue693QemuImg reads a chain from the backing files the images name and fails for one whose volume is gone, and commits a stopped image.
const issue693QemuImg = `#!/bin/sh
case "$1 $*" in
	"info "*" --backing-chain "*)
		for path in "$@"; do :; done
		chain=
		while :; do
			layer=
			IFS= read -r layer < "$INCUS_153_DIR/lv-${path##*/}"
			[ -n "$layer" ] || { echo "Could not open '$path'" >&2; exit 1; }
			backing=
			[ ! -e "$INCUS_153_DIR/backing-$layer" ] || IFS= read -r backing < "$INCUS_153_DIR/backing-$layer"
			[ -n "$backing" ] || break
			chain="$chain{\"backing-filename\": \"$backing\"}, "
			path="$backing"
		done

		printf '[%s{}]\n' "$chain"
		;;
	"commit "*)
		for path in "$@"; do :; done
		cd "$INCUS_153_DIR" || exit 1
		IFS= read -r layer < "lv-${path##*/}"
		IFS= read -r backing < "backing-$layer"
		IFS= read -r base < "lv-${backing##*/}"
		printf '%s+%s\n' "$base" "$layer" > "lv-${backing##*/}"
		[ ! -e "backing-$base" ] || { IFS= read -r below < "backing-$base"; printf '%s\n' "$below" > "backing-$base+$layer"; }
		;;
	*) exec "${0%/*}/qemu-img-585" "$@" ;;
esac
`

// issue693Driver also fails to unmount a layer without its logical volume, or a given one, and can lack a snapshot in its listing.
type issue693Driver struct {
	*issue673Driver
	unlisted    string
	failUnmount string
}

// UnmountVolumeSnapshot drops the reference first, as the LVM driver does.
func (d *issue693Driver) UnmountVolumeSnapshot(snapVol drivers.Volume, op *operations.Operation) (bool, error) {
	ourUnmount, err := d.issue673Driver.UnmountVolumeSnapshot(snapVol, op)
	if d.missing(snapVol) || (snapVol.Name() == d.failUnmount && snapVol.ContentType() == drivers.ContentTypeBlock) {
		return false, errors.New("Failed to find logical volume to unmount")
	}

	return ourUnmount, err
}

// VolumeSnapshots leaves the unlisted snapshot out.
func (d *issue693Driver) VolumeSnapshots(vol drivers.Volume, op *operations.Operation) ([]string, error) {
	names, err := d.issue673Driver.VolumeSnapshots(vol, op)
	listed := []string{}
	for _, name := range names {
		if name != d.unlisted {
			listed = append(listed, name)
		}
	}

	return listed, err
}

// issue693Fixture is the running VM of #673 with its layers on the root disk or on an attached custom volume.
type issue693Fixture struct {
	*issue673Fixture
	driver *issue693Driver
	device string // The device QEMU is asked about.
}

// issue693Disks runs a test for a root disk and for a custom volume.
func issue693Disks(t *testing.T, test func(t *testing.T, f *issue693Fixture)) {
	for _, vm := range []bool{true, false} {
		name := map[bool]string{true: "root", false: "custom"}[vm]
		t.Run(name, func(t *testing.T) {
			f := &issue693Fixture{issue673Fixture: issue673NewFixtureOn(t, vm), device: "root"}
			if !vm {
				f.device = "data"
			}

			f.driver = &issue693Driver{issue673Driver: f.b.driver.(*issue673Driver)}
			f.b.driver = f.driver
			instance.Load = func(s *state.State, args db.InstanceArgs, p api.Project) (instance.Instance, error) {
				return f.vm, nil
			}

			bin := os.Getenv("PATH")
			err := os.Rename(filepath.Join(bin, "qemu-img"), filepath.Join(bin, "qemu-img-585"))
			require.NoError(t, err)
			err = os.WriteFile(filepath.Join(bin, "qemu-img"), []byte(issue693QemuImg), 0o700)
			require.NoError(t, err)

			test(t, f)
		})
	}
}

// register restarts the daemon, which counts the mounts of the running VM again.
func (f *issue693Fixture) register() error {
	f.resetReferences()
	if f.issue597Fixture.vm {
		return f.b.RegisterInstanceMount(f.vm)
	}

	return f.b.RegisterCustomVolumeMount(api.ProjectDefaultName, "vol", f.vm, f.device)
}

// mount mounts the disk of the stopped VM.
func (f *issue693Fixture) mount() error {
	var err error
	if f.issue597Fixture.vm {
		_, err = f.b.MountInstance(f.vm, nil)
	} else {
		_, err = f.b.MountCustomVolume(api.ProjectDefaultName, "vol", nil)
	}

	return err
}

// interrupt leaves the volumes as an interrupted deletion of snapName does, whose layer above is above ("" for the disk): switched or not, and with the merged volume renamed or not.
func (f *issue693Fixture) interrupt(t *testing.T, snapName string, above string, switched bool, renamed bool) {
	t.Helper()

	if switched {
		f.merge(t, snapName, above)
	}

	// Until the switch QEMU holds the volume that was moved aside.
	f.moveAside(t, above)
	if switched {
		_, tmp := f.lv(t, above)
		f.close(t, tmp)
	}

	if renamed {
		name, _ := f.lv(t, snapName)
		aboveName, _ := f.lv(t, above)
		f.writeMarker(t, aboveName, f.marker(t, name))
		f.removeLV(t, name)
	}
}

// requireLayers checks which layer each volume holds, by snapshot name, "" for the disk and "tmp <name>" for a temporary name.
func (f *issue693Fixture) requireLayers(t *testing.T, want map[string]string) {
	t.Helper()

	got := map[string]string{}
	for snapName := range want {
		name, tmp := f.lv(t, strings.TrimPrefix(strings.TrimPrefix(snapName, "tmp"), " "))
		if strings.HasPrefix(snapName, "tmp") {
			name = tmp
		}

		got[snapName] = f.marker(t, name)
	}

	require.Equal(t, want, got)
}

// requireRefs checks the references of the disk and of each snapshot layer, and that nothing was taken from QEMU.
func (f *issue693Fixture) requireRefs(t *testing.T, disk int, refs map[string]int) {
	t.Helper()

	require.Empty(t, f.refused, "Volumes to be deactivated while QEMU has them open")
	require.Equal(t, disk, f.references(f.vol), "References of the disk")
	for snapName, want := range refs {
		require.Equal(t, want, f.references(f.snapshot(snapName)), "References of %q", snapName)
	}
}

// TestIssue693StoppedMountMergedRecord checks that a stopped VM starts and stops while the record of a merged snapshot is left, with its deletion still to be repeated.
func TestIssue693StoppedMountMergedRecord(t *testing.T) {
	issue693Disks(t, func(t *testing.T, f *issue693Fixture) {
		f.interrupt(t, "snap0", "snap1", true, true)
		require.NoError(t, f.stop(), "Stop")
		f.requireRefs(t, 0, map[string]int{"snap0": 0, "snap1": 0})

		require.NoError(t, f.mount(), "Start")
		f.requireRefs(t, 1, map[string]int{"snap0": 0, "snap1": 1})
		f.requireLayers(t, map[string]string{"snap0": "", "snap1": "snap0+snap1", "": "head"})

		require.NoError(t, f.stop(), "Second stop")
		f.requireRefs(t, 0, map[string]int{"snap0": 0, "snap1": 0})
		require.Equal(t, []string{"snap0", "snap1"}, f.records(t))
	})
}

// TestIssue693StoppedMountNeededLayer checks that a stopped mount stays refused, and is undone, when the disk needs the missing layer.
func TestIssue693StoppedMountNeededLayer(t *testing.T) {
	issue693Disks(t, func(t *testing.T, f *issue693Fixture) {
		require.NoError(t, f.stop())
		snap0, _ := f.lv(t, "snap0")
		f.removeLV(t, snap0)

		err := f.mount()
		require.ErrorContains(t, err, "qemu-img info")
		f.requireRefs(t, 0, map[string]int{"snap0": 0, "snap1": 0})
	})
}

// TestIssue693UnmountFailure checks that the unmount of a layer that exists, or that can't be looked up, still reports its failure.
func TestIssue693UnmountFailure(t *testing.T) {
	t.Run("exists", func(t *testing.T) {
		issue693Disks(t, func(t *testing.T, f *issue693Fixture) {
			f.driver.failUnmount = f.snapshot("snap0").Name()
			require.ErrorContains(t, f.stop(), "Failed to find logical volume to unmount")
			f.requireRefs(t, 0, map[string]int{"snap0": 0, "snap1": 0})
		})
	})

	t.Run("unknown", func(t *testing.T) {
		issue693Disks(t, func(t *testing.T, f *issue693Fixture) {
			f.interrupt(t, "snap0", "snap1", true, true)
			f.driver.probeErr = errors.New("Failed checking the volume")
			require.ErrorContains(t, f.stop(), "Failed to find logical volume to unmount")
			f.requireRefs(t, 0, map[string]int{"snap0": 0, "snap1": 0})
		})
	})
}

// TestIssue693Register checks that a restarted daemon keeps the mounts of a running VM whose snapshot deletion was interrupted, repairs the names, and that the repeated deletion ends it.
func TestIssue693Register(t *testing.T) {
	tests := []struct {
		name     string
		snapName string
		above    string
		switched bool
		renamed  bool
		asked    string
		layers   map[string]string
		refs     map[string]int
	}{
		{name: "older-unswitched", snapName: "snap0", above: "snap1", asked: "0/2", layers: map[string]string{"snap0": "snap0", "snap1": "snap1", "": "head", "tmp snap1": ""}, refs: map[string]int{"snap0": 1, "snap1": 1}},
		{name: "older-switched", snapName: "snap0", above: "snap1", switched: true, asked: "0/2", layers: map[string]string{"snap0": "", "snap1": "snap0+snap1", "": "head", "tmp snap1": ""}, refs: map[string]int{"snap0": 1, "snap1": 1}},
		{name: "older-renamed", snapName: "snap0", above: "snap1", switched: true, renamed: true, layers: map[string]string{"snap0": "", "snap1": "snap0+snap1", "": "head", "tmp snap1": "snap1"}, refs: map[string]int{"snap0": 0, "snap1": 1}},
		{name: "newest-unswitched", snapName: "snap1", asked: "1/2", layers: map[string]string{"snap0": "snap0", "snap1": "snap1", "": "head", "tmp": ""}, refs: map[string]int{"snap0": 1, "snap1": 1}},
		{name: "newest-switched", snapName: "snap1", switched: true, asked: "1/2", layers: map[string]string{"snap0": "snap0", "snap1": "", "": "snap1+head", "tmp": ""}, refs: map[string]int{"snap0": 1, "snap1": 0}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			issue693Disks(t, func(t *testing.T, f *issue693Fixture) {
				if tt.snapName == "snap1" && tt.switched {
					f.backing(t, "snap1+head", "snap0")
				}

				f.interrupt(t, tt.snapName, tt.above, tt.switched, tt.renamed)
				f.vm.switched = tt.switched

				require.NoError(t, f.register())
				if tt.asked == "" {
					require.Empty(t, f.vm.asked)
				} else {
					require.Equal(t, []string{f.device + " " + tt.asked}, f.vm.asked)
				}

				f.requireLayers(t, tt.layers)
				f.requireRefs(t, 1, tt.refs)

				if f.issue597Fixture.vm {
					f.mountedConfig(t, tt.snapName)
				}

				require.NoError(t, f.remove(tt.snapName))
				require.NotContains(t, f.records(t), tt.snapName)
				_, tmp := f.lv(t, tt.above)
				require.Empty(t, f.marker(t, tmp), "The replaced volume was left behind")
				f.requireRefs(t, 1, map[string]int{tt.snapName: 0})
			})
		})
	}
}

// TestIssue693RegisterUndecidedDisk checks that the layers of a running VM are counted although its disk stays under a temporary name.
func TestIssue693RegisterUndecidedDisk(t *testing.T) {
	issue693Disks(t, func(t *testing.T, f *issue693Fixture) {
		f.interrupt(t, "snap1", "", false, false)
		f.vm.err = errors.New("Unexpected chain")
		require.ErrorIs(t, f.register(), f.vm.err)
		f.requireRefs(t, 0, map[string]int{"snap0": 1, "snap1": 1})
		f.requireLayers(t, map[string]string{"snap0": "snap0", "snap1": "snap1", "": "", "tmp": "head"})
	})
}

// TestIssue693StoppedDiskOutOfOrder checks that the refusal for a stopped disk names the volume it was merged into, not the newest record's.
func TestIssue693StoppedDiskOutOfOrder(t *testing.T) {
	issue693Disks(t, func(t *testing.T, f *issue693Fixture) {
		require.NoError(t, f.stop())

		// The layers are snap1, snap0, disk.
		f.backing(t, "snap0", "snap1")
		require.NoError(t, os.WriteFile(filepath.Join(f.d.dir, "backing-snap1"), nil, 0o600))
		f.backing(t, "head", "snap0")
		f.interrupt(t, "snap0", "", false, false)

		snap0, _ := f.lv(t, "snap0")
		snap1, _ := f.lv(t, "snap1")
		_, tmp := f.lv(t, "")
		err := f.mount()
		require.ErrorContains(t, err, `Kept LVM logical volumes "vg/`+tmp+`" and "vg/`+snap0+`"`)
		require.NotContains(t, err.Error(), snap1)
		f.requireRefs(t, 0, map[string]int{"snap0": 0, "snap1": 0})
	})
}

// TestIssue693DeleteNeededLayer checks that the record of a layer the disk still needs never goes while its volume has a temporary name: the layer is put back and then deleted as any other, or the deletion fails.
func TestIssue693DeleteNeededLayer(t *testing.T) {
	t.Run("running", func(t *testing.T) {
		issue693Disks(t, func(t *testing.T, f *issue693Fixture) {
			f.interrupt(t, "snap0", "snap1", false, false)
			require.NoError(t, f.remove("snap1"))
			require.Equal(t, []string{f.device + " 0/2"}, f.vm.asked)
			require.Equal(t, []string{"snap0"}, f.records(t))
			f.requireLayers(t, map[string]string{"snap0": "snap0", "snap1": "", "": "snap1+head", "tmp snap1": "", "tmp": ""})
		})
	})

	t.Run("undecided", func(t *testing.T) {
		issue693Disks(t, func(t *testing.T, f *issue693Fixture) {
			f.interrupt(t, "snap0", "snap1", false, false)
			f.vm.err = errors.New("Unexpected chain")
			for _, snapName := range []string{"snap1", "snap0"} {
				err := f.remove(snapName)
				require.ErrorIs(t, err, f.vm.err)
				require.ErrorContains(t, err, "Kept LVM logical volumes")
			}

			require.Equal(t, []string{"snap0", "snap1"}, f.records(t))
			f.requireLayers(t, map[string]string{"snap0": "snap0", "snap1": "", "": "head", "tmp snap1": "snap1"})
		})
	})

	t.Run("stopped", func(t *testing.T) {
		issue693Disks(t, func(t *testing.T, f *issue693Fixture) {
			require.NoError(t, f.stop())
			f.interrupt(t, "snap0", "snap1", false, false)
			require.NoError(t, f.remove("snap1"))
			require.Empty(t, f.vm.asked, "QEMU was asked about a stopped VM")
			require.Equal(t, []string{"snap0"}, f.records(t))
			f.requireLayers(t, map[string]string{"snap0": "snap0", "snap1": "", "": "snap1+head", "tmp snap1": "", "tmp": ""})
			f.requireRefs(t, 0, map[string]int{"snap0": 0, "snap1": 0})
		})
	})

	t.Run("stopped-disk", func(t *testing.T) {
		issue693Disks(t, func(t *testing.T, f *issue693Fixture) {
			require.NoError(t, f.stop())
			f.interrupt(t, "snap1", "", false, false)
			for _, snapName := range []string{"snap0", "snap1"} {
				require.ErrorContains(t, f.remove(snapName), "rename one of them to the disk by hand")
			}

			require.Equal(t, []string{"snap0", "snap1"}, f.records(t))
			f.requireLayers(t, map[string]string{"snap0": "snap0", "snap1": "snap1", "": "", "tmp": "head"})
		})
	})
}

// TestIssue693DeleteOutOfOrder checks that a layer another one than its neighbour in the records names isn't taken for unused.
func TestIssue693DeleteOutOfOrder(t *testing.T) {
	issue693Disks(t, func(t *testing.T, f *issue693Fixture) {
		require.NoError(t, f.create("snap2"))
		require.NoError(t, f.stop())

		// The records are snap0, snap1, snap2, the layers snap1, snap0, snap2.
		f.backing(t, "snap0", "snap1")
		err := os.WriteFile(filepath.Join(f.d.dir, "backing-snap1"), nil, 0o600)
		require.NoError(t, err)
		f.backing(t, f.marker(t, f.lvName(t, "snap2")), "snap0")
		f.moveAside(t, "snap1")

		exists, err := f.b.prepareSnapshotDeletion(snapshotDisk{vol: f.vol, projectName: api.ProjectDefaultName, user: func() (instance.Instance, string, error) { return nil, "", nil }}, f.snapshot("snap1"), nil)
		require.NoError(t, err)
		require.True(t, exists)
		f.requireLayers(t, map[string]string{"snap0": "snap0", "snap1": "snap1", "tmp snap1": ""})
	})
}

// TestIssue693DeleteLostLayer checks that a layer lost for good, without a volume under any name, doesn't keep its record.
func TestIssue693DeleteLostLayer(t *testing.T) {
	issue693Disks(t, func(t *testing.T, f *issue693Fixture) {
		require.NoError(t, f.stop())
		snap1, _ := f.lv(t, "snap1")
		f.removeLV(t, snap1)
		require.NoError(t, f.remove("snap1"))
		require.Equal(t, []string{"snap0"}, f.records(t))
	})
}

// TestIssue693DeleteUnlisted checks that a listing without a snapshot's volume doesn't make its deletion leave the volume.
func TestIssue693DeleteUnlisted(t *testing.T) {
	issue693Disks(t, func(t *testing.T, f *issue693Fixture) {
		f.driver.unlisted = "snap1"
		require.NoError(t, f.remove("snap1"))
		require.Equal(t, []string{"snap0"}, f.records(t))
		f.requireLayers(t, map[string]string{"snap0": "snap0", "snap1": "", "": "snap1+head", "tmp": ""})
	})
}

// TestIssue693DeleteOther checks the deletions of other snapshots after an interrupted one: the merged volume gets its name first, the message tells which deletion to repeat, and that one ends it.
func TestIssue693DeleteOther(t *testing.T) {
	issue693Disks(t, func(t *testing.T, f *issue693Fixture) {
		require.NoError(t, f.create("snap2"))
		f.backing(t, f.marker(t, f.lvName(t, "")), "snap2")
		f.interrupt(t, "snap0", "snap1", true, false)
		f.vm.switched = true

		for _, snapName := range []string{"snap2", "snap1"} {
			err := f.remove(snapName)
			require.ErrorContains(t, err, `while the deletion of earlier snapshot "`)
			require.ErrorContains(t, err, `/snap0" is unfinished, retry its deletion first`)
		}

		require.Equal(t, []string{"snap0", "snap1", "snap2"}, f.records(t))
		f.requireLayers(t, map[string]string{"snap0": "", "snap1": "snap0+snap1", "tmp snap1": ""})

		// LVM refuses to rename an active volume that isn't locked exclusively.
		snap0, _ := f.lv(t, "snap0")
		snap1, _ := f.lv(t, "snap1")
		trace, err := os.ReadFile(filepath.Join(f.d.dir, "trace"))
		require.NoError(t, err)
		require.Contains(t, string(trace), "lvchange --activate ey -y --ignoreactivationskip vg/"+snap0+"\nlvrename vg/"+snap0+" vg/"+snap1+"\n")

		if f.issue597Fixture.vm {
			f.mountedConfig(t, "snap0")
		}

		require.NoError(t, f.remove("snap0"))
		require.NoError(t, f.remove("snap1"))
		require.Equal(t, []string{"snap2"}, f.records(t))
	})
}

// TestIssue693DeleteFinishesMerge checks that repeating the interrupted deletion gives the merged volume its name and then ends the record it left.
func TestIssue693DeleteFinishesMerge(t *testing.T) {
	issue693Disks(t, func(t *testing.T, f *issue693Fixture) {
		f.interrupt(t, "snap0", "snap1", true, false)
		f.vm.switched = true
		if f.issue597Fixture.vm {
			f.mountedConfig(t, "snap0")
		}

		require.NoError(t, f.remove("snap0"))
		require.Equal(t, []string{"snap1"}, f.records(t))
		f.requireLayers(t, map[string]string{"snap0": "", "snap1": "snap0+snap1", "": "head", "tmp snap1": ""})
	})
}

// TestIssue693DeleteStoppedOther checks that the record of a merged snapshot doesn't keep the other snapshots of a stopped VM from their deletion, and that the replaced volume goes before its name does.
func TestIssue693DeleteStoppedOther(t *testing.T) {
	issue693Disks(t, func(t *testing.T, f *issue693Fixture) {
		f.interrupt(t, "snap0", "snap1", true, true)
		require.NoError(t, f.stop())

		require.NoError(t, f.remove("snap1"))
		require.Equal(t, []string{"snap0"}, f.records(t))
		f.requireLayers(t, map[string]string{"snap0": "", "snap1": "", "": "snap0+snap1+head", "tmp snap1": "", "tmp": ""})

		require.NoError(t, f.remove("snap0"))
		require.Empty(t, f.records(t))
		require.Equal(t, "snap0+snap1+head", f.marker(t, f.lvName(t, "")))
	})
}

// TestIssue693CleanupReplaced checks what ends an interrupted deletion: an active merged layer's lock is shared again, and the replaced volume goes unless something holds it.
func TestIssue693CleanupReplaced(t *testing.T) {
	devices, err := os.ReadDir("/sys/dev/block")
	if err != nil || len(devices) == 0 {
		t.Skip("No block device to stand for an active volume")
	}

	lvdisplay := `#!/bin/sh
for last in "$@"; do :; done
number=-1:-1
[ ! -e "$INCUS_153_DIR/active" ] || number=` + devices[0].Name() + `
printf '%s:vg:3:1:-1:0:0:-1:0:0:-1:%s\n' "$last" "$number"
`

	for _, tt := range []struct {
		name   string
		active bool
		held   bool
	}{
		{name: "inactive"},
		{name: "active", active: true},
		{name: "held", active: true, held: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			issue693Disks(t, func(t *testing.T, f *issue693Fixture) {
				f.interrupt(t, "snap0", "snap1", true, true)
				snap1, tmp := f.lv(t, "snap1")
				if tt.held || !tt.active {
					require.NoError(t, os.Remove(filepath.Join(f.d.dir, "closed-"+tmp)))
				}

				if !tt.active {
					require.NoError(t, os.WriteFile(filepath.Join(f.d.dir, "inactive-"+tmp), nil, 0o600))
				}

				require.NoError(t, f.register())
				err := os.WriteFile(filepath.Join(os.Getenv("PATH"), "lvdisplay"), []byte(lvdisplay), 0o700)
				require.NoError(t, err)
				if tt.active {
					err = os.WriteFile(filepath.Join(f.d.dir, "active"), nil, 0o600)
					require.NoError(t, err)
				}

				err = os.WriteFile(filepath.Join(f.d.dir, "trace"), nil, 0o600)
				require.NoError(t, err)

				require.NoError(t, f.remove("snap0"))
				require.Equal(t, []string{"snap1"}, f.records(t))
				require.Equal(t, map[bool]string{false: "", true: "snap1"}[tt.held], f.marker(t, tmp))

				trace, err := os.ReadFile(filepath.Join(f.d.dir, "trace"))
				require.NoError(t, err)
				require.Equal(t, tt.active, strings.Contains(string(trace), "lvchange --activate sy --ignoreactivationskip vg/"+snap1+"\n"), "Locks: %s", trace)
			})
		})
	}
}

// TestIssue693CleanupKeepsOnlyCopy checks that a volume left aside isn't removed while nothing has taken its name.
func TestIssue693CleanupKeepsOnlyCopy(t *testing.T) {
	issue693Disks(t, func(t *testing.T, f *issue693Fixture) {
		require.NoError(t, f.stop())
		f.interrupt(t, "snap1", "", false, false)
		_, tmp := f.lv(t, "")
		f.close(t, tmp)
		f.driver.Qcow2CleanupReplaced(f.vol)
		f.requireLayers(t, map[string]string{"": "", "tmp": "head"})
	})
}

// TestIssue693Healthy checks that a healthy disk is neither looked up nor repaired: no look at its mounts, one at a deletion.
func TestIssue693Healthy(t *testing.T) {
	issue693Disks(t, func(t *testing.T, f *issue693Fixture) {
		require.NoError(t, f.register())
		require.NoError(t, f.stop())
		require.NoError(t, f.mount())
		require.NoError(t, f.stop())
		require.Zero(t, f.driver.probes, "Lookups by the mounts and unmounts of a healthy disk")

		require.NoError(t, f.remove("snap1"))
		require.Equal(t, 1, f.driver.probes, "Lookups by the deletion of a healthy snapshot")
		require.Empty(t, f.vm.asked)
	})
}
