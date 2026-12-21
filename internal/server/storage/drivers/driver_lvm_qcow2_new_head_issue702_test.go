package drivers

import (
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/shared/logger"
)

// issue702Commands keeps each logical volume as a file with its content. It records every change together with what the disk's name stood for before it, and fails the change equal to ISSUE702_FAIL.
// The new head resolves to another existing block device than all other volumes, whose image belongs to the volume that was looked up last.
const issue702Commands = `#!/bin/sh
cd "$ISSUE702_DIR" || exit 1
name=
mode=
backing=
last=
for arg in "$@"; do
	case "$last" in
		--name) name="$arg" ;;
		--activate) mode="$arg" ;;
		-b) backing="${arg##*/}" ;;
	esac

	last="$arg"
done

lv="${last##*/}"
change() {
	disk="nothing"
	[ ! -e lv/custom_vol.block ] || IFS= read -r disk < lv/custom_vol.block
	echo "$disk" >> disks
	echo "$1" >> changes
	if [ "$1" = "$ISSUE702_FAIL" ]; then
		echo "Injected failure, already exists" >&2
		exit 5
	fi
}

missing() {
	echo "Failed to find logical volume \"$1\"" >&2
	exit 5
}

case "${0##*/}" in
	vgs)
		echo "  4194304"
		;;
	lvdisplay)
		echo "$lv" > device
		number="$ISSUE702_DEVICE"
		[ "$lv" != "custom+vol.block" ] || number="$ISSUE702_NEW_DEVICE"
		if [ -e "lv/$lv" ]; then
			echo "  $last:vg:$number"
		else
			echo "  $last:vg:-1:-1"
		fi
		;;
	lvs)
		[ -e "lv/$lv" ] || missing "$last"
		echo "  $lv"
		;;
	lvchange)
		[ -e "lv/$lv" ] || missing "$last"
		if [ "$mode" = "ey" ] && [ "$lv" = "custom_vol-snap0.block" ] && [ ! -e locked ]; then
			: > locked
			change "lock $lv"
		fi

		[ -n "$mode" ] || change "skip activation of $lv"
		;;
	lvcreate)
		change "create $name"
		echo "no image" > "lv/$name"
		;;
	lvrename)
		change "rename ${1#*/} to ${2#*/}"
		[ -e "lv/${1#*/}" ] || missing "$1"
		[ ! -e "lv/${2#*/}" ] || exit 5
		/bin/mv "lv/${1#*/}" "lv/${2#*/}"
		;;
	lvremove)
		change "remove $lv"
		/bin/rm "lv/$lv"
		;;
	qemu-img)
		IFS= read -r lv < device
		case "$1" in
			measure)
				echo '{"required": 327680, "fully-allocated": 70254592}'
				;;
			info)
				IFS= read -r content < "lv/$lv"
				format=qcow2
				[ "$content" != "no image" ] || format=raw
				echo "{\"format\": \"$format\", \"virtual-size\": 50331648}"
				;;
			create)
				case "$*" in
					"create -f qcow2 -o lazy_refcounts=on -u -b $ISSUE702_BACKING -F qcow2 $ISSUE702_NEW_PATH "*) ;;
					*) exit 1 ;;
				esac

				change "image in $lv on $backing of $last"
				echo "head on $backing" > "lv/$lv"
				;;
			*) exit 1 ;;
		esac
		;;
	*) exit 1 ;;
esac
`

// issue702Fixture is a clustered volume group with the disk custom_vol.block.
type issue702Fixture struct {
	dir string
	d   *lvm
	vol Volume
}

// issue702Setup installs the fake commands with the given volumes and their contents.
func issue702Setup(t *testing.T, volumes map[string]string) *issue702Fixture {
	t.Helper()

	devices, err := os.ReadDir("/sys/dev/block")
	require.NoError(t, err)
	if len(devices) < 2 {
		t.Skip("No two block devices to resolve the logical volumes to")
	}

	newDevice, err := os.Readlink(filepath.Join("/sys/dev/block", devices[1].Name()))
	require.NoError(t, err)

	f := &issue702Fixture{dir: t.TempDir()}
	require.NoError(t, os.Mkdir(filepath.Join(f.dir, "lv"), 0o700))
	for name, content := range volumes {
		require.NoError(t, os.WriteFile(filepath.Join(f.dir, "lv", name), []byte(content+"\n"), 0o600))
	}

	bin := t.TempDir()
	for _, command := range []string{"vgs", "lvdisplay", "lvs", "lvchange", "lvcreate", "lvrename", "lvremove", "qemu-img"} {
		require.NoError(t, os.WriteFile(filepath.Join(bin, command), []byte(issue702Commands), 0o700))
	}

	t.Setenv("PATH", bin)
	t.Setenv("ISSUE702_DIR", f.dir)
	t.Setenv("ISSUE702_BACKING", "/dev/vg/custom_vol-snap0.block")
	t.Setenv("ISSUE702_DEVICE", devices[0].Name())
	t.Setenv("ISSUE702_NEW_DEVICE", devices[1].Name())
	t.Setenv("ISSUE702_NEW_PATH", filepath.Join("/dev", filepath.Base(newDevice)))
	t.Setenv("ISSUE702_FAIL", "")

	f.d = newTestLVM(true, nil, logger.Log)
	f.vol = NewVolume(f.d, "pool", VolumeTypeCustom, ContentTypeBlock, "vol", map[string]string{"block.type": BlockVolumeTypeQcow2, "size": "64MiB"}, nil)

	return f
}

// volumes returns the content of each logical volume.
func (f *issue702Fixture) volumes(t *testing.T) map[string]string {
	t.Helper()

	entries, err := os.ReadDir(filepath.Join(f.dir, "lv"))
	require.NoError(t, err)

	volumes := map[string]string{}
	for _, entry := range entries {
		content, err := os.ReadFile(filepath.Join(f.dir, "lv", entry.Name()))
		require.NoError(t, err)
		volumes[entry.Name()] = strings.TrimSpace(string(content))
	}

	return volumes
}

// lines returns a record of the fake commands.
func (f *issue702Fixture) lines(t *testing.T, name string) []string {
	t.Helper()

	content, err := os.ReadFile(filepath.Join(f.dir, name))
	if os.IsNotExist(err) {
		return nil
	}

	require.NoError(t, err)

	return strings.Split(strings.TrimSpace(string(content)), "\n")
}

// TestIssue702NewHead checks that a disk's name never belongs to a volume without a complete image during a snapshot creation, and that a failed creation leaves nothing behind.
func TestIssue702NewHead(t *testing.T) {
	const (
		create     = "create custom+vol.block"
		skip       = "skip activation of custom+vol.block"
		image      = "image in custom+vol.block on custom_vol-snap0.block of 50331648b"
		toSnapshot = "rename custom_vol.block to custom_vol-snap0.block"
		lock       = "lock custom_vol-snap0.block"
		toDisk     = "rename custom+vol.block to custom_vol.block"
		remove     = "remove custom+vol.block"
		back       = "rename custom_vol-snap0.block to custom_vol.block"
	)

	untouched := map[string]string{"custom_vol.block": "data"}
	created := map[string]string{"custom_vol.block": "head on custom_vol-snap0.block", "custom_vol-snap0.block": "data"}
	steps := []string{create, skip, image, toSnapshot, lock, toDisk}

	tests := []struct {
		name        string
		volumes     map[string]string
		fail        string
		wantErr     string
		wantChanges []string
		wantVolumes map[string]string
	}{
		{name: "created", volumes: untouched, wantChanges: steps, wantVolumes: created},
		{name: "no_volume", volumes: untouched, fail: create, wantErr: "Injected failure", wantChanges: steps[:1], wantVolumes: untouched},
		{name: "no_image", volumes: untouched, fail: image, wantErr: "Injected failure", wantChanges: append(slices.Clone(steps[:3]), remove), wantVolumes: untouched},
		{name: "first_rename_fails", volumes: untouched, fail: toSnapshot, wantErr: "Injected failure", wantChanges: append(slices.Clone(steps[:4]), remove), wantVolumes: untouched},
		{name: "snapshot_lock_fails", volumes: untouched, fail: lock, wantErr: "Injected failure", wantChanges: append(slices.Clone(steps[:5]), back, remove), wantVolumes: untouched},
		{name: "second_rename_fails", volumes: untouched, fail: toDisk, wantErr: "Injected failure", wantChanges: append(slices.Clone(steps), back, remove), wantVolumes: untouched},
		{name: "leftover", volumes: map[string]string{"custom_vol.block": "data", "custom+vol.block": "no image"}, wantChanges: append([]string{remove}, steps...), wantVolumes: created},
		{name: "disk_without_image", volumes: map[string]string{"custom_vol.block": "no image", "custom_vol-snap9.block": "data"}, wantErr: `Volume "vol" holds no qcow2 image`, wantVolumes: map[string]string{"custom_vol.block": "no image", "custom_vol-snap9.block": "data"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := issue702Setup(t, tt.volumes)
			t.Setenv("ISSUE702_FAIL", tt.fail)

			snapVol, err := f.vol.NewSnapshot("snap0")
			require.NoError(t, err)

			err = f.d.CreateVolumeSnapshot(snapVol, nil)
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
			} else {
				require.NoError(t, err)
			}

			require.Equal(t, tt.wantChanges, f.lines(t, "changes"))
			require.Equal(t, tt.wantVolumes, f.volumes(t))
			require.NotContains(t, f.lines(t, "disks"), "no image")
		})
	}
}

// TestIssue702RenamesWaitForMount checks that a mount and the two renames exclude each other, so that a mount never takes a creation in progress for an interrupted one.
func TestIssue702RenamesWaitForMount(t *testing.T) {
	f := issue702Setup(t, map[string]string{"custom_vol.block": "data"})
	snapVol, err := f.vol.NewSnapshot("snap0")
	require.NoError(t, err)

	unlock, err := f.vol.MountLock()
	require.NoError(t, err)

	done := make(chan error, 1)
	go func() { done <- f.d.CreateVolumeSnapshot(snapVol, nil) }()

	defer func() {
		unlock()
		err := <-done
		if !t.Failed() {
			require.NoError(t, err)
			require.Len(t, f.lines(t, "changes"), 6)
		}
	}()

	require.Eventually(t, func() bool { return len(f.lines(t, "changes")) == 3 }, 10*time.Second, 10*time.Millisecond)
	time.Sleep(200 * time.Millisecond)
	require.Equal(t, "data", f.volumes(t)["custom_vol.block"])
	require.Len(t, f.lines(t, "changes"), 3)
}

// TestIssue702MountFinishesSnapshot checks that a mount gives a disk the new head of a snapshot creation that ended between its renames, and touches nothing in any other state.
func TestIssue702MountFinishesSnapshot(t *testing.T) {
	cutOff := map[string]string{"custom_vol-snap0.block": "data", "custom+vol.block": "head on custom_vol-snap0.block"}
	with := func(name string, content string) map[string]string {
		volumes := maps.Clone(cutOff)
		volumes[name] = content

		return volumes
	}

	tests := []struct {
		name        string
		volumes     map[string]string
		wantErr     bool
		wantChanges []string
	}{
		{name: "cut_off", volumes: cutOff, wantChanges: []string{"rename custom+vol.block to custom_vol.block"}},
		{name: "disk_there", volumes: with("custom_vol.block", "data")},
		{name: "interrupted_deletion", volumes: with("custom.vol.block", "newer data"), wantErr: true},
		{name: "no_new_head", volumes: map[string]string{"custom_vol-snap0.block": "data"}, wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := issue702Setup(t, tt.volumes)

			err := f.d.MountVolume(f.vol, nil)
			if tt.wantErr {
				require.ErrorContains(t, err, "Failed to find logical volume")
			} else {
				require.NoError(t, err)
				f.vol.MountRefCountDecrement()
			}

			require.Equal(t, tt.wantChanges, f.lines(t, "changes"))
		})
	}
}
