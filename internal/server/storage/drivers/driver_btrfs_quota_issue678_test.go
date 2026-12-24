//go:build linux && cgo && !agent

package drivers

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/state"
	"github.com/lxc/incus/v7/internal/server/sys"
	"github.com/lxc/incus/v7/shared/logger"
)

// issue678FakeBtrfs keeps the subvolumes as directories, and the referenced data limit of each in its file ".limit".
// Like in the kernel, a snapshot takes over the limit of its source, and a received subvolume the one of the origin, which its data has to fit in.
const issue678FakeBtrfs = `#!/bin/sh
for path in "$@"; do :; done
case "$1 $2" in
"subvolume create") mkdir -p "$path" ;;
"subvolume snapshot") cp -a "$3" "$path" ;;
"subvolume delete") rm -rf "$path" ;;
"subvolume list")
	[ $# -eq 3 ] || exit 0
	cd "$path" && for snap in *-snapshots/*/*; do [ -d "$snap" ] && echo "ID 257 gen 1 top level 5 path $snap"; done
	;;
"send -p") echo "$3"; echo "$4" ;;
"receive "*)
	read -r origin && read -r src || exit 1
	max=$(cat "$origin/.limit" 2>/dev/null || echo none)
	[ "$max" != none ] && [ "$(du -sb "$src" | cut -f1)" -gt "$max" ] && { echo "ERROR: writing to data failed: Disk quota exceeded" >&2; exit 1; }
	cp -a "$src" "$path/"
	echo "$max" > "$path/$(basename "$src")/.limit"
	;;
"qgroup "*)
	[ -n "$ISSUE678_NO_QUOTA" ] && { echo "ERROR: quotas not enabled" >&2; exit 1; }
	[ "$2 $3" = "limit -e" ] && exit 0
	[ "$2" = limit ] && [ "$3" != none ] && [ -n "$ISSUE678_FAIL_LIMIT" ] && { echo "ERROR: unable to limit requested quota group" >&2; exit 1; }
	[ "$2" = limit ] && echo "$3" > "$path/.limit"
	[ "$2" = show ] || exit 0
	echo "Qgroupid    Referenced    Exclusive  Max referenced   Path"
	echo "--------    ----------    ---------  --------------   ----"
	echo "0/257            16384        16384            $(cat "$path/.limit" 2>/dev/null || echo none)   vol"
	;;
esac
exit 0
`

// issue678Driver returns a btrfs driver with a fake btrfs command.
func issue678Driver(t *testing.T) *btrfs {
	t.Helper()

	t.Setenv("INCUS_DIR", t.TempDir())
	bin := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(bin, "btrfs"), []byte(issue678FakeBtrfs), 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(bin, "chattr"), []byte("#!/bin/sh\nexit 0\n"), 0o700))
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))

	// The fake keeps its subvolumes as plain directories.
	subvolumeInode := btrfsSubvolumeInode
	btrfsSubvolumeInode = func(uint64) bool { return true }
	t.Cleanup(func() { btrfsSubvolumeInode = subvolumeInode })

	d := &btrfs{}
	d.name = "pool"
	d.config = map[string]string{}
	d.logger = logger.Log
	d.state = &state.State{OS: &sys.OS{}, ShutdownCtx: context.Background()}

	for _, path := range []string{"containers", "containers-snapshots", "virtual-machines", "virtual-machines-snapshots", "images"} {
		require.NoError(t, os.MkdirAll(filepath.Join(GetPoolMountPath("pool"), path), 0o711))
	}

	return d
}

// issue678SetLimit sets the referenced data limit of a subvolume.
func issue678SetLimit(t *testing.T, path string, limit string) {
	t.Helper()

	require.NoError(t, os.WriteFile(filepath.Join(path, ".limit"), []byte(limit+"\n"), 0o600))
}

// issue678Limit returns the referenced data limit of a subvolume.
func issue678Limit(t *testing.T, path string) string {
	t.Helper()

	limit, err := os.ReadFile(filepath.Join(path, ".limit"))
	if errors.Is(err, fs.ErrNotExist) {
		return "none"
	}

	require.NoError(t, err)

	return strings.TrimSpace(string(limit))
}

// issue678Volume creates a container volume, or with a config a VM volume.
func issue678Volume(t *testing.T, d *btrfs, name string, vm map[string]string) Volume {
	t.Helper()

	vol := NewVolume(d, "pool", VolumeTypeContainer, ContentTypeFS, name, nil, nil)
	if vm != nil {
		vol = NewVolume(d, "pool", VolumeTypeVM, ContentTypeBlock, name, vm, nil)
	}

	require.NoError(t, d.CreateVolume(vol, nil, nil))

	return vol
}

// A new VM volume gets the quota of an explicit "size.state", on top of its disk file in the same subvolume.
func TestIssue678BtrfsStateQuota(t *testing.T) {
	const mib = 1024 * 1024

	rows := []struct {
		name    string
		volType VolumeType
		content ContentType
		config  map[string]string
		limit   string
	}{
		{name: "state-size", volType: VolumeTypeVM, content: ContentTypeBlock, config: map[string]string{"size": "10MiB", "size.state": "20MiB"}, limit: "31457280"},
		{name: "no-state-size", volType: VolumeTypeVM, content: ContentTypeBlock, config: map[string]string{"size": "10MiB"}, limit: "none"},
		{name: "image", volType: VolumeTypeImage, content: ContentTypeBlock, config: map[string]string{"size": "10MiB", "size.state": "20MiB"}, limit: "none"},
		{name: "container", volType: VolumeTypeContainer, content: ContentTypeFS, config: map[string]string{"size": "10MiB", "size.state": "20MiB"}, limit: "10485760"},
	}

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			d := issue678Driver(t)

			vol := NewVolume(d, "pool", row.volType, row.content, "default_vol", row.config, nil)
			require.NoError(t, d.CreateVolume(vol, nil, nil))
			require.Equal(t, row.limit, issue678Limit(t, vol.MountPath()))

			if row.volType == VolumeTypeImage {
				return
			}

			// A copy is a new subvolume. Its source has no quota, as if it was created before this was fixed.
			issue678SetLimit(t, vol.MountPath(), "none")
			target := NewVolume(d, "pool", row.volType, row.content, "default_copy", row.config, nil)
			require.NoError(t, d.CreateVolumeFromCopy(target, vol, false, false, nil))
			require.Equal(t, row.limit, issue678Limit(t, target.MountPath()))

			if row.content == ContentTypeBlock {
				info, err := os.Stat(filepath.Join(target.MountPath(), genericVolumeDiskFile))
				require.NoError(t, err)
				require.Equal(t, int64(10*mib), info.Size())
			}
		})
	}

	// A server in a user namespace can't set quotas, but still creates the VM.
	t.Run("user-namespace", func(t *testing.T) {
		d := issue678Driver(t)
		d.state.OS.RunningInUserNS = true
		t.Setenv("ISSUE678_NO_QUOTA", "1")

		vol := issue678Volume(t, d, "default_vol", map[string]string{"size": "10MiB", "size.state": "20MiB"})
		require.Equal(t, "none", issue678Limit(t, vol.MountPath()))
	})
}

// A restored volume is a new subvolume, but keeps its own quota rather than the one of the snapshot.
func TestIssue677BtrfsRestoreQuota(t *testing.T) {
	rows := []struct {
		name     string
		vm       map[string]string
		volume   string
		snapshot string
		after    string
	}{
		{name: "snapshot-without-quota", volume: "52428800", snapshot: "none", after: "52428800"},
		{name: "larger-snapshot", volume: "52428800", snapshot: "209715200", after: "52428800"},
		{name: "volume-without-quota", volume: "none", snapshot: "209715200", after: "none"},
		// The quota of a VM covers its disk file of 10MiB too, which can have another size after the restore.
		{name: "vm-state-size", vm: map[string]string{"size": "10MiB", "size.state": "20MiB"}, volume: "52428800", snapshot: "209715200", after: "31457280"},
		{name: "vm-default-state-size", vm: map[string]string{"size": "10MiB"}, volume: "52428800", snapshot: "209715200", after: "534773760"},
		{name: "vm-without-quota", vm: map[string]string{"size": "10MiB"}, volume: "none", snapshot: "209715200", after: "none"},
		{name: "quotas-disabled", after: "none"},
	}

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			d := issue678Driver(t)
			vol := issue678Volume(t, d, "default_vol", row.vm)

			snap, err := vol.NewSnapshot("s0")
			require.NoError(t, err)
			require.NoError(t, d.CreateVolumeSnapshot(snap, nil))

			if row.volume == "" {
				t.Setenv("ISSUE678_NO_QUOTA", "1")
			} else {
				issue678SetLimit(t, vol.MountPath(), row.volume)
				issue678SetLimit(t, snap.MountPath(), row.snapshot)
			}

			require.NoError(t, d.RestoreVolume(vol, "s0", nil))
			require.Equal(t, row.after, issue678Limit(t, vol.MountPath()))
		})
	}
}

// An incremental refresh has room for data that doesn't fit in the quota of the source's snapshots, and the volume keeps its own quota.
func TestIssue723BtrfsRefreshQuota(t *testing.T) {
	rows := []struct {
		name   string
		vm     map[string]string
		volume string
		source string
		after  string
	}{
		{name: "grown", volume: "104857600", source: "4096", after: "104857600"},
		{name: "larger-snapshot", volume: "104857600", source: "209715200", after: "104857600"},
		{name: "volume-without-quota", volume: "none", source: "209715200", after: "none"},
		{name: "vm-state-size", vm: map[string]string{"size": "10MiB", "size.state": "20MiB"}, volume: "none", source: "4096", after: "31457280"},
		{name: "vm-without-quota", vm: map[string]string{"size": "10MiB"}, volume: "none", source: "209715200", after: "none"},
		{name: "quotas-disabled", after: "none"},
	}

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			d := issue678Driver(t)
			src := issue678Volume(t, d, "default_src", row.vm)

			common, err := src.NewSnapshot("s0")
			require.NoError(t, err)
			require.NoError(t, d.CreateVolumeSnapshot(common, nil))

			vol := NewVolume(d, "pool", src.volType, src.contentType, "default_vol", row.vm, nil)
			require.NoError(t, d.CreateVolumeFromCopy(vol, src, true, false, nil))

			require.NoError(t, os.WriteFile(filepath.Join(src.MountPath(), "data"), make([]byte, 65536), 0o600))

			snap, err := src.NewSnapshot("s1")
			require.NoError(t, err)
			require.NoError(t, d.CreateVolumeSnapshot(snap, nil))

			if row.volume == "" {
				t.Setenv("ISSUE678_NO_QUOTA", "1")
			} else {
				issue678SetLimit(t, vol.MountPath(), row.volume)
				issue678SetLimit(t, common.MountPath(), row.source)
				issue678SetLimit(t, snap.MountPath(), row.source)
			}

			require.NoError(t, d.RefreshVolume(vol, src, []Volume{snap}, false, nil))
			require.FileExists(t, filepath.Join(vol.MountPath(), "data"))
			require.Equal(t, row.after, issue678Limit(t, vol.MountPath()))
		})
	}
}

// A refresh that can't set the quota keeps the volume as it was.
func TestIssue723BtrfsRefreshFailure(t *testing.T) {
	d := issue678Driver(t)
	src := issue678Volume(t, d, "default_src", nil)

	snap, err := src.NewSnapshot("s0")
	require.NoError(t, err)
	require.NoError(t, d.CreateVolumeSnapshot(snap, nil))

	vol := NewVolume(d, "pool", src.volType, src.contentType, "default_vol", nil, nil)
	require.NoError(t, d.CreateVolumeFromCopy(vol, src, true, false, nil))
	require.NoError(t, os.WriteFile(filepath.Join(src.MountPath(), "data"), nil, 0o600))
	issue678SetLimit(t, vol.MountPath(), "104857600")

	t.Setenv("ISSUE678_FAIL_LIMIT", "1")
	require.ErrorContains(t, d.RefreshVolume(vol, src, nil, false, nil), "Failed keeping the quota")

	for _, v := range []Volume{src, vol} {
		snapshots, err := d.VolumeSnapshots(v, nil)
		require.NoError(t, err)
		require.Equal(t, []string{"s0"}, snapshots)
	}

	require.NoFileExists(t, filepath.Join(vol.MountPath(), "data"))
	require.Equal(t, "104857600", issue678Limit(t, vol.MountPath()))
}

// A copy of a VM has a quota for the size of its own disk file if its source had one.
func TestIssue678BtrfsCopyQuota(t *testing.T) {
	for source, want := range map[string]string{"none": "none", "534773760": "545259520"} {
		t.Run(source, func(t *testing.T) {
			d := issue678Driver(t)
			src := issue678Volume(t, d, "default_src", map[string]string{"size": "10MiB"})
			issue678SetLimit(t, src.MountPath(), source)

			vol := NewVolume(d, "pool", VolumeTypeVM, ContentTypeBlock, "default_vol", map[string]string{"size": "20MiB"}, nil)
			require.NoError(t, d.CreateVolumeFromCopy(vol, src, false, false, nil))
			require.Equal(t, want, issue678Limit(t, vol.MountPath()))
		})
	}
}
