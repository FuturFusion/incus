//go:build linux && cgo && !agent

package drivers

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/state"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/logger"
)

// The fake is an external zettarepl model, without GUID, integrity or atomicity guarantees.
const issue542Tool = `#!/bin/sh
set -eu
root="$ISSUE542_DIR"
tool="${0##*/}"
if [ "$tool" != truenas_incus_ctl ]; then
	printf '%s %s\n' "$tool" "$*" >> "$root/log"
	exit 0
fi

printf '%s\n' "$*" >> "$root/log"
fail() {
	printf 'issue542 %s\n' "$*" >&2
	exit 1
}

file() {
	printf '%s/store/%s\n' "$root" "$(printf '%s' "$1" | tr / _)"
}

verb="$1"
shift
action=list
if [ "$verb" != list ]; then
	action="$1"
	shift
fi

if [ "$verb" = share ]; then
	action="$1"
	shift
fi

column=name
types=
regex=
objects=
retention=false
incremental=false
deactivate=false
while [ $# -gt 0 ]; do
	case "$1" in
		-o) column="$2"; shift ;;
		-t) types="$2"; shift ;;
		--name-regex) regex="$2"; shift ;;
		--retention-policy=source) retention=true ;;
		--allow-from-scratch=false) incremental=true ;;
		--deactivate) deactivate=true ;;
		-*) ;;
		*) objects="$objects $1" ;;
	esac
	shift
done

set -- $objects
src="${1:-}"
dst="${2:-}"
p="$(file "${src%@*}")"
q="$(file "$dst")"
case "$verb $action" in
"dataset list"|"snapshot list"|"list list")
	[ "${ISSUE542_QUERY_ERROR:-}" != "$verb" ] || fail query-error
	for object in "$@"; do
		p="$(file "${object%@*}")"
		[ -f "$p" ] || continue
		case "$column" in
			clones) ;;
			origin) printf '%s\n' - ;;
			volsize) printf '1048576\n' ;;
			name)
				case "$object" in
					*@*)
						awk -v n="${object#*@}" -v o="$object" '$1 == n { print o }' "$p"
						;;
					*)
						if [ "$types" != snapshot ]; then printf '%s\n' "$object"; fi
						if [ "$types" = snapshot ]; then
							awk -v o="$object" '$1 != "head" { print o "@" $1 }' "$p"
						fi
						;;
				esac
				;;
			*) fail "unsupported property $column" ;;
		esac
	done
	;;
"snapshot create")
	[ -f "$p" ] || fail missing-source
	value="$(awk '$1 == "head" { print $2 }' "$p")"
	printf '%s %s\n' "${src#*@}" "$value" >> "$p"
	;;
"snapshot delete")
	[ "${ISSUE542_FAIL_DELETE:-}" != "${src%@*}" ] || fail copy-delete
	[ -f "$p" ] || exit 0
	awk -v n="${src#*@}" '$1 != n' "$p" > "$p.tmp"
	mv "$p.tmp" "$p"
	;;
"snapshot rollback")
	# Without -r, a rollback refuses a snapshot that has later snapshots.
	for object in "$@"; do
		p="$(file "${object%@*}")"
		if [ ! -f "$p" ]; then
			fail missing-dataset
		fi

		value="$(awk -v n="${object#*@}" '
			$1 == "head" { next }
			found { later = 1 }
			$1 == n { found = 1; value = $2 }
			END {
				if (!found || later) {
					exit 1
				}

				print value
			}

		' "$p")" || fail invalid-rollback
		awk -v v="$value" '$1 == "head" { $2 = v } { print }' "$p" > "$p.tmp"
		mv "$p.tmp" "$p"
	done
	;;
"snapshot clone")
	[ -f "$p" ] && [ ! -e "$q" ] || fail invalid-clone
	value="$(awk -v n="${src#*@}" '$1 == n { print $2 }' "$p")"
	[ -n "$value" ] || fail missing-snapshot
	printf 'head %s\n' "$value" > "$q"
	;;
"dataset rename")
	[ -f "$p" ] && [ ! -e "$q" ] || fail invalid-rename
	mv "$p" "$q"
	;;
"dataset delete")
	rm -f "$p"
	;;
"dataset update"|"share create"|"share delete")
	[ -f "$p" ] || fail missing-dataset
	;;
"share locate")
	status=activated
	[ "$deactivate" = false ] || status=deactivated
	printf '%s\t%s/device\n' "$status" "$root"
	;;
"replication start")
	case "$src" in *@*) fail snapshot-source ;; esac
	[ -f "$p" ] || fail missing-source
	[ "${ISSUE542_FAIL_BEFORE:-}" != "$dst" ] || fail before-receive
	base=
	if [ -f "$q" ]; then
		# Find the newest common snapshot before applying the filter.
		while read -r name value; do
			[ "$name" != head ] || continue
			target="$(awk -v n="$name" '$1 == n { print $2 }' "$q")"
			[ -n "$target" ] || continue
			[ "$target" = "$value" ] || fail inconsistent-common-snapshot
			base="$name"
		done < "$p"
	fi

	[ "$incremental" = false ] || [ -n "$base" ] || fail missing-base
	: > "$root/plan"
	after_base=false
	[ -n "$base" ] || after_base=true
	previous="$base"
	gap=false
	include_intermediate=true
	while read -r name value; do
		[ "$name" != head ] || continue
		if [ "$after_base" = false ]; then
			[ "$name" != "$base" ] || after_base=true
			continue
		fi

		if printf '%s\n' "$name" | grep -Eqx "$regex"; then
			# An excluded intermediate snapshot requires individual incremental sends.
			if [ -n "$previous" ] && [ "$gap" = true ]; then
				include_intermediate=false
			fi

			printf '%s %s\n' "$name" "$value" >> "$root/plan"
			previous="$name"
			gap=false
		else
			gap=true
		fi
	done < "$p"

	# An empty selection without an incremental base fails before the target is touched.
	if [ -n "$regex" ] && [ -z "$base" ] && [ ! -s "$root/plan" ]; then
		fail "Dataset '$src' does not have any matching snapshots to replicate"
	fi

	if [ -z "$base" ]; then
		printf 'head pending\n' > "$q"
	fi

	if [ "$retention" = true ]; then
		# Source retention considers every target name, including names excluded by the filter.
		awk 'NR == FNR { names[$1] = 1; next } $1 == "head" || ($1 in names)' "$p" "$q" > "$q.tmp"
		mv "$q.tmp" "$q"
	fi

	while read -r name value; do
		# Each receive advances the target independently.
		awk -v n="$name" -v v="$value" '
			BEGIN { print "head", v }
			$1 != "head" && $1 != n { print }
			END { print n, v }
		' "$q" > "$q.tmp"
		mv "$q.tmp" "$q"
		printf 'receive %s %s include_intermediate=%s\n' "$dst" "$name" "$include_intermediate" >> "$root/log"
		[ "${ISSUE542_FAIL_AFTER:-}" != "$dst@$name" ] || fail after-receive
	done < "$root/plan"
	;;
*)
	printf '%s %s\n' "$verb" "$action" >> "$root/unexpected"
	fail unexpected-command
	;;
esac
`

type issue542Fixture struct {
	t      *testing.T
	d      *truenas
	vol    Volume
	src    Volume
	dir    string
	target string
	source string
}

func issue542Setup(t *testing.T, kind string) *issue542Fixture {
	t.Helper()
	t.Setenv("INCUS_DIR", t.TempDir())
	dir := t.TempDir()
	t.Setenv("ISSUE542_DIR", dir)
	for _, name := range []string{"ISSUE542_QUERY_ERROR", "ISSUE542_FAIL_BEFORE", "ISSUE542_FAIL_DELETE", "ISSUE542_FAIL_AFTER"} {
		t.Setenv(name, "")
	}

	bin := t.TempDir()
	for _, name := range []string{tnToolName, "e2fsck", "resize2fs"} {
		require.NoError(t, os.WriteFile(filepath.Join(bin, name), []byte(issue542Tool), 0o700))
	}

	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	require.NoError(t, os.Mkdir(filepath.Join(dir, "store"), 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "log"), nil, 0o600))
	for _, name := range []string{"custom", "custom-snapshots", "virtual-machines", "virtual-machines-snapshots", "images"} {
		require.NoError(t, os.MkdirAll(filepath.Join(GetPoolMountPath("issue542"), name), 0o711))
	}

	d := &truenas{}
	d.name = "issue542"
	d.config = map[string]string{"truenas.dataset": "tank/incus"}
	d.state = &state.State{ShutdownCtx: context.Background()}
	d.logger = &issue536Logger{Logger: logger.Log}
	d.getVolID = func(VolumeType, string) (int64, error) {
		return -1, api.StatusErrorf(http.StatusNotFound, "Storage volume not found")
	}

	volType := VolumeTypeCustom
	contentType := ContentTypeBlock
	config := map[string]string{"block.filesystem": "ext4"}
	suffix := ""
	if kind == "fs" {
		contentType = ContentTypeFS
	}

	if kind == "vm" {
		volType = VolumeTypeVM
		config["size"] = "1MiB"
		config["size.state"] = "1MiB"
		suffix = ".block"
	}

	mounts := &issue536MountlessDriver{Driver: d}
	f := &issue542Fixture{
		t:      t,
		d:      d,
		vol:    NewVolume(mounts, d.name, volType, contentType, "default_dst", config, nil),
		src:    NewVolume(mounts, d.name, volType, contentType, "default_src", map[string]string{"block.filesystem": "ext4", "size.state": "1MiB"}, nil),
		dir:    dir,
		target: "tank/incus/" + string(volType) + "/default_dst" + suffix,
		source: "tank/incus/" + string(volType) + "/default_src" + suffix,
	}

	t.Cleanup(func() {
		require.NoFileExists(t, filepath.Join(dir, "unexpected"))
	})

	return f
}

func (f *issue542Fixture) file(dataset string) string {
	return filepath.Join(f.dir, "store", strings.ReplaceAll(dataset, "/", "_"))
}

func (f *issue542Fixture) read(path string) string {
	f.t.Helper()
	data, err := os.ReadFile(path)
	require.NoError(f.t, err)
	return string(data)
}

func (f *issue542Fixture) seed(dataset string, head string, snapshots string) {
	f.t.Helper()
	data := "head " + head + "\n"
	for _, name := range strings.Fields(snapshots) {
		data += "snapshot-" + name + " " + name + "\n"
	}

	require.NoError(f.t, os.WriteFile(f.file(dataset), []byte(data), 0o600))
}

func (f *issue542Fixture) seedPair(source string, target string) {
	f.seed(f.source, "R", source)
	f.seed(f.target, "O", target)
	if f.vol.IsVMBlock() {
		f.seed(strings.TrimSuffix(f.source, ".block"), "R", source)
		f.seed(strings.TrimSuffix(f.target, ".block"), "O", target)
	}
}

func (f *issue542Fixture) requested(names string) []Volume {
	f.t.Helper()
	var snapshots []Volume
	for _, name := range strings.Fields(names) {
		snapshot, err := f.src.NewSnapshot(name)
		require.NoError(f.t, err)
		snapshots = append(snapshots, snapshot)
	}

	return snapshots
}

func (f *issue542Fixture) snapshots(dataset string) []string {
	f.t.Helper()
	names := []string{}
	for _, line := range strings.Split(strings.TrimSpace(f.read(f.file(dataset))), "\n") {
		fields := strings.Fields(line)
		if fields[0] != "head" {
			names = append(names, fields[0])
		}
	}

	return names
}

func (f *issue542Fixture) inventory() map[string]string {
	f.t.Helper()
	entries, err := os.ReadDir(filepath.Join(f.dir, "store"))
	require.NoError(f.t, err)
	result := map[string]string{}
	for _, entry := range entries {
		result[entry.Name()] = f.read(filepath.Join(f.dir, "store", entry.Name()))
	}

	return result
}

func (f *issue542Fixture) calls() []string {
	f.t.Helper()
	return strings.Split(strings.TrimSpace(f.read(filepath.Join(f.dir, "log"))), "\n")
}

func (f *issue542Fixture) callIndex(prefix string, suffix string) int {
	f.t.Helper()
	for i, call := range f.calls() {
		if strings.HasPrefix(call, prefix) && strings.HasSuffix(call, suffix) {
			return i
		}
	}

	f.t.Fatalf("Missing call with prefix %q and suffix %q: %v", prefix, suffix, f.calls())
	return -1
}

func TestIssue542VMRefreshOrder(t *testing.T) {
	rows := []struct {
		name      string
		block     string
		companion string
	}{
		{"block-fails", "O", "O"},
		{"companion-fails", "R", "O"},
		{"copy-delete-fails", "R", "R"},
		{"success", "R", "R"},
	}

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			f := issue542Setup(t, "vm")
			f.seedPair("s0 s1", "s0")
			companion := strings.TrimSuffix(f.target, ".block")
			switch row.name {
			case "block-fails":
				t.Setenv("ISSUE542_FAIL_BEFORE", f.target)
			case "companion-fails":
				t.Setenv("ISSUE542_FAIL_BEFORE", companion)
			case "copy-delete-fails":
				t.Setenv("ISSUE542_FAIL_DELETE", f.target)
			}

			err := f.d.RefreshVolume(f.vol, f.src, f.requested("s1"), false, nil)
			if row.name == "success" {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, "issue542")
			}

			require.Equal(t, row.block, strings.Fields(f.read(f.file(f.target)))[1])
			require.Equal(t, row.companion, strings.Fields(f.read(f.file(companion)))[1])
			if row.name == "companion-fails" || row.name == "success" {
				require.Equal(t, []string{"snapshot-s0", "snapshot-s1"}, f.snapshots(f.target))
				deletions := 0
				for _, call := range f.calls() {
					if strings.HasPrefix(call, "snapshot delete -r "+f.target+"@copy-") {
						deletions++
					}
				}

				require.Equal(t, 1, deletions)
			}

			if row.name == "block-fails" {
				for _, call := range f.calls() {
					require.False(t, strings.HasPrefix(call, "replication start ") && strings.HasSuffix(call, " "+companion), call)
				}
			}

			if row.name == "success" {
				blockReceive := f.callIndex("replication start ", " "+f.target)
				fsReceive := f.callIndex("replication start ", " "+companion)
				fsQuota := f.callIndex("dataset list --no-headers --parsable -o volsize ", " "+companion)
				blockDelete := f.callIndex("snapshot delete -r "+f.target+"@copy-", "")
				blockShare := f.callIndex("share iscsi create ", " "+f.target)
				blockQuota := f.callIndex("dataset list --no-headers --parsable -o volsize ", " "+f.target)
				require.Less(t, blockReceive, fsReceive)
				require.Less(t, fsReceive, fsQuota)
				require.Less(t, fsQuota, blockDelete)
				require.Less(t, blockDelete, blockShare)
				require.Less(t, blockShare, blockQuota)
			}
		})
	}
}

func TestIssue542RefreshResize(t *testing.T) {
	for _, mode := range []string{"refresh", "create"} {
		t.Run(mode, func(t *testing.T) {
			f := issue542Setup(t, "fs")
			f.seedPair("s0", "s0")
			f.vol.config["size"] = "512KiB"
			var err error
			if mode == "refresh" {
				err = f.d.RefreshVolume(f.vol, f.src, nil, false, nil)
			} else {
				require.NoError(t, os.Remove(f.file(f.target)))
				err = f.d.CreateVolumeFromCopy(f.vol, f.src, false, false, nil)
			}

			require.NoError(t, err)
			device := filepath.Join(f.dir, "device")
			check := f.callIndex("e2fsck ", "")
			resize := f.callIndex("resize2fs ", "")
			require.Equal(t, "e2fsck -f -y "+device, f.calls()[check])
			want := "resize2fs " + device + " 512K"
			if mode == "create" {
				want = "resize2fs -f " + device + " 512K"
			}

			require.Equal(t, want, f.calls()[resize])
			require.Less(t, check, resize)
			require.Contains(t, strings.Join(f.calls(), "\n"), "share iscsi locate --target-prefix=incus --deactivate --parsable --wait "+f.target)
		})
	}
}

func TestIssue543ExistenceErrors(t *testing.T) {
	for _, name := range []string{"dataset", "snapshot", "objects", "delete-volume", "delete-image-fs", "mount", "delete-pool"} {
		t.Run(name, func(t *testing.T) {
			f := issue542Setup(t, "fs")
			f.seedPair("", "s0")
			f.seed("tank/incus", "O", "")
			f.seed("tank/incus/images/image_ext4", "O", "")
			require.NoError(t, os.MkdirAll(f.vol.MountPath(), 0o711))
			poolFile := filepath.Join(GetPoolMountPath(f.d.name), "keep")
			require.NoError(t, os.WriteFile(poolFile, []byte("keep"), 0o600))
			query := "dataset"
			if name == "snapshot" {
				query = "snapshot"
			}

			if name == "objects" || name == "delete-image-fs" {
				query = "list"
			}

			t.Setenv("ISSUE542_QUERY_ERROR", query)
			before := f.inventory()
			var err error
			switch name {
			case "dataset":
				_, err = f.d.HasVolume(f.vol)
			case "snapshot":
				snapshot, snapshotErr := f.vol.NewSnapshot("s0")
				require.NoError(t, snapshotErr)
				_, err = f.d.HasVolume(snapshot)
			case "objects":
				_, err = f.d.objectsExist([]string{f.target, f.source, f.target + "-missing"}, "dataset")
			case "delete-volume":
				err = f.d.DeleteVolume(f.vol, nil)
			case "delete-image-fs":
				image := NewVolume(f.d, f.d.name, VolumeTypeImage, ContentTypeFS, "image", map[string]string{"block.filesystem": "ext4"}, nil)
				err = f.d.DeleteVolume(image, nil)
			case "mount":
				_, err = f.d.Mount()
			case "delete-pool":
				err = f.d.Delete(nil)
			}

			require.ErrorContains(t, err, "issue542 query-error")
			require.Equal(t, before, f.inventory())
			require.DirExists(t, f.vol.MountPath())
			require.Equal(t, "keep", f.read(poolFile))
			for _, call := range f.calls() {
				require.NotContains(t, call, "delete")
			}
		})
	}

	t.Run("controls", func(t *testing.T) {
		f := issue542Setup(t, "fs")
		f.seedPair("", "s0")
		for _, present := range []bool{true, false} {
			for _, isSnapshot := range []bool{false, true} {
				vol := f.vol
				name := "s0"
				if !present {
					vol = NewVolume(f.d, f.d.name, VolumeTypeCustom, ContentTypeFS, "missing", nil, nil)
					name = "missing"
				}

				if isSnapshot {
					var err error
					vol, err = vol.NewSnapshot(name)
					require.NoError(t, err)
				}

				exists, err := f.d.HasVolume(vol)
				require.NoError(t, err)
				require.Equal(t, present, exists)
			}
		}

		objects := []string{f.target, f.source, f.target + "-missing", f.target + "@snapshot-s0", f.target + "@snapshot-missing"}
		exists, err := f.d.objectsExist(objects, "")
		require.NoError(t, err)
		require.Equal(t, map[string]bool{objects[0]: true, objects[1]: true, objects[2]: false, objects[3]: true, objects[4]: false}, exists)
	})
}

func TestIssue544SnapshotSelection(t *testing.T) {
	rows := []struct {
		name           string
		kind           string
		source         string
		target         string
		request        string
		want           string
		create         bool
		copySnapshots  bool
		cloneCopyFalse bool
		refuse         bool
	}{
		{"volume-only-refresh", "block", "s0 s1 s2", "s0", "", "s0", false, false, false, false},
		{"vm-volume-only-refresh", "vm", "s0 s1 s2", "s0", "", "s0", false, false, false, false},
		{"subset-refresh", "block", "s0 s1 s2", "s0", "s2", "s0 s2", false, false, false, false},
		{"vm-subset-refresh", "vm", "s0 s1 s2", "s0", "s2", "s0 s2", false, false, false, false},
		{"clone-copy-false-copy", "block", "s0 s1 s2", "", "", "", true, false, true, false},
		{"replace-volume-only", "block", "s0 s1 s2", "", "", "", false, false, true, false},
		{"replace-subset", "block", "s0 s1 s2", "", "s2", "s2", false, false, false, false},
		{"escaped-name", "block", "s0 a.b axb", "s0", "a.b", "s0 a.b", false, false, false, false},
		{"older-missing", "block", "s0 s1 s2", "s0 s2", "s1", "", false, false, false, true},
		{"requested-newer", "block", "s0 s1", "s0 orphan", "s1", "s0 s1", false, false, false, false},
		{"create-all", "block", "s0 s1 s2", "", "", "s0 s1 s2", true, true, false, false},
		{"older-already-present", "block", "s0 s1 s2", "s0 s1 s2", "s1", "s0 s1 s2", false, false, false, false},
		{"older-unrequested", "block", "s0 s1 s2", "s0 s2", "", "s0 s2", false, false, false, false},
		{"requested-after-base", "block", "s0 s1 s2 s3", "s0 s2", "s3", "s0 s2 s3", false, false, false, false},
	}

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			f := issue542Setup(t, row.kind)
			f.seedPair(row.source, row.target)
			if row.cloneCopyFalse {
				f.d.config["truenas.clone_copy"] = "false"
			}

			if row.create {
				require.NoError(t, os.Remove(f.file(f.target)))
			}

			before := f.inventory()
			sourceSnapshots := f.snapshots(f.source)
			var err error
			if row.create {
				err = f.d.CreateVolumeFromCopy(f.vol, f.src, row.copySnapshots, false, nil)
			} else {
				err = f.d.RefreshVolume(f.vol, f.src, f.requested(row.request), false, nil)
			}

			if row.refuse {
				require.EqualError(t, err, fmt.Sprintf("Cannot refresh volume %q: snapshot %q is missing on the target and precedes the newest common snapshot %q", f.vol.Name(), "s1", "s2"))
				require.Equal(t, before, f.inventory())
				require.Equal(t, []string{
					"list --no-headers -r -o name -t snapshot " + f.target,
					"list --no-headers -r -o name -t snapshot " + f.source,
				}, f.calls())
				return
			}

			require.NoError(t, err)
			expected := []string{}
			for _, name := range strings.Fields(row.want) {
				expected = append(expected, "snapshot-"+name)
			}

			targets := []string{f.target}
			sources := []string{f.source}
			if f.vol.IsVMBlock() {
				targets = append(targets, strings.TrimSuffix(f.target, ".block"))
				sources = append(sources, strings.TrimSuffix(f.source, ".block"))
			}

			for _, dataset := range targets {
				require.Equal(t, "R", strings.Fields(f.read(f.file(dataset)))[1])
				require.Equal(t, expected, f.snapshots(dataset))
			}

			for _, dataset := range sources {
				require.Equal(t, sourceSnapshots, f.snapshots(dataset))
			}
		})
	}
}
