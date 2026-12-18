//go:build linux && cgo && !agent

package drivers

import (
	"context"
	"fmt"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/state"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/logger"
)

// The fake stores ordered snapshots and records every appliance command.
const issue536Tool = `#!/bin/sh
set -eu
dir="$ISSUE536_DIR"
printf '%s\n' "$*" >> "$dir/log"
file() {
	printf '%s/ds/%s\n' "$dir" "${1#tank/incus/}"
}

unexpected() {
	printf '%s\n' "$verb" >> "$dir/unexpected"
	exit 1
}

fail() {
	marker="$dir/fail-$1"
	if [ -f "$marker" ]; then
		wanted="$(cat "$marker")"
		case "$2" in
			$wanted)
				rm -f "$marker"
				printf 'issue536 %s failure\n' "$1" >&2
				exit 1
				;;
		esac
	fi
}

verb="$1 $2"
shift 2
if [ "$verb" = "share iscsi" ]; then
	verb="share $1"
	shift
fi
case "$verb" in
"list --no-headers"|"dataset list"|"snapshot list")
	prop=name
	while [ $# -gt 1 ]; do
		case "$1" in
			-o) prop="$2"; shift 2 ;;
			*) shift ;;
		esac
	done
	ds="$1"
	p="$(file "$ds")"
	if [ "$verb" = "list --no-headers" ]; then
		fail list "$ds"
		[ -f "$p" ] || exit 1
		printf '%s\n' "$ds"
		while IFS= read -r snap; do
			[ ! -f "$p@$snap" ] || printf '%s@%s\n' "$ds" "$snap"
		done < "$p.order"
	elif [ "$prop" = "clones" ]; then
		for origin in "$dir/ds/"*/*.origin; do
			[ -f "$origin" ] || continue
			ref="$(cat "$origin")"
			case "$ref" in
				"$ds"|"${ds}@"*)
					clone="${origin#"$dir/ds/"}"
					printf 'tank/incus/%s\n' "${clone%.origin}"
					;;
			esac
		done
	else
		[ -f "$p" ] || exit 1
		case "$prop" in
			name) printf '%s\n' "$ds" ;;
			origin)
				if [ -f "$p.origin" ]; then cat "$p.origin"; else printf '%s\n' -; fi
				;;
			volsize) fail volsize "$ds"; printf '1048576\n' ;;
			*) unexpected ;;
		esac
	fi
	;;
"dataset rename")
	p="$(file "$1")"
	q="$(file "$2")"
	fail rename "$1"
	[ -f "$p" ] && [ ! -e "$q" ] || exit 1
	mv "$p" "$q"
	for suffix in .order .origin; do
		[ ! -f "$p$suffix" ] || mv "$p$suffix" "$q$suffix"
	done
	for snapshot in "$p@"*; do
		[ ! -f "$snapshot" ] || mv "$snapshot" "$q${snapshot#"$p"}"
	done
	fail rename-after "$1"
	;;
"snapshot clone")
	p="$(file "$1")"
	q="$(file "$2")"
	[ -f "$p" ] && [ ! -e "$q" ] || exit 1
	printf 'partial\n' > "$q"
	: > "$q.order"
	printf '%s\n' "$1" > "$q.origin"
	fail clone "$2"
	cp "$p" "$q"
	;;
"snapshot create")
	while [ $# -gt 1 ]; do shift; done
	p="$(file "${1%@*}")"
	snap="${1#*@}"
	cp "$p" "$p@$snap"
	printf '%s\n' "$snap" >> "$p.order"
	;;
"snapshot delete")
	while [ $# -gt 1 ]; do shift; done
	p="$(file "${1%@*}")"
	snap="${1#*@}"
	rm -f "$p@$snap"
	if [ -f "$p.order" ]; then
		: > "$p.order.tmp"
		while IFS= read -r entry; do
			[ "$entry" = "$snap" ] || printf '%s\n' "$entry" >> "$p.order.tmp"
		done < "$p.order"
		mv "$p.order.tmp" "$p.order"
	fi
	;;
"dataset delete")
	while [ $# -gt 1 ]; do shift; done
	fail delete "$1"
	p="$(file "$1")"
	[ -f "$p" ] || exit 1
	rm -f "$p" "$p.order" "$p.origin" "$p.share" "$p@"*
	;;
"dataset update")
	while [ $# -gt 1 ]; do shift; done
	[ -f "$(file "$1")" ] || exit 1
	fail update "$1"
	;;
"share delete"|"share create")
	while [ $# -gt 1 ]; do shift; done
	p="$(file "$1")"
	if [ "$verb" = "share delete" ]; then
		fail share-delete "$1"
		rm -f "$p.share"
		fail share-delete-after "$1"
	else
		[ -f "$p" ] || exit 1
		fail share-create "$1"
		printf 'shared\n' > "$p.share"
	fi
	;;
"replication start")
	regex=""
	retention=false
	while [ $# -gt 2 ]; do
		case "$1" in
			--name-regex) regex="$2"; shift 2 ;;
			--retention-policy=source) retention=true; shift ;;
			*) shift ;;
		esac
	done
	p="$(file "$1")"
	q="$(file "$2")"
	[ -f "$p" ] || exit 1
	if [ "$retention" = true ]; then
		# External source retention removes selected snapshots missing from the source.
		for snapshot in "$q@snapshot-"*; do
			[ -f "$snapshot" ] || continue
			[ -f "$p${snapshot#"$q"}" ] || rm -f "$snapshot"
		done
	fi

	printf 'partial\n' > "$q"
	: > "$q.order"
	# External replication is represented by head and regex-selected snapshot copying.
	while IFS= read -r snap; do
		if printf '%s\n' "$snap" | grep -Eqx "$regex"; then
			cp "$p@$snap" "$q@$snap"
			printf '%s\n' "$snap" >> "$q.order"
		fi
	done < "$p.order"
	fail replicate "$2"
	cp "$p" "$q"
	;;
*) unexpected ;;
esac
`

type issue536Logger struct {
	logger.Logger
	messages []string
	contexts []logger.Ctx
}

func (l *issue536Logger) Warn(message string, contexts ...logger.Ctx) {
	l.messages = append(l.messages, message)
	l.contexts = append(l.contexts, contexts...)
}

// issue536MountlessDriver bypasses host mounts after the companion's appliance copy.
type issue536MountlessDriver struct {
	Driver
	mounted   []ContentType
	unmounted []ContentType
}

func (d *issue536MountlessDriver) MountVolume(vol Volume, _ *operations.Operation) error {
	d.mounted = append(d.mounted, vol.contentType)
	return nil
}

func (d *issue536MountlessDriver) UnmountVolume(vol Volume, _ bool, _ *operations.Operation) (bool, error) {
	d.unmounted = append(d.unmounted, vol.contentType)
	return false, nil
}

type issue536Fixture struct {
	t           *testing.T
	d           *truenas
	vol         Volume
	src         Volume
	dir         string
	log         *issue536Logger
	recorded    map[string]int64
	lookupError string
	lookups     []string
}

func issue536Setup(t *testing.T, kind string) *issue536Fixture {
	t.Helper()
	t.Setenv("INCUS_DIR", t.TempDir())
	dir := t.TempDir()
	t.Setenv("ISSUE536_DIR", dir)
	bin := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(bin, "truenas_incus_ctl"), []byte(issue536Tool), 0o700))
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	for _, name := range []string{"custom", "custom-snapshots", "virtual-machines", "virtual-machines-snapshots"} {
		require.NoError(t, os.MkdirAll(filepath.Join(GetPoolMountPath("issue536"), name), 0o711))
	}

	for _, name := range []string{"custom", "virtual-machines"} {
		require.NoError(t, os.MkdirAll(filepath.Join(dir, "ds", name), 0o700))
	}

	d := &truenas{}
	d.name = "issue536"
	d.config = map[string]string{"truenas.dataset": "tank/incus"}
	d.state = &state.State{ShutdownCtx: context.Background()}
	log := &issue536Logger{Logger: logger.Log}
	d.logger = log
	volType := VolumeTypeCustom
	contentType := ContentTypeBlock
	config := map[string]string{}
	if kind == "fs" {
		contentType = ContentTypeFS
	}

	if kind == "vm" {
		volType = VolumeTypeVM
		config["size.state"] = "0"
	}

	f := &issue536Fixture{t: t, d: d, dir: dir, log: log}
	f.vol = NewVolume(d, d.name, volType, contentType, "default_vol", config, nil)
	f.src = NewVolume(d, d.name, volType, contentType, "default_src", map[string]string{"size.state": "0"}, nil)
	f.recorded = map[string]int64{}
	d.getVolID = func(volType VolumeType, name string) (int64, error) {
		require.Equal(t, f.vol.volType, volType)
		f.lookups = append(f.lookups, name)
		if name == f.lookupError {
			return -1, api.StatusErrorf(http.StatusServiceUnavailable, "issue536 lookup failure")
		}

		id, exists := f.recorded[name]
		if exists {
			return id, nil
		}

		return -1, api.StatusErrorf(http.StatusNotFound, "Storage volume not found")
	}

	for _, vol := range issue536Components(f.vol) {
		f.seed(vol, "old\n")
	}

	for _, vol := range issue536Components(f.src) {
		f.seed(vol, "new\n")
	}

	t.Cleanup(func() {
		require.NoFileExists(t, filepath.Join(dir, "unexpected"))
	})
	return f
}

func issue536Components(vol Volume) []Volume {
	volumes := []Volume{vol}
	if vol.IsVMBlock() {
		volumes = append(volumes, vol.NewVMBlockFilesystemVolume())
	}

	return volumes
}

func (f *issue536Fixture) file(dataset string) string {
	return filepath.Join(f.dir, "ds", strings.TrimPrefix(dataset, "tank/incus/"))
}

func (f *issue536Fixture) write(path string, value string) {
	f.t.Helper()
	require.NoError(f.t, os.WriteFile(path, []byte(value), 0o600))
}

func (f *issue536Fixture) read(path string) string {
	f.t.Helper()
	data, err := os.ReadFile(path)
	require.NoError(f.t, err)
	return string(data)
}

func (f *issue536Fixture) seed(vol Volume, data string) {
	f.t.Helper()
	p := f.file(f.d.dataset(vol, false))
	f.write(p, data)
	f.write(p+".order", "")
	f.write(p+".share", "shared\n")
	if vol.contentType == ContentTypeFS {
		require.NoError(f.t, vol.EnsureMountPath(false))
	}
}

func (f *issue536Fixture) snapshot(vol Volume, name string) Volume {
	f.t.Helper()
	var result Volume
	for _, part := range issue536Components(vol) {
		snap, err := part.NewSnapshot(name)
		require.NoError(f.t, err)
		p := f.file(f.d.dataset(part, false))
		f.write(f.file(f.d.dataset(snap, false)), f.read(p))
		f.write(p+".order", f.read(p+".order")+"snapshot-"+name+"\n")
		if part.contentType == vol.contentType {
			result = snap
		}
	}

	return result
}

func (f *issue536Fixture) fail(verb string, dataset string) {
	f.t.Helper()
	f.write(filepath.Join(f.dir, "fail-"+verb), dataset)
}

func (f *issue536Fixture) checkOld() {
	f.t.Helper()
	for _, vol := range issue536Components(f.vol) {
		p := f.file(f.d.dataset(vol, false))
		require.Equal(f.t, "old\n", f.read(p))
		require.Equal(f.t, "shared\n", f.read(p+".share"))
		if vol.contentType == ContentTypeFS {
			require.DirExists(f.t, vol.MountPath())
		}
	}

	matches, err := filepath.Glob(filepath.Join(f.dir, "ds", "*", "*.incustmp*"))
	require.NoError(f.t, err)
	require.Empty(f.t, matches)
}

func (f *issue536Fixture) inventory() map[string]string {
	f.t.Helper()
	result := map[string]string{}
	err := filepath.WalkDir(filepath.Join(f.dir, "ds"), func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}

		if !entry.IsDir() {
			result[path] = f.read(path)
		}

		return nil
	})
	require.NoError(f.t, err)
	return result
}

func (f *issue536Fixture) calls() []string {
	f.t.Helper()
	return strings.Split(strings.TrimSpace(f.read(filepath.Join(f.dir, "log"))), "\n")
}

func (f *issue536Fixture) onlyReads() {
	f.t.Helper()
	for _, call := range f.calls() {
		require.True(f.t, strings.HasPrefix(call, "list --no-headers -r -o name -t snapshot "), call)
	}
}

func TestIssue536Preflight(t *testing.T) {
	rows := []struct {
		name     string
		kind     string
		source   string
		target   string
		snapshot bool
		failSide string
	}{
		{"C", "block", "", "own2 own1", false, ""},
		{"A/block", "block", "s0", "own2 own1", true, ""},
		{"A/fs", "fs", "s0", "own2 own1", true, ""},
		{"A/vm", "vm", "s0", "own2 own1", true, ""},
		{"H", "block", "s0", "s0 own2 own1", false, ""},
		{"snapshot/target-error", "block", "s0", "", true, "target"},
		{"ordinary/target-error", "block", "", "", false, "target"},
		{"ordinary/source-error", "block", "", "", false, "source"},
	}

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			f := issue536Setup(t, row.kind)
			for _, name := range strings.Fields(row.source) {
				f.snapshot(f.src, name)
			}

			for _, name := range strings.Fields(row.target) {
				snap := f.snapshot(f.vol, name)
				f.recorded[snap.Name()] = int64(len(f.recorded) + 1)
			}

			source := f.src
			if row.snapshot {
				var err error
				source, err = f.src.NewSnapshot("s0")
				require.NoError(t, err)
			}

			f.fail("clone", "*")
			if row.failSide != "" {
				dataset := f.d.dataset(f.vol, false)
				if row.failSide == "source" {
					dataset = f.d.dataset(f.src, false)
				}

				f.fail("list", dataset)
			}

			before := f.inventory()
			err := f.d.RefreshVolume(f.vol, source, nil, false, nil)
			if row.failSide == "" {
				require.EqualError(t, err, fmt.Sprintf("Cannot refresh volume %q without snapshot transfer: target snapshot %q is absent from the source", f.vol.Name(), "own2"))
			} else {
				require.ErrorContains(t, err, "Failed to get "+row.failSide+" snapshots: ")
				require.ErrorContains(t, err, "issue536 list failure")
			}

			require.Equal(t, before, f.inventory())
			f.onlyReads()
			if row.snapshot || row.failSide == "target" {
				require.Len(t, f.calls(), 1)
			} else {
				require.Len(t, f.calls(), 2)
			}
		})
	}
}

func TestIssue536CopyFailures(t *testing.T) {
	rows := []struct {
		name     string
		kind     string
		source   string
		failure  string
		transfer bool
	}{
		{"D", "block", "", "clone", false},
		{"F", "block", "s0", "clone", false},
		{"B", "block", "snapshot", "clone", false},
		{"late/update", "block", "", "update", false},
		{"late/share", "block", "", "share-create", false},
		{"late/quota", "block", "", "volsize", false},
		{"fs", "fs", "", "clone", false},
		{"vm", "vm", "", "clone", false},
		{"E", "block", "s0", "replicate", true},
	}

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			f := issue536Setup(t, row.kind)
			source := f.src
			var snapshots []Volume
			if row.source != "" {
				snap := f.snapshot(f.src, "s0")
				if row.source == "snapshot" {
					source = snap
				}

				if row.transfer {
					snapshots = []Volume{snap}
				}
			}

			if row.failure == "volsize" {
				f.vol.config["size"] = "2MiB"
			}

			parts := issue536Components(f.vol)
			dataset := f.d.dataset(parts[len(parts)-1], false)
			f.fail(row.failure, dataset)
			before := f.inventory()
			err := f.d.RefreshVolume(f.vol, source, snapshots, false, nil)
			require.ErrorContains(t, err, "issue536 "+row.failure+" failure")
			require.NoFileExists(t, filepath.Join(f.dir, "fail-"+row.failure))
			f.checkOld()
			require.Equal(t, before, f.inventory())
			require.Empty(t, f.log.messages)
			cleanup, restore := -1, -1
			for i, call := range f.calls() {
				if call == "dataset delete -r "+dataset {
					cleanup = i
				}

				if strings.HasPrefix(call, "dataset rename ") && strings.HasSuffix(call, " "+dataset) {
					restore = i
				}
			}

			require.GreaterOrEqual(t, cleanup, 0)
			require.Greater(t, restore, cleanup)
		})
	}
}

func TestIssue536StorageOnlySnapshots(t *testing.T) {
	rows := []struct {
		name        string
		common      bool
		lookupError bool
	}{
		{"recorded-common", true, false},
		{"no-common", false, false},
		{"lookup-error", true, true},
	}

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			f := issue536Setup(t, "block")
			snapshots := []Volume{f.snapshot(f.src, "s0"), f.snapshot(f.src, "s1")}
			if row.common {
				common := f.snapshot(f.vol, "s0")
				f.recorded[common.Name()] = 1
			}

			orphan := f.snapshot(f.vol, "old")
			if row.lookupError {
				f.lookupError = orphan.Name()
			}

			before := f.inventory()
			err := f.d.RefreshVolume(f.vol, f.src, snapshots, false, nil)
			require.Equal(t, []string{orphan.Name()}, f.lookups)
			if row.lookupError {
				require.ErrorContains(t, err, `Failed checking target snapshot "old": `)
				require.ErrorContains(t, err, "issue536 lookup failure")
				require.Equal(t, before, f.inventory())
				f.onlyReads()
				return
			}

			require.NoError(t, err)
			dataset := f.d.dataset(f.vol, false)
			p := f.file(dataset)
			require.Equal(t, "new\n", f.read(p))
			require.Equal(t, "shared\n", f.read(p+".share"))
			require.NoFileExists(t, p+"@snapshot-old")
			require.Equal(t, "snapshot-s0\nsnapshot-s1\n", f.read(p+".order"))
			for _, name := range []string{"s0", "s1"} {
				require.Equal(t, "new\n", f.read(p+"@snapshot-"+name))
			}

			calls := strings.Join(f.calls(), "\n") + "\n"
			require.Contains(t, calls, "replication start ")
			if row.common {
				require.Contains(t, calls, " --retention-policy=source ")
				require.Contains(t, calls, " --allow-from-scratch=false ")
				require.NotContains(t, calls, "dataset rename ")
			} else {
				require.NotContains(t, calls, "--retention-policy=")
				require.NotContains(t, calls, "--allow-from-scratch=")
				aside := ""
				for _, call := range f.calls() {
					if strings.HasPrefix(call, "dataset rename "+dataset+" ") {
						aside = strings.Fields(call)[3]
					}
				}

				require.NotEmpty(t, aside)
				require.Contains(t, calls, "dataset delete -r "+aside+"\n")
			}

			asides, err := filepath.Glob(filepath.Join(f.dir, "ds", "*", "*.incustmp*"))
			require.NoError(t, err)
			require.Empty(t, asides)
			require.Empty(t, f.log.messages)
		})
	}
}

func TestIssue536ReplaceRecovery(t *testing.T) {
	for _, mode := range []string{"vm-block", "retry", "full-copy"} {
		t.Run(mode, func(t *testing.T) {
			kind := "block"
			if mode == "vm-block" {
				kind = "vm"
			}

			f := issue536Setup(t, kind)
			f.snapshot(f.vol, "old")
			mounts := &issue536MountlessDriver{Driver: f.d}
			if mode == "vm-block" {
				f.vol.driver = mounts
			}

			failure := "clone"
			if mode == "full-copy" {
				f.d.config["truenas.clone_copy"] = "false"
				f.snapshot(f.src, "s0")
				failure = "replicate"
			}

			dataset := f.d.dataset(f.vol, false)
			f.fail(failure, dataset)
			before := f.inventory()
			err := f.d.RefreshVolume(f.vol, f.src, nil, false, nil)
			require.ErrorContains(t, err, "issue536 "+failure+" failure")
			require.NoFileExists(t, filepath.Join(f.dir, "fail-"+failure))
			f.checkOld()
			require.Equal(t, before, f.inventory())
			require.Empty(t, f.log.messages)
			firstRestore := -1
			cleanup := map[string]int{}
			blockClone, companionShare := -1, -1
			fsDataset := ""
			if mode == "vm-block" {
				fsDataset = f.d.dataset(f.vol.NewVMBlockFilesystemVolume(), false)
			}

			for i, call := range f.calls() {
				parts := strings.Fields(call)
				if strings.HasPrefix(call, "dataset delete -r ") {
					cleanup[parts[len(parts)-1]] = i
				}

				if firstRestore < 0 && strings.HasPrefix(call, "dataset rename ") && strings.Contains(parts[2], ".incustmp") {
					firstRestore = i
				}

				if strings.HasPrefix(call, "snapshot clone ") && strings.HasSuffix(call, " "+dataset) {
					blockClone = i
				}

				if companionShare < 0 && call == "share iscsi create --target-prefix=incus "+fsDataset {
					companionShare = i
				}
			}

			require.GreaterOrEqual(t, firstRestore, 0)
			for _, part := range issue536Components(f.vol) {
				i, exists := cleanup[f.d.dataset(part, false)]
				require.True(t, exists)
				require.Less(t, i, firstRestore)
			}

			switch mode {
			case "vm-block":
				require.Equal(t, []ContentType{ContentTypeFS}, mounts.mounted)
				require.Equal(t, []ContentType{ContentTypeFS}, mounts.unmounted)
				require.GreaterOrEqual(t, companionShare, 0)
				require.Greater(t, blockClone, companionShare)
			case "retry":
				f.lookups = nil
				err = f.d.RefreshVolume(f.vol, f.src, nil, false, nil)
				require.NoError(t, err)
				require.Equal(t, "new\n", f.read(f.file(dataset)))
				require.Equal(t, "shared\n", f.read(f.file(dataset)+".share"))
				require.NoFileExists(t, f.file(dataset)+"@snapshot-old")
				asides, err := filepath.Glob(filepath.Join(f.dir, "ds", "*", "*.incustmp*"))
				require.NoError(t, err)
				require.Empty(t, asides)
				require.Equal(t, []string{f.vol.Name() + "/old"}, f.lookups)
				require.Empty(t, f.log.messages)
			case "full-copy":
				calls := strings.Join(f.calls(), "\n")
				require.Contains(t, calls, "replication start ")
				require.NotContains(t, calls, "snapshot clone ")
				require.NotContains(t, calls, "--allow-from-scratch=")
			}
		})
	}
}

func TestIssue536Preparation(t *testing.T) {
	for _, kind := range []string{"block", "vm"} {
		for _, failure := range []string{"rename", "rename-after", "share-delete", "share-delete-after"} {
			t.Run(kind+"/"+failure, func(t *testing.T) {
				f := issue536Setup(t, kind)
				parts := issue536Components(f.vol)
				dataset := f.d.dataset(parts[len(parts)-1], false)
				f.fail(failure, dataset)
				f.fail("clone", "*")
				before := f.inventory()
				err := f.d.RefreshVolume(f.vol, f.src, nil, false, nil)
				require.ErrorContains(t, err, "issue536 "+failure+" failure")
				require.NoFileExists(t, filepath.Join(f.dir, "fail-"+failure))
				f.checkOld()
				require.Equal(t, before, f.inventory())
				calls := strings.Join(f.calls(), "\n")
				require.NotContains(t, calls, "snapshot create ")
				require.NotContains(t, calls, "snapshot clone ")
				require.NotContains(t, calls, "replication start ")
				require.Contains(t, calls, "share iscsi create --target-prefix=incus "+dataset)
				require.Empty(t, f.log.messages)
			})
		}
	}
}

func TestIssue536ReplacementSuccess(t *testing.T) {
	rows := []struct {
		name          string
		snapshots     bool
		retireFailure bool
		checkOrder    bool
	}{
		{"head-control", false, false, false},
		{"retirement", false, false, true},
		{"retirement-error", false, true, true},
		{"E", true, false, true},
	}

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			f := issue536Setup(t, "block")
			var snapshots []Volume
			if row.snapshots {
				snapshots = []Volume{f.snapshot(f.src, "s0")}
			}

			if row.retireFailure {
				f.fail("delete", "*.incustmp")
			}

			err := f.d.RefreshVolume(f.vol, f.src, snapshots, false, nil)
			require.NoError(t, err)
			dataset := f.d.dataset(f.vol, false)
			p := f.file(dataset)
			require.Equal(t, "new\n", f.read(p))
			require.Equal(t, "shared\n", f.read(p+".share"))
			if row.snapshots {
				require.Equal(t, "new\n", f.read(p+"@snapshot-s0"))
				require.Contains(t, strings.Join(f.calls(), "\n"), "replication start ")
			}

			if !row.checkOrder {
				return
			}

			aside := ""
			shared, deleted := -1, -1
			for i, call := range f.calls() {
				if strings.HasPrefix(call, "dataset rename "+dataset+" ") {
					aside = strings.Fields(call)[3]
				}

				if call == "share iscsi create --target-prefix=incus "+dataset {
					shared = i
				}

				if strings.HasPrefix(call, "dataset delete -r ") && strings.Contains(call, ".incustmp") {
					deleted = i
				}
			}

			require.NotEmpty(t, aside)
			require.Equal(t, 1, strings.Count(strings.Join(f.calls(), "\n")+"\n", "dataset delete -r "+aside+"\n"))
			require.GreaterOrEqual(t, shared, 0)
			require.Greater(t, deleted, shared)
			if row.retireFailure {
				require.Equal(t, "old\n", f.read(f.file(aside)))
				require.Equal(t, []string{"Failed deleting TrueNAS volume moved aside"}, f.log.messages)
				require.Len(t, f.log.contexts, 1)
				require.Equal(t, dataset, f.log.contexts[0]["dataset"])
				require.Equal(t, aside, f.log.contexts[0]["aside"])
				require.NotNil(t, f.log.contexts[0]["err"])
				require.NoFileExists(t, filepath.Join(f.dir, "fail-delete"))
			} else {
				require.NoFileExists(t, f.file(aside))
				require.Empty(t, f.log.messages)
			}
		})
	}
}

func TestIssue536Replication(t *testing.T) {
	for _, mode := range []string{"incremental-control", "refresh-flags", "copy-control"} {
		t.Run(mode, func(t *testing.T) {
			f := issue536Setup(t, "block")
			snap := f.snapshot(f.src, "s0")
			snapshots := []Volume{snap, f.snapshot(f.src, "s1")}
			if mode != "copy-control" {
				f.snapshot(f.vol, "s0")
			} else {
				p := f.file(f.d.dataset(f.vol, false))
				for _, suffix := range []string{"", ".order", ".share"} {
					require.NoError(t, os.Remove(p+suffix))
				}
			}

			var err error
			if mode == "copy-control" {
				err = f.d.CreateVolumeFromCopy(f.vol, f.src, true, false, nil)
			} else {
				err = f.d.RefreshVolume(f.vol, f.src, snapshots, false, nil)
			}

			require.NoError(t, err)
			dataset := f.d.dataset(f.vol, false)
			require.Equal(t, "new\n", f.read(f.file(dataset)))
			replications := []string{}
			for _, call := range f.calls() {
				if strings.HasPrefix(call, "replication start ") {
					replications = append(replications, call)
				}

				require.False(t, strings.HasPrefix(call, "dataset rename "), call)
				require.False(t, strings.HasPrefix(call, "snapshot clone "), call)
			}

			require.Len(t, replications, 1)
			require.Regexp(t, ` --name-regex \^\(snapshot-s0\|snapshot-s1\|copy-[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\)\$ `, replications[0])
			switch mode {
			case "refresh-flags":
				require.Contains(t, replications[0], " --retention-policy=source ")
				require.Contains(t, replications[0], " --allow-from-scratch=false ")
			case "copy-control":
				require.NotContains(t, replications[0], "--retention-policy=")
				require.NotContains(t, replications[0], "--allow-from-scratch=")
			}
		})
	}
}
