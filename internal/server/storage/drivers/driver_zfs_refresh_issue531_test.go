//go:build linux && cgo && !agent

package drivers

import (
	"bytes"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/migration"
	localMigration "github.com/lxc/incus/v7/internal/server/migration"
	"github.com/lxc/incus/v7/shared/logger"
)

// issue531FakeZFS stores heads and GUID-prefixed snapshot contents as files and logs every call.
const issue531FakeZFS = `#!/bin/sh
set -eu
dir="$ISSUE531_DIR"
echo "zfs $*" >> "$dir/log"
file() {
	printf '%s/ds/%s\n' "$dir" "$(printf '%s' "$1" | tr '/' '%')"
}

fail() {
	marker="$dir/fail-$1"
	if [ -f "$marker" ]; then
		wanted="$(cat "$marker")"
		if [ "$wanted" = "*" ] || [ "$wanted" = "$2" ]; then
			rm -f "$marker"
			printf 'issue531 %s failure\n' "$1" >&2
			exit 1
		fi
	fi
}

verb="$1"
shift
case "$verb" in
get)
	types=""
	while [ $# -gt 2 ]; do
		case "$1" in
			-o|-t|-s)
				if [ "$1" = "-t" ]; then
					types="$2"
				fi
				shift 2
				;;
			*) shift ;;
		esac
	done
	prop="$1"
	ds="$2"
	p="$(file "$ds")"
	[ -e "$p" ] || exit 1
	fail "get-$prop" "$ds"
	if [ "$types" = "snapshot" ]; then
		# The fixtures use snapshot-0 as their common base; migration snapshots are newest.
		for s in "$p@snapshot-"* "$p@copy-"* "$p@migration-"*; do
			[ -e "$s" ] || continue
			name="$(basename "$s" | tr '%' '/')"
			if [ "$prop" = "guid" ]; then
				printf '%s\t%s\n' "$name" "$(head -n1 "$s")"
			else
				printf '%s\n' "$name"
			fi
		done
		exit 0
	fi
	case "$prop" in
		name) echo "$ds" ;;
		type) case "$ds" in *.block|*.iso) echo volume ;; */custom*/*) cat "$dir/custom-type" ;; *) echo filesystem ;; esac ;;
		volsize,volblocksize) printf '1073741824\n8192\n' ;;
		clones|origin|encryptionroot) echo "-" ;;
		*) echo "unexpected get $prop" >> "$dir/unexpected"; exit 1 ;;
	esac
	;;
rename)
	p="$(file "$1")"
	q="$(file "$2")"
	[ -e "$p" ] && [ ! -e "$q" ] || exit 1
	fail rename "$1"
	mv "$p" "$q"
	for s in "$p@"*; do
		[ -e "$s" ] || continue
		mv "$s" "$q${s#"$p"}"
	done
	;;
destroy)
	while [ $# -gt 1 ]; do shift; done
	fail destroy "$1"
	p="$(file "$1")"
	[ -e "$p" ] || exit 1
	rm -f "$p"
	case "$1" in *@*) ;; *) rm -f "$p@"* ;; esac
	;;
receive)
	while [ $# -gt 1 ]; do
		case "$1" in -x|-o) shift 2 ;; *) shift ;; esac
	done
	tmp="$dir/receive.$$"
	cat > "$tmp"
	read -r snap guid < "$tmp"
	case "$1" in *@*) snap="${1#*@}" ;; esac
	p="$(file "${1%%@*}")"
	tail -n +2 "$tmp" > "$p"
	printf '%s\n' "$guid" > "$p@$snap"
	cat "$p" >> "$p@$snap"
	rm -f "$tmp"
	fail receive "$1"
	;;
set)
	property="$1"
	while [ $# -gt 1 ]; do shift; done
	[ -e "$(file "$1")" ] || exit 1
	fail "set-$property" "$1"
	;;
snapshot)
	while [ $# -gt 1 ]; do shift; done
	fail snapshot "$1"
	p="$(file "${1%%@*}")"
	[ -e "$p" ] || exit 1
	printf 'g-copy\n' > "$(file "$1")"
	cat "$p" >> "$(file "$1")"
	;;
clone)
	while [ $# -gt 2 ]; do
		case "$1" in -o) shift 2 ;; *) shift ;; esac
	done
	fail clone "$2"
	[ ! -e "$(file "$2")" ] || exit 1
	tail -n +2 "$(file "$1")" > "$(file "$2")"
	;;
send)
	while [ $# -gt 1 ]; do shift; done
	fail send "$1"
	p="$(file "$1")"
	printf '%s %s\n' "${1#*@}" "$(head -n1 "$p")"
	tail -n +2 "$p"
	;;
rollback)
	fail rollback "$1"
	tail -n +2 "$(file "$1")" > "$(file "${1%%@*}")"
	;;
*)
	echo "unexpected zfs $verb" >> "$dir/unexpected"
	exit 1
	;;
esac
`

// issue531Conn delivers one EOF-delimited frame at a time and records response writes and closes.
type issue531Conn struct {
	frames    [][]byte
	current   *bytes.Reader
	sent      bytes.Buffer
	failWrite bool
	failClose bool
	writes    int
	closes    int
}

func (c *issue531Conn) Read(p []byte) (int, error) {
	if c.current == nil {
		if len(c.frames) == 0 {
			return 0, io.EOF
		}

		c.current = bytes.NewReader(c.frames[0])
		c.frames = c.frames[1:]
	}

	n, err := c.current.Read(p)
	if err == io.EOF {
		c.current = nil
	}

	return n, err
}

func (c *issue531Conn) Write(p []byte) (int, error) {
	c.writes++
	if c.failWrite {
		return 0, io.ErrClosedPipe
	}

	return c.sent.Write(p)
}

func (c *issue531Conn) Close() error {
	c.closes++
	if c.failClose {
		return io.ErrClosedPipe
	}

	return nil
}

type issue531Logger struct {
	logger.Logger
	warnings []logger.Ctx
}

func (l *issue531Logger) Warn(_ string, ctx ...logger.Ctx) {
	l.warnings = append(l.warnings, ctx...)
}

type issue531Fixture struct {
	t     *testing.T
	d     *zfs
	vol   Volume
	state string
	log   *issue531Logger
}

func issue531Setup(t *testing.T, kind string) *issue531Fixture {
	t.Helper()
	t.Setenv("INCUS_DIR", t.TempDir())
	state := t.TempDir()
	t.Setenv("ISSUE531_DIR", state)
	require.NoError(t, os.Mkdir(filepath.Join(state, "ds"), 0o700))
	bin := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(bin, "zfs"), []byte(issue531FakeZFS), 0o700))
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	for _, dir := range []string{"custom", "custom-snapshots", "virtual-machines", "virtual-machines-snapshots"} {
		require.NoError(t, os.MkdirAll(filepath.Join(GetPoolMountPath("zpool"), dir), 0o711))
	}

	d := &zfs{}
	d.name = "zpool"
	d.config = map[string]string{"zfs.pool_name": "tank"}
	log := &issue531Logger{Logger: logger.Log}
	d.logger = log
	contentType := ContentTypeFS
	volType := VolumeTypeCustom
	customType := "filesystem"
	config := map[string]string{}
	if kind == "block" || kind == "zvol" {
		customType = "volume"
	}

	require.NoError(t, os.WriteFile(filepath.Join(state, "custom-type"), []byte(customType+"\n"), 0o600))
	if kind == "block" || kind == "vm" {
		contentType = ContentTypeBlock
	}

	if kind == "vm" {
		volType = VolumeTypeVM
		config["size.state"] = "0"
	}

	if kind == "zvol" {
		config["zfs.block_mode"] = "true"
		config["block.filesystem"] = "ext4"
	}

	vol := NewVolume(d, "zpool", volType, contentType, "default_vol", config, nil)
	return &issue531Fixture{t: t, d: d, vol: vol, state: state, log: log}
}

func (f *issue531Fixture) file(dataset string) string {
	return filepath.Join(f.state, "ds", strings.ReplaceAll(dataset, "/", "%"))
}

func (f *issue531Fixture) components() []Volume {
	vols := []Volume{f.vol}
	if f.vol.IsVMBlock() {
		vols = append(vols, f.vol.NewVMBlockFilesystemVolume())
	}

	return vols
}

func issue531Data(vol Volume, version string) string {
	return version + " " + string(vol.contentType) + "\n"
}

func (f *issue531Fixture) seed(vol Volume, version, snapshot string) {
	f.t.Helper()
	value := issue531Data(vol, version)
	file := f.file(f.d.dataset(vol, false))
	require.NoError(f.t, os.WriteFile(file, []byte(value), 0o600))
	if snapshot != "" {
		require.NoError(f.t, os.WriteFile(file+"@snapshot-0", []byte("g0\n"+issue531Data(vol, snapshot)), 0o600))
	}

	if vol.contentType == ContentTypeFS {
		require.NoError(f.t, vol.EnsureMountPath(false))
	}
}

func (f *issue531Fixture) read(path string) string {
	f.t.Helper()
	data, err := os.ReadFile(path)
	require.NoError(f.t, err)
	return string(data)
}

func (f *issue531Fixture) check(version, snapshot string) {
	f.t.Helper()
	for _, vol := range f.components() {
		p := f.file(f.d.dataset(vol, false))
		require.Equal(f.t, issue531Data(vol, version), f.read(p))
		matches, err := filepath.Glob(p + "@*")
		require.NoError(f.t, err)
		if snapshot == "" {
			require.Empty(f.t, matches)
		} else {
			require.Equal(f.t, []string{p + "@snapshot-0"}, matches)
			require.Equal(f.t, "g0\n"+issue531Data(vol, snapshot), f.read(p+"@snapshot-0"))
		}

		if vol.contentType == ContentTypeFS {
			require.DirExists(f.t, vol.MountPath())
		}
	}
}

func (f *issue531Fixture) fail(verb, target string) string {
	f.t.Helper()
	path := filepath.Join(f.state, "fail-"+verb)
	require.NoError(f.t, os.WriteFile(path, []byte(target), 0o600))
	return path
}

func (f *issue531Fixture) asides() []string {
	f.t.Helper()
	paths, err := filepath.Glob(filepath.Join(f.state, "ds", "*"+tmpVolSuffix+"*"))
	require.NoError(f.t, err)
	return paths
}

func TestIssue531MigrationRefresh(t *testing.T) {
	rows := []struct {
		name    string
		kind    string
		failure string
		retry   bool
		common  bool
		create  bool
	}{
		// Reply writes fail after the fallback has selected a full transfer.
		{name: "m-header-reply-fails/write", kind: "fs", failure: "write"},
		// Closing the response frame also precedes all receives.
		{name: "m-header-reply-fails/close", kind: "fs", failure: "close"},
		// Snapshot receive failure leaves a partial parent to clean up.
		{name: "m-snapshot-receive-fails", kind: "fs", failure: "snapshot"},
		// A failed filesystem head receive must be retryable.
		{name: "m-main-receive-fails/fs", kind: "fs", failure: "main", retry: true},
		// Block content has the same retention requirement.
		{name: "m-main-receive-fails/block", kind: "block", failure: "main", retry: true},
		// Filesystem content on a zvol must also retain its old dataset.
		{name: "m-main-receive-fails/zvol", kind: "zvol", failure: "main"},
		// Finalization is part of the transaction.
		{name: "m-finalization-fails", kind: "fs", failure: "mountpoint"},
		// The companion has completed before the VM block stream fails.
		{name: "m-vm-block-receive-fails", kind: "vm", failure: "main"},
		// A failed first rename must leave the original untouched.
		{name: "staging-rename-fails/first", kind: "fs", failure: "rename"},
		// A failed companion rename must undo the earlier block move.
		{name: "staging-rename-fails/vm-second", kind: "vm", failure: "rename-companion"},
		// Failure to retire the old copy must not fail the completed transfer.
		{name: "retirement-fails-after-success", kind: "fs", failure: "origin"},
		// A complete filesystem transfer keeps its new content.
		{name: "control-m-success/fs", kind: "fs"},
		// A complete block transfer keeps its new content.
		{name: "control-m-success/block", kind: "block"},
		// Success includes both VM components.
		{name: "control-m-success/vm", kind: "vm"},
		// A shared snapshot takes the incremental path.
		{name: "control-m-common-snapshot", kind: "fs", common: true},
		// Creation still removes a partial receive.
		{name: "control-m-creation-fails", kind: "fs", failure: "main", create: true},
	}

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			f := issue531Setup(t, row.kind)
			components := f.components()
			oldSnapshot := ""
			if row.common {
				oldSnapshot = "OLD"
			}

			for _, vol := range components {
				if !row.create {
					f.seed(vol, "OLD", oldSnapshot)
				}
			}

			ds := f.d.dataset(f.vol, false)
			verb := ""
			target := ds
			switch row.failure {
			case "snapshot":
				verb = "receive"
				target += "@snapshot-0"
			case "main":
				verb = "receive"
			case "mountpoint":
				verb = "set-mountpoint=legacy"
			case "rename":
				verb = "rename"
			case "rename-companion":
				verb = "rename"
				target = f.d.dataset(f.vol.NewVMBlockFilesystemVolume(), false)
			case "origin":
				verb = "get-origin"
				target = "*"
			}

			marker := ""
			if verb != "" {
				marker = f.fail(verb, target)
			}

			attempts := 1
			if row.retry {
				attempts++
			}

			for attempt := 0; attempt < attempts; attempt++ {
				header, err := json.Marshal(ZFSMetaDataHeader{SnapshotDatasets: []ZFSDataset{{Name: "0", GUID: "g0"}}})
				require.NoError(t, err)
				conn := &issue531Conn{frames: [][]byte{header}}
				conn.failWrite = attempt == 0 && row.failure == "write"
				conn.failClose = attempt == 0 && row.failure == "close"
				for i := len(components) - 1; i >= 0; i-- {
					data := issue531Data(components[i], "NEW")
					if !row.common {
						conn.frames = append(conn.frames, []byte("snapshot-0 g0\n"+data))
					}

					conn.frames = append(conn.frames, []byte("migration-x gm\n"+data))
				}

				name := "0"
				args := localMigration.VolumeTargetArgs{
					Name:          f.vol.Name(),
					Refresh:       !row.create,
					MigrationType: localMigration.Type{FSType: migration.MigrationFSType_ZFS, Features: []string{migration.ZFSFeatureMigrationHeader}},
					Snapshots:     []*migration.Snapshot{{Name: &name}},
				}

				err = f.d.CreateVolumeFromMigration(f.vol, conn, args, nil, nil)
				calls := f.read(filepath.Join(f.state, "log"))
				failed := attempt == 0 && row.failure != "" && row.failure != "origin"
				if failed {
					require.Error(t, err)
					if verb != "" {
						require.Contains(t, err.Error(), "issue531 "+verb+" failure")
					} else {
						require.ErrorIs(t, err, io.ErrClosedPipe)
					}

					if row.create {
						remaining, readErr := filepath.Glob(f.file(ds) + "*")
						require.NoError(t, readErr)
						require.Empty(t, remaining)
						require.NoDirExists(t, f.vol.MountPath())
					} else {
						f.check("OLD", oldSnapshot)
					}
				} else {
					require.NoError(t, err)
					snapshot := "NEW"
					if row.common {
						snapshot = "OLD"
					}

					f.check("NEW", snapshot)
					require.Empty(t, conn.frames)
				}

				if marker != "" {
					require.NoFileExists(t, marker)
				}

				if row.failure == "write" || row.failure == "close" {
					require.Equal(t, 1, conn.writes)
					wantCloses := 1
					if row.failure == "write" {
						wantCloses = 0
					}

					require.Equal(t, wantCloses, conn.closes)
				}

				if row.failure == "write" || row.failure == "close" || strings.HasPrefix(row.failure, "rename") {
					require.NotContains(t, calls, "zfs receive ")
				}

				if row.common || row.create {
					require.NotContains(t, calls, "zfs rename ")
				}

				if row.common {
					require.NotContains(t, calls, "zfs destroy -r "+ds+"\n")
				}

				asides := f.asides()
				if row.failure == "origin" {
					require.Len(t, asides, 1)
					require.Equal(t, issue531Data(f.vol, "OLD"), f.read(asides[0]))
					aside := strings.ReplaceAll(filepath.Base(asides[0]), "%", "/")
					require.Equal(t, filepath.Dir(ds), filepath.Dir(aside))
					require.Len(t, f.log.warnings, 1)
					require.Equal(t, aside, f.log.warnings[0]["dataset"])
				} else {
					require.Empty(t, asides)
					require.Empty(t, f.log.warnings)
				}

				require.NoFileExists(t, filepath.Join(f.state, "unexpected"))
			}
		})
	}
}

func TestIssue531LocalRefresh(t *testing.T) {
	rows := []struct {
		name           string
		failure        string
		sourceSnapshot bool
		targetSnapshot bool
		snapshotSource bool
		absent         bool
		common         bool
		retry          bool
	}{
		// A source snapshot does not protect a target without snapshots from clone failure.
		{name: "l-target-without-snapshots", failure: "clone", sourceSnapshot: true, retry: true},
		// A source without snapshots must not lose the target head or its snapshot on failure.
		{name: "l-source-without-snapshots", failure: "get-volmode", targetSnapshot: true},
		// A snapshot source with cloning disabled exercises failed local send/receive.
		{name: "l-snapshot-source-receive-fails", failure: "receive", snapshotSource: true},
		// Taking the source copy snapshot can fail before replacement cleanup is registered.
		{name: "l-source-snapshot-command-fails", failure: "snapshot"},
		// An ordinary block copy still succeeds.
		{name: "control-l-block-success"},
		// Common snapshots retain the incremental refresh path.
		{name: "control-l-common-snapshot", sourceSnapshot: true, targetSnapshot: true, common: true},
		// A snapshot source can still populate an absent target.
		{name: "control-l-snapshot-source-absent-target", snapshotSource: true, absent: true},
	}

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			f := issue531Setup(t, "block")
			oldSnapshot := ""
			if row.targetSnapshot {
				oldSnapshot = "OLD"
			}

			if !row.absent {
				f.seed(f.vol, "OLD", oldSnapshot)
			}

			src := NewVolume(f.d, "zpool", VolumeTypeCustom, ContentTypeBlock, "default_src", map[string]string{}, nil)
			sourceSnapshot := ""
			if row.sourceSnapshot || row.snapshotSource {
				sourceSnapshot = "NEW"
			}

			if row.common {
				sourceSnapshot = "OLD"
			}

			f.seed(src, "NEW", sourceSnapshot)
			if row.snapshotSource {
				var err error
				src, err = src.NewSnapshot("0")
				require.NoError(t, err)
				f.d.config["zfs.clone_copy"] = "false"
			}

			marker := ""
			if row.failure != "" {
				target := f.d.dataset(f.vol, false)
				if row.failure == "snapshot" {
					target = "*"
				}

				marker = f.fail(row.failure, target)
			}

			attempts := 1
			if row.retry {
				attempts++
			}

			for attempt := 0; attempt < attempts; attempt++ {
				err := f.d.RefreshVolume(f.vol, src, nil, false, nil)
				if attempt == 0 && row.failure != "" {
					require.Error(t, err)
					require.Contains(t, err.Error(), "issue531 "+row.failure+" failure")
					f.check("OLD", oldSnapshot)
				} else {
					require.NoError(t, err)
					snapshot := ""
					if row.common {
						snapshot = "OLD"
					}

					f.check("NEW", snapshot)
				}

				calls := f.read(filepath.Join(f.state, "log"))
				if row.common {
					require.NotContains(t, calls, "zfs rename ")
					require.NotContains(t, calls, "zfs destroy -r "+f.d.dataset(f.vol, false)+"\n")
				}

				if marker != "" {
					require.NoFileExists(t, marker)
				}

				require.Empty(t, f.asides())
				require.Empty(t, f.log.warnings)
				require.NoFileExists(t, filepath.Join(f.state, "unexpected"))
			}
		})
	}
}
