//go:build linux && cgo && !agent

package drivers

import (
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/migration"
	localMigration "github.com/lxc/incus/v7/internal/server/migration"
)

func issue535Setup(t *testing.T, kind string) *issue531Fixture {
	t.Helper()
	f := issue533Setup(t, kind)
	zfsPath, err := exec.LookPath("zfs")
	require.NoError(t, err)
	data, err := os.ReadFile(zfsPath)
	require.NoError(t, err)
	script := string(data)
	replacements := []struct {
		old string
		new string
	}{
		{
			old: "verb=\"$1\"\n",
			new: `issue535_fail_temporary() {
	case "$2" in *@snapshot-????????-*) ;; *) return 0 ;; esac
	marker="$dir/fail-temporary-$1"
	if [ -f "$marker" ] && [ "${2%%@*}" = "$(cat "$marker")" ]; then
		if [ "$1" != destroy ] || [ ! -f "$dir/fail-persistent-destroy" ]; then
			rm -f "$marker"
		fi
		printf 'Issue535 %s failure\n' "$1" >&2
		exit 1
	fi
}

verb="$1"
`,
		},
		{
			old: "\tread -r snap guid < \"$tmp\"\n",
			new: `	if [ -f "$dir/fail-mismatch" ] && [ "$1" = "$(cat "$dir/fail-mismatch")" ]; then
		rm -f "$dir/fail-mismatch" "$tmp"
		echo "does not match incremental source" >&2
		exit 1
	fi
	read -r snap guid < "$tmp"
`,
		},
		{
			old: "\tfail destroy \"$1\"\n",
			new: "\tissue535_fail_temporary destroy \"$1\"\n\tfail destroy \"$1\"\n",
		},
		{
			old: "\tfail rollback \"$1\"\n",
			new: "\tissue535_fail_temporary rollback \"$1\"\n\tfail rollback \"$1\"\n",
		},
	}

	for _, replacement := range replacements {
		require.Equal(t, 1, strings.Count(script, replacement.old))
		script = strings.Replace(script, replacement.old, replacement.new, 1)
	}

	require.NoError(t, os.WriteFile(zfsPath, []byte(script), 0o700))
	return f
}

func TestIssue535TemporarySnapshots(t *testing.T) {
	rows := []struct {
		name    string
		kind    string
		failure string
		wantErr string
	}{
		{name: "snapshot-create-fails", kind: "block", failure: "create", wantErr: "issue533 snapshot failure"},
		{name: "main-mismatch-fallback-fails", kind: "block", failure: "mismatch", wantErr: "issue533 partial copy failure"},
		{name: "main-partial-receive-fails", kind: "block", failure: "receive", wantErr: "issue531 receive failure"},
		{name: "vm-companion-mismatch-fallback-fails", kind: "vm", failure: "vm-mismatch", wantErr: "issue531 get-volmode failure"},
		{name: "temporary-target-rollback-fails", kind: "fs", failure: "rollback", wantErr: "Issue535 rollback failure"},
		{name: "source-companion-delete-fails-once", kind: "vm", failure: "source-companion", wantErr: "Issue535 destroy failure"},
		{name: "target-delete-fails-once", kind: "block", failure: "target", wantErr: "Issue535 destroy failure"},
		{name: "source-delete-stays-failed", kind: "block", failure: "persistent", wantErr: "Issue535 destroy failure"},
		{name: "incremental-success/block", kind: "block"},
		{name: "incremental-success/vm", kind: "vm"},
		{name: "vm-companion-create-fails", kind: "vm", failure: "vm-create", wantErr: "issue533 snapshot failure"},
		{name: "loop-fallback-before-temporary", kind: "block", failure: "loop", wantErr: "issue531 get-volmode failure"},
		{name: "final-quota-fails", kind: "fs", failure: "quota", wantErr: "issue531 set-quota=1048576 failure"},
	}

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			f := issue535Setup(t, row.kind)
			if row.kind == "fs" {
				f.vol.config["size"] = "1MiB"
			}

			src := NewVolume(f.d, "zpool", f.vol.volType, f.vol.contentType, "default_src", f.vol.config, nil)
			sources := []Volume{src}
			if src.IsVMBlock() {
				sources = append(sources, src.NewVMBlockFilesystemVolume())
			}

			targets := f.components()
			for i, target := range targets {
				f.seed(target, "OLD", "OLD")
				f.seed(sources[i], "NEW", "OLD")
				for _, vol := range []Volume{target, sources[i]} {
					require.NoError(t, vol.EnsureMountPath(false))
					snap, err := vol.NewSnapshot("0")
					require.NoError(t, err)
					require.NoError(t, snap.EnsureMountPath(false))
				}
			}

			ds := f.d.dataset(f.vol, false)
			sourceDS := f.d.dataset(src, false)
			var markers []string
			var requested []Volume
			switch row.failure {
			case "create":
				markers = append(markers, f.fail("snapshot-of", sourceDS))
			case "mismatch":
				markers = append(markers, f.fail("mismatch", ds))
				marker := filepath.Join(f.state, "partial-volmode")
				require.NoError(t, os.WriteFile(marker, nil, 0o600))
				markers = append(markers, marker)
			case "receive":
				markers = append(markers, f.fail("receive", ds))
			case "vm-mismatch":
				markers = append(markers, f.fail("mismatch", f.d.dataset(targets[1], false)), f.fail("get-volmode", ds))
			case "rollback":
				markers = append(markers, f.fail("temporary-rollback", ds))
			case "source-companion":
				markers = append(markers, f.fail("temporary-destroy", f.d.dataset(sources[1], false)))
			case "target":
				markers = append(markers, f.fail("temporary-destroy", ds))
			case "persistent":
				markers = append(markers, f.fail("temporary-destroy", sourceDS), f.fail("persistent-destroy", sourceDS))
			case "vm-create":
				markers = append(markers, f.fail("snapshot-of", f.d.dataset(sources[1], false)))
			case "loop":
				snap, err := src.NewSnapshot("0")
				require.NoError(t, err)
				requested = []Volume{snap}
				markers = append(markers, f.fail("mismatch", ds), f.fail("get-volmode", ds))
			case "quota":
				markers = append(markers, f.fail("set-quota=1048576", ds))
			}

			err := f.d.RefreshVolume(f.vol, src, requested, false, nil)
			calls := f.read(filepath.Join(f.state, "log"))
			if row.wantErr == "" {
				require.NoError(t, err, "calls:\n%s", calls)
				f.check("NEW", "OLD")
			} else {
				require.ErrorContains(t, err, row.wantErr, "calls:\n%s", calls)
			}

			attempts := issue533SnapshotAttempts(calls, sourceDS)
			temporary := ""
			if row.failure == "loop" {
				require.Empty(t, attempts)
				require.NotContains(t, calls, "zfs snapshot -r ")
			} else {
				require.Len(t, attempts, 1)
				temporary = strings.TrimPrefix(attempts[0], sourceDS+"@snapshot-")
			}

			if row.failure == "create" || row.failure == "vm-create" {
				require.NotContains(t, calls, "zfs receive ")
			}

			if row.failure == "persistent" {
				require.Len(t, f.log.warnings, 1)
				require.Equal(t, src.Name()+"/"+temporary, f.log.warnings[0]["snapshot"])
				warningErr, ok := f.log.warnings[0]["err"].(error)
				require.True(t, ok)
				require.Error(t, warningErr)
				require.Equal(t, err.Error(), warningErr.Error())
				require.Equal(t, []string{f.file(sourceDS) + "@snapshot-0", f.file(attempts[0])}, issue533Snapshots(t, f, sourceDS))
				require.Equal(t, "g-copy\n"+issue531Data(src, "NEW"), f.read(f.file(attempts[0])))
				require.Equal(t, []string{f.file(ds) + "@snapshot-0"}, issue533Snapshots(t, f, ds))
				require.Equal(t, 2, strings.Count(calls, "zfs destroy -r "+attempts[0]+"\n"))
				require.ErrorContains(t, f.d.CanRestoreVolume(src, "0"), "subsequent snapshot(s)")
				for _, marker := range markers {
					require.FileExists(t, marker)
					require.NoError(t, os.Remove(marker))
				}

				// Retry deletion after removing the persistent fault.
				snap, snapErr := src.NewSnapshot(temporary)
				require.NoError(t, snapErr)
				require.NoError(t, f.d.DeleteVolumeSnapshot(snap, nil))
			} else {
				require.Empty(t, f.log.warnings)
				for _, marker := range markers {
					require.NoFileExists(t, marker)
				}
			}

			for i, target := range targets {
				for _, vol := range []Volume{target, sources[i]} {
					dataset := f.d.dataset(vol, false)
					require.Equal(t, []string{f.file(dataset) + "@snapshot-0"}, issue533Snapshots(t, f, dataset))
					require.Equal(t, "g0\n"+issue531Data(vol, "OLD"), f.read(f.file(dataset)+"@snapshot-0"))
					require.DirExists(t, vol.MountPath())
					entries, readErr := os.ReadDir(GetVolumeSnapshotDir("zpool", vol.volType, vol.name))
					require.NoError(t, readErr)
					require.Len(t, entries, 1)
					require.Equal(t, "0", entries[0].Name())
				}

				wantHead := issue531Data(target, "NEW")
				switch row.failure {
				case "create", "vm-create", "loop":
					wantHead = issue531Data(target, "OLD")
				case "mismatch":
					wantHead = "PARTIAL\n"
				case "vm-mismatch":
					if i == 1 {
						wantHead = issue531Data(target, "OLD")
					}
				}

				require.Equal(t, wantHead, f.read(f.file(f.d.dataset(target, false))))
				require.Equal(t, issue531Data(sources[i], "NEW"), f.read(f.file(f.d.dataset(sources[i], false))))
			}

			if row.kind == "fs" {
				quotaCalls := ""
				for _, property := range []string{"quota", "refquota", "reservation", "refreservation"} {
					quotaCalls += "zfs set " + property + "=none " + ds + "\n"
				}

				quotaCalls += "zfs set quota=1048576 " + ds + "\n"
				require.Contains(t, calls, "zfs set quota=none refquota=none "+ds+"\n")
				require.True(t, strings.HasSuffix(calls, "zfs destroy -r "+ds+"@snapshot-"+temporary+"\n"+quotaCalls), "calls:\n%s", calls)
			}

			if row.name == "incremental-success/block" {
				list := "zfs get -H -r -o name -t snapshot name "
				sourceTemporary := sourceDS + "@snapshot-TEMP"
				targetTemporary := ds + "@snapshot-TEMP"
				want := []string{
					list + ds,
					list + sourceDS,
					list + ds,
					list + ds,
					"zfs rollback " + ds + "@snapshot-0",
					"zfs snapshot -r " + sourceTemporary,
					"zfs get -H -r -o name -t filesystem,volume name " + sourceDS,
					"zfs send -i " + sourceDS + "@snapshot-0 " + sourceTemporary,
					"zfs receive " + ds,
					list + ds,
					list + ds,
					"zfs rollback " + targetTemporary,
					"zfs get -H -o name name " + sourceTemporary,
					"zfs destroy -r " + sourceTemporary,
					"zfs get -H -o name name " + targetTemporary,
					"zfs destroy -r " + targetTemporary,
				}

				normalized := strings.ReplaceAll(calls, "@snapshot-"+temporary, "@snapshot-TEMP")
				require.ElementsMatch(t, want, strings.Split(strings.TrimSpace(normalized), "\n"))
			}

			for _, source := range sources {
				require.NoError(t, f.d.CanRestoreVolume(source, "0"))
			}

			require.Empty(t, f.asides())
			require.NoFileExists(t, filepath.Join(f.state, "unexpected"))
		})
	}
}

func TestIssue537CommonBaseValidation(t *testing.T) {
	rows := []struct {
		name      string
		kind      string
		source    []ZFSDataset
		target    []ZFSDataset
		requested []string
		suffix    []ZFSDataset
		kept      []ZFSDataset
		refused   string
		divergent bool
		retry     bool
	}{
		{
			name:      "divergent-prefix-before-any-delete",
			kind:      "block",
			source:    []ZFSDataset{{Name: "1", GUID: "g1"}, {Name: "2", GUID: "g2"}, {Name: "3", GUID: "g3"}},
			target:    []ZFSDataset{{Name: "1", GUID: "gx"}, {Name: "2", GUID: "g2"}},
			requested: []string{"3"},
			suffix:    []ZFSDataset{{Name: "3", GUID: "g3"}},
			refused:   "1",
			divergent: true,
		},
		{
			name:      "divergent-name-at-common-base",
			kind:      "block",
			source:    []ZFSDataset{{Name: "0", GUID: "g0"}, {Name: "1", GUID: "g1"}},
			target:    []ZFSDataset{{Name: "1", GUID: "gx"}, {Name: "2", GUID: "g1"}},
			requested: []string{"1"},
			refused:   "1",
			divergent: true,
		},
		{
			name:      "requested-older-missing-before-any-delete",
			kind:      "block",
			source:    []ZFSDataset{{Name: "1", GUID: "g1"}, {Name: "2", GUID: "g2"}, {Name: "3", GUID: "g3"}},
			target:    []ZFSDataset{{Name: "2", GUID: "g2"}},
			requested: []string{"1", "3"},
			suffix:    []ZFSDataset{{Name: "3", GUID: "g3"}},
			refused:   "1",
		},
		{
			name:      "requested-name-and-guid-must-match",
			kind:      "block",
			source:    []ZFSDataset{{Name: "0", GUID: "g0"}, {Name: "1", GUID: "g1"}, {Name: "2", GUID: "g2"}},
			target:    []ZFSDataset{{Name: "1", GUID: "g2"}},
			requested: []string{"1"},
			refused:   "1",
		},
		{
			name:      "requested-older-already-kept",
			kind:      "fs",
			source:    []ZFSDataset{{Name: "0", GUID: "g0"}, {Name: "1", GUID: "g1"}, {Name: "2", GUID: "g2"}},
			target:    []ZFSDataset{{Name: "1", GUID: "g1"}},
			requested: []string{"1", "2"},
			suffix:    []ZFSDataset{{Name: "2", GUID: "g2"}},
			kept:      []ZFSDataset{{Name: "0", GUID: "g0"}, {Name: "1", GUID: "g1"}},
			retry:     true,
		},
		{
			name:      "resend-suffix-and-orphan",
			kind:      "block",
			source:    []ZFSDataset{{Name: "1", GUID: "g1"}, {Name: "2", GUID: "g2"}},
			target:    []ZFSDataset{{Name: "1", GUID: "g1"}, {Name: "2", GUID: "gx"}},
			requested: []string{"2"},
			suffix:    []ZFSDataset{{Name: "2", GUID: "g2"}},
			kept:      []ZFSDataset{{Name: "1", GUID: "g1"}},
		},
		{
			name:      "incremental-success-no-extra-commands",
			kind:      "block",
			source:    []ZFSDataset{{Name: "0", GUID: "g0"}, {Name: "1", GUID: "g1"}},
			requested: []string{"1"},
			suffix:    []ZFSDataset{{Name: "1", GUID: "g1"}},
			kept:      []ZFSDataset{{Name: "0", GUID: "g0"}},
		},
	}

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			f := issue535Setup(t, row.kind)
			f.seed(f.vol, "OLD", "OLD")
			ds := f.d.dataset(f.vol, false)
			p := f.file(ds)
			for _, snapshot := range row.target {
				require.NoError(t, os.WriteFile(p+"@snapshot-"+snapshot.Name, []byte(snapshot.GUID+"\n"+issue531Data(f.vol, "OLD")), 0o600))
			}

			beforeSnapshots := issue533Snapshots(t, f, ds)
			before := map[string]string{p: f.read(p)}
			for _, path := range beforeSnapshots {
				before[path] = f.read(path)
			}

			attempts := 1
			marker := ""
			if row.retry {
				attempts++
				marker = f.fail("set-mountpoint=legacy", ds)
			}

			previousCalls := ""
			for attempt := 0; attempt < attempts; attempt++ {
				header, err := json.Marshal(ZFSMetaDataHeader{SnapshotDatasets: row.source})
				require.NoError(t, err)
				var payloads [][]byte
				for _, snapshot := range row.suffix {
					payloads = append(payloads, []byte("snapshot-"+snapshot.Name+" "+snapshot.GUID+"\n"+issue531Data(f.vol, "NEW")))
				}

				payloads = append(payloads, []byte("migration-x gm\n"+issue531Data(f.vol, "NEW")))
				conn := &issue531Conn{frames: append([][]byte{header}, payloads...)}
				args := localMigration.VolumeTargetArgs{
					Name:          f.vol.Name(),
					Refresh:       true,
					MigrationType: localMigration.Type{FSType: migration.MigrationFSType_ZFS, Features: []string{migration.ZFSFeatureMigrationHeader}},
				}

				for _, name := range row.requested {
					args.Snapshots = append(args.Snapshots, &migration.Snapshot{Name: &name})
				}

				err = f.d.CreateVolumeFromMigration(f.vol, conn, args, nil, nil)
				allCalls := f.read(filepath.Join(f.state, "log"))
				calls := strings.TrimPrefix(allCalls, previousCalls)
				previousCalls = allCalls
				require.Empty(t, f.log.warnings)
				require.Empty(t, f.asides())
				require.NoFileExists(t, filepath.Join(f.state, "unexpected"))
				if row.refused != "" {
					want := fmt.Sprintf("Cannot refresh volume %q: requested snapshot %q would not be transferred and is not already present on the target with the source snapshot's name and ZFS GUID", f.vol.Name(), row.refused)
					if row.divergent {
						want = fmt.Sprintf("Cannot refresh volume %q: target snapshot %q differs from the source snapshot of the same name (different ZFS GUID)", f.vol.Name(), row.refused)
					}

					require.EqualError(t, err, want, "calls:\n%s", calls)
					require.Zero(t, conn.writes)
					require.Zero(t, conn.closes)
					require.Empty(t, conn.sent.Bytes())
					require.Equal(t, payloads, conn.frames)
					require.Nil(t, conn.current)
					for _, verb := range []string{"destroy", "rollback", "receive", "rename"} {
						require.NotContains(t, calls, "zfs "+verb+" ")
					}

					require.Equal(t, beforeSnapshots, issue533Snapshots(t, f, ds))
					for path, contents := range before {
						require.Equal(t, contents, f.read(path))
					}

					continue
				}

				failed := row.retry && attempt == 0
				if failed {
					require.ErrorContains(t, err, "issue531 set-mountpoint=legacy failure")
				} else {
					require.NoError(t, err, "calls:\n%s", calls)
				}

				if marker != "" {
					require.NoFileExists(t, marker)
				}

				require.Equal(t, 1, conn.writes)
				require.Equal(t, 1, conn.closes)
				require.Empty(t, conn.frames)
				require.Nil(t, conn.current)
				var reply ZFSMetaDataHeader
				require.NoError(t, json.Unmarshal(conn.sent.Bytes(), &reply))
				require.Equal(t, row.kept, reply.SnapshotDatasets)
				require.Equal(t, issue531Data(f.vol, "NEW"), f.read(p))
				var wantPaths []string
				for _, snapshot := range row.kept {
					path := p + "@snapshot-" + snapshot.Name
					wantPaths = append(wantPaths, path)
					require.Equal(t, before[path], f.read(path))
				}

				if !failed {
					for _, snapshot := range row.suffix {
						path := p + "@snapshot-" + snapshot.Name
						wantPaths = append(wantPaths, path)
						require.Equal(t, snapshot.GUID+"\n"+issue531Data(f.vol, "NEW"), f.read(path))
					}
				}

				require.ElementsMatch(t, wantPaths, issue533Snapshots(t, f, ds))
				if row.name == "resend-suffix-and-orphan" {
					require.Contains(t, calls, "zfs destroy -r "+ds+"@snapshot-0\n")
					require.Contains(t, calls, "zfs destroy -r "+ds+"@snapshot-2\n")
					require.Less(t, strings.Index(calls, "zfs destroy -r "+ds+"@snapshot-2\n"), strings.Index(calls, "zfs receive -F -u "+ds+"@snapshot-2\n"))
				}

				if row.name == "incremental-success-no-extra-commands" {
					list := "zfs get -H -r -o name -t snapshot name " + ds
					want := []string{
						list,
						"zfs get -H -p -r -o name,value -t snapshot guid " + ds,
						list,
						list,
						list,
						"zfs rollback " + ds + "@snapshot-0",
						"zfs receive -F -u " + ds + "@snapshot-1",
						"zfs receive -F -u " + ds,
						"zfs get -H -p -o value type " + ds,
						"zfs get -H -p -o value type " + ds,
						list,
						"zfs destroy -r " + ds + "@migration-x",
					}

					require.ElementsMatch(t, want, strings.Split(strings.TrimSpace(calls), "\n"))
				}
			}
		})
	}
}
