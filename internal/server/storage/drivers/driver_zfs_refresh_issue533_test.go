//go:build linux && cgo && !agent

package drivers

import (
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/migration"
	localMigration "github.com/lxc/incus/v7/internal/server/migration"
	"github.com/lxc/incus/v7/internal/server/state"
)

// issue533Setup installs the issue-531 fake zfs with a partial-copy marker for volmode and a property file for limits.
func issue533Setup(t *testing.T, kind string) *issue531Fixture {
	t.Helper()
	f := issue531Setup(t, kind)
	zfsPath, err := exec.LookPath("zfs")
	require.NoError(t, err)

	script := strings.Replace(issue531FakeZFS, "\tfail \"get-$prop\" \"$ds\"\n", `	if [ -f "$dir/active-devices" ]; then
		case "$prop" in
			volmode) echo dev; exit 0 ;;
			snapdev) echo visible; exit 0 ;;
		esac
	fi
	fail "get-$prop" "$ds"
	if [ "$prop" = "volmode" ] && [ -f "$dir/partial-volmode" ]; then
		rm -f "$dir/partial-volmode"
		printf 'PARTIAL\n' > "$p"
		echo "issue533 partial copy failure" >&2
		exit 1
	fi
	if [ "$prop" = "quota,refquota,reservation,refreservation" ]; then
		cat "$dir/props"
		exit 0
	fi
`, 1)
	script = strings.Replace(script, "\tfail snapshot \"$1\"\n", `	fail snapshot "$1"
	if [ -f "$dir/fail-snapshot-of" ] && [ "${1%%@*}" = "$(cat "$dir/fail-snapshot-of")" ]; then
		rm -f "$dir/fail-snapshot-of"
		echo "issue533 snapshot failure" >&2
		exit 1
	fi
`, 1)
	require.Equal(t, 2, strings.Count(script, "issue533 "))
	require.NoError(t, os.WriteFile(zfsPath, []byte(script), 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(filepath.Dir(zfsPath), "fsfreeze"), []byte("#!/bin/sh\nset -eu\necho \"fsfreeze $*\" >> \"$ISSUE531_DIR/log\"\n"), 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(f.state, "props"), []byte("quota\t0\nrefquota\t0\nreservation\t0\nrefreservation\t0\n"), 0o600))
	return f
}

// issue533Snapshots returns the snapshot files left for a dataset.
func issue533Snapshots(t *testing.T, f *issue531Fixture, dataset string) []string {
	t.Helper()
	matches, err := filepath.Glob(f.file(dataset) + "@*")
	require.NoError(t, err)
	return matches
}

// issue533SnapshotAttempts returns the snapshot datasets named by creation attempts.
func issue533SnapshotAttempts(calls string, dataset string) []string {
	var snapshots []string
	prefix := "zfs snapshot -r " + dataset + "@snapshot-"
	for _, call := range strings.Split(calls, "\n") {
		if strings.HasPrefix(call, prefix) {
			snapshots = append(snapshots, strings.TrimPrefix(call, "zfs snapshot -r "))
		}
	}

	return snapshots
}

func TestIssue533RefreshKeepsTargetSnapshots(t *testing.T) {
	rows := []struct {
		name           string
		kind           string
		snapshotSource bool
		lookupSource   bool
		sourceFailure  bool
		mountedSource  bool
	}{
		// A volume-only refresh from a source without snapshots must keep the target's snapshot.
		{name: "keep-block", kind: "block"},
		// Both VM components keep their snapshots and contents.
		{name: "keep-vm", kind: "vm"},
		// A snapshot source must not bypass the target's snapshots.
		{name: "keep-snapshot-source", kind: "block", snapshotSource: true},
		// A filesystem gets its limits lifted for the copy and put back after the failure.
		{name: "keep-fs-limits-restored", kind: "fs"},
		// The copy reads a temporary snapshot of a live source.
		{name: "copy-source-snapshot", kind: "block", lookupSource: true},
		// An existing source snapshot is used without creating another one.
		{name: "copy-existing-source-snapshot", kind: "block", snapshotSource: true, lookupSource: true},
		// A failed source snapshot creation is cleaned up before target recovery.
		{name: "source-snapshot-creation-fails", kind: "block", sourceFailure: true},
		// A mounted block-backed source is frozen only while its snapshot is taken.
		{name: "freeze-mounted-source", kind: "zvol", mountedSource: true},
		// A failed source snapshot still unfreezes its mounted filesystem.
		{name: "unfreeze-after-source-snapshot-failure", kind: "zvol", sourceFailure: true, mountedSource: true},
	}

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			f := issue533Setup(t, row.kind)
			components := f.components()
			for _, vol := range components {
				f.seed(vol, "OLD", "OLD")
			}

			src := NewVolume(f.d, "zpool", f.vol.volType, f.vol.contentType, "default_src", f.vol.config, nil)
			srcComponents := []Volume{src}
			if src.IsVMBlock() {
				srcComponents = append(srcComponents, src.NewVMBlockFilesystemVolume())
			}

			sourceSnapshot := ""
			if row.snapshotSource {
				sourceSnapshot = "NEW"
			}

			for _, vol := range srcComponents {
				f.seed(vol, "NEW", sourceSnapshot)
			}

			sourcePath := srcComponents[0].MountPath()
			if row.mountedSource {
				require.NoError(t, os.Remove(sourcePath))
				require.NoError(t, os.Symlink("/proc", sourcePath))
			}

			if row.snapshotSource {
				var err error
				src, err = src.NewSnapshot("0")
				require.NoError(t, err)
			}

			ds := f.d.dataset(f.vol, false)
			sourceDataset := f.d.dataset(srcComponents[0], false)
			if row.lookupSource {
				shutdownCtx, cancel := context.WithCancel(context.Background())
				cancel()
				f.d.state = &state.State{ShutdownCtx: shutdownCtx}
				require.NoError(t, os.WriteFile(filepath.Join(f.state, "active-devices"), nil, 0o600))
			} else if row.sourceFailure {
				f.fail("snapshot-of", sourceDataset)
			} else if row.kind == "fs" {
				// The copy's first step on a filesystem fails, before any real mount.
				f.fail("set-mountpoint=legacy", ds)
			} else {
				// The copy writes part of the block head and then fails.
				require.NoError(t, os.WriteFile(filepath.Join(f.state, "partial-volmode"), nil, 0o600))
			}

			err := f.d.RefreshVolume(f.vol, src, nil, false, nil)
			calls := f.read(filepath.Join(f.state, "log"))
			require.Error(t, err, "calls:\n%s", calls)

			// The head and the snapshot of every component are as before.
			f.check("OLD", "OLD")

			// Each failure identifies the stage reached by the refresh.
			if row.sourceFailure {
				require.ErrorContains(t, err, "issue533 snapshot failure")
				require.NoFileExists(t, filepath.Join(f.state, "fail-snapshot-of"))
				require.NotContains(t, calls, "zfs get -H -p -o value volmode "+ds+"\n")
			} else if row.lookupSource {
				copyDataset := f.d.dataset(src, false)
				if !row.snapshotSource {
					snapshots := issue533SnapshotAttempts(calls, sourceDataset)
					require.Len(t, snapshots, 1)
					copyDataset = snapshots[0]
				}

				require.Contains(t, err.Error(), `Failed to locate zvol for "`+copyDataset+`": context canceled`)
				require.Contains(t, calls, "zfs get -H -p -o value snapdev "+sourceDataset+"\n")
				require.Contains(t, calls, "zfs set snapdev=hidden "+sourceDataset+"\n")
			} else if row.kind == "fs" {
				require.Contains(t, err.Error(), "issue531 set-mountpoint=legacy failure")
				require.Contains(t, calls, "zfs get -H -p -o property,value quota,refquota,reservation,refreservation "+ds+"\n")
				require.Contains(t, calls, "zfs set quota=none refquota=none reservation=none refreservation=none "+ds+"\n")
			} else {
				require.Contains(t, err.Error(), "issue533 partial copy failure")
				require.Contains(t, calls, "zfs get -H -p -o value volmode "+ds+"\n")
			}

			for _, vol := range components {
				component := f.d.dataset(vol, false)
				require.Contains(t, calls, "zfs snapshot -r "+component+"@snapshot-")
				require.Contains(t, calls, "zfs rollback "+component+"@snapshot-")
				require.Contains(t, calls, "zfs destroy -r "+component+"@snapshot-")
				require.Len(t, issue533Snapshots(t, f, component), 1)
			}

			for _, source := range srcComponents {
				dataset := f.d.dataset(source, false)
				snapshots := issue533SnapshotAttempts(calls, dataset)
				require.Equal(t, issue531Data(source, "NEW"), f.read(f.file(dataset)))
				if row.snapshotSource {
					require.Empty(t, snapshots)
					require.Equal(t, []string{f.file(dataset) + "@snapshot-0"}, issue533Snapshots(t, f, dataset))
					require.Equal(t, "g0\n"+issue531Data(source, "NEW"), f.read(f.file(dataset)+"@snapshot-0"))
				} else {
					require.Len(t, snapshots, 1)
					require.Empty(t, issue533Snapshots(t, f, dataset))
					if !row.sourceFailure {
						require.Contains(t, calls, "zfs destroy -r "+snapshots[0]+"\n")
					}

					require.NoDirExists(t, GetVolumeSnapshotDir("zpool", source.volType, source.name))
				}
			}

			if row.mountedSource {
				freeze := "fsfreeze --freeze " + sourcePath + "\n"
				unfreeze := "fsfreeze --unfreeze " + sourcePath + "\n"
				freezeAt := strings.Index(calls, freeze)
				snapshotAt := strings.Index(calls, "zfs snapshot -r "+sourceDataset+"@snapshot-")
				unfreezeAt := strings.Index(calls, unfreeze)
				require.GreaterOrEqual(t, freezeAt, 0)
				require.Greater(t, snapshotAt, freezeAt)
				require.Greater(t, unfreezeAt, snapshotAt)
				require.Equal(t, 1, strings.Count(calls, "fsfreeze --freeze "))
				require.Equal(t, 1, strings.Count(calls, "fsfreeze --unfreeze "))
				if !row.sourceFailure {
					require.Greater(t, strings.Index(calls, "zfs get -H -p -o value volmode "+ds+"\n"), unfreezeAt)
				}
			} else {
				require.NotContains(t, calls, "fsfreeze ")
			}

			// Nothing was replaced or deleted, and only the volume's own limits were touched.
			require.NotContains(t, calls, "zfs rename ")
			require.NotContains(t, calls, "zfs clone ")
			require.NotContains(t, calls, "zfs destroy -r "+ds+"\n")
			require.NotContains(t, calls, "@snapshot-0\n")
			if row.kind == "vm" {
				require.NotContains(t, calls, "zfs set quota=")
			}

			require.NoDirExists(t, GetVolumeSnapshotDir("zpool", f.vol.volType, f.vol.name))
			require.Empty(t, f.asides())
			require.Empty(t, f.log.warnings)
			require.NoFileExists(t, filepath.Join(f.state, "unexpected"))
		})
	}
}

func TestIssue533ReceiveVolumeOnlyRefusesTargetSnapshots(t *testing.T) {
	rows := []struct {
		name      string
		kind      string
		source    []ZFSDataset
		target    map[string]string
		refused   string
		wantError string
	}{
		// A source without snapshots must not delete the target's snapshot.
		{name: "source-without-block", kind: "block", refused: "0"},
		// Both VM components stay untouched.
		{name: "source-without-vm", kind: "vm", refused: "0"},
		// A native filesystem receive, as dependent volumes negotiate it, is refused the same way.
		{name: "source-without-fs", kind: "fs", refused: "0"},
		// A target-only snapshot next to a common one is refused too.
		{name: "target-only-snapshot", kind: "block", source: []ZFSDataset{{Name: "0", GUID: "g0"}}, target: map[string]string{"1own": "g1"}, refused: "1own"},
		// An empty requested list with every target snapshot on the source still refreshes.
		{name: "control-all-on-source", kind: "block", source: []ZFSDataset{{Name: "0", GUID: "g0"}}},
		// Matching names are insufficient when the snapshot GUIDs differ.
		{name: "same-name-different-guid", kind: "block", source: []ZFSDataset{{Name: "0", GUID: "g0"}}, target: map[string]string{"0": "gX"}, refused: "0", wantError: "Cannot refresh volume \"default_vol\" without snapshot transfer: latest target snapshot \"0\" does not match latest source snapshot \"0\" (ZFS GUID)"},
	}

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			f := issue533Setup(t, row.kind)
			components := f.components()
			before := map[string]string{}
			beforeSnapshots := map[string][]string{}
			for _, vol := range components {
				f.seed(vol, "OLD", "OLD")
				for name, guid := range row.target {
					p := f.file(f.d.dataset(vol, false)) + "@snapshot-" + name
					require.NoError(t, os.WriteFile(p, []byte(guid+"\n"+issue531Data(vol, "OWN")), 0o600))
				}

				dataset := f.d.dataset(vol, false)
				p := f.file(dataset)
				before[p] = f.read(p)
				beforeSnapshots[dataset] = issue533Snapshots(t, f, dataset)
				for _, snapshotPath := range beforeSnapshots[dataset] {
					before[snapshotPath] = f.read(snapshotPath)
				}
			}

			header, err := json.Marshal(ZFSMetaDataHeader{SnapshotDatasets: row.source})
			require.NoError(t, err)
			conn := &issue531Conn{frames: [][]byte{header}}
			for i := len(components) - 1; i >= 0; i-- {
				conn.frames = append(conn.frames, []byte("migration-x gm\n"+issue531Data(components[i], "NEW")))
			}

			dataFrames := append([][]byte(nil), conn.frames[1:]...)

			args := localMigration.VolumeTargetArgs{
				Name:          f.vol.Name(),
				Refresh:       true,
				MigrationType: localMigration.Type{FSType: migration.MigrationFSType_ZFS, Features: []string{migration.ZFSFeatureMigrationHeader}},
			}

			err = f.d.CreateVolumeFromMigration(f.vol, conn, args, nil, nil)
			calls := f.read(filepath.Join(f.state, "log"))
			require.NotContains(t, calls, "fsfreeze ")
			if row.refused == "" {
				require.NoError(t, err, "calls:\n%s", calls)
				for _, vol := range components {
					dataset := f.d.dataset(vol, false)
					p := f.file(dataset)
					require.Equal(t, issue531Data(vol, "NEW"), f.read(p))
					require.Equal(t, []string{p + "@snapshot-0"}, issue533Snapshots(t, f, dataset))
					want := "g0\n" + issue531Data(vol, "OLD")
					guid, exists := row.target["0"]
					if exists {
						want = guid + "\n" + issue531Data(vol, "OWN")
					}

					require.Equal(t, want, f.read(p+"@snapshot-0"))
				}

				require.Contains(t, calls, "zfs receive ")
				require.Empty(t, conn.frames)
				require.NoFileExists(t, filepath.Join(f.state, "unexpected"))
				return
			}

			wantError := row.wantError
			if wantError == "" {
				wantError = `Cannot refresh volume "default_vol" without snapshot transfer: target snapshot "` + row.refused + `" is absent from the source`
			}

			require.EqualError(t, err, wantError, "calls:\n%s", calls)

			// Nothing was deleted, rolled back, answered or received.
			require.Zero(t, conn.writes)
			require.Zero(t, conn.closes)
			require.Nil(t, conn.current)
			require.Equal(t, dataFrames, conn.frames)
			require.NotContains(t, calls, "zfs destroy")
			require.NotContains(t, calls, "zfs rollback")
			require.NotContains(t, calls, "zfs receive")
			require.NotContains(t, calls, "zfs rename")
			require.NotContains(t, calls, "zfs set")
			for path, contents := range before {
				require.Equal(t, contents, f.read(path))
			}

			for _, vol := range components {
				dataset := f.d.dataset(vol, false)
				require.Equal(t, beforeSnapshots[dataset], issue533Snapshots(t, f, dataset))
			}

			require.Empty(t, f.asides())
			require.NoFileExists(t, filepath.Join(f.state, "unexpected"))
		})
	}
}
