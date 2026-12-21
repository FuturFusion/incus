//go:build linux && cgo && !agent

package drivers

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// issue637FakeFsfreeze logs every call and fails --freeze or --unfreeze while its marker file exists.
const issue637FakeFsfreeze = `#!/bin/sh
set -eu
echo "fsfreeze $*" >> "$ISSUE531_DIR/log"
if [ -f "$ISSUE531_DIR/fail-fsfreeze$1" ]; then
	echo "fsfreeze: $2: issue637 $1 failure" >&2
	exit 1
fi
`

// issue637Setup returns the issue 533 fixture with a fake fsfreeze that can fail.
func issue637Setup(t *testing.T, setup func(*testing.T, string) *issue531Fixture, kind string) *issue531Fixture {
	t.Helper()
	f := setup(t, kind)
	zfsPath, err := exec.LookPath("zfs")
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(filepath.Dir(zfsPath), "fsfreeze"), []byte(issue637FakeFsfreeze), 0o700))
	return f
}

// issue637Mount makes the volume's mount path a mount point, as for a volume in use, and returns it.
func issue637Mount(t *testing.T, vol Volume) string {
	t.Helper()
	path := vol.MountPath()
	require.NoError(t, os.Remove(path))
	require.NoError(t, os.Symlink("/proc", path))
	return path
}

// issue637RequireFrozen checks that the only freeze of path surrounds the snapshot whose name starts with snapshot.
func issue637RequireFrozen(t *testing.T, calls string, path string, snapshot string) {
	t.Helper()
	require.Equal(t, 1, strings.Count(calls, "fsfreeze --freeze "), "calls:\n%s", calls)
	require.Equal(t, 1, strings.Count(calls, "fsfreeze --unfreeze "), "calls:\n%s", calls)
	issue533Order(t, calls, "fsfreeze --freeze "+path+"\n", "zfs snapshot -r "+snapshot, "fsfreeze --unfreeze "+path+"\n")
}

// TestIssue637SnapshotFreezesMountedBlockFilesystem checks that a snapshot of a mounted filesystem on a ZFS volume is taken frozen.
func TestIssue637SnapshotFreezesMountedBlockFilesystem(t *testing.T) {
	rows := []struct {
		name    string
		kind    string
		fs      string
		mounted bool
		failure string
		wantErr string
	}{
		// A mounted filesystem on a ZFS volume is frozen only while its snapshot is taken.
		{name: "mounted-ext4", kind: "zvol", fs: "ext4", mounted: true},
		{name: "mounted-xfs", kind: "zvol", fs: "xfs", mounted: true},
		{name: "mounted-btrfs", kind: "zvol", fs: "btrfs", mounted: true},
		// A failed snapshot still thaws the filesystem and deletes nothing.
		{name: "snapshot-fails", kind: "zvol", fs: "ext4", mounted: true, failure: "snapshot", wantErr: "issue531 snapshot failure"},
		// A failed freeze takes no snapshot.
		{name: "freeze-fails", kind: "zvol", fs: "ext4", mounted: true, failure: "--freeze", wantErr: "Failed freezing filesystem"},
		// A failed thaw fails the snapshot, which is removed again.
		{name: "thaw-fails", kind: "zvol", fs: "ext4", mounted: true, failure: "--unfreeze", wantErr: "Failed unfreezing filesystem"},
		// An unmounted volume and a filesystem dataset are not frozen.
		{name: "unmounted-zvol", kind: "zvol", fs: "ext4"},
		{name: "mounted-dataset", kind: "fs", mounted: true},
	}

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			f := issue637Setup(t, issue533Setup, row.kind)
			if row.fs != "" {
				f.vol.config["block.filesystem"] = row.fs
			}

			f.seed(f.vol, "NEW", "")
			path := f.vol.MountPath()
			if row.mounted {
				issue637Mount(t, f.vol)
			}

			ds := f.d.dataset(f.vol, false)
			snapshot := ds + "@snapshot-s1"
			switch row.failure {
			case "snapshot":
				// An existing dataset of that name must survive the failed creation.
				require.NoError(t, os.WriteFile(f.file(snapshot), []byte("g-old\n"), 0o600))
				f.fail("snapshot", snapshot)
			case "--freeze", "--unfreeze":
				require.NoError(t, os.WriteFile(filepath.Join(f.state, "fail-fsfreeze"+row.failure), nil, 0o600))
			}

			snapVol, err := f.vol.NewSnapshot("s1")
			require.NoError(t, err)
			err = f.d.CreateVolumeSnapshot(snapVol, nil)
			calls := f.read(filepath.Join(f.state, "log"))
			if row.wantErr != "" {
				require.ErrorContains(t, err, row.wantErr, "calls:\n%s", calls)
			} else {
				require.NoError(t, err, "calls:\n%s", calls)
				require.Equal(t, "g-copy\n"+issue531Data(f.vol, "NEW"), f.read(f.file(snapshot)))
			}

			if row.failure != "--freeze" {
				require.Equal(t, []string{"zfs snapshot -r " + snapshot + "\n"}, issue637Lines(calls, "zfs snapshot "))
			}

			switch {
			case row.failure == "--freeze":
				require.Equal(t, "fsfreeze --freeze "+path+"\n", strings.Join(issue637Lines(calls, "fsfreeze "), ""))
				require.NotContains(t, calls, "zfs snapshot ")
				require.NoFileExists(t, f.file(snapshot))
			case row.mounted && row.kind == "zvol":
				issue637RequireFrozen(t, calls, path, snapshot)
			default:
				require.NotContains(t, calls, "fsfreeze ")
			}

			switch row.failure {
			case "snapshot":
				require.NotContains(t, calls, "zfs destroy ")
				require.Equal(t, "g-old\n", f.read(f.file(snapshot)))
			case "--unfreeze":
				issue533Order(t, calls, "fsfreeze --unfreeze ", "zfs destroy -r "+snapshot+"\n")
				require.NoFileExists(t, f.file(snapshot))
			default:
				require.NotContains(t, calls, "zfs destroy ")
			}

			require.Empty(t, f.log.warnings)
			require.NoFileExists(t, filepath.Join(f.state, "unexpected"))
		})
	}
}

// issue637Lines returns the lines of calls that start with prefix, each with its newline.
func issue637Lines(calls string, prefix string) []string {
	var lines []string
	for _, line := range strings.SplitAfter(calls, "\n") {
		if strings.HasPrefix(line, prefix) {
			lines = append(lines, line)
		}
	}

	return lines
}

// TestIssue637RefreshKeepsInconsistentChoice checks that both temporary source snapshots of a refresh freeze a mounted source,
// unless inconsistent copies are allowed.
func TestIssue637RefreshKeepsInconsistentChoice(t *testing.T) {
	rows := []struct {
		name              string
		incremental       bool
		allowInconsistent bool
	}{
		{name: "head-only-consistent"},
		{name: "head-only-inconsistent", allowInconsistent: true},
		{name: "incremental-consistent", incremental: true},
		{name: "incremental-inconsistent", incremental: true, allowInconsistent: true},
	}

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			setup := issue533Setup
			if row.incremental {
				setup = issue535Setup
			}

			f := issue637Setup(t, setup, "zvol")
			src := NewVolume(f.d, "zpool", f.vol.volType, f.vol.contentType, "default_src", f.vol.config, nil)
			sourceSnapshot := ""
			if row.incremental {
				// A common snapshot makes the refresh incremental.
				sourceSnapshot = "OLD"
			}

			f.seed(f.vol, "OLD", "OLD")
			f.seed(src, "NEW", sourceSnapshot)
			if row.incremental {
				for _, vol := range []Volume{f.vol, src} {
					snap, err := vol.NewSnapshot("0")
					require.NoError(t, err)
					require.NoError(t, snap.EnsureMountPath(false))
				}
			}

			sourcePath := issue637Mount(t, src)
			sourceDataset := f.d.dataset(src, false)

			// The source snapshot is the last step reached.
			f.fail("snapshot-of", sourceDataset)
			err := f.d.RefreshVolume(f.vol, src, nil, row.allowInconsistent, nil)
			calls := f.read(filepath.Join(f.state, "log"))
			require.ErrorContains(t, err, "issue533 snapshot failure", "calls:\n%s", calls)
			require.Len(t, issue533SnapshotAttempts(calls, sourceDataset), 1, "calls:\n%s", calls)
			require.Equal(t, row.incremental, strings.Contains(calls, "zfs rollback "+f.d.dataset(f.vol, false)+"@snapshot-0\n"), "calls:\n%s", calls)
			if row.allowInconsistent {
				require.NotContains(t, calls, "fsfreeze ")
			} else {
				issue637RequireFrozen(t, calls, sourcePath, sourceDataset+"@snapshot-")
			}
		})
	}
}
