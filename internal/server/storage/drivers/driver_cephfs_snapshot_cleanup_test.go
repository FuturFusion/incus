//go:build linux && cgo && !agent

package drivers

import (
	"io/fs"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestCephFSCreateVolumeSnapshotCleanup checks that a failed CephFS snapshot creation removes the snapshot it made, and nothing else.
func TestCephFSCreateVolumeSnapshotCleanup(t *testing.T) {
	rows := []struct {
		name            string
		obstructSymlink bool   // A file sits where the snapshot symlink goes.
		existingSnap    bool   // The CephFS snapshot exists already.
		noSnapshotsDir  bool   // The pool's custom snapshots directory is missing.
		wantErr         string // Expected error text, none for success.
		wantSnap        bool   // Whether the CephFS snapshot exists afterwards.
	}{
		{name: "symlink-obstructed", obstructSymlink: true, wantErr: "Failed to symlink"},
		{name: "success", wantSnap: true},
		{name: "snapshot-exists", existingSnap: true, wantErr: "Failed to create directory", wantSnap: true},
		{name: "parent-dir", noSnapshotsDir: true, wantErr: "Failed to create parent snapshot directory"},
	}

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			t.Setenv("INCUS_DIR", t.TempDir())

			d := &cephfs{}
			d.name = "cephpool"

			snapVol := NewVolume(d, "cephpool", VolumeTypeCustom, ContentTypeFS, "default_vol/snap0", nil, nil)
			cephSnapPath := filepath.Join(GetVolumeMountPath("cephpool", VolumeTypeCustom, "default_vol"), ".snap", "snap0")

			err := os.MkdirAll(filepath.Dir(cephSnapPath), 0o711)
			require.NoError(t, err)

			if !row.noSnapshotsDir {
				err = os.MkdirAll(GetVolumeTypeSnapshotsDir("cephpool", VolumeTypeCustom), 0o711)
				require.NoError(t, err)
			}

			if row.obstructSymlink {
				err = os.MkdirAll(filepath.Dir(snapVol.MountPath()), 0o700)
				require.NoError(t, err)
				err = os.WriteFile(snapVol.MountPath(), []byte("sentinel"), 0o600)
				require.NoError(t, err)
			}

			if row.existingSnap {
				err = os.Mkdir(cephSnapPath, 0o711)
				require.NoError(t, err)
			}

			err = d.CreateVolumeSnapshot(snapVol, nil)
			if row.wantErr == "" {
				require.NoError(t, err)

				target, err := os.Readlink(snapVol.MountPath())
				require.NoError(t, err)
				require.Equal(t, cephSnapPath, target)
			} else {
				require.ErrorContains(t, err, row.wantErr)
			}

			_, err = os.Lstat(cephSnapPath)
			if row.wantSnap {
				require.NoError(t, err, "CephFS snapshot")
			} else {
				require.ErrorIs(t, err, fs.ErrNotExist, "CephFS snapshot left")
			}

			if row.obstructSymlink {
				content, err := os.ReadFile(snapVol.MountPath())
				require.NoError(t, err)
				require.Equal(t, "sentinel", string(content))
			}
		})
	}
}
