//go:build linux && cgo && !agent

package drivers

import (
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/migration"
	"github.com/lxc/incus/v7/internal/rsync"
	localMigration "github.com/lxc/incus/v7/internal/server/migration"
)

type issue552Conn struct{}

func (issue552Conn) Read(_ []byte) (int, error) {
	return 0, io.EOF
}

func (issue552Conn) Write(p []byte) (int, error) {
	return len(p), nil
}

func (issue552Conn) Close() error {
	return nil
}

func issue552RequireFile(t *testing.T, path string, want string) {
	t.Helper()

	content, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, want, string(content))
}

func issue552RequireAbsent(t *testing.T, path string) {
	t.Helper()

	_, err := os.Lstat(path)
	require.ErrorIs(t, err, fs.ErrNotExist)
}

// TestCephFSCreateVolumeFromMigrationIssue552 checks that failed receives remove only volumes and snapshots they created.
func TestCephFSCreateVolumeFromMigrationIssue552(t *testing.T) {
	if os.Geteuid() != 0 {
		t.Skip("Mounting requires root")
	}

	rows := []struct {
		name             string
		refresh          bool
		snapshot         bool
		existingSnapshot bool
		quotaError       bool
		failReceive      int
		wantReceives     int
		wantError        string
	}{
		{
			name:         "refresh-head-error",
			refresh:      true,
			failReceive:  1,
			wantReceives: 1,
			wantError:    "issue552-rsync-failure",
		},
		{
			name:         "refresh-snapshot-receive-error",
			refresh:      true,
			snapshot:     true,
			failReceive:  1,
			wantReceives: 1,
			wantError:    "issue552-rsync-failure",
		},
		{
			name:         "refresh-snapshot-quota-error",
			refresh:      true,
			snapshot:     true,
			quotaError:   true,
			wantReceives: 1,
			wantError:    "issue552-quota-failure",
		},
		{
			name:         "refresh-snapshot-head-error",
			refresh:      true,
			snapshot:     true,
			failReceive:  2,
			wantReceives: 2,
			wantError:    "issue552-rsync-failure",
		},
		{
			name:             "refresh-snapshot-exists",
			refresh:          true,
			snapshot:         true,
			existingSnapshot: true,
			wantReceives:     1,
			wantError:        "Failed to create directory",
		},
		{
			name:         "create-head-error",
			failReceive:  1,
			wantReceives: 1,
			wantError:    "issue552-rsync-failure",
		},
		{
			name:         "refresh-success",
			refresh:      true,
			snapshot:     true,
			wantReceives: 2,
		},
	}

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			t.Setenv("INCUS_DIR", t.TempDir())

			d := &cephfs{}
			d.name = "issue552-pool"
			vol := NewVolume(d, d.name, VolumeTypeCustom, ContentTypeFS, "issue552-vol", map[string]string{"size": "1MiB"}, nil)
			volPath := vol.MountPath()
			keepPath := filepath.Join(volPath, ".snap", "keep")
			keepLink := GetVolumeMountPath(d.name, VolumeTypeCustom, GetSnapshotVolumeName(vol.name, "keep"))
			snapshotPath := filepath.Join(volPath, ".snap", "new")
			snapshotLink := GetVolumeMountPath(d.name, VolumeTypeCustom, GetSnapshotVolumeName(vol.name, "new"))

			require.NoError(t, os.MkdirAll(filepath.Dir(volPath), 0o711))
			require.NoError(t, os.MkdirAll(GetVolumeTypeSnapshotsDir(d.name, VolumeTypeCustom), 0o711))

			// Ordinary directories model snapshot entries without CephFS semantics.
			if row.refresh {
				require.NoError(t, os.MkdirAll(keepPath, 0o711))
				require.NoError(t, os.WriteFile(filepath.Join(volPath, "existing-head"), []byte("existing head\n"), 0o600))
				require.NoError(t, os.WriteFile(filepath.Join(keepPath, "sentinel"), []byte("existing snapshot\n"), 0o600))
				require.NoError(t, os.MkdirAll(filepath.Dir(keepLink), 0o711))
				require.NoError(t, os.Symlink(keepPath, keepLink))
			}

			// Keep this directory empty so an erroneous os.Remove can delete it.
			if row.existingSnapshot {
				require.NoError(t, os.Mkdir(snapshotPath, 0o711))
			}

			commandDir := t.TempDir()
			quotaScript := "#!/bin/sh\nexit 0\n"
			if row.quotaError {
				quotaScript = "#!/bin/sh\nprintf 'issue552-quota-failure\\n' >&2\nexit 1\n"
			}

			require.NoError(t, os.WriteFile(filepath.Join(commandDir, "setfattr"), []byte(quotaScript), 0o755))
			t.Setenv("PATH", commandDir+":"+os.Getenv("PATH"))

			receiveCount := 0
			previousWrapper := rsync.RunWrapper
			rsync.RunWrapper = func(cmd *exec.Cmd, source string, destination string) (func(), error) {
				require.Equal(t, "", source)
				require.Equal(t, volPath+"/", destination)

				receiveCount++
				script := fmt.Sprintf("set -eu\nprintf 'receive-%d\\n' > \"$1/issue552-receive-%d\"\n", receiveCount, receiveCount)
				if receiveCount == row.failReceive {
					script += "printf 'issue552-rsync-failure\\n' >&2\nexit 12\n"
				} else {
					script += "cat > /dev/null\n"
				}

				cmd.Path = "/bin/sh"
				cmd.Args = []string{"sh", "-c", script, "issue552", destination}
				cmd.Err = nil

				return func() {}, nil
			}

			t.Cleanup(func() { rsync.RunWrapper = previousWrapper })

			args := localMigration.VolumeTargetArgs{
				MigrationType: localMigration.Type{FSType: migration.MigrationFSType_RSYNC},
				Refresh:       row.refresh,
			}

			if row.snapshot {
				snapshotName := "new"
				args.Snapshots = []*migration.Snapshot{{Name: &snapshotName}}
			}

			err := d.CreateVolumeFromMigration(vol, issue552Conn{}, args, nil, nil)
			if row.wantError == "" {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, row.wantError)
			}

			if row.failReceive > 0 {
				require.ErrorContains(t, err, "Rsync receive failed")
			}

			require.Equal(t, row.wantReceives, receiveCount)

			if !row.refresh {
				issue552RequireAbsent(t, volPath)
				return
			}

			require.DirExists(t, volPath)
			issue552RequireFile(t, filepath.Join(volPath, "existing-head"), "existing head\n")
			for receive := 1; receive <= row.wantReceives; receive++ {
				markerPath := filepath.Join(volPath, fmt.Sprintf("issue552-receive-%d", receive))
				issue552RequireFile(t, markerPath, fmt.Sprintf("receive-%d\n", receive))
			}

			issue552RequireFile(t, filepath.Join(keepPath, "sentinel"), "existing snapshot\n")
			target, err := os.Readlink(keepLink)
			require.NoError(t, err)
			require.Equal(t, keepPath, target)
			issue552RequireFile(t, filepath.Join(keepLink, "sentinel"), "existing snapshot\n")

			if row.existingSnapshot {
				require.DirExists(t, snapshotPath)
			} else if row.snapshot && row.wantError == "" {
				require.DirExists(t, snapshotPath)
			} else {
				issue552RequireAbsent(t, snapshotPath)
			}

			if row.snapshot && row.wantError == "" {
				target, err := os.Readlink(snapshotLink)
				require.NoError(t, err)
				require.Equal(t, snapshotPath, target)
			} else {
				issue552RequireAbsent(t, snapshotLink)
			}
		})
	}
}
