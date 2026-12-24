//go:build linux && cgo && !agent

package drivers

import (
	"archive/tar"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/instancewriter"
	"github.com/lxc/incus/v7/internal/migration"
	"github.com/lxc/incus/v7/internal/server/backup"
	localMigration "github.com/lxc/incus/v7/internal/server/migration"
	"github.com/lxc/incus/v7/internal/server/operations"
)

// TestIssue711TemporarySnapshots checks that the temporary snapshots of an optimized backup and of an optimized migration are taken
// of a frozen filesystem, which is thawed again before anything is sent.
func TestIssue711TemporarySnapshots(t *testing.T) {
	rows := []struct {
		name              string
		migrate           bool
		kind              string
		mounted           bool
		allowInconsistent bool
		failure           string
		wantErr           string
	}{
		{name: "backup-mounted", kind: "zvol", mounted: true},
		{name: "backup-unmounted", kind: "zvol"},
		{name: "backup-dataset", kind: "fs", mounted: true},
		{name: "backup-snapshot-fails", kind: "zvol", mounted: true, failure: "snapshot", wantErr: "issue533 snapshot failure"},
		{name: "backup-freeze-fails", kind: "zvol", mounted: true, failure: "--freeze", wantErr: "Failed freezing filesystem"},
		{name: "backup-thaw-fails", kind: "zvol", mounted: true, failure: "--unfreeze", wantErr: "Failed unfreezing filesystem"},
		{name: "migration-mounted", migrate: true, kind: "zvol", mounted: true},
		{name: "migration-inconsistent", migrate: true, kind: "zvol", mounted: true, allowInconsistent: true},
		{name: "migration-unmounted", migrate: true, kind: "zvol"},
		{name: "migration-dataset", migrate: true, kind: "fs", mounted: true},
		{name: "migration-snapshot-fails", migrate: true, kind: "zvol", mounted: true, failure: "snapshot", wantErr: "issue533 snapshot failure"},
		{name: "migration-freeze-fails", migrate: true, kind: "zvol", mounted: true, failure: "--freeze", wantErr: "Failed freezing filesystem"},
		{name: "migration-thaw-fails", migrate: true, kind: "zvol", mounted: true, failure: "--unfreeze", wantErr: "Failed unfreezing filesystem"},
	}

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			f := issue637Setup(t, issue533Setup, row.kind)
			f.seed(f.vol, "NEW", "OLD")
			path := f.vol.MountPath()
			if row.mounted {
				issue637Mount(t, f.vol)
			}

			ds := f.d.dataset(f.vol, false)
			switch row.failure {
			case "snapshot":
				f.fail("snapshot-of", ds)
			case "--freeze", "--unfreeze":
				require.NoError(t, os.WriteFile(filepath.Join(f.state, "fail-fsfreeze"+row.failure), nil, 0o600))
			}

			run := func() (string, error) {
				require.NoError(t, os.MkdirAll(filepath.Join(os.Getenv("INCUS_DIR"), "backups"), 0o700))
				var op *operations.Operation
				return ds + "@backup-", f.d.BackupVolume(f.vol, instancewriter.NewInstanceTarWriter(io.Discard, nil), "backup", true, []string{"0"}, op)
			}

			if row.migrate {
				// The fake zfs refuses to activate the volume, so nothing can mount or unmount the stand-in.
				run = func() (string, error) {
					args := &localMigration.VolumeSourceArgs{
						Name:              f.vol.Name(),
						Snapshots:         []string{"0"},
						MigrationType:     localMigration.Type{FSType: migration.MigrationFSType_ZFS, Features: []string{migration.ZFSFeatureZvolFilesystems}},
						AllowInconsistent: row.allowInconsistent,
					}

					return ds + "@migration-", f.d.MigrateVolume(f.vol, &issue531Conn{}, args, nil)
				}
			}

			temporary, err := run()
			calls := f.read(filepath.Join(f.state, "log"))
			if row.wantErr != "" {
				require.ErrorContains(t, err, row.wantErr, "calls:\n%s", calls)
			} else {
				require.NoError(t, err, "calls:\n%s", calls)
			}

			// The older snapshot is sent first, however long that takes, and nothing is frozen meanwhile.
			sends := issue637Lines(calls, "zfs send ")
			require.NotEmpty(t, sends, "calls:\n%s", calls)
			require.Contains(t, sends[0], ds+"@snapshot-0\n")
			frozen := row.mounted && row.kind == "zvol" && !row.allowInconsistent
			switch {
			case row.failure == "--freeze":
				require.Equal(t, []string{"fsfreeze --freeze " + path + "\n"}, issue637Lines(calls, "fsfreeze "))
				require.Empty(t, issue637Lines(calls, "zfs snapshot "))
			case frozen:
				issue637RequireFrozen(t, calls, path, temporary)
				issue533Order(t, calls, sends[0], "fsfreeze --freeze ")
			default:
				require.NotContains(t, calls, "fsfreeze ")
			}

			if row.failure == "" {
				require.Len(t, sends, 2)
				require.Contains(t, sends[1], temporary)
				require.Len(t, issue637Lines(calls, "zfs snapshot -r "+temporary), 1)
				if frozen {
					issue533Order(t, calls, "fsfreeze --unfreeze ", sends[1])
				}
			} else {
				require.Len(t, sends, 1)
			}

			// The temporary snapshot is removed on every path.
			require.Len(t, issue533Snapshots(t, f, ds), 1)
			require.Empty(t, f.log.warnings)
			require.NoFileExists(t, filepath.Join(f.state, "unexpected"))
		})
	}
}

// TestIssue711RestoreOptimizedBackup checks that an optimized backup of a filesystem on a ZFS volume is restored without the dataset
// properties that ZFS refuses on volumes, and gets a UUID of its own where the filesystem needs one.
func TestIssue711RestoreOptimizedBackup(t *testing.T) {
	rows := []struct {
		name    string
		kind    string
		fs      string
		wantErr string
	}{
		{name: "zvol-ext4", kind: "zvol", fs: "ext4"},
		// The new UUID needs the device, whose activation fails first here.
		{name: "zvol-xfs", kind: "zvol", fs: "xfs", wantErr: "issue531 get-volmode failure"},
		{name: "zvol-btrfs", kind: "zvol", fs: "btrfs", wantErr: "issue531 get-volmode failure"},
		{name: "dataset", kind: "fs"},
	}

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			f := issue533Setup(t, row.kind)
			if row.fs != "" {
				f.vol.config["block.filesystem"] = row.fs
			}

			// The fake receives a stream as one line with its snapshot and GUID, then the content.
			tarball, err := os.Create(filepath.Join(t.TempDir(), "backup.tar"))
			require.NoError(t, err)
			defer func() { _ = tarball.Close() }()

			writer := tar.NewWriter(tarball)
			for _, file := range [][2]string{{"backup/volume-snapshots/0.bin", "snapshot-0 g0\nOLD\n"}, {"backup/volume.bin", "snapshot-0 g0\nNEW\n"}} {
				require.NoError(t, writer.WriteHeader(&tar.Header{Name: file[0], Mode: 0o600, Size: int64(len(file[1]))}))
				_, err = writer.Write([]byte(file[1]))
				require.NoError(t, err)
			}

			require.NoError(t, writer.Close())
			ds := f.d.dataset(f.vol, false)
			require.NoError(t, os.WriteFile(filepath.Join(f.state, "fail-get-volmode"), []byte(ds), 0o600))

			optimized := true
			info := backup.Info{Snapshots: []string{"0"}, OptimizedStorage: &optimized}
			_, _, err = f.d.CreateVolumeFromBackup(f.vol, info, tarball, "backup", nil)
			calls := f.read(filepath.Join(f.state, "log"))
			if row.wantErr != "" {
				require.ErrorContains(t, err, row.wantErr, "calls:\n%s", calls)
				require.NoFileExists(t, f.file(ds))
			} else {
				require.NoError(t, err, "calls:\n%s", calls)
				require.Equal(t, "NEW\n", f.read(f.file(ds)))
			}

			if row.kind == "zvol" {
				require.Empty(t, issue637Lines(calls, "zfs set "))
				require.Equal(t, []string{"zfs receive -o volmode=none -F -u " + ds + "@snapshot-0\n", "zfs receive -o volmode=none -F -u " + ds + "\n"}, issue637Lines(calls, "zfs receive "))
			} else {
				require.Contains(t, calls, "zfs set mountpoint=legacy canmount=noauto "+ds+"\n")
			}
		})
	}
}
