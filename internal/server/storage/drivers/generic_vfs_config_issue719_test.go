//go:build linux && cgo && !agent

package drivers

import (
	"archive/tar"
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/logger"
)

// issue719Btrfs treats directories as subvolumes. As the real one, it puts a snapshot inside a destination that exists, and doesn't delete a subvolume that has another one inside.
const issue719Btrfs = `#!/bin/sh
set -eu
case "$1 $2" in
	"subvolume snapshot") if [ -e "$4" ]; then cp -a "$3" "$4/"; else cp -a "$3" "$4"; fi ;;
	"subvolume delete")
		for nested in "$3"/instance*; do [ ! -d "$nested" ]; done
		rm -r "$3"
		;;
	"filesystem sync")
		if [ -e "$ISSUE719_FAIL_SYNC" ]; then
			mv "$ISSUE719_FAIL_SYNC" "$ISSUE719_FAIL_SYNC.done"
			exit 1
		fi
		;;
	*) exit 1 ;;
esac
`

// issue719Rsync makes the last argument a copy of the one before it.
const issue719Rsync = `#!/bin/sh
set -eu
while [ $# -gt 2 ]; do shift; done
find -H "$2" -mindepth 1 -delete
cp -a "$1/." "$2/"
`

var errIssue719 = errors.New("issue719 failure")

// issue719Driver keeps a qcow2 VM as a directory with the layers of its disk and with its config volume, which has a directory per subvolume.
type issue719Driver struct {
	Driver

	dir  string
	fail string // The snapshot whose disk can't be created.
}

// newIssue719Driver installs the fake tools. With failSync the first sync of the config volume fails.
func newIssue719Driver(t *testing.T, failSync bool) *issue719Driver {
	t.Helper()

	t.Setenv("INCUS_DIR", t.TempDir())
	for _, dir := range BaseDirectories[VolumeTypeVM].Paths {
		require.NoError(t, os.MkdirAll(filepath.Join(GetPoolMountPath("pool"), dir), 0o700))
	}

	bin := t.TempDir()
	for name, script := range map[string]string{"btrfs": issue719Btrfs, "rsync": issue719Rsync} {
		require.NoError(t, os.WriteFile(filepath.Join(bin, name), []byte(script), 0o700))
	}

	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv("ISSUE719_FAIL_SYNC", filepath.Join(bin, "fail-sync"))
	if failSync {
		require.NoError(t, os.WriteFile(filepath.Join(bin, "fail-sync"), nil, 0o600))
	}

	return &issue719Driver{dir: t.TempDir()}
}

// vm returns the volume of a VM or of one of its snapshots.
func (d *issue719Driver) vm(name string) Volume {
	return NewVolume(d, "pool", VolumeTypeVM, ContentTypeBlock, name, map[string]string{"block.type": BlockVolumeTypeQcow2}, nil)
}

// path returns the path of a layer of a VM's disk, or of a subvolume of its config volume.
func (d *issue719Driver) path(kind string, name string) string {
	parentName, snapName, isSnap := api.GetParentAndSnapshotName(name)
	if kind == "config" {
		kind = filepath.Join(kind, Qcow2ConfigVolumeBase)
	}

	if isSnap {
		kind += "-" + snapName
	}

	return filepath.Join(d.dir, parentName, kind)
}

// Name returns the name of the pool.
func (d *issue719Driver) Name() string {
	return "pool"
}

// Config returns an empty pool config.
func (d *issue719Driver) Config() map[string]string {
	return map[string]string{}
}

// Logger returns the default logger.
func (d *issue719Driver) Logger() logger.Logger {
	return logger.Log
}

// Info returns the driver info that a copy uses.
func (d *issue719Driver) Info() Info {
	return Info{ZeroUnpack: true}
}

// GetVolumeDiskPath returns the path of a layer.
func (d *issue719Driver) GetVolumeDiskPath(vol Volume) (string, error) {
	return d.path("disk", vol.name), nil
}

// CreateVolume makes an empty disk and an empty config volume.
func (d *issue719Driver) CreateVolume(vol Volume, _ *VolumeFiller, _ *operations.Operation) error {
	err := os.MkdirAll(d.path("config", vol.name), 0o700)
	if err != nil {
		return err
	}

	return os.WriteFile(d.path("disk", vol.name), nil, 0o600)
}

// DeleteVolume removes the head of the disk and the config volume, it leaves the snapshots of the disk alone.
func (d *issue719Driver) DeleteVolume(vol Volume, _ *operations.Operation) error {
	return errors.Join(os.Remove(d.path("disk", vol.name)), os.RemoveAll(filepath.Dir(d.path("config", vol.name))))
}

// HasVolume returns whether the disk exists.
func (d *issue719Driver) HasVolume(vol Volume) (bool, error) {
	_, err := os.Stat(d.path("disk", vol.name))

	return err == nil, nil
}

// SetVolumeQuota does nothing.
func (d *issue719Driver) SetVolumeQuota(_ Volume, _ string, _ bool, _ *operations.Operation) error {
	return nil
}

// CreateVolumeSnapshot renames the head of the disk to the snapshot and makes a new head, it leaves the config volume alone.
func (d *issue719Driver) CreateVolumeSnapshot(snapVol Volume, _ *operations.Operation) error {
	parentName, snapName, _ := api.GetParentAndSnapshotName(snapVol.name)
	if snapName == d.fail {
		return errIssue719
	}

	err := os.Rename(d.path("disk", parentName), d.path("disk", snapVol.name))
	if err != nil {
		return err
	}

	return os.WriteFile(d.path("disk", parentName), nil, 0o600)
}

// DeleteVolumeSnapshot removes the snapshot of the disk, it leaves the config volume alone.
func (d *issue719Driver) DeleteVolumeSnapshot(snapVol Volume, _ *operations.Operation) error {
	return os.Remove(d.path("disk", snapVol.name))
}

// MountVolume makes the mount path a link to the config of the VM, or to the whole config volume.
func (d *issue719Driver) MountVolume(vol Volume, _ *operations.Operation) error {
	target := d.path("config", vol.name)
	if vol.mountFullFilesystem {
		target = filepath.Dir(target)
	}

	_ = os.Remove(vol.MountPath())
	err := os.MkdirAll(filepath.Dir(vol.MountPath()), 0o700)
	if err != nil {
		return err
	}

	return os.Symlink(target, vol.MountPath())
}

// UnmountVolume does nothing.
func (d *issue719Driver) UnmountVolume(_ Volume, _ bool, _ *operations.Operation) (bool, error) {
	return true, nil
}

// MountVolumeSnapshot mounts the config of a snapshot.
func (d *issue719Driver) MountVolumeSnapshot(snapVol Volume, op *operations.Operation) error {
	return d.MountVolume(snapVol, op)
}

// UnmountVolumeSnapshot does nothing.
func (d *issue719Driver) UnmountVolumeSnapshot(_ Volume, _ *operations.Operation) (bool, error) {
	return true, nil
}

// add stores a state of a VM's disk and config, of the VM itself or of a snapshot.
func (d *issue719Driver) add(t *testing.T, name string, state string) {
	t.Helper()

	require.NoError(t, os.MkdirAll(d.path("config", name), 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(d.path("config", name), "nvram"), []byte(state), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(d.path("config", name), "only-in-"+state), nil, 0o600))
	require.NoError(t, os.WriteFile(d.path("disk", name), []byte(strings.Repeat(state+"\n", 512)), 0o600))
}

// states returns what a VM has: per snapshot (and "" for the VM itself) the first line of the disk and the files of the config.
func (d *issue719Driver) states(t *testing.T, name string) map[string]string {
	t.Helper()

	states := map[string]string{}
	disks, err := filepath.Glob(filepath.Join(d.dir, name, "disk*"))
	require.NoError(t, err)
	for _, path := range disks {
		data, err := os.ReadFile(path)
		require.NoError(t, err)
		line, _, _ := strings.Cut(string(data), "\n")
		states[strings.TrimPrefix(filepath.Base(path), "disk")] = "disk " + line
	}

	configs, err := filepath.Glob(filepath.Join(d.dir, name, "config", "*"))
	require.NoError(t, err)
	for _, path := range configs {
		files, err := filepath.Glob(filepath.Join(path, "*"))
		require.NoError(t, err)
		nvram, _ := os.ReadFile(filepath.Join(path, "nvram"))
		config := fmt.Sprintf(", config %s", nvram)
		for _, file := range files {
			config += " " + filepath.Base(file)
		}

		states[strings.TrimPrefix(filepath.Base(path), Qcow2ConfigVolumeBase)] += config
	}

	return states
}

// TestIssue719CopiedConfigSnapshots checks that each snapshot of a copied or refreshed qcow2 VM has the config of its source, and that a failure leaves nothing of the new ones.
func TestIssue719CopiedConfigSnapshots(t *testing.T) {
	state := func(name string) string {
		return fmt.Sprintf("disk %s, config %s nvram only-in-%s", name, name, name)
	}

	all := map[string]string{"": state("head"), "-s1": state("s1"), "-s2": state("s2"), "-s3": state("s3")}
	tests := []struct {
		name     string
		refresh  bool              // The target has the first snapshot already.
		leftover bool              // The target has the config of a second snapshot that it doesn't have.
		fail     string            // The snapshot whose disk can't be created.
		failSync bool              // The first config snapshot is made, but not synced.
		want     map[string]string // Without the head, which a failed refresh leaves half written.
	}{
		{name: "copy", want: all},
		{name: "refresh", refresh: true, want: all},
		{name: "refresh_leftover", refresh: true, leftover: true, want: all},
		{name: "copy_fails", fail: "s3", want: map[string]string{}},
		{name: "refresh_fails", refresh: true, fail: "s3", want: map[string]string{"-s1": state("s1")}},
		{name: "refresh_sync_fails", refresh: true, failSync: true, want: map[string]string{"-s1": state("s1")}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			d := newIssue719Driver(t, tt.failSync)
			d.fail = tt.fail

			d.add(t, "src", "head")
			srcSnapshots := []Volume{}
			for _, name := range []string{"s1", "s2", "s3"} {
				d.add(t, "src/"+name, name)
				srcSnapshots = append(srcSnapshots, d.vm("src/"+name))
			}

			if tt.refresh {
				d.add(t, "dst", "s1")
				d.add(t, "dst/s1", "s1")
				srcSnapshots = srcSnapshots[1:]
			}

			if tt.leftover {
				d.add(t, "dst/s2", "old")
				require.NoError(t, os.Remove(d.path("disk", "dst/s2")))
			}

			err := genericVFSCopyVolume(d, nil, d.vm("dst"), d.vm("src"), srcSnapshots, tt.refresh, false, nil)
			got := d.states(t, "dst")
			switch {
			case tt.fail != "":
				require.ErrorIs(t, err, errIssue719)
			case tt.failSync:
				require.Error(t, err)
				require.FileExists(t, os.Getenv("ISSUE719_FAIL_SYNC")+".done")
			default:
				require.NoError(t, err)
			}

			if tt.refresh && err != nil {
				require.FileExists(t, d.path("disk", "dst"))
				require.DirExists(t, d.path("config", "dst"))
				delete(got, "")
			}

			require.Equal(t, tt.want, got)
			require.Equal(t, all, d.states(t, "src"))
		})
	}
}

// TestIssue719FailedImport checks that an import whose config snapshot fails doesn't leave the snapshot of the disk behind.
func TestIssue719FailedImport(t *testing.T) {
	d := newIssue719Driver(t, true)
	vol := d.vm("dst")
	backup := &bytes.Buffer{}
	writer := tar.NewWriter(backup)
	prefix := "backup/" + BackupSnapshotPrefix(vol) + "/s1"
	require.NoError(t, writer.WriteHeader(&tar.Header{Name: prefix + "/", Typeflag: tar.TypeDir, Mode: 0o700}))
	require.NoError(t, writer.WriteHeader(&tar.Header{Name: prefix + "/nvram", Mode: 0o600, Size: 2}))
	_, err := writer.Write([]byte("s1"))
	require.NoError(t, err)
	require.NoError(t, writer.WriteHeader(&tar.Header{Name: prefix + ".img", Mode: 0o600, Size: 4096}))
	_, err = writer.Write([]byte(strings.Repeat("s1\n\n", 1024)))
	require.NoError(t, err)
	require.NoError(t, writer.Close())

	_, _, err = genericVFSBackupUnpack(d, nil, vol, []string{"s1"}, bytes.NewReader(backup.Bytes()), "backup", nil)
	require.Error(t, err)
	require.FileExists(t, os.Getenv("ISSUE719_FAIL_SYNC")+".done")
	require.Empty(t, d.states(t, "dst"))
}
