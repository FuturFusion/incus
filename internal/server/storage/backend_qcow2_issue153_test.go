//go:build linux && cgo && !agent

package storage

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/linux"
	"github.com/lxc/incus/v7/internal/server/db"
	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/state"
	"github.com/lxc/incus/v7/internal/server/storage/drivers"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/logger"
)

// Empty marker files stand for absent LVs; no command accesses a real device.
const issue153Commands = `#!/bin/sh
state="$INCUS_153_DIR"
mode=
field=
lock=
previous=
last=
for arg in "$@"; do
	case "$previous" in
		--activate) mode="$arg" ;;
		-o) field="$arg" ;;
	esac
	[ "$arg" != "-y" ] || lock=1
	previous="$arg"
	last="$arg"
done
missing() {
	printf 'Failed to find logical volume "%s"\n' "$1" >&2
	exit 5
}

refuse() {
	printf 'Logical volume already exists (injected %s refusal)\n' "$1" >&2
	exit 5
}

file="$state/lv-${last#*/}"
printf '%s %s\n' "${0##*/}" "$*" >> "$state/trace"
case "${0##*/}" in
	lvm) printf 'LVM version: 2.03.22\n' ;;
	modprobe) ;;
	qemu-img)
		[ -s "$state/lv-${last##*/}" ] || missing "$last"
		case "$*" in
			*" --backing-chain "*)
				name="${last##*/}"
				name="${name%.block}"

				# An image still names a layer whose volume was moved aside.
				for aside in "$state/lv-${name%%_*}.${name#*_}"-*.block; do
					layer="${aside##*/lv-"${name%%_*}".}"
					layer="${name%%_*}_$layer"
					[ ! -s "$aside" ] || [ -s "$state/lv-$layer" ] || missing "${last%/*}/$layer"
				done

				# The layers are the snapshots that have a volume, in the order of their names.
				chain='{}]'
				for layer in "$state/lv-$name"-*.block; do
					[ ! -s "$layer" ] || chain="{\"backing-filename\": \"${last%/*}/${layer##*/lv-}\"}, $chain"
				done

				printf '[%s\n' "$chain"
				;;
			*) printf '{}\n' ;;
		esac
		;;
	lvdisplay) printf '%s:vg:3:1:-1:0:0:-1:0:0:-1:-1:-1\n' "$last" ;;
	lvs)
		[ -s "$file" ] || missing "$last"
		case "$field" in
			lv_name) printf '%s\n' "${last#*/}" ;;
			lv_device_open) printf '1\n' ;;
			*) exit 1 ;;
		esac
		;;
	lvchange)
		[ -s "$file" ] || missing "$last"
		if [ "$lock" = 1 ]; then
			if [ "$last" = "$INCUS_153_SNAPSHOT" ] && [ -e "$state/fail-lock-snapshot" ]; then
				refuse snapshot-lock
			fi
			if [ "$last" = "$INCUS_153_HEAD" ] && [ -e "$state/fail-lock-head" ]; then
				refuse head-lock
			fi
		fi
		;;
	lvrename)
		source="$state/lv-${1#*/}"
		target="$state/lv-${2#*/}"
		[ -s "$source" ] || missing "$1"
		[ ! -s "$target" ] || refuse destination
		if [ "$2" = "$INCUS_153_TEMPORARY" ] && [ -e "$state/fail-aside" ]; then
			refuse aside
		fi
		if [ "$1" = "$INCUS_153_SNAPSHOT" ] && [ -e "$state/fail-replace" ]; then
			refuse replacement
		fi
		IFS= read -r marker < "$source"
		printf '%s\n' "$marker" > "$target"
		: > "$source"
		;;
	lvremove)
		[ -s "$file" ] || missing "$last"
		: > "$file"
		;;
	btrfs)
		case "$1 $2" in
			"subvolume delete")
				[ ! -e "$state/fail-config-delete" ] || exit 1
				[ -d "$3" ] || exit 1
				printf '%s\n' "$3" > "$state/deleted-config"
				;;
			"filesystem sync")
				[ ! -e "$state/fail-config-sync" ] || exit 1
				;;
			*) exit 1 ;;
		esac
		;;
	*) exit 1 ;;
esac
`

// issue153Log records the errors the driver logs.
type issue153Log struct {
	logger.Logger
	errors []string
}

// Error records an error with its context.
func (l *issue153Log) Error(msg string, args ...logger.Ctx) {
	l.errors = append(l.errors, fmt.Sprint(msg, args))
}

// issue153Driver substitutes only the filesystem mounts; LVM existence, locking and renaming stay real.
type issue153Driver struct {
	drivers.Driver
	dir      string
	unmounts int
}

// MountVolume creates the mount path and takes a reference.
func (d *issue153Driver) MountVolume(vol drivers.Volume, op *operations.Operation) error {
	err := os.MkdirAll(vol.MountPath(), 0o700)
	if err != nil {
		return err
	}

	vol.MountRefCountIncrement()
	return nil
}

// UnmountVolume drops a reference and applies a pending fake btrfs deletion.
func (d *issue153Driver) UnmountVolume(vol drivers.Volume, keepBlockDev bool, op *operations.Operation) (bool, error) {
	vol.MountRefCountDecrement()
	marker := filepath.Join(d.dir, "deleted-config")
	data, err := os.ReadFile(marker)
	if os.IsNotExist(err) {
		return true, nil
	}

	if err != nil {
		return false, err
	}

	// Apply the fake btrfs deletion to the empty directory representing its subvolume.
	err = os.Remove(strings.TrimSpace(string(data)))
	if err != nil {
		return false, err
	}

	return true, os.Remove(marker)
}

// UnmountVolumeSnapshot drops a reference and unmounts once none is left, as LVM does.
func (d *issue153Driver) UnmountVolumeSnapshot(vol drivers.Volume, op *operations.Operation) (bool, error) {
	d.unmounts++
	if vol.MountRefCountDecrement() > 0 {
		return false, drivers.ErrInUse
	}

	// Remove only the test symlink, never the mount it points to.
	err := os.Remove(vol.MountPath())
	if os.IsNotExist(err) {
		return true, nil
	}

	if err != nil {
		return false, err
	}

	// The temporary snapshot check that follows a successful unmount can still fail.
	_, err = os.Stat(filepath.Join(d.dir, "fail-after-unmount"))
	if err == nil {
		return true, errors.New("injected failure after unmount")
	}

	return true, nil
}

// issue153Instance is the running VM vm1, or its snapshot, whose live commit runs the test's function.
type issue153Instance struct {
	instance.Instance
	name      string
	commit    func() error
	committed bool
}

// IsRunning returns true.
func (i *issue153Instance) IsRunning() bool {
	return true
}

// IsSnapshot returns whether the name is a snapshot's.
func (i *issue153Instance) IsSnapshot() bool {
	return strings.Contains(i.name, "/")
}

// Name returns the instance's name.
func (i *issue153Instance) Name() string {
	return i.name
}

// Project returns the default project.
func (i *issue153Instance) Project() api.Project {
	return api.Project{Name: api.ProjectDefaultName}
}

// Type returns a VM.
func (i *issue153Instance) Type() instancetype.Type {
	return instancetype.VM
}

// ExpandedDevices returns the root disk on the qcow2 pool.
func (i *issue153Instance) ExpandedDevices() deviceConfig.Devices {
	return deviceConfig.Devices{"root": {"type": "disk", "path": "/", "pool": "qcow2pool"}}
}

// DeleteQcow2Snapshot runs the test's commit.
func (i *issue153Instance) DeleteQcow2Snapshot(devName string, snapshotIndex int, backingFile string) error {
	err := i.commit()
	if err != nil {
		return err
	}

	i.committed = true
	return nil
}

// Qcow2BlockCount reports the single-snapshot fixture's remaining nodes.
func (i *issue153Instance) Qcow2BlockCount(_ string) (int, error) {
	if i.committed {
		return 1, nil
	}

	return 2, nil
}

// issue153Fixture is the qcow2 fixture on the real lvmcluster driver over fake LVM commands.
type issue153Fixture struct {
	*qcow2Fixture
	driver      *issue153Driver
	log         *issue153Log
	vol         drivers.Volume
	snapVol     drivers.Volume
	paths       [3]string
	observed    [][2]string
	commitError error
}

// marker returns the marker of an LV, empty when it's absent.
func (f *issue153Fixture) marker(t *testing.T, path string) string {
	t.Helper()

	data, err := os.ReadFile(filepath.Join(f.d.dir, "lv-"+filepath.Base(path)))
	if os.IsNotExist(err) {
		return ""
	}

	require.NoError(t, err)
	return strings.TrimSpace(string(data))
}

// writeMarker creates an LV holding the marker.
func (f *issue153Fixture) writeMarker(t *testing.T, path string, value string) {
	t.Helper()

	err := os.WriteFile(filepath.Join(f.d.dir, "lv-"+filepath.Base(path)), []byte(value+"\n"), 0o600)
	require.NoError(t, err)
}

// newIssue153Fixture returns the fixture on the custom volume "vol", or on the VM volume "vm1", with the snapshot "snap0".
func newIssue153Fixture(t *testing.T, vm bool) *issue153Fixture {
	t.Helper()

	base := newQcow2Fixture(t, []string{"snap0"}, nil)
	base.addInstance(t, base.localName)
	t.Setenv("INCUS_DIR", t.TempDir())
	t.Setenv("INCUS_153_DIR", base.d.dir)
	binDir := t.TempDir()
	for _, command := range []string{"lvm", "dmsetup", "lvmlockctl", "sanlock", "modprobe", "btrfs", "lvdisplay", "lvs", "lvchange", "lvrename", "lvremove", "qemu-img"} {
		err := os.WriteFile(filepath.Join(binDir, command), []byte(issue153Commands), 0o700)
		require.NoError(t, err)
	}

	t.Setenv("PATH", binDir)
	captured := &issue153Log{Logger: logger.Log}
	mockMode := base.b.state.OS.MockMode
	base.b.state.OS.MockMode = false
	driver, err := drivers.Load(base.b.state, "lvmcluster", base.b.name, map[string]string{"lvm.vg_name": "vg"}, captured, nil, nil)
	base.b.state.OS.MockMode = mockMode
	require.NoError(t, err)
	require.Equal(t, "lvmcluster", driver.Info().Name)

	wrapped := &issue153Driver{Driver: driver, dir: base.d.dir}
	base.b.driver = wrapped
	f := &issue153Fixture{qcow2Fixture: base, driver: wrapped, log: captured}
	volType := drivers.VolumeTypeCustom
	name := "default_vol"
	config := map[string]string{"block.type": drivers.BlockVolumeTypeQcow2}
	if vm {
		volType = drivers.VolumeTypeVM
		name = "vm1"
		err = base.b.state.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
			created := time.Unix(1700000000, 0).UTC()
			volID, err := tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, name, "", db.StoragePoolVolumeTypeVM, base.b.id, config, db.StoragePoolVolumeContentTypeBlock, created)
			if err != nil {
				return err
			}

			_, err = tx.Tx().ExecContext(ctx, "UPDATE storage_volumes SET node_id = NULL WHERE id = ?", volID)
			if err != nil {
				return err
			}

			_, err = tx.CreateStorageVolumeSnapshot(ctx, api.ProjectDefaultName, name+"/snap0", "", db.StoragePoolVolumeTypeVM, base.b.id, config, created.Add(time.Hour), time.Time{})
			return err
		})
		require.NoError(t, err)
	}

	f.vol = base.b.GetVolume(volType, drivers.ContentTypeBlock, name, config)
	f.snapVol = base.b.GetVolume(volType, drivers.ContentTypeBlock, name+"/snap0", config)
	for index, vol := range []drivers.Volume{f.snapVol, f.vol} {
		path, err := driver.GetQcow2BackingFilePath(vol)
		require.NoError(t, err)
		f.paths[index] = strings.TrimPrefix(path, "/dev/")
	}

	f.paths[2] = "vg/" + strings.Replace(filepath.Base(f.paths[1]), "_", ".", 1)
	t.Setenv("INCUS_153_SNAPSHOT", f.paths[0])
	t.Setenv("INCUS_153_HEAD", f.paths[1])
	t.Setenv("INCUS_153_TEMPORARY", f.paths[2])
	f.writeMarker(t, f.paths[0], "snapshot")
	f.writeMarker(t, f.paths[1], "head")

	running := &issue153Instance{name: "vm1"}
	running.commit = func() error {
		f.d.trace("live-commit")
		f.observed = append(f.observed, [2]string{f.marker(t, f.paths[1]), f.marker(t, f.paths[2])})
		if f.commitError != nil {
			return f.commitError
		}

		f.writeMarker(t, f.paths[0], "merged")
		return nil
	}

	instance.Load = func(s *state.State, args db.InstanceArgs, p api.Project) (instance.Instance, error) {
		return running, nil
	}

	return f
}

// TestQcow2Issue153LiveDelete checks that a live delete of the newest snapshot never leaves the outdated head under the head's name.
func TestQcow2Issue153LiveDelete(t *testing.T) {
	tests := []struct {
		name     string
		flag     string
		leftover bool
		commit   bool
		refuse   bool
		wantErr  bool
		wantLog  bool
		markers  [3]string
	}{
		{name: "success", commit: true, markers: [3]string{"", "merged", ""}},
		{name: "snapshot_lock_refused", flag: "fail-lock-snapshot", wantErr: true, markers: [3]string{"snapshot", "head", ""}},
		{name: "head_lock_refused", flag: "fail-lock-head", wantErr: true, markers: [3]string{"snapshot", "head", ""}},
		{name: "leftover_t", leftover: true, commit: true, markers: [3]string{"", "merged", ""}},
		{name: "aside_refused", flag: "fail-aside", wantErr: true, markers: [3]string{"snapshot", "head", ""}},
		{name: "commit_refused", commit: true, refuse: true, wantErr: true, markers: [3]string{"snapshot", "head", ""}},
		{name: "replacement_refused", flag: "fail-replace", commit: true, wantErr: true, wantLog: true, markers: [3]string{"merged", "", "head"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newIssue153Fixture(t, false)
			if tt.flag != "" {
				err := os.WriteFile(filepath.Join(f.d.dir, tt.flag), nil, 0o600)
				require.NoError(t, err)
			}

			if tt.leftover {
				f.writeMarker(t, f.paths[2], "leftover")
			}

			if tt.refuse {
				f.commitError = errors.New("commit refused")
			}

			err := f.b.DeleteCustomVolumeSnapshot(api.ProjectDefaultName, "vol/snap0", nil)
			if tt.commit {
				require.Equal(t, [][2]string{{"", "head"}}, f.observed)
			} else {
				require.Empty(t, f.observed)
			}

			if tt.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}

			if tt.refuse {
				require.ErrorIs(t, err, f.commitError)
			}

			for index, path := range f.paths {
				require.Equal(t, tt.markers[index], f.marker(t, path), path)
			}

			require.Zero(t, f.driver.unmounts)
			_, err = VolumeDBGet(f.b, api.ProjectDefaultName, "vol/snap0", drivers.VolumeTypeCustom)
			if tt.wantErr {
				require.NoError(t, err)
			} else {
				require.True(t, api.StatusErrorCheck(err, http.StatusNotFound), "%v", err)
			}

			if tt.wantLog {
				require.Len(t, f.log.errors, 1)
				for _, text := range []string{"instance runs on the snapshot", "rename the snapshot to the head", "remove the replaced volume", "retry the snapshot deletion", f.paths[0], f.paths[1], f.paths[2]} {
					require.Contains(t, f.log.errors[0], text)
				}
			} else {
				require.Empty(t, f.log.errors)
			}
		})
	}
}

// TestQcow2Issue153TailRetry checks that a failure after the swap leaves the merged head, and that a retry finishes the snapshot's unmount and config.
func TestQcow2Issue153TailRetry(t *testing.T) {
	for _, failure := range []string{"in_use", "config-delete", "config-sync"} {
		t.Run(failure, func(t *testing.T) {
			f := newIssue153Fixture(t, true)
			fsVol := f.snapVol.NewVMBlockFilesystemVolume()
			err := os.MkdirAll(filepath.Dir(fsVol.MountPath()), 0o700)
			require.NoError(t, err)
			// A symlink to proc supplies mount-point detection without mounting anything.
			err = os.Symlink("/proc", fsVol.MountPath())
			require.NoError(t, err)
			require.True(t, linux.IsMountPoint(fsVol.MountPath()))

			f.snapVol.MountRefCountIncrement()
			fsVol.MountRefCountIncrement()
			t.Cleanup(func() {
				for f.snapVol.MountInUse() {
					f.snapVol.MountRefCountDecrement()
				}

				for fsVol.MountInUse() {
					fsVol.MountRefCountDecrement()
				}
			})

			configPath := filepath.Join(f.vol.MountPath()+".incustmp", drivers.Qcow2ConfigVolumeBase+"-snap0")
			err = os.MkdirAll(configPath, 0o700)
			require.NoError(t, err)
			flag := filepath.Join(f.d.dir, "fail-"+failure)
			if failure == "in_use" {
				f.snapVol.MountRefCountIncrement()
				fsVol.MountRefCountIncrement()
			} else {
				err = os.WriteFile(flag, nil, 0o600)
				require.NoError(t, err)
			}

			snapshot := &issue153Instance{name: "vm1/snap0"}
			err = f.b.DeleteInstanceSnapshot(snapshot, false, nil)
			require.Error(t, err)
			require.Equal(t, "merged", f.marker(t, f.paths[1]))
			require.Empty(t, f.marker(t, f.paths[0]))
			_, err = VolumeDBGet(f.b, api.ProjectDefaultName, snapshot.Name(), drivers.VolumeTypeVM)
			require.NoError(t, err)

			if failure == "in_use" {
				// A retry must still refuse while the second owner holds its references.
				err = f.b.DeleteInstanceSnapshot(snapshot, false, nil)
				require.ErrorIs(t, err, drivers.ErrInUse)
				require.Equal(t, uint(1), f.snapVol.MountRefCountDecrement())
				require.Equal(t, uint(1), fsVol.MountRefCountDecrement())
			} else {
				require.False(t, f.snapVol.MountInUse())
				require.False(t, fsVol.MountInUse())
				err = os.Remove(flag)
				require.NoError(t, err)
			}

			err = f.b.DeleteInstanceSnapshot(snapshot, false, nil)
			require.NoError(t, err)
			require.Equal(t, [][2]string{{"", "head"}}, f.observed)
			require.False(t, f.snapVol.MountInUse())
			require.False(t, fsVol.MountInUse())
			require.NoDirExists(t, configPath)
			_, err = VolumeDBGet(f.b, api.ProjectDefaultName, snapshot.Name(), drivers.VolumeTypeVM)
			require.True(t, api.StatusErrorCheck(err, http.StatusNotFound), "%v", err)
			trace, err := os.ReadFile(filepath.Join(f.d.dir, "trace"))
			require.NoError(t, err)
			deletes := 1
			if failure == "config-delete" {
				deletes = 2
			}

			unmounts := 1
			if failure == "in_use" {
				unmounts = 3
			}

			require.Equal(t, deletes, strings.Count(string(trace), "btrfs subvolume delete "))
			require.Equal(t, unmounts, f.driver.unmounts)
		})
	}
}

// TestQcow2Issue153FailureAfterUnmount checks that an unmount which goes through and then fails leaves no reference of the merged snapshot behind.
func TestQcow2Issue153FailureAfterUnmount(t *testing.T) {
	for _, attempt := range []string{"first", "retry"} {
		t.Run(attempt, func(t *testing.T) {
			f := newIssue153Fixture(t, true)
			fsVol := f.snapVol.NewVMBlockFilesystemVolume()
			err := os.MkdirAll(filepath.Dir(fsVol.MountPath()), 0o700)
			require.NoError(t, err)

			// A symlink to proc supplies mount-point detection without mounting anything.
			err = os.Symlink("/proc", fsVol.MountPath())
			require.NoError(t, err)

			f.snapVol.MountRefCountIncrement()
			fsVol.MountRefCountIncrement()
			t.Cleanup(func() {
				for f.snapVol.MountInUse() {
					f.snapVol.MountRefCountDecrement()
				}

				for fsVol.MountInUse() {
					fsVol.MountRefCountDecrement()
				}
			})

			configPath := filepath.Join(f.vol.MountPath()+".incustmp", drivers.Qcow2ConfigVolumeBase+"-snap0")
			err = os.MkdirAll(configPath, 0o700)
			require.NoError(t, err)

			snapshot := &issue153Instance{name: "vm1/snap0"}
			if attempt == "retry" {
				// A second owner makes the first attempt refuse with the mount in place, so the failure hits the retry.
				f.snapVol.MountRefCountIncrement()
				fsVol.MountRefCountIncrement()
				err = f.b.DeleteInstanceSnapshot(snapshot, false, nil)
				require.ErrorIs(t, err, drivers.ErrInUse)
				f.snapVol.MountRefCountDecrement()
				fsVol.MountRefCountDecrement()
			}

			flag := filepath.Join(f.d.dir, "fail-after-unmount")
			err = os.WriteFile(flag, nil, 0o600)
			require.NoError(t, err)

			err = f.b.DeleteInstanceSnapshot(snapshot, false, nil)
			require.ErrorContains(t, err, "injected failure after unmount")
			require.Equal(t, "merged", f.marker(t, f.paths[1]))
			require.False(t, f.snapVol.MountInUse())
			require.False(t, fsVol.MountInUse())

			err = os.Remove(flag)
			require.NoError(t, err)

			err = f.b.DeleteInstanceSnapshot(snapshot, false, nil)
			require.NoError(t, err)
			require.Equal(t, [][2]string{{"", "head"}}, f.observed)
			require.False(t, f.snapVol.MountInUse())
			require.False(t, fsVol.MountInUse())
			require.NoDirExists(t, configPath)
			_, err = VolumeDBGet(f.b, api.ProjectDefaultName, snapshot.Name(), drivers.VolumeTypeVM)
			require.True(t, api.StatusErrorCheck(err, http.StatusNotFound), "%v", err)
		})
	}
}
