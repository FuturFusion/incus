//go:build linux && cgo && !agent

package storage

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/db"
	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/internal/server/events"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/response"
	"github.com/lxc/incus/v7/internal/server/state"
	"github.com/lxc/incus/v7/internal/server/storage/drivers"
	"github.com/lxc/incus/v7/shared/api"
)

// snapshotCleanupFakeBtrfs makes and deletes config snapshots as plain directories, and fails one sync on request.
const snapshotCleanupFakeBtrfs = `#!/bin/sh
echo "$*" >> "$SNAPSHOT_CLEANUP_DIR/btrfs"
case "$1 $2" in
"subvolume snapshot")
	[ -d "$3" ] || exit 1
	mkdir "$4"
	;;
"subvolume delete")
	rmdir "$3"
	;;
"filesystem sync")
	if [ -e "$SNAPSHOT_CLEANUP_DIR/fail-sync" ]; then
		rm "$SNAPSHOT_CLEANUP_DIR/fail-sync"
		: > "$SNAPSHOT_CLEANUP_DIR/sync-failed"
		exit 1
	fi
	;;
*)
	exit 1
	;;
esac
`

// snapshotCleanupTestDriver stands in for the pool driver: it traces block volume mounts and keeps fake snapshot storage.
type snapshotCleanupTestDriver struct {
	drivers.Driver

	b                  *backend         // Used to check the snapshot record during its storage deletion.
	trace              []string         // Block volume calls, as "<call>:<volume>".
	counts             map[string]int   // Block volume acquisitions held.
	errs               map[string]error // Error injected per trace entry.
	configMounts       int              // Mounts of a config filesystem.
	configUnmounts     int              // Unmount attempts of a config filesystem.
	configUnmountErr   error            // Returned by the next config unmount only.
	creates            []string         // Snapshots created.
	artifacts          map[string]bool  // Snapshots that exist on storage.
	deletes            []string         // DeleteVolumeSnapshot calls.
	cleanups           []string         // Qcow2DeletionCleanup calls.
	recordDuringDelete bool             // Whether the snapshot's record existed during DeleteVolumeSnapshot.
}

// acquire traces a block volume acquisition and counts it unless an error is injected.
func (d *snapshotCleanupTestDriver) acquire(call string, vol drivers.Volume) error {
	key := call + ":" + vol.Name()
	d.trace = append(d.trace, key)

	err := d.errs[key]
	if err != nil {
		return err
	}

	d.counts[vol.Name()]++

	return nil
}

// release traces a block volume release and returns the injected error.
func (d *snapshotCleanupTestDriver) release(call string, vol drivers.Volume) (bool, error) {
	key := call + ":" + vol.Name()
	d.trace = append(d.trace, key)
	d.counts[vol.Name()]--

	return true, d.errs[key]
}

// MountVolume counts a config filesystem mount and creates its directory with the config source, or acquires a block volume.
func (d *snapshotCleanupTestDriver) MountVolume(vol drivers.Volume, op *operations.Operation) error {
	if vol.ContentType() == drivers.ContentTypeFS {
		d.configMounts++

		return os.MkdirAll(filepath.Join(vol.MountPath(), drivers.Qcow2ConfigVolumeBase), 0o700)
	}

	return d.acquire("mount", vol)
}

// UnmountVolume counts a config filesystem unmount, or releases a block volume.
func (d *snapshotCleanupTestDriver) UnmountVolume(vol drivers.Volume, keepBlockDev bool, op *operations.Operation) (bool, error) {
	if vol.ContentType() == drivers.ContentTypeFS {
		d.configUnmounts++
		err := d.configUnmountErr
		d.configUnmountErr = nil

		return true, err
	}

	return d.release("unmount", vol)
}

// MountVolumeSnapshot acquires a snapshot.
func (d *snapshotCleanupTestDriver) MountVolumeSnapshot(snapVol drivers.Volume, op *operations.Operation) error {
	return d.acquire("mount-snapshot", snapVol)
}

// UnmountVolumeSnapshot releases a snapshot.
func (d *snapshotCleanupTestDriver) UnmountVolumeSnapshot(snapVol drivers.Volume, op *operations.Operation) (bool, error) {
	return d.release("unmount-snapshot", snapVol)
}

// CreateVolumeSnapshot makes the snapshot and its mount path, as the drivers do.
func (d *snapshotCleanupTestDriver) CreateVolumeSnapshot(snapVol drivers.Volume, op *operations.Operation) error {
	d.creates = append(d.creates, snapVol.Name())
	d.artifacts[snapVol.Name()] = true

	return os.MkdirAll(snapVol.MountPath(), 0o700)
}

// DeleteVolumeSnapshot records whether the snapshot's record still exists, then removes the snapshot.
func (d *snapshotCleanupTestDriver) DeleteVolumeSnapshot(snapVol drivers.Volume, op *operations.Operation) error {
	d.deletes = append(d.deletes, snapVol.Name())

	_, err := VolumeDBGet(d.b, api.ProjectDefaultName, snapVol.Name(), snapVol.Type())
	d.recordDuringDelete = err == nil

	return d.removeSnapshot(snapVol)
}

// Qcow2DeletionCleanup removes the snapshot storage, but never the config filesystem.
func (d *snapshotCleanupTestDriver) Qcow2DeletionCleanup(snapVol drivers.Volume, childName string) error {
	d.cleanups = append(d.cleanups, snapVol.Name())

	return d.removeSnapshot(snapVol)
}

// removeSnapshot removes a snapshot, its mount path and its parent directory once empty, as the drivers do.
func (d *snapshotCleanupTestDriver) removeSnapshot(snapVol drivers.Volume) error {
	delete(d.artifacts, snapVol.Name())

	err := os.RemoveAll(snapVol.MountPath())
	if err != nil {
		return err
	}

	_ = os.Remove(filepath.Dir(snapVol.MountPath()))

	return nil
}

// snapshotCleanupTestInstance adds what snapshot creation reads to the stopped VM fake.
type snapshotCleanupTestInstance struct {
	*dependentRestoreTestInstance
}

// RunPath returns a run directory without any mirror.
func (i *snapshotCleanupTestInstance) RunPath() string {
	return filepath.Join(os.Getenv("INCUS_DIR"), "run", i.Name())
}

// CreationDate returns a fixed date.
func (i *snapshotCleanupTestInstance) CreationDate() time.Time {
	return time.Unix(1700000000, 0).UTC()
}

// IsStateful returns false.
func (i *snapshotCleanupTestInstance) IsStateful() bool {
	return false
}

// snapshotCleanupRootDevices returns the devices of a VM with its root disk on "rootpool".
func snapshotCleanupRootDevices() deviceConfig.Devices {
	return deviceConfig.Devices{"root": {"type": "disk", "path": "/", "pool": "rootpool"}}
}

// newSnapshotCleanupTestBackend returns a backend on a "dir" pool holding the VM volume "v1" and its snapshot records.
func newSnapshotCleanupTestBackend(t *testing.T, rootConfig map[string]string, snapshots []string) (*backend, *snapshotCleanupTestDriver) {
	t.Helper()

	t.Setenv("INCUS_DIR", t.TempDir())

	s, cleanup := state.NewTestState(t)
	t.Cleanup(cleanup)
	s.Events = events.NewServer(false, false, nil)

	previousRemoteDrivers := db.StorageRemoteDriverNames
	db.StorageRemoteDriverNames = func() []string { return nil }
	t.Cleanup(func() { db.StorageRemoteDriverNames = previousRemoteDrivers })

	var poolID int64
	var poolInfo *api.StoragePool
	var poolMembers map[int64]db.StoragePoolNode

	err := s.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		var err error

		poolID, err = tx.CreateStoragePool(ctx, "rootpool", "", "dir", nil)
		if err != nil {
			return err
		}

		created := time.Unix(1700000000, 0).UTC()
		_, err = tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, "v1", "", db.StoragePoolVolumeTypeVM, poolID, maps.Clone(rootConfig), db.StoragePoolVolumeContentTypeBlock, created)
		if err != nil {
			return err
		}

		for i, snapName := range snapshots {
			_, err = tx.CreateStorageVolumeSnapshot(ctx, api.ProjectDefaultName, "v1/"+snapName, "", db.StoragePoolVolumeTypeVM, poolID, maps.Clone(rootConfig), created.Add(time.Duration(i+1)*time.Hour), time.Time{})
			if err != nil {
				return err
			}
		}

		poolID, poolInfo, poolMembers, err = tx.GetStoragePoolInAnyState(ctx, "rootpool")

		return err
	})
	require.NoError(t, err)

	pool, err := LoadByRecord(s, poolID, *poolInfo, poolMembers)
	require.NoError(t, err)

	b, ok := pool.(*backend)
	require.True(t, ok)

	d := &snapshotCleanupTestDriver{Driver: b.driver, b: b, counts: map[string]int{}, errs: map[string]error{}, artifacts: map[string]bool{}}
	b.driver = d

	return b, d
}

// TestMountInstanceSnapshotRollback checks that a failed snapshot mount releases the snapshots mounted before it, and only those.
func TestMountInstanceSnapshotRollback(t *testing.T) {
	errMount := errors.New("Snapshot mount failed")

	b, d := newSnapshotCleanupTestBackend(t, map[string]string{"block.type": drivers.BlockVolumeTypeQcow2}, []string{"s0", "s1", "s2"})
	d.errs["mount-snapshot:v1/s1"] = errMount

	mountInfo, err := b.MountInstance(&dependentRestoreTestInstance{name: "v1", devices: snapshotCleanupRootDevices()}, nil)
	require.ErrorIs(t, err, errMount)
	require.Nil(t, mountInfo)

	require.Equal(t, []string{"mount:v1", "mount-snapshot:v1/s0", "mount-snapshot:v1/s1", "unmount-snapshot:v1/s0", "unmount:v1"}, d.trace)

	for _, name := range []string{"v1", "v1/s0", "v1/s1", "v1/s2"} {
		require.Zerof(t, d.counts[name], "Acquisitions held on %q", name)
	}
}

// TestUnmountInstanceSnapshotCleanup checks that an unmount attempts every snapshot and the parent, and returns the first error.
func TestUnmountInstanceSnapshotCleanup(t *testing.T) {
	errFirst := errors.New("First unmount failed")
	errLater := errors.New("Later unmount failed")
	errParent := errors.New("Parent unmount failed")

	rows := []struct {
		name    string
		errs    map[string]error
		wantErr error
	}{
		{name: "first-error", errs: map[string]error{"unmount-snapshot:v1/s0": errFirst, "unmount-snapshot:v1/s1": errLater, "unmount:v1": errParent}, wantErr: errFirst},
		{name: "in-use", errs: map[string]error{"unmount-snapshot:v1/s0": fmt.Errorf("Snapshot busy: %w", drivers.ErrInUse), "unmount:v1": fmt.Errorf("Parent busy: %w", drivers.ErrInUse)}},
		{name: "parent-error", errs: map[string]error{"unmount:v1": errParent}, wantErr: errParent},
	}

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			b, d := newSnapshotCleanupTestBackend(t, map[string]string{"block.type": drivers.BlockVolumeTypeQcow2}, []string{"s0", "s1", "s2"})
			d.errs = row.errs

			err := b.UnmountInstance(&dependentRestoreTestInstance{name: "v1", devices: snapshotCleanupRootDevices()}, nil)
			if row.wantErr == nil {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, row.wantErr)
			}

			require.Equal(t, []string{"unmount-snapshot:v1/s0", "unmount-snapshot:v1/s1", "unmount-snapshot:v1/s2", "unmount:v1"}, d.trace)
		})
	}
}

// TestCreateInstanceSnapshotRollback checks that a failed instance snapshot removes the storage snapshots it made.
func TestCreateInstanceSnapshotRollback(t *testing.T) {
	errConfigUnmount := errors.New("Config unmount failed")

	rows := []struct {
		name            string
		qcow2           bool   // The root volume is a qcow2 image.
		dependent       bool   // A dependent disk uses a pool that does not exist.
		obstructSymlink bool   // A non-empty directory sits where the snapshot symlink goes.
		failSync        bool   // The config snapshot's sync fails.
		failUnmount     bool   // The config filesystem's unmount after the config snapshot fails.
		wantErr         string // Expected error text.
	}{
		{name: "dependent-pool", dependent: true, wantErr: "Failed loading storage pool"},
		{name: "snapshot-symlink", obstructSymlink: true, wantErr: "Failed to remove symlink"},
		{name: "config-sync", qcow2: true, failSync: true},
		{name: "config-unmount", qcow2: true, failUnmount: true},
	}

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			rootConfig := map[string]string{}
			if row.qcow2 {
				rootConfig["block.type"] = drivers.BlockVolumeTypeQcow2
			}

			b, d := newSnapshotCleanupTestBackend(t, rootConfig, nil)

			dir := t.TempDir()
			binDir := t.TempDir()
			err := os.WriteFile(filepath.Join(binDir, "btrfs"), []byte(snapshotCleanupFakeBtrfs), 0o700)
			require.NoError(t, err)

			t.Setenv("SNAPSHOT_CLEANUP_DIR", dir)
			t.Setenv("PATH", binDir+":"+os.Getenv("PATH"))

			devices := snapshotCleanupRootDevices()
			if row.dependent {
				devices["data"] = deviceConfig.Device{"type": "disk", "path": "/data", "pool": "missingpool", "source": "data", "dependent": "true"}

				// A mock pool would be returned for any name otherwise.
				b.state.OS.MockMode = false
			}

			symlinkPath := InstancePath(instancetype.VM, api.ProjectDefaultName, "v1", true)
			err = os.MkdirAll(filepath.Dir(symlinkPath), 0o711)
			require.NoError(t, err)

			sentinel := filepath.Join(symlinkPath, "keep")
			if row.obstructSymlink {
				err = os.MkdirAll(symlinkPath, 0o700)
				require.NoError(t, err)
				err = os.WriteFile(sentinel, []byte("sentinel"), 0o600)
				require.NoError(t, err)
			}

			if row.failSync {
				err = os.WriteFile(filepath.Join(dir, "fail-sync"), nil, 0o600)
				require.NoError(t, err)
			}

			if row.failUnmount {
				d.configUnmountErr = errConfigUnmount
			}

			src := &snapshotCleanupTestInstance{&dependentRestoreTestInstance{name: "v1", devices: devices}}
			snap := &snapshotCleanupTestInstance{&dependentRestoreTestInstance{name: "v1/snap0", snapshot: true, devices: devices}}

			err = b.CreateInstanceSnapshot(snap, src, nil)
			switch {
			case row.wantErr != "":
				require.ErrorContains(t, err, row.wantErr)
			case row.failUnmount:
				require.ErrorIs(t, err, errConfigUnmount)
			default:
				require.Error(t, err)
				require.FileExists(t, filepath.Join(dir, "sync-failed"))
			}

			require.Equal(t, []string{"v1/snap0"}, d.creates, "Snapshots created")
			require.Empty(t, d.artifacts, "Snapshots left on storage")

			_, err = VolumeDBGet(b, api.ProjectDefaultName, "v1/snap0", drivers.VolumeTypeVM)
			require.Truef(t, response.IsNotFoundError(err), "Snapshot record left: %v", err)

			_, err = VolumeDBGet(b, api.ProjectDefaultName, "v1", drivers.VolumeTypeVM)
			require.NoError(t, err)

			if row.qcow2 {
				require.Empty(t, d.deletes, "Ordinary snapshot deletions")
				require.Equal(t, []string{"v1/snap0"}, d.cleanups, "qcow2 cleanups")

				configPath := drivers.GetVolumeMountPath("rootpool", drivers.VolumeTypeVM, "v1") + ".incustmp"
				_, err = os.Lstat(filepath.Join(configPath, drivers.Qcow2ConfigVolumeBase+"-snap0"))
				require.ErrorIs(t, err, fs.ErrNotExist)

				calls, err := os.ReadFile(filepath.Join(dir, "btrfs"))
				require.NoError(t, err)

				wantCalls := []string{
					"subvolume snapshot " + filepath.Join(configPath, "instance") + " " + filepath.Join(configPath, "instance-snap0"),
					"filesystem sync " + configPath,
					"subvolume delete " + filepath.Join(configPath, "instance-snap0"),
					"filesystem sync " + configPath,
				}

				require.Equal(t, wantCalls, strings.Split(strings.TrimSpace(string(calls)), "\n"), "btrfs calls")
				require.Equal(t, 2, d.configMounts, "Config mounts")
				require.Equal(t, 2, d.configUnmounts, "Config unmount attempts")
			} else {
				require.Equal(t, []string{"v1/snap0"}, d.deletes, "Ordinary snapshot deletions")
				require.Empty(t, d.cleanups, "qcow2 cleanups")
				require.True(t, d.recordDuringDelete, "Snapshot record present during its storage deletion")
			}

			if row.dependent {
				_, err = os.Lstat(symlinkPath)
				require.ErrorIs(t, err, fs.ErrNotExist, "Unused snapshot symlink left")
			}

			if row.obstructSymlink {
				content, err := os.ReadFile(sentinel)
				require.NoError(t, err)
				require.Equal(t, "sentinel", string(content))
			}
		})
	}
}
