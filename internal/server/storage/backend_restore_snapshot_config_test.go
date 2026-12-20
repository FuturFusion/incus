//go:build linux && cgo && !agent

package storage

import (
	"context"
	"encoding/json"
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
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/project"
	"github.com/lxc/incus/v7/internal/server/state"
	"github.com/lxc/incus/v7/internal/server/storage/drivers"
	"github.com/lxc/incus/v7/shared/api"
)

// restoreConfigFakeQemuImg answers "info" from the image's JSON file, accepts "create" and traces every call.
const restoreConfigFakeQemuImg = `#!/bin/sh
echo "qemu-img $*" >> "$RESTORE_CONFIG_DIR/trace"
for last; do :; done
case "$1 $2 $3" in
"info -U --output=json")
	IFS= read -r info < "$RESTORE_CONFIG_DIR/${last##*/}.info" || exit 1
	printf '%s\n' "$info"
	;;
"info -U --backing-chain")
	IFS= read -r info < "$RESTORE_CONFIG_DIR/${last##*/}.info" || exit 1
	printf '[%s,{"backing-filename":""}]\n' "$info"
	;;
"create -f qcow2")
	;;
*)
	echo "unexpected qemu-img $*" >&2
	exit 1
	;;
esac
`

// restoreConfigFakeBtrfs accepts the config filesystem restore commands and traces every call.
const restoreConfigFakeBtrfs = `#!/bin/sh
echo "btrfs $*" >> "$RESTORE_CONFIG_DIR/trace"
case "$1 $2" in
"subvolume delete" | "subvolume snapshot" | "filesystem sync")
	;;
*)
	echo "unexpected btrfs $*" >&2
	exit 1
	;;
esac
`

// restoreConfigDriver stands in for the pool driver: it scripts RestoreVolume and serves image paths and mount directories.
type restoreConfigDriver struct {
	drivers.Driver

	dir      string  // Holds an empty file per image, its JSON info and the command trace.
	results  []error // What each RestoreVolume call returns, in order.
	restores int     // RestoreVolume calls so far.
}

// RestoreVolume returns the next scripted result.
func (d *restoreConfigDriver) RestoreVolume(vol drivers.Volume, snapshotName string, op *operations.Operation) error {
	d.restores++
	if vol.Name() != "v1" || snapshotName != "s0" {
		return fmt.Errorf("Unexpected restore of %q from %q", vol.Name(), snapshotName)
	}

	if d.restores > len(d.results) {
		return errors.New("Unexpected RestoreVolume call")
	}

	return d.results[d.restores-1]
}

// MountVolume creates the mount directory that a real mount would provide.
func (d *restoreConfigDriver) MountVolume(vol drivers.Volume, op *operations.Operation) error {
	return os.MkdirAll(vol.MountPath(), 0o700)
}

// GetVolumeDiskPath returns the volume's image file, from its name only.
func (d *restoreConfigDriver) GetVolumeDiskPath(vol drivers.Volume) (string, error) {
	return d.imagePath(vol.Name()), nil
}

// GetQcow2BackingFilePath returns the volume's image file, from its name only.
func (d *restoreConfigDriver) GetQcow2BackingFilePath(vol drivers.Volume) (string, error) {
	return d.imagePath(vol.Name()), nil
}

// imagePath returns the path of the empty file standing for a volume's image.
func (d *restoreConfigDriver) imagePath(volName string) string {
	return filepath.Join(d.dir, strings.ReplaceAll(volName, "/", "@"))
}

// setBacking writes the image's info, as the fake qemu-img reports it.
func (d *restoreConfigDriver) setBacking(volName string, backingVolName string) error {
	backing := ""
	if backingVolName != "" {
		backing = d.imagePath(backingVolName)
	}

	data, err := json.Marshal(map[string]string{"backing-filename": backing})
	if err != nil {
		return err
	}

	return os.WriteFile(d.imagePath(volName)+".info", append(data, '\n'), 0o600)
}

// countTrace returns how many traced commands equal line, or start with it when prefix is set.
func (d *restoreConfigDriver) countTrace(t *testing.T, line string, prefix bool) int {
	t.Helper()

	content, err := os.ReadFile(filepath.Join(d.dir, "trace"))
	if errors.Is(err, fs.ErrNotExist) {
		return 0
	}

	require.NoError(t, err)

	count := 0
	for _, traced := range strings.Split(string(content), "\n") {
		if traced == line || (prefix && strings.HasPrefix(traced, line)) {
			count++
		}
	}

	return count
}

// restoreConfigDeletion records a snapshot deletion and its flags.
type restoreConfigDeletion struct {
	name                string
	force               bool
	cleanupDependencies bool
}

// restoreConfigSnapshot is an instance snapshot whose deletion the test records.
type restoreConfigSnapshot struct {
	*dependentRestoreTestInstance

	deleted  *[]restoreConfigDeletion
	onDelete func() error
}

// Delete records the deletion, then applies its effect on the fixture.
func (i *restoreConfigSnapshot) Delete(force bool, cleanupDependencies bool) error {
	*i.deleted = append(*i.deleted, restoreConfigDeletion{name: i.Name(), force: force, cleanupDependencies: cleanupDependencies})

	return i.onDelete()
}

// TestRestoreInstanceSnapshotVolumeConfig checks that every successful restore keeps the snapshot's root volume config and description, and a failed one reverts them.
func TestRestoreInstanceSnapshotVolumeConfig(t *testing.T) {
	restoreFailure := errors.New("Restore failed")

	rows := []struct {
		name         string
		qcow2        bool    // The root volume is a qcow2 image.
		later        bool    // A later snapshot s1 exists and the parent image is backed by it.
		removeLater  bool    // The current record allows removing later snapshots (qcow2).
		results      []error // What RestoreVolume returns (non-qcow2).
		strip        bool    // A disallowed symlink waits in the instance's metadata.
		wantErr      error
		wantErrText  string
		wantRestored bool // The root record must hold the snapshot's config and description.
		wantDeleted  bool // The later snapshot must have been deleted.
		wantRestores int
		wantInfos    int // Inspections of the parent image: each restore check and the new image (qcow2).
		wantCreates  int
	}{
		{name: "qcow2", qcow2: true, wantRestored: true, wantInfos: 2, wantCreates: 1},
		{name: "qcow2-retry", qcow2: true, later: true, removeLater: true, wantRestored: true, wantDeleted: true, wantInfos: 3, wantCreates: 1},
		{name: "retry", later: true, results: []error{drivers.ErrDeleteSnapshots{Snapshots: []string{"s1"}}, nil}, wantRestored: true, wantDeleted: true, wantRestores: 2},
		{name: "plain", results: []error{nil}, wantRestored: true, wantRestores: 1},
		{name: "failed", later: true, results: []error{drivers.ErrDeleteSnapshots{Snapshots: []string{"s1"}}, restoreFailure}, wantErr: restoreFailure, wantDeleted: true, wantRestores: 2},
		{name: "qcow2-refused", qcow2: true, later: true, wantErrText: "cannot be restored due to subsequent snapshot(s)", wantInfos: 1},
		{name: "qcow2-strip", qcow2: true, strip: true, wantErrText: "Instance metadata contained disallowed entries", wantRestored: true, wantInfos: 2, wantCreates: 1},
	}

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			t.Setenv("INCUS_DIR", t.TempDir())

			s, cleanup := state.NewTestState(t)
			t.Cleanup(cleanup)
			s.Events = events.NewServer(false, false, nil)

			previousRemoteDrivers := db.StorageRemoteDriverNames
			db.StorageRemoteDriverNames = func() []string { return nil }
			t.Cleanup(func() { db.StorageRemoteDriverNames = previousRemoteDrivers })

			currentConfig := map[string]string{"user.state": "current", "user.current-only": "present"}
			snapshotConfig := map[string]string{"user.state": "snapshot", "user.snapshot-only": "present"}
			if row.qcow2 {
				for _, config := range []map[string]string{currentConfig, snapshotConfig} {
					config["block.type"] = drivers.BlockVolumeTypeQcow2
					config["block.filesystem"] = "btrfs"
				}
			}

			if row.removeLater {
				currentConfig["lvmcluster.remove_snapshots"] = "true"
			}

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
				_, err = tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, "v1", "current description", db.StoragePoolVolumeTypeVM, poolID, maps.Clone(currentConfig), db.StoragePoolVolumeContentTypeBlock, created)
				if err != nil {
					return err
				}

				_, err = tx.CreateStorageVolumeSnapshot(ctx, api.ProjectDefaultName, "v1/s0", "snapshot description", db.StoragePoolVolumeTypeVM, poolID, maps.Clone(snapshotConfig), created.Add(time.Hour), time.Time{})
				if err != nil {
					return err
				}

				if row.later {
					_, err = tx.CreateStorageVolumeSnapshot(ctx, api.ProjectDefaultName, "v1/s1", "later description", db.StoragePoolVolumeTypeVM, poolID, maps.Clone(currentConfig), created.Add(2*time.Hour), time.Time{})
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

			dir, err := filepath.EvalSymlinks(t.TempDir())
			require.NoError(t, err)

			d := &restoreConfigDriver{Driver: b.driver, dir: dir, results: row.results}
			b.driver = d

			// An empty image file per volume and the parent's backing file, as the fake qemu-img reports them.
			parentName := project.Instance(api.ProjectDefaultName, "v1")
			for _, volName := range []string{parentName, parentName + "/s0", parentName + "/s1"} {
				err = os.WriteFile(d.imagePath(volName), nil, 0o600)
				require.NoError(t, err)
			}

			parentBacking := parentName + "/s0"
			if row.later {
				parentBacking = parentName + "/s1"
				err = d.setBacking(parentName+"/s1", parentName+"/s0")
				require.NoError(t, err)
			}

			err = d.setBacking(parentName, parentBacking)
			require.NoError(t, err)

			binDir := t.TempDir()
			err = os.WriteFile(filepath.Join(binDir, "qemu-img"), []byte(restoreConfigFakeQemuImg), 0o700)
			require.NoError(t, err)
			err = os.WriteFile(filepath.Join(binDir, "btrfs"), []byte(restoreConfigFakeBtrfs), 0o700)
			require.NoError(t, err)

			badLink := filepath.Join(drivers.GetVolumeMountPath("rootpool", drivers.VolumeTypeVM, parentName), "bad-link")
			if row.strip {
				err = os.MkdirAll(filepath.Dir(badLink), 0o700)
				require.NoError(t, err)
				err = os.Symlink(d.imagePath(parentName), badLink)
				require.NoError(t, err)
			}

			devices := deviceConfig.Devices{"root": {"type": "disk", "path": "/", "pool": "rootpool"}}
			snapshot := &dependentRestoreTestInstance{name: "v1/s0", snapshot: true, devices: devices}
			current := &dependentRestoreTestInstance{name: "v1", snapshots: []instance.Instance{snapshot}, devices: devices}

			// Deleting s1 removes its record and, for qcow2, backs the parent by s0 again.
			deleted := []restoreConfigDeletion{}
			if row.later {
				later := &restoreConfigSnapshot{dependentRestoreTestInstance: &dependentRestoreTestInstance{name: "v1/s1", snapshot: true, devices: devices}, deleted: &deleted}
				later.onDelete = func() error {
					current.snapshots = current.snapshots[:1]

					err := VolumeDBDelete(pool, api.ProjectDefaultName, "v1/s1", drivers.VolumeTypeVM)
					if err != nil {
						return err
					}

					return d.setBacking(parentName, parentName+"/s0")
				}

				current.snapshots = append(current.snapshots, later)
			}

			t.Setenv("RESTORE_CONFIG_DIR", dir)
			t.Setenv("PATH", binDir)

			err = pool.RestoreInstanceSnapshot(current, snapshot, nil)
			switch {
			case row.wantErr != nil:
				require.ErrorIs(t, err, row.wantErr)
			case row.wantErrText != "":
				require.ErrorContains(t, err, row.wantErrText)
			default:
				require.NoError(t, err)
			}

			if row.strip {
				require.ErrorContains(t, err, badLink)
				_, err = os.Lstat(badLink)
				require.ErrorIs(t, err, fs.ErrNotExist)
			}

			vol, err := VolumeDBGet(pool, api.ProjectDefaultName, "v1", drivers.VolumeTypeVM)
			require.NoError(t, err)

			wantConfig := currentConfig
			wantDescription := "current description"
			if row.wantRestored {
				wantConfig = snapshotConfig
				wantDescription = "snapshot description"
			}

			require.Equal(t, wantConfig, map[string]string(vol.Config), "Root volume config")
			require.Equal(t, wantDescription, vol.Description, "Root volume description")

			wantDeleted := []restoreConfigDeletion{}
			wantSnapshots := []string{"v1/s0"}
			if row.later {
				wantSnapshots = append(wantSnapshots, "v1/s1")
			}

			if row.wantDeleted {
				wantDeleted = []restoreConfigDeletion{{name: "v1/s1", force: true, cleanupDependencies: true}}
				wantSnapshots = []string{"v1/s0"}
			}

			require.Equal(t, wantDeleted, deleted, "Deleted snapshots")

			snaps, err := VolumeDBSnapshotsGet(pool, api.ProjectDefaultName, "v1", drivers.VolumeTypeVM)
			require.NoError(t, err)

			snapNames := []string{}
			for _, snap := range snaps {
				snapNames = append(snapNames, snap.Name)
			}

			require.Equal(t, wantSnapshots, snapNames, "Snapshot records")

			require.Equal(t, row.wantRestores, d.restores, "RestoreVolume calls")
			require.Equal(t, row.wantInfos, d.countTrace(t, "qemu-img info -U --output=json "+d.imagePath(parentName), false), "Inspections of the parent image")
			require.Equal(t, row.wantCreates, d.countTrace(t, "qemu-img create", true), "Image creations")
			require.Equal(t, row.wantCreates, d.countTrace(t, "qemu-img create -f qcow2 -o lazy_refcounts=on -b "+d.imagePath(parentName+"/s0")+" -F qcow2 "+d.imagePath(parentName), false), "Image creations on s0")
		})
	}
}
