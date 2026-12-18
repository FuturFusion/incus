//go:build linux && cgo && !agent

package storage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/project"
	"github.com/lxc/incus/v7/internal/server/storage/drivers"
	"github.com/lxc/incus/v7/shared/api"
)

// customVolumeCleanupFakeQemuImg prints the backing chain that the test puts in the environment.
const customVolumeCleanupFakeQemuImg = `#!/bin/sh
printf '%s' "$CUSTOM_VOLUME_CLEANUP_CHAIN"
`

// customVolumeCleanupTestDriver adds disk paths, snapshot listing and parent unmount results to the issue-212 test driver.
type customVolumeCleanupTestDriver struct {
	*snapshotCleanupTestDriver

	afterMount    func()            // Runs once after the next successful volume mount.
	paths         map[string]string // Disk and backing path per volume.
	pathErrs      map[string]error  // Disk path error per volume.
	parentResult  *bool             // Overrides the result of a successful or failed volume unmount.
	keepBlockDevs []bool            // keepBlockDev of every volume unmount.
}

// MountVolume acquires the volume, then runs the post-mount callback once.
func (d *customVolumeCleanupTestDriver) MountVolume(vol drivers.Volume, op *operations.Operation) error {
	err := d.snapshotCleanupTestDriver.MountVolume(vol, op)
	if err != nil || d.afterMount == nil {
		return err
	}

	afterMount := d.afterMount
	d.afterMount = nil
	afterMount()

	return nil
}

// UnmountVolume records keepBlockDev and releases the volume, with an optional result override.
func (d *customVolumeCleanupTestDriver) UnmountVolume(vol drivers.Volume, keepBlockDev bool, op *operations.Operation) (bool, error) {
	d.keepBlockDevs = append(d.keepBlockDevs, keepBlockDev)

	ourUnmount, err := d.snapshotCleanupTestDriver.UnmountVolume(vol, keepBlockDev, op)
	if d.parentResult != nil {
		ourUnmount = *d.parentResult
	}

	return ourUnmount, err
}

// GetVolumeDiskPath returns the volume's path or its injected error.
func (d *customVolumeCleanupTestDriver) GetVolumeDiskPath(vol drivers.Volume) (string, error) {
	err := d.pathErrs[vol.Name()]
	if err != nil {
		return "", err
	}

	return d.paths[vol.Name()], nil
}

// GetQcow2BackingFilePath returns the same path as the disk path, as a consistent /dev symlink would.
func (d *customVolumeCleanupTestDriver) GetQcow2BackingFilePath(vol drivers.Volume) (string, error) {
	return d.paths[vol.Name()], nil
}

// VolumeSnapshots lists the snapshots of the custom volume.
func (d *customVolumeCleanupTestDriver) VolumeSnapshots(vol drivers.Volume, op *operations.Operation) ([]string, error) {
	return []string{"s0", "s1", "s2"}, nil
}

// newCustomVolumeCleanupTestBackend returns a backend holding the dependent qcow2 custom block volume "c1" with snapshots s0 to s2.
func newCustomVolumeCleanupTestBackend(t *testing.T) (*backend, *customVolumeCleanupTestDriver) {
	t.Helper()

	b, inner := newSnapshotCleanupTestBackend(t, nil, nil)

	err := b.state.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		config := map[string]string{"block.type": drivers.BlockVolumeTypeQcow2, "dependent": "true"}
		created := time.Unix(1700000000, 0).UTC()

		_, err := tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, "c1", "", db.StoragePoolVolumeTypeCustom, b.ID(), maps.Clone(config), db.StoragePoolVolumeContentTypeBlock, created)
		if err != nil {
			return err
		}

		for i, snapName := range []string{"s0", "s1", "s2"} {
			_, err = tx.CreateStorageVolumeSnapshot(ctx, api.ProjectDefaultName, "c1/"+snapName, "", db.StoragePoolVolumeTypeCustom, b.ID(), maps.Clone(config), created.Add(time.Duration(i+1)*time.Hour), time.Time{})
			if err != nil {
				return err
			}
		}

		return nil
	})
	require.NoError(t, err)

	// Real files, so that the backing path checks of the snapshot mount task resolve them.
	dir, err := filepath.EvalSymlinks(t.TempDir())
	require.NoError(t, err)

	d := &customVolumeCleanupTestDriver{snapshotCleanupTestDriver: inner, paths: map[string]string{}, pathErrs: map[string]error{}}
	for _, name := range []string{"c1", "c1/s0", "c1/s1", "c1/s2"} {
		path := filepath.Join(dir, fmt.Sprintf("disk%d", len(d.paths)))
		require.NoError(t, os.WriteFile(path, nil, 0o600))
		d.paths[project.StorageVolume(api.ProjectDefaultName, name)] = path
	}

	b.driver = d

	return b, d
}

// TestMountCustomVolumeRollback checks that a failed custom volume mount releases the volume and the snapshots it mounted, and only those.
func TestMountCustomVolumeRollback(t *testing.T) {
	errMount := errors.New("Mount failed")
	errDisk := errors.New("Disk path failed")

	p := project.StorageVolume(api.ProjectDefaultName, "c1")
	s0 := project.StorageVolume(api.ProjectDefaultName, "c1/s0")
	s1 := project.StorageVolume(api.ProjectDefaultName, "c1/s1")
	s2 := project.StorageVolume(api.ProjectDefaultName, "c1/s2")
	names := []string{p, s0, s1, s2}

	acquire := []string{"mount:" + p, "mount-snapshot:" + s0, "mount-snapshot:" + s1, "mount-snapshot:" + s2}
	rollback := []string{"unmount-snapshot:" + s2, "unmount-snapshot:" + s1, "unmount-snapshot:" + s0, "unmount:" + p}
	unmount := []string{"unmount-snapshot:" + s0, "unmount-snapshot:" + s1, "unmount-snapshot:" + s2, "unmount:" + p}

	rows := []struct {
		name      string
		held      int                                                              // Acquisitions held on every volume before the mount.
		setup     func(t *testing.T, b *backend, d *customVolumeCleanupTestDriver) // Injects the failure.
		wantErr   error                                                            // Expected error, nil for the DB failure.
		wantTrace []string
	}{
		{
			name: "snapshot-list",
			setup: func(t *testing.T, b *backend, d *customVolumeCleanupTestDriver) {
				d.afterMount = func() { require.NoError(t, b.state.DB.Cluster.Close()) }
			},
			wantTrace: []string{"mount:" + p, "unmount:" + p},
		},
		{
			name: "snapshot-mount",
			held: 1,
			setup: func(t *testing.T, b *backend, d *customVolumeCleanupTestDriver) {
				d.errs["mount-snapshot:"+s1] = errMount
			},
			wantErr:   errMount,
			wantTrace: []string{"mount:" + p, "mount-snapshot:" + s0, "mount-snapshot:" + s1, "unmount-snapshot:" + s0, "unmount:" + p},
		},
		{
			name: "disk-path",
			setup: func(t *testing.T, b *backend, d *customVolumeCleanupTestDriver) {
				d.pathErrs[p] = errDisk
			},
			wantErr:   errDisk,
			wantTrace: append(append([]string{}, acquire...), rollback...),
		},
		{
			name: "backing-task",
			setup: func(t *testing.T, b *backend, d *customVolumeCleanupTestDriver) {
				d.pathErrs[s0] = errDisk
			},
			wantErr:   errDisk,
			wantTrace: append(append(append(append([]string{}, acquire...), acquire...), unmount...), rollback...),
		},
		{
			name: "parent-mount-error",
			setup: func(t *testing.T, b *backend, d *customVolumeCleanupTestDriver) {
				d.errs["mount:"+p] = errMount
			},
			wantErr:   errMount,
			wantTrace: []string{"mount:" + p},
		},
	}

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			b, d := newCustomVolumeCleanupTestBackend(t)
			for _, name := range names {
				d.counts[name] = row.held
			}

			row.setup(t, b, d)

			mountInfo, err := b.MountCustomVolume(api.ProjectDefaultName, "c1", nil)
			if row.wantErr == nil {
				require.Error(t, err)
			} else {
				require.ErrorIs(t, err, row.wantErr)
			}

			require.Nil(t, mountInfo)
			require.Equal(t, row.wantTrace, d.trace)

			for _, name := range names {
				require.Equalf(t, row.held, d.counts[name], "Acquisitions held on %q", name)
			}

			for _, keepBlockDev := range d.keepBlockDevs {
				require.False(t, keepBlockDev)
			}
		})
	}

	t.Run("success", func(t *testing.T) {
		b, d := newCustomVolumeCleanupTestBackend(t)

		bin := t.TempDir()
		require.NoError(t, os.WriteFile(filepath.Join(bin, "qemu-img"), []byte(customVolumeCleanupFakeQemuImg), 0o700))
		t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))

		chain, err := json.Marshal([]map[string]string{{"backing-filename": d.paths[s1]}, {"backing-filename": d.paths[s0]}, {}})
		require.NoError(t, err)
		t.Setenv("CUSTOM_VOLUME_CLEANUP_CHAIN", string(chain))

		mountInfo, err := b.MountCustomVolume(api.ProjectDefaultName, "c1", nil)
		require.NoError(t, err)
		require.NotNil(t, mountInfo)
		require.Equal(t, []string{d.paths[s1], d.paths[s0]}, mountInfo.BackingPath)
		require.Equal(t, append(append(append([]string{}, acquire...), acquire...), unmount...), d.trace)

		for _, name := range names {
			require.Equalf(t, 1, d.counts[name], "Acquisitions held on %q", name)
		}

		ourUnmount, err := b.UnmountCustomVolume(api.ProjectDefaultName, "c1", nil)
		require.NoError(t, err)
		require.True(t, ourUnmount)
		require.Equal(t, append(append(append(append([]string{}, acquire...), acquire...), unmount...), unmount...), d.trace)

		for _, name := range names {
			require.Zerof(t, d.counts[name], "Acquisitions held on %q", name)
		}

		for _, keepBlockDev := range d.keepBlockDevs {
			require.False(t, keepBlockDev)
		}
	})
}

// TestUnmountCustomVolumeCleanup checks that an unmount attempts every snapshot and the volume, and returns the first error.
func TestUnmountCustomVolumeCleanup(t *testing.T) {
	errFirst := errors.New("First unmount failed")
	errLater := errors.New("Later unmount failed")
	errParent := errors.New("Volume unmount failed")
	errSnapshotInUse := fmt.Errorf("Snapshot busy: %w", drivers.ErrInUse)
	errParentInUse := fmt.Errorf("Volume busy: %w", drivers.ErrInUse)
	notUnmounted := false

	p := project.StorageVolume(api.ProjectDefaultName, "c1")
	s0 := project.StorageVolume(api.ProjectDefaultName, "c1/s0")
	s1 := project.StorageVolume(api.ProjectDefaultName, "c1/s1")
	s2 := project.StorageVolume(api.ProjectDefaultName, "c1/s2")

	rows := []struct {
		name         string
		errs         map[string]error
		parentResult *bool // Volume unmount result, the driver's true when nil.
		wantUnmount  bool
		wantErr      error
	}{
		{name: "first-error", errs: map[string]error{"unmount-snapshot:" + s0: errFirst, "unmount-snapshot:" + s1: errLater, "unmount:" + p: errParent}, wantErr: errFirst},
		{name: "in-use-then-error", errs: map[string]error{"unmount-snapshot:" + s0: errSnapshotInUse, "unmount-snapshot:" + s1: errLater}, wantErr: errLater},
		{name: "snapshot-in-use", errs: map[string]error{"unmount-snapshot:" + s0: errSnapshotInUse}, wantUnmount: true},
		{name: "parent-in-use", errs: map[string]error{"unmount:" + p: errParentInUse}, parentResult: &notUnmounted, wantErr: errParentInUse},
		{name: "parent-error", errs: map[string]error{"unmount:" + p: errParent}, wantUnmount: true, wantErr: errParent},
		{name: "parent-noop", parentResult: &notUnmounted},
	}

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			b, d := newCustomVolumeCleanupTestBackend(t)
			for _, name := range []string{p, s0, s1, s2} {
				d.counts[name] = 1
			}

			maps.Copy(d.errs, row.errs)
			d.parentResult = row.parentResult

			ourUnmount, err := b.UnmountCustomVolume(api.ProjectDefaultName, "c1", nil)
			require.Equal(t, row.wantErr, err)
			require.Equal(t, row.wantUnmount, ourUnmount)
			require.Equal(t, []string{"unmount-snapshot:" + s0, "unmount-snapshot:" + s1, "unmount-snapshot:" + s2, "unmount:" + p}, d.trace)
			require.Equal(t, []bool{false}, d.keepBlockDevs)

			for _, name := range []string{p, s0, s1, s2} {
				require.Zerof(t, d.counts[name], "Acquisitions held on %q", name)
			}
		})
	}
}
