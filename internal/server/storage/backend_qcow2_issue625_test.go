//go:build linux && cgo && !agent

package storage

import (
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/linux"
	"github.com/lxc/incus/v7/internal/server/storage/drivers"
	"github.com/lxc/incus/v7/shared/api"
)

// issue625Mounted lets the running instance hold a snapshot of the fixture's VM mounted, and returns the snapshot's config volume.
func issue625Mounted(t *testing.T, vol drivers.Volume, snapVol drivers.Volume) drivers.Volume {
	t.Helper()

	fsVol := snapVol.NewVMBlockFilesystemVolume()
	require.NoError(t, os.MkdirAll(filepath.Dir(fsVol.MountPath()), 0o700))
	require.NoError(t, os.Symlink("/proc", fsVol.MountPath()))
	require.NoError(t, os.MkdirAll(filepath.Join(vol.MountPath()+".incustmp", drivers.Qcow2ConfigVolumeBase+"-snap0"), 0o700))
	snapVol.MountRefCountIncrement()
	fsVol.MountRefCountIncrement()
	t.Cleanup(func() {
		for _, v := range []drivers.Volume{snapVol, fsVol} {
			for v.MountInUse() {
				v.MountRefCountDecrement()
			}
		}
	})

	return fsVol
}

// issue625References returns the references on a snapshot's volumes.
func issue625References(vols ...drivers.Volume) []uint {
	counts := []uint{}
	for _, v := range vols {
		v.MountRefCountIncrement()
		counts = append(counts, v.MountRefCountDecrement())
	}

	return counts
}

// TestIssue625NamesDuringCopy checks that a daemon or host that dies while a live deletion copies data leaves every volume under its own name.
func TestIssue625NamesDuringCopy(t *testing.T) {
	t.Run("newest", func(t *testing.T) {
		f := newIssue153Fixture(t, false)
		copies := 0
		f.running.copying = func() {
			copies++
			require.Equal(t, "snapshot", f.marker(t, f.paths[0]))
			require.Equal(t, "head", f.marker(t, f.paths[1]), "The disk has no volume under its name")
			require.Empty(t, f.marker(t, f.paths[2]))
		}

		err := f.b.DeleteCustomVolumeSnapshot(api.ProjectDefaultName, "vol/snap0", nil)
		require.NoError(t, err)
		require.Equal(t, 1, copies)
		require.Equal(t, [][2]string{{"", "head"}}, f.observed, "The disk's name must not refer to the old head at the switch")
		require.Equal(t, "merged", f.marker(t, f.paths[1]))
	})

	t.Run("older", func(t *testing.T) {
		f := issue256NewFixture(t, false)
		copies := 0
		f.running.copying = func() {
			copies++
			require.Equal(t, [4]string{"snap0", "snap1", "", "head"}, f.markers(t), "A layer of the disk has no volume under its name")
		}

		err := f.b.DeleteCustomVolumeSnapshot(api.ProjectDefaultName, "vol/snap0", nil)
		require.NoError(t, err)
		require.Equal(t, 1, copies)
		require.Equal(t, [4]string{"", "merged", "", "head"}, f.markers(t))
	})
}

// TestIssue625ConfigInUse checks that a copy with the snapshot's config mounted refuses a live deletion before anything is merged, and that the deletion works once it's done.
func TestIssue625ConfigInUse(t *testing.T) {
	f := newIssue153Fixture(t, true)
	fsVol := issue625Mounted(t, f.vol, f.snapVol)

	// The copy takes its own references.
	f.snapVol.MountRefCountIncrement()
	fsVol.MountRefCountIncrement()

	snapshot := &issue153Instance{name: "vm1/snap0"}
	for range 2 {
		err := f.b.DeleteInstanceSnapshot(snapshot, false, nil)
		require.ErrorIs(t, err, drivers.ErrInUse)
		require.EqualError(t, err, `Failed releasing snapshot "vm1/snap0" for its deletion: In use`)
		require.Empty(t, f.observed, "The snapshot was merged")
		require.Equal(t, []string{"snapshot", "head", ""}, []string{f.marker(t, f.paths[0]), f.marker(t, f.paths[1]), f.marker(t, f.paths[2])})
		require.Equal(t, []uint{2, 2}, issue625References(f.snapVol, fsVol))
		_, err = VolumeDBGet(f.b, api.ProjectDefaultName, snapshot.Name(), drivers.VolumeTypeVM)
		require.NoError(t, err)
	}

	f.snapVol.MountRefCountDecrement()
	fsVol.MountRefCountDecrement()

	err := f.b.DeleteInstanceSnapshot(snapshot, false, nil)
	require.NoError(t, err)
	require.Equal(t, "merged", f.marker(t, f.paths[1]))
	require.Equal(t, []uint{0, 0}, issue625References(f.snapVol, fsVol))
	_, err = VolumeDBGet(f.b, api.ProjectDefaultName, snapshot.Name(), drivers.VolumeTypeVM)
	require.True(t, api.StatusErrorCheck(err, http.StatusNotFound), "%v", err)
}

// TestIssue625References checks which references a running VM holds on a snapshot during a live deletion and after one that failed.
func TestIssue625References(t *testing.T) {
	for _, fail := range []bool{false, true} {
		t.Run(map[bool]string{false: "merged", true: "failed"}[fail], func(t *testing.T) {
			f := newIssue153Fixture(t, true)
			fsVol := issue625Mounted(t, f.vol, f.snapVol)
			if fail {
				f.commitError = errors.New("commit refused")
			}

			copies := 0
			f.running.copying = func() {
				copies++

				// QEMU has the snapshot's volume open, so a copy that ends now must not be the last one to use it.
				require.Equal(t, []uint{1, 0}, issue625References(f.snapVol, fsVol))
				require.False(t, linux.IsMountPoint(fsVol.MountPath()))
			}

			err := f.b.DeleteInstanceSnapshot(&issue153Instance{name: "vm1/snap0"}, false, nil)
			require.Equal(t, 1, copies)
			if !fail {
				require.NoError(t, err)
				require.Equal(t, []uint{0, 0}, issue625References(f.snapVol, fsVol))
				require.Empty(t, f.driver.mounts)
				return
			}

			require.ErrorIs(t, err, f.commitError)
			require.Equal(t, []uint{1, 1}, issue625References(f.snapVol, fsVol))
			require.True(t, linux.IsMountPoint(fsVol.MountPath()))
			require.Len(t, f.driver.mounts, 1)
			require.Equal(t, fsVol.Type(), f.driver.mounts[0].Type())
			require.Equal(t, drivers.ContentTypeFS, f.driver.mounts[0].ContentType())
			require.Equal(t, drivers.BlockVolumeTypeQcow2, f.driver.mounts[0].ExpandedConfig("block.type"))

			f.commitError = nil
			require.NoError(t, f.b.DeleteInstanceSnapshot(&issue153Instance{name: "vm1/snap0"}, false, nil))
			require.Equal(t, []uint{0, 0}, issue625References(f.snapVol, fsVol))
		})
	}
}

// TestIssue625UnmountFailure checks that a config unmount that goes through and then fails is undone, and that the deletion can be retried.
func TestIssue625UnmountFailure(t *testing.T) {
	f := newIssue153Fixture(t, true)
	fsVol := issue625Mounted(t, f.vol, f.snapVol)
	flag := filepath.Join(f.d.dir, "fail-after-unmount")
	require.NoError(t, os.WriteFile(flag, nil, 0o600))

	snapshot := &issue153Instance{name: "vm1/snap0"}
	err := f.b.DeleteInstanceSnapshot(snapshot, false, nil)
	require.ErrorContains(t, err, "injected failure after unmount")
	require.Empty(t, f.observed, "The snapshot was merged")
	require.Equal(t, []uint{1, 1}, issue625References(f.snapVol, fsVol))
	require.True(t, linux.IsMountPoint(fsVol.MountPath()))

	require.NoError(t, os.Remove(flag))
	require.NoError(t, f.b.DeleteInstanceSnapshot(snapshot, false, nil))
	require.Equal(t, []uint{0, 0}, issue625References(f.snapVol, fsVol))
}
