//go:build linux && cgo && !agent

package storage

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/storage/drivers"
	"github.com/lxc/incus/v7/shared/api"
)

// issue644Driver is a dir driver whose refresh leaves the volume alone and whose size changes to failSize fail, as on a
// full volume group.
type issue644Driver struct {
	drivers.Driver

	failSize  string
	refreshed bool
}

// RefreshVolume checks that the source fits before the copy starts.
func (d *issue644Driver) RefreshVolume(vol drivers.Volume, srcVol drivers.Volume, srcSnapshots []drivers.Volume, allowInconsistent bool, op *operations.Operation) error {
	d.refreshed = true
	src, err := os.Stat(filepath.Join(srcVol.MountPath(), "root.img"))
	if err != nil {
		return err
	}

	dst, err := os.Stat(filepath.Join(vol.MountPath(), "root.img"))
	if err != nil {
		return err
	}

	if dst.Size() < src.Size() {
		return errors.New("No space left on device")
	}

	return nil
}

// SetVolumeQuota fails for failSize.
func (d *issue644Driver) SetVolumeQuota(vol drivers.Volume, size string, allowUnsafeResize bool, op *operations.Operation) error {
	if size == d.failSize {
		return errors.New("Volume group is full")
	}

	return d.Driver.SetVolumeQuota(vol, size, allowUnsafeResize, op)
}

// issue644Setup returns the pool backend of a name and creates block volumes of the given sizes, whose files have their size.
func issue644Setup(t *testing.T, f *importTestFixture, poolName string, volumes map[string]string) *backend {
	t.Helper()

	loaded, err := LoadByName(f.s, poolName)
	require.NoError(t, err)

	pool, ok := loaded.(*backend)
	require.True(t, ok)

	for name, size := range volumes {
		require.NoError(t, pool.CreateCustomVolume(api.ProjectDefaultName, name, "", map[string]string{"size": size}, drivers.ContentTypeBlock, nil))
	}

	return pool
}

// issue644Sizes returns the recorded size of a custom block volume and the size of its file in MiB.
func issue644Sizes(t *testing.T, pool *backend, name string) (string, int64) {
	t.Helper()

	vol, err := VolumeDBGet(pool, api.ProjectDefaultName, name, drivers.VolumeTypeCustom)
	require.NoError(t, err)

	info, err := os.Stat(importTestDiskPath(pool.name, name))
	require.NoError(t, err)

	return vol.Config["size"], info.Size() >> 20
}

// TestIssue644RefreshSize checks the recorded size and the size on disk.
func TestIssue644RefreshSize(t *testing.T) {
	p := api.ProjectDefaultName

	t.Run("dependent", func(t *testing.T) {
		f := newImportTestFixture(t)
		pool := issue644Setup(t, f, "datapool", map[string]string{"src": "1MiB", "dst": "2MiB"})

		require.NoError(t, pool.refreshCustomVolume(p, p, "dst", "", nil, "datapool", "src", false, false, nil, customVolumeRefreshPrechecked, nil))
		recorded, file := issue644Sizes(t, pool, "dst")
		require.Equal(t, "2MiB", recorded)
		require.EqualValues(t, 2, file)

		require.NoError(t, pool.RefreshCustomVolume(p, p, "dst", "", nil, "datapool", "src", false, false, nil))
		recorded, file = issue644Sizes(t, pool, "dst")
		require.Equal(t, "2MiB", recorded)
		require.EqualValues(t, 2, file)
	})

	t.Run("dependent-grow", func(t *testing.T) {
		f := newImportTestFixture(t)
		pool := issue644Setup(t, f, "datapool", map[string]string{"src": "2MiB", "dst": "1MiB"})

		require.NoError(t, pool.refreshCustomVolume(p, p, "dst", "", nil, "datapool", "src", false, false, nil, customVolumeRefreshPrechecked, nil))
		recorded, file := issue644Sizes(t, pool, "dst")
		require.Equal(t, "2MiB", recorded)
		require.EqualValues(t, 2, file)
	})

	t.Run("check", func(t *testing.T) {
		f := newImportTestFixture(t)
		pool := issue644Setup(t, f, "datapool", map[string]string{"src": "2MiB", "dst": "1MiB"})
		dst, err := VolumeDBGet(pool, p, "dst", drivers.VolumeTypeCustom)
		require.NoError(t, err)

		sizes := make(map[int64]string)
		require.NoError(t, pool.refreshCustomVolume(p, p, "dst", "", nil, "datapool", "src", false, false, nil, customVolumeRefreshCheck, sizes))
		require.NoError(t, pool.refreshCustomVolume(p, p, "src", "", nil, "datapool", "dst", false, false, nil, customVolumeRefreshCheck, sizes))
		require.Equal(t, map[int64]string{dst.ID: "2MiB"}, sizes)
		recorded, file := issue644Sizes(t, pool, "dst")
		require.Equal(t, "1MiB", recorded)
		require.EqualValues(t, 1, file)
	})

	t.Run("room-before-copy", func(t *testing.T) {
		f := newImportTestFixture(t)
		pool := issue644Setup(t, f, "datapool", map[string]string{"src": "2MiB", "dst": "1MiB"})
		driver := &issue644Driver{Driver: pool.driver}
		pool.driver = driver

		require.NoError(t, pool.RefreshCustomVolume(p, p, "dst", "", nil, "datapool", "src", false, false, nil))
		require.True(t, driver.refreshed)
	})

	t.Run("failed-grow", func(t *testing.T) {
		f := newImportTestFixture(t)
		pool := issue644Setup(t, f, "datapool", map[string]string{"src": "2MiB", "dst": "1MiB"})
		driver := &issue644Driver{Driver: pool.driver, failSize: "2MiB"}
		pool.driver = driver

		err := pool.RefreshCustomVolume(p, p, "dst", "", nil, "datapool", "src", false, false, nil)
		require.ErrorContains(t, err, "Volume group is full")
		require.False(t, driver.refreshed)

		recorded, file := issue644Sizes(t, pool, "dst")
		require.Equal(t, "1MiB", recorded)
		require.EqualValues(t, 1, file)
	})

	t.Run("invalid-request-size", func(t *testing.T) {
		f := newImportTestFixture(t)
		issue644Setup(t, f, "datapool", map[string]string{"src": "2MiB"})
		target := issue644Setup(t, f, "otherpool", map[string]string{"dst": "1MiB"})

		require.NoError(t, target.RefreshCustomVolume(p, p, "dst", "", map[string]string{"size": "2MX"}, "datapool", "src", false, false, nil))
		recorded, file := issue644Sizes(t, target, "dst")
		require.Equal(t, "2097152", recorded)
		require.EqualValues(t, 2, file)
	})
}

// TestSizeGivesMoreRoom checks that a refresh never takes an unlimited size, which the project's limits couldn't count.
func TestSizeGivesMoreRoom(t *testing.T) {
	for _, row := range []struct {
		a, b string
		want bool
	}{{"2MiB", "1MiB", true}, {"1MiB", "1MiB", false}, {"0", "1MiB", false}, {"", "1MiB", false}, {"2MiB", "0", false}} {
		require.Equalf(t, row.want, sizeGivesMoreRoom(row.a, row.b), "%q over %q", row.a, row.b)
	}
}
