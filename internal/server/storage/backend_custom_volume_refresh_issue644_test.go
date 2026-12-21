//go:build linux && cgo && !agent

package storage

import (
	"errors"
	"os"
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

	failSize string
}

// RefreshVolume does nothing.
func (d *issue644Driver) RefreshVolume(vol drivers.Volume, srcVol drivers.Volume, srcSnapshots []drivers.Volume, allowInconsistent bool, op *operations.Operation) error {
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

// TestIssue644RefreshSize checks the size of a refreshed custom volume where the REST tests can't: a dependent volume's
// refresh, a failed final grow and an invalid request size.
func TestIssue644RefreshSize(t *testing.T) {
	p := api.ProjectDefaultName

	t.Run("dependent", func(t *testing.T) {
		f := newImportTestFixture(t)
		pool := issue644Setup(t, f, "datapool", map[string]string{"src": "1MiB", "dst": "2MiB"})

		// The refresh of an instance leaves its dependent volume's size to the driver, as before.
		require.NoError(t, pool.refreshCustomVolume(p, p, "dst", "", nil, "datapool", "src", false, false, nil, customVolumeRefreshPrechecked))
		recorded, file := issue644Sizes(t, pool, "dst")
		require.Equal(t, "2MiB", recorded)
		require.EqualValues(t, 1, file)

		require.NoError(t, pool.RefreshCustomVolume(p, p, "dst", "", nil, "datapool", "src", false, false, nil))
		recorded, file = issue644Sizes(t, pool, "dst")
		require.Equal(t, "2MiB", recorded)
		require.EqualValues(t, 2, file)
	})

	t.Run("failed-grow", func(t *testing.T) {
		f := newImportTestFixture(t)
		pool := issue644Setup(t, f, "datapool", map[string]string{"src": "2MiB", "dst": "1MiB"})
		pool.driver = &issue644Driver{Driver: pool.driver, failSize: "2MiB"}

		err := pool.RefreshCustomVolume(p, p, "dst", "", nil, "datapool", "src", false, false, nil)
		require.ErrorContains(t, err, "Volume group is full")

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
