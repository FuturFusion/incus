package drivers

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"

	storagePools "github.com/lxc/incus/v7/internal/server/storage"
	"github.com/lxc/incus/v7/shared/api"
)

// TestIssue727StartAndVolumeOverwrite checks that the start of a VM and a refresh, restore or move of a volume attached to it refuse each other.
func TestIssue727StartAndVolumeOverwrite(t *testing.T) {
	d, pool, _ := issue705Fixture(t)
	overwrite := func(volName string) (func(), error) {
		return storagePools.ReserveCustomVolumeOverwrite("pool1", api.ProjectDefaultName, volName)
	}

	mounts := 0
	pool.onMount = func() error {
		mounts++

		// The start keeps each volume, whatever its format, until it has ended.
		for _, volName := range []string{"a", "raw"} {
			_, err := overwrite(volName)
			require.EqualError(t, err, `Custom volume "`+volName+`" on pool "pool1" can't be refreshed, restored or moved while an instance that uses it is starting`)
			require.True(t, api.StatusErrorCheck(err, http.StatusConflict))
		}

		release, err := overwrite("other")
		require.NoError(t, err)
		release()

		return errIssue705Mount
	}

	release, err := overwrite("raw")
	require.NoError(t, err)
	err = d.start(false, nil, nil)
	require.EqualError(t, err, `Can't start the instance while its custom volume "raw" on pool "pool1" is being refreshed, restored or moved`)
	require.Zero(t, mounts)

	// A refused start keeps nothing.
	other, err := overwrite("a")
	require.NoError(t, err)
	other()
	release()

	err = d.start(false, nil, nil)
	require.ErrorIs(t, err, errIssue705Mount)
	require.Equal(t, 1, mounts)
	release, err = overwrite("raw")
	require.NoError(t, err, "The failed start still keeps the volume")
	release()
}
