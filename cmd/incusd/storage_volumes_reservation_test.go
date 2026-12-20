package main

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/shared/api"
)

// TestReserveCustomVolumes checks that backups and changes of the same custom volume exclude each other, all volumes or none.
func TestReserveCustomVolumes(t *testing.T) {
	v1 := customVolumeSnapshotKey{projectName: "default", poolName: "pool", volumeName: "v1"}
	v2 := customVolumeSnapshotKey{projectName: "default", poolName: "pool", volumeName: "v2"}
	unrelated := []customVolumeSnapshotKey{
		{projectName: "other", poolName: "pool", volumeName: "v2"},
		{projectName: "default", poolName: "other", volumeName: "v2"},
		{projectName: "default", poolName: "pool", volumeName: "v3"},
	}

	type reserve func(keys ...customVolumeSnapshotKey) (func(), error)

	for _, tt := range []struct {
		name    string
		first   reserve
		second  reserve
		refusal string
	}{
		{name: "backup", first: reserveCustomVolumeBackup, second: reserveCustomVolumeChange, refusal: `Custom volume "v2" on pool "pool" is being backed up, it can't be restored or refreshed and its snapshots can't be deleted or renamed`},
		{name: "change", first: reserveCustomVolumeChange, second: reserveCustomVolumeBackup, refusal: `Custom volume "v2" on pool "pool" can't be backed up while it's being restored or refreshed, or its snapshots are being deleted or renamed`},
		{name: "copy", first: reserveCustomVolumeCopy, second: reserveCustomVolumeChange, refusal: `Custom volume "v2" on pool "pool" is being copied, it can't be restored or refreshed and its snapshots can't be deleted or renamed`},
		{name: "change_copy", first: reserveCustomVolumeChange, second: reserveCustomVolumeCopy, refusal: `Custom volume "v2" on pool "pool" can't be copied while it's being restored or refreshed, or its snapshots are being deleted or renamed`},
	} {
		t.Run(tt.name, func(t *testing.T) {
			release, err := tt.first(v2)
			require.NoError(t, err)
			releaseAgain, err := tt.first(v2)
			require.NoError(t, err)

			// A refusal doesn't keep the volumes before the busy one.
			_, err = tt.second(v1, v2)
			require.EqualError(t, err, tt.refusal)
			require.True(t, api.StatusErrorCheck(err, http.StatusConflict))
			releaseFirst, err := tt.first(v1)
			require.NoError(t, err)
			releaseFirst()

			releaseUnrelated, err := tt.second(unrelated...)
			require.NoError(t, err)
			releaseUnrelated()

			// The volume is free once each of its uses has ended, however often one of them is released.
			release()
			release()
			_, err = tt.second(v2)
			require.EqualError(t, err, tt.refusal)
			releaseAgain()
			releaseSecond, err := tt.second(v1, v2)
			require.NoError(t, err)
			releaseSecond()
		})
	}

	require.Empty(t, customVolumeBackups)
	require.Empty(t, customVolumeChanges)
	require.Empty(t, customVolumeCopies)
}
