package main

import (
	"net/http"
	"sync"

	internalInstance "github.com/lxc/incus/v7/internal/instance"
	"github.com/lxc/incus/v7/internal/server/db"
	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/project"
	"github.com/lxc/incus/v7/internal/server/state"
	"github.com/lxc/incus/v7/shared/api"
)

var (
	customVolumeReservationsLock sync.Mutex

	// customVolumeBackups counts the backups in progress per custom volume.
	customVolumeBackups = map[customVolumeSnapshotKey]int{}

	// customVolumeChanges counts the restores, refreshes, snapshot deletions and snapshot renames in progress per custom volume.
	customVolumeChanges = map[customVolumeSnapshotKey]int{}
)

// reserveCustomVolumeBackup reserves the volumes against restores, refreshes, snapshot deletions and snapshot renames and returns the release.
func reserveCustomVolumeBackup(keys ...customVolumeSnapshotKey) (func(), error) {
	return reserveCustomVolumes(customVolumeBackups, customVolumeChanges, "Custom volume %q on pool %q can't be backed up while it's being restored or refreshed, or its snapshots are being deleted or renamed", keys)
}

// reserveCustomVolumeChange reserves the volumes against backups and returns the release.
func reserveCustomVolumeChange(keys ...customVolumeSnapshotKey) (func(), error) {
	return reserveCustomVolumes(customVolumeChanges, customVolumeBackups, "Custom volume %q on pool %q is being backed up, it can't be restored or refreshed and its snapshots can't be deleted or renamed", keys)
}

// reserveCustomVolumes counts all of the volumes in counts, or none of them if one is in conflicts, and returns the release.
func reserveCustomVolumes(counts map[customVolumeSnapshotKey]int, conflicts map[customVolumeSnapshotKey]int, refusal string, keys []customVolumeSnapshotKey) (func(), error) {
	customVolumeReservationsLock.Lock()
	defer customVolumeReservationsLock.Unlock()

	for _, key := range keys {
		if conflicts[key] > 0 {
			return nil, api.StatusErrorf(http.StatusConflict, refusal, key.volumeName, key.poolName)
		}
	}

	for _, key := range keys {
		counts[key]++
	}

	return sync.OnceFunc(func() {
		customVolumeReservationsLock.Lock()
		defer customVolumeReservationsLock.Unlock()

		for _, key := range keys {
			counts[key]--
			if counts[key] <= 0 {
				delete(counts, key)
			}
		}
	}), nil
}

// dependentVolumeKeys returns the keys of the instance's dependent volumes.
func dependentVolumeKeys(inst instance.Instance) []customVolumeSnapshotKey {
	instProject := inst.Project()
	projectName := project.StorageVolumeProjectFromRecord(&instProject, db.StoragePoolVolumeTypeCustom)

	var keys []customVolumeSnapshotKey
	_ = inst.ForEachDependentDiskType(func(dev deviceConfig.DeviceNamed) error {
		volName, _ := internalInstance.SplitVolumeSource(dev.Config["source"])
		keys = append(keys, customVolumeSnapshotKey{projectName: projectName, poolName: dev.Config["pool"], volumeName: volName})

		return nil
	})

	return keys
}

// reserveDependentVolumesChange reserves the instance's current dependent volumes, whose snapshots go with the instance's, against backups.
func reserveDependentVolumesChange(s *state.State, projectName string, instanceName string) (func(), error) {
	inst, err := instance.LoadByProjectAndName(s, projectName, instanceName)
	if err != nil {
		return nil, err
	}

	return reserveCustomVolumeChange(dependentVolumeKeys(inst)...)
}
