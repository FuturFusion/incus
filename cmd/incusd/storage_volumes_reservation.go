package main

import (
	"net/http"
	"sync"

	internalInstance "github.com/lxc/incus/v7/internal/instance"
	"github.com/lxc/incus/v7/internal/server/db"
	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/operationlock"
	"github.com/lxc/incus/v7/internal/server/project"
	"github.com/lxc/incus/v7/internal/server/state"
	storagePools "github.com/lxc/incus/v7/internal/server/storage"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/revert"
)

var (
	customVolumeReservationsLock sync.Mutex

	// customVolumeBackups counts the backups in progress per custom volume.
	customVolumeBackups = map[customVolumeSnapshotKey]int{}

	// customVolumeChanges counts the restores, snapshot deletions and snapshot renames in progress per custom volume.
	customVolumeChanges = map[customVolumeSnapshotKey]int{}

	// customVolumeRefreshes counts the refreshes and first copies writing a custom volume.
	customVolumeRefreshes = map[customVolumeSnapshotKey]int{}

	// customVolumeSnapshotCreations counts the snapshot creations in progress per custom volume.
	customVolumeSnapshotCreations = map[customVolumeSnapshotKey]int{}

	// customVolumeCopies counts the copies, moves and refreshes reading a custom volume.
	customVolumeCopies = map[customVolumeSnapshotKey]int{}

	// customVolumeMoves counts the moves in progress per custom volume, which delete the volume at their end.
	customVolumeMoves = map[customVolumeSnapshotKey]int{}
)

// customVolumeConflict is a kind of reservation that refuses another, with the text of the refusal.
type customVolumeConflict struct {
	counts  map[customVolumeSnapshotKey]int
	refusal string
}

// reserveCustomVolumeBackup reserves the volumes against restores, refreshes, moves, snapshot deletions and snapshot renames and returns the release.
func reserveCustomVolumeBackup(keys ...customVolumeSnapshotKey) (func(), error) {
	const refusal = "Custom volume %q on pool %q can't be backed up while it's being restored or refreshed, or its snapshots are being deleted or renamed"

	return reserveCustomVolumes(customVolumeBackups, keys, customVolumeConflict{customVolumeChanges, refusal}, customVolumeConflict{customVolumeRefreshes, refusal},
		customVolumeConflict{customVolumeMoves, "Custom volume %q on pool %q can't be backed up while it's being moved"})
}

// reserveCustomVolumeCopy reserves the volumes that a copy, move or refresh reads against restores, refreshes, snapshot deletions and snapshot renames and returns the release.
func reserveCustomVolumeCopy(keys ...customVolumeSnapshotKey) (func(), error) {
	const refusal = "Custom volume %q on pool %q can't be copied while it's being restored or refreshed, or its snapshots are being deleted or renamed"

	return reserveCustomVolumes(customVolumeCopies, keys, customVolumeConflict{customVolumeChanges, refusal}, customVolumeConflict{customVolumeRefreshes, refusal})
}

// Refusals of a change or refresh of a custom volume.
const (
	customVolumeBackupRefusal = "Custom volume %q on pool %q is being backed up, it can't be restored or refreshed and its snapshots can't be deleted or renamed"
	customVolumeCopyRefusal   = "Custom volume %q on pool %q is being copied, it can't be restored or refreshed and its snapshots can't be deleted or renamed"
)

// reserveCustomVolumeChange reserves the volumes that are restored, or whose snapshots are deleted or renamed, against backups, copies and refreshes and returns the release.
func reserveCustomVolumeChange(keys ...customVolumeSnapshotKey) (func(), error) {
	return reserveCustomVolumes(customVolumeChanges, keys,
		customVolumeConflict{customVolumeBackups, customVolumeBackupRefusal},
		customVolumeConflict{customVolumeCopies, customVolumeCopyRefusal},
		customVolumeConflict{customVolumeRefreshes, "Custom volume %q on pool %q is being refreshed, it can't be restored and its snapshots can't be deleted or renamed"})
}

// reserveCustomVolumeRefresh reserves the volumes that a refresh or their first copy writes against backups, copies, restores and all changes of their snapshots and returns the release.
func reserveCustomVolumeRefresh(keys ...customVolumeSnapshotKey) (func(), error) {
	return reserveCustomVolumes(customVolumeRefreshes, keys,
		customVolumeConflict{customVolumeBackups, customVolumeBackupRefusal},
		customVolumeConflict{customVolumeCopies, customVolumeCopyRefusal},
		customVolumeConflict{customVolumeChanges, "Custom volume %q on pool %q can't be refreshed while it's being restored, or its snapshots are being deleted or renamed"},
		customVolumeConflict{customVolumeSnapshotCreations, "Custom volume %q on pool %q can't be refreshed while a snapshot of it is being created"})
}

// reserveCustomVolumeSnapshotCreation reserves the volumes that a snapshot is created of against refreshes and moves and returns the release. Other changes of the snapshots are waited for instead.
func reserveCustomVolumeSnapshotCreation(keys ...customVolumeSnapshotKey) (func(), error) {
	return reserveCustomVolumes(customVolumeSnapshotCreations, keys,
		customVolumeConflict{customVolumeRefreshes, "Snapshots of custom volume %q on pool %q can't be created while a copy or refresh writes to it"},
		customVolumeConflict{customVolumeMoves, "Snapshots of custom volume %q on pool %q can't be created while it's being moved"})
}

// reserveCustomVolumeMove reserves a volume until its move has deleted it: as a copy source, against what would lose data with it, and against the start of an
// instance that uses it. It returns the release, or refuses if a running instance uses the volume.
func reserveCustomVolumeMove(s *state.State, projectName string, poolName string, vol *api.StorageVolume) (func(), error) {
	reverter := revert.New()
	defer reverter.Fail()

	key := customVolumeSnapshotKey{projectName: projectName, poolName: poolName, volumeName: vol.Name}
	release, err := reserveCustomVolumes(customVolumeMoves, []customVolumeSnapshotKey{key},
		customVolumeConflict{customVolumeMoves, "Custom volume %q on pool %q is already being moved"},
		customVolumeConflict{customVolumeBackups, "Custom volume %q on pool %q can't be moved while it's being backed up"},
		customVolumeConflict{customVolumeCopies, "Custom volume %q on pool %q can't be moved while it's being copied"},
		customVolumeConflict{customVolumeSnapshotCreations, "Custom volume %q on pool %q can't be moved while a snapshot of it is being created"})
	if err != nil {
		return nil, err
	}

	reverter.Add(release)

	release, err = reserveCustomVolumeCopy(key)
	if err != nil {
		return nil, err
	}

	reverter.Add(release)

	release, err = storagePools.ReserveCustomVolumeOverwrite(poolName, projectName, vol.Name)
	if err != nil {
		return nil, err
	}

	reverter.Add(release)

	err = storagePools.CheckCustomVolumeUnused(s, poolName, projectName, vol, "move")
	if err != nil {
		return nil, err
	}

	releaseAll := reverter.Clone().Fail
	reverter.Success()

	return releaseAll, nil
}

// reserveCustomVolumes counts all of the volumes in counts, or none of them if one is counted by a conflict, and returns the release.
func reserveCustomVolumes(counts map[customVolumeSnapshotKey]int, keys []customVolumeSnapshotKey, conflicts ...customVolumeConflict) (func(), error) {
	customVolumeReservationsLock.Lock()
	defer customVolumeReservationsLock.Unlock()

	for _, key := range keys {
		for _, conflict := range conflicts {
			if conflict.counts[key] > 0 {
				return nil, api.StatusErrorf(http.StatusConflict, conflict.refusal, key.volumeName, key.poolName)
			}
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

// reserveDependentVolumesChange reserves the instance's current dependent volumes, whose snapshots go with the instance's, against backups, copies and refreshes.
func reserveDependentVolumesChange(s *state.State, projectName string, instanceName string) (func(), error) {
	inst, err := instance.LoadByProjectAndName(s, projectName, instanceName)
	if err != nil {
		return nil, err
	}

	return reserveCustomVolumeChange(dependentVolumeKeys(inst)...)
}

// reserveDependentVolumesRefresh reserves the instance's current dependent volumes, which are refreshed with the instance, against everything else that changes or reads them.
func reserveDependentVolumesRefresh(s *state.State, projectName string, instanceName string) (func(), error) {
	inst, err := instance.LoadByProjectAndName(s, projectName, instanceName)
	if err != nil {
		return nil, err
	}

	return reserveCustomVolumeRefresh(dependentVolumeKeys(inst)...)
}

// reserveInstanceCopySource reserves an instance, the parent of a snapshot, that a copy, move or refresh reads, with the dependent volumes it copies, against
// restores, refreshes, deletions and renames of their snapshots, and returns the release.
func reserveInstanceCopySource(inst instance.Instance) (func(), error) {
	parentName, _, _ := api.GetParentAndSnapshotName(inst.Name())
	releaseInstance, err := operationlock.ReserveCopySource(inst.Project().Name, parentName)
	if err != nil {
		return nil, err
	}

	// A snapshot is copied with the dependent volumes it has itself.
	releaseVolumes, err := reserveCustomVolumeCopy(dependentVolumeKeys(inst)...)
	if err != nil {
		releaseInstance()
		return nil, err
	}

	return func() {
		releaseVolumes()
		releaseInstance()
	}, nil
}

// reserveCustomVolumeCopySource reserves a custom volume, the parent of a snapshot, that a copy, move or refresh reads, against restores, refreshes,
// deletions and renames of its snapshots, and returns the release.
func reserveCustomVolumeCopySource(projectName string, poolName string, volName string) (func(), error) {
	parentName, _, _ := api.GetParentAndSnapshotName(volName)

	return reserveCustomVolumeCopy(customVolumeSnapshotKey{projectName: projectName, poolName: poolName, volumeName: parentName})
}
