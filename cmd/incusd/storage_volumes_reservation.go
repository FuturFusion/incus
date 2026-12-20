package main

import (
	"context"
	"net/http"
	"sync"

	internalInstance "github.com/lxc/incus/v7/internal/instance"
	"github.com/lxc/incus/v7/internal/server/db"
	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/instance/operationlock"
	"github.com/lxc/incus/v7/internal/server/project"
	"github.com/lxc/incus/v7/internal/server/response"
	"github.com/lxc/incus/v7/internal/server/state"
	storageDrivers "github.com/lxc/incus/v7/internal/server/storage/drivers"
	"github.com/lxc/incus/v7/shared/api"
)

var (
	customVolumeReservationsLock sync.Mutex

	// customVolumeBackups counts the backups in progress per custom volume.
	customVolumeBackups = map[customVolumeSnapshotKey]int{}

	// customVolumeChanges counts the restores, refreshes, snapshot deletions and snapshot renames in progress per custom volume.
	customVolumeChanges = map[customVolumeSnapshotKey]int{}

	// customVolumeCopies counts the copies, moves and refreshes reading the qcow2 layers of a custom volume.
	customVolumeCopies = map[customVolumeSnapshotKey]int{}
)

// customVolumeConflict is a kind of reservation that refuses another, with the text of the refusal.
type customVolumeConflict struct {
	counts  map[customVolumeSnapshotKey]int
	refusal string
}

// reserveCustomVolumeBackup reserves the volumes against restores, refreshes, snapshot deletions and snapshot renames and returns the release.
func reserveCustomVolumeBackup(keys ...customVolumeSnapshotKey) (func(), error) {
	return reserveCustomVolumes(customVolumeBackups, keys, customVolumeConflict{customVolumeChanges, "Custom volume %q on pool %q can't be backed up while it's being restored or refreshed, or its snapshots are being deleted or renamed"})
}

// reserveCustomVolumeCopy reserves the volumes whose qcow2 layers a copy, move or refresh reads against restores, refreshes, snapshot deletions and snapshot renames and returns the release.
func reserveCustomVolumeCopy(keys ...customVolumeSnapshotKey) (func(), error) {
	return reserveCustomVolumes(customVolumeCopies, keys, customVolumeConflict{customVolumeChanges, "Custom volume %q on pool %q can't be copied while it's being restored or refreshed, or its snapshots are being deleted or renamed"})
}

// reserveCustomVolumeChange reserves the volumes against backups and copies and returns the release.
func reserveCustomVolumeChange(keys ...customVolumeSnapshotKey) (func(), error) {
	return reserveCustomVolumes(customVolumeChanges, keys,
		customVolumeConflict{customVolumeBackups, "Custom volume %q on pool %q is being backed up, it can't be restored or refreshed and its snapshots can't be deleted or renamed"},
		customVolumeConflict{customVolumeCopies, "Custom volume %q on pool %q is being copied, it can't be restored or refreshed and its snapshots can't be deleted or renamed"})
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

// reserveDependentVolumesChange reserves the instance's current dependent volumes, whose snapshots go with the instance's, against backups.
func reserveDependentVolumesChange(s *state.State, projectName string, instanceName string) (func(), error) {
	inst, err := instance.LoadByProjectAndName(s, projectName, instanceName)
	if err != nil {
		return nil, err
	}

	return reserveCustomVolumeChange(dependentVolumeKeys(inst)...)
}

// reserveInstanceCopySource reserves an instance, the parent of a snapshot, whose qcow2 layers a copy, move or refresh reads, with the qcow2 volumes among
// the dependent volumes it copies, against deletions, renames and restores of their snapshots, and returns the release. Without qcow2 volumes nothing is reserved.
func reserveInstanceCopySource(s *state.State, inst instance.Instance) (func(), error) {
	if inst.Type() != instancetype.VM {
		return func() {}, nil
	}

	// A snapshot has the root disk of its parent.
	_, rootDisk, err := internalInstance.GetRootDiskDevice(inst.ExpandedDevices().CloneNative())
	if err != nil {
		return nil, err
	}

	projectName := inst.Project().Name
	parentName, _, _ := api.GetParentAndSnapshotName(inst.Name())
	qcow2, err := volumeUsesQcow2(s, rootDisk["pool"], projectName, db.StoragePoolVolumeTypeVM, parentName)
	if err != nil {
		return nil, err
	}

	// A snapshot is copied with the dependent volumes it has itself.
	var volumes []customVolumeSnapshotKey
	for _, key := range dependentVolumeKeys(inst) {
		qcow2Volume, err := volumeUsesQcow2(s, key.poolName, key.projectName, db.StoragePoolVolumeTypeCustom, key.volumeName)
		if err != nil {
			return nil, err
		}

		if qcow2Volume {
			volumes = append(volumes, key)
		}
	}

	if !qcow2 && len(volumes) == 0 {
		return func() {}, nil
	}

	releaseInstance, err := operationlock.ReserveCopySource(projectName, parentName)
	if err != nil {
		return nil, err
	}

	releaseVolumes, err := reserveCustomVolumeCopy(volumes...)
	if err != nil {
		releaseInstance()
		return nil, err
	}

	return func() {
		releaseVolumes()
		releaseInstance()
	}, nil
}

// reserveCustomVolumeCopySource reserves a custom volume, the parent of a snapshot, whose qcow2 layers a copy, move or refresh reads, against deletions,
// renames and restores of its snapshots, and returns the release. Other volumes aren't reserved.
func reserveCustomVolumeCopySource(s *state.State, projectName string, poolName string, volName string) (func(), error) {
	parentName, _, _ := api.GetParentAndSnapshotName(volName)
	qcow2, err := volumeUsesQcow2(s, poolName, projectName, db.StoragePoolVolumeTypeCustom, parentName)
	if err != nil || !qcow2 {
		return func() {}, err
	}

	return reserveCustomVolumeCopy(customVolumeSnapshotKey{projectName: projectName, poolName: poolName, volumeName: parentName})
}

// volumeUsesQcow2 returns whether the record of a volume says that it is a qcow2 volume.
func volumeUsesQcow2(s *state.State, poolName string, projectName string, volType int, volName string) (bool, error) {
	var vol *db.StorageVolume
	err := s.DB.Cluster.Transaction(context.TODO(), func(ctx context.Context, tx *db.ClusterTx) error {
		poolID, err := tx.GetStoragePoolID(ctx, poolName)
		if err != nil {
			return err
		}

		vol, err = tx.GetStoragePoolVolume(ctx, poolID, projectName, volType, volName, true)
		return err
	})

	// Without a record there is nothing to copy, and the copy reports that itself.
	if response.IsNotFoundError(err) {
		return false, nil
	}

	if err != nil {
		return false, err
	}

	return vol.Config["block.type"] == storageDrivers.BlockVolumeTypeQcow2, nil
}
