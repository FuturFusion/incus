package main

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/lxc/incus/v7/internal/server/backup"
	"github.com/lxc/incus/v7/internal/server/db"
	dbCluster "github.com/lxc/incus/v7/internal/server/db/cluster"
	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/state"
	storagePools "github.com/lxc/incus/v7/internal/server/storage"
	"github.com/lxc/incus/v7/internal/version"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/logger"
	"github.com/lxc/incus/v7/shared/revert"
)

var supportedVolumeTypes = []int{db.StoragePoolVolumeTypeContainer, db.StoragePoolVolumeTypeVM, db.StoragePoolVolumeTypeCustom, db.StoragePoolVolumeTypeImage}

func storagePoolVolumeUpdateUsers(ctx context.Context, s *state.State, projectName string, oldPoolName string, oldVol *api.StorageVolume, newPoolName string, newVol *api.StorageVolume) error {
	reverter := revert.New()
	defer reverter.Fail()

	type volumeUser struct {
		inst          db.InstanceArgs
		project       api.Project
		usedByDevices []string
	}

	// Collect the instances using the volume, their updates can't run in the transaction of the callback.
	users := map[int]volumeUser{}
	err := storagePools.VolumeUsedByInstanceDevices(s, oldPoolName, projectName, oldVol, true, func(dbInst db.InstanceArgs, project api.Project, usedByDevices []string) error {
		users[dbInst.ID] = volumeUser{inst: dbInst, project: project, usedByDevices: usedByDevices}

		return nil
	})
	if err != nil {
		return err
	}

	volumes := map[instance.DiskVolume]instance.DiskVolume{{Pool: oldPoolName, Name: oldVol.Name}: {Pool: newPoolName, Name: newVol.Name}}

	for _, user := range users {
		inst, err := instance.Load(s, user.inst, user.project)
		if err != nil {
			return err
		}

		// A restore applies the devices of a snapshot, so they follow the volume too.
		err = storagePoolVolumeUpdateSnapshotUsers(ctx, s, inst, volumes, reverter)
		if err != nil {
			return err
		}

		// Update the instances using the volume with a local (non-expanded) device.
		changed := false
		localDevices := inst.LocalDevices()
		for _, devName := range user.usedByDevices {
			_, exists := localDevices[devName]
			if exists {
				localDevices[devName]["pool"] = newPoolName

				volFields := strings.SplitN(localDevices[devName]["source"], "/", 2)
				volFields[0] = newVol.Name
				localDevices[devName]["source"] = strings.Join(volFields, "/")
				changed = true
			}
		}

		if !changed {
			continue
		}

		args := db.InstanceArgs{
			Architecture: inst.Architecture(),
			Description:  inst.Description(),
			Config:       inst.LocalConfig(),
			Devices:      localDevices,
			Ephemeral:    inst.IsEphemeral(),
			Profiles:     inst.Profiles(),
			Project:      inst.Project().Name,
			Type:         inst.Type(),
			Snapshot:     inst.IsSnapshot(),
		}

		err = inst.Update(args, false)
		if err != nil {
			return err
		}
	}

	// Update all profiles that are using the volume with a device.
	err = storagePools.VolumeUsedByProfileDevices(s, oldPoolName, projectName, oldVol, func(profileID int64, profile api.Profile, p api.Project, usedByDevices []string) error {
		for name, dev := range profile.Devices {
			if slices.Contains(usedByDevices, name) {
				dev["pool"] = newPoolName

				volFields := strings.SplitN(dev["source"], "/", 2)
				volFields[0] = newVol.Name
				dev["source"] = strings.Join(volFields, "/")
			}
		}

		pUpdate := api.ProfilePut{}
		pUpdate.Config = profile.Config
		pUpdate.Description = profile.Description
		pUpdate.Devices = profile.Devices
		err = doProfileUpdate(ctx, s, p, profile.Name, &profile, pUpdate)
		if err != nil {
			return err
		}

		return nil
	})
	if err != nil {
		return err
	}

	reverter.Success()

	return nil
}

// storagePoolVolumeUpdateSnapshotUsers points the snapshot disks of the instance at the volumes replacing theirs, the reverter writes back the previous devices.
func storagePoolVolumeUpdateSnapshotUsers(ctx context.Context, s *state.State, inst instance.Instance, volumes map[instance.DiskVolume]instance.DiskVolume, reverter *revert.Reverter) error {
	snapshots, err := inst.Snapshots()
	if err != nil {
		return err
	}

	for _, snap := range snapshots {
		previous := snap.LocalDevices().Clone()
		devices := previous.Clone()
		if !instance.RemapDiskVolumes(devices, volumes) {
			continue
		}

		snapID := snap.ID()
		snapName := snap.Name()
		err = storagePoolVolumeWriteSnapshotDevices(ctx, s, snapID, devices)
		if err != nil {
			return fmt.Errorf("Failed updating devices of instance snapshot %q: %w", snapName, err)
		}

		reverter.Add(func() {
			logger.WarnOnError(func() error {
				return storagePoolVolumeWriteSnapshotDevices(context.Background(), s, snapID, previous)
			}, "Failed restoring instance snapshot devices", logger.Ctx{"project": inst.Project().Name, "snapshot": snapName})
		})
	}

	return nil
}

// storagePoolVolumeWriteSnapshotDevices replaces the local devices of an instance snapshot in the database.
func storagePoolVolumeWriteSnapshotDevices(ctx context.Context, s *state.State, snapshotID int, devices deviceConfig.Devices) error {
	dbDevices, err := dbCluster.APIToDevices(devices.CloneNative())
	if err != nil {
		return err
	}

	return s.DB.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
		return dbCluster.UpdateDevices(ctx, tx.Tx(), "instances_snapshots", "instance_snapshot", snapshotID, dbDevices)
	})
}

// storagePoolVolumeUsedByGet returns a list of URL resources that use the volume.
func storagePoolVolumeUsedByGet(s *state.State, requestProjectName string, poolName string, vol *db.StorageVolume) ([]string, error) {
	// Handle instance volumes.
	if vol.Type == db.StoragePoolVolumeTypeNameContainer || vol.Type == db.StoragePoolVolumeTypeNameVM {
		volName, snapName, isSnap := api.GetParentAndSnapshotName(vol.Name)
		if isSnap {
			return []string{api.NewURL().Path(version.APIVersion, "instances", volName, "snapshots", snapName).Project(vol.Project).String()}, nil
		}

		return []string{api.NewURL().Path(version.APIVersion, "instances", volName).Project(vol.Project).String()}, nil
	}

	// Handle image volumes.
	if vol.Type == db.StoragePoolVolumeTypeNameImage {
		// Fall back to the volume's project when listing all projects.
		projectName := requestProjectName
		if projectName == "" {
			projectName = vol.Project
		}

		return []string{api.NewURL().Path(version.APIVersion, "images", vol.Name).Project(projectName).Target(vol.Location).String()}, nil
	}

	// Check if the daemon itself is using it.
	frag, err := storagePools.VolumeUsedByDaemon(s, poolName, vol.Name)
	if err != nil {
		return []string{}, err
	}

	if frag != "" {
		return []string{api.NewURL().Path(version.APIVersion).Target(vol.Location).Fragment(frag).String()}, nil
	}

	// Look for instances using this volume.
	volumeUsedBy := []string{}

	// Pass false to expandDevices, as we only want to see instances directly using a volume, rather than their
	// profiles using a volume.
	err = storagePools.VolumeUsedByInstanceDevices(s, poolName, vol.Project, &vol.StorageVolume, false, func(inst db.InstanceArgs, p api.Project, usedByDevices []string) error {
		volumeUsedBy = append(volumeUsedBy, api.NewURL().Path(version.APIVersion, "instances", inst.Name).Project(inst.Project).String())
		return nil
	})
	if err != nil {
		return []string{}, err
	}

	// Match profiles against the volume's own project, the request project may be empty or a non-storage one.
	err = storagePools.VolumeUsedByProfileDevices(s, poolName, vol.Project, &vol.StorageVolume, func(profileID int64, profile api.Profile, p api.Project, usedByDevices []string) error {
		volumeUsedBy = append(volumeUsedBy, api.NewURL().Path(version.APIVersion, "profiles", profile.Name).Project(p.Name).String())
		return nil
	})
	if err != nil {
		return []string{}, err
	}

	return volumeUsedBy, nil
}

func storagePoolVolumeBackupLoadByName(ctx context.Context, s *state.State, projectName, poolName, backupName string) (*backup.VolumeBackup, error) {
	var b db.StoragePoolVolumeBackup

	err := s.DB.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
		var err error
		b, err = tx.GetStoragePoolVolumeBackup(ctx, projectName, poolName, backupName)
		return err
	})
	if err != nil {
		return nil, err
	}

	volumeName, _, _ := strings.Cut(backupName, "/")
	volBackup := backup.NewVolumeBackup(s, projectName, poolName, volumeName, b.ID, b.Name, b.CreationDate, b.ExpiryDate, b.VolumeOnly, b.OptimizedStorage)

	return volBackup, nil
}
