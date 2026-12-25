package main

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/kballard/go-shellquote"
	ociSpecs "github.com/opencontainers/runtime-spec/specs-go"

	internalInstance "github.com/lxc/incus/v7/internal/instance"
	"github.com/lxc/incus/v7/internal/server/auth"
	"github.com/lxc/incus/v7/internal/server/cluster"
	"github.com/lxc/incus/v7/internal/server/db"
	dbCluster "github.com/lxc/incus/v7/internal/server/db/cluster"
	"github.com/lxc/incus/v7/internal/server/db/operationtype"
	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/internal/server/instance"
	instanceDrivers "github.com/lxc/incus/v7/internal/server/instance/drivers"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/instance/operationlock"
	"github.com/lxc/incus/v7/internal/server/locking"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/project"
	"github.com/lxc/incus/v7/internal/server/state"
	storagePools "github.com/lxc/incus/v7/internal/server/storage"
	"github.com/lxc/incus/v7/internal/server/task"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/logger"
	"github.com/lxc/incus/v7/shared/revert"
	"github.com/lxc/incus/v7/shared/util"
)

// Helper functions

// instanceCreateAsEmpty creates an empty instance.
func instanceCreateAsEmpty(s *state.State, args db.InstanceArgs, op *operations.Operation) (instance.Instance, error) {
	reverter := revert.New()
	defer reverter.Fail()

	// Create the instance record.
	inst, instOp, cleanup, err := instance.CreateInternal(s, args, op, true, true, false)
	if err != nil {
		return nil, fmt.Errorf("Failed creating instance record: %w", err)
	}

	reverter.Add(cleanup)
	defer instOp.Done(err)

	pool, err := storagePools.LoadByInstance(s, inst)
	if err != nil {
		return nil, fmt.Errorf("Failed loading instance storage pool: %w", err)
	}

	err = pool.CreateInstance(inst, nil)
	if err != nil {
		return nil, fmt.Errorf("Failed creating instance: %w", err)
	}

	reverter.Add(func() { _ = inst.Delete(true, true) })

	err = inst.UpdateBackupFile()
	if err != nil {
		return nil, err
	}

	reverter.Success()
	return inst, nil
}

// instanceImageTransfer transfers an image from another cluster node.
func instanceImageTransfer(s *state.State, r *http.Request, projectName string, hash string, nodeAddress string) error {
	logger.Debugf("Transferring image %q from node %q", hash, nodeAddress)
	client, err := cluster.Connect(nodeAddress, s.Endpoints.NetworkCert(), s.ServerCert(), r, false)
	if err != nil {
		return err
	}

	client = client.UseProject(projectName)

	err = imageImportFromNode(filepath.Join(s.OS.VarDir, "images"), client, hash)
	if err != nil {
		return err
	}

	return nil
}

func ensureImageIsLocallyAvailable(ctx context.Context, s *state.State, r *http.Request, img *api.Image, projectName string) error {
	// Check if the image is available locally or it's on another member.
	// Ensure we are the only ones operating on this image. Otherwise another instance created at the same
	// time may also arrive at the conclusion that the image doesn't exist on this cluster member and then
	// think it needs to download the image and store the record in the database as well, which will lead to
	// duplicate record errors.
	unlock, err := imageOperationLock(ctx, img.Fingerprint)
	if err != nil {
		return err
	}

	defer unlock()

	var memberAddress string

	err = s.DB.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
		memberAddress, err = tx.LocateImage(ctx, img.Fingerprint)

		return err
	})
	if err != nil {
		return fmt.Errorf("Failed locating image %q: %w", img.Fingerprint, err)
	}

	if memberAddress != "" {
		// The image is available from another node, let's try to import it.
		err = instanceImageTransfer(s, r, projectName, img.Fingerprint, memberAddress)
		if err != nil {
			return fmt.Errorf("Failed transferring image %q from %q: %w", img.Fingerprint, memberAddress, err)
		}

		err = s.DB.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
			// As the image record already exists in the project, just add the node ID to the image.
			return tx.AddImageToLocalNode(ctx, projectName, img.Fingerprint)
		})
		if err != nil {
			return fmt.Errorf("Failed adding transferred image %q record to local cluster member: %w", img.Fingerprint, err)
		}
	}

	return nil
}

// instanceCreateFromImage creates an instance from a rootfs image.
func instanceCreateFromImage(ctx context.Context, s *state.State, img *api.Image, args db.InstanceArgs, op *operations.Operation) error {
	reverter := revert.New()
	defer reverter.Fail()

	// Validate the type of the image matches the type of the instance.
	imgType, err := instancetype.New(img.Type)
	if err != nil {
		return err
	}

	if imgType != args.Type {
		return fmt.Errorf("Requested image's type %q doesn't match instance type %q", imgType, args.Type)
	}

	// Set the "image.*" keys.
	if img.Properties != nil {
		for k, v := range img.Properties {
			args.Config[fmt.Sprintf("image.%s", k)] = v
		}
	}

	// Set the BaseImage field (regardless of previous value).
	args.BaseImage = img.Fingerprint

	// Create the instance.
	inst, instOp, cleanup, err := instance.CreateInternal(s, args, op, true, true, false)
	if err != nil {
		return fmt.Errorf("Failed creating instance record: %w", err)
	}

	reverter.Add(cleanup)
	defer instOp.Done(nil)

	err = s.DB.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
		err = tx.UpdateImageLastUseDate(ctx, args.Project, img.Fingerprint, time.Now().UTC())
		if err != nil {
			return fmt.Errorf("Error updating image last use date: %w", err)
		}

		return nil
	})
	if err != nil {
		return err
	}

	pool, err := storagePools.LoadByInstance(s, inst)
	if err != nil {
		return fmt.Errorf("Failed loading instance storage pool: %w", err)
	}

	// Lock this operation to ensure that concurrent image operations don't conflict.
	// Other operations will wait for this one to finish.
	unlock, err := imageOperationLock(ctx, img.Fingerprint)
	if err != nil {
		return err
	}

	defer unlock()

	err = pool.CreateInstanceFromImage(inst, img.Fingerprint, op)
	if err != nil {
		return fmt.Errorf("Failed creating instance from image: %w", err)
	}

	reverter.Add(func() { _ = inst.Delete(true, true) })

	// If dealing with an OCI image, parse the configuration and refresh the backup file.
	if args.Type == instancetype.Container && inst.LocalConfig()["image.type"] == "oci" {
		err = instanceApplyOCIConfig(inst, pool, nil, instOp)
		if err != nil {
			return err
		}

		err = inst.UpdateBackupFile()
		if err != nil {
			return err
		}
	}

	reverter.Success()
	return nil
}

// ociDefaults returns the instance config keys derived from an OCI config.
func ociDefaults(spec *ociSpecs.Spec) map[string]string {
	defaults := map[string]string{}
	if spec == nil {
		return defaults
	}

	if len(spec.Process.Args) > 0 {
		defaults["oci.entrypoint"] = shellquote.Join(spec.Process.Args...)
	}

	if spec.Process.Cwd != "" {
		defaults["oci.cwd"] = spec.Process.Cwd
	}

	defaults["oci.uid"] = fmt.Sprintf("%d", spec.Process.User.UID)
	defaults["oci.gid"] = fmt.Sprintf("%d", spec.Process.User.GID)

	return defaults
}

// instanceOCISpec returns the OCI config of the instance's image, nil for a non-OCI instance.
func instanceOCISpec(inst instance.Instance, pool storagePools.Pool) (*ociSpecs.Spec, error) {
	_, err := pool.MountInstance(inst, nil)
	if err != nil {
		return nil, err
	}

	spec, err := instance.OCISpec(inst.Path())
	if err != nil {
		_ = pool.UnmountInstance(inst, nil)
		return nil, err
	}

	err = pool.UnmountInstance(inst, nil)
	if err != nil {
		return nil, err
	}

	return spec, nil
}

// instanceApplyOCIConfig sets the config keys derived from the instance's OCI image that aren't set yet.
// Keys still holding the values of the previous image are refreshed so only user overrides survive a rebuild.
func instanceApplyOCIConfig(inst instance.Instance, pool storagePools.Pool, previous map[string]string, instOp *operationlock.InstanceOperation) error {
	spec, err := instanceOCISpec(inst, pool)
	if err != nil {
		return err
	}

	config := maps.Clone(inst.LocalConfig())
	profileConfig := db.ExpandInstanceConfig(nil, inst.Profiles())

	if spec != nil {
		config["volatile.container.oci"] = "true"
	}

	// Drop the keys copied from the previous image, they get set again from the new one below.
	for key, value := range previous {
		if config[key] == value {
			delete(config, key)
		}
	}

	// Set the missing keys from the image.
	for key, value := range ociDefaults(spec) {
		if config[key] == "" && profileConfig[key] == "" {
			config[key] = value
		}
	}

	args := db.InstanceArgs{
		Architecture: inst.Architecture(),
		Config:       config,
		Description:  inst.Description(),
		Devices:      inst.LocalDevices(),
		Ephemeral:    inst.IsEphemeral(),
		Profiles:     inst.Profiles(),
		Project:      inst.Project().Name,
		Type:         inst.Type(),
		Snapshot:     inst.IsSnapshot(),
	}

	// Release the exclusive lock, as Update takes the instance operation lock itself.
	instOp.Done(nil)

	return inst.Update(args, false)
}

func instanceRebuildFromImage(ctx context.Context, s *state.State, r *http.Request, inst instance.Instance, img *api.Image, instOp *operationlock.InstanceOperation, op *operations.Operation) error {
	// Validate the type of the image matches the type of the instance.
	imgType, err := instancetype.New(img.Type)
	if err != nil {
		return err
	}

	if imgType != inst.Type() {
		return fmt.Errorf("Requested image's type %q doesn't match instance type %q", imgType, inst.Type())
	}

	err = ensureImageIsLocallyAvailable(ctx, s, r, img, inst.Project().Name)
	if err != nil {
		return err
	}

	// Record the config keys derived from the current OCI image so they can be refreshed.
	var previous map[string]string
	if inst.Type() == instancetype.Container && inst.LocalConfig()["image.type"] == "oci" {
		pool, err := storagePools.LoadByInstance(s, inst)
		if err != nil {
			return err
		}

		spec, err := instanceOCISpec(inst, pool)
		if err != nil {
			logger.Warn("Failed reading the OCI config of the instance being rebuilt", logger.Ctx{"instance": inst.Name(), "project": inst.Project().Name, "err": err})
		} else {
			previous = ociDefaults(spec)
		}
	}

	err = inst.Rebuild(img, op)
	if err != nil {
		return fmt.Errorf("Failed rebuilding instance from image: %w", err)
	}

	// Set any missing config derived from the OCI image.
	if inst.Type() == instancetype.Container && img.Properties["type"] == "oci" {
		pool, err := storagePools.LoadByInstance(s, inst)
		if err != nil {
			return err
		}

		err = instanceApplyOCIConfig(inst, pool, previous, instOp)
		if err != nil {
			return err
		}
	}

	return nil
}

func instanceRebuildFromEmpty(inst instance.Instance, op *operations.Operation) error {
	err := inst.Rebuild(nil, op) // Rebuild as empty.
	if err != nil {
		return fmt.Errorf("Failed rebuilding as an empty instance: %w", err)
	}

	return nil
}

// instanceDropImageMetadata removes a VM's metadata image directory, invalidating
// any dirty bitmaps inherited from another instance or from a backup.
func instanceDropImageMetadata(pool storagePools.Pool, inst instance.Instance, op *operations.Operation) error {
	if inst.Type() != instancetype.VM {
		return nil
	}

	_, err := pool.MountInstance(inst, op)
	if err != nil {
		return err
	}

	defer func() { _ = pool.UnmountInstance(inst, op) }()

	return os.RemoveAll(instanceDrivers.ImageMetadataDir(inst.Path()))
}

// instanceCreateAsCopyOpts options for copying an instance.
type instanceCreateAsCopyOpts struct {
	sourceInstance       instance.Instance // Source instance.
	targetInstance       db.InstanceArgs   // Configuration for new instance.
	instanceOnly         bool              // Only copy the instance and not it's snapshots.
	refresh              bool              // Refresh an existing target instance.
	refreshExcludeOlder  bool              // During refresh, exclude source snapshots earlier than latest target snapshot
	applyTemplateTrigger bool              // Apply deferred TemplateTriggerCopy.
	allowInconsistent    bool              // Ignore some copy errors
}

// isMoveCopy returns whether a copy is part of a move within the project to another pool, which uses a temporary name.
func isMoveCopy(source instance.Instance, target instance.Instance) bool {
	if source.Project().Name != target.Project().Name || source.IsSnapshot() {
		return false
	}

	moveName, err := instance.MoveTemporaryName(source)

	return err == nil && target.Name() == moveName
}

// allowSnapshotCopy checks that the target's project allows the snapshots a copy brings along.
func allowSnapshotCopy(source instance.Instance, target instance.Instance, count int) error {
	if count == 0 {
		return nil
	}

	p := target.Project()
	err := project.AllowSnapshotCreation(&p)
	if err != nil && isMoveCopy(source, target) {
		return nil // The project already has those snapshots.
	}

	return err
}

// instanceRefreshState records the saved state a refreshed instance received and returns whether anything changed.
func instanceRefreshState(s *state.State, inst instance.Instance, args db.InstanceArgs) (bool, error) {
	changes := map[string]string{}
	if args.Stateful && inst.Type() == instancetype.VM {
		// The saved state can only be restored with the boot state it was taken with.
		for _, key := range internalInstance.VMBootStateKeys() {
			changes[key] = args.Config[key]
		}
	}

	if len(changes) == 0 && inst.IsStateful() == args.Stateful {
		return false, nil
	}

	err := s.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		err := tx.UpdateInstanceConfig(inst.ID(), changes)
		if err != nil {
			return err
		}

		return tx.UpdateInstanceStatefulFlag(ctx, inst.ID(), args.Stateful)
	})
	if err != nil {
		return false, fmt.Errorf("Failed updating saved state of refreshed instance: %w", err)
	}

	return true, nil
}

// instanceCreateAsCopy create a new instance by copying from an existing instance.
func instanceCreateAsCopy(s *state.State, opts instanceCreateAsCopyOpts, op *operations.Operation) (_ instance.Instance, retErr error) {
	var inst instance.Instance
	var instOp *operationlock.InstanceOperation
	var err error
	var cleanup revert.Hook

	reverter := revert.New()
	defer reverter.Fail()

	sourceParentName, _, sourceIsSnapshot := api.GetParentAndSnapshotName(opts.sourceInstance.Name())
	if opts.refresh && sourceIsSnapshot && sourceParentName == opts.targetInstance.Name && opts.sourceInstance.Project().Name == opts.targetInstance.Project {
		// The refresh holds the instance below, so only lock its snapshot against its deletion, as a restore does.
		snapOp, err := operationlock.Create(opts.targetInstance.Project, opts.sourceInstance.Name(), op, operationlock.ActionRestoreSource, false, false)
		if err != nil {
			return nil, fmt.Errorf("Snapshot %q can't be copied: %w", opts.sourceInstance.Name(), err)
		}

		defer snapOp.Done(nil)
	} else {
		// Keep the source and its snapshots unchanged while they are read, as a backup does.
		releaseSource, err := reserveInstanceCopySource(opts.sourceInstance)
		if err != nil {
			return nil, err
		}

		defer releaseSource()
	}

	if opts.refresh {
		// Load the target instance.
		inst, err = instance.LoadByProjectAndName(s, opts.targetInstance.Project, opts.targetInstance.Name)
		if err != nil {
			opts.refresh = false // Instance doesn't exist, so switch to copy mode.
		}
	}

	// If we are not in refresh mode, then create a new instance as we are in copy mode.
	if !opts.refresh {
		// Create the instance.
		inst, instOp, cleanup, err = instance.CreateInternal(s, opts.targetInstance, op, true, false, true)
		if err != nil {
			return nil, fmt.Errorf("Failed creating instance record: %w", err)
		}

		reverter.Add(cleanup)
	} else {
		// Keep backups out of the whole refresh, as the instance's own lock can end before it does.
		release, err := operationlock.ReserveRefresh(inst.Project().Name, inst.Name())
		if err != nil {
			return nil, fmt.Errorf("Failed getting exclusive access to target instance: %w", err)
		}

		defer release()

		// The refresh also writes the target's dependent volumes, so none of them may be backed up or changed meanwhile.
		releaseVolumes, err := reserveDependentVolumesRefresh(s, inst.Project().Name, inst.Name())
		if err != nil {
			return nil, fmt.Errorf("Failed getting exclusive access to target instance: %w", err)
		}

		defer releaseVolumes()

		instOp, err = inst.LockExclusive()
		if err != nil {
			return nil, fmt.Errorf("Failed getting exclusive access to target instance: %w", err)
		}
	}

	defer instOp.Done(err)

	// A same-pool refresh copies the data byte for byte, so check the block formats before changing anything.
	if opts.refresh {
		err = storagePools.CheckInstanceRefreshBlockFormat(s, inst, opts.sourceInstance, !opts.instanceOnly && !opts.sourceInstance.IsSnapshot())
		if err != nil {
			return nil, err
		}

		// An instance-only refresh deletes no snapshot, so its dependent volumes are checked here.
		if opts.instanceOnly {
			err = storagePools.CheckInstanceRefreshDependents(s, inst, opts.sourceInstance, false)
			if err != nil {
				return nil, err
			}
		}
	}

	// At this point we have already figured out the instance's root disk device so we can simply retrieve it
	// from the expanded devices.
	instRootDiskDeviceKey, instRootDiskDevice, err := internalInstance.GetRootDiskDevice(inst.ExpandedDevices().CloneNative())
	if err != nil {
		return nil, err
	}

	var snapshots []instance.Instance

	if !opts.instanceOnly {
		var extraSnapshots []instance.Instance

		if opts.refresh {
			// Compare snapshots.
			sourceSnaps, err := opts.sourceInstance.Snapshots()
			if err != nil {
				return nil, err
			}

			sourceSnapshotComparable := make([]storagePools.ComparableSnapshot, 0, len(sourceSnaps))
			for _, sourceSnap := range sourceSnaps {
				_, sourceSnapName, _ := api.GetParentAndSnapshotName(sourceSnap.Name())

				sourceSnapshotComparable = append(sourceSnapshotComparable, storagePools.ComparableSnapshot{
					Name:         sourceSnapName,
					CreationDate: sourceSnap.CreationDate(),
				})
			}

			targetSnaps, err := inst.Snapshots()
			if err != nil {
				return nil, err
			}

			targetSnapshotsComparable := make([]storagePools.ComparableSnapshot, 0, len(targetSnaps))
			for _, targetSnap := range targetSnaps {
				_, targetSnapName, _ := api.GetParentAndSnapshotName(targetSnap.Name())

				targetSnapshotsComparable = append(targetSnapshotsComparable, storagePools.ComparableSnapshot{
					Name:         targetSnapName,
					CreationDate: targetSnap.CreationDate(),
				})
			}

			// A snapshot whose data never arrived, as a refresh that stopped leaves it, is copied again.
			targetPool, err := storagePools.LoadByInstance(s, inst)
			if err != nil {
				return nil, fmt.Errorf("Failed loading instance storage pool: %w", err)
			}

			err = storagePools.MarkMissingInstanceSnapshots(targetPool, inst, sourceSnapshotComparable, targetSnapshotsComparable, op)
			if err != nil {
				return nil, err
			}

			syncSourceSnapshotIndexes, deleteTargetSnapshotIndexes := storagePools.CompareSnapshots(sourceSnapshotComparable, targetSnapshotsComparable, opts.refreshExcludeOlder)

			// Refuse what isn't allowed in the target project before deleting anything.
			err = allowSnapshotCopy(opts.sourceInstance, inst, len(syncSourceSnapshotIndexes))
			if err != nil {
				return nil, err
			}

			// Refuse what the dependent volume refreshes would refuse before deleting anything.
			err = storagePools.CheckInstanceRefreshDependents(s, inst, opts.sourceInstance, len(syncSourceSnapshotIndexes) > 0)
			if err != nil {
				return nil, err
			}

			for _, deleteTargetSnapIndex := range deleteTargetSnapshotIndexes {
				extraSnapshots = append(extraSnapshots, targetSnaps[deleteTargetSnapIndex])
			}

			// Only send the snapshots that need updating.
			snapshots = make([]instance.Instance, 0, len(syncSourceSnapshotIndexes))
			for _, syncSourceSnapIndex := range syncSourceSnapshotIndexes {
				snapshots = append(snapshots, sourceSnaps[syncSourceSnapIndex])
			}
		} else {
			// Get snapshots of source instance.
			snapshots, err = opts.sourceInstance.Snapshots()
			if err != nil {
				return nil, err
			}

			err = allowSnapshotCopy(opts.sourceInstance, inst, len(snapshots))
			if err != nil {
				return nil, err
			}
		}

		var snapInstOps []*operationlock.InstanceOperation
		defer func() {
			for _, snapInstOp := range snapInstOps {
				snapInstOp.Done(nil)
			}
		}()

		// The snapshots refer to the dependent volumes copied for the new instance, matched by volume as device names can change.
		copiedVolumes := &instance.DiskVolumeMap{}
		instDevices := inst.ExpandedDevices()
		err = opts.sourceInstance.ForEachDependentDiskType(func(dev deviceConfig.DeviceNamed) error {
			instDev, ok := instDevices[dev.Name]
			if !ok || instDev["pool"] == "" {
				return nil
			}

			srcVolName, _ := internalInstance.SplitVolumeSource(dev.Config["source"])
			newVolName, _ := internalInstance.SplitVolumeSource(instDev["source"])
			copiedVolumes.Add(instance.DiskVolume{Pool: dev.Config["pool"], Name: srcVolName}, instance.DiskVolume{Pool: instDev["pool"], Name: newVolName})

			return nil
		})
		if err != nil {
			return nil, err
		}

		// Snapshots use their parent's profiles, as when they're loaded.
		profiles := inst.Profiles()

		snapsArgs := make([]db.InstanceArgs, 0, len(snapshots))
		for _, srcSnap := range snapshots {
			snapLocalDevices := srcSnap.LocalDevices().Clone()
			copiedVolumes.Remap(snapLocalDevices)

			// Load snap root disk from expanded devices (in case it doesn't have its own root disk).
			snapExpandedRootDiskDevKey, snapExpandedRootDiskDev, err := internalInstance.GetRootDiskDevice(srcSnap.ExpandedDevices().CloneNative())
			if err == nil {
				// If the expanded devices has a root disk, but its pool doesn't match our new
				// parent instance's pool, then either modify the device if it is local or add a
				// new one to local devices if its coming from the profiles.
				if snapExpandedRootDiskDev["pool"] != instRootDiskDevice["pool"] {
					localRootDiskDev, found := snapLocalDevices[snapExpandedRootDiskDevKey]
					if found {
						// Modify exist local device's pool.
						localRootDiskDev["pool"] = instRootDiskDevice["pool"]
						snapLocalDevices[snapExpandedRootDiskDevKey] = localRootDiskDev
					} else {
						// Add a new local device using parent instance's pool.
						snapLocalDevices[instRootDiskDeviceKey] = map[string]string{
							"type": "disk",
							"path": "/",
							"pool": instRootDiskDevice["pool"],
						}
					}
				}
			} else if errors.Is(err, internalInstance.ErrNoRootDisk) {
				// If no root disk defined in either local devices or profiles, then add one to the
				// snapshot local devices using the same device name from the parent instance.
				snapLocalDevices[instRootDiskDeviceKey] = map[string]string{
					"type": "disk",
					"path": "/",
					"pool": instRootDiskDevice["pool"],
				}
			}

			// If the snapshot has multiple root disk devices, we can't automatically fix this so
			// leave alone so we don't prevent copy.

			fields := strings.SplitN(srcSnap.Name(), internalInstance.SnapshotDelimiter, 2)
			newSnapName := fmt.Sprintf("%s/%s", inst.Name(), fields[1])
			snapsArgs = append(snapsArgs, db.InstanceArgs{
				Architecture: srcSnap.Architecture(),
				Config:       srcSnap.LocalConfig(),
				Type:         opts.sourceInstance.Type(),
				Snapshot:     true,
				Stateful:     srcSnap.IsStateful(),
				Devices:      snapLocalDevices,
				Description:  srcSnap.Description(),
				Ephemeral:    srcSnap.IsEphemeral(),
				Name:         newSnapName,
				Profiles:     profiles,
				Project:      opts.targetInstance.Project,
				ExpiryDate:   srcSnap.ExpiryDate(),
				CreationDate: srcSnap.CreationDate(),
			})
		}

		// The snapshot config comes from the source, check it against the project before deleting anything.
		if !isMoveCopy(opts.sourceInstance, inst) {
			err = s.DB.Cluster.Transaction(context.TODO(), func(ctx context.Context, tx *db.ClusterTx) error {
				return project.AllowSnapshotImport(tx, opts.targetInstance.Project, snapsArgs...)
			})
			if err != nil {
				return nil, err
			}
		}

		// Delete extra snapshots first.
		for _, extraSnapshot := range extraSnapshots {
			err := extraSnapshot.Delete(true, true)
			if err != nil {
				return nil, err
			}
		}

		// Create the snapshots.
		for _, snapInstArgs := range snapsArgs {
			_, snapInstOp, cleanup, err := instance.CreateInternal(s, snapInstArgs, op, true, false, false)
			if err != nil {
				return nil, fmt.Errorf("Failed creating instance snapshot record %q: %w", snapInstArgs.Name, err)
			}

			reverter.Add(cleanup)
			snapInstOps = append(snapInstOps, snapInstOp)
		}
	}

	// Copy the storage volume.
	pool, err := storagePools.LoadByInstance(s, inst)
	if err != nil {
		return nil, fmt.Errorf("Failed loading instance storage pool: %w", err)
	}

	if opts.refresh {
		err = pool.RefreshInstance(inst, opts.sourceInstance, snapshots, opts.allowInconsistent, op)
		if err != nil {
			// Storage kept every refreshed volume and the records of its snapshots, so the snapshot records stay too.
			var incomplete *storagePools.InstanceRefreshIncompleteError
			if errors.As(err, &incomplete) {
				reverter.Success()
			}

			return nil, fmt.Errorf("Refresh instance: %w", err)
		}

		// Every volume is refreshed, so later failures keep the snapshot records and say so.
		reverter.Success()
		defer func(instName string) {
			if retErr != nil {
				retErr = fmt.Errorf("Failed completing the refresh of instance %q after refreshing its volumes: %w", instName, retErr)
			}
		}(inst.Name())

		// Reconcile saved state before later refresh work can fail.
		changed, err := instanceRefreshState(s, inst, opts.targetInstance)
		if err != nil {
			return nil, err
		}

		if changed {
			// Reload so that the backup file records the new flag.
			inst, err = instance.LoadByProjectAndName(s, opts.targetInstance.Project, opts.targetInstance.Name)
			if err != nil {
				return nil, err
			}
		}
	} else {
		err = pool.CreateInstanceFromCopy(inst, opts.sourceInstance, !opts.instanceOnly, opts.allowInconsistent, op)
		if err != nil {
			return nil, fmt.Errorf("Create instance from copy: %w", err)
		}

		reverter.Add(func() { _ = inst.Delete(true, true) })

		if opts.applyTemplateTrigger {
			// Trigger the templates on next start.
			err = inst.DeferTemplateApply(instance.TemplateTriggerCopy)
			if err != nil {
				return nil, err
			}
		}
	}

	// Drop any metadata image inherited from the source instance.
	err = instanceDropImageMetadata(pool, inst, op)
	if err != nil {
		return nil, err
	}

	err = inst.UpdateBackupFile()
	if err != nil {
		return nil, err
	}

	reverter.Success()
	return inst, nil
}

// Load all instances of this nodes under the given project.
func instanceLoadNodeProjectAll(ctx context.Context, s *state.State, projectName string) ([]instance.Instance, error) {
	var err error
	var instances []instance.Instance

	filter := dbCluster.InstanceFilter{Project: &projectName}
	if s.ServerName != "" {
		filter.Node = &s.ServerName
	}

	err = s.DB.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
		return tx.InstanceList(ctx, func(dbInst db.InstanceArgs, p api.Project) error {
			inst, err := instance.Load(s, dbInst, p)
			if err != nil {
				return fmt.Errorf("Failed loading instance %q in project %q: %w", dbInst.Name, dbInst.Project, err)
			}

			instances = append(instances, inst)

			return nil
		}, filter)
	})
	if err != nil {
		return nil, err
	}

	return instances, nil
}

// errInstanceMoved is returned when an instance isn't on this member any more.
var errInstanceMoved = errors.New("Instance is on another cluster member")

// loadReservedInstance loads an instance or snapshot again once its change is admitted, as a move that ended before may have changed it or taken it to another member.
func loadReservedInstance(s *state.State, projectName string, name string) (instance.Instance, error) {
	inst, err := instance.LoadByProjectAndName(s, projectName, name)
	if err != nil {
		return nil, err
	}

	if inst.Location() != s.ServerName {
		return nil, fmt.Errorf("%w: %q in project %q is located on %q", errInstanceMoved, name, projectName, inst.Location())
	}

	return inst, nil
}

var (
	instanceArrivalsLock sync.Mutex

	// instanceArrivals holds the start of the minute in which the move of an instance to this member began, by project and name, until the snapshot task finds the instance here.
	instanceArrivals = map[string]time.Time{}
)

// noteInstanceArrival remembers that an instance is on its way to this member, as its old one refuses its scheduled snapshots during the move.
func noteInstanceArrival(projectName string, instanceName string) {
	instanceArrivalsLock.Lock()
	defer instanceArrivalsLock.Unlock()

	instanceArrivals[project.Instance(projectName, instanceName)] = time.Now().Truncate(time.Minute)
}

// instanceSnapshotsBusy returns errSnapshotsBusy if the instance, or the parent of a snapshot, isn't in a lasting state or one of the locks that a change of its snapshots takes is held.
func instanceSnapshotsBusy(inst instance.Instance) error {
	projectName := inst.Project().Name
	parentName, _, _ := api.GetParentAndSnapshotName(inst.Name())

	op := operationlock.Get(projectName, parentName)
	if op != nil && op.ActionMatch(operationlock.ActionCreate, operationlock.ActionStart, operationlock.ActionRestart, operationlock.ActionRestore, operationlock.ActionMove, operationlock.ActionDelete) {
		return fmt.Errorf("%w: Instance is busy running a %q operation", errSnapshotsBusy, op.Action())
	}

	if instanceDrivers.SnapshotsLocked(projectName, parentName) {
		return errSnapshotsBusy
	}

	_, rootDisk, err := internalInstance.GetRootDiskDevice(inst.ExpandedDevices().CloneNative())
	if err == nil {
		volType, err := storagePools.InstanceTypeToVolumeType(inst.Type())
		if err == nil && storagePools.VolumeSnapshotsLocked(rootDisk["pool"], volType, project.Instance(projectName, parentName)) {
			return errSnapshotsBusy
		}
	}

	return customVolumeSnapshotsBusy(dependentVolumeKeys(inst)...)
}

// checkScheduledSnapshot returns whether the instance wants its scheduled snapshot in its current state, or errSnapshotsBusy if a later run has to tell.
func checkScheduledSnapshot(inst instance.Instance) (bool, error) {
	config := inst.ExpandedConfig()
	if config["snapshots.schedule"] == "" {
		return false, nil
	}

	release, err := operationlock.ReserveSnapshotCreation(inst.Project().Name, inst.Name(), nil)
	if err != nil {
		return false, fmt.Errorf("%w: %w", errSnapshotsBusy, err)
	}

	release()

	err = instanceSnapshotsBusy(inst)
	if err != nil {
		return false, err
	}

	if !util.IsFalseOrEmpty(config["snapshots.schedule.stopped"]) || inst.IsRunning() {
		return true, nil
	}

	// The turn of the instance may still come.
	if instancesStarting.Load() > 0 {
		return false, fmt.Errorf("%w: The server is starting its instances", errSnapshotsBusy)
	}

	return false, nil
}

// autoCreateInstanceSnapshots creates the scheduled snapshots of the instances, and removes those from waiting that no later run has to do.
func autoCreateInstanceSnapshots(ctx context.Context, s *state.State, instances []instance.Instance, waiting map[string]time.Time) error {
	var failures []error

	// Make the snapshots sequentially, a failing instance doesn't stop the others.
	for _, inst := range instances {
		err := ctx.Err()
		if err != nil {
			return errors.Join(append(failures, err)...) // Stop if context is cancelled.
		}

		err = autoCreateInstanceSnapshot(s, inst.Project().Name, inst.Name())
		if errors.Is(err, errSnapshotsBusy) || errors.Is(err, operationlock.ErrSnapshotsLocked) {
			logger.Warn("Put off scheduled instance snapshot", logger.Ctx{"project": inst.Project().Name, "instance": inst.Name(), "err": err})
			continue
		}

		delete(waiting, project.Instance(inst.Project().Name, inst.Name()))
		if err != nil {
			failures = append(failures, err)
		}
	}

	return errors.Join(failures...)
}

// autoCreateInstanceSnapshot creates the scheduled snapshot of an instance, unless the instance left this member or lost its schedule since the listing. It returns errSnapshotsBusy or operationlock.ErrSnapshotsLocked instead of waiting for other work.
func autoCreateInstanceSnapshot(s *state.State, projectName string, instanceName string) error {
	l := logger.AddContext(logger.Ctx{"project": projectName, "instance": instanceName})

	release, err := operationlock.ReserveSnapshotCreation(projectName, instanceName, nil)
	if err != nil {
		// The instance is being moved, migrated or deleted.
		if errors.Is(err, operationlock.ErrSnapshotsLocked) {
			return err
		}

		l.Error("Error reserving instance for its scheduled snapshot", logger.Ctx{"err": err})
		return fmt.Errorf("Error reserving instance %q (project %q) for its scheduled snapshot: %w", instanceName, projectName, err)
	}

	defer release()

	inst, err := loadReservedInstance(s, projectName, instanceName)
	if err != nil {
		if errors.Is(err, errInstanceMoved) || api.StatusErrorCheck(err, http.StatusNotFound) {
			l.Debug("Skipped scheduled snapshot of an instance that isn't on this member any more", logger.Ctx{"err": err})
			return nil
		}

		l.Error("Error loading instance for its scheduled snapshot", logger.Ctx{"err": err})
		return fmt.Errorf("Error loading instance %q (project %q) for its scheduled snapshot: %w", instanceName, projectName, err)
	}

	wanted, err := checkScheduledSnapshot(inst)
	if err != nil {
		return err
	}

	if !wanted {
		l.Debug("Skipped scheduled snapshot that the instance doesn't want any more")
		return nil
	}

	releaseVolumes, err := reserveCustomVolumeSnapshotCreation(dependentVolumeKeys(inst)...)
	if err != nil {
		return fmt.Errorf("%w: %w", operationlock.ErrSnapshotsLocked, err)
	}

	defer releaseVolumes()

	snapshotName, err := instance.NextSnapshotName(s, inst, "snap%d")
	if err != nil {
		l.Error("Error retrieving next snapshot name", logger.Ctx{"err": err})
		return fmt.Errorf("Error retrieving next snapshot name for instance %q (project %q): %w", instanceName, projectName, err)
	}

	// The LVM drivers can't list a snapshot whose name begins with a hyphen, and the API never allows one.
	if strings.HasPrefix(snapshotName, "-") {
		l.Warn("Scheduled snapshot name from snapshots.pattern begins with a hyphen", logger.Ctx{"snapshot": snapshotName, "snapshots.pattern": inst.ExpandedConfig()["snapshots.pattern"]})
		return fmt.Errorf("Scheduled snapshot name %q from snapshots.pattern for instance %q (project %q) can't begin with a hyphen", snapshotName, instanceName, projectName)
	}

	expiry, err := internalInstance.GetExpiry(time.Now(), inst.ExpandedConfig()["snapshots.expiry"])
	if err != nil {
		l.Error("Error getting snapshots.expiry date", logger.Ctx{"err": err})
		return fmt.Errorf("Error getting snapshot expiry for instance %q (project %q): %w", instanceName, projectName, err)
	}

	err = inst.Snapshot(snapshotName, expiry, false)
	if err != nil {
		// A delete of the instance isn't refused by the reservation, so it may have started since.
		if errors.Is(err, operationlock.ErrSnapshotsLocked) {
			return err
		}

		l.Error("Error creating snapshot", logger.Ctx{"snapshot": snapshotName, "err": err})
		return fmt.Errorf("Error creating snapshot %q for instance %q (project %q): %w", snapshotName, instanceName, projectName, err)
	}

	return nil
}

var instSnapshotsPruneRunning = sync.Map{}

func pruneExpiredInstanceSnapshots(ctx context.Context, s *state.State, snapshots []instance.Instance) error {
	var failures []error

	// Delete the snapshots sequentially, a failing snapshot doesn't stop the others.
	for _, snapshot := range snapshots {
		err := ctx.Err()
		if err != nil {
			return errors.Join(append(failures, err)...) // Stop if context is cancelled.
		}

		if instancesStarting.Load() > 0 {
			break // The start of an instance would wait for the deletion.
		}

		err = pruneExpiredInstanceSnapshot(s, snapshot)
		if err != nil {
			failures = append(failures, fmt.Errorf("Failed to delete expired instance snapshot %q in project %q: %w", snapshot.Name(), snapshot.Project().Name, err))
		}
	}

	return errors.Join(failures...)
}

// pruneExpiredInstanceSnapshot deletes an expired snapshot, unless its instance is busy or left this member, or the snapshot is gone or not expired any more.
func pruneExpiredInstanceSnapshot(s *state.State, snapshot instance.Instance) error {
	_, loaded := instSnapshotsPruneRunning.LoadOrStore(snapshot.ID(), struct{}{})
	if loaded {
		return nil // Deletion of this snapshot is already running, skip.
	}

	defer instSnapshotsPruneRunning.Delete(snapshot.ID())

	l := logger.AddContext(logger.Ctx{"project": snapshot.Project().Name, "snapshot": snapshot.Name()})

	parentName, _, _ := api.GetParentAndSnapshotName(snapshot.Name())
	release, err := operationlock.ReserveSnapshotPrune(snapshot.Project().Name, parentName)
	if err != nil {
		// A backup, cross-member move or live migration is in progress, a later run prunes the snapshot if it's still there.
		if errors.Is(err, operationlock.ErrSnapshotsLocked) {
			return nil
		}

		return err
	}

	defer release()

	current, err := loadReservedInstance(s, snapshot.Project().Name, snapshot.Name())
	if err != nil {
		if errors.Is(err, errInstanceMoved) || api.StatusErrorCheck(err, http.StatusNotFound) {
			l.Debug("Skipped expired instance snapshot that isn't on this member any more", logger.Ctx{"err": err})
			return nil
		}

		return err
	}

	// This is the rule of the query for expired snapshots.
	expiry := current.ExpiryDate()
	if expiry.Unix() <= 0 || time.Now().Before(expiry) {
		l.Debug("Skipped instance snapshot that isn't expired any more")
		return nil
	}

	// Don't wait for other work, nor hold up a start of the instance.
	err = instanceSnapshotsBusy(current)
	if err != nil {
		l.Debug("Skipped expired instance snapshot", logger.Ctx{"err": err})
		return nil
	}

	releaseVolumes, err := reserveDependentVolumesChange(s, snapshot.Project().Name, parentName)
	if err != nil {
		// A dependent volume is being backed up, a later run prunes the snapshot if it's still there.
		if api.StatusErrorCheck(err, http.StatusConflict) {
			return nil
		}

		return err
	}

	defer releaseVolumes()

	err = current.Delete(true, true)
	if errors.Is(err, operationlock.ErrSnapshotsLocked) {
		return nil
	}

	if err != nil {
		return err
	}

	l.Debug("Deleted instance snapshot")

	return nil
}

func pruneExpiredAndAutoCreateInstanceSnapshotsTask(d *Daemon) (task.Func, task.Schedule) {
	var checked time.Time            // Start of the last run that read the schedules.
	var waiting map[string]time.Time // End of the last period without a missed snapshot, by project and name of the instance.
	var expiring atomic.Bool         // Whether an expiry still runs.

	// `f` prunes the expired instance snapshots and then creates the scheduled ones
	f := func(ctx context.Context) {
		s := d.State()
		now := time.Now()

		// The first run only looks at its own minute, so that a restart doesn't cause a burst of snapshots.
		if checked.IsZero() {
			checked = now.Add(-time.Minute)
		}

		var listed, expiredSnapshotInstances []instance.Instance
		var arrived []string
		var due map[string]time.Time

		// Get list of expired instance snapshots for this local member.
		err := s.DB.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
			expiredSnapshotInstances = nil // The transaction can be repeated.

			expiredSnaps, err := tx.GetLocalExpiredInstanceSnapshots(ctx)
			if err != nil {
				return fmt.Errorf("Failed loading expired instance snapshots: %w", err)
			}

			if len(expiredSnaps) > 0 {
				expiredSnapshots := make([]dbCluster.Instance, 0, len(expiredSnaps))
				parents := make(map[string]*dbCluster.Instance)

				// Enrich expired snapshot list with info from parent (opportunistically loading
				// the parent info from the DB if not already loaded).
				for _, snapshot := range expiredSnaps {
					parentInstanceKey := snapshot.Project + "/" + snapshot.Instance
					parent, ok := parents[parentInstanceKey]
					if !ok {
						parent, err = dbCluster.GetInstance(ctx, tx.Tx(), snapshot.Project, snapshot.Instance)
						if err != nil {
							return fmt.Errorf("Failed loading instance %q (project %q): %w", snapshot.Instance, snapshot.Project, err)
						}

						parents[parentInstanceKey] = parent
					}

					expiredSnapshots = append(expiredSnapshots, snapshot.ToInstance(parent.Name, parent.Node, parent.Type, parent.Architecture))
				}

				// Load expired snapshot configs.
				snapshotArgs, err := tx.InstancesToInstanceArgs(ctx, true, expiredSnapshots...)
				if err != nil {
					return fmt.Errorf("Failed loading expired instance snapshots info: %w", err)
				}

				projects := make(map[string]*api.Project)

				expiredSnapshotInstances = make([]instance.Instance, 0)
				for _, snapshotArg := range snapshotArgs {
					// Load project if not already loaded.
					p, found := projects[snapshotArg.Project]
					if !found {
						dbProject, err := dbCluster.GetProject(ctx, tx.Tx(), snapshotArg.Project)
						if err != nil {
							return fmt.Errorf("Failed loading project %q: %w", snapshotArg.Project, err)
						}

						p, err = dbProject.ToAPI(ctx, tx.Tx())
						if err != nil {
							return fmt.Errorf("Failed loading project %q config: %w", snapshotArg.Project, err)
						}

						projects[snapshotArg.Project] = p
					}

					inst, err := instance.Load(s, snapshotArg, *p)
					if err != nil {
						return fmt.Errorf("Failed loading instance snapshot %q (project %q) for prune task: %w", snapshotArg.Name, snapshotArg.Project, err)
					}

					logger.Debug("Scheduling instance snapshot expiry", logger.Ctx{"instance": inst.Name(), "project": inst.Project().Name})
					expiredSnapshotInstances = append(expiredSnapshotInstances, inst)
				}
			}

			return nil
		})
		if err != nil {
			logger.Error("Failed getting instance snapshot expiry info", logger.Ctx{"err": err})
			return
		}

		// Get list of instances on the local member that are due to have snapshots creating.
		filter := dbCluster.InstanceFilter{Node: &s.ServerName}

		err = s.DB.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
			// The transaction can be repeated.
			listed, arrived, due = nil, nil, map[string]time.Time{}

			return tx.InstanceList(ctx, func(dbInst db.InstanceArgs, p api.Project) error {
				// Look back to the first run that couldn't take a snapshot of the instance, or to the start of its move to this member.
				key := project.Instance(dbInst.Project, dbInst.Name)
				period := newSnapshotPeriod(now, now.Sub(checked))
				after, ok := waiting[key]
				if ok {
					period.after = after
				}

				instanceArrivalsLock.Lock()
				after, ok = instanceArrivals[key]
				instanceArrivalsLock.Unlock()
				if ok {
					period.after = after
					arrived = append(arrived, key)
				}

				err = project.AllowSnapshotCreation(&p)
				if err != nil {
					return nil
				}

				inst, err := instance.Load(s, dbInst, p)
				if err != nil {
					return fmt.Errorf("Failed loading instance %q (project %q) for snapshot task: %w", dbInst.Name, dbInst.Project, err)
				}

				// Check if instance has snapshot schedule enabled.
				schedule, ok := inst.ExpandedConfig()["snapshots.schedule"]
				if !ok || schedule == "" {
					return nil
				}

				// Check if snapshot is scheduled.
				isDue, err := period.isDue(schedule, int64(inst.ID()), func() (time.Time, error) {
					snapshots, err := dbCluster.GetInstanceSnapshots(ctx, tx.Tx(), dbCluster.InstanceSnapshotFilter{Project: &dbInst.Project, Instance: &dbInst.Name})
					if err != nil {
						return time.Time{}, fmt.Errorf("Failed loading snapshots of instance %q (project %q): %w", dbInst.Name, dbInst.Project, err)
					}

					var last time.Time
					for _, snapshot := range snapshots {
						if snapshot.CreationDate.After(last) {
							last = snapshot.CreationDate
						}
					}

					return last, nil
				})
				if err != nil {
					return err
				}

				if !isDue {
					return nil
				}

				due[key] = period.after
				listed = append(listed, inst)

				return nil
			}, filter)
		})
		if err != nil {
			logger.Error("Failed getting instance snapshot schedule info", logger.Ctx{"err": err})
			return
		}

		checked = now
		waited := waiting
		waiting = due

		instanceArrivalsLock.Lock()
		for _, key := range arrived {
			delete(instanceArrivals, key)
		}

		instanceArrivalsLock.Unlock()

		// Handle snapshot expiry first before creating new ones to reduce the chances of running out of
		// disk space.
		if len(expiredSnapshotInstances) > 0 {
			expireSnapshots(ctx, s, "instance", operationtype.SnapshotsExpire, &expiring, func() error {
				return pruneExpiredInstanceSnapshots(ctx, s, expiredSnapshotInstances)
			})
		}

		// Leave out the instances that are busy or don't want the snapshot in their current state.
		var instances []instance.Instance
		for _, inst := range listed {
			key := project.Instance(inst.Project().Name, inst.Name())
			l := logger.AddContext(logger.Ctx{"project": inst.Project().Name, "instance": inst.Name()})

			wanted, err := checkScheduledSnapshot(inst)
			if err != nil {
				_, ok := waited[key]
				if !ok {
					l.Warn("Put off scheduled instance snapshot", logger.Ctx{"err": err})
				}

				continue
			}

			if !wanted {
				delete(waiting, key)
				continue
			}

			l.Debug("Scheduling auto instance snapshot")
			instances = append(instances, inst)
		}

		// Handle snapshot auto creation.
		if len(instances) > 0 {
			opRun := func(op *operations.Operation) error {
				return autoCreateInstanceSnapshots(ctx, s, instances, waiting)
			}

			op, err := operations.OperationCreate(s, "", operations.OperationClassTask, operationtype.SnapshotCreate, nil, nil, opRun, nil, nil, nil)
			if err != nil {
				logger.Error("Failed creating scheduled instance snapshot operation", logger.Ctx{"err": err})
			} else {
				logger.Info("Creating scheduled instance snapshots")

				err = op.Start()
				if err != nil {
					logger.Error("Failed starting scheduled instance snapshot operation", logger.Ctx{"err": err})
				} else {
					err = op.Wait(ctx)
					if err != nil {
						logger.Error("Failed scheduled instance snapshots", logger.Ctx{"err": err})
					} else {
						logger.Info("Done creating scheduled instance snapshots")
					}
				}
			}
		}
	}

	first := true
	schedule := func() (time.Duration, error) {
		interval := time.Minute

		if first {
			first = false
			return interval, task.ErrSkip
		}

		return interval, nil
	}

	return f, schedule
}

// getSourceImageFromInstanceSource returns the image to use for an instance source.
func getSourceImageFromInstanceSource(ctx context.Context, s *state.State, tx *db.ClusterTx, projectName string, source api.InstanceSource, imageRef *string, instType string) (*api.Image, error) {
	// Resolve the image.
	sourceImageRefUpdate, err := instance.ResolveImage(ctx, tx, projectName, source)
	if err != nil {
		return nil, err
	}

	*imageRef = sourceImageRefUpdate
	sourceImageHash := *imageRef

	// If a remote server is being used, check whether we have a cached image for the alias.
	// If so then use the cached image fingerprint for loading the cache image profiles.
	// As its possible for a remote cached image to have its profiles modified after download.
	if source.Server != "" {
		// Default protocol is Incus, as in imageDownload.
		protocol := source.Protocol
		if protocol == "" {
			protocol = "incus"
		}

		for _, architecture := range s.OS.Architectures {
			cachedFingerprint, err := tx.GetCachedImageSourceFingerprint(ctx, projectName, source.Server, protocol, *imageRef, instType, architecture)
			if err == nil && cachedFingerprint != sourceImageHash {
				sourceImageHash = cachedFingerprint
				break
			}
		}
	}

	// Check if image has an entry in the database.
	_, sourceImage, err := tx.GetImageByFingerprintPrefix(ctx, sourceImageHash, dbCluster.ImageFilter{Project: &projectName})
	if err != nil {
		return nil, err
	}

	return sourceImage, nil
}

// checkAttachedAccess checks that the caller may view newly attached profiles and edit newly attached custom volumes.
func checkAttachedAccess(s *state.State, r *http.Request, projectName string, profiles []string, curProfiles []string, devices map[string]map[string]string, curDevices map[string]map[string]string) error {
	for _, name := range profiles {
		if slices.Contains(curProfiles, name) {
			continue
		}

		profileProject, err := project.ProfileProject(s.DB.Cluster, projectName)
		if err != nil {
			return err
		}

		err = s.Authorizer.CheckPermission(r.Context(), r, auth.ObjectProfile(profileProject.Name, name), auth.EntitlementCanView)
		if err != nil {
			return err
		}
	}

	for name, dev := range devices {
		if dev["type"] != "disk" || dev["pool"] == "" || dev["source"] == "" {
			continue
		}

		cur := curDevices[name]
		if cur != nil && cur["pool"] == dev["pool"] && cur["source"] == dev["source"] {
			continue
		}

		volProject, err := project.StorageVolumeProject(s.DB.Cluster, projectName, db.StoragePoolVolumeTypeCustom)
		if err != nil {
			return err
		}

		volName, _, _ := api.GetParentAndSnapshotName(dev["source"])
		location := storageVolumeAuthLocation(r.Context(), s, dev["pool"], volProject, volName, db.StoragePoolVolumeTypeCustom)

		err = s.Authorizer.CheckPermission(r.Context(), r, auth.ObjectStorageVolume(volProject, dev["pool"], db.StoragePoolVolumeTypeNameCustom, volName, location), auth.EntitlementCanEdit)
		if err != nil {
			return err
		}
	}

	return nil
}

// instanceOperationLock acquires a lock for operating on an instance and returns the unlock function.
func instanceOperationLock(ctx context.Context, projectName string, instanceName string) (locking.UnlockFunc, error) {
	l := logger.AddContext(logger.Ctx{"project": projectName, "instance": instanceName})
	l.Debug("Acquiring lock for instance")
	defer l.Debug("Lock acquired for instance")

	return locking.Lock(ctx, fmt.Sprintf("InstanceOperation_%s", project.Instance(projectName, instanceName)))
}
