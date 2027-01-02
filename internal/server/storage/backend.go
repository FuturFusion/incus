package storage

import (
	"cmp"
	"context"
	"crypto/rand"
	"crypto/x509"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"math/big"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"go.yaml.in/yaml/v4"
	"golang.org/x/sync/errgroup"

	incus "github.com/lxc/incus/v7/client"
	internalInstance "github.com/lxc/incus/v7/internal/instance"
	"github.com/lxc/incus/v7/internal/instancewriter"
	internalIO "github.com/lxc/incus/v7/internal/io"
	"github.com/lxc/incus/v7/internal/linux"
	"github.com/lxc/incus/v7/internal/migration"
	"github.com/lxc/incus/v7/internal/rsync"
	"github.com/lxc/incus/v7/internal/server/backup"
	backupConfig "github.com/lxc/incus/v7/internal/server/backup/config"
	"github.com/lxc/incus/v7/internal/server/cluster/request"
	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/internal/server/db/cluster"
	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/instance/operationlock"
	"github.com/lxc/incus/v7/internal/server/lifecycle"
	"github.com/lxc/incus/v7/internal/server/locking"
	localMigration "github.com/lxc/incus/v7/internal/server/migration"
	"github.com/lxc/incus/v7/internal/server/mirror"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/project"
	"github.com/lxc/incus/v7/internal/server/response"
	"github.com/lxc/incus/v7/internal/server/state"
	"github.com/lxc/incus/v7/internal/server/storage/drivers"
	"github.com/lxc/incus/v7/internal/server/storage/memorypipe"
	"github.com/lxc/incus/v7/internal/server/storage/s3"
	localUtil "github.com/lxc/incus/v7/internal/server/util"
	internalUtil "github.com/lxc/incus/v7/internal/util"
	"github.com/lxc/incus/v7/internal/version"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/archive"
	"github.com/lxc/incus/v7/shared/ioprogress"
	"github.com/lxc/incus/v7/shared/logger"
	"github.com/lxc/incus/v7/shared/revert"
	"github.com/lxc/incus/v7/shared/units"
	"github.com/lxc/incus/v7/shared/util"
	"github.com/lxc/incus/v7/shared/validate"
)

var (
	unavailablePools   = make(map[string]struct{})
	unavailablePoolsMu = sync.Mutex{}
)

// ConnectIfInstanceIsRemote is a reference to cluster.ConnectIfInstanceIsRemote.
//
//nolint:typecheck
var ConnectIfInstanceIsRemote func(s *state.State, projectName string, instName string, r *http.Request) (incus.InstanceServer, error)

// BackupFileHolder finds the other cluster member holding a stored backup's file, from the URL of the backup.
// It is set by the daemon.
var BackupFileHolder func(s *state.State, probeURL string) (incus.InstanceServer, []string, error)

// backupHandOffTimeout bounds each request to the member holding a stored backup's file.
const backupHandOffTimeout = 30 * time.Second

var (
	// ErrSnapshotNBD reports that a backup or an NBD export is using the instance's disks.
	ErrSnapshotNBD = fmt.Errorf("%w while a backup or an NBD export reads its disks", operationlock.ErrSnapshotsLocked)

	// offlineNBDPrepareTimeout bounds the wait for volume preparation and qemu-nbd startup.
	offlineNBDPrepareTimeout = 30 * time.Second

	// offlineNBDSocketTimeout bounds the wait for the socket and errors delayed by driver cleanup.
	offlineNBDSocketTimeout = 30 * time.Second

	// nbdRootDiskLockTimeout bounds how long a single-disk NBD export waits for the instance's NBD lock.
	nbdRootDiskLockTimeout = 30 * time.Second
)

// instanceDiskVolumeEffectiveFields fields from the instance disks that are applied to the volume's effective
// config (but not stored in the disk's volume database record).
var instanceDiskVolumeEffectiveFields = []string{
	"size",
	"size.state",
}

type backend struct {
	driver drivers.Driver
	id     int64
	db     api.StoragePool
	name   string
	state  *state.State
	logger logger.Logger
	nodes  map[int64]db.StoragePoolNode
}

// ID returns the storage pool ID.
func (b *backend) ID() int64 {
	return b.id
}

// Name returns the storage pool name.
func (b *backend) Name() string {
	return b.name
}

// Description returns the storage pool description.
func (b *backend) Description() string {
	return b.db.Description
}

// Validate storage pool config.
func (b *backend) Validate(config map[string]string) error {
	return b.Driver().Validate(config)
}

// Status returns the storage pool status.
func (b *backend) Status() string {
	return b.db.Status
}

// LocalStatus returns storage pool status of the local cluster member.
func (b *backend) LocalStatus() string {
	// Check if pool is unavailable locally and replace status if so.
	// But don't modify b.db.Status as the status may be recovered later so we don't want to persist it here.
	if !IsAvailable(b.name) {
		return api.StoragePoolStatusUnvailable
	}

	node, exists := b.nodes[b.state.DB.Cluster.GetNodeID()]
	if !exists {
		return api.StoragePoolStatusUnknown
	}

	return db.StoragePoolStateToAPIStatus(node.State)
}

// isStatusReady returns an error if pool is not ready for use on this server.
func (b *backend) isStatusReady() error {
	if b.Status() == api.StoragePoolStatusPending {
		return errors.New("Specified pool is not fully created")
	}

	if b.LocalStatus() == api.StoragePoolStatusUnvailable {
		return api.StatusErrorf(http.StatusServiceUnavailable, "Storage pool is unavailable on this server")
	}

	return nil
}

// backupFileHolder finds the other member holding a shared pool's stored backup file that is not here.
// It returns no holder and missing false when the file is here, the server is standalone or the pool is local.
func (b *backend) backupFileHolder(path string, probeURL string) (incus.InstanceServer, []string, bool, error) {
	if !b.state.ServerClustered || !b.driver.Info().Remote || util.PathExists(path) {
		return nil, nil, false, nil
	}

	if BackupFileHolder == nil {
		return nil, nil, false, errors.New("Cannot look for the cluster member holding a backup file")
	}

	holder, unchecked, err := BackupFileHolder(b.state, probeURL)
	if err != nil || holder == nil {
		return nil, unchecked, err == nil, err
	}

	httpClient, err := holder.GetHTTPClient()
	if err != nil {
		return nil, nil, false, err
	}

	httpClient.Timeout = backupHandOffTimeout

	return holder, nil, false, nil
}

// backupFileHolders finds the members holding the stored backup files of a parent being deleted that are not here.
// Backups whose files may remain on a member that cannot be checked are logged.
func (b *backend) backupFileHolders(names []string, path func(name string) string, probeURL func(name string) string) (map[string]incus.InstanceServer, error) {
	holders := map[string]incus.InstanceServer{}
	for _, name := range names {
		holder, unchecked, _, err := b.backupFileHolder(path(name), probeURL(name))
		if err != nil && !api.StatusErrorCheck(err, http.StatusConflict) {
			return nil, err
		}

		if holder != nil {
			holders[name] = holder
		} else if err != nil || len(unchecked) > 0 {
			logger.Warn("Stored backup file may remain on another cluster member", logger.Ctx{"pool": b.name, "backup": name, "members": strings.Join(unchecked, ", "), "err": err})
		}
	}

	return holders, nil
}

// handOffBackup waits for a backup operation handed over to the member holding the backup's file.
// A delete of a backup already gone there succeeds, and one that cannot reach the member leaves the file with a warning.
func (b *backend) handOffBackup(name string, holder incus.InstanceServer, op incus.Operation, err error, deleting bool) error {
	unreachable := false
	if err == nil {
		err = op.Wait()
		status := op.Get().StatusCode
		if err == nil && status == api.Success {
			return nil
		}

		if err == nil {
			// The wait ended before the operation did, or the operation failed without a message.
			unreachable = !status.IsFinal()
			err = fmt.Errorf("Backup operation on the cluster member holding its file is %q", status.String())
		}
	} else if deleting && api.StatusErrorCheck(err, http.StatusNotFound) {
		return nil
	}

	var errNetwork net.Error
	if !deleting || (!unreachable && !errors.As(err, &errNetwork)) {
		return err
	}

	member := "unknown"
	info, errInfo := holder.GetConnectionInfo()
	if errInfo == nil {
		member = strings.Join(info.Addresses, ", ")
	}

	logger.Warn("Stored backup file may remain on another cluster member", logger.Ctx{"pool": b.name, "backup": name, "member": member, "err": err})

	return nil
}

// ToAPI returns the storage pool as an API representation.
func (b *backend) ToAPI() api.StoragePool {
	return b.db
}

// Driver returns the storage pool driver.
func (b *backend) Driver() drivers.Driver {
	return b.driver
}

// MigrationTypes returns the migration transport method preferred when sending a migration, based
// on the migration method requested by the driver's ability. The copySnapshots argument indicates
// whether snapshots are migrated as well. clusterMove determines whether the migration is done
// within a cluster and storageMove determines whether the storage pool is changed by the migration.
// This method is used to determine whether to use optimized migration.
func (b *backend) MigrationTypes(contentType drivers.ContentType, refresh bool, copySnapshots bool, clusterMove bool, storageMove bool) []localMigration.Type {
	return b.driver.MigrationTypes(contentType, refresh, copySnapshots, clusterMove, storageMove)
}

// Create creates the storage pool layout on the storage device.
// localOnly is used for clustering where only a single node should do remote storage setup.
func (b *backend) Create(clientType request.ClientType, op *operations.Operation) error {
	l := b.logger.AddContext(logger.Ctx{"config": b.db.Config, "description": b.db.Description, "clientType": clientType})
	l.Debug("Create started")
	defer l.Debug("Create finished")

	// Validate config.
	err := b.driver.Validate(b.db.Config)
	if err != nil {
		return err
	}

	reverter := revert.New()
	defer reverter.Fail()

	path := drivers.GetPoolMountPath(b.name)

	if internalUtil.IsDir(path) {
		return fmt.Errorf("Storage pool directory %q already exists", path)
	}

	// Create the storage path.
	err = os.MkdirAll(path, 0o711)
	if err != nil {
		return fmt.Errorf("Failed to create storage pool directory %q: %w", path, err)
	}

	reverter.Add(func() { _ = os.RemoveAll(path) })

	if b.driver.Info().Remote && clientType != request.ClientTypeNormal {
		if !b.driver.Info().MountedRoot {
			// Create the directory structure.
			err = b.createStorageStructure(path)
			if err != nil {
				return err
			}
		}

		// Dealing with a remote storage pool, we're done now.
		reverter.Success()
		return nil
	}

	// Create the storage pool on the storage device.
	err = b.driver.Create()
	if err != nil {
		return err
	}

	reverter.Add(func() { _ = b.driver.Delete(op) })

	// Mount the storage pool.
	ourMount, err := b.driver.Mount()
	if err != nil {
		return err
	}

	// We expect the caller of create to mount the pool if needed, so we should unmount after
	// storage struct has been created.
	if ourMount {
		defer func() { _, _ = b.driver.Unmount() }()
	}

	// Create the directory structure.
	err = b.createStorageStructure(path)
	if err != nil {
		return err
	}

	reverter.Success()
	return nil
}

// GetVolume returns a drivers.Volume containing copies of the supplied volume config and the pools config.
func (b *backend) GetVolume(volType drivers.VolumeType, contentType drivers.ContentType, volName string, volConfig map[string]string) drivers.Volume {
	return drivers.NewVolume(b.driver, b.name, volType, contentType, volName, volConfig, b.db.Config).Clone()
}

// GetResources returns utilisation information about the pool.
func (b *backend) GetResources() (*api.ResourcesStoragePool, error) {
	l := b.logger.AddContext(nil)
	l.Debug("GetResources started")
	defer l.Debug("GetResources finished")

	if b.Status() == api.StoragePoolStatusPending {
		return nil, errors.New("The pool is in pending state")
	}

	return b.driver.GetResources()
}

// IsUsed returns whether the storage pool is used by any volumes or profiles (excluding image volumes).
func (b *backend) IsUsed() (bool, error) {
	usedBy, err := UsedBy(context.TODO(), b.state, b, true, true, db.StoragePoolVolumeTypeNameImage)
	if err != nil {
		return false, err
	}

	return len(usedBy) > 0, nil
}

// Update updates the pool config.
func (b *backend) Update(clientType request.ClientType, newDesc string, newConfig map[string]string, op *operations.Operation) error {
	l := b.logger.AddContext(logger.Ctx{"newDesc": newDesc, "newConfig": newConfig})
	l.Debug("Update started")
	defer l.Debug("Update finished")

	// Validate config.
	err := b.driver.Validate(newConfig)
	if err != nil {
		return err
	}

	// Keep old config.
	oldConfig := api.ConfigMap{}
	maps.Copy(oldConfig, b.db.Config)

	// Diff the configurations.
	changedConfig, userOnly := b.detectChangedConfig(b.db.Config, newConfig)

	// Check if the pool source is being changed that the local state is still pending, otherwise prevent it.
	_, sourceChanged := changedConfig["source"]
	if sourceChanged && b.LocalStatus() != api.StoragePoolStatusPending {
		return errors.New("Pool source cannot be changed when not in pending state")
	}

	// Prevent shrinking the storage pool.
	newSize, sizeChanged := changedConfig["size"]
	if sizeChanged && newSize != "" && newSize != drivers.MaxValue {
		oldSizeBytes, _ := units.ParseByteSizeString(b.db.Config["size"])
		newSizeBytes, _ := units.ParseByteSizeString(newSize)

		if newSizeBytes < oldSizeBytes {
			return errors.New("Pool cannot be shrunk")
		}
	}

	// Apply changes to local member if both global pool and node are not pending and non-user config changed.
	// Otherwise just apply changes to DB (below) ready for the actual global create request to be initiated.
	if len(changedConfig) > 0 && b.Status() != api.StoragePoolStatusPending && b.LocalStatus() != api.StoragePoolStatusPending && !userOnly {
		err = b.driver.Update(changedConfig)
		if err != nil {
			return err
		}
	}

	// Check if anything was changed by Update.
	updateChanges, _ := b.detectChangedConfig(oldConfig, b.driver.Config())
	maps.Copy(newConfig, updateChanges)

	// Update the database if something changed and we're in ClientTypeNormal mode.
	if clientType == request.ClientTypeNormal && (len(changedConfig) > 0 || newDesc != b.db.Description) {
		err = b.state.DB.Cluster.Transaction(context.TODO(), func(ctx context.Context, tx *db.ClusterTx) error {
			return tx.UpdateStoragePool(ctx, b.name, newDesc, newConfig)
		})
		if err != nil {
			return err
		}
	}

	return nil
}

// warningsDelete deletes any persistent warnings for the pool.
func (b *backend) warningsDelete() error {
	err := b.state.DB.Cluster.Transaction(context.TODO(), func(ctx context.Context, tx *db.ClusterTx) error {
		return cluster.DeleteWarnings(ctx, tx.Tx(), cluster.TypeStoragePool, int(b.ID()))
	})
	if err != nil {
		return fmt.Errorf("Failed deleting persistent warnings: %w", err)
	}

	return nil
}

// Delete removes the pool.
func (b *backend) Delete(clientType request.ClientType, op *operations.Operation) error {
	l := b.logger.AddContext(logger.Ctx{"clientType": clientType})
	l.Debug("Delete started")
	defer l.Debug("Delete finished")

	// Delete any persistent warnings for pool.
	err := b.warningsDelete()
	if err != nil {
		return err
	}

	// If completely gone, just return
	path := internalUtil.VarPath("storage-pools", b.name)
	if !util.PathExists(path) {
		return nil
	}

	if clientType != request.ClientTypeNormal && b.driver.Info().Remote {
		if b.driver.Info().Deactivate || b.driver.Info().MountedRoot {
			_, err := b.driver.Unmount()
			if err != nil {
				return err
			}
		}

		if !b.driver.Info().MountedRoot {
			// Remote storage may have leftover entries caused by
			// volumes that were moved or delete while a particular system was offline.
			err := os.RemoveAll(path)
			if err != nil {
				return err
			}
		}
	} else {
		// Remove any left over image volumes.
		// This can occur during partial image unpack or if the storage pool has been recovered from an
		// instance backup file and the image volume DB records were not restored.
		// If non-image volumes exist, we don't delete the, even if they can then prevent the storage pool
		// from being deleted, because they should not exist by this point and we don't want to end up
		// removing an instance or custom volume accidentally.
		// Errors listing volumes are ignored, as we should still try and delete the storage pool.
		vols, _ := b.driver.ListVolumes()
		for _, vol := range vols {
			if vol.Type() == drivers.VolumeTypeImage {
				err := b.driver.DeleteVolume(vol, op)
				if err != nil {
					return fmt.Errorf("Failed deleting left over image volume %q (%s): %w", vol.Name(), vol.ContentType(), err)
				}

				l.Warn("Deleted left over image volume", logger.Ctx{"volName": vol.Name(), "contentType": vol.ContentType()})
			}
		}

		// Delete the low-level storage.
		err := b.driver.Delete(op)
		if err != nil {
			return err
		}
	}

	// Delete the mountpoint.
	err = os.Remove(path)
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("Failed to remove directory %q: %w", path, err)
	}

	unavailablePoolsMu.Lock()
	delete(unavailablePools, b.Name())
	unavailablePoolsMu.Unlock()

	return nil
}

// Mount mounts the storage pool.
func (b *backend) Mount() (bool, error) {
	b.logger.Debug("Mount started")
	defer b.logger.Debug("Mount finished")

	reverter := revert.New()
	defer reverter.Fail()

	reverter.Add(func() {
		unavailablePoolsMu.Lock()
		unavailablePools[b.Name()] = struct{}{}
		unavailablePoolsMu.Unlock()
	})

	path := drivers.GetPoolMountPath(b.name)

	// Create the storage path if needed.
	if !internalUtil.IsDir(path) {
		err := os.MkdirAll(path, 0o711)
		if err != nil {
			return false, fmt.Errorf("Failed to create storage pool directory %q: %w", path, err)
		}
	}

	ourMount, err := b.driver.Mount()
	if err != nil {
		return false, err
	}

	if ourMount {
		reverter.Add(func() { _, _ = b.Unmount() })
	}

	// Create the directory structure (if needed) after mounted.
	err = b.createStorageStructure(path)
	if err != nil {
		return false, err
	}

	reverter.Success()

	// Ensure pool is marked as available now its mounted.
	unavailablePoolsMu.Lock()
	delete(unavailablePools, b.Name())
	unavailablePoolsMu.Unlock()

	return ourMount, nil
}

// Unmount unmounts the storage pool.
func (b *backend) Unmount() (bool, error) {
	b.logger.Debug("Unmount started")
	defer b.logger.Debug("Unmount finished")

	return b.driver.Unmount()
}

// ApplyPatch runs the requested patch at both backend and driver level.
func (b *backend) ApplyPatch(name string) error {
	b.logger.Info("Applying patch", logger.Ctx{"name": name})

	// Run early backend patches.
	patch, ok := earlyPatches[name]
	if ok {
		err := patch(b)
		if err != nil {
			return err
		}
	}

	// Run the driver patch itself.
	err := b.driver.ApplyPatch(name)
	if err != nil {
		return err
	}

	// Run late backend patches.
	patch, ok = latePatches[name]
	if ok {
		err := patch(b)
		if err != nil {
			return err
		}
	}

	return nil
}

// ensureInstanceSymlink creates a symlink in the instance directory to the instance's mount path
// if doesn't exist already.
func (b *backend) ensureInstanceSymlink(instanceType instancetype.Type, projectName string, instanceName string, mountPath string) error {
	if internalInstance.IsSnapshot(instanceName) {
		return errors.New("Instance must not be snapshot")
	}

	symlinkPath := InstancePath(instanceType, projectName, instanceName, false)

	// Remove any old symlinks left over by previous bugs that may point to a different pool.
	if util.PathExists(symlinkPath) {
		err := os.Remove(symlinkPath)
		if err != nil {
			return fmt.Errorf("Failed to remove symlink %q: %w", symlinkPath, err)
		}
	}

	// Create new symlink.
	err := os.Symlink(mountPath, symlinkPath)
	if err != nil {
		return fmt.Errorf("Failed to create symlink from %q to %q: %w", mountPath, symlinkPath, err)
	}

	return nil
}

// removeInstanceSymlink removes a symlink in the instance directory to the instance's mount path.
func (b *backend) removeInstanceSymlink(instanceType instancetype.Type, projectName string, instanceName string) error {
	symlinkPath := InstancePath(instanceType, projectName, instanceName, false)

	if util.PathExists(symlinkPath) {
		err := os.Remove(symlinkPath)
		if err != nil {
			return fmt.Errorf("Failed to remove symlink %q: %w", symlinkPath, err)
		}
	}

	return nil
}

// ensureInstanceSnapshotSymlink creates a symlink in the snapshot directory to the instance's
// snapshot path if doesn't exist already.
func (b *backend) ensureInstanceSnapshotSymlink(instanceType instancetype.Type, projectName string, instanceName string) error {
	// Check we can convert the instance to the volume type needed.
	volType, err := InstanceTypeToVolumeType(instanceType)
	if err != nil {
		return err
	}

	parentName, _, _ := api.GetParentAndSnapshotName(instanceName)
	snapshotSymlink := InstancePath(instanceType, projectName, parentName, true)
	volStorageName := project.Instance(projectName, parentName)

	snapshotTargetPath := drivers.GetVolumeSnapshotDir(b.name, volType, volStorageName)

	// Remove any old symlinks left over by previous bugs that may point to a different pool.
	if util.PathExists(snapshotSymlink) {
		err = os.Remove(snapshotSymlink)
		if err != nil {
			return fmt.Errorf("Failed to remove symlink %q: %w", snapshotSymlink, err)
		}
	}

	// Create new symlink.
	err = os.Symlink(snapshotTargetPath, snapshotSymlink)
	if err != nil {
		return fmt.Errorf("Failed to create symlink from %q to %q: %w", snapshotTargetPath, snapshotSymlink, err)
	}

	return nil
}

// removeInstanceSnapshotSymlinkIfUnused removes the symlink in the snapshot directory to the
// instance's snapshot path if the snapshot path is missing. It is expected that the driver will
// remove the instance's snapshot path after the last snapshot is removed or the volume is deleted.
func (b *backend) removeInstanceSnapshotSymlinkIfUnused(instanceType instancetype.Type, projectName string, instanceName string) error {
	// Check we can convert the instance to the volume type needed.
	volType, err := InstanceTypeToVolumeType(instanceType)
	if err != nil {
		return err
	}

	parentName, _, _ := api.GetParentAndSnapshotName(instanceName)
	snapshotSymlink := InstancePath(instanceType, projectName, parentName, true)
	volStorageName := project.Instance(projectName, parentName)

	snapshotTargetPath := drivers.GetVolumeSnapshotDir(b.name, volType, volStorageName)

	// If snapshot parent directory doesn't exist, remove symlink.
	if !util.PathExists(snapshotTargetPath) {
		if util.PathExists(snapshotSymlink) {
			err := os.Remove(snapshotSymlink)
			if err != nil {
				return fmt.Errorf("Failed to remove symlink %q: %w", snapshotSymlink, err)
			}
		}
	}

	return nil
}

// applyInstanceRootDiskOverrides applies the instance's root disk config to the volume's config.
func (b *backend) applyInstanceRootDiskOverrides(inst instance.Instance, vol *drivers.Volume) error {
	_, rootDiskConf, err := internalInstance.GetRootDiskDevice(inst.ExpandedDevices().CloneNative())
	if err != nil {
		return err
	}

	for _, k := range instanceDiskVolumeEffectiveFields {
		if rootDiskConf[k] != "" {
			switch k {
			case "size":
				vol.SetConfigSize(rootDiskConf[k])
			case "size.state":
				vol.SetConfigStateSize(rootDiskConf[k])
			default:
				return fmt.Errorf("Unsupported instance disk volume override field %q", k)
			}
		}
	}

	return nil
}

// applyInstanceRootDiskInitialValues applies the instance's root disk initial config to the volume's config.
func (b *backend) applyInstanceRootDiskInitialValues(inst instance.Instance, volConfig map[string]string) error {
	_, rootDiskConf, err := internalInstance.GetRootDiskDevice(inst.ExpandedDevices().CloneNative())
	if err != nil {
		return err
	}

	for k, v := range rootDiskConf {
		prefix, newKey, found := strings.Cut(k, "initial.")
		if found && prefix == "" {
			volConfig[newKey] = v
		}
	}

	// Check project restrictions against the resulting volume config.
	return b.state.DB.Cluster.Transaction(b.state.ShutdownCtx, func(ctx context.Context, tx *db.ClusterTx) error {
		return project.AllowVolumeConfig(tx, inst.Project().Name, b.name, volConfig, nil)
	})
}

// blockFormatRepairer is implemented by drivers whose block volumes can hold either raw or qcow2 data.
type blockFormatRepairer interface {
	RepairBlockFormat(vol drivers.Volume, convert func(srcPath string, dstPath string, toQcow2 bool) error, op *operations.Operation) error
}

// declaresBlockType returns whether the pool records a block.type for the given block volume.
func (b *backend) declaresBlockType(vol drivers.Volume) bool {
	if vol.ContentType() != drivers.ContentTypeBlock {
		return false
	}

	probe := b.GetVolume(vol.Type(), vol.ContentType(), vol.Name(), vol.Config())
	delete(probe.Config(), "block.type")

	err := b.driver.FillVolumeConfig(probe)
	if err != nil {
		return false
	}

	return probe.Config()["block.type"] != ""
}

// pinKeylessBlockFormat keeps a volume receiving data as is from a source without block.type in the raw format
// of that data, where the pool would otherwise default the volume to another format.
func (b *backend) pinKeylessBlockFormat(srcConfig map[string]string, vol drivers.Volume) {
	if srcConfig["block.type"] != "" || vol.Config()["block.type"] != "" || !b.declaresBlockType(vol) {
		return
	}

	vol.Config()["block.type"] = drivers.BlockVolumeTypeRaw
}

// prepareRestoredBlockVolume sets up the config of a block volume restored as is from a backup. A backup without
// block.type holds raw data, and the restored content gets checked once against its block.type, as backups made
// by earlier releases can hold content of the other format.
func (b *backend) prepareRestoredBlockVolume(vol drivers.Volume) {
	if !b.declaresBlockType(vol) {
		return
	}

	if vol.Config()["block.type"] == "" {
		vol.Config()["block.type"] = drivers.BlockVolumeTypeRaw
	}

	vol.Config()[drivers.BlockFormatCheckKey] = "true"
}

// setBlockFormatCheck sets or clears the pending block format check of a volume in the database.
func (b *backend) setBlockFormatCheck(projectName string, volName string, volType drivers.VolumeType, pending bool) error {
	volDBType, err := VolumeTypeToDBType(volType)
	if err != nil {
		return err
	}

	return b.state.DB.Cluster.Transaction(b.state.ShutdownCtx, func(ctx context.Context, tx *db.ClusterTx) error {
		dbVol, err := tx.GetStoragePoolVolume(ctx, b.ID(), projectName, volDBType, volName, true)
		if err != nil {
			return err
		}

		if util.IsTrue(dbVol.Config[drivers.BlockFormatCheckKey]) == pending {
			return nil
		}

		config := util.CloneMap(dbVol.Config)
		if pending {
			config[drivers.BlockFormatCheckKey] = "true"
		} else {
			delete(config, drivers.BlockFormatCheckKey)
		}

		return tx.UpdateStoragePoolVolume(ctx, projectName, volName, volDBType, b.ID(), dbVol.Description, config)
	})
}

// inheritBlockFormatCheck marks an existing volume for the block format check before it receives the data of a
// source that is still marked. Until every cluster member supports the check, the upgrade patch marks it later.
func (b *backend) inheritBlockFormatCheck(srcConfig map[string]string, projectName string, volName string, vol drivers.Volume) error {
	if !util.IsTrue(srcConfig[drivers.BlockFormatCheckKey]) || !b.declaresBlockType(vol) {
		return nil
	}

	ready, err := BlockFormatCheckReady(b.state)
	if err != nil || !ready {
		return err
	}

	err = b.setBlockFormatCheck(projectName, volName, vol.Type(), true)
	if err != nil {
		return err
	}

	vol.Config()[drivers.BlockFormatCheckKey] = "true"

	return nil
}

// checkBlockFormat runs the pending one-time check of a block volume's content against its block.type, which
// rewrites mismatching content in the declared format where possible, then clears the mark.
func (b *backend) checkBlockFormat(projectName string, volName string, vol drivers.Volume, op *operations.Operation) error {
	if !util.IsTrue(vol.Config()[drivers.BlockFormatCheckKey]) {
		return nil
	}

	repairer, ok := b.driver.(blockFormatRepairer)
	if !ok {
		return nil
	}

	err := repairer.RepairBlockFormat(vol, blockFormatConvert(b.state.OS), op)
	if err != nil {
		return fmt.Errorf("Failed checking the block format of volume %q: %w", volName, err)
	}

	return b.setBlockFormatCheck(projectName, volName, vol.Type(), false)
}

// checkBlockFormatBeforeUse runs the pending block format check of a volume before an operation copies or snapshots it.
func (b *backend) checkBlockFormatBeforeUse(projectName string, volName string, vol drivers.Volume, inst instance.Instance, op *operations.Operation) error {
	if vol.IsSnapshot() || vol.ContentType() != drivers.ContentTypeBlock || !util.IsTrue(vol.Config()[drivers.BlockFormatCheckKey]) {
		return nil
	}

	// The check rewrites only a volume nothing uses, so a running instance counts as a user meanwhile.
	if inst != nil && inst.IsRunning() {
		vol.MountRefCountIncrement()
		defer vol.MountRefCountDecrement()
	}

	return b.checkBlockFormat(projectName, volName, vol, op)
}

// CreateInstance creates an empty instance.
func (b *backend) CreateInstance(inst instance.Instance, op *operations.Operation) error {
	l := b.logger.AddContext(logger.Ctx{"project": inst.Project().Name, "instance": inst.Name()})
	l.Debug("CreateInstance started")
	defer l.Debug("CreateInstance finished")

	err := b.isStatusReady()
	if err != nil {
		return err
	}

	volType, err := InstanceTypeToVolumeType(inst.Type())
	if err != nil {
		return err
	}

	contentType := InstanceContentType(inst)

	reverter := revert.New()
	defer reverter.Fail()

	volumeConfig := make(map[string]string)
	err = b.applyInstanceRootDiskInitialValues(inst, volumeConfig)
	if err != nil {
		return err
	}

	// Validate config and create database entry for new storage volume.
	err = VolumeDBCreate(b, inst.Project().Name, inst.Name(), "", volType, false, volumeConfig, inst.CreationDate(), time.Time{}, contentType, true, false)
	if err != nil {
		return err
	}

	reverter.Add(func() { _ = VolumeDBDelete(b, inst.Project().Name, inst.Name(), volType) })

	// Record new volume with authorizer.
	authLocation := AuthorizationLocation(b.state, b)
	err = b.state.Authorizer.AddStoragePoolVolume(b.state.ShutdownCtx, inst.Project().Name, b.Name(), volType.Singular(), inst.Name(), authLocation)
	if err != nil {
		logger.Error("Failed to add storage volume to authorizer", logger.Ctx{"name": inst.Name(), "type": volType, "pool": b.Name(), "project": inst.Project().Name, "error": err})
	}

	reverter.Add(func() {
		_ = b.state.Authorizer.DeleteStoragePoolVolume(b.state.ShutdownCtx, inst.Project().Name, b.Name(), volType.Singular(), inst.Name(), authLocation)
	})

	// Generate the effective root device volume for instance.
	volStorageName := project.Instance(inst.Project().Name, inst.Name())
	vol := b.GetVolume(volType, contentType, volStorageName, volumeConfig)
	err = b.applyInstanceRootDiskOverrides(inst, &vol)
	if err != nil {
		return err
	}

	var filler *drivers.VolumeFiller
	if inst.Type() == instancetype.Container {
		filler = &drivers.VolumeFiller{
			Fill: func(vol drivers.Volume, rootBlockPath string, allowUnsafeResize bool, targetIsZero bool, targetFormat string) (int64, error) {
				// Create an empty rootfs.
				err := os.Mkdir(filepath.Join(vol.MountPath(), "rootfs"), 0o755)
				if err != nil && !os.IsExist(err) {
					return 0, err
				}

				return 0, nil
			},
		}
	}

	err = b.driver.CreateVolume(vol, filler, op)
	if err != nil {
		return err
	}

	reverter.Add(func() { _ = b.DeleteInstance(inst, op) })

	err = b.ensureInstanceSymlink(inst.Type(), inst.Project().Name, inst.Name(), vol.MountPath())
	if err != nil {
		return err
	}

	err = inst.DeferTemplateApply(instance.TemplateTriggerCreate)
	if err != nil {
		return err
	}

	reverter.Success()
	return nil
}

// stripMetadata removes anything in the instance's metadata area (everything but the guest rootfs)
// that isn't a directory, a regular file or an allowed self-symlink, and returns the removed paths.
// Removing rather than just reporting neutralizes entries that reach the volume via a path
// (e.g. snapshot restore) that cannot be cleanly reverted.
// An entry that can't be handled is reported but doesn't stop the others from being stripped.
func stripMetadata(instPath string) ([]string, error) {
	// Access everything relative to the volume so that over-long absolute paths can't get in the way.
	root, err := os.OpenRoot(instPath)
	if err != nil {
		return nil, err
	}

	defer func() { _ = root.Close() }()

	var removed []string
	var errs []error

	var strip func(dir string)
	strip = func(dir string) {
		f, err := root.Open(dir)
		if err != nil {
			errs = append(errs, err)
			return
		}

		// Go through whatever could be listed, even on error.
		entries, err := f.ReadDir(-1)
		_ = f.Close()
		if err != nil {
			errs = append(errs, err)
		}

		for _, d := range entries {
			path := filepath.Join(dir, d.Name())

			// Keep directories, but don't descend into the guest's own root filesystem.
			if d.IsDir() {
				if path != "rootfs" {
					strip(path)
				}

				continue
			}

			// Keep regular files, except a top-level "config" or "partial" which liblxc would load as
			// the container's configuration (VMs keep a "config" directory).
			if d.Type().IsRegular() && path != "config" && path != "partial" {
				continue
			}

			// Keep the self-symlinks Incus itself maintains.
			if d.Type()&fs.ModeSymlink != 0 && (path == "qemu.nvram" || path == "config/lxd-agent") {
				target, err := root.Readlink(path)
				if err == nil && !strings.Contains(target, "/") && target != "." && target != ".." {
					continue
				}
			}

			// Remove everything else (disallowed symlinks, device nodes, pipes, sockets).
			err = root.Remove(path)
			if err != nil {
				errs = append(errs, err)
				continue
			}

			removed = append(removed, filepath.Join(instPath, path))
		}
	}

	strip(".")

	return removed, errors.Join(errs...)
}

// stripInstanceMetadata mounts the instance, strips disallowed metadata entries and errors if any were found.
func (b *backend) stripInstanceMetadata(inst instance.Instance, op *operations.Operation) error {
	volType, err := InstanceTypeToVolumeType(inst.Type())
	if err != nil {
		return err
	}

	_, err = b.MountInstance(inst, op)
	if err != nil {
		return err
	}

	defer func() { _ = b.UnmountInstance(inst, op) }()

	removed, err := stripMetadata(drivers.GetVolumeMountPath(b.name, volType, project.Instance(inst.Project().Name, inst.Name())))
	if err != nil {
		return err
	}

	if len(removed) > 0 {
		b.logger.Warn("Removed disallowed entries from instance metadata", logger.Ctx{"instance": inst.Name(), "project": inst.Project().Name, "paths": removed})
		return fmt.Errorf("Instance metadata contained disallowed entries: %v", removed)
	}

	return nil
}

// CreateInstanceFromBackup restores a backup file onto the storage device. Because the backup file
// is unpacked and restored onto the storage device before the instance is created in the database
// it is necessary to return two functions; a post hook that can be run once the instance has been
// created in the database to run any storage layer finalisations, and a revert hook that can be
// run if the instance database load process fails that will remove anything created thus far.
func (b *backend) CreateInstanceFromBackup(srcBackup backup.Info, srcData io.ReadSeeker, op *operations.Operation) (func(instance.Instance) error, revert.Hook, error) {
	l := b.logger.AddContext(logger.Ctx{"project": srcBackup.Project, "instance": srcBackup.Name, "snapshots": srcBackup.Snapshots, "optimizedStorage": *srcBackup.OptimizedStorage})
	l.Debug("CreateInstanceFromBackup started")
	defer l.Debug("CreateInstanceFromBackup finished")

	// Get the volume name on storage.
	volStorageName := project.Instance(srcBackup.Project, srcBackup.Name)

	// Get the instance type.
	instanceType, err := instancetype.New(string(srcBackup.Type))
	if err != nil {
		return nil, nil, err
	}

	// Get the volume type.
	volType, err := InstanceTypeToVolumeType(instanceType)
	if err != nil {
		return nil, nil, err
	}

	contentType := drivers.ContentTypeFS
	if volType == drivers.VolumeTypeVM {
		contentType = drivers.ContentTypeBlock
	}

	var volumeConfig map[string]string

	if srcBackup.Config != nil && srcBackup.Config.Volume != nil {
		volumeConfig = srcBackup.Config.Volume.Config
	}

	// A qcow2 backup holds the raw disk content, so drop the format on a pool that can't hold qcow2 volumes.
	if volumeConfig["block.type"] == drivers.BlockVolumeTypeQcow2 {
		probe := b.GetVolume(volType, contentType, volStorageName, map[string]string{"block.type": drivers.BlockVolumeTypeQcow2})

		err = b.driver.ValidateVolume(probe, true)
		if err != nil {
			return nil, nil, fmt.Errorf("Failed validating backup volume format for storage pool %q: %w", b.Name(), err)
		}

		if probe.Config()["block.type"] != drivers.BlockVolumeTypeQcow2 {
			delete(volumeConfig, "block.type")
		}
	}

	// Get instance root size information.
	if srcBackup.Config != nil && srcBackup.Config.Container != nil {
		_, rootConfig, err := internalInstance.GetRootDiskDevice(srcBackup.Config.Container.ExpandedDevices)
		if err == nil && rootConfig["size"] != "" {
			if volumeConfig == nil {
				volumeConfig = map[string]string{}
			}

			volumeConfig["size"] = rootConfig["size"]
		}
	}

	// Check project restrictions against the volume config from the backup.
	err = b.state.DB.Cluster.Transaction(b.state.ShutdownCtx, func(ctx context.Context, tx *db.ClusterTx) error {
		return project.AllowVolumeConfig(tx, srcBackup.Project, b.name, volumeConfig, nil)
	})
	if err != nil {
		return nil, nil, err
	}

	importRevert := revert.New()
	defer importRevert.Fail()

	// Import dependent disks
	dependentVolumes, dependentRevert, err := b.createDependentVolumesFromBackup(srcBackup, srcData, op)
	if err != nil {
		return nil, nil, err
	}

	importRevert.Add(dependentRevert)

	vol := b.GetVolume(volType, contentType, volStorageName, volumeConfig)

	// The volume is restored as is, in the block format of the backup.
	b.prepareRestoredBlockVolume(vol)

	// Unpack the backup into the new storage volume(s).
	var volPostHook drivers.VolumePostHook
	var revertHook revert.Hook
	if volumeConfig["block.type"] == drivers.BlockVolumeTypeQcow2 {
		volPostHook, revertHook, err = b.qcow2UnpackVolume(vol, srcBackup.Snapshots, srcData, backup.DefaultBackupPrefix, op)
		if err != nil {
			return nil, nil, err
		}
	} else {
		volPostHook, revertHook, err = b.driver.CreateVolumeFromBackup(vol, srcBackup, srcData, backup.DefaultBackupPrefix, op)
		if err != nil {
			return nil, nil, err
		}
	}

	if revertHook != nil {
		importRevert.Add(revertHook)
	}

	// Strip unsafe symlinks before any host-side use of the metadata area.
	removed, err := stripMetadata(vol.MountPath())
	if err != nil {
		return nil, nil, err
	}

	if len(removed) > 0 {
		return nil, nil, fmt.Errorf("Backup metadata contained disallowed entries: %v", removed)
	}

	// Don't take over the path of an instance living on another pool (a dangling symlink is a leftover).
	symlinkPath := InstancePath(instanceType, srcBackup.Project, srcBackup.Name, false)
	symlinkTarget, err := os.Readlink(symlinkPath)
	if err == nil && symlinkTarget != vol.MountPath() && util.PathExists(symlinkTarget) {
		return nil, nil, errors.New("Cannot restore instance, already exists on another storage pool")
	}

	err = b.ensureInstanceSymlink(instanceType, srcBackup.Project, srcBackup.Name, vol.MountPath())
	if err != nil {
		return nil, nil, err
	}

	importRevert.Add(func() {
		_ = b.removeInstanceSymlink(instanceType, srcBackup.Project, srcBackup.Name)
	})

	if len(srcBackup.Snapshots) > 0 {
		err = b.ensureInstanceSnapshotSymlink(instanceType, srcBackup.Project, srcBackup.Name)
		if err != nil {
			return nil, nil, err
		}

		// The volume is removed by the revert too, so the symlink can't be left in place.
		importRevert.Add(func() {
			_ = os.Remove(InstancePath(instanceType, srcBackup.Project, srcBackup.Name, true))
		})
	}

	// Make sure the size isn't part of the instance volume after initial creation.
	if volumeConfig != nil {
		delete(volumeConfig, "size")
	}

	// Update information in the backup.yaml file.
	err = vol.MountTask(func(mountPath string, op *operations.Operation) error {
		// Reject a rootfs symlink which could redirect access to the host filesystem.
		if volType == drivers.VolumeTypeContainer {
			rootfsInfo, err := os.Lstat(filepath.Join(mountPath, "rootfs"))
			if err == nil && !rootfsInfo.IsDir() {
				return errors.New("Backup rootfs isn't a regular directory")
			}
		}

		return backup.UpdateInstanceConfig(b.state.DB.Cluster, srcBackup, mountPath, dependentVolumes)
	}, op)
	if err != nil {
		return nil, nil, fmt.Errorf("Error updating backup file: %w", err)
	}

	// Create a post hook function that will use the instance (that will be created) to setup a new volume
	// containing the instance's root disk device's config so that the driver's post hook function can access
	// that config to perform any post instance creation setup.
	postHook := func(inst instance.Instance) error {
		l.Debug("CreateInstanceFromBackup post hook started")
		defer l.Debug("CreateInstanceFromBackup post hook finished")

		postHookRevert := revert.New()
		defer postHookRevert.Fail()

		// Create database entry for new storage volume.
		var volumeDescription string
		var volumeConfig map[string]string
		volumeCreationDate := inst.CreationDate()

		if srcBackup.Config != nil && srcBackup.Config.Volume != nil {
			// If the backup restore interface provides volume config use it, otherwise use
			// default volume config for the storage pool.
			volumeDescription = srcBackup.Config.Volume.Description
			volumeConfig = maps.Clone(srcBackup.Config.Volume.Config)

			// Use volume's creation date if available.
			if !srcBackup.Config.Volume.CreatedAt.IsZero() {
				volumeCreationDate = srcBackup.Config.Volume.CreatedAt
			}
		}

		// Record the block format the volume was restored in.
		for _, key := range []string{"block.type", drivers.BlockFormatCheckKey} {
			if vol.Config()[key] != "" {
				if volumeConfig == nil {
					volumeConfig = map[string]string{}
				}

				volumeConfig[key] = vol.Config()[key]
			}
		}

		// Validate config and create database entry for new storage volume.
		// Strip unsupported config keys (in case the export was made from a different type of storage pool).
		err = VolumeDBCreate(b, inst.Project().Name, inst.Name(), volumeDescription, volType, false, volumeConfig, volumeCreationDate, time.Time{}, contentType, true, true)
		if err != nil {
			return err
		}

		postHookRevert.Add(func() { _ = VolumeDBDelete(b, inst.Project().Name, inst.Name(), volType) })

		// Record new volume with authorizer.
		authLocation := AuthorizationLocation(b.state, b)
		err = b.state.Authorizer.AddStoragePoolVolume(b.state.ShutdownCtx, inst.Project().Name, b.Name(), volType.Singular(), inst.Name(), authLocation)
		if err != nil {
			logger.Error("Failed to add storage volume to authorizer", logger.Ctx{"name": inst.Name(), "type": volType, "pool": b.Name(), "project": inst.Project().Name, "error": err})
		}

		postHookRevert.Add(func() {
			_ = b.state.Authorizer.DeleteStoragePoolVolume(b.state.ShutdownCtx, inst.Project().Name, b.Name(), volType.Singular(), inst.Name(), authLocation)
		})

		for i, backupFileSnap := range srcBackup.Snapshots {
			var volumeSnapDescription string
			var volumeSnapConfig map[string]string
			var volumeSnapExpiryDate time.Time
			var volumeSnapCreationDate time.Time

			// Check if snapshot volume config is available for restore and matches snapshot name.
			if srcBackup.Config != nil {
				if len(srcBackup.Config.Snapshots) > i && srcBackup.Config.Snapshots[i] != nil && srcBackup.Config.Snapshots[i].Name == backupFileSnap {
					// Use instance snapshot's creation date if snap info available.
					volumeSnapCreationDate = srcBackup.Config.Snapshots[i].CreatedAt
				}

				if len(srcBackup.Config.VolumeSnapshots) > i && srcBackup.Config.VolumeSnapshots[i] != nil && srcBackup.Config.VolumeSnapshots[i].Name == backupFileSnap {
					// If the backup restore interface provides volume snapshot config use it,
					// otherwise use default volume config for the storage pool.
					volumeSnapDescription = srcBackup.Config.VolumeSnapshots[i].Description
					volumeSnapConfig = srcBackup.Config.VolumeSnapshots[i].Config

					if srcBackup.Config.VolumeSnapshots[i].ExpiresAt != nil {
						volumeSnapExpiryDate = *srcBackup.Config.VolumeSnapshots[i].ExpiresAt
					}

					// Use volume's creation date if available.
					if !srcBackup.Config.VolumeSnapshots[i].CreatedAt.IsZero() {
						volumeSnapCreationDate = srcBackup.Config.VolumeSnapshots[i].CreatedAt
					}
				}
			}

			newSnapshotName := drivers.GetSnapshotVolumeName(inst.Name(), backupFileSnap)

			// Validate config and create database entry for new storage volume.
			// Strip unsupported config keys (in case the export was made from a different type of storage pool).
			err = VolumeDBCreate(b, inst.Project().Name, newSnapshotName, volumeSnapDescription, volType, true, volumeSnapConfig, volumeSnapCreationDate, volumeSnapExpiryDate, contentType, true, true)
			if err != nil {
				return err
			}

			postHookRevert.Add(func() { _ = VolumeDBDelete(b, inst.Project().Name, newSnapshotName, volType) })
		}

		// Generate the effective root device volume for instance.
		volStorageName := project.Instance(inst.Project().Name, inst.Name())
		vol := b.GetVolume(volType, contentType, volStorageName, volumeConfig)
		err = b.applyInstanceRootDiskOverrides(inst, &vol)
		if err != nil {
			return err
		}

		// Save any changes that have occurred to the instance's config to the on-disk backup.yaml file.
		err = b.UpdateInstanceBackupFile(inst, false, op)
		if err != nil {
			return fmt.Errorf("Failed updating backup file: %w", err)
		}

		// If the driver returned a post hook, run it now.
		if volPostHook != nil {
			// Initialize new volume containing root disk config supplied in instance.
			err = volPostHook(vol)
			if err != nil {
				return err
			}
		}

		rootDiskConf := vol.Config()

		// Apply quota config from root device if its set. Should be done after driver's post hook if set
		// so that any volume initialisation has been completed first.
		if rootDiskConf["size"] != "" {
			size := rootDiskConf["size"]
			l.Debug("Applying volume quota from root disk config", logger.Ctx{"size": size})

			allowUnsafeResize := false

			if vol.Type() == drivers.VolumeTypeContainer {
				// Enable allowUnsafeResize for container imports so that filesystem resize
				// safety checks are avoided in order to allow more imports to succeed when
				// otherwise the pre-resize estimated checks of resize2fs would prevent
				// import. If there is truly insufficient size to complete the import the
				// resize will still fail, but its OK as we will then delete the volume
				// rather than leaving it in a corrupted state. We don't need to do this
				// for non-container volumes (nor should we) because block volumes won't
				// error if we shrink them too much, and custom volumes can be created at
				// the correct size immediately and don't need a post-import resize step.
				allowUnsafeResize = true
			}

			err = b.driver.SetVolumeQuota(vol, size, allowUnsafeResize, op)
			if err != nil {
				// The restored volume can end up being larger than the root disk config's size
				// property due to the block boundary rounding some storage drivers use. As such
				// if the restored volume is larger than the config's size and it cannot be shrunk
				// to the equivalent size on the target storage driver, don't fail as the backup
				// has still been restored successfully.
				if !errors.Is(err, drivers.ErrCannotBeShrunk) {
					return fmt.Errorf("Failed applying volume quota to root disk: %w", err)
				}

				l.Warn("Could not apply volume quota from root disk config as restored volume cannot be shrunk", logger.Ctx{"size": size})
			}

			// Apply the filesystem volume quota (only when main volume is block).
			if vol.IsVMBlock() {
				vmStateSize := rootDiskConf["size.state"]

				// Apply default VM config filesystem size if main volume size is specified and
				// no custom vmStateSize is specified. This way if the main volume size is empty
				// (i.e removing quota) then this will also pass empty quota for the config
				// filesystem volume as well, allowing a former quota to be removed from both
				// volumes.
				if vmStateSize == "" && size != "" {
					vmStateSize = b.driver.Info().DefaultVMBlockFilesystemSize
				}

				l.Debug("Applying filesystem volume quota from root disk config", logger.Ctx{"size.state": vmStateSize})

				fsVol := vol.NewVMBlockFilesystemVolume()
				err := b.driver.SetVolumeQuota(fsVol, vmStateSize, allowUnsafeResize, op)
				if errors.Is(err, drivers.ErrCannotBeShrunk) {
					l.Warn("Could not apply VM filesystem volume quota from root disk config as restored volume cannot be shrunk", logger.Ctx{"size": vmStateSize})
				} else if err != nil {
					return fmt.Errorf("Failed applying filesystem volume quota to root disk: %w", err)
				}
			}
		}

		postHookRevert.Success()
		return nil
	}

	// Hand everything created so far to the caller, the dependent volumes included.
	cleanup := importRevert.Clone().Fail
	importRevert.Success()

	return postHook, cleanup, nil
}

// CreateInstanceFromCopy copies an instance volume and optionally its snapshots to new volume(s).
func (b *backend) CreateInstanceFromCopy(inst instance.Instance, src instance.Instance, snapshots bool, allowInconsistent bool, op *operations.Operation) error {
	l := b.logger.AddContext(logger.Ctx{"project": inst.Project().Name, "instance": inst.Name(), "src": src.Name(), "snapshots": snapshots})
	l.Debug("CreateInstanceFromCopy started")
	defer l.Debug("CreateInstanceFromCopy finished")

	// Write any state held outside the source volume back to it.
	err := mirror.Flush(src.RunPath())
	if err != nil {
		return fmt.Errorf("Failed saving local instance state: %w", err)
	}

	err = b.isStatusReady()
	if err != nil {
		return err
	}

	if inst.Type() != src.Type() {
		return errors.New("Instance types must match")
	}

	volType, err := InstanceTypeToVolumeType(inst.Type())
	if err != nil {
		return err
	}

	contentType := InstanceContentType(inst)

	// Get the source storage pool.
	srcPool, err := LoadByInstance(b.state, src)
	if err != nil {
		return err
	}

	srcPoolBackend, ok := srcPool.(*backend)
	if !ok {
		return errors.New("Source pool is not a backend")
	}

	// Check source volume exists, and get its config.
	srcConfig, err := srcPool.GenerateInstanceBackupConfig(src, snapshots, true, op)
	if err != nil {
		return fmt.Errorf("Failed generating instance copy config: %w", err)
	}

	// If we are copying snapshots, retrieve a list of snapshots from source volume.
	var snapshotNames []string
	if snapshots {
		snapshotNames = make([]string, 0, len(srcConfig.VolumeSnapshots))
		for _, snapshot := range srcConfig.VolumeSnapshots {
			snapshotNames = append(snapshotNames, snapshot.Name)
		}
	}

	volStorageName := project.Instance(inst.Project().Name, inst.Name())
	vol := b.GetVolume(volType, contentType, volStorageName, srcConfig.Volume.Config)

	volExists, err := b.driver.HasVolume(vol)
	if err != nil {
		return err
	}

	if volExists {
		return errors.New("Cannot create volume, already exists on target storage")
	}

	// Setup reverter.
	reverter := revert.New()
	defer reverter.Fail()

	// Some driver backing stores require that running instances be frozen during copy.
	if !src.IsSnapshot() && srcPoolBackend.driver.Info().RunningCopyFreeze && src.IsRunning() && !src.IsFrozen() && !allowInconsistent {
		b.logger.Info("Freezing instance for consistent copy")
		err = src.Freeze()
		if err != nil {
			return err
		}

		defer logger.WarnOnError(src.Unfreeze, "Failed to unfreeze instance")

		// Attempt to sync the filesystem.
		_ = linux.SyncFS(src.RootfsPath())
	}

	reverter.Add(func() { _ = b.DeleteInstance(inst, op) })

	if b.Name() == srcPool.Name() {
		l.Debug("CreateInstanceFromCopy same-pool mode detected")

		// Get the src volume name on storage.
		srcVolStorageName := project.Instance(src.Project().Name, src.Name())
		srcVol := b.GetVolume(volType, contentType, srcVolStorageName, srcConfig.Volume.Config)

		// The volume is copied byte for byte, so it keeps the format of a source without block.type.
		b.pinKeylessBlockFormat(srcConfig.Volume.Config, vol)

		// A snapshot layer of an earlier release can hold raw data, so a head copied from it is checked once.
		if src.IsSnapshot() && drivers.IsQcow2Block(vol) {
			vol.Config()[drivers.BlockFormatCheckKey] = "true"
		}

		// Validate config and create database entry for new storage volume.
		err = VolumeDBCreate(b, inst.Project().Name, inst.Name(), "", vol.Type(), false, vol.Config(), inst.CreationDate(), time.Time{}, contentType, false, true)
		if err != nil {
			// Keep any existing root volume record and its snapshots.
			reverter.Success()
			return err
		}

		reverter.Add(func() { _ = VolumeDBDelete(b, inst.Project().Name, inst.Name(), volType) })

		// Record new volume with authorizer.
		authLocation := AuthorizationLocation(b.state, b)
		err = b.state.Authorizer.AddStoragePoolVolume(b.state.ShutdownCtx, inst.Project().Name, b.Name(), volType.Singular(), inst.Name(), authLocation)
		if err != nil {
			logger.Error("Failed to add storage volume to authorizer", logger.Ctx{"name": inst.Name(), "type": volType, "pool": b.Name(), "project": inst.Project().Name, "error": err})
		}

		reverter.Add(func() {
			_ = b.state.Authorizer.DeleteStoragePoolVolume(b.state.ShutdownCtx, inst.Project().Name, b.Name(), volType.Singular(), inst.Name(), authLocation)
		})

		// Create database entries for new storage volume snapshots.
		for i, snapName := range snapshotNames {
			newSnapshotName := drivers.GetSnapshotVolumeName(inst.Name(), snapName)
			var volumeSnapExpiryDate time.Time
			if srcConfig.VolumeSnapshots[i].ExpiresAt != nil {
				volumeSnapExpiryDate = *srcConfig.VolumeSnapshots[i].ExpiresAt
			}

			// Validate config and create database entry for new storage volume.
			err = VolumeDBCreate(b, inst.Project().Name, newSnapshotName, srcConfig.VolumeSnapshots[i].Description, vol.Type(), true, srcConfig.VolumeSnapshots[i].Config, srcConfig.VolumeSnapshots[i].CreatedAt, volumeSnapExpiryDate, vol.ContentType(), false, true)
			if err != nil {
				return err
			}

			reverter.Add(func() { _ = VolumeDBDelete(b, inst.Project().Name, newSnapshotName, vol.Type()) })
		}

		// Generate the effective root device volume for instance.
		err = b.applyInstanceRootDiskOverrides(inst, &vol)
		if err != nil {
			return err
		}

		err = b.driver.CreateVolumeFromCopy(vol, srcVol, snapshots, allowInconsistent, op)
		if err != nil {
			return err
		}

		// A later failure removes the copied volume and its snapshots while their records still exist.
		reverter.Add(func() {
			for _, snapName := range slices.Backward(snapshotNames) {
				snapVol, err := vol.NewSnapshot(snapName)
				if err == nil {
					_ = b.driver.DeleteVolumeSnapshot(snapVol, op)
				}
			}

			_ = b.driver.DeleteVolume(vol, op)
		})

		// A snapshot of the source created meanwhile leaves the copied head without a base.
		if len(snapshotNames) > 0 {
			err = b.qcow2SortLayers(vol, inst.Project().Name, op)
			if err != nil {
				l.Warn("Failed putting the qcow2 layers in the order of the snapshots", logger.Ctx{"err": err})
			}
		}

		newDevices := inst.ExpandedDevices()
		err = src.ForEachDependentDiskType(func(dev deviceConfig.DeviceNamed) error {
			// Load the pool for the disk.
			diskPool, err := LoadByName(b.state, newDevices[dev.Name]["pool"])
			if err != nil {
				return fmt.Errorf("Failed loading storage pool: %w", err)
			}

			storageProjectName, err := project.StorageVolumeProject(b.state.DB.Cluster, inst.Project().Name, db.StoragePoolVolumeTypeCustom)
			if err != nil {
				return err
			}

			srcStorageProjectName, err := project.StorageVolumeProject(b.state.DB.Cluster, src.Project().Name, db.StoragePoolVolumeTypeCustom)
			if err != nil {
				return err
			}

			newVolName, _ := internalInstance.SplitVolumeSource(newDevices[dev.Name]["source"])
			srcVolName, _ := internalInstance.SplitVolumeSource(dev.Config["source"])

			// Copying from an instance snapshot, use the matching volume snapshot.
			depSnapshots := snapshots
			if src.IsSnapshot() {
				_, snapName, _ := api.GetParentAndSnapshotName(src.Name())
				srcVolName = drivers.GetSnapshotVolumeName(srcVolName, snapName)
				depSnapshots = false
			}

			// Create the copy flagged, as a volume snapshot backfilled when the disk was attached isn't.
			var config map[string]string
			if util.IsTrue(newDevices[dev.Name]["dependent"]) {
				srcDiskPool, err := LoadByName(b.state, dev.Config["pool"])
				if err != nil {
					return fmt.Errorf("Failed loading storage pool: %w", err)
				}

				srcDiskVol, err := VolumeDBGet(srcDiskPool, srcStorageProjectName, srcVolName, drivers.VolumeTypeCustom)
				if err != nil {
					return err
				}

				config = maps.Clone(srcDiskVol.Config)
				if config == nil {
					config = map[string]string{}
				}

				config["dependent"] = "true"
			}

			err = diskPool.CreateCustomVolumeFromCopy(storageProjectName, srcStorageProjectName, newVolName, "", config, dev.Config["pool"], srcVolName, depSnapshots, op)
			if err != nil {
				return err
			}

			// A later failure removes the volume this copy created.
			reverter.Add(func() { _ = diskPool.DeleteCustomVolume(storageProjectName, newVolName, op) })

			return nil
		})
		if err != nil {
			return err
		}
	} else {
		// We are copying volumes between storage pools so use migration system as it will
		// be able to negotiate a common transfer method between pool types.
		l.Debug("CreateInstanceFromCopy cross-pool mode detected")

		// Negotiate the migration type to use.
		offeredTypes := srcPool.MigrationTypes(contentType, false, snapshots, false, true)
		offerHeader := localMigration.TypesToHeader(offeredTypes...)
		migrationTypes, err := localMigration.MatchTypes(offerHeader, FallbackMigrationType(contentType), b.MigrationTypes(contentType, false, snapshots, false, true))
		if err != nil {
			return fmt.Errorf("Failed to negotiate copy migration type: %w", err)
		}

		var srcVolumeSize int64

		// For VMs, get source volume size so that target can create the volume the same size.
		if src.Type() == instancetype.VM {
			srcVolumeSize, err = InstanceDiskBlockSize(srcPool, src, op)
			if err != nil {
				return fmt.Errorf("Failed getting source disk size: %w", err)
			}
		}

		var migrationSnapshots []*migration.Snapshot
		if snapshots {
			migrationSnapshots, err = VolumeSnapshotsToMigrationSnapshots(srcConfig.VolumeSnapshots, src.Project().Name, srcPool, contentType, volType, src.Name())
			if err != nil {
				return err
			}
		}

		newDevices := inst.ExpandedDevices().CloneNative()

		// Copying from an instance snapshot, the matching volume snapshots are sent without snapshots of their own.
		srcSnapName := ""
		if src.IsSnapshot() {
			_, srcSnapName, _ = api.GetParentAndSnapshotName(src.Name())
		}

		depSnapshots := snapshots && srcSnapName == ""
		dependentVolumesOffer, err := GenerateDependentVolumesOffer(b.state, srcConfig, src.ExpandedDevices().CloneNative(), src.Project().Name, depSnapshots, newDevices, nil, false)
		if err != nil {
			err := fmt.Errorf("Failed generating instance depending volumes offer: %w", err)
			return err
		}

		if srcSnapName != "" {
			for _, dependentVolume := range dependentVolumesOffer {
				dependentVolume.Snapshots = nil
			}
		}

		volumesWithTypes, err := DependentVolumesMatchMigrationType(b.state, &migration.MigrationHeader{DependentVolumes: dependentVolumesOffer}, depSnapshots, newDevices, false, false)
		if err != nil {
			err := fmt.Errorf("Failed to negotiate migration types for dependent volumes: %w", err)
			return err
		}

		srcDependentVolumes := []localMigration.DependentVolumeArgs{}
		dstDependentVolumes := []localMigration.DependentVolumeArgs{}
		for _, volWithType := range volumesWithTypes {
			srcVol := localMigration.ProtobufToDependentVolume(volWithType.Volume, volWithType.VolumeTypes[0], nil)
			if srcSnapName != "" {
				srcVol.Name = fmt.Sprintf("%s/%s", srcVol.Name, srcSnapName)
			}

			srcDependentVolumes = append(srcDependentVolumes, srcVol)

			vol := localMigration.ProtobufToDependentVolume(volWithType.Volume, volWithType.VolumeTypes[0], newDevices[volWithType.Volume.GetDeviceName()])
			dstDependentVolumes = append(dstDependentVolumes, vol)
		}

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		// Run sender and receiver in separate go routines to prevent deadlocks.
		g, ctx := errgroup.WithContext(ctx)

		// Use in-memory pipe pair to simulate a connection between the sender and receiver.
		// Use context from error group so that if either side fails the pipes are closed.
		aEnd, bEnd := memorypipe.NewPipePair(ctx)

		// Start each side of the migration concurrently and collect any errors.
		g.Go(func() error {
			return srcPool.MigrateInstance(src, aEnd, &localMigration.VolumeSourceArgs{
				IndexHeaderVersion: localMigration.IndexHeaderVersion,
				Name:               src.Name(),
				Snapshots:          snapshotNames,
				MigrationType:      migrationTypes[0],
				TrackProgress:      true, // Do use a progress tracker on sender.
				AllowInconsistent:  allowInconsistent,
				VolumeOnly:         !snapshots,
				Info:               &localMigration.Info{Config: srcConfig},
				StorageMove:        true,
				DependentVolumes:   srcDependentVolumes,
			}, op)
		})

		g.Go(func() error {
			return b.CreateInstanceFromMigration(inst, bEnd, localMigration.VolumeTargetArgs{
				IndexHeaderVersion:    localMigration.IndexHeaderVersion,
				Name:                  inst.Name(),
				Snapshots:             migrationSnapshots,
				MigrationType:         migrationTypes[0],
				VolumeSize:            srcVolumeSize, // Block size setting override.
				TrackProgress:         false,         // Do not use a progress tracker on receiver.
				VolumeOnly:            !snapshots,
				StoragePool:           srcPool.Name(),
				DependentVolumes:      dstDependentVolumes,
				AllowDependentVolumes: true, // Access was checked by the API handler.
				AllowBaseImage:        true, // The sender is the local source pool.
			}, op)
		})

		err = g.Wait()
		if err != nil {
			return fmt.Errorf("Create instance volume from copy failed: %w", err)
		}
	}

	// Strip unsafe symlinks, including any hidden in a copied-from snapshot, before the instance path exists.
	err = b.stripInstanceMetadata(inst, op)
	if err != nil {
		return err
	}

	// Setup the symlinks.
	err = b.ensureInstanceSymlink(inst.Type(), inst.Project().Name, inst.Name(), vol.MountPath())
	if err != nil {
		return err
	}

	if len(snapshotNames) > 0 {
		err = b.ensureInstanceSnapshotSymlink(inst.Type(), inst.Project().Name, inst.Name())
		if err != nil {
			return err
		}
	}

	reverter.Success()
	return nil
}

// customVolumeRefreshMode selects the part of a custom volume refresh that runs.
type customVolumeRefreshMode int

const (
	// customVolumeRefreshFull checks, then refreshes.
	customVolumeRefreshFull customVolumeRefreshMode = iota

	// customVolumeRefreshCheck only runs the checks that precede any change.
	customVolumeRefreshCheck

	// customVolumeRefreshPrechecked refreshes after a passed check, without asking the volume's users again.
	customVolumeRefreshPrechecked
)

// RefreshCustomVolume refreshes custom volumes (and optionally snapshots) during the custom volume copy operations.
// Snapshots that are not present in the source but are in the destination are removed from the
// destination if snapshots are included in the synchronization.
func (b *backend) RefreshCustomVolume(projectName string, srcProjectName string, volName string, desc string, config map[string]string, srcPoolName, srcVolName string, snapshots bool, excludeOlder bool, op *operations.Operation) error {
	return b.refreshCustomVolume(projectName, srcProjectName, volName, desc, config, srcPoolName, srcVolName, snapshots, excludeOlder, op, customVolumeRefreshFull, nil)
}

// refreshCustomVolume runs the part of RefreshCustomVolume that the mode selects. A check adds the size that the volume would
// grow to, by its record ID, to grownSizes.
func (b *backend) refreshCustomVolume(projectName string, srcProjectName string, volName string, desc string, config map[string]string, srcPoolName, srcVolName string, snapshots bool, excludeOlder bool, op *operations.Operation, mode customVolumeRefreshMode, grownSizes map[int64]string) error {
	l := b.logger.AddContext(logger.Ctx{"project": projectName, "srcProjectName": srcProjectName, "volName": volName, "desc": desc, "config": config, "srcPoolName": srcPoolName, "srcVolName": srcVolName, "snapshots": snapshots})
	l.Debug("RefreshCustomVolume started")
	defer l.Debug("RefreshCustomVolume finished")

	err := b.isStatusReady()
	if err != nil {
		return err
	}

	// A refresh must not write into a volume that a running instance uses.
	dstVol, err := VolumeDBGet(b, projectName, volName, drivers.VolumeTypeCustom)
	if err != nil && !response.IsNotFoundError(err) {
		return err
	}

	if dstVol != nil && mode != customVolumeRefreshCheck {
		release, err := ReserveCustomVolumeOverwrite(b.name, projectName, volName)
		if err != nil {
			return err
		}

		defer release()
	}

	if dstVol != nil && mode != customVolumeRefreshPrechecked {
		err = CheckCustomVolumeRefresh(b.state, b.name, projectName, &dstVol.StorageVolume)
		if err != nil {
			return err
		}
	}

	if srcProjectName == "" {
		srcProjectName = projectName
	}

	// Setup the source pool backend instance.
	var srcPool Pool
	if b.name == srcPoolName {
		srcPool = b // Source and target are in the same pool so share pool var.
	} else {
		// Source is in a different pool to target, so load the pool.
		srcPool, err = LoadByName(b.state, srcPoolName)
		if err != nil {
			return err
		}
	}

	// Check source volume exists and is custom type, and get its config.
	srcConfig, err := srcPool.GenerateCustomVolumeBackupConfig(srcProjectName, srcVolName, snapshots, op)
	if err != nil {
		return fmt.Errorf("Failed generating volume refresh config: %w", err)
	}

	// Use the source volume's config if not supplied.
	if config == nil {
		config = srcConfig.Volume.Config
	}

	// Check project restrictions against the effective config.
	err = b.state.DB.Cluster.Transaction(b.state.ShutdownCtx, func(ctx context.Context, tx *db.ClusterTx) error {
		return project.AllowVolumeConfig(tx, projectName, b.name, config, nil)
	})
	if err != nil {
		return err
	}

	// Use the source volume's description if not supplied.
	if desc == "" {
		desc = srcConfig.Volume.Description
	}

	contentDBType, err := VolumeContentTypeNameToContentType(srcConfig.Volume.ContentType)
	if err != nil {
		return err
	}

	// Get the source volume's content type.
	contentType, err := VolumeDBContentTypeToContentType(contentDBType)
	if err != nil {
		return err
	}

	if contentType != drivers.ContentTypeFS && contentType != drivers.ContentTypeBlock {
		return fmt.Errorf("Volume of content type %q cannot be refreshed", contentType)
	}

	// A refresh must not change the target's content type, otherwise the two layouts get mixed.
	if dstVol != nil && dstVol.ContentType != srcConfig.Volume.ContentType {
		return fmt.Errorf("Volume of content type %q cannot be refreshed from a volume of content type %q", dstVol.ContentType, srcConfig.Volume.ContentType)
	}

	storagePoolSupported := slices.Contains(b.Driver().Info().VolumeTypes, drivers.VolumeTypeCustom)
	if !storagePoolSupported {
		return errors.New("Storage pool does not support custom volume type")
	}

	// A same-pool refresh copies the data byte for byte, so check the formats of an existing target before changing anything.
	if srcPool == b && dstVol != nil {
		targetVol := b.GetVolume(drivers.VolumeTypeCustom, contentType, project.StorageVolume(projectName, volName), dstVol.Config)
		srcVols := []drivers.Volume{b.GetVolume(drivers.VolumeTypeCustom, contentType, project.StorageVolume(srcProjectName, srcVolName), srcConfig.Volume.Config)}
		for _, srcSnap := range srcConfig.VolumeSnapshots {
			srcSnapVolName := drivers.GetSnapshotVolumeName(srcVolName, srcSnap.Name)
			srcVols = append(srcVols, b.GetVolume(drivers.VolumeTypeCustom, contentType, project.StorageVolume(srcProjectName, srcSnapVolName), srcSnap.Config))
		}

		err = drivers.CheckBlockFormatsMatch(targetVol, srcVols...)
		if err != nil {
			return err
		}

		// The target keeps its stored format, whatever config the caller supplied.
		config = util.CloneMap(config)
		if dstVol.Config["block.type"] != "" {
			config["block.type"] = dstVol.Config["block.type"]
		} else {
			delete(config, "block.type")
		}
	}

	// A check stops before anything changes, leaving the size that the volume would grow to for the caller to check.
	if mode == customVolumeRefreshCheck {
		if grownSizes != nil && dstVol != nil && dstVol.Config["size"] != "" && sizeGivesMoreRoom(config["size"], dstVol.Config["size"]) {
			grownSizes[dstVol.ID] = config["size"]
		}

		return nil
	}

	reverter := revert.New()
	defer reverter.Fail()

	// Only send the snapshots that the target needs when refreshing.
	// There is currently no recorded creation timestamp, so we can only detect changes based on name.
	var snapshotNames []string
	var deleteSnapshots []string
	if snapshots {
		// Compare snapshots.
		sourceSnapshotComparable := make([]ComparableSnapshot, 0, len(srcConfig.VolumeSnapshots))
		for _, sourceSnap := range srcConfig.VolumeSnapshots {
			sourceSnapshotComparable = append(sourceSnapshotComparable, ComparableSnapshot{
				Name:         sourceSnap.Name,
				CreationDate: sourceSnap.CreatedAt,
			})
		}

		targetSnaps, err := VolumeDBSnapshotsGet(b, projectName, volName, drivers.VolumeTypeCustom)
		if err != nil {
			return err
		}

		targetSnapshotsComparable := make([]ComparableSnapshot, 0, len(targetSnaps))
		for _, targetSnap := range targetSnaps {
			_, targetSnapName, _ := api.GetParentAndSnapshotName(targetSnap.Name)

			targetSnapshotsComparable = append(targetSnapshotsComparable, ComparableSnapshot{
				Name:         targetSnapName,
				CreationDate: targetSnap.CreationDate,
			})
		}

		// A snapshot whose data never arrived, as a refresh that stopped leaves it, is copied again.
		err = MarkMissingCustomSnapshots(b, projectName, volName, sourceSnapshotComparable, targetSnapshotsComparable, op)
		if err != nil {
			return err
		}

		syncSourceSnapshotIndexes, deleteTargetSnapshotIndexes := CompareSnapshots(sourceSnapshotComparable, targetSnapshotsComparable, excludeOlder)

		// Delete extra snapshots first. Across pools the receiver does it once the refresh's size is accepted.
		for _, deleteTargetSnapIndex := range deleteTargetSnapshotIndexes {
			if srcPool != b {
				deleteSnapshots = append(deleteSnapshots, targetSnaps[deleteTargetSnapIndex].Name)
				continue
			}

			err = b.DeleteCustomVolumeSnapshot(projectName, targetSnaps[deleteTargetSnapIndex].Name, op)
			if err != nil {
				return err
			}
		}

		// Ensure that only the requested snapshots are included in the source config.
		allSnapshots := srcConfig.VolumeSnapshots
		srcConfig.VolumeSnapshots = make([]*api.StorageVolumeSnapshot, 0, len(syncSourceSnapshotIndexes))
		for _, syncSourceSnapIndex := range syncSourceSnapshotIndexes {
			snapshotNames = append(snapshotNames, allSnapshots[syncSourceSnapIndex].Name)
			srcConfig.VolumeSnapshots = append(srcConfig.VolumeSnapshots, allSnapshots[syncSourceSnapIndex])
		}
	}

	volStorageName := project.StorageVolume(projectName, volName)
	vol := b.GetVolume(drivers.VolumeTypeCustom, contentType, volStorageName, util.CloneMap(config))
	finishSize := func(bool) error { return nil }

	// Get the src volume name on storage.
	srcVolStorageName := project.StorageVolume(srcProjectName, srcVolName)
	srcVol := srcPool.GetVolume(drivers.VolumeTypeCustom, contentType, srcVolStorageName, srcConfig.Volume.Config)

	if srcPool == b {
		l.Debug("RefreshCustomVolume same-pool mode detected")

		// An existing volume keeps its size or grows to the one this refresh brings.
		if dstVol != nil {
			finishSize, err = b.prepareCustomVolumeRefreshSize(projectName, volName, vol, dstVol.Config["size"], config["size"], false, op)
			if err != nil {
				return err
			}

			defer func() { _ = finishSize(false) }()
		}

		// Only refresh the snapshots that the target needs.
		srcSnapVols := make([]drivers.Volume, 0, len(srcConfig.VolumeSnapshots))
		for _, srcSnap := range srcConfig.VolumeSnapshots {
			newSnapshotName := drivers.GetSnapshotVolumeName(volName, srcSnap.Name)
			snapExpiryDate := time.Time{}
			if srcSnap.ExpiresAt != nil {
				snapExpiryDate = *srcSnap.ExpiresAt
			}

			// Validate config and create database entry for new storage volume from source volume config.
			err = VolumeDBCreate(b, projectName, newSnapshotName, srcSnap.Description, drivers.VolumeTypeCustom, true, srcSnap.Config, srcSnap.CreatedAt, snapExpiryDate, contentType, false, true)
			if err != nil {
				return err
			}

			reverter.Add(func() { _ = VolumeDBDelete(b, projectName, newSnapshotName, vol.Type()) })

			// Generate source snapshot volumes list.
			srcSnapVolumeName := drivers.GetSnapshotVolumeName(srcVolName, srcSnap.Name)
			srcSnapVolStorageName := project.StorageVolume(srcProjectName, srcSnapVolumeName)
			srcSnapVol := srcPool.GetVolume(drivers.VolumeTypeCustom, contentType, srcSnapVolStorageName, srcSnap.Config)
			srcSnapVols = append(srcSnapVols, srcSnapVol)
		}

		// A snapshot layer of an earlier release can hold raw data, so a head refreshed from it is checked once.
		srcFormatConfig := srcConfig.Volume.Config
		if internalInstance.IsSnapshot(srcVolName) && drivers.IsQcow2Block(vol) {
			srcFormatConfig = util.CloneMap(srcFormatConfig)
			srcFormatConfig[drivers.BlockFormatCheckKey] = "true"
		}

		err = b.inheritBlockFormatCheck(srcFormatConfig, projectName, volName, vol)
		if err != nil {
			return err
		}

		// Without the snapshots, the target's are its own even where a name matches the source's.
		vol.SetSnapshotsReconciled(snapshots)

		err = b.driver.RefreshVolume(vol, srcVol, srcSnapVols, false, op)
		if err != nil {
			return err
		}

		// Every move keeps the data, so the next refresh can retry a failed sort.
		err = b.qcow2SortLayers(vol, projectName, op)
		if err != nil {
			l.Warn("Failed putting the qcow2 layers in the order of the snapshots", logger.Ctx{"err": err})
		}
	} else {
		l.Debug("RefreshCustomVolume cross-pool mode detected")

		// Negotiate the migration type to use.
		offeredTypes := srcPool.MigrationTypes(contentType, true, snapshots, false, true)
		offerHeader := localMigration.TypesToHeader(offeredTypes...)
		migrationTypes, err := localMigration.MatchTypes(offerHeader, FallbackMigrationType(contentType), b.MigrationTypes(contentType, true, snapshots, false, true))
		if err != nil {
			return fmt.Errorf("Failed to negotiate copy migration type: %w", err)
		}

		var volSize int64

		if contentType == drivers.ContentTypeBlock {
			err = srcVol.MountTask(func(mountPath string, op *operations.Operation) error {
				srcPoolBackend, ok := srcPool.(*backend)
				if !ok {
					return errors.New("Pool is not a backend")
				}

				volDiskPath, err := srcPoolBackend.driver.GetVolumeDiskPath(srcVol)
				if err != nil {
					return err
				}

				volSize, err = drivers.VolumeBlockSizeBytes(srcVol, volDiskPath)
				if err != nil {
					return err
				}

				return nil
			}, nil)
			if err != nil {
				return err
			}
		}

		var migrationSnapshots []*migration.Snapshot
		if snapshots {
			migrationSnapshots, err = VolumeSnapshotsToMigrationSnapshots(srcConfig.VolumeSnapshots, srcProjectName, srcPool, contentType, drivers.VolumeTypeCustom, srcVolName)
			if err != nil {
				return err
			}
		}

		ctx, cancel := context.WithCancel(context.Background())

		// Use in-memory pipe pair to simulate a connection between the sender and receiver.
		aEnd, bEnd := memorypipe.NewPipePair(ctx)

		// Run sender and receiver in separate go routines to prevent deadlocks.
		aEndErrCh := make(chan error, 1)
		bEndErrCh := make(chan error, 1)
		go func() {
			err := srcPool.MigrateCustomVolume(srcProjectName, aEnd, &localMigration.VolumeSourceArgs{
				IndexHeaderVersion: localMigration.IndexHeaderVersion,
				Name:               srcVolName,
				Snapshots:          snapshotNames,
				MigrationType:      migrationTypes[0],
				TrackProgress:      true, // Do use a progress tracker on sender.
				ContentType:        string(contentType),
				Info:               &localMigration.Info{Config: srcConfig},
				VolumeOnly:         !snapshots,
				StorageMove:        true,
			}, op)
			if err != nil {
				cancel()
			}

			aEndErrCh <- err
		}()

		go func() {
			err := b.CreateCustomVolumeFromMigration(projectName, bEnd, localMigration.VolumeTargetArgs{
				IndexHeaderVersion: localMigration.IndexHeaderVersion,
				Name:               volName,
				Description:        desc,
				Config:             config,
				Snapshots:          migrationSnapshots,
				MigrationType:      migrationTypes[0],
				TrackProgress:      false, // Do not use a progress tracker on receiver.
				ContentType:        string(contentType),
				VolumeSize:         volSize, // Block size setting override.
				Refresh:            true,
				VolumeOnly:         !snapshots,
				StoragePool:        srcPoolName,
				DeleteSnapshots:    deleteSnapshots,
			}, op)
			if err != nil {
				cancel()
			}

			bEndErrCh <- err
		}()

		// Capture errors from the sender and receiver from their result channels.
		errs := []error{}
		aEndErr := <-aEndErrCh
		if aEndErr != nil {
			_ = aEnd.Close()
			errs = append(errs, aEndErr)
		}

		bEndErr := <-bEndErrCh
		if bEndErr != nil {
			errs = append(errs, bEndErr)
		}

		cancel()

		if len(errs) > 0 {
			// A target this refresh created for a failed transfer is removed, an existing one is kept.
			if bEndErr == nil && dstVol == nil {
				err := b.DeleteCustomVolume(projectName, volName, op)
				if err != nil {
					errs = append(errs, fmt.Errorf("Failed removing incomplete target volume %q: %w", volName, err))
				}
			}

			return fmt.Errorf("Refresh custom volume from copy failed: %v", errs)
		}
	}

	reverter.Success()

	return finishSize(true)
}

// InstanceRefreshIncompleteError is returned by RefreshInstance when the refresh failed after every volume of it was
// refreshed, keeping the snapshots it added and their records.
type InstanceRefreshIncompleteError struct {
	Err error
}

// Error returns the error message.
func (e *InstanceRefreshIncompleteError) Error() string {
	return e.Err.Error()
}

// Unwrap returns the underlying error.
func (e *InstanceRefreshIncompleteError) Unwrap() error {
	return e.Err
}

// instanceRefreshDependent is a dependent volume that an instance refresh within one root pool refreshes.
type instanceRefreshDependent struct {
	pool           Pool   // Pool of the target volume.
	projectName    string // Storage project of the target volume.
	volName        string // Target volume.
	srcProjectName string // Storage project of the source volume.
	srcPoolName    string // Pool of the source volume.
	srcVolName     string // Source volume, its snapshot when refreshing from an instance snapshot.
}

// refresh runs the part of the dependent volume's refresh that the mode selects.
func (d instanceRefreshDependent) refresh(snapshots bool, op *operations.Operation, mode customVolumeRefreshMode, grownSizes map[int64]string) error {
	diskBackend, ok := d.pool.(*backend)
	if !ok {
		// A pool that isn't a storage backend (the mock pool of tests) has nothing to check.
		if mode == customVolumeRefreshCheck {
			return nil
		}

		return d.pool.RefreshCustomVolume(d.projectName, d.srcProjectName, d.volName, "", nil, d.srcPoolName, d.srcVolName, snapshots, false, op)
	}

	return diskBackend.refreshCustomVolume(d.projectName, d.srcProjectName, d.volName, "", nil, d.srcPoolName, d.srcVolName, snapshots, false, op, mode, grownSizes)
}

// instanceRefreshDependents returns the dependent volumes that a refresh of inst from src within one root pool refreshes.
func (b *backend) instanceRefreshDependents(inst instance.Instance, src instance.Instance) ([]instanceRefreshDependent, error) {
	var dependents []instanceRefreshDependent

	newDevices := inst.ExpandedDevices()
	err := src.ForEachDependentDiskType(func(dev deviceConfig.DeviceNamed) error {
		// Load the pool for the disk.
		diskPool, err := LoadByName(b.state, newDevices[dev.Name]["pool"])
		if err != nil {
			return fmt.Errorf("Failed loading storage pool: %w", err)
		}

		storageProjectName, err := project.StorageVolumeProject(b.state.DB.Cluster, inst.Project().Name, db.StoragePoolVolumeTypeCustom)
		if err != nil {
			return err
		}

		srcStorageProjectName, err := project.StorageVolumeProject(b.state.DB.Cluster, src.Project().Name, db.StoragePoolVolumeTypeCustom)
		if err != nil {
			return err
		}

		newVolName, _ := internalInstance.SplitVolumeSource(newDevices[dev.Name]["source"])
		srcVolName, _ := internalInstance.SplitVolumeSource(dev.Config["source"])

		// Refreshing from an instance snapshot, use the matching volume snapshot.
		if src.IsSnapshot() {
			_, snapName, _ := api.GetParentAndSnapshotName(src.Name())
			srcVolName = fmt.Sprintf("%s/%s", srcVolName, snapName)
		}

		dependents = append(dependents, instanceRefreshDependent{pool: diskPool, projectName: storageProjectName, volName: newVolName, srcProjectName: srcStorageProjectName, srcPoolName: dev.Config["pool"], srcVolName: srcVolName})

		return nil
	})
	if err != nil {
		return nil, err
	}

	return dependents, nil
}

// CheckInstanceRefreshDependents refuses, before anything changes, an instance refresh whose dependent volume refreshes
// would be refused. snapshots is whether RefreshInstance gets snapshots to refresh.
func CheckInstanceRefreshDependents(s *state.State, inst instance.Instance, src instance.Instance, snapshots bool) error {
	pool, err := LoadByInstance(s, inst)
	if err != nil {
		return err
	}

	// A pool that isn't a storage backend (the mock pool of tests) keeps no volume records to check.
	b, ok := pool.(*backend)
	if !ok {
		return nil
	}

	srcPool, err := LoadByInstance(s, src)
	if err != nil {
		return err
	}

	// Within one root pool each dependent volume gets the checks of its own refresh. The root changes before them, so the
	// sizes they grow to are checked here, all together.
	if pool.Name() == srcPool.Name() {
		dependents, err := b.instanceRefreshDependents(inst, src)
		if err != nil {
			return err
		}

		grownSizes := map[int64]string{}
		for _, dependent := range dependents {
			err = dependent.refresh(snapshots, nil, customVolumeRefreshCheck, grownSizes)
			if err != nil {
				return err
			}
		}

		if len(grownSizes) == 0 {
			return nil
		}

		// The dependent volumes of an instance are all in one storage project.
		return s.DB.Cluster.Transaction(s.ShutdownCtx, func(ctx context.Context, tx *db.ClusterTx) error {
			return project.CheckLimits(tx, dependents[0].projectName, 0, grownSizes)
		})
	}

	// Between root pools the migration receives each dependent volume where the target's device puts it.
	storageProjectName, err := project.StorageVolumeProject(s.DB.Cluster, inst.Project().Name, db.StoragePoolVolumeTypeCustom)
	if err != nil {
		return err
	}

	newDevices := inst.ExpandedDevices()

	return src.ForEachDependentDiskType(func(dev deviceConfig.DeviceNamed) error {
		poolName := dev.Config["pool"]
		if newDevices[dev.Name]["pool"] != "" {
			poolName = newDevices[dev.Name]["pool"]
		}

		volName, _ := internalInstance.SplitVolumeSource(dev.Config["source"])
		if newDevices[dev.Name]["source"] != "" {
			volName, _ = internalInstance.SplitVolumeSource(newDevices[dev.Name]["source"])
		}

		diskPool, err := LoadByName(s, poolName)
		if err != nil {
			return fmt.Errorf("Failed loading storage pool: %w", err)
		}

		// The migration creates a missing volume.
		dbVol, err := VolumeDBGet(diskPool, storageProjectName, volName, drivers.VolumeTypeCustom)
		if response.IsNotFoundError(err) {
			return nil
		}

		if err != nil {
			return err
		}

		return checkDependentVolumeRefreshOwner(s, poolName, storageProjectName, &dbVol.StorageVolume, inst, true)
	})
}

// removeRefreshedSnapshots removes, data together with records, the snapshots of inst that a failed refresh added,
// last transferred first. A snapshot that can't be removed safely is left, with a warning.
func (b *backend) removeRefreshedSnapshots(inst instance.Instance, vol drivers.Volume, snapshotNames []string, op *operations.Operation) {
	if len(snapshotNames) == 0 {
		return
	}

	l := b.logger.AddContext(logger.Ctx{"project": inst.Project().Name, "instance": inst.Name()})

	snapInsts, err := inst.Snapshots()
	if err != nil {
		l.Warn("Failed loading the snapshots of a failed refresh", logger.Ctx{"err": err})
		return
	}

	snapInstsByName := make(map[string]instance.Instance, len(snapInsts))
	for _, snapInst := range snapInsts {
		_, snapName, _ := api.GetParentAndSnapshotName(snapInst.Name())
		snapInstsByName[snapName] = snapInst
	}

	// Stop qcow2 cleanup if the snapshot has a later volume record.
	qcow2 := drivers.IsQcow2Block(vol)
	var qcow2Records []string
	if qcow2 {
		dbSnaps, err := VolumeDBSnapshotsGet(b, inst.Project().Name, inst.Name(), vol.Type())
		if err != nil {
			l.Warn("Failed loading the snapshot records of a failed refresh", logger.Ctx{"err": err})
			return
		}

		for _, dbSnap := range dbSnaps {
			_, snapName, _ := api.GetParentAndSnapshotName(dbSnap.Name)
			qcow2Records = append(qcow2Records, snapName)
		}
	}

	for _, snapName := range slices.Backward(snapshotNames) {
		snapInst, ok := snapInstsByName[snapName]
		if !ok {
			continue
		}

		index := slices.Index(qcow2Records, snapName)
		if index >= 0 && index != len(qcow2Records)-1 {
			l.Warn("Keeping the snapshots of a failed refresh from a qcow2 snapshot that isn't the last one", logger.Ctx{"snapshot": snapName})
			return
		}

		err = b.DeleteInstanceSnapshot(snapInst, false, op)
		if err != nil {
			l.Warn("Failed removing a snapshot of a failed refresh", logger.Ctx{"snapshot": snapName, "err": err})
			if qcow2 {
				return
			}

			continue
		}

		if index >= 0 {
			qcow2Records = qcow2Records[:index]
		}
	}
}

// RefreshInstance synchronises one instance's volume (and optionally snapshots) over another.
// Snapshots that are not present in the source but are in the destination are removed from the
// destination if snapshots are included in the synchronisation. An empty srcSnapshots argument
// indicates a volume-only refresh. Its caller checks the dependent volumes first with
// CheckInstanceRefreshDependents. A failure before every volume was refreshed removes the snapshots
// the refresh added; a later failure keeps them and returns an InstanceRefreshIncompleteError.
func (b *backend) RefreshInstance(inst instance.Instance, src instance.Instance, srcSnapshots []instance.Instance, allowInconsistent bool, op *operations.Operation) (retErr error) {
	l := b.logger.AddContext(logger.Ctx{"project": inst.Project().Name, "instance": inst.Name(), "src": src.Name(), "srcSnapshots": len(srcSnapshots)})
	l.Debug("RefreshInstance started")
	defer l.Debug("RefreshInstance finished")

	// Once every volume is refreshed, a failure keeps them and says so.
	volumesRefreshed := false
	defer func() {
		if retErr != nil && volumesRefreshed {
			retErr = &InstanceRefreshIncompleteError{Err: fmt.Errorf("Failed completing the refresh of instance %q after refreshing its volumes: %w", inst.Name(), retErr)}
		}
	}()

	// Write any state held outside the source volume back to it.
	err := mirror.Flush(src.RunPath())
	if err != nil {
		return fmt.Errorf("Failed saving local instance state: %w", err)
	}

	// This indicates whether or not it's a volume-only refresh.
	snapshots := len(srcSnapshots) > 0

	if inst.Type() != src.Type() {
		return errors.New("Instance types must match")
	}

	volType, err := InstanceTypeToVolumeType(inst.Type())
	if err != nil {
		return err
	}

	contentType := InstanceContentType(inst)

	// Load storage volume from database.
	dbVol, err := VolumeDBGet(b, inst.Project().Name, inst.Name(), volType)
	if err != nil {
		return err
	}

	// Generate the effective root device volume for instance.
	volStorageName := project.Instance(inst.Project().Name, inst.Name())
	vol := b.GetVolume(volType, contentType, volStorageName, dbVol.Config)
	err = b.applyInstanceRootDiskOverrides(inst, &vol)
	if err != nil {
		return err
	}

	// Get the source storage pool.
	srcPool, err := LoadByInstance(b.state, src)
	if err != nil {
		return err
	}

	srcPoolBackend, ok := srcPool.(*backend)
	if !ok {
		return errors.New("Source pool is not a backend")
	}

	// Check source volume exists, and get its config.
	srcConfig, err := srcPool.GenerateInstanceBackupConfig(src, snapshots, true, op)
	if err != nil {
		return fmt.Errorf("Failed generating instance refresh config: %w", err)
	}

	// Ensure that only the requested snapshots are included in the source config.
	allSnapshots := srcConfig.VolumeSnapshots
	srcConfig.VolumeSnapshots = make([]*api.StorageVolumeSnapshot, 0, len(srcSnapshots))
	for i := range allSnapshots {
		found := false
		for _, srcSnapshot := range srcSnapshots {
			_, srcSnapshotName, _ := api.GetParentAndSnapshotName(srcSnapshot.Name())
			if srcSnapshotName == allSnapshots[i].Name {
				found = true
				break
			}
		}

		if found {
			srcConfig.VolumeSnapshots = append(srcConfig.VolumeSnapshots, allSnapshots[i])
		}
	}

	// Get source volume construct.
	srcVolStorageName := project.Instance(src.Project().Name, src.Name())
	srcVol := b.GetVolume(volType, contentType, srcVolStorageName, srcConfig.Volume.Config)

	// Apply the source instance's root disk overrides so the driver knows the effective source size.
	err = b.applyInstanceRootDiskOverrides(src, &srcVol)
	if err != nil {
		return err
	}

	// Get source snapshot volume constructs.
	srcSnapVols := make([]drivers.Volume, 0, len(srcConfig.VolumeSnapshots))
	snapshotNames := make([]string, 0, len(srcConfig.VolumeSnapshots))
	for i := range srcConfig.VolumeSnapshots {
		newSnapshotName := drivers.GetSnapshotVolumeName(src.Name(), srcConfig.VolumeSnapshots[i].Name)
		snapVolStorageName := project.Instance(src.Project().Name, newSnapshotName)
		srcSnapVol := srcPool.GetVolume(volType, contentType, snapVolStorageName, srcConfig.VolumeSnapshots[i].Config)
		srcSnapVols = append(srcSnapVols, srcSnapVol)
		snapshotNames = append(snapshotNames, srcConfig.VolumeSnapshots[i].Name)
	}

	reverter := revert.New()
	defer reverter.Fail()

	// Some driver backing stores require that running instances be frozen during copy.
	if !src.IsSnapshot() && srcPoolBackend.driver.Info().RunningCopyFreeze && src.IsRunning() && !src.IsFrozen() && !allowInconsistent {
		b.logger.Info("Freezing instance for consistent refresh")
		err = src.Freeze()
		if err != nil {
			return err
		}

		defer logger.WarnOnError(src.Unfreeze, "Failed to unfreeze instance")

		// Attempt to sync the filesystem.
		_ = linux.SyncFS(src.RootfsPath())
	}

	if b.Name() == srcPool.Name() {
		l.Debug("RefreshInstance same-pool mode detected")

		// The data is copied byte for byte, so check the formats before changing anything.
		err = drivers.CheckBlockFormatsMatch(vol, append([]drivers.Volume{srcVol}, srcSnapVols...)...)
		if err != nil {
			return err
		}

		var dependents []instanceRefreshDependent
		dependents, err = b.instanceRefreshDependents(inst, src)
		if err != nil {
			return err
		}

		// A snapshot layer of an earlier release can hold raw data, so a head refreshed from it is checked once.
		srcFormatConfig := srcConfig.Volume.Config
		if src.IsSnapshot() && drivers.IsQcow2Block(vol) {
			srcFormatConfig = util.CloneMap(srcFormatConfig)
			srcFormatConfig[drivers.BlockFormatCheckKey] = "true"
		}

		err = b.inheritBlockFormatCheck(srcFormatConfig, inst.Project().Name, inst.Name(), vol)
		if err != nil {
			return err
		}

		// Create database entries for new storage volume snapshots.
		for i := range srcConfig.VolumeSnapshots {
			newSnapshotName := drivers.GetSnapshotVolumeName(inst.Name(), srcConfig.VolumeSnapshots[i].Name)

			var volumeSnapExpiryDate time.Time
			if srcConfig.VolumeSnapshots[i].ExpiresAt != nil {
				volumeSnapExpiryDate = *srcConfig.VolumeSnapshots[i].ExpiresAt
			}

			// Delete any stale volume DB record left over from an interrupted previous refresh.
			_, err := VolumeDBGet(b, inst.Project().Name, newSnapshotName, volType)
			if err != nil && !response.IsNotFoundError(err) {
				return err
			}

			if err == nil {
				err = VolumeDBDelete(b, inst.Project().Name, newSnapshotName, volType)
				if err != nil {
					return err
				}
			}

			// Validate config and create database entry for new storage volume.
			err = VolumeDBCreate(b, inst.Project().Name, newSnapshotName, srcConfig.VolumeSnapshots[i].Description, volType, true, srcConfig.VolumeSnapshots[i].Config, srcConfig.VolumeSnapshots[i].CreatedAt, volumeSnapExpiryDate, contentType, false, true)
			if err != nil {
				return err
			}

			reverter.Add(func() { _ = VolumeDBDelete(b, inst.Project().Name, newSnapshotName, volType) })
		}

		// Re-create any volume DB record missing for an existing instance snapshot.
		// A record re-created for an existing snapshot stays, its data was there before.
		err = b.createMissingInstanceSnapshotVolumes(inst, volType, contentType, vol.Config(), "", nil)
		if err != nil {
			return err
		}

		// Until every volume is refreshed, a failure removes the snapshots this refresh adds.
		reverter.Add(func() { b.removeRefreshedSnapshots(inst, vol, snapshotNames, op) })

		// Only a refresh that brings snapshots reconciled the target's with the source's first.
		vol.SetSnapshotsReconciled(snapshots)

		// A failed refresh can't be reverted, so strip what it left behind, also once the snapshots are kept.
		defer func() {
			if retErr != nil {
				_ = b.stripInstanceMetadata(inst, op)
			}
		}()

		err = b.driver.RefreshVolume(vol, srcVol, srcSnapVols, allowInconsistent, op)
		if err != nil {
			return err
		}

		// Refresh the dependent custom volumes, whose users the caller checked before anything changed.
		refreshed := []string{}
		for _, dependent := range dependents {
			err = dependent.refresh(snapshots, op, customVolumeRefreshPrechecked, nil)
			if err != nil {
				done := "the root volume"
				if len(refreshed) > 0 {
					done = "the root volume and dependent volumes " + strings.Join(refreshed, ", ")
				}

				return fmt.Errorf("Failed refreshing dependent volume %q of instance %q after refreshing %s, that volume may be partially refreshed: %w", dependent.volName, inst.Name(), done, err)
			}

			refreshed = append(refreshed, strconv.Quote(dependent.volName))
		}

		// Sorted after the dependent volumes, so that no roll-back removes a layer that another one is now based on.
		err = b.qcow2SortLayers(vol, inst.Project().Name, op)
		if err != nil {
			l.Warn("Failed putting the qcow2 layers in the order of the snapshots", logger.Ctx{"err": err})
		}

		// Every volume is refreshed, so a later failure keeps the snapshots and their records.
		reverter.Success()
		volumesRefreshed = true
	} else {
		// We are copying volumes between storage pools so use migration system as it will
		// be able to negotiate a common transfer method between pool types.
		l.Debug("RefreshInstance cross-pool mode detected")

		// Negotiate the migration type to use.
		offeredTypes := srcPool.MigrationTypes(contentType, true, snapshots, false, true)
		offerHeader := localMigration.TypesToHeader(offeredTypes...)
		migrationTypes, err := localMigration.MatchTypes(offerHeader, FallbackMigrationType(contentType), b.MigrationTypes(contentType, true, snapshots, false, true))
		if err != nil {
			return fmt.Errorf("Failed to negotiate copy migration type: %w", err)
		}

		var srcVolumeSize int64
		// For VMs, get source volume size so that target can create the volume the same size.
		if src.Type() == instancetype.VM {
			srcVolumeSize, err = InstanceDiskBlockSize(srcPool, src, op)
			if err != nil {
				return fmt.Errorf("Failed getting source disk size: %w", err)
			}
		}

		newDevices := inst.ExpandedDevices().CloneNative()
		dependentVolumesOffer, err := GenerateDependentVolumesOffer(b.state, srcConfig, src.ExpandedDevices().CloneNative(), src.Project().Name, snapshots, newDevices, nil, false)
		if err != nil {
			err := fmt.Errorf("Failed generating instance depending volumes offer: %w", err)
			return err
		}

		volumesWithTypes, err := DependentVolumesMatchMigrationType(b.state, &migration.MigrationHeader{DependentVolumes: dependentVolumesOffer}, snapshots, newDevices, false, false)
		if err != nil {
			err := fmt.Errorf("Failed to negotiate migration types for dependent volumes: %w", err)
			return err
		}

		srcDependentVolumes := []localMigration.DependentVolumeArgs{}
		dstDependentVolumes := []localMigration.DependentVolumeArgs{}
		for _, volWithType := range volumesWithTypes {
			srcVol := localMigration.ProtobufToDependentVolume(volWithType.Volume, volWithType.VolumeTypes[0], nil)

			// Refreshing from an instance snapshot, use the matching volume snapshot.
			if src.IsSnapshot() {
				_, snapName, _ := api.GetParentAndSnapshotName(src.Name())
				srcVol.Name = fmt.Sprintf("%s/%s", srcVol.Name, snapName)
			}

			srcDependentVolumes = append(srcDependentVolumes, srcVol)

			vol := localMigration.ProtobufToDependentVolume(volWithType.Volume, volWithType.VolumeTypes[0], newDevices[volWithType.Volume.GetDeviceName()])
			dstDependentVolumes = append(dstDependentVolumes, vol)
		}

		migrationSnapshots, err := VolumeSnapshotsToMigrationSnapshots(srcConfig.VolumeSnapshots, src.Project().Name, srcPool, contentType, volType, src.Name())
		if err != nil {
			return err
		}

		// Until every volume is refreshed, a failure removes the snapshots this refresh adds.
		reverter.Add(func() { b.removeRefreshedSnapshots(inst, vol, snapshotNames, op) })

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		// Run sender and receiver in separate go routines to prevent deadlocks.
		g, ctx := errgroup.WithContext(ctx)

		// Use in-memory pipe pair to simulate a connection between the sender and receiver.
		// Use context from error group so that if either side fails the pipes are closed.
		aEnd, bEnd := memorypipe.NewPipePair(ctx)

		// Start each side of the migration concurrently and collect any errors.
		g.Go(func() error {
			return srcPool.MigrateInstance(src, aEnd, &localMigration.VolumeSourceArgs{
				IndexHeaderVersion: localMigration.IndexHeaderVersion,
				Name:               src.Name(),
				Snapshots:          snapshotNames,
				MigrationType:      migrationTypes[0],
				TrackProgress:      true, // Do use a progress tracker on sender.
				AllowInconsistent:  allowInconsistent,
				Refresh:            true, // Indicate to sender to use incremental streams.
				Info:               &localMigration.Info{Config: srcConfig},
				VolumeOnly:         !snapshots,
				StorageMove:        true,
				DependentVolumes:   srcDependentVolumes,
			}, op)
		})

		var receiveErr error
		g.Go(func() error {
			receiveErr = b.CreateInstanceFromMigration(inst, bEnd, localMigration.VolumeTargetArgs{
				IndexHeaderVersion:    localMigration.IndexHeaderVersion,
				Name:                  inst.Name(),
				Snapshots:             migrationSnapshots,
				MigrationType:         migrationTypes[0],
				Refresh:               true, // Indicate to receiver volume should exist.
				VolumeSize:            srcVolumeSize,
				TrackProgress:         false, // Do not use a progress tracker on receiver.
				VolumeOnly:            !snapshots,
				StoragePool:           srcPool.Name(),
				DependentVolumes:      dstDependentVolumes,
				AllowDependentVolumes: true, // Access was checked by the API handler.
			}, op)

			return receiveErr
		})

		err = g.Wait()
		if receiveErr == nil {
			// The receiver committed every volume, so a later failure keeps the snapshots and their records.
			reverter.Success()
			volumesRefreshed = true
		}

		if err != nil {
			if volumesRefreshed {
				return err
			}

			if len(dstDependentVolumes) > 0 {
				return fmt.Errorf("Create instance volume from copy failed, dependent volumes may already be refreshed: %w", err)
			}

			return fmt.Errorf("Create instance volume from copy failed: %w", err)
		}
	}

	err = b.ensureInstanceSymlink(inst.Type(), inst.Project().Name, inst.Name(), vol.MountPath())
	if err != nil {
		return err
	}

	err = inst.DeferTemplateApply(instance.TemplateTriggerCopy)
	if err != nil {
		return err
	}

	// Strip unsafe symlinks materialized from the refresh source.
	err = b.stripInstanceMetadata(inst, op)
	if err != nil {
		return err
	}

	reverter.Success()
	return nil
}

// imageFiller returns a function that can be used as a filler function with CreateVolume().
// The function returned will unpack the specified image archive into the specified mount path
// provided, and for VM images, a raw root block path is required to unpack the qcow2 image into.
func (b *backend) imageFiller(fingerprint string, op *operations.Operation) func(vol drivers.Volume, rootBlockPath string, allowUnsafeResize bool, targetIsZero bool, targetFormat string) (int64, error) {
	return func(vol drivers.Volume, rootBlockPath string, allowUnsafeResize bool, targetIsZero bool, targetFormat string) (int64, error) {
		var tracker *ioprogress.ProgressTracker
		if op != nil { // Not passed when being done as part of pre-migration setup.
			metadata := make(map[string]any)
			tracker = &ioprogress.ProgressTracker{
				Handler: func(percent, speed int64) {
					operations.SetProgressMetadata(metadata, "create_instance_from_image_unpack", "Unpacking image", percent, 0, speed)
					_ = op.UpdateMetadata(metadata)
				},
			}
		}

		imageFile := internalUtil.VarPath("images", fingerprint)
		return ImageUnpack(imageFile, vol, rootBlockPath, b.state.OS, allowUnsafeResize, targetIsZero, tracker, targetFormat)
	}
}

// isoFiller returns a function that can be used as a filler function with CreateVolume().
// The function returned will copy the ISO content into the specified mount path
// provided.
func (b *backend) isoFiller(data io.Reader) func(vol drivers.Volume, rootBlockPath string, allowUnsafeResize bool, targetIsZero bool, targetFormat string) (int64, error) {
	return func(vol drivers.Volume, rootBlockPath string, allowUnsafeResize bool, targetIsZero bool, targetFormat string) (int64, error) {
		f, err := os.OpenFile(rootBlockPath, os.O_CREATE|os.O_WRONLY, 0o600)
		if err != nil {
			return -1, err
		}

		defer logger.WarnOnErrorExcept(f.Close, []error{os.ErrClosed}, "Failed to close file")

		n, err := util.SafeCopy(f, data)
		if err != nil {
			return n, err
		}

		return n, drivers.SyncAndClose(f)
	}
}

// CreateInstanceFromImage creates a new volume for an instance populated with the image requested.
// On failure caller is expected to call DeleteInstance() to clean up.
func (b *backend) CreateInstanceFromImage(inst instance.Instance, fingerprint string, op *operations.Operation) error {
	l := b.logger.AddContext(logger.Ctx{"project": inst.Project().Name, "instance": inst.Name()})
	l.Debug("CreateInstanceFromImage started")
	defer l.Debug("CreateInstanceFromImage finished")

	err := b.isStatusReady()
	if err != nil {
		return err
	}

	volType, err := InstanceTypeToVolumeType(inst.Type())
	if err != nil {
		return err
	}

	contentType := InstanceContentType(inst)

	reverter := revert.New()
	defer reverter.Fail()

	volumeConfig := make(map[string]string)
	err = b.applyInstanceRootDiskInitialValues(inst, volumeConfig)
	if err != nil {
		return err
	}

	// Determine whether an optimized image should be used.
	useOptimizedImage, err := b.shouldUseOptimizedImage(fingerprint, contentType, volumeConfig, op)
	if err != nil {
		return err
	}

	// Validate config and create database entry for new storage volume.
	err = VolumeDBCreate(b, inst.Project().Name, inst.Name(), "", volType, false, volumeConfig, inst.CreationDate(), time.Time{}, contentType, true, false)
	if err != nil {
		return err
	}

	reverter.Add(func() { _ = VolumeDBDelete(b, inst.Project().Name, inst.Name(), volType) })

	// Record new volume with authorizer.
	authLocation := AuthorizationLocation(b.state, b)
	err = b.state.Authorizer.AddStoragePoolVolume(b.state.ShutdownCtx, inst.Project().Name, b.Name(), volType.Singular(), inst.Name(), authLocation)
	if err != nil {
		logger.Error("Failed to add storage volume to authorizer", logger.Ctx{"name": inst.Name(), "type": volType, "pool": b.Name(), "project": inst.Project().Name, "error": err})
	}

	reverter.Add(func() {
		_ = b.state.Authorizer.DeleteStoragePoolVolume(b.state.ShutdownCtx, inst.Project().Name, b.Name(), volType.Singular(), inst.Name(), authLocation)
	})

	// Generate the effective root device volume for instance.
	volStorageName := project.Instance(inst.Project().Name, inst.Name())
	vol := b.GetVolume(volType, contentType, volStorageName, volumeConfig)
	err = b.applyInstanceRootDiskOverrides(inst, &vol)
	if err != nil {
		return err
	}

	// If the driver doesn't support optimized image volumes or the optimized image volume should not be used,
	// create a new empty volume and populate it with the contents of the image archive.
	if !useOptimizedImage {
		volFiller := drivers.VolumeFiller{
			Fingerprint: fingerprint,
			Fill:        b.imageFiller(fingerprint, op),
		}

		err = b.driver.CreateVolume(vol, &volFiller, op)
		if err != nil {
			return err
		}
	} else {
		// If the driver supports optimized images then ensure the optimized image volume has been created
		// for the images's fingerprint and that it matches the pool's current volume settings, and if not
		// recreating using the pool's current volume settings.
		err = b.ensureImageVolume(inst.Project().Name, fingerprint, &vol, op)
		if err != nil {
			return err
		}

		// Try and load existing volume config on this storage pool so we can compare filesystems if needed.
		imgDBVol, err := VolumeDBGet(b, api.ProjectDefaultName, fingerprint, drivers.VolumeTypeImage)
		if err != nil {
			return err
		}

		imgVol := b.GetVolume(drivers.VolumeTypeImage, contentType, fingerprint, imgDBVol.Config)

		// Derive the volume size to use for a new volume when copying from a source volume.
		// Where possible (if the source volume has a volatile.rootfs.size property), it checks that the
		// source volume isn't larger than the volume's "size" and the pool's "volume.size" setting.
		l.Debug("Checking volume size")
		newVolSize, err := vol.ConfigSizeFromSource(imgVol)
		if err != nil {
			return err
		}

		// Set the derived size directly as the "size" property on the new volume so that it is applied.
		vol.SetConfigSize(newVolSize)
		l.Debug("Set new volume size", logger.Ctx{"size": newVolSize})

		// Proceed to create a new volume by copying the optimized image volume.
		err = b.driver.CreateVolumeFromCopy(vol, imgVol, false, false, op)

		// If the driver returns ErrCannotBeShrunk, this means that the cached volume that the new volume
		// is to be created from is larger than the requested new volume size, and cannot be shrunk.
		// So we unpack the image directly into a new volume rather than use the optimized snapsot.
		// This is slower but allows for individual volumes to be created from an image that are smaller
		// than the pool's volume settings.
		if errors.Is(err, drivers.ErrCannotBeShrunk) {
			l.Debug("Cached image volume is larger than new volume and cannot be shrunk, creating non-optimized volume")

			volFiller := drivers.VolumeFiller{
				Fingerprint: fingerprint,
				Fill:        b.imageFiller(fingerprint, op),
			}

			err = b.driver.CreateVolume(vol, &volFiller, op)
			if err != nil {
				return err
			}
		} else if err != nil {
			return err
		}
	}

	reverter.Add(func() { _ = b.driver.DeleteVolume(vol, op) })

	// Keep the volume mounted for the rest of the setup so remote pools only attach it once.
	_, err = b.MountInstance(inst, op)
	if err != nil {
		return err
	}

	defer func() { _ = b.UnmountInstance(inst, op) }()

	// Strip unsafe symlinks introduced by the image before the instance path exists.
	err = b.stripInstanceMetadata(inst, op)
	if err != nil {
		return err
	}

	err = b.ensureInstanceSymlink(inst.Type(), inst.Project().Name, inst.Name(), vol.MountPath())
	if err != nil {
		return err
	}

	reverter.Add(func() { _ = b.removeInstanceSymlink(inst.Type(), inst.Project().Name, inst.Name()) })

	// Images can't carry saved runtime state.
	err = os.RemoveAll(inst.StatePath())
	if err != nil {
		return err
	}

	err = inst.DeferTemplateApply(instance.TemplateTriggerCreate)
	if err != nil {
		return err
	}

	err = b.UpdateInstanceBackupFile(inst, false, op)
	if err != nil {
		return err
	}

	reverter.Success()
	return nil
}

// createMissingInstanceSnapshotVolumes creates the volume DB record for any instance snapshot that lacks one.
func (b *backend) createMissingInstanceSnapshotVolumes(inst instance.Instance, volType drivers.VolumeType, contentType drivers.ContentType, volConfig map[string]string, volDescription string, reverter *revert.Reverter) error {
	snapInsts, err := inst.Snapshots()
	if err != nil {
		return err
	}

	for _, snapInst := range snapInsts {
		_, err := VolumeDBGet(b, snapInst.Project().Name, snapInst.Name(), volType)
		if err == nil {
			continue
		}

		if !response.IsNotFoundError(err) {
			return err
		}

		snapProjectName := snapInst.Project().Name
		snapVolName := snapInst.Name()

		b.logger.Warn("Re-creating missing storage volume snapshot record", logger.Ctx{"project": snapProjectName, "volume": snapVolName})

		err = VolumeDBCreate(b, snapProjectName, snapVolName, volDescription, volType, true, volConfig, snapInst.CreationDate(), snapInst.ExpiryDate(), contentType, true, true)
		if err != nil {
			return err
		}

		// Without a reverter the record stays.
		if reverter != nil {
			reverter.Add(func() { _ = VolumeDBDelete(b, snapProjectName, snapVolName, volType) })
		}
	}

	return nil
}

// CheckInstanceRefreshReceive refuses a migration whose root volume is bigger than the instance's root disk (except a remote
// cluster move, which uses the volume in place), and dependent volumes whose offered sizes exceed, all together, the project's
// limits. A refresh runs it before it removes the target's snapshots. matches are the negotiated dependent volumes with their
// target pools, in the order of dependents.
func CheckInstanceRefreshReceive(s *state.State, inst instance.Instance, rootSize int64, isRemoteClusterMove bool, dependents []localMigration.DependentVolumeArgs, matches []DependentVolumeWithType) error {
	_, rootDiskConf, err := internalInstance.GetRootDiskDevice(inst.ExpandedDevices().CloneNative())
	if err != nil {
		return err
	}

	if rootDiskConf["size"] != "" && !isRemoteClusterMove {
		rootDiskConfBytes, err := units.ParseByteSizeString(rootDiskConf["size"])
		if err != nil {
			return err
		}

		// Add a 4MiB allowed extra to account for round to nearest extent (16k on ZFS, 4MiB on LVM).
		if rootSize > (rootDiskConfBytes + (4 * 1024 * 1024)) {
			return errors.New("The configured target instance root disk size is smaller than the migration source")
		}
	}

	if len(dependents) == 0 {
		return nil
	}

	storageProjectName, err := project.StorageVolumeProject(s.DB.Cluster, inst.Project().Name, db.StoragePoolVolumeTypeCustom)
	if err != nil {
		return err
	}

	grownSizes := map[int64]string{}
	for i, dependent := range dependents {
		// The receive's own checks come first: the project's pool restrictions and the volume's owner.
		if !project.StoragePoolAllowed(inst.Project().Config, dependent.Pool) {
			return fmt.Errorf("Storage pool %q not allowed for project %q", dependent.Pool, inst.Project().Name)
		}

		dbVol, err := VolumeDBGet(matches[i].Pool, storageProjectName, dependent.Name, drivers.VolumeTypeCustom)
		if response.IsNotFoundError(err) {
			continue
		}

		if err != nil {
			return err
		}

		err = checkDependentVolumeRefreshOwner(s, dependent.Pool, storageProjectName, &dbVol.StorageVolume, inst, !isRemoteClusterMove)
		if err != nil {
			return err
		}

		size := strconv.FormatInt(dependent.VolumeSize, 10)
		if !sizeGivesMoreRoom(size, dbVol.Config["size"]) {
			continue
		}

		grownSizes[dbVol.ID] = size
	}

	if len(grownSizes) == 0 {
		return nil
	}

	return s.DB.Cluster.Transaction(s.ShutdownCtx, func(ctx context.Context, tx *db.ClusterTx) error {
		return project.CheckLimits(tx, storageProjectName, 0, grownSizes)
	})
}

// CreateInstanceFromMigration receives an instance being migrated.
// The args.Name and args.Config fields are ignored and, instance properties are used instead.
func (b *backend) CreateInstanceFromMigration(inst instance.Instance, conn io.ReadWriteCloser, args localMigration.VolumeTargetArgs, op *operations.Operation) error {
	l := b.logger.AddContext(logger.Ctx{"project": inst.Project().Name, "instance": inst.Name(), "args": fmt.Sprintf("%+v", args)})
	l.Debug("CreateInstanceFromMigration started")
	defer l.Debug("CreateInstanceFromMigration finished")

	err := b.isStatusReady()
	if err != nil {
		return err
	}

	if args.Config != nil {
		return errors.New("Migration VolumeTargetArgs.Config cannot be set for instances")
	}

	volType, err := InstanceTypeToVolumeType(inst.Type())
	if err != nil {
		return err
	}

	contentType := InstanceContentType(inst)

	// Receive index header from source if applicable and respond confirming receipt.
	// This will also communicate the args.Refresh setting back to the source (in case it was changed by the
	// caller if the instance DB record already exists).
	srcInfo, err := b.migrationIndexHeaderReceive(l, args.IndexHeaderVersion, conn, args.Refresh)
	if err != nil {
		return err
	}

	isRemoteClusterMove := args.ClusterMoveSourceName != "" && b.driver.Info().Remote

	// Validate the instance limits before receiving any dependent volumes.
	err = CheckInstanceRefreshReceive(b.state, inst, args.VolumeSize, isRemoteClusterMove, nil, nil)
	if err != nil {
		return err
	}

	reverter := revert.New()
	defer reverter.Fail()

	// Create dependent volumes if any were negotiated (the source may be a snapshot).
	if !inst.IsSnapshot() && len(args.DependentVolumes) > 0 {
		cleanupDependentVols, err := b.createDependentVolumesFromMigration(inst, conn, args, srcInfo, op)
		if err != nil {
			return err
		}

		reverter.Add(func() { cleanupDependentVols() })
	}

	var volumeDescription string
	var volumeConfig map[string]string

	// Check if the volume exists in database
	dbVol, err := VolumeDBGet(b, inst.Project().Name, inst.Name(), volType)
	if err != nil && !response.IsNotFoundError(err) {
		return err
	}

	// Prefer using existing volume config (to allow mounting existing volume correctly).
	if dbVol != nil {
		volumeConfig = dbVol.Config
		volumeDescription = dbVol.Description
	} else if srcInfo != nil && srcInfo.Config != nil && srcInfo.Config.Volume != nil {
		volumeConfig = srcInfo.Config.Volume.Config
		volumeDescription = srcInfo.Config.Volume.Description

		// Check project restrictions against the volume config from the source.
		err = b.state.DB.Cluster.Transaction(b.state.ShutdownCtx, func(ctx context.Context, tx *db.ClusterTx) error {
			return project.AllowVolumeConfig(tx, inst.Project().Name, b.name, volumeConfig, nil)
		})
		if err != nil {
			return err
		}
	} else {
		volumeConfig = make(map[string]string)
		volumeDescription = args.Description
	}

	volStorageName := project.Instance(inst.Project().Name, inst.Name())
	vol := b.GetVolume(volType, contentType, volStorageName, volumeConfig)

	// An existing volume without block.type holds raw data.
	if dbVol != nil {
		b.pinKeylessBlockFormat(dbVol.Config, vol)
	}

	// Ensure storage volume settings are honored when doing migration.
	// This is only done for non-optimized migration because some storage volume settings,
	// in particular block mode, cannot be honored when doing optimized migration.
	if args.MigrationType.FSType == migration.MigrationFSType_RSYNC || args.MigrationType.FSType == migration.MigrationFSType_BLOCK_AND_RSYNC {
		vol.SetHasSource(false)

		err = b.driver.FillVolumeConfig(vol)
		if err != nil {
			return fmt.Errorf("Failed filling volume config: %w", err)
		}
	}

	// Check if the volume exists on storage.
	volExists, err := b.driver.HasVolume(vol)
	if err != nil {
		return err
	}

	// Check for inconsistencies between database and storage before continuing.
	if dbVol == nil && volExists {
		return errors.New("Volume already exists on storage but not in database")
	}

	if dbVol != nil && !volExists {
		return errors.New("Volume exists in database but not on storage")
	}

	// Consistency check for refresh mode.
	// We expect that the args.Refresh setting will have already been set to false by the caller as part of
	// detecting if the instance DB record exists or not. If we get here then something has gone wrong.
	if args.Refresh && !volExists {
		return errors.New("Cannot refresh volume, doesn't exist on migration target storage")
	}

	if args.Refresh && dbVol != nil && srcInfo != nil && srcInfo.Config != nil && srcInfo.Config.Volume != nil {
		err = b.inheritBlockFormatCheck(srcInfo.Config.Volume.Config, inst.Project().Name, inst.Name(), vol)
		if err != nil {
			return err
		}
	}

	if !args.Refresh {
		if volExists {
			if !isRemoteClusterMove {
				return errors.New("Cannot create volume, already exists on migration target storage")
			}
		} else {
			// Validate config and create database entry for new storage volume if not refreshing.
			// Strip unsupported config keys (in case the export was made from a different type of storage pool).
			err = VolumeDBCreate(b, inst.Project().Name, inst.Name(), volumeDescription, volType, false, vol.Config(), inst.CreationDate(), time.Time{}, contentType, true, true)
			if err != nil {
				return err
			}

			reverter.Add(func() { _ = VolumeDBDelete(b, inst.Project().Name, inst.Name(), volType) })

			// Record new volume with authorizer.
			authLocation := AuthorizationLocation(b.state, b)
			err = b.state.Authorizer.AddStoragePoolVolume(b.state.ShutdownCtx, inst.Project().Name, b.Name(), volType.Singular(), inst.Name(), authLocation)
			if err != nil {
				logger.Error("Failed to add storage volume to authorizer", logger.Ctx{"name": inst.Name(), "type": volType, "pool": b.Name(), "project": inst.Project().Name, "error": err})
			}

			reverter.Add(func() {
				_ = b.state.Authorizer.DeleteStoragePoolVolume(b.state.ShutdownCtx, inst.Project().Name, b.Name(), volType.Singular(), inst.Name(), authLocation)
			})
		}
	}

	// Create new volume database records when the storage pool is changed or
	// when it is not a remote cluster move.
	if !isRemoteClusterMove || args.StoragePool != "" {
		// Keys the driver fills in for a volume of this type.
		driverKeys := b.GetVolume(volType, contentType, volStorageName, map[string]string{})
		err = b.driver.FillVolumeConfig(driverKeys)
		if err != nil {
			return fmt.Errorf("Failed filling volume config: %w", err)
		}

		for i, snapshot := range args.Snapshots {
			snapName := snapshot.GetName()
			newSnapshotName := drivers.GetSnapshotVolumeName(inst.Name(), snapName)
			snapConfig := vol.Config()           // Use parent volume config by default.
			snapDescription := volumeDescription // Use parent volume description by default.
			snapExpiryDate := time.Time{}
			snapCreationDate := time.Time{}

			// If the source snapshot config is available, use that.
			if srcInfo != nil && srcInfo.Config != nil {
				if len(srcInfo.Config.Snapshots) > i && srcInfo.Config.Snapshots[i] != nil && srcInfo.Config.Snapshots[i].Name == snapName {
					// Use instance snapshot's creation date if snap info available.
					snapCreationDate = srcInfo.Config.Snapshots[i].CreatedAt
				}

				if len(srcInfo.Config.VolumeSnapshots) > i && srcInfo.Config.VolumeSnapshots[i] != nil && srcInfo.Config.VolumeSnapshots[i].Name == snapName {
					// Check if snapshot volume config is available then use it.
					snapDescription = srcInfo.Config.VolumeSnapshots[i].Description
					snapConfig = maps.Clone(srcInfo.Config.VolumeSnapshots[i].Config)

					// Snapshots from another kind of pool lack the keys this pool fills in for the parent.
					if args.MigrationType.FSType == migration.MigrationFSType_RSYNC || args.MigrationType.FSType == migration.MigrationFSType_BLOCK_AND_RSYNC {
						if snapConfig == nil {
							snapConfig = map[string]string{}
						}

						for k := range driverKeys.Config() {
							_, ok := snapConfig[k]
							if ok || k == "size" {
								continue
							}

							v, ok := vol.Config()[k]
							if ok {
								snapConfig[k] = v
							}
						}
					}

					if srcInfo.Config.VolumeSnapshots[i].ExpiresAt != nil {
						snapExpiryDate = *srcInfo.Config.VolumeSnapshots[i].ExpiresAt
					}

					// Use volume's creation date if available.
					if !srcInfo.Config.VolumeSnapshots[i].CreatedAt.IsZero() {
						snapCreationDate = srcInfo.Config.VolumeSnapshots[i].CreatedAt
					}
				}
			}

			// Delete any stale volume DB record left over from an interrupted previous refresh.
			if args.Refresh {
				_, err := VolumeDBGet(b, inst.Project().Name, newSnapshotName, volType)
				if err != nil && !response.IsNotFoundError(err) {
					return err
				}

				if err == nil {
					err = VolumeDBDelete(b, inst.Project().Name, newSnapshotName, volType)
					if err != nil {
						return err
					}
				}
			}

			// Validate config and create database entry for new storage volume.
			// Strip unsupported config keys (in case the export was made from a different type of storage pool).
			err = VolumeDBCreate(b, inst.Project().Name, newSnapshotName, snapDescription, volType, true, snapConfig, snapCreationDate, snapExpiryDate, contentType, true, true)
			if err != nil {
				return err
			}

			reverter.Add(func() { _ = VolumeDBDelete(b, inst.Project().Name, newSnapshotName, volType) })
		}
	}

	// On refresh, re-create any volume DB record missing for an existing instance snapshot.
	if args.Refresh {
		err = b.createMissingInstanceSnapshotVolumes(inst, volType, contentType, vol.Config(), volumeDescription, reverter)
		if err != nil {
			return err
		}
	}

	// Generate the effective root device volume for instance.
	err = b.applyInstanceRootDiskOverrides(inst, &vol)
	if err != nil {
		return err
	}

	// Override args.Name and args.Config to ensure volume is created based on instance.
	args.Config = vol.Config()
	args.Name = inst.Name()

	projectName := inst.Project().Name

	// If migration header supplies a volume size, then use that as block volume size instead of pool default.
	// This way if the volume being received is larger than the pool default size, the block volume created
	// will still be able to accommodate it.
	if args.VolumeSize > 0 && contentType == drivers.ContentTypeBlock {
		b.logger.Debug("Setting volume size from offer header", logger.Ctx{"size": args.VolumeSize})
		args.Config["size"] = fmt.Sprintf("%d", args.VolumeSize)
	} else if args.Config["size"] != "" {
		b.logger.Debug("Using volume size from root disk config", logger.Ctx{"size": args.Config["size"]})
	}

	var preFiller drivers.VolumeFiller

	if !args.Refresh && !isRemoteClusterMove {
		// If the negotiated migration method is rsync and the instance's base image is
		// already on the host then setup a pre-filler that will unpack the local image
		// to try and speed up the rsync of the incoming volume by avoiding the need to
		// transfer the base image files too.
		if args.AllowBaseImage && args.MigrationType.FSType == migration.MigrationFSType_RSYNC {
			fingerprint := inst.ExpandedConfig()["volatile.base_image"]
			imageExists := false

			if fingerprint != "" {
				err = b.state.DB.Cluster.Transaction(context.TODO(), func(ctx context.Context, tx *db.ClusterTx) error {
					// Confirm that the image is present in the project.
					_, _, err = tx.GetImage(ctx, fingerprint, cluster.ImageFilter{Project: &projectName})

					return err
				})
				if err != nil && !response.IsNotFoundError(err) {
					return err
				}

				// Make sure that the image is available locally too (not guaranteed in clusters).
				imageExists = err == nil && util.PathExists(internalUtil.VarPath("images", fingerprint))
			}

			if imageExists {
				l.Debug("Using optimised migration from existing image", logger.Ctx{"fingerprint": fingerprint})

				// Populate the volume filler with the fingerprint and image filler
				// function that can be used by the driver to pre-populate the
				// volume with the contents of the image.
				preFiller = drivers.VolumeFiller{
					Fingerprint: fingerprint,
					Fill:        b.imageFiller(fingerprint, op),
				}

				// Ensure if the image doesn't yet exist on a driver which supports
				// optimized storage, then it gets created first.
				err = b.ensureImageVolume(projectName, preFiller.Fingerprint, &vol, op)
				if err != nil {
					return err
				}
			}
		}
	}

	// A failed refresh can't be reverted, so strip what it left behind.
	if args.Refresh && !isRemoteClusterMove {
		reverter.Add(func() { _ = b.stripInstanceMetadata(inst, op) })
	}

	qcow2Received := drivers.IsQcow2Block(vol) && inst.Type() == instancetype.VM && (!b.driver.Info().Remote || args.ClusterMoveSourceName == "" || args.StoragePool != "")
	if qcow2Received {
		err = b.qcow2CreateVolumeFromMigration(vol, inst.Project().Name, conn, args, &preFiller, op)
		if err != nil {
			return err
		}
	} else {
		err = b.driver.CreateVolumeFromMigration(vol, conn, args, &preFiller, op)
		if err != nil {
			return err
		}
	}

	// Only clean up the root volume when this migration created it.
	if !args.Refresh && !isRemoteClusterMove {
		reverter.Add(func() { _ = b.DeleteInstance(inst, op) })
	}

	// Strip unsafe symlinks from migrated data, skipping intra-cluster moves (no new data, may not be locally mountable).
	if !isRemoteClusterMove {
		err = b.stripInstanceMetadata(inst, op)
		if err != nil {
			return err
		}
	}

	err = b.ensureInstanceSymlink(inst.Type(), inst.Project().Name, inst.Name(), vol.MountPath())
	if err != nil {
		return err
	}

	if len(args.Snapshots) > 0 {
		err = b.ensureInstanceSnapshotSymlink(inst.Type(), inst.Project().Name, inst.Name())
		if err != nil {
			return err
		}
	}

	// The source's backup file isn't transferred, write our own.
	if !isRemoteClusterMove {
		err = b.UpdateInstanceBackupFile(inst, true, op)
		if err != nil {
			return err
		}
	}

	// A refresh puts the snapshots it brings back on top of the chain, sorted once nothing can remove their records any more.
	if qcow2Received && args.Refresh {
		err = b.qcow2SortLayers(vol, inst.Project().Name, op)
		if err != nil {
			l.Warn("Failed putting the qcow2 layers in the order of the snapshots", logger.Ctx{"err": err})
		}
	}

	reverter.Success()
	return nil
}

// RenameInstance renames the instance's root volume and any snapshot volumes.
func (b *backend) RenameInstance(inst instance.Instance, newName string, op *operations.Operation) error {
	l := b.logger.AddContext(logger.Ctx{"project": inst.Project().Name, "instance": inst.Name(), "newName": newName})
	l.Debug("RenameInstance started")
	defer l.Debug("RenameInstance finished")

	if inst.IsSnapshot() {
		return errors.New("Instance cannot be a snapshot")
	}

	if internalInstance.IsSnapshot(newName) {
		return errors.New("New name cannot be a snapshot")
	}

	// Check we can convert the instance to the volume types needed.
	volType, err := InstanceTypeToVolumeType(inst.Type())
	if err != nil {
		return err
	}

	volDBType, err := VolumeTypeToDBType(volType)
	if err != nil {
		return err
	}

	volStorageName := project.Instance(inst.Project().Name, inst.Name())
	newVolStorageName := project.Instance(inst.Project().Name, newName)

	// Wait for creations and deletions of the volume's snapshots before reading its state.
	unlock, err := b.lockVolumeSnapshots(volType, volStorageName)
	if err != nil {
		return err
	}

	defer unlock()

	reverter := revert.New()
	defer reverter.Fail()

	volume, err := VolumeDBGet(b, inst.Project().Name, inst.Name(), volType)
	if err != nil && !response.IsNotFoundError(err) {
		return err
	}

	// List the snapshots by the volume record, which this renames even when the instance record's rename failed.
	snapshots, err := VolumeDBSnapshotsGet(b, inst.Project().Name, inst.Name(), volType)
	if err != nil {
		return err
	}

	if len(snapshots) > 0 {
		reverter.Add(func() {
			_ = b.removeInstanceSnapshotSymlinkIfUnused(inst.Type(), inst.Project().Name, newName)
			_ = b.ensureInstanceSnapshotSymlink(inst.Type(), inst.Project().Name, inst.Name())
		})
	}

	contentType := InstanceContentType(inst)

	vol := b.GetVolume(volType, contentType, volStorageName, volume.Config)

	// Perform qcow2 renaming before renaming database volumes.
	cleanup, err := b.qcow2Rename(vol, snapshots, newName, inst.Project().Name, op)
	if err != nil {
		return err
	}

	reverter.Add(cleanup)

	// Rename each snapshot DB record to have the new parent volume prefix.
	for _, snapshot := range snapshots {
		srcSnapshot := snapshot.Name
		_, snapName, _ := api.GetParentAndSnapshotName(srcSnapshot)
		newSnapVolName := drivers.GetSnapshotVolumeName(newName, snapName)

		err = b.state.DB.Cluster.Transaction(context.TODO(), func(ctx context.Context, tx *db.ClusterTx) error {
			return tx.RenameStoragePoolVolume(ctx, inst.Project().Name, srcSnapshot, newSnapVolName, volDBType, b.ID())
		})
		if err != nil {
			return err
		}

		reverter.Add(func() {
			_ = b.state.DB.Cluster.Transaction(context.TODO(), func(ctx context.Context, tx *db.ClusterTx) error {
				return tx.RenameStoragePoolVolume(ctx, inst.Project().Name, newSnapVolName, srcSnapshot, volDBType, b.ID())
			})
		})
	}

	err = b.state.DB.Cluster.Transaction(context.TODO(), func(ctx context.Context, tx *db.ClusterTx) error {
		// Rename the parent volume DB record.
		return tx.RenameStoragePoolVolume(ctx, inst.Project().Name, inst.Name(), newName, volDBType, b.ID())
	})
	if err != nil {
		return err
	}

	reverter.Add(func() {
		_ = b.state.DB.Cluster.Transaction(context.TODO(), func(ctx context.Context, tx *db.ClusterTx) error {
			return tx.RenameStoragePoolVolume(ctx, inst.Project().Name, newName, inst.Name(), volDBType, b.ID())
		})
	})

	// Rename the volume and its snapshots on the storage device.

	err = b.driver.RenameVolume(vol, newVolStorageName, op)
	if err != nil {
		return err
	}

	reverter.Add(func() {
		// There's no need to pass config as it's not needed when renaming a volume.
		newVol := b.GetVolume(volType, contentType, newVolStorageName, nil)
		_ = b.driver.RenameVolume(newVol, volStorageName, op)
	})

	// Remove old instance symlink and create new one.
	err = b.removeInstanceSymlink(inst.Type(), inst.Project().Name, inst.Name())
	if err != nil {
		return err
	}

	reverter.Add(func() {
		_ = b.ensureInstanceSymlink(inst.Type(), inst.Project().Name, inst.Name(), drivers.GetVolumeMountPath(b.name, volType, volStorageName))
	})

	err = b.ensureInstanceSymlink(inst.Type(), inst.Project().Name, newName, drivers.GetVolumeMountPath(b.name, volType, newVolStorageName))
	if err != nil {
		return err
	}

	reverter.Add(func() {
		_ = b.removeInstanceSymlink(inst.Type(), inst.Project().Name, newName)
	})

	// Remove old instance snapshot symlink and create a new one if needed.
	err = b.removeInstanceSnapshotSymlinkIfUnused(inst.Type(), inst.Project().Name, inst.Name())
	if err != nil {
		return err
	}

	if len(snapshots) > 0 {
		err = b.ensureInstanceSnapshotSymlink(inst.Type(), inst.Project().Name, newName)
		if err != nil {
			return err
		}
	}

	// Record volume rename with authorizer.
	err = b.state.Authorizer.RenameStoragePoolVolume(b.state.ShutdownCtx, inst.Project().Name, b.Name(), vol.Type().Singular(), inst.Name(), newName, AuthorizationLocation(b.state, b))
	if err != nil {
		logger.Error("Failed to rename storage volume in authorizer", logger.Ctx{"name": inst.Name(), "newName": newName, "type": vol.Type(), "pool": b.Name(), "project": inst.Project().Name, "error": err})
	}

	reverter.Success()
	return nil
}

// DeleteInstance removes the instance's root volume (all snapshots need to be removed first).
func (b *backend) DeleteInstance(inst instance.Instance, op *operations.Operation) error {
	l := b.logger.AddContext(logger.Ctx{"project": inst.Project().Name, "instance": inst.Name()})
	l.Debug("DeleteInstance started")
	defer l.Debug("DeleteInstance finished")

	if inst.IsSnapshot() {
		return errors.New("Instance must not be a snapshot")
	}

	// Check we can convert the instance to the volume types needed.
	volType, err := InstanceTypeToVolumeType(inst.Type())
	if err != nil {
		return err
	}

	// Get any snapshot volume DB records that the instance has.
	dbVolSnaps, err := VolumeDBSnapshotsGet(b, inst.Project().Name, inst.Name(), volType)
	if err != nil {
		return err
	}

	contentType := InstanceContentType(inst)

	if len(dbVolSnaps) > 0 {
		// Check all snapshots are already removed.
		snapshots, err := inst.Snapshots()
		if err != nil {
			return err
		}

		if len(snapshots) > 0 {
			return errors.New("Cannot remove an instance volume that has snapshots")
		}

		// Snapshots that lost their instance record can't be deleted on their own, so they go with the instance.
		for _, dbVolSnap := range slices.Backward(dbVolSnaps) {
			l.Warn("Deleting leftover volume snapshot", logger.Ctx{"snapshot": dbVolSnap.Name})

			snapVol := b.GetVolume(volType, contentType, project.Instance(inst.Project().Name, dbVolSnap.Name), dbVolSnap.Config)
			snapExists, err := b.driver.HasVolume(snapVol)
			if err != nil {
				return fmt.Errorf("Failed checking leftover volume snapshot %q: %w", dbVolSnap.Name, err)
			}

			// A qcow2 layer that is already merged can still have its mount path.
			if snapExists || drivers.IsQcow2Block(snapVol) {
				err = b.driver.DeleteVolumeSnapshot(snapVol, op)
				if err != nil {
					return fmt.Errorf("Failed deleting leftover volume snapshot %q: %w", dbVolSnap.Name, err)
				}
			}

			err = VolumeDBDelete(b, inst.Project().Name, dbVolSnap.Name, volType)
			if err != nil {
				return fmt.Errorf("Failed deleting leftover volume snapshot record %q: %w", dbVolSnap.Name, err)
			}
		}
	}

	// Get the volume name on storage.
	volStorageName := project.Instance(inst.Project().Name, inst.Name())

	// There's no need to pass config as it's not needed when deleting a volume.
	vol := b.GetVolume(volType, contentType, volStorageName, nil)

	// Delete the volume from the storage device. Must come after snapshots are removed.
	// Must come before DB VolumeDBDelete so that the volume ID is still available.
	l.Debug("Deleting instance volume", logger.Ctx{"volName": volStorageName})

	volExists, err := b.driver.HasVolume(vol)
	if err != nil {
		return err
	}

	if volExists {
		err = b.driver.DeleteVolume(vol, op)
		if err != nil {
			return fmt.Errorf("Error deleting storage volume: %w", err)
		}
	}

	// Remove symlinks.
	err = b.removeInstanceSymlink(inst.Type(), inst.Project().Name, inst.Name())
	if err != nil {
		return err
	}

	err = b.removeInstanceSnapshotSymlinkIfUnused(inst.Type(), inst.Project().Name, inst.Name())
	if err != nil {
		return err
	}

	// Remove the volume record from the database.
	err = VolumeDBDelete(b, inst.Project().Name, inst.Name(), vol.Type())
	if err != nil {
		return err
	}

	// Record volume deletion with authorizer.
	err = b.state.Authorizer.DeleteStoragePoolVolume(b.state.ShutdownCtx, inst.Project().Name, b.Name(), vol.Type().Singular(), inst.Name(), AuthorizationLocation(b.state, b))
	if err != nil {
		logger.Error("Failed to remove storage volume from authorizer", logger.Ctx{"name": inst.Name(), "type": vol.Type(), "pool": b.Name(), "project": inst.Project().Name, "error": err})
	}

	return nil
}

// UpdateInstance updates an instance volume's config.
func (b *backend) UpdateInstance(inst instance.Instance, newDesc string, newConfig map[string]string, op *operations.Operation) error {
	l := b.logger.AddContext(logger.Ctx{"project": inst.Project().Name, "instance": inst.Name(), "newDesc": newDesc, "newConfig": newConfig})
	l.Debug("UpdateInstance started")
	defer l.Debug("UpdateInstance finished")

	if inst.IsSnapshot() {
		return errors.New("Instance cannot be a snapshot")
	}

	// Check we can convert the instance to the volume types needed.
	volType, err := InstanceTypeToVolumeType(inst.Type())
	if err != nil {
		return err
	}

	volDBType, err := VolumeTypeToDBType(volType)
	if err != nil {
		return err
	}

	volStorageName := project.Instance(inst.Project().Name, inst.Name())
	contentType := InstanceContentType(inst)

	// Validate config.
	newVol := b.GetVolume(volType, contentType, volStorageName, newConfig)
	err = b.driver.ValidateVolume(newVol, false)
	if err != nil {
		return err
	}

	// Get current config to compare what has changed.
	curVol, err := VolumeDBGet(b, inst.Project().Name, inst.Name(), volType)
	if err != nil {
		return err
	}

	// Apply config changes if there are any.
	changedConfig, userOnly := b.detectChangedConfig(curVol.Config, newConfig)
	if len(changedConfig) != 0 {
		// Check that the volume's size property isn't being changed.
		if changedConfig["size"] != "" {
			return errors.New(`Instance volume "size" property cannot be changed`)
		}

		// Check that the volume's size.state property isn't being changed.
		if changedConfig["size.state"] != "" {
			return errors.New(`Instance volume "size.state" property cannot be changed`)
		}

		// Check that the volume's block.filesystem property isn't being changed.
		if changedConfig["block.filesystem"] != "" {
			return errors.New(`Instance volume "block.filesystem" property cannot be changed`)
		}

		// Load storage volume from database.
		dbVol, err := VolumeDBGet(b, inst.Project().Name, inst.Name(), volType)
		if err != nil {
			return err
		}

		// Generate the effective root device volume for instance.
		volStorageName := project.Instance(inst.Project().Name, inst.Name())
		curVol := b.GetVolume(volType, contentType, volStorageName, dbVol.Config)
		err = b.applyInstanceRootDiskOverrides(inst, &curVol)
		if err != nil {
			return err
		}

		if !userOnly {
			err = b.driver.UpdateVolume(curVol, changedConfig)
			if err != nil {
				return err
			}
		}
	}

	// Update the database if something changed.
	if len(changedConfig) != 0 || newDesc != curVol.Description {
		err = b.state.DB.Cluster.Transaction(context.TODO(), func(ctx context.Context, tx *db.ClusterTx) error {
			return tx.UpdateStoragePoolVolume(ctx, inst.Project().Name, inst.Name(), volDBType, b.ID(), newDesc, newConfig)
		})
		if err != nil {
			return err
		}
	}

	b.state.Events.SendLifecycle(inst.Project().Name, lifecycle.StorageVolumeUpdated.Event(newVol, string(newVol.Type()), inst.Project().Name, op, nil))

	return nil
}

// UpdateInstanceSnapshot updates an instance snapshot volume's description.
// Volume config is not allowed to be updated and will return an error.
func (b *backend) UpdateInstanceSnapshot(inst instance.Instance, newDesc string, newConfig map[string]string, op *operations.Operation) error {
	l := b.logger.AddContext(logger.Ctx{"project": inst.Project().Name, "instance": inst.Name(), "newDesc": newDesc, "newConfig": newConfig})
	l.Debug("UpdateInstanceSnapshot started")
	defer l.Debug("UpdateInstanceSnapshot finished")

	if !inst.IsSnapshot() {
		return errors.New("Instance must be a snapshot")
	}

	// Check we can convert the instance to the volume types needed.
	volType, err := InstanceTypeToVolumeType(inst.Type())
	if err != nil {
		return err
	}

	return b.updateVolumeDescriptionOnly(inst.Project().Name, inst.Name(), volType, newDesc, newConfig, op)
}

// MigrateInstance sends an instance volume for migration.
// The args.Name field is ignored and the name of the instance is used instead.
func (b *backend) MigrateInstance(inst instance.Instance, conn io.ReadWriteCloser, args *localMigration.VolumeSourceArgs, op *operations.Operation) error {
	l := b.logger.AddContext(logger.Ctx{"project": inst.Project().Name, "instance": inst.Name(), "args": fmt.Sprintf("%+v", args)})
	l.Debug("MigrateInstance started")
	defer l.Debug("MigrateInstance finished")

	volType, err := InstanceTypeToVolumeType(inst.Type())
	if err != nil {
		return err
	}

	contentType := InstanceContentType(inst)

	if len(args.Snapshots) > 0 && args.FinalSync {
		return errors.New("Snapshots should not be transferred during final sync")
	}

	if args.Info == nil {
		return errors.New("Migration info required")
	}

	if args.Info.Config == nil || args.Info.Config.Volume == nil || args.Info.Config.Volume.Config == nil {
		return errors.New("Volume config is required")
	}

	if len(args.Snapshots) != len(args.Info.Config.VolumeSnapshots) {
		return fmt.Errorf("Requested snapshots count (%d) doesn't match volume snapshot config count (%d)", len(args.Snapshots), len(args.Info.Config.VolumeSnapshots))
	}

	// Load storage volume from database.
	dbVol, err := VolumeDBGet(b, inst.Project().Name, inst.Name(), volType)
	if err != nil {
		return err
	}

	// A snapshot without block.type inherits its parent's format.
	if contentType == drivers.ContentTypeBlock {
		dbVol.Config, err = snapshotBlockFormatConfig(b, inst.Project().Name, inst.Name(), volType, dbVol.Config)
		if err != nil {
			return err
		}
	}

	// Generate the effective root device volume for instance.
	volStorageName := project.Instance(inst.Project().Name, inst.Name())
	vol := b.GetVolume(volType, contentType, volStorageName, dbVol.Config)
	err = b.applyInstanceRootDiskOverrides(inst, &vol)
	if err != nil {
		return err
	}

	// The data leaves the pool unless a cluster member move uses the volume in place.
	dataSent := !b.driver.Info().Remote || !args.ClusterMove || args.StorageMove

	// A pending block format check runs before the volume's data leaves the pool.
	if dataSent {
		err = b.checkBlockFormatBeforeUse(inst.Project().Name, inst.Name(), vol, inst, op)
		if err != nil {
			return err
		}
	}

	qcow2Transfer := dbVol.Config["block.type"] == drivers.BlockVolumeTypeQcow2 && dataSent

	// QEMU selects the block devices of a running instance by position, so check the chain before the target starts receiving.
	if qcow2Transfer {
		parentName, _, _ := api.GetParentAndSnapshotName(inst.Name())
		parent := inst
		if inst.IsSnapshot() {
			parent, err = instance.LoadByProjectAndName(b.state, inst.Project().Name, parentName)
			if err != nil {
				return err
			}
		}

		err = b.qcow2CheckRunningChain(parent, vol, inst.Project().Name, parentName, "")
		if err != nil {
			return err
		}
	}

	args.Name = inst.Name() // Override args.Name to ensure instance volume is sent.

	// Send migration index header frame with volume info and wait for receipt if not doing final sync.
	if !args.FinalSync {
		resp, err := b.migrationIndexHeaderSend(l, args.IndexHeaderVersion, conn, args.Info)
		if err != nil {
			return err
		}

		if resp.Refresh != nil {
			args.Refresh = *resp.Refresh
		}
	}

	// Migrate dependent volumes if any were negotiated (the source may be a snapshot).
	if len(args.DependentVolumes) > 0 {
		err = b.migrateDependentVolumes(inst, conn, args, op)
		if err != nil {
			return err
		}
	}

	// Leave the pool config out of the backup file during the transfer, the peer may not be allowed to see it.
	if !args.ClusterMove && !args.FinalSync {
		err = b.writeInstanceBackupFile(inst, true, true, op)
		if err != nil {
			return err
		}

		defer func() {
			_ = b.UpdateInstanceBackupFile(inst, true, nil)
		}()
	}

	// Detect if source pool driver doesn't support cheap temporary snapshots that allow consistent copy when
	// running, or if the negotiated protocol is VM non-optimized, meaning a complete raw copy of the active
	// volume is being sent.
	// TODO this can be relaxed in the future if the storage drivers that have RunningCopyFreeze=false make
	// temporary snapshots for block volumes too. But for now this is not the case and we must detect when a
	// generic migration transfer protocol has been negotiated between source and target pools.
	runningCopyFreeze := b.driver.Info().RunningCopyFreeze || args.MigrationType.FSType == migration.MigrationFSType_BLOCK_AND_RSYNC

	// Freeze the instance if not already frozen/stopped, allowInconsistent is not enabled and when its not
	// possible to make a consistent copy with the instance running.
	if !inst.IsSnapshot() && runningCopyFreeze && inst.IsRunning() && !inst.IsFrozen() && !args.AllowInconsistent {
		b.logger.Info("Freezing instance for consistent migration transfer")
		err = inst.Freeze()
		if err != nil {
			return err
		}

		defer logger.WarnOnError(inst.Unfreeze, "Failed to unfreeze instance")

		// Attempt to sync the filesystem.
		_ = linux.SyncFS(inst.RootfsPath())
	}

	if qcow2Transfer {
		err = b.qcow2MigrateVolume(b.state, vol, inst.Project().Name, conn, args, op)
		if err != nil {
			return err
		}
	} else {
		err = b.driver.MigrateVolume(vol, conn, args, op)
		if err != nil {
			return err
		}
	}

	return nil
}

// CleanupInstancePaths removes any remaining mount paths and symlinks for the instance and its snapshots.
func (b *backend) CleanupInstancePaths(inst instance.Instance, op *operations.Operation) error {
	l := b.logger.AddContext(logger.Ctx{"project": inst.Project().Name, "instance": inst.Name()})
	l.Debug("CleanupInstancePaths started")
	defer l.Debug("CleanupInstancePaths finished")

	if inst.IsSnapshot() {
		return errors.New("Instance must not be a snapshot")
	}

	// Check we can convert the instance to the volume types needed.
	volType, err := InstanceTypeToVolumeType(inst.Type())
	if err != nil {
		return err
	}

	// Get the volume name on storage.
	volStorageName := project.Instance(inst.Project().Name, inst.Name())
	contentType := InstanceContentType(inst)

	// There's no need to pass config as it's not needed when deleting a volume.
	vol := b.GetVolume(volType, contentType, volStorageName, nil)

	// Remove empty snapshot mount paths.
	snapshotDir := drivers.GetVolumeSnapshotDir(b.Name(), vol.Type(), vol.Name())

	ents, err := os.ReadDir(snapshotDir)
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("Failed listing instance snapshots directory %q: %w", snapshotDir, err)
	}

	for _, ent := range ents {
		filePath := filepath.Join(snapshotDir, ent.Name())
		fileInfo, err := os.Stat(filePath)
		if err != nil {
			return err
		}

		if !fileInfo.IsDir() {
			continue
		}

		// Remove empty snapshot mount path.
		err = os.Remove(filePath)
		if err != nil {
			return fmt.Errorf("Failed removing instance snapshot mount path %q: %w", filePath, err)
		}
	}

	err = os.Remove(snapshotDir)
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("Failed removing instance snapshots directory %q: %w", snapshotDir, err)
	}

	// Unmount the volume if still mounted, draining any leaked mount reference counts.
	if linux.IsMountPoint(vol.MountPath()) {
		l.Warn("Instance mount path still mounted during cleanup, unmounting", logger.Ctx{"path": vol.MountPath()})

		for range 20 {
			_, err := b.driver.UnmountVolume(vol, false, op)
			if err != nil && !errors.Is(err, drivers.ErrInUse) {
				return fmt.Errorf("Failed unmounting instance volume %q: %w", vol.MountPath(), err)
			}

			if !linux.IsMountPoint(vol.MountPath()) {
				break
			}
		}
	}

	// Remove empty mount path.
	err = os.Remove(vol.MountPath())
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("Failed removing instance mount path %q: %w", vol.MountPath(), err)
	}

	// Remove symlinks.
	err = b.removeInstanceSymlink(inst.Type(), inst.Project().Name, inst.Name())
	if err != nil {
		return fmt.Errorf("Failed removing instance symlink: %w", err)
	}

	err = b.removeInstanceSnapshotSymlinkIfUnused(inst.Type(), inst.Project().Name, inst.Name())
	if err != nil {
		return fmt.Errorf("Failed removing instance snapshots symlink: %w", err)
	}

	return nil
}

// BackupNBD is the view of a running VM's disks, frozen at one moment, that a backup reads them from.
type BackupNBD struct {
	Devices []string                                                      // The disks to freeze, set by the backup.
	Path    func(device string, layer int, snapshot bool) (string, error) // The NBD URL of a disk's layer by position, the last one frozen, set by the instance.
	Failed  chan error                                                    // Gets why the view broke.
}

// openBackupNBD freezes the disks of a running VM for a backup, and returns the view and its end.
func openBackupNBD(inst instance.Instance, devices []string) (*BackupNBD, func(), error) {
	view := &BackupNBD{Devices: devices, Failed: make(chan error, 1)}
	vm, ok := inst.(interface {
		OpenBackupNBD(*BackupNBD) (func(), error)
	})
	if !ok {
		return nil, nil, errors.New("Instance can't freeze its disks for a backup")
	}

	stop, err := vm.OpenBackupNBD(view)
	return view, stop, err
}

// BackupInstance creates an instance backup.
func (b *backend) BackupInstance(inst instance.Instance, tarWriter *instancewriter.InstanceTarWriter, optimized bool, snapshots bool, dependentVolumes bool, op *operations.Operation) error {
	l := b.logger.AddContext(logger.Ctx{"project": inst.Project().Name, "instance": inst.Name(), "optimized": optimized, "snapshots": snapshots})
	l.Debug("BackupInstance started")
	defer l.Debug("BackupInstance finished")

	// Write any state held outside the instance volume back to it.
	err := mirror.Flush(inst.RunPath())
	if err != nil {
		return fmt.Errorf("Failed saving local instance state: %w", err)
	}

	volType, err := InstanceTypeToVolumeType(inst.Type())
	if err != nil {
		return err
	}

	contentType := InstanceContentType(inst)

	// Load storage volume from database.
	dbVol, err := VolumeDBGet(b, inst.Project().Name, inst.Name(), volType)
	if err != nil {
		return err
	}

	// Generate the effective root device volume for instance.
	volStorageName := project.Instance(inst.Project().Name, inst.Name())
	vol := b.GetVolume(volType, contentType, volStorageName, dbVol.Config)
	err = b.applyInstanceRootDiskOverrides(inst, &vol)
	if err != nil {
		return err
	}

	// A pending block format check runs before the volume's data is exported.
	err = b.checkBlockFormatBeforeUse(inst.Project().Name, inst.Name(), vol, inst, op)
	if err != nil {
		return err
	}

	// A running VM's qcow2 disks are read at one moment, frozen before the backup file and the snapshot list.
	var view *BackupNBD
	devices, err := b.qcow2BackupDevices(inst, dbVol, dependentVolumes)
	if err == nil && len(devices) > 0 {
		var end func()
		view, end, err = openBackupNBD(inst, devices)
		if err == nil {
			defer end()
		}
	}

	if err != nil {
		return err
	}

	// Refresh the backup file, leaving out the pool config as the exporter may not be allowed to see it.
	err = b.writeInstanceBackupFile(inst, snapshots, true, op)
	if err != nil {
		return err
	}

	defer func() {
		_ = b.UpdateInstanceBackupFile(inst, true, nil)
	}()

	var snapNames []string
	if snapshots {
		// Get snapshots in age order, oldest first, and pass names to storage driver.
		instSnapshots, err := inst.Snapshots()
		if err != nil {
			return err
		}

		snapNames = make([]string, 0, len(instSnapshots))
		for _, instSnapshot := range instSnapshots {
			_, snapName, _ := api.GetParentAndSnapshotName(instSnapshot.Name())
			snapNames = append(snapNames, snapName)
		}
	}

	if dbVol.Config["block.type"] == drivers.BlockVolumeTypeQcow2 {
		err = b.qcow2BackupVolume(vol, dbVol, inst.Project().Name, tarWriter, backup.DefaultBackupPrefix, snapNames, op, view)
		if err != nil {
			return err
		}
	} else {
		err = b.driver.BackupVolume(vol, tarWriter, backup.DefaultBackupPrefix, optimized, snapNames, op)
		if err != nil {
			return err
		}
	}

	if dependentVolumes {
		err = inst.ForEachDependentDiskType(func(dev deviceConfig.DeviceNamed) error {
			// Load the pool for the disk.
			diskPool, err := LoadByName(b.state, dev.Config["pool"])
			if err != nil {
				return fmt.Errorf("Failed loading storage pool: %w", err)
			}

			storageProjectName, err := project.StorageVolumeProject(b.state.DB.Cluster, inst.Project().Name, db.StoragePoolVolumeTypeCustom)
			if err != nil {
				return err
			}

			volName, _ := internalInstance.SplitVolumeSource(dev.Config["source"])
			diskBackend, ok := diskPool.(*backend)
			if !ok {
				return errors.New("Pool is not a backend")
			}

			err = diskBackend.backupCustomVolume(storageProjectName, volName, tarWriter, filepath.Join(backup.DefaultBackupPrefix, dev.Name), optimized, snapshots, op, view)
			if err != nil {
				return err
			}

			return nil
		})
		if err != nil {
			return err
		}
	}

	return nil
}

// GetInstanceUsage returns the disk usage of the instance's root volume.
func (b *backend) GetInstanceUsage(inst instance.Instance) (*VolumeUsage, error) {
	l := b.logger.AddContext(logger.Ctx{"project": inst.Project().Name, "instance": inst.Name()})
	l.Debug("GetInstanceUsage started")
	defer l.Debug("GetInstanceUsage finished")

	err := b.isStatusReady()
	if err != nil {
		return nil, err
	}

	volType, err := InstanceTypeToVolumeType(inst.Type())
	if err != nil {
		return nil, err
	}

	contentType := InstanceContentType(inst)
	val := VolumeUsage{}

	// There's no need to pass config as it's not needed when retrieving the volume usage.
	volStorageName := project.Instance(inst.Project().Name, inst.Name())
	vol := b.GetVolume(volType, contentType, volStorageName, nil)

	// Get the usage.
	size, err := b.driver.GetVolumeUsage(vol)
	if err != nil && !errors.Is(err, drivers.ErrNotSupported) {
		return nil, err
	}

	if err != nil {
		val.Used = -1
	} else {
		val.Used = size
	}

	// Get the total size.
	_, rootDiskConf, err := internalInstance.GetRootDiskDevice(inst.ExpandedDevices().CloneNative())
	if err != nil {
		return nil, err
	}

	sizeStr, ok := rootDiskConf["size"]
	if !ok && volType == drivers.VolumeTypeVM {
		sizeStr = drivers.DefaultBlockSize
	}

	if sizeStr != "" {
		total, err := units.ParseByteSizeString(sizeStr)
		if err != nil {
			return nil, err
		}

		if total >= 0 {
			val.Total = total
		}
	}

	return &val, nil
}

// SetInstanceQuota sets the quota on the instance's root volume.
// Returns ErrInUse if the instance is running and the storage driver doesn't support online resizing.
func (b *backend) SetInstanceQuota(inst instance.Instance, size string, vmStateSize string, op *operations.Operation) error {
	l := b.logger.AddContext(logger.Ctx{"project": inst.Project().Name, "instance": inst.Name(), "size": size, "vm_state_size": vmStateSize})
	l.Debug("SetInstanceQuota started")
	defer l.Debug("SetInstanceQuota finished")

	// Check we can convert the instance to the volume type needed.
	volType, err := InstanceTypeToVolumeType(inst.Type())
	if err != nil {
		return err
	}

	contentVolume := InstanceContentType(inst)
	volStorageName := project.Instance(inst.Project().Name, inst.Name())

	// Load storage volume from database.
	dbVol, err := VolumeDBGet(b, inst.Project().Name, inst.Name(), volType)
	if err != nil {
		return err
	}

	// Apply the main volume quota.
	// There's no need to pass config as it's not needed when setting quotas.
	vol := b.GetVolume(volType, contentVolume, volStorageName, dbVol.Config)
	err = b.driver.SetVolumeQuota(vol, size, false, op)
	if err != nil {
		return err
	}

	// Apply the filesystem volume quota (only when main volume is block).
	if vol.IsVMBlock() {
		// Apply default VM config filesystem size if main volume size is specified and no custom
		// vmStateSize is specified. This way if the main volume size is empty (i.e removing quota) then
		// this will also pass empty quota for the config filesystem volume as well, allowing a former
		// quota to be removed from both volumes.
		if vmStateSize == "" && size != "" {
			vmStateSize = b.driver.Info().DefaultVMBlockFilesystemSize
		}

		fsVol := vol.NewVMBlockFilesystemVolume()
		err := b.driver.SetVolumeQuota(fsVol, vmStateSize, false, op)
		if err != nil {
			return err
		}
	}

	if drivers.IsQcow2Block(vol) {
		err = b.qcow2Resize(inst, vol, size, op)
		if err != nil {
			return err
		}
	}

	return nil
}

// mountInstanceVolume mounts the instance's own volume and returns it.
func (b *backend) mountInstanceVolume(inst instance.Instance, op *operations.Operation) (drivers.Volume, error) {
	vol, err := b.prepareInstanceMount(inst, op)
	if err != nil {
		return vol, err
	}

	return vol, b.driver.MountVolume(vol, op)
}

// prepareInstanceMount returns the instance's root volume, checked and ready to be mounted.
func (b *backend) prepareInstanceMount(inst instance.Instance, op *operations.Operation) (drivers.Volume, error) {
	var vol drivers.Volume

	err := b.isStatusReady()
	if err != nil {
		return vol, err
	}

	// Check we can convert the instance to the volume type needed.
	volType, err := InstanceTypeToVolumeType(inst.Type())
	if err != nil {
		return vol, err
	}

	contentType := InstanceContentType(inst)

	// Get the volume.
	volStorageName := project.Instance(inst.Project().Name, inst.Name())

	if inst.ID() > -1 {
		// Load storage volume from database.
		dbVol, err := VolumeDBGet(b, inst.Project().Name, inst.Name(), volType)
		if err != nil {
			return vol, err
		}

		// Generate the effective root device volume for instance.
		vol = b.GetVolume(volType, contentType, volStorageName, dbVol.Config)
		err = b.applyInstanceRootDiskOverrides(inst, &vol)
		if err != nil {
			return vol, err
		}

		// A running instance keeps using its disk as it was opened.
		if util.IsTrue(vol.Config()[drivers.BlockFormatCheckKey]) && !inst.IsRunning() {
			err = b.checkBlockFormat(inst.Project().Name, inst.Name(), vol, op)
			if err != nil {
				return vol, err
			}
		}
	} else {
		vol = b.GetVolume(volType, contentType, volStorageName, nil)
	}

	return vol, nil
}

// MountInstanceFiles mounts only the instance's own volume, for access to its files, and returns its unmount; a running VM depends on the volumes of its snapshots.
func (b *backend) MountInstanceFiles(inst instance.Instance, op *operations.Operation) (func() error, error) {
	l := b.logger.AddContext(logger.Ctx{"project": inst.Project().Name, "instance": inst.Name()})
	l.Debug("MountInstanceFiles started")
	defer l.Debug("MountInstanceFiles finished")

	vol, err := b.mountInstanceVolume(inst, op)
	if err != nil {
		return nil, err
	}

	return func() error {
		l.Debug("UnmountInstanceFiles started")
		defer l.Debug("UnmountInstanceFiles finished")

		_, err := b.driver.UnmountVolume(vol, false, op)
		if err != nil && !errors.Is(err, drivers.ErrInUse) {
			return err
		}

		return nil
	}, nil
}

// MountInstance mounts the instance's root volume.
func (b *backend) MountInstance(inst instance.Instance, op *operations.Operation) (*MountInfo, error) {
	return b.mountInstance(inst, false, op, false)
}

// MountInstanceReadOnly is the same as MountInstance but mounts a not yet mounted filesystem read-only.
// This is only effective on remote storage drivers using block volumes.
func (b *backend) MountInstanceReadOnly(inst instance.Instance, op *operations.Operation) (*MountInfo, error) {
	return b.mountInstance(inst, true, op, false)
}

// RegisterInstanceMount takes the references of the volumes a running instance has mounted again, as after a restart of the daemon.
func (b *backend) RegisterInstanceMount(inst instance.Instance) error {
	_, err := b.mountInstance(inst, false, nil, true)
	return err
}

// RegisterCustomVolumeMount does the same for a custom volume, which the running instance uses as its device devName.
func (b *backend) RegisterCustomVolumeMount(projectName string, volName string, inst instance.Instance, devName string) error {
	user := func() (instance.Instance, string, error) {
		if !inst.IsRunning() {
			return nil, "", nil
		}

		return inst, devName, nil
	}

	_, err := b.mountCustomVolume(projectName, volName, user, nil)
	return err
}

// qcow2MergeSettler is an instance that can tell how a snapshot merge an earlier daemon left on one of its disks ended.
type qcow2MergeSettler interface {
	Qcow2LeftMergeSwitched(devName string, snapshotIndex int, snapshotCount int) (bool, error)
}

// errQcow2LayerUnused tells that no other layer names a missing one, so its temporary name only holds a leftover.
var errQcow2LayerUnused = errors.New("Missing qcow2 layer isn't used by the layer above it")

// snapshotDisk is a disk whose snapshots can be layers with volumes of their own.
type snapshotDisk struct {
	vol         drivers.Volume
	projectName string

	// user returns the running instance that has the disk open and its device there, or no instance.
	user func() (instance.Instance, string, error)
}

// layered returns whether the disk's snapshots are the layers of its qcow2 image.
func (d snapshotDisk) layered() bool {
	return (d.vol.IsVMBlock() || d.vol.IsCustomBlock()) && !d.vol.IsSnapshot() && d.vol.Config()["block.type"] == drivers.BlockVolumeTypeQcow2
}

// instanceDisk returns the root disk of an instance.
func (b *backend) instanceDisk(inst instance.Instance, vol drivers.Volume) snapshotDisk {
	return snapshotDisk{vol: vol, projectName: inst.Project().Name, user: func() (instance.Instance, string, error) {
		if inst.IsSnapshot() || inst.ID() < 0 {
			return nil, "", errors.New("Instance can't tell whether its disk is in use")
		}

		if !inst.IsRunning() {
			return nil, "", nil
		}

		devName, _, err := internalInstance.GetRootDiskDevice(inst.ExpandedDevices().CloneNative())
		return inst, devName, err
	}}
}

// qcow2Layers returns the volumes of a qcow2 disk's recorded snapshots, oldest first, and none for another disk.
func (b *backend) qcow2Layers(disk snapshotDisk) ([]drivers.Volume, error) {
	if !disk.layered() {
		return nil, nil
	}

	_, volName := project.StorageVolumeParts(disk.vol.Name())
	volSnaps, err := VolumeDBSnapshotsGet(b, disk.projectName, volName, disk.vol.Type())
	if err != nil {
		return nil, err
	}

	layers := make([]drivers.Volume, 0, len(volSnaps))
	for _, snap := range volSnaps {
		layers = append(layers, b.GetVolume(disk.vol.Type(), disk.vol.ContentType(), ProjectVolume(disk.projectName, snap.Name, disk.vol.Type()), disk.vol.Config()))
	}

	return layers, nil
}

// qcow2LayerMissing confirms that a layer of a qcow2 disk, or the disk itself, has no volume under its name.
func (b *backend) qcow2LayerMissing(disk snapshotDisk, layer drivers.Volume) bool {
	if !disk.layered() {
		return false
	}

	exists, err := b.driver.HasVolume(layer)
	return err == nil && !exists
}

// qcow2ImageNames returns whether the image of a layer names path as its backing file.
func (b *backend) qcow2ImageNames(layer drivers.Volume, path string, running bool, op *operations.Operation) (bool, error) {
	// QEMU has a running VM's layers active, a stopped VM's are only activated for this look.
	if !running && layer.IsSnapshot() {
		err := b.driver.MountVolumeSnapshot(layer, op)
		if err != nil {
			return false, err
		}

		defer func() { _, _ = b.driver.UnmountVolumeSnapshot(layer, op) }()
	} else if !running {
		err := b.driver.MountVolume(layer, op)
		if err != nil {
			return false, err
		}

		defer func() { _, _ = b.driver.UnmountVolume(layer, false, op) }()
	}

	layerPath, err := b.driver.GetQcow2BackingFilePath(layer)
	if err != nil {
		return false, err
	}

	imgInfo, err := drivers.Qcow2Info(layerPath)
	if err != nil {
		return false, err
	}

	return imgInfo.BackingFilename == path, nil
}

// qcow2LayerNamed returns whether any of the others, the disk and its layers, names a snapshot's layer as its backing file. All are asked, as the records can have another order than the layers.
func (b *backend) qcow2LayerNamed(layer drivers.Volume, others []drivers.Volume, running bool, op *operations.Operation) (bool, error) {
	path, err := b.driver.GetQcow2BackingFilePath(layer)
	if err != nil {
		return false, err
	}

	for _, other := range others {
		if other.Name() == layer.Name() {
			continue
		}

		if other.IsSnapshot() {
			exists, err := b.driver.HasVolume(other)
			if err != nil {
				return false, err
			}

			if !exists {
				continue
			}
		}

		named, err := b.qcow2ImageNames(other, path, running, op)
		if err != nil || named {
			return named, err
		}
	}

	return false, nil
}

// qcow2RepairMovedLayer repairs a layer an interrupted snapshot deletion left under its temporary name, and says whether it renamed. The caller holds the lock on the disk's snapshots.
func (b *backend) qcow2RepairMovedLayer(disk snapshotDisk, layer drivers.Volume, op *operations.Operation) (bool, error) {
	_, volName := project.StorageVolumeParts(disk.vol.Name())
	consulted := false
	decide := func() (string, bool, error) {
		consulted = true

		// What was checked before the lock must still hold.
		exists, err := b.driver.HasVolume(layer)
		if err != nil {
			return "", false, err
		}

		if exists {
			return "", false, errors.New("Volume changed during the repair")
		}

		inst, devName, err := disk.user()
		if err != nil {
			return "", false, err
		}

		layers, err := b.qcow2Layers(disk)
		if err != nil {
			return "", false, err
		}

		// The snapshot merged into takes the name of the layer above it, the newest one the disk's.
		index := len(layers) - 1
		if layer.IsSnapshot() {
			index = slices.IndexFunc(layers, func(vol drivers.Volume) bool { return vol.Name() == layer.Name() }) - 1
		}

		mergedName := ""
		if index >= 0 {
			mergedName = layers[index].Name()
		}

		if layer.IsSnapshot() {
			// The deletion of a snapshot can leave its child's replaced volume behind, whose name the child's own deletion takes away later.
			named, err := b.qcow2LayerNamed(layer, append([]drivers.Volume{disk.vol}, layers...), inst != nil, op)
			if err != nil {
				return mergedName, false, err
			}

			if !named {
				return mergedName, false, errQcow2LayerUnused
			}

			// The merge leaves the snapshot above unchanged, so putting it back keeps all data.
			if inst == nil {
				return mergedName, false, nil
			}
		}

		if index < 0 {
			return mergedName, false, errors.New("No snapshot comes before it")
		}

		if inst == nil {
			// The operator must not take another snapshot for the merged one, which is the layer no other one names.
			for _, candidate := range slices.Backward(layers) {
				named, err := b.qcow2LayerNamed(candidate, layers, false, op)
				if err != nil {
					return "", false, err
				}

				if !named {
					mergedName = candidate.Name()
					break
				}
			}

			_, snapName := project.StorageVolumeParts(mergedName)
			kind := "Disk"
			if disk.vol.IsVMBlock() {
				kind = "Disk of instance"
			}

			return mergedName, false, fmt.Errorf("%s %q was left under a temporary name by an interrupted deletion of snapshot %q and either volume may hold its newest data, rename one of them to the disk by hand", kind, volName, snapName)
		}

		settler, ok := inst.(qcow2MergeSettler)
		if !ok {
			return mergedName, false, errors.New("Instance can't tell how a snapshot merge ended")
		}

		// QEMU's answer rests on the number of layers, which another missing volume would falsify.
		for _, other := range layers {
			if other.Name() == layer.Name() {
				continue
			}

			exists, err := b.driver.HasVolume(other)
			if err != nil {
				return mergedName, false, err
			}

			if !exists {
				_, snapName := project.StorageVolumeParts(other.Name())
				return mergedName, false, fmt.Errorf("The volume of snapshot %q is missing as well", snapName)
			}
		}

		switched, err := settler.Qcow2LeftMergeSwitched(devName, index, len(layers))
		return mergedName, switched, err
	}

	renamed, err := b.driver.Qcow2RepairMovedAside(layer, decide)
	if errors.Is(err, errQcow2LayerUnused) || (!consulted && errors.Is(err, drivers.ErrNotSupported)) {
		return false, nil
	}

	if err != nil {
		b.logger.Warn("Failed repairing the names of qcow2 layers after an interrupted snapshot deletion", logger.Ctx{"project": disk.projectName, "disk": volName, "volume": layer.Name(), "err": err})
	}

	return renamed, err
}

// mountDiskLayer mounts a disk, or a snapshot that is one of its layers, and returns whether it did and whether its volume was missing.
func (b *backend) mountDiskLayer(disk snapshotDisk, layer drivers.Volume, registering bool, op *operations.Operation) (mounted bool, missing bool, err error) {
	isDisk := layer.Name() == disk.vol.Name()
	mount := b.driver.MountVolumeSnapshot
	if isDisk {
		mount = b.driver.MountVolume
	}

	err = mount(layer, op)
	if err == nil || !b.qcow2LayerMissing(disk, layer) {
		return err == nil, false, err
	}

	l := b.logger.AddContext(logger.Ctx{"project": disk.projectName, "volume": layer.Name()})

	// Only the registration of a running instance finds its layers open.
	inst, _, userErr := disk.user()
	if userErr != nil || (inst != nil) != registering {
		return false, registering && inst != nil, err
	}

	// An interrupted snapshot deletion can leave a layer under its temporary name. Creations and deletions of the snapshots rename the same volumes, a busy lock leaves it there.
	renamed := false
	lockName := volumeSnapshotsLockName(b.name, disk.vol.Type(), disk.vol.Name())
	unlock, _ := locking.TryLock(lockName)
	_, starting := attachedVolumeLocks.Load(lockName)
	if unlock == nil && starting {
		// The instance that is being started with the volume, or gets it attached, holds the lock for this mount.
		unlock = func() {}
	}

	if unlock == nil {
		l.Warn("Not repairing the names of qcow2 layers while the snapshots are in use")
	} else {
		var repairErr error
		renamed, repairErr = b.qcow2RepairMovedLayer(disk, layer, op)
		unlock()
		if repairErr != nil {
			return false, true, repairErr
		}
	}

	if renamed {
		err = mount(layer, op)
		return err == nil, true, err
	}

	if isDisk {
		return false, true, err
	}

	// It can also leave only the record of the merged snapshot. The backing chain, read once all layers are mounted, tells when the disk still needs it.
	_, snapName := project.StorageVolumeParts(layer.Name())
	msg := "Skipping missing snapshot volume during mount"
	if registering {
		msg = "Skipping missing snapshot volume during running instance registration"
	}

	l.Warn(msg, logger.Ctx{"snapshot": snapName, "err": err})
	return false, true, nil
}

// mountDisk mounts a disk with its layers and returns what unmounts them. With registering it counts the mounts of a running instance again, which stay once a layer turned out missing.
func (b *backend) mountDisk(disk snapshotDisk, registering bool, op *operations.Operation) (revert.Hook, error) {
	keepMounts := false
	reverter := revert.New()
	release := func() {
		if !keepMounts {
			reverter.Fail()
		}
	}

	// A running instance's failed repair is reported once all its other layers are counted.
	mounted, missing, repairErr := b.mountDiskLayer(disk, disk.vol, registering, op)
	keepMounts = registering && missing
	if repairErr != nil && !keepMounts {
		return nil, repairErr
	}

	if mounted {
		reverter.Add(func() { _, _ = b.driver.UnmountVolume(disk.vol, false, op) })
	}

	layers, err := b.qcow2Layers(disk)
	if err != nil {
		release()
		return nil, err
	}

	for _, layer := range layers {
		mounted, missing, err := b.mountDiskLayer(disk, layer, registering, op)
		keepMounts = keepMounts || (registering && missing)
		if err != nil && (!registering || !missing) {
			release()
			return nil, err
		}

		if err != nil && repairErr == nil {
			repairErr = err
		}

		if mounted {
			reverter.Add(func() { _, _ = b.driver.UnmountVolumeSnapshot(layer, op) })
		}
	}

	if repairErr != nil {
		return nil, repairErr
	}

	// That chain refuses changes of the disk's snapshots and backups until a restart, so the daemon's start tells it once.
	if registering && !keepMounts && len(layers) > 0 {
		inst, devName, err := disk.user()
		if err == nil && inst != nil {
			err = qcow2CheckBlockCount(inst, devName, disk.vol.Name(), len(layers), nil)
		}

		if err != nil {
			b.logger.Warn("Failed checking the running qcow2 disk against its snapshots", logger.Ctx{"project": disk.projectName, "volume": disk.vol.Name(), "err": err})
		}
	}

	return release, nil
}

// unmountDiskLayers unmounts all given layers of a disk even if one unmount fails, and returns the first error.
func (b *backend) unmountDiskLayers(disk snapshotDisk, layers []drivers.Volume, op *operations.Operation) error {
	var firstErr error
	for _, layer := range layers {
		_, err := b.driver.UnmountVolumeSnapshot(layer, op)
		if err == nil || errors.Is(err, drivers.ErrInUse) {
			continue
		}

		// An interrupted deletion can leave the record of a snapshot whose volume was merged.
		if b.qcow2LayerMissing(disk, layer) {
			b.logger.Warn("Skipping missing snapshot volume during unmount", logger.Ctx{"project": disk.projectName, "volume": layer.Name(), "err": err})
			continue
		}

		if firstErr == nil {
			firstErr = err
		}
	}

	return firstErr
}

// prepareSnapshotDeletion repairs what an interrupted deletion of any of the disk's snapshots left, and returns whether the given snapshot has a volume. A record whose layer is still needed must not go. The caller holds the lock on the disk's snapshots.
func (b *backend) prepareSnapshotDeletion(disk snapshotDisk, snapVol drivers.Volume, op *operations.Operation) (bool, error) {
	if !disk.layered() {
		return b.driver.HasVolume(snapVol)
	}

	layers, err := b.qcow2Layers(disk)
	if err != nil {
		return false, err
	}

	// The list only saves asking for each volume, nothing rests on what it lacks.
	listed, err := b.driver.VolumeSnapshots(disk.vol, op)
	if err != nil {
		return false, err
	}

	complete := true
	layers = append(layers, disk.vol)
	for i, layer := range layers {
		_, snapName, isSnap := api.GetParentAndSnapshotName(layer.Name())
		if isSnap && slices.Contains(listed, snapName) {
			continue
		}

		exists, err := b.driver.HasVolume(layer)
		if err != nil {
			return false, err
		}

		if exists {
			continue
		}

		complete = false
		renamed, err := b.qcow2RepairMovedLayer(disk, layer, op)
		if err != nil {
			return false, err
		}

		// The snapshot was merged, and this deletion can take away the name of the layer that replaced another one then.
		if !renamed && isSnap {
			b.driver.Qcow2CleanupReplaced(layers[i+1])
		}
	}

	_, snapName, _ := api.GetParentAndSnapshotName(snapVol.Name())
	if complete && slices.Contains(listed, snapName) {
		return true, nil
	}

	return b.driver.HasVolume(snapVol)
}

// mountInstance mounts the instance's root volume, or with registering counts the mounts of a running instance again.
func (b *backend) mountInstance(inst instance.Instance, readOnly bool, op *operations.Operation, registering bool) (*MountInfo, error) {
	l := b.logger.AddContext(logger.Ctx{"project": inst.Project().Name, "instance": inst.Name()})
	l.Debug("MountInstance started")
	defer l.Debug("MountInstance finished")

	vol, err := b.prepareInstanceMount(inst, op)
	if err != nil {
		return nil, err
	}

	vol.SetMountReadOnly(readOnly)

	release, err := b.mountDisk(b.instanceDisk(inst, vol), registering, op)
	if err != nil {
		return nil, err
	}

	reverter := revert.New()
	defer reverter.Fail()

	reverter.Add(release)

	diskPath, err := b.getInstanceDisk(inst)
	if err != nil && !errors.Is(err, drivers.ErrNotSupported) {
		return nil, fmt.Errorf("Failed getting disk path: %w", err)
	}

	// Only block volumes have a qcow2 image, filesystem volumes just inherit the key from the pool.
	var backingPaths, volumePaths []string
	if vol.IsVMBlock() && vol.Config()["block.type"] == drivers.BlockVolumeTypeQcow2 {
		// Fetch backing chain for a qcow2 formatted volume.
		backingPaths, volumePaths, err = b.qcow2BackingPaths(vol, diskPath, inst.Project().Name)
		if err != nil {
			return nil, err
		}
	}

	mountInfo := &MountInfo{
		DiskPath:    diskPath,
		BackingPath: backingPaths,
		VolumePaths: volumePaths,
		Qcow2:       drivers.IsQcow2Block(vol),
	}

	reverter.Success() // From here on it is up to caller to call UnmountInstance() when done.

	// Handle delegation.
	if b.driver.CanDelegateVolume(vol) {
		mountInfo.PostHooks = append(mountInfo.PostHooks, func(inst instance.Instance) error {
			pid := inst.InitPID()

			// Only apply to running instances.
			if pid < 1 {
				return nil
			}

			return b.driver.DelegateVolume(vol, pid)
		})
	}

	return mountInfo, nil
}

// UnmountInstance unmounts the instance's root volume.
func (b *backend) UnmountInstance(inst instance.Instance, op *operations.Operation) error {
	l := b.logger.AddContext(logger.Ctx{"project": inst.Project().Name, "instance": inst.Name()})
	l.Debug("UnmountInstance started")
	defer l.Debug("UnmountInstance finished")

	// Check we can convert the instance to the volume type needed.
	volType, err := InstanceTypeToVolumeType(inst.Type())
	if err != nil {
		return err
	}

	contentType := InstanceContentType(inst)

	// Get the volume.
	var vol drivers.Volume
	volStorageName := project.Instance(inst.Project().Name, inst.Name())

	if inst.ID() > -1 {
		// Load storage volume from database.
		dbVol, err := VolumeDBGet(b, inst.Project().Name, inst.Name(), volType)
		if err != nil {
			return err
		}

		// Generate the effective root device volume for instance.
		vol = b.GetVolume(volType, contentType, volStorageName, dbVol.Config)
		err = b.applyInstanceRootDiskOverrides(inst, &vol)
		if err != nil {
			return err
		}
	} else {
		vol = b.GetVolume(volType, contentType, volStorageName, nil)
	}

	disk := b.instanceDisk(inst, vol)
	layers, err := b.qcow2Layers(disk)
	if err != nil {
		return err
	}

	// Unmount everything even if one unmount fails, and return the first error.
	firstErr := b.unmountDiskLayers(disk, layers, op)

	_, err = b.driver.UnmountVolume(vol, false, op)
	if err != nil && !errors.Is(err, drivers.ErrInUse) && firstErr == nil {
		firstErr = err
	}

	return firstErr
}

// instanceRootVolume returns the effective root volume of an instance.
func (b *backend) instanceRootVolume(inst instance.Instance) (drivers.Volume, error) {
	volType, err := InstanceTypeToVolumeType(inst.Type())
	if err != nil {
		return drivers.Volume{}, err
	}

	dbVol, err := VolumeDBGet(b, inst.Project().Name, inst.Name(), volType)
	if err != nil {
		return drivers.Volume{}, err
	}

	vol := b.GetVolume(volType, InstanceContentType(inst), project.Instance(inst.Project().Name, inst.Name()), dbVol.Config)
	err = b.applyInstanceRootDiskOverrides(inst, &vol)
	if err != nil {
		return drivers.Volume{}, err
	}

	return vol, nil
}

// dependentVolume is a dependent volume of an instance along with the pool holding it.
type dependentVolume struct {
	pool *backend
	vol  drivers.Volume
}

// instanceDependentVolumes returns the dependent volumes attached to an instance.
func (b *backend) instanceDependentVolumes(inst instance.Instance) ([]dependentVolume, error) {
	storageProjectName, err := project.StorageVolumeProject(b.state.DB.Cluster, inst.Project().Name, db.StoragePoolVolumeTypeCustom)
	if err != nil {
		return nil, err
	}

	var vols []dependentVolume

	err = inst.ForEachDependentDiskType(func(dev deviceConfig.DeviceNamed) error {
		diskPool, err := LoadByName(b.state, dev.Config["pool"])
		if err != nil {
			return fmt.Errorf("Failed loading storage pool: %w", err)
		}

		diskBackend, ok := diskPool.(*backend)
		if !ok {
			return errors.New("Dependent volume pool is not a backend")
		}

		volName, _ := internalInstance.SplitVolumeSource(dev.Config["source"])

		dbVol, err := VolumeDBGet(diskBackend, storageProjectName, volName, drivers.VolumeTypeCustom)
		if err != nil {
			return err
		}

		diskVol := diskBackend.GetVolume(drivers.VolumeTypeCustom, drivers.ContentType(dbVol.ContentType), project.StorageVolume(storageProjectName, volName), dbVol.Config)
		vols = append(vols, dependentVolume{pool: diskBackend, vol: diskVol})

		return nil
	})
	if err != nil {
		return nil, err
	}

	return vols, nil
}

// SetInstanceAccessMode switches the storage locks of an instance and its dependent volumes to the given access mode.
func (b *backend) SetInstanceAccessMode(inst instance.Instance, mode drivers.VolumeAccessMode, op *operations.Operation) error {
	l := b.logger.AddContext(logger.Ctx{"project": inst.Project().Name, "instance": inst.Name(), "mode": mode})
	l.Debug("SetInstanceAccessMode started")
	defer l.Debug("SetInstanceAccessMode finished")

	revertMode := drivers.VolumeAccessModeShared
	if mode == drivers.VolumeAccessModeShared {
		revertMode = drivers.VolumeAccessModeExclusive
	}

	depVols, err := b.instanceDependentVolumes(inst)
	if err != nil {
		return err
	}

	reverter := revert.New()
	defer reverter.Fail()

	// Switch the dependent volumes before the instance volume.
	for _, depVol := range depVols {
		err = depVol.pool.driver.SetVolumeAccessMode(depVol.vol, mode)
		if err != nil {
			return err
		}

		reverter.Add(func() { _ = depVol.pool.driver.SetVolumeAccessMode(depVol.vol, revertMode) })
	}

	vol, err := b.instanceRootVolume(inst)
	if err != nil {
		return err
	}

	err = b.driver.SetVolumeAccessMode(vol, mode)
	if err != nil {
		return err
	}

	reverter.Success()

	return nil
}

// IsInstanceLocked checks whether the instance volume or any of its dependent volumes is locked by another cluster member.
func (b *backend) IsInstanceLocked(inst instance.Instance, op *operations.Operation) (bool, error) {
	vol, err := b.instanceRootVolume(inst)
	if err != nil {
		return false, err
	}

	locked, err := b.driver.IsVolumeLocked(vol)
	if err != nil || locked {
		return locked, err
	}

	depVols, err := b.instanceDependentVolumes(inst)
	if err != nil {
		return false, err
	}

	for _, depVol := range depVols {
		locked, err := depVol.pool.driver.IsVolumeLocked(depVol.vol)
		if err != nil || locked {
			return locked, err
		}
	}

	return false, nil
}

// getInstanceDisk returns the location of the disk.
func (b *backend) getInstanceDisk(inst instance.Instance) (string, error) {
	if inst.Type() != instancetype.VM {
		return "", drivers.ErrNotSupported
	}

	// Check we can convert the instance to the volume type needed.
	volType, err := InstanceTypeToVolumeType(inst.Type())
	if err != nil {
		return "", err
	}

	contentType := InstanceContentType(inst)
	volStorageName := project.Instance(inst.Project().Name, inst.Name())

	// Get the volume.
	// There's no need to pass config as it's not needed when getting the
	// location of the disk block device.
	vol := b.GetVolume(volType, contentType, volStorageName, nil)

	// Get the location of the disk block device.
	diskPath, err := b.driver.GetVolumeDiskPath(vol)
	if err != nil {
		return "", err
	}

	return diskPath, nil
}

// volumeSnapshotsLockName returns the name of the lock that lockVolumeSnapshots takes.
func volumeSnapshotsLockName(poolName string, volType drivers.VolumeType, volStorageName string) string {
	return drivers.OperationLockName("VolumeSnapshots", poolName, volType, "", volStorageName)
}

// lockVolumeSnapshots excludes other creations, deletions and restores of the volume's snapshots and renames of the volume, as each can replace its head and relies on the order of its snapshots. The start of a VM holds it for the volumes attached to it.
func (b *backend) lockVolumeSnapshots(volType drivers.VolumeType, volStorageName string) (locking.UnlockFunc, error) {
	return locking.Lock(context.TODO(), volumeSnapshotsLockName(b.name, volType, volStorageName))
}

// VolumeSnapshotsLocked returns whether a creation or deletion of the volume's snapshots would have to wait.
func VolumeSnapshotsLocked(poolName string, volType drivers.VolumeType, volStorageName string) bool {
	return locking.Locked(volumeSnapshotsLockName(poolName, volType, volStorageName))
}

// LockVolumeSnapshots waits for the creations, deletions and restores of the volume's snapshots, and holds off new ones until it's unlocked.
func LockVolumeSnapshots(poolName string, volType drivers.VolumeType, volStorageName string) (locking.UnlockFunc, error) {
	return locking.Lock(context.TODO(), volumeSnapshotsLockName(poolName, volType, volStorageName))
}

// attachedVolumeLocks holds the names of the volume locks that instances hold to mount their volumes, whose mounts may repair a volume's layers under them.
var attachedVolumeLocks sync.Map

// lockAttachedVolume is lockVolumeSnapshots for an instance that mounts the volume, whose wait ends with the context.
func (b *backend) lockAttachedVolume(ctx context.Context, inst instance.Instance, volStorageName string) (locking.UnlockFunc, error) {
	lockName := volumeSnapshotsLockName(b.name, drivers.VolumeTypeCustom, volStorageName)
	unlock, _ := locking.TryLock(lockName)
	if unlock == nil {
		b.logger.Info("Waiting for a change of an attached volume's snapshots before its use", logger.Ctx{"project": inst.Project().Name, "instance": inst.Name(), "volume": volStorageName})

		var err error
		unlock, err = locking.Lock(ctx, lockName)
		if err != nil {
			return nil, err
		}
	}

	attachedVolumeLocks.Store(lockName, struct{}{})

	return sync.OnceFunc(func() {
		attachedVolumeLocks.Delete(lockName)
		unlock()
	}), nil
}

// LockAttachedVolumes keeps the snapshots of the qcow2 volumes among an instance's devices unchanged until the returned function is called, as a change replaces the volumes that a start or an attach has looked up or opened. It waits for changes in progress until the context ends.
func LockAttachedVolumes(ctx context.Context, s *state.State, inst instance.Instance, devices deviceConfig.Devices) (locking.UnlockFunc, error) {
	type attachedVolume struct {
		pool        *backend
		storageName string
	}

	volumes := []attachedVolume{}
	for _, dev := range devices.Sorted() {
		if dev.Config["type"] != "disk" || dev.Config["pool"] == "" || internalInstance.IsRootDiskDevice(dev.Config) {
			continue
		}

		diskPool, err := LoadByName(s, dev.Config["pool"])
		if err != nil {
			return nil, err
		}

		b, ok := diskPool.(*backend)
		if !ok {
			continue
		}

		projectName, err := project.StorageVolumeProject(s.DB.Cluster, inst.Project().Name, db.StoragePoolVolumeTypeCustom)
		if err != nil {
			return nil, err
		}

		volName, _ := internalInstance.SplitVolumeSource(dev.Config["source"])
		vol, err := VolumeDBGet(b, projectName, volName, drivers.VolumeTypeCustom)
		if response.IsNotFoundError(err) {
			// The start of the device reports it. Instances that share a profile must not wait for each other here.
			continue
		}

		if err != nil {
			return nil, err
		}

		if vol.Config["block.type"] == drivers.BlockVolumeTypeQcow2 && vol.ContentType == db.StoragePoolVolumeContentTypeNameBlock {
			volumes = append(volumes, attachedVolume{pool: b, storageName: project.StorageVolume(projectName, volName)})
		}
	}

	// Instances sharing volumes take them in the same order.
	slices.SortFunc(volumes, func(a attachedVolume, b attachedVolume) int {
		return cmp.Or(cmp.Compare(a.pool.name, b.pool.name), cmp.Compare(a.storageName, b.storageName))
	})

	volumes = slices.CompactFunc(volumes, func(a attachedVolume, b attachedVolume) bool {
		return a.pool.name == b.pool.name && a.storageName == b.storageName
	})

	unlocks := revert.New()
	for _, vol := range volumes {
		unlock, err := vol.pool.lockAttachedVolume(ctx, inst, vol.storageName)
		if err != nil {
			unlocks.Fail()
			return nil, err
		}

		unlocks.Add(revert.Hook(unlock))
	}

	return unlocks.Fail, nil
}

// CreateInstanceSnapshot creates a snapshot of an instance volume.
func (b *backend) CreateInstanceSnapshot(inst instance.Instance, src instance.Instance, op *operations.Operation) error {
	l := b.logger.AddContext(logger.Ctx{"project": inst.Project().Name, "instance": inst.Name(), "src": src.Name()})
	l.Debug("CreateInstanceSnapshot started")
	defer l.Debug("CreateInstanceSnapshot finished")

	// Write any state held outside the source volume back to it.
	err := mirror.Flush(src.RunPath())
	if err != nil {
		return fmt.Errorf("Failed saving local instance state: %w", err)
	}

	if inst.Type() != src.Type() {
		return errors.New("Instance types must match")
	}

	if !inst.IsSnapshot() {
		return errors.New("Instance must be a snapshot")
	}

	if src.IsSnapshot() {
		return errors.New("Source instance cannot be a snapshot")
	}

	// Check we can convert the instance to the volume type needed.
	volType, err := InstanceTypeToVolumeType(inst.Type())
	if err != nil {
		return err
	}

	contentType := InstanceContentType(inst)

	// Wait for other creations and deletions of the volume's snapshots before reading its state.
	unlock, err := b.lockVolumeSnapshots(volType, project.Instance(src.Project().Name, src.Name()))
	if err != nil {
		return err
	}

	defer unlock()

	// Load storage volume from database.
	srcDBVol, err := VolumeDBGet(b, src.Project().Name, src.Name(), volType)
	if err != nil {
		return err
	}

	// A pending block format check runs before the snapshot turns the volume's content into a layer.
	if srcDBVol.Config["block.type"] == drivers.BlockVolumeTypeQcow2 && util.IsTrue(srcDBVol.Config[drivers.BlockFormatCheckKey]) {
		srcVol := b.GetVolume(volType, contentType, project.Instance(src.Project().Name, src.Name()), srcDBVol.Config)
		err = b.applyInstanceRootDiskOverrides(src, &srcVol)
		if err != nil {
			return err
		}

		err = b.checkBlockFormatBeforeUse(src.Project().Name, src.Name(), srcVol, src, op)
		if err != nil {
			return err
		}

		// The snapshot holds the checked content.
		delete(srcDBVol.Config, drivers.BlockFormatCheckKey)
	}

	// QEMU can't take the snapshot while a backup or an NBD export reads the running VM's qcow2 disks; an export started meanwhile waits for it, a backup is refused.
	qcow2Disks, _ := b.qcow2BackupDevices(src, srcDBVol, true)
	if len(qcow2Disks) > 0 {
		unlockNBD, err := NBDOperationLock(src.Project().Name, src.Name(), 0)
		if err != nil {
			return ErrSnapshotNBD
		}

		defer unlockNBD()
	}

	reverter := revert.New()
	defer reverter.Fail()

	// Validate config and create database entry for new storage volume.
	err = VolumeDBCreate(b, inst.Project().Name, inst.Name(), srcDBVol.Description, volType, true, srcDBVol.Config, inst.CreationDate(), time.Time{}, contentType, false, true)
	if err != nil {
		return err
	}

	reverter.Add(func() { _ = VolumeDBDelete(b, inst.Project().Name, inst.Name(), volType) })

	// Some driver backing stores require that running instances be frozen during snapshot.
	freeze := b.driver.Info().RunningCopyFreeze && src.IsRunning() && !src.IsFrozen()

	// QEMU can switch all qcow2 disks of a running VM to their new overlay at once, so no need to pause it.
	var batch *qcow2SnapshotBatch
	if freeze && !inst.IsStateful() && b.qcow2SnapshotBatchable(src, srcDBVol) {
		var endBatch func()
		batch, endBatch = newQcow2SnapshotBatch()

		// Runs before the reverter so dependent disks are reverted before the root disk.
		defer endBatch()

		freeze = false
	}

	if freeze {
		// Freeze the processes.
		err = src.Freeze()
		if err != nil {
			return err
		}

		defer logger.WarnOnError(src.Unfreeze, "Failed to unfreeze instance")

		// Attempt to sync the filesystem.
		_ = linux.SyncFS(src.RootfsPath())
	}

	volStorageName := project.Instance(inst.Project().Name, inst.Name())

	// Get the volume.
	vol := b.GetVolume(volType, contentType, volStorageName, srcDBVol.Config)
	err = b.applyInstanceRootDiskOverrides(inst, &vol)
	if err != nil {
		return err
	}

	// Remove an unused snapshot symlink after storage cleanup.
	reverter.Add(func() { _ = b.removeInstanceSnapshotSymlinkIfUnused(inst.Type(), inst.Project().Name, inst.Name()) })

	releaseLayer := func() {}
	if vol.IsVMBlock() && srcDBVol.Config["block.type"] == drivers.BlockVolumeTypeQcow2 && src.IsRunning() {
		releaseLayer = holdQcow2Layer(vol, reverter)
	}

	err = b.driver.CreateVolumeSnapshot(vol, op)
	if err != nil {
		return err
	}

	if srcDBVol.Config["block.type"] == drivers.BlockVolumeTypeQcow2 {
		// Get the parent volume.
		volStorageParentName := project.Instance(inst.Project().Name, src.Name())
		parentVol := b.GetVolume(volType, contentType, volStorageParentName, srcDBVol.Config)

		reverter.Add(func() {
			_ = b.driver.Qcow2DeletionCleanup(vol, volStorageParentName)
		})

		rootDiskName, _, err := internalInstance.GetRootDiskDevice(src.ExpandedDevices().CloneNative())
		if err != nil {
			return err
		}

		// parentVol should already be prepared as an overlay by CreateVolumeSnapshot.
		// vol will be used as the base.
		undo, err := b.qcow2CreateSnapshot(parentVol, vol, src.Project().Name, src, rootDiskName, inst.IsStateful(), batch, op)
		if err != nil {
			return err
		}

		if undo != nil {
			reverter.Add(undo)
		} else {
			reverter.Add(func() {
				_ = b.qcow2DeleteSnapshot(parentVol, vol, src.Project().Name, src, rootDiskName, nil)
			})
		}

		// A running VM has its own reference now.
		releaseLayer()
	} else {
		reverter.Add(func() { _ = b.driver.DeleteVolumeSnapshot(vol, op) })
	}

	err = b.ensureInstanceSnapshotSymlink(inst.Type(), inst.Project().Name, inst.Name())
	if err != nil {
		return err
	}

	err = inst.ForEachDependentDiskType(func(dev deviceConfig.DeviceNamed) error {
		// Load the pool for the disk.
		diskPool, err := LoadByName(b.state, dev.Config["pool"])
		if err != nil {
			return fmt.Errorf("Failed loading storage pool: %w", err)
		}

		storageProjectName, err := project.StorageVolumeProject(b.state.DB.Cluster, inst.Project().Name, db.StoragePoolVolumeTypeCustom)
		if err != nil {
			return err
		}

		volName, _ := internalInstance.SplitVolumeSource(dev.Config["source"])

		_, snapshotName, _ := api.GetParentAndSnapshotName(inst.Name())
		if batch != nil {
			diskBackend, ok := diskPool.(*backend)
			if !ok {
				return errors.New("Pool is not a backend")
			}

			err = diskBackend.createCustomVolumeSnapshot(storageProjectName, volName, snapshotName, time.Time{}, inst.IsStateful(), batch, op)
		} else {
			err = diskPool.CreateCustomVolumeSnapshot(storageProjectName, volName, snapshotName, time.Time{}, inst.IsStateful(), op)
		}

		if err != nil {
			return fmt.Errorf("Failed to create device snapshot for volume %q: %w", volName, err)
		}

		// Batched snapshots are reverted by the batch until it's committed.
		if batch == nil {
			reverter.Add(func() {
				_ = diskPool.DeleteCustomVolumeSnapshot(storageProjectName, fmt.Sprintf("%s/%s", volName, snapshotName), nil)
			})
		}

		return nil
	})
	if err != nil {
		return err
	}

	// Switch all disks at once, nothing can fail after this.
	if batch != nil {
		err = src.SwitchQcow2Snapshots(batch.switches)
		if err != nil {
			return err
		}

		batch.committed = true
	}

	reverter.Success()
	return nil
}

// qcow2SnapshotBatchable returns whether the root and dependent disks of a VM are all qcow2 so they can be
// snapshotted in a single batch.
func (b *backend) qcow2SnapshotBatchable(inst instance.Instance, rootVol *db.StorageVolume) bool {
	if inst.Type() != instancetype.VM || rootVol.Config["block.type"] != drivers.BlockVolumeTypeQcow2 {
		return false
	}

	storageProjectName, err := project.StorageVolumeProject(b.state.DB.Cluster, inst.Project().Name, db.StoragePoolVolumeTypeCustom)
	if err != nil {
		return false
	}

	err = inst.ForEachDependentDiskType(func(dev deviceConfig.DeviceNamed) error {
		diskPool, err := LoadByName(b.state, dev.Config["pool"])
		if err != nil {
			return err
		}

		volName, _ := internalInstance.SplitVolumeSource(dev.Config["source"])
		vol, err := VolumeDBGet(diskPool, storageProjectName, volName, drivers.VolumeTypeCustom)
		if err != nil {
			return err
		}

		if vol.ContentType != db.StoragePoolVolumeContentTypeNameBlock || vol.Config["block.type"] != drivers.BlockVolumeTypeQcow2 {
			return errors.New("Not a qcow2 volume")
		}

		return nil
	})

	return err == nil
}

// RenameInstanceSnapshot renames an instance snapshot.
func (b *backend) RenameInstanceSnapshot(inst instance.Instance, newName string, op *operations.Operation) error {
	l := b.logger.AddContext(logger.Ctx{"project": inst.Project().Name, "instance": inst.Name(), "newName": newName})
	l.Debug("RenameInstanceSnapshot started")
	defer l.Debug("RenameInstanceSnapshot finished")

	reverter := revert.New()
	defer reverter.Fail()

	if !inst.IsSnapshot() {
		return errors.New("Instance must be a snapshot")
	}

	if internalInstance.IsSnapshot(newName) {
		return errors.New("New name cannot be a snapshot")
	}

	// Check we can convert the instance to the volume types needed.
	volType, err := InstanceTypeToVolumeType(inst.Type())
	if err != nil {
		return err
	}

	volDBType, err := VolumeTypeToDBType(volType)
	if err != nil {
		return err
	}

	parentName, oldSnapshotName, isSnap := api.GetParentAndSnapshotName(inst.Name())
	if !isSnap {
		return errors.New("Volume name must be a snapshot")
	}

	newVolName := drivers.GetSnapshotVolumeName(parentName, newName)

	// Load storage volume from database.
	srcDBVol, err := VolumeDBGet(b, inst.Project().Name, inst.Name(), volType)
	if err != nil {
		return err
	}

	// Load parent storage volume from database.
	parentDBVol, err := VolumeDBGet(b, inst.Project().Name, parentName, volType)
	if err != nil {
		return err
	}

	contentType := InstanceContentType(inst)
	volStorageName := project.Instance(inst.Project().Name, inst.Name())

	// Rename storage volume snapshot.
	snapVol := b.GetVolume(volType, contentType, volStorageName, srcDBVol.Config)

	parentInst, err := instance.LoadByProjectAndName(b.state, inst.Project().Name, parentName)
	if err != nil {
		return err
	}

	isQcow2 := parentDBVol.Config["block.type"] == drivers.BlockVolumeTypeQcow2
	running := isQcow2 && parentInst.IsRunning()

	// A running instance keeps its qcow2 snapshots mounted under their name.
	if running {
		err = b.qcow2CheckRunningChain(parentInst, snapVol, inst.Project().Name, parentName, "")
		if err != nil {
			return err
		}

		mountedSnapVol := b.GetVolume(volType, contentType, volStorageName, parentDBVol.Config)
		err = b.qcow2UnmountRunningSnapshot(mountedSnapVol, op)
		if err != nil {
			return err
		}

		reverter.Add(func() { _ = b.driver.MountVolumeSnapshot(mountedSnapVol, op) })
	}

	if isQcow2 {
		rootDiskName, _, err := internalInstance.GetRootDiskDevice(parentInst.ExpandedDevices().CloneNative())
		if err != nil {
			return err
		}

		parentVol := b.GetVolume(volType, contentType, project.Instance(inst.Project().Name, parentName), parentDBVol.Config)
		cleanup, err := b.qcow2RenameSnapshot(parentVol, snapVol, newVolName, inst.Project().Name, parentInst, rootDiskName, op)
		if err != nil {
			return err
		}

		reverter.Add(cleanup)
	}

	err = b.driver.RenameVolumeSnapshot(snapVol, newName, op)
	if err != nil {
		return err
	}

	reverter.Add(func() {
		// Revert rename. No need to pass config as it's not needed when renaming a volume.
		newSnapVol := b.GetVolume(volType, contentType, project.Instance(inst.Project().Name, newVolName), nil)
		_ = b.driver.RenameVolumeSnapshot(newSnapVol, oldSnapshotName, op)
	})

	if running {
		newSnapVol := b.GetVolume(volType, contentType, project.Instance(inst.Project().Name, newVolName), parentDBVol.Config)
		err = b.driver.MountVolumeSnapshot(newSnapVol, op)
		if err != nil {
			return err
		}

		reverter.Add(func() { _ = b.qcow2UnmountRunningSnapshot(newSnapVol, op) })
	}

	err = b.state.DB.Cluster.Transaction(context.TODO(), func(ctx context.Context, tx *db.ClusterTx) error {
		// Rename DB volume record.
		return tx.RenameStoragePoolVolume(ctx, inst.Project().Name, inst.Name(), newVolName, volDBType, b.ID())
	})
	if err != nil {
		return err
	}

	reverter.Add(func() {
		_ = b.state.DB.Cluster.Transaction(context.TODO(), func(ctx context.Context, tx *db.ClusterTx) error {
			// Rename DB volume record back.
			return tx.RenameStoragePoolVolume(ctx, inst.Project().Name, newVolName, inst.Name(), volDBType, b.ID())
		})
	})

	// Rename the matching snapshots of the dependent volumes.
	err = parentInst.ForEachDependentDiskType(func(dev deviceConfig.DeviceNamed) error {
		// Load the pool for the disk.
		diskPool, err := LoadByName(b.state, dev.Config["pool"])
		if err != nil {
			return fmt.Errorf("Failed loading storage pool: %w", err)
		}

		storageProjectName, err := project.StorageVolumeProject(b.state.DB.Cluster, inst.Project().Name, db.StoragePoolVolumeTypeCustom)
		if err != nil {
			return err
		}

		volName, _ := internalInstance.SplitVolumeSource(dev.Config["source"])
		err = diskPool.RenameCustomVolumeSnapshot(storageProjectName, fmt.Sprintf("%s/%s", volName, oldSnapshotName), newName, op)
		if err != nil {
			return fmt.Errorf("Failed to rename snapshot for volume %q: %w", volName, err)
		}

		reverter.Add(func() {
			_ = diskPool.RenameCustomVolumeSnapshot(storageProjectName, fmt.Sprintf("%s/%s", volName, newName), oldSnapshotName, op)
		})

		return nil
	})
	if err != nil {
		return err
	}

	// Ensure the backup file reflects current config.
	err = b.UpdateInstanceBackupFile(inst, true, op)
	if err != nil {
		return err
	}

	reverter.Success()
	return nil
}

// DeleteInstanceSnapshot removes the snapshot volume for the supplied snapshot instance.
func (b *backend) DeleteInstanceSnapshot(inst instance.Instance, cleanupDependencies bool, op *operations.Operation) error {
	l := b.logger.AddContext(logger.Ctx{"project": inst.Project().Name, "instance": inst.Name()})
	l.Debug("DeleteInstanceSnapshot started")
	defer l.Debug("DeleteInstanceSnapshot finished")

	parentName, snapName, isSnap := api.GetParentAndSnapshotName(inst.Name())
	if !inst.IsSnapshot() || !isSnap {
		return errors.New("Instance must be a snapshot")
	}

	// Check we can convert the instance to the volume types needed.
	volType, err := InstanceTypeToVolumeType(inst.Type())
	if err != nil {
		return err
	}

	contentType := InstanceContentType(inst)

	// Get the parent volume name on storage.
	parentStorageName := project.Instance(inst.Project().Name, parentName)

	// Wait for other creations and deletions of the volume's snapshots before reading its state.
	unlock, err := b.lockVolumeSnapshots(volType, parentStorageName)
	if err != nil {
		return err
	}

	defer unlock()

	// Delete the snapshot from the storage device.
	// Must come before DB VolumeDBDelete so that the volume ID is still available.
	l.Debug("Deleting instance snapshot volume", logger.Ctx{"volName": parentStorageName, "snapshotName": snapName})

	snapVolName := drivers.GetSnapshotVolumeName(parentStorageName, snapName)

	// Load storage volume from database. Tolerate a missing record so that
	// snapshots which lost theirs (interrupted refresh) can still be deleted.
	srcDBVol, err := VolumeDBGet(b, inst.Project().Name, inst.Name(), volType)
	if err != nil && !response.IsNotFoundError(err) {
		return err
	}

	var srcDBVolConfig map[string]string
	if srcDBVol != nil {
		srcDBVolConfig = srcDBVol.Config
	}

	vol := b.GetVolume(volType, contentType, snapVolName, srcDBVolConfig)

	// Load parent storage volume from database.
	parentDBVol, err := VolumeDBGet(b, inst.Project().Name, parentName, volType)
	if err != nil {
		return err
	}

	src, err := instance.LoadByProjectAndName(b.state, inst.Project().Name, parentName)
	if err != nil {
		return err
	}

	// If disk discovery fails, still check for an export before merging the root disk. The stop that deletes an ephemeral VM still counts it as running,
	// but its QEMU has ended and with it every export.
	qcow2Disks, lookupErr := b.qcow2BackupDevices(src, parentDBVol, cleanupDependencies)
	if (len(qcow2Disks) > 0 || lookupErr != nil) && !operationlock.Get(src.Project().Name, src.Name()).ProcessEnded() {
		unlockNBD, err := NBDOperationLock(src.Project().Name, src.Name(), 0)
		if err != nil {
			return ErrSnapshotNBD
		}

		defer unlockNBD()
	}

	parentVol := b.GetVolume(volType, contentType, parentStorageName, parentDBVol.Config)
	volExists, err := b.prepareSnapshotDeletion(b.instanceDisk(src, parentVol), vol, op)
	if err != nil {
		return err
	}

	if volExists {
		if parentDBVol.Config["block.type"] == drivers.BlockVolumeTypeQcow2 {
			rootDiskName, _, err := internalInstance.GetRootDiskDevice(inst.ExpandedDevices().CloneNative())
			if err != nil {
				return err
			}

			err = b.qcow2DeleteSnapshot(parentVol, vol, src.Project().Name, src, rootDiskName, op)
			if err != nil {
				return err
			}
		} else {
			err = b.driver.DeleteVolumeSnapshot(vol, op)
			if err != nil {
				return err
			}
		}
	} else if parentDBVol.Config["block.type"] == drivers.BlockVolumeTypeQcow2 && vol.IsVMBlock() {
		// An earlier deletion may have merged the snapshot already, but failed to unmount or delete its config.
		fsVol := vol.NewVMBlockFilesystemVolume()
		if linux.IsMountPoint(fsVol.MountPath()) {
			err = b.qcow2UnmountRunningSnapshot(vol, op)
			if err != nil {
				// Once unmounted, a retry no longer looks at the snapshot, so the reference the helper restored is dropped.
				if !linux.IsMountPoint(fsVol.MountPath()) {
					vol.MountRefCountDecrement()
				}

				return err
			}
		}

		parentFSVol := parentVol.NewVMBlockFilesystemVolume()

		// Hold the parent's config volume at its own path, so that a mount a stopped operation left there is used
		// rather than failing the deactivation; its release is best effort, as in MountWithSnapshotsTask.
		err = b.driver.MountVolume(parentFSVol, op)
		if err != nil {
			return err
		}

		err = drivers.Qcow2DeleteConfigSnapshot(parentFSVol, fsVol, op)
		_, _ = b.driver.UnmountVolume(parentFSVol, false, op)
		if err != nil {
			return err
		}
	}

	// Delete symlink if needed.
	err = b.removeInstanceSnapshotSymlinkIfUnused(inst.Type(), inst.Project().Name, inst.Name())
	if err != nil {
		return err
	}

	// Remove the snapshot volume record from the database if exists.
	if srcDBVol != nil {
		err = VolumeDBDelete(b, inst.Project().Name, inst.Name(), vol.Type())
		if err != nil {
			return err
		}
	}

	if !cleanupDependencies {
		return nil
	}

	err = src.ForEachDependentDiskType(func(dev deviceConfig.DeviceNamed) error {
		// Load the pool for the disk.
		diskPool, err := LoadByName(b.state, dev.Config["pool"])
		if err != nil {
			return fmt.Errorf("Failed loading storage pool: %w", err)
		}

		// Leave shared dependent snapshots to the instance's member when deleting a local root copy.
		if b.state.ServerClustered && src.Location() != b.state.ServerName && !b.driver.Info().Remote && diskPool.Driver().Info().Remote {
			return nil
		}

		storageProjectName, err := project.StorageVolumeProject(b.state.DB.Cluster, inst.Project().Name, db.StoragePoolVolumeTypeCustom)
		if err != nil {
			return err
		}

		volName, _ := internalInstance.SplitVolumeSource(dev.Config["source"])
		// A creation that ended before this disk's snapshot left no record of it, and has nothing to delete there.
		_, err = VolumeDBGet(diskPool, storageProjectName, fmt.Sprintf("%s/%s", volName, snapName), drivers.VolumeTypeCustom)
		if response.IsNotFoundError(err) {
			return nil
		}

		if err == nil {
			err = diskPool.DeleteCustomVolumeSnapshot(storageProjectName, fmt.Sprintf("%s/%s", volName, snapName), op)
		}

		if err != nil {
			return fmt.Errorf("Failed to delete snapshot for volume %q: %w", volName, err)
		}

		return nil
	})
	if err != nil {
		return err
	}

	return nil
}

// CanRestoreInstanceSnapshot checks whether an instance snapshot can be restored.
func (b *backend) CanRestoreInstanceSnapshot(inst instance.Instance, src instance.Instance) error {
	l := b.logger.AddContext(logger.Ctx{"project": inst.Project().Name, "instance": inst.Name(), "src": src.Name()})
	l.Debug("CanRestoreInstanceSnapshot started")
	defer l.Debug("CanRestoreInstanceSnapshot finished")

	reverter := revert.New()
	defer reverter.Fail()

	if inst.Type() != src.Type() {
		return errors.New("Instance types must match")
	}

	if inst.IsSnapshot() {
		return errors.New("Instance must not be snapshot")
	}

	if !src.IsSnapshot() {
		return errors.New("Source instance must be a snapshot")
	}

	snaps, err := inst.Snapshots()
	if err != nil {
		return err
	}

	if len(snaps) > 0 && snaps[len(snaps)-1].Name() != src.Name() && inst.HasDependentDisk() {
		return fmt.Errorf("Snapshot %q cannot be restored due to subsequent snapshot(s).", src.Name())
	}

	// Check we can convert the instance to the volume type needed.
	volType, err := InstanceTypeToVolumeType(inst.Type())
	if err != nil {
		return err
	}

	contentType := InstanceContentType(inst)

	// Load storage volume from database.
	dbVol, err := VolumeDBGet(b, inst.Project().Name, inst.Name(), volType)
	if err != nil {
		return err
	}

	// Generate the effective root device volume for instance.
	volStorageName := project.Instance(inst.Project().Name, inst.Name())
	vol := b.GetVolume(volType, contentType, volStorageName, dbVol.Config)

	_, snapshotName, isSnap := api.GetParentAndSnapshotName(src.Name())
	if !isSnap {
		return errors.New("Volume name must be a snapshot")
	}

	srcDBVol, err := VolumeDBGet(b, src.Project().Name, src.Name(), volType)
	if err != nil {
		return err
	}

	if dbVol.Config["block.type"] == drivers.BlockVolumeTypeQcow2 {
		snapVol := b.GetVolume(volType, contentType, project.Instance(inst.Project().Name, src.Name()), srcDBVol.Config)
		err = b.qcow2CanRestoreSnapshot(vol, snapVol, inst.Project().Name)
		if err != nil {
			_, ok := errors.AsType[drivers.ErrDeleteSnapshots](err)
			if ok {
				return nil
			}

			return err
		}

		return nil
	}

	err = b.driver.CanRestoreVolume(vol, snapshotName)
	if err != nil {
		_, ok := errors.AsType[drivers.ErrDeleteSnapshots](err)
		if ok {
			return nil
		}

		return err
	}

	reverter.Success()
	return nil
}

// RestoreInstanceSnapshot restores an instance snapshot.
func (b *backend) RestoreInstanceSnapshot(inst instance.Instance, src instance.Instance, op *operations.Operation) (err error) {
	l := b.logger.AddContext(logger.Ctx{"project": inst.Project().Name, "instance": inst.Name(), "src": src.Name()})
	l.Debug("RestoreInstanceSnapshot started")
	defer l.Debug("RestoreInstanceSnapshot finished")

	reverter := revert.New()
	defer reverter.Fail()

	if inst.Type() != src.Type() {
		return errors.New("Instance types must match")
	}

	if inst.IsSnapshot() {
		return errors.New("Instance must not be snapshot")
	}

	if !src.IsSnapshot() {
		return errors.New("Source instance must be a snapshot")
	}

	// Target instance must not be running.
	if inst.IsRunning() {
		return errors.New("Instance must not be running to restore")
	}

	snaps, err := inst.Snapshots()
	if err != nil {
		return err
	}

	if len(snaps) > 0 && snaps[len(snaps)-1].Name() != src.Name() && inst.HasDependentDisk() {
		return fmt.Errorf("Snapshot %q cannot be restored due to subsequent snapshot(s).", src.Name())
	}

	// Check we can convert the instance to the volume type needed.
	volType, err := InstanceTypeToVolumeType(inst.Type())
	if err != nil {
		return err
	}

	contentType := InstanceContentType(inst)

	// Load storage volume from database.
	dbVol, err := VolumeDBGet(b, inst.Project().Name, inst.Name(), volType)
	if err != nil {
		return err
	}

	// Generate the effective root device volume for instance.
	volStorageName := project.Instance(inst.Project().Name, inst.Name())
	vol := b.GetVolume(volType, contentType, volStorageName, dbVol.Config)
	err = b.applyInstanceRootDiskOverrides(inst, &vol)
	if err != nil {
		return err
	}

	_, snapshotName, isSnap := api.GetParentAndSnapshotName(src.Name())
	if !isSnap {
		return errors.New("Volume name must be a snapshot")
	}

	srcDBVol, err := VolumeDBGet(b, src.Project().Name, src.Name(), volType)
	if err != nil {
		return err
	}

	// Snapshot names can be backfilled, so match dependent volumes by pool and volume name.
	type dependentVolumeKey struct {
		pool   string
		volume string
	}

	snapshotVolumes := map[dependentVolumeKey]bool{}
	err = src.ForEachDependentDiskType(func(dev deviceConfig.DeviceNamed) error {
		volName, _ := internalInstance.SplitVolumeSource(dev.Config["source"])
		snapshotVolumes[dependentVolumeKey{pool: dev.Config["pool"], volume: volName}] = true

		return nil
	})
	if err != nil {
		return err
	}

	// Restore snapshot volume config if different.
	changedConfig, _ := b.detectChangedConfig(dbVol.Config, srcDBVol.Config)
	if len(changedConfig) != 0 || dbVol.Description != srcDBVol.Description {
		volDBType, err := VolumeTypeToDBType(volType)
		if err != nil {
			return err
		}

		err = b.state.DB.Cluster.Transaction(context.TODO(), func(ctx context.Context, tx *db.ClusterTx) error {
			return tx.UpdateStoragePoolVolume(ctx, inst.Project().Name, inst.Name(), volDBType, b.ID(), srcDBVol.Description, srcDBVol.Config)
		})
		if err != nil {
			return err
		}

		reverter.Add(func() {
			_ = b.state.DB.Cluster.Transaction(context.TODO(), func(ctx context.Context, tx *db.ClusterTx) error {
				return tx.UpdateStoragePoolVolume(ctx, inst.Project().Name, inst.Name(), volDBType, b.ID(), dbVol.Description, dbVol.Config)
			})
		})
	}

	err = inst.ForEachDependentDiskType(func(dev deviceConfig.DeviceNamed) error {
		volName, _ := internalInstance.SplitVolumeSource(dev.Config["source"])

		// Preserve current data when the volume is not dependent in the source snapshot.
		if !snapshotVolumes[dependentVolumeKey{pool: dev.Config["pool"], volume: volName}] {
			l.Info("Keeping current data for volume not dependent in snapshot", logger.Ctx{"pool": dev.Config["pool"], "volume": volName})
			return nil
		}

		// Load the pool for the disk.
		diskPool, err := LoadByName(b.state, dev.Config["pool"])
		if err != nil {
			return fmt.Errorf("Failed loading storage pool: %w", err)
		}

		storageProjectName, err := project.StorageVolumeProject(b.state.DB.Cluster, inst.Project().Name, db.StoragePoolVolumeTypeCustom)
		if err != nil {
			return err
		}

		// Backfilled snapshots capture attach-time data before dependent is enabled.
		snapshotVolName := drivers.GetSnapshotVolumeName(volName, snapshotName)
		snapshotVol, err := VolumeDBGet(diskPool, storageProjectName, snapshotVolName, drivers.VolumeTypeCustom)
		if err != nil {
			return err
		}

		if !util.IsTrue(snapshotVol.Config["dependent"]) {
			l.Info("Keeping current data for volume whose snapshot is not flagged dependent", logger.Ctx{"pool": dev.Config["pool"], "volume": volName, "snapshot": snapshotName})
			return nil
		}

		err = diskPool.RestoreCustomVolume(storageProjectName, volName, snapshotName, true, op)
		if err != nil {
			return err
		}

		return nil
	})
	if err != nil {
		return err
	}

	deleteSnapshots := func(snapshots []string, inst instance.Instance) error {
		// We need to delete some snapshots and try again.
		snaps, err := inst.Snapshots()
		if err != nil {
			return err
		}

		// Go through all the snapshots.
		for _, snap := range snaps {
			_, snapName, _ := api.GetParentAndSnapshotName(snap.Name())
			if !slices.Contains(snapshots, snapName) {
				continue
			}

			// Delete snapshot instance if listed in the error as one that needs removing.
			err := snap.Delete(true, true)
			if err != nil {
				return err
			}
		}

		return nil
	}

	// Strip unsafe symlinks from restored content, even on failure (a snapshot may hide them and restore can't be reverted).
	defer func() {
		stripErr := b.stripInstanceMetadata(inst, op)
		if err == nil {
			err = stripErr
		}
	}()

	if dbVol.Config["block.type"] == drivers.BlockVolumeTypeQcow2 {
		snapVol := b.GetVolume(volType, contentType, project.Instance(inst.Project().Name, src.Name()), srcDBVol.Config)
		err = b.qcow2RestoreSnapshot(vol, snapVol, inst.Project().Name, op)
		if err != nil {
			snapErr, ok := errors.AsType[drivers.ErrDeleteSnapshots](err)
			if ok {
				err = deleteSnapshots(snapErr.Snapshots, inst)
				if err != nil {
					return err
				}

				// Now try restoring again.
				err = b.qcow2RestoreSnapshot(vol, snapVol, inst.Project().Name, op)
				if err != nil {
					return err
				}

				reverter.Success()
				return nil
			}

			return err
		}

		reverter.Success()
		return nil
	}

	err = b.driver.RestoreVolume(vol, snapshotName, op)
	if err != nil {
		snapErr, ok := errors.AsType[drivers.ErrDeleteSnapshots](err)
		if ok {
			err = deleteSnapshots(snapErr.Snapshots, inst)
			if err != nil {
				return err
			}

			// Now try restoring again.
			err = b.driver.RestoreVolume(vol, snapshotName, op)
			if err != nil {
				return err
			}

			reverter.Success()
			return nil
		}

		return err
	}

	reverter.Success()
	return nil
}

// MountInstanceSnapshot mounts an instance snapshot. It is mounted as read only so that the
// snapshot cannot be modified.
func (b *backend) MountInstanceSnapshot(inst instance.Instance, op *operations.Operation) (*MountInfo, error) {
	l := b.logger.AddContext(logger.Ctx{"project": inst.Project().Name, "instance": inst.Name()})
	l.Debug("MountInstanceSnapshot started")
	defer l.Debug("MountInstanceSnapshot finished")

	if !inst.IsSnapshot() {
		return nil, errors.New("Instance must be a snapshot")
	}

	// Check we can convert the instance to the volume type needed.
	volType, err := InstanceTypeToVolumeType(inst.Type())
	if err != nil {
		return nil, err
	}

	// Load storage volume from database.
	dbVol, err := VolumeDBGet(b, inst.Project().Name, inst.Name(), volType)
	if err != nil {
		return nil, err
	}

	contentType := InstanceContentType(inst)

	// A snapshot without block.type inherits its parent's format.
	if contentType == drivers.ContentTypeBlock {
		dbVol.Config, err = snapshotBlockFormatConfig(b, inst.Project().Name, inst.Name(), volType, dbVol.Config)
		if err != nil {
			return nil, err
		}
	}

	// Generate the effective root device volume for instance.
	volStorageName := project.Instance(inst.Project().Name, inst.Name())
	vol := b.GetVolume(volType, contentType, volStorageName, dbVol.Config)
	err = b.applyInstanceRootDiskOverrides(inst, &vol)
	if err != nil {
		return nil, err
	}

	err = b.driver.MountVolumeSnapshot(vol, op)
	if err != nil {
		return nil, err
	}

	diskPath, err := b.getInstanceDisk(inst)
	if err != nil && !errors.Is(err, drivers.ErrNotSupported) {
		return nil, fmt.Errorf("Failed getting disk path: %w", err)
	}

	mountInfo := &MountInfo{
		DiskPath: diskPath,
		Qcow2:    drivers.IsQcow2Block(vol),
	}

	return mountInfo, nil
}

// UnmountInstanceSnapshot unmounts an instance snapshot.
func (b *backend) UnmountInstanceSnapshot(inst instance.Instance, op *operations.Operation) error {
	l := b.logger.AddContext(logger.Ctx{"project": inst.Project().Name, "instance": inst.Name()})
	l.Debug("UnmountInstanceSnapshot started")
	defer l.Debug("UnmountInstanceSnapshot finished")

	if !inst.IsSnapshot() {
		return errors.New("Instance must be a snapshot")
	}

	// Check we can convert the instance to the volume type needed.
	volType, err := InstanceTypeToVolumeType(inst.Type())
	if err != nil {
		return err
	}

	contentType := InstanceContentType(inst)

	// Load storage volume from database.
	dbVol, err := VolumeDBGet(b, inst.Project().Name, inst.Name(), volType)
	if err != nil {
		return err
	}

	// A snapshot without block.type inherits its parent's format.
	if contentType == drivers.ContentTypeBlock {
		dbVol.Config, err = snapshotBlockFormatConfig(b, inst.Project().Name, inst.Name(), volType, dbVol.Config)
		if err != nil {
			return err
		}
	}

	// Generate the effective root device volume for instance.
	volStorageName := project.Instance(inst.Project().Name, inst.Name())
	vol := b.GetVolume(volType, contentType, volStorageName, dbVol.Config)
	err = b.applyInstanceRootDiskOverrides(inst, &vol)
	if err != nil {
		return err
	}

	_, err = b.driver.UnmountVolumeSnapshot(vol, op)

	return err
}

// errImageCloneSourceAborted indicates that the cluster member creating the image volume gave up
// before its clone source became ready.
var errImageCloneSourceAborted = errors.New("Image volume creation was aborted on another cluster member")

// waitImageVolumeOnStorage blocks until the image volume being created by another cluster member
// appears on storage. It also returns successfully if the volume DB record disappears, indicating
// that the creating member gave up.
func (b *backend) waitImageVolumeOnStorage(imgVol drivers.Volume) error {
	ctx, cancel := context.WithTimeout(context.TODO(), 10*time.Minute)
	defer cancel()

	for {
		exists, err := b.driver.HasVolume(imgVol)
		if err != nil {
			return err
		}

		if exists {
			return nil
		}

		dbVol, err := VolumeDBGet(b, api.ProjectDefaultName, imgVol.Name(), drivers.VolumeTypeImage)
		if err != nil && !response.IsNotFoundError(err) {
			return err
		}

		if dbVol == nil {
			return nil
		}

		select {
		case <-time.After(1 * time.Second):
		case <-ctx.Done():
			return fmt.Errorf("Timed out waiting for image %q volume to appear on storage: %w", imgVol.Name(), ctx.Err())
		}
	}
}

// waitImageCloneSourceReady blocks until the optimized image volume's clone source is ready to be cloned from.
func (b *backend) waitImageCloneSourceReady(imgVol drivers.Volume) error {
	ctx, cancel := context.WithTimeout(context.TODO(), 10*time.Minute)
	defer cancel()

	for {
		// Only drivers that build a separate clone source (a protected readonly snapshot) after
		// unpacking are affected by this race and implement the readiness check. For all other drivers
		// the clone source is the image volume itself, so there is nothing to wait for.
		ready, err := b.driver.IsImageCloneSourceReady(imgVol)
		if err != nil {
			return err
		}

		if ready {
			return nil
		}

		// Detect creator abort/revert so we fail fast instead of blocking until the timeout: if
		// the base image volume or its cluster DB row has disappeared, the creating member gave up.
		exists, err := b.driver.HasVolume(imgVol)
		if err != nil {
			return err
		}

		dbVol, err := VolumeDBGet(b, api.ProjectDefaultName, imgVol.Name(), drivers.VolumeTypeImage)
		if err != nil && !response.IsNotFoundError(err) {
			return err
		}

		if !exists || dbVol == nil {
			return fmt.Errorf("Image %q clone source is unavailable: %w", imgVol.Name(), errImageCloneSourceAborted)
		}

		select {
		case <-time.After(1 * time.Second):
		case <-ctx.Done():
			return fmt.Errorf("Timed out waiting for image %q clone source to become ready: %w", imgVol.Name(), ctx.Err())
		}
	}
}

// EnsureImage creates an optimized volume of the image if supported by the storage pool driver and the volume
// doesn't already exist. If the volume already exists then it is checked to ensure it matches the pools current
// volume settings ("volume.size" and "block.filesystem" if applicable). If not the optimized volume is removed
// and regenerated to apply the pool's current volume settings.
// The image properties are taken from the image record of the project using the image.
func (b *backend) EnsureImage(projectName string, fingerprint string, op *operations.Operation) error {
	return b.ensureImageVolume(projectName, fingerprint, nil, op)
}

// ensureImageVolume is EnsureImage, bounding the unpack of a new image volume by instVol's size if supplied.
func (b *backend) ensureImageVolume(projectName string, fingerprint string, instVol *drivers.Volume, op *operations.Operation) error {
	l := b.logger.AddContext(logger.Ctx{"project": projectName, "fingerprint": fingerprint})
	l.Debug("EnsureImage started")
	defer l.Debug("EnsureImage finished")

	err := b.isStatusReady()
	if err != nil {
		return err
	}

	if !b.driver.Info().OptimizedImages {
		return nil // Nothing to do for drivers that don't support optimized images volumes.
	}

	// We need to lock this operation to ensure that the image is not being created multiple times.
	// Uses a lock name of "EnsureImage_<fingerprint>" to avoid deadlocking with CreateVolume below that also
	// establishes a lock on the volume type & name if it needs to mount the volume before filling.
	unlock, err := locking.Lock(context.TODO(), drivers.OperationLockName("EnsureImage", b.name, drivers.VolumeTypeImage, "", fingerprint))
	if err != nil {
		return err
	}

	defer unlock()

	// Retry when a concurrent creation on another cluster member was detected and waited out.
	for range 5 {
		retry, err := b.ensureImage(l, projectName, fingerprint, instVol, op)
		if err != nil {
			return err
		}

		if !retry {
			return nil
		}
	}

	return fmt.Errorf("Timed out waiting for image %q volume creation on another cluster member", fingerprint)
}

// ensureImage performs a single EnsureImage attempt. It returns true when a concurrent image
// volume creation by another cluster member was detected and waited out, meaning the attempt
// should be retried.
func (b *backend) ensureImage(l logger.Logger, projectName string, fingerprint string, instVol *drivers.Volume, op *operations.Operation) (bool, error) {
	var image *api.Image

	err := b.state.DB.Cluster.Transaction(context.TODO(), func(ctx context.Context, tx *db.ClusterTx) error {
		var err error

		// Load image info from database (image properties are per-project).
		image, err = imageGetForProject(ctx, tx, projectName, fingerprint)

		return err
	})
	if err != nil {
		return false, err
	}

	// Derive content type from image type. Image types are not the same as instance types, so don't use
	// instance type constants for comparison.
	contentType := drivers.ContentTypeFS

	if image.Type == "virtual-machine" {
		contentType = drivers.ContentTypeBlock
	}

	// Try and load any existing volume config on this storage pool so we can compare filesystems if needed.
	imgDBVol, err := VolumeDBGet(b, api.ProjectDefaultName, fingerprint, drivers.VolumeTypeImage)
	if err != nil && !response.IsNotFoundError(err) {
		return false, err
	}

	// Create the new image volume. No config for an image volume so set to nil.
	// Pool config values will be read by the underlying driver if needed.
	imgVol := b.GetVolume(drivers.VolumeTypeImage, contentType, fingerprint, nil)

	// If an existing DB row was found, check if filesystem is the same as the current pool's filesystem.
	// If not we need to delete the existing cached image volume and re-create using new filesystem.
	// We need to do this for VM block images too, as they create a filesystem based config volume too.
	if imgDBVol != nil {
		// Generate a temporary volume instance that represents how a new volume using pool defaults would
		// be configured.
		tmpImgVol := imgVol.Clone()
		err := b.Driver().FillVolumeConfig(tmpImgVol)
		if err != nil {
			return false, err
		}

		// Add existing image volume's config to imgVol.
		imgVol = b.GetVolume(drivers.VolumeTypeImage, contentType, fingerprint, imgDBVol.Config)

		// Check if the volume's block backed mode differs from the pool's current setting for new volumes.
		blockModeChanged := tmpImgVol.IsBlockBacked() != imgVol.IsBlockBacked()

		// Check if the volume is block backed and its filesystem is different from the pool's current
		// setting for new volumes.
		blockFSChanged := imgVol.IsBlockBacked() && imgVol.Config()["block.filesystem"] != tmpImgVol.Config()["block.filesystem"]

		// If the existing image volume no longer matches the pool's settings for new volumes then we need
		// to delete and re-create it.
		if blockModeChanged || blockFSChanged {
			if blockModeChanged {
				l.Debug("Block mode has changed, regenerating image volume")
			} else {
				l.Debug("Block volume filesystem of pool has changed since cached image volume created, regenerating image volume")
			}

			err = b.DeleteImage(fingerprint, op)
			if err != nil {
				return false, err
			}

			// Reset img volume variables as we just deleted the old one.
			imgDBVol = nil
			imgVol = b.GetVolume(drivers.VolumeTypeImage, contentType, fingerprint, nil)
		}
	}

	// Check if we already have a suitable volume on storage device.
	volExists, err := b.driver.HasVolume(imgVol)
	if err != nil {
		return false, err
	}

	if volExists {
		if imgDBVol != nil {
			// The image volume (and its cluster DB row) can become visible to other cluster
			// members on a shared pool before the creating member has finished unpacking and
			// preparing the clone source (e.g. a protected readonly snapshot). Wait for the clone
			// source to be ready before inspecting/resizing or returning, so we neither race the
			// in-progress creation nor return a volume that cannot yet be cloned from.
			if b.driver.Info().Remote {
				err = b.waitImageCloneSourceReady(imgVol)
				if err != nil {
					// If the creating member gave up, retry from scratch.
					if errors.Is(err, errImageCloneSourceAborted) {
						return true, nil
					}

					return false, err
				}
			}

			// Work out what size the image volume should be as if we were creating from scratch.
			// This takes into account the existing volume's "volatile.rootfs.size" setting if set so
			// as to avoid trying to shrink a larger image volume back to the default size when it is
			// allowed to be larger than the default as the pool doesn't specify a volume.size.
			l.Debug("Checking image volume size")
			newVolSize, err := imgVol.ConfigSizeFromSource(imgVol)
			if err != nil {
				return false, err
			}

			imgVol.SetConfigSize(newVolSize)
			hinted := b.applyImageSizeHint(l, imgVol, image)

			// Try applying the current size policy to the existing volume. If it is the same the
			// driver should make no changes, and if not then attempt to resize it to the new policy.
			l.Debug("Setting image volume size", logger.Ctx{"size": imgVol.ConfigSize()})
			err = b.driver.SetVolumeQuota(imgVol, imgVol.ConfigSize(), false, op)
			if errors.Is(err, drivers.ErrCannotBeShrunk) || errors.Is(err, drivers.ErrNotSupported) || (err != nil && hinted) {
				// If the existing image volume can't be resized to the new size, regenerate it.
				l.Debug("Cached image volume cannot be resized to the current size policy, regenerating image volume", logger.Ctx{"err": err})
				err = b.DeleteImage(fingerprint, op)
				if err != nil {
					return false, err
				}

				// Reset img volume variables as we just deleted the old one.
				imgDBVol = nil
				imgVol = b.GetVolume(drivers.VolumeTypeImage, contentType, fingerprint, nil)
			} else if err != nil {
				return false, err
			} else {
				// We already have a valid volume at the correct size, just return.
				return false, nil
			}
		} else {
			// The DB record is committed before the volume is created on storage, so re-check
			// the record in case another cluster member just started creating this volume.
			imgDBVol, err = VolumeDBGet(b, api.ProjectDefaultName, fingerprint, drivers.VolumeTypeImage)
			if err != nil && !response.IsNotFoundError(err) {
				return false, err
			}

			if imgDBVol != nil {
				return true, nil
			}

			// We have an unrecorded on-disk volume, assume it's a partial unpack and delete it.
			// This can occur if Incus process exits unexpectedly during an image unpack or if the
			// storage pool has been recovered (which would not recreate the image volume DB records).
			l.Warn("Deleting leftover/partially unpacked image volume")
			err = b.driver.DeleteVolume(imgVol, op)
			if err != nil {
				return false, fmt.Errorf("Failed deleting leftover/partially unpacked image volume: %w", err)
			}
		}
	}

	volFiller := drivers.VolumeFiller{
		Fingerprint: fingerprint,
		Fill:        b.imageFiller(fingerprint, op),
	}

	reverter := revert.New()
	defer reverter.Fail()

	// Validate config and create database entry for new storage volume.
	err = VolumeDBCreate(b, api.ProjectDefaultName, fingerprint, "", drivers.VolumeTypeImage, false, imgVol.Config(), time.Now().UTC(), time.Time{}, contentType, false, false)
	if err != nil {
		// Another cluster member is creating the same image volume. Wait for its volume to
		// show up on storage (or for it to give up) and retry.
		if b.driver.Info().Remote && api.StatusErrorCheck(err, http.StatusConflict) {
			l.Debug("Image volume record created by another cluster member, waiting for the volume")
			err = b.waitImageVolumeOnStorage(imgVol)
			if err != nil {
				return false, err
			}

			return true, nil
		}

		return false, err
	}

	reverter.Add(func() { _ = VolumeDBDelete(b, api.ProjectDefaultName, fingerprint, drivers.VolumeTypeImage) })

	// Record new volume with authorizer.
	var location string
	if b.state.ServerClustered && !b.Driver().Info().Remote {
		location = b.state.ServerName
	}

	// Record new volume with authorizer.
	err = b.state.Authorizer.AddStoragePoolVolume(b.state.ShutdownCtx, api.ProjectDefaultName, b.Name(), drivers.VolumeTypeImage.Singular(), fingerprint, location)
	if err != nil {
		logger.Error("Failed to add storage volume to authorizer", logger.Ctx{"name": fingerprint, "type": drivers.VolumeTypeImage, "pool": b.Name(), "project": api.ProjectDefaultName, "error": err})
	}

	reverter.Add(func() {
		_ = b.state.Authorizer.DeleteStoragePoolVolume(b.state.ShutdownCtx, api.ProjectDefaultName, b.Name(), drivers.VolumeTypeImage.Singular(), fingerprint, location)
	})

	// Apply the image's size hint, it isn't stored so it's re-evaluated each time the image volume is used.
	newImgVol := imgVol.Clone()
	hinted := b.applyImageSizeHint(l, newImgVol, image)

	// Size a VM image volume from the image up front so the driver creates it at its final size.
	if contentType == drivers.ContentTypeBlock {
		err = b.applyImageVirtualSize(l, newImgVol, fingerprint)
		if err != nil {
			return false, err
		}
	}

	err = b.driver.CreateVolume(newImgVol, &volFiller, op)
	if err != nil {
		if hinted {
			return false, fmt.Errorf("Failed creating image volume using volume.size_hint %q: %w", image.Properties["volume.size_hint"], err)
		}

		return false, err
	}

	reverter.Add(func() { _ = b.driver.DeleteVolume(imgVol, op) })

	// If the volume filler has recorded the size of the unpacked volume, then store this in the image DB row.
	if volFiller.Size != 0 {
		imgVol.Config()["volatile.rootfs.size"] = fmt.Sprintf("%d", volFiller.Size)

		err = b.state.DB.Cluster.Transaction(context.TODO(), func(ctx context.Context, tx *db.ClusterTx) error {
			return tx.UpdateStoragePoolVolume(ctx, api.ProjectDefaultName, fingerprint, db.StoragePoolVolumeTypeImage, b.id, "", imgVol.Config())
		})
		if err != nil {
			return false, err
		}
	}

	reverter.Success()
	return false, nil
}

// imageGetForProject returns the project's record of the image, falling back to another project's without its properties.
func imageGetForProject(ctx context.Context, tx *db.ClusterTx, projectName string, fingerprint string) (*api.Image, error) {
	_, image, err := tx.GetImage(ctx, fingerprint, cluster.ImageFilter{Project: &projectName})
	if err == nil {
		return image, nil
	}

	if !response.IsNotFoundError(err) {
		return nil, err
	}

	_, image, err = tx.GetImageFromAnyProject(ctx, fingerprint)
	if err != nil {
		return nil, err
	}

	// Don't apply another project's image properties.
	image.Properties = nil

	return image, nil
}

// applyImageSizeHint applies the image's size hint to an image volume.
// Returns true if the volume's size was changed.
func (b *backend) applyImageSizeHint(l logger.Logger, imgVol drivers.Volume, image *api.Image) bool {
	// gendoc:generate(entity=image, group=volume, key=volume.size_hint)
	// Size of the cached image volume. For a container image on a block backed storage pool, it is used
	// when it is smaller than the pool's `volume.size` (or the default size). For a virtual machine image,
	// it is used when it is larger than that size, so the volume doesn't need a resize after unpacking.
	// It is ignored if invalid or smaller than the image file, and doesn't affect instance volume sizes.
	// ---
	//  type: string
	//  shortdesc: Size of the cached image volume
	size, err := imgVol.ConfigSizeFromHint(image.Properties["volume.size_hint"], image.Size)
	if err != nil {
		l.Warn("Ignoring invalid image size hint", logger.Ctx{"err": err})
		return false
	}

	if size == imgVol.ConfigSize() {
		return false
	}

	l.Debug("Using image size hint for image volume", logger.Ctx{"size": size})
	imgVol.SetConfigSize(size)

	return true
}

// applyImageVirtualSize sizes a VM image volume to hold the image's virtual size.
func (b *backend) applyImageVirtualSize(l logger.Logger, imgVol drivers.Volume, fingerprint string) error {
	// A unified image has to be unpacked before its qcow2 can be read, so only split images are sized up front.
	imgPath := internalUtil.VarPath("images", fingerprint) + ".rootfs"
	if !util.PathExists(imgPath) {
		return nil
	}

	virtualSize, err := ImageVirtualSize(b.state.OS, imgPath)
	if err != nil {
		return err
	}

	srcVol := drivers.NewVolume(nil, "", drivers.VolumeTypeImage, drivers.ContentTypeBlock, "", map[string]string{"volatile.rootfs.size": fmt.Sprintf("%d", virtualSize)}, nil)

	size, err := imgVol.ConfigSizeFromSource(srcVol)
	if err != nil {
		return err
	}

	if size == imgVol.ConfigSize() {
		return nil
	}

	l.Debug("Using image virtual size for image volume", logger.Ctx{"size": size})
	imgVol.SetConfigSize(size)

	return nil
}

// shouldUseOptimizedImage determines if an optimized image should be used based on the provided volume config.
// It returns true if the volume config aligns with the pool's default configuration, and an optimized image does
// not exist or also matches the pool's default configuration.
func (b *backend) shouldUseOptimizedImage(fingerprint string, contentType drivers.ContentType, volConfig map[string]string, op *operations.Operation) (bool, error) {
	canOptimizeImage := b.driver.Info().OptimizedImages

	// If the volume config is empty, the default pool configuration is used, making the driver's support
	// for optimized images the determining factor. However, an optimized image cannot be utilized if the
	// driver lacks support for it.
	if !canOptimizeImage || len(volConfig) == 0 {
		return canOptimizeImage, nil
	}

	// Create the image volume with the provided volume config.
	newImgVol := b.GetVolume(drivers.VolumeTypeImage, contentType, fingerprint, volConfig)
	err := b.Driver().FillVolumeConfig(newImgVol)
	if err != nil {
		return false, err
	}

	// Create the image volume with pool's default settings.
	poolDefaultImgVol := b.GetVolume(drivers.VolumeTypeImage, contentType, fingerprint, nil)
	err = b.Driver().FillVolumeConfig(poolDefaultImgVol)
	if err != nil {
		return false, err
	}

	// If the new volume's config doesn't match the pool's default configuration, don't use an optimized image.
	if !volumeConfigsMatch(newImgVol, poolDefaultImgVol) {
		return false, nil
	}

	// Load existing optimized image, if it exists.
	imgDBVol, err := VolumeDBGet(b, api.ProjectDefaultName, fingerprint, drivers.VolumeTypeImage)
	if err != nil && !response.IsNotFoundError(err) {
		return false, err
	}

	if imgDBVol != nil {
		// Ensure existing optimized image's config matches the pool's default configuration.
		imgVol := b.GetVolume(drivers.VolumeTypeImage, contentType, fingerprint, imgDBVol.Config)
		if !volumeConfigsMatch(newImgVol, imgVol) {
			return false, nil
		}
	}

	return true, nil
}

// volumeConfigsMatch checks if the block-backed modes of two volumes match, and if they are block-backed, ensures
// their filesystem configurations are also identical.
func volumeConfigsMatch(vol1, vol2 drivers.Volume) bool {
	blockModeChanged := vol1.IsBlockBacked() != vol2.IsBlockBacked()
	blockFSChanged := vol1.IsBlockBacked() && vol1.Config()["block.filesystem"] != vol2.Config()["block.filesystem"]

	// TODO: Temporary workaround for zfs.blocksize issue:
	// When zfs.blocksize changes, a new optimized image isn't generated. This ensures we don't use an
	// optimized image if initial.zfs.blocksize differs from the default pool settings.
	//
	// Note: If initial.zfs.blocksize is set to 8KiB and volume.zfs.blocksize is unset (defaults to 8KiB),
	// they're considered unequal ("" != "8KiB"), preventing the use of a matching optimized image.
	blockSizeChanged := vol1.IsBlockBacked() && vol1.Config()["zfs.blocksize"] != vol2.Config()["zfs.blocksize"]

	// btrfs.compression sets the volume's compression and nodatacow state at creation time, which an
	// optimized image snapshot would not carry over.
	compressionChanged := vol1.Config()["btrfs.compression"] != vol2.Config()["btrfs.compression"]

	return !blockModeChanged && !blockFSChanged && !blockSizeChanged && !compressionChanged
}

// DeleteImage removes an image from the database and underlying storage device if needed.
func (b *backend) DeleteImage(fingerprint string, op *operations.Operation) error {
	l := b.logger.AddContext(logger.Ctx{"fingerprint": fingerprint})
	l.Debug("DeleteImage started")
	defer l.Debug("DeleteImage finished")

	// We need to lock this operation to ensure that the image is not being deleted multiple times.
	unlock, err := locking.Lock(context.TODO(), drivers.OperationLockName("DeleteImage", b.name, drivers.VolumeTypeImage, "", fingerprint))
	if err != nil {
		return err
	}

	defer unlock()

	// Load the storage volume in order to get the volume config which is needed for some drivers.
	imgDBVol, err := VolumeDBGet(b, api.ProjectDefaultName, fingerprint, drivers.VolumeTypeImage)
	if err != nil {
		return err
	}

	// Get the content type.
	dbContentType, err := VolumeContentTypeNameToContentType(imgDBVol.ContentType)
	if err != nil {
		return err
	}

	contentType, err := VolumeDBContentTypeToContentType(dbContentType)
	if err != nil {
		return err
	}

	vol := b.GetVolume(drivers.VolumeTypeImage, contentType, fingerprint, imgDBVol.Config)

	volExists, err := b.driver.HasVolume(vol)
	if err != nil {
		return err
	}

	if volExists {
		err = b.driver.DeleteVolume(vol, op)
		if err != nil {
			return err
		}
	}

	err = VolumeDBDelete(b, api.ProjectDefaultName, fingerprint, vol.Type())
	if err != nil {
		return err
	}

	// Record volume deletion with authorizer.
	var location string
	if b.state.ServerClustered && !b.Driver().Info().Remote {
		location = b.state.ServerName
	}

	err = b.state.Authorizer.DeleteStoragePoolVolume(b.state.ShutdownCtx, api.ProjectDefaultName, b.Name(), vol.Type().Singular(), fingerprint, location)
	if err != nil {
		logger.Error("Failed to remove storage volume from authorizer", logger.Ctx{"name": fingerprint, "type": vol.Type(), "pool": b.Name(), "project": api.ProjectDefaultName, "error": err})
	}

	b.state.Events.SendLifecycle(api.ProjectDefaultName, lifecycle.StorageVolumeDeleted.Event(vol, string(vol.Type()), api.ProjectDefaultName, op, nil))

	return nil
}

// updateVolumeDescriptionOnly is a helper function used when handling update requests for volumes
// that only allow their descriptions to be updated. If any config supplied differs from the
// current volume's config then an error is returned.
func (b *backend) updateVolumeDescriptionOnly(projectName string, volName string, volType drivers.VolumeType, newDesc string, newConfig map[string]string, op *operations.Operation) error {
	volDBType, err := VolumeTypeToDBType(volType)
	if err != nil {
		return err
	}

	// Get current config to compare what has changed.
	curVol, err := VolumeDBGet(b, projectName, volName, volType)
	if err != nil {
		return err
	}

	if newConfig != nil {
		changedConfig, _ := b.detectChangedConfig(curVol.Config, newConfig)
		if len(changedConfig) != 0 {
			return errors.New("Volume config is not editable")
		}
	}

	// Update the database if description changed. Use current config.
	if newDesc != curVol.Description {
		err = b.state.DB.Cluster.Transaction(context.TODO(), func(ctx context.Context, tx *db.ClusterTx) error {
			return tx.UpdateStoragePoolVolume(ctx, projectName, volName, volDBType, b.ID(), newDesc, curVol.Config)
		})
		if err != nil {
			return err
		}
	}

	// Get content type.
	dbContentType, err := VolumeContentTypeNameToContentType(curVol.ContentType)
	if err != nil {
		return err
	}

	contentType, err := VolumeDBContentTypeToContentType(dbContentType)
	if err != nil {
		return err
	}

	// Validate config.
	vol := b.GetVolume(drivers.VolumeType(curVol.Type), contentType, volName, newConfig)

	if !vol.IsSnapshot() {
		b.state.Events.SendLifecycle(projectName, lifecycle.StorageVolumeUpdated.Event(vol, string(vol.Type()), projectName, op, nil))
	} else {
		b.state.Events.SendLifecycle(projectName, lifecycle.StorageVolumeSnapshotUpdated.Event(vol, string(vol.Type()), projectName, op, nil))
	}

	return nil
}

// UpdateImage updates image config.
func (b *backend) UpdateImage(fingerprint, newDesc string, newConfig map[string]string, op *operations.Operation) error {
	l := b.logger.AddContext(logger.Ctx{"fingerprint": fingerprint, "newDesc": newDesc, "newConfig": newConfig})
	l.Debug("UpdateImage started")
	defer l.Debug("UpdateImage finished")

	return b.updateVolumeDescriptionOnly(api.ProjectDefaultName, fingerprint, drivers.VolumeTypeImage, newDesc, newConfig, op)
}

// CreateBucket creates an object bucket.
func (b *backend) CreateBucket(projectName string, bucket api.StorageBucketsPost, op *operations.Operation) error {
	l := b.logger.AddContext(logger.Ctx{"project": projectName, "bucketName": bucket.Name, "desc": bucket.Description, "config": bucket.Config})
	l.Debug("CreateBucket started")
	defer l.Debug("CreateBucket finished")

	err := b.isStatusReady()
	if err != nil {
		return err
	}

	if !b.Driver().Info().Buckets {
		return errors.New("Storage pool does not support buckets")
	}

	// Validate config and create database entry for new storage bucket.
	reverter := revert.New()
	defer reverter.Fail()

	memberSpecific := !b.Driver().Info().Remote // Member specific if storage pool isn't remote.

	bucketID, err := BucketDBCreate(context.TODO(), b, projectName, memberSpecific, &bucket)
	if err != nil {
		return err
	}

	reverter.Add(func() { _ = BucketDBDelete(context.TODO(), b, bucketID) })

	bucketVolName := project.StorageVolume(projectName, bucket.Name)
	bucketVol := b.GetVolume(drivers.VolumeTypeBucket, drivers.ContentTypeFS, bucketVolName, bucket.Config)

	// Create the bucket on the storage device.
	if memberSpecific {
		// Handle common implementation for local storage drivers.
		err := b.driver.CreateVolume(bucketVol, nil, op)
		if err != nil {
			return err
		}

		reverter.Add(func() { _ = b.driver.DeleteVolume(bucketVol, op) })

		// Initialise the on-disk layout for the in-process S3 handler.
		err = b.initLocalBucketLayout(projectName, bucket.Name, op)
		if err != nil {
			return fmt.Errorf("Failed initialising bucket on storage: %w", err)
		}
	} else {
		// Handle per-driver implementation for remote storage drivers.
		err = b.driver.CreateBucket(bucketVol, op)
		if err != nil {
			return err
		}
	}

	reverter.Success()

	// Record new bucket with authorizer.
	err = b.state.Authorizer.AddStorageBucket(b.state.ShutdownCtx, projectName, b.Name(), bucket.Name, AuthorizationLocation(b.state, b))
	if err != nil {
		logger.Error("Failed to add storage bucket to authorizer", logger.Ctx{"name": bucket.Name, "pool": b.Name(), "project": projectName, "error": err})
	}

	return nil
}

func generateLocalBucketKey(accessKey, secretKey string) (*drivers.S3Credentials, error) {
	const accessKeyAlphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"
	const secretKeyAlphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/"

	randomString := func(alphabet string, n int) (string, error) {
		out := make([]byte, n)
		maxChar := big.NewInt(int64(len(alphabet)))

		for i := range out {
			idx, err := rand.Int(rand.Reader, maxChar)
			if err != nil {
				return "", err
			}

			out[i] = alphabet[idx.Int64()]
		}

		return string(out), nil
	}

	if accessKey == "" {
		key, err := randomString(accessKeyAlphabet, 20)
		if err != nil {
			return nil, fmt.Errorf("Failed generating access key: %w", err)
		}

		accessKey = key
	}

	if secretKey == "" {
		key, err := randomString(secretKeyAlphabet, 40)
		if err != nil {
			return nil, fmt.Errorf("Failed generating secret key: %w", err)
		}

		secretKey = key
	}

	return &drivers.S3Credentials{AccessKey: accessKey, SecretKey: secretKey}, nil
}

// initLocalBucketLayout mounts the bucket volume and ensures the data/
// directory exists so that the in-process S3 handler can serve writes
// against it.
func (b *backend) initLocalBucketLayout(projectName, bucketName string, op *operations.Operation) error {
	mountPath, unmount, err := b.MountLocalBucket(projectName, bucketName, op)
	if err != nil {
		return err
	}

	defer logger.WarnOnError(unmount, "Failed to unmount bucket")

	return os.MkdirAll(filepath.Join(mountPath, "data"), 0o700)
}

// UpdateBucket updates an object bucket.
func (b *backend) UpdateBucket(projectName string, bucketName string, bucket api.StorageBucketPut, op *operations.Operation) error {
	l := b.logger.AddContext(logger.Ctx{"project": projectName, "bucketName": bucketName, "desc": bucket.Description, "config": bucket.Config})
	l.Debug("UpdateBucket started")
	defer l.Debug("UpdateBucket finished")

	err := b.isStatusReady()
	if err != nil {
		return err
	}

	if !b.Driver().Info().Buckets {
		return errors.New("Storage pool does not support buckets")
	}

	memberSpecific := !b.Driver().Info().Remote // Member specific if storage pool isn't remote.

	// Get current config to compare what has changed.
	var curBucket *db.StorageBucket
	err = b.state.DB.Cluster.Transaction(context.TODO(), func(ctx context.Context, tx *db.ClusterTx) error {
		curBucket, err = tx.GetStoragePoolBucket(ctx, b.id, projectName, memberSpecific, bucketName)
		return err
	})
	if err != nil {
		return err
	}

	bucketVolName := project.StorageVolume(projectName, curBucket.Name)

	curBucketVol := b.GetVolume(drivers.VolumeTypeBucket, drivers.ContentTypeFS, bucketVolName, curBucket.Config)

	// Validate config.
	newBucketVol := b.GetVolume(drivers.VolumeTypeBucket, drivers.ContentTypeFS, bucketVolName, bucket.Config)

	err = b.driver.ValidateBucket(newBucketVol)
	if err != nil {
		return err
	}

	err = b.driver.ValidateVolume(newBucketVol, false)
	if err != nil {
		return err
	}

	curBucketEtagHash, err := localUtil.EtagHash(curBucket.Etag())
	if err != nil {
		return err
	}

	newBucket := api.StorageBucket{
		Name:             curBucket.Name,
		StorageBucketPut: bucket,
	}

	newBucketEtagHash, err := localUtil.EtagHash(newBucket.Etag())
	if err != nil {
		return err
	}

	if curBucketEtagHash == newBucketEtagHash {
		return nil // Nothing has changed.
	}

	changedConfig, userOnly := b.detectChangedConfig(curBucket.Config, bucket.Config)
	if len(changedConfig) > 0 && !userOnly {
		if memberSpecific {
			err = b.driver.UpdateVolume(curBucketVol, changedConfig)
			if err != nil {
				return err
			}
		} else {
			// Handle per-driver implementation for remote storage drivers.
			err = b.driver.UpdateBucket(curBucketVol, changedConfig)
			if err != nil {
				return err
			}
		}
	}

	err = b.state.DB.Cluster.Transaction(context.TODO(), func(ctx context.Context, tx *db.ClusterTx) error {
		// Update the database record.
		return tx.UpdateStoragePoolBucket(ctx, b.id, curBucket.ID, &bucket)
	})
	if err != nil {
		return err
	}

	return nil
}

// DeleteBucket deletes an object bucket.
func (b *backend) DeleteBucket(projectName string, bucketName string, op *operations.Operation) error {
	l := b.logger.AddContext(logger.Ctx{"project": projectName, "bucketName": bucketName})
	l.Debug("DeleteBucket started")
	defer l.Debug("DeleteBucket finished")

	err := b.isStatusReady()
	if err != nil {
		return err
	}

	if !b.Driver().Info().Buckets {
		return errors.New("Storage pool does not support buckets")
	}

	memberSpecific := !b.Driver().Info().Remote // Member specific if storage pool isn't remote.

	var bucket *db.StorageBucket
	var backups []db.StoragePoolBucketBackup
	err = b.state.DB.Cluster.Transaction(context.TODO(), func(ctx context.Context, tx *db.ClusterTx) error {
		bucket, err = tx.GetStoragePoolBucket(ctx, b.id, projectName, memberSpecific, bucketName)
		if err != nil {
			return err
		}

		backups, err = tx.GetStoragePoolBucketBackups(ctx, bucket.ID)

		return err
	})
	if err != nil {
		return err
	}

	// Delete the bucket's stored backups before deleting its storage.
	backupPath := func(name string) string {
		return internalUtil.VarPath("backups", "buckets", b.name, project.StorageBucket(projectName, name))
	}

	names := make([]string, 0, len(backups))
	for _, backupRow := range backups {
		names = append(names, backupRow.Name)
	}

	holders, err := b.backupFileHolders(names, backupPath, func(name string) string {
		_, backupName, _ := api.GetParentAndSnapshotName(name)
		return api.NewURL().Path(version.APIVersion, "storage-pools", b.name, "buckets", bucket.Name, "backups", backupName).Project(projectName).String()
	})
	if err != nil {
		return err
	}

	for _, backupRow := range backups {
		holder := holders[backupRow.Name]
		if holder != nil {
			_, backupName, _ := api.GetParentAndSnapshotName(backupRow.Name)
			op, err := holder.UseProject(projectName).DeleteStoragePoolBucketBackup(b.name, bucket.Name, backupName)
			err = b.handOffBackup(backupRow.Name, holder, op, err, true)
			if err != nil {
				return err
			}

			continue
		}

		// A backup whose file is not here is left to the bucket's record delete.
		if !util.PathExists(backupPath(backupRow.Name)) {
			continue
		}

		err = backup.NewBucketBackup(b.state, projectName, b.name, bucket.Name, backupRow.ID, backupRow.Name, backupRow.CreationDate, backupRow.ExpiryDate).Delete()
		if err != nil {
			return err
		}
	}

	err = os.RemoveAll(backupPath(bucket.Name))
	if err != nil {
		return err
	}

	bucketVolName := project.StorageVolume(projectName, bucket.Name)
	bucketVol := b.GetVolume(drivers.VolumeTypeBucket, drivers.ContentTypeFS, bucketVolName, bucket.Config)

	if memberSpecific {
		// Handle common implementation for local storage drivers.
		vol := b.GetVolume(drivers.VolumeTypeBucket, drivers.ContentTypeFS, bucketVolName, nil)
		err = b.driver.DeleteVolume(vol, op)
		if err != nil {
			return err
		}
	} else {
		// Handle per-driver implementation for remote storage drivers.
		err = b.driver.DeleteBucket(bucketVol, op)
		if err != nil {
			return err
		}
	}

	err = BucketDBDelete(context.TODO(), b, bucket.ID)
	if err != nil {
		return err
	}

	// Record bucket deletion with authorizer.
	err = b.state.Authorizer.DeleteStorageBucket(b.state.ShutdownCtx, projectName, b.Name(), bucketName, AuthorizationLocation(b.state, b))
	if err != nil {
		logger.Error("Failed to remove storage bucket from authorizer", logger.Ctx{"name": bucketName, "pool": b.Name(), "project": projectName, "error": err})
	}

	return nil
}

// ImportBucket takes an existing bucket on the storage backend and ensures that the DB records
// are restored as needed to make it operational with Incus.
// Used during the recovery import stage.
func (b *backend) ImportBucket(projectName string, poolVol *backupConfig.Config, op *operations.Operation) (revert.Hook, error) {
	if poolVol.Bucket == nil {
		return nil, errors.New("Invalid pool bucket config supplied")
	}

	l := b.logger.AddContext(logger.Ctx{"project": projectName, "bucketName": poolVol.Bucket.Name})
	l.Debug("ImportBucket started")
	defer l.Debug("ImportBucket finished")

	reverter := revert.New()
	defer reverter.Fail()

	// Copy bucket config from backup file if present (so BucketDBCreate can safely modify the copy if needed).
	bucketConfig := util.CloneMap(poolVol.Bucket.Config)

	bucket := &api.StorageBucketsPost{
		Name:             poolVol.Bucket.Name,
		StorageBucketPut: poolVol.Bucket.StorageBucketPut,
	}

	// Validate config and create database entry for restored bucket.
	bucketID, err := BucketDBCreate(b.state.ShutdownCtx, b, projectName, true, bucket)
	if err != nil {
		return nil, err
	}

	reverter.Add(func() { _ = BucketDBDelete(b.state.ShutdownCtx, b, bucketID) })

	// Get the bucket name on storage.
	storageBucketName := project.StorageVolume(projectName, bucket.Name)
	storageBucket := b.GetVolume(drivers.VolumeTypeBucket, drivers.ContentTypeFS, storageBucketName, bucketConfig)

	err = b.driver.ValidateVolume(storageBucket, false)
	if err != nil {
		return nil, err
	}

	memberSpecific := !b.Driver().Info().Remote // Member specific if storage pool isn't remote.

	if !memberSpecific {
		return nil, errors.New("Importing buckets from a remote storage is not supported")
	}

	cleanup := reverter.Clone().Fail
	reverter.Success()
	return cleanup, nil
}

// CreateBucketKey creates an object bucket key.
func (b *backend) CreateBucketKey(projectName string, bucketName string, key api.StorageBucketKeysPost, op *operations.Operation) (*api.StorageBucketKey, error) {
	l := b.logger.AddContext(logger.Ctx{"project": projectName, "bucketName": bucketName, "keyName": key.Name, "desc": key.Description, "role": key.Role})
	l.Debug("CreateBucketKey started")
	defer l.Debug("CreateBucketKey finished")

	err := b.isStatusReady()
	if err != nil {
		return nil, err
	}

	if !b.Driver().Info().Buckets {
		return nil, errors.New("Storage pool does not support buckets")
	}

	reverter := revert.New()
	defer reverter.Fail()

	memberSpecific := !b.Driver().Info().Remote // Member specific if storage pool isn't remote.

	var bucket *db.StorageBucket
	err = b.state.DB.Cluster.Transaction(context.TODO(), func(ctx context.Context, tx *db.ClusterTx) error {
		bucket, err = tx.GetStoragePoolBucket(ctx, b.id, projectName, memberSpecific, bucketName)
		return err
	})
	if err != nil {
		return nil, err
	}

	bucketVolName := project.StorageVolume(projectName, bucket.Name)
	bucketVol := b.GetVolume(drivers.VolumeTypeBucket, drivers.ContentTypeFS, bucketVolName, bucket.Config)

	// Create the bucket key on the storage device.
	creds := drivers.S3Credentials{
		AccessKey: key.AccessKey,
		SecretKey: key.SecretKey,
	}

	err = b.driver.ValidateBucketKey(key.Name, creds, key.Role)
	if err != nil {
		return nil, err
	}

	var newCreds *drivers.S3Credentials

	if memberSpecific {
		// For local buckets the credentials are stored solely in the
		// Incus database; generate any missing fields here.
		newCreds, err = generateLocalBucketKey(key.AccessKey, key.SecretKey)
		if err != nil {
			return nil, err
		}
	} else {
		// Handle per-driver implementation for remote storage drivers.
		newCreds, err = b.driver.CreateBucketKey(bucketVol, key.Name, creds, key.Role, op)
		if err != nil {
			return nil, err
		}

		reverter.Add(func() { _ = b.driver.DeleteBucketKey(bucketVol, key.Name, op) })
	}

	key.AccessKey = newCreds.AccessKey
	key.SecretKey = newCreds.SecretKey

	newKey := api.StorageBucketKey{
		Name: key.Name,
		StorageBucketKeyPut: api.StorageBucketKeyPut{
			Description: key.Description,
			Role:        key.Role,
			AccessKey:   key.AccessKey,
			SecretKey:   key.SecretKey,
		},
	}

	err = b.state.DB.Cluster.Transaction(context.TODO(), func(ctx context.Context, tx *db.ClusterTx) error {
		_, err = tx.CreateStoragePoolBucketKey(ctx, bucket.ID, key)

		return err
	})
	if err != nil {
		return nil, err
	}

	reverter.Success()
	return &newKey, err
}

// UpdateBucketKey updates an existing key on a storage bucket.
func (b *backend) UpdateBucketKey(projectName string, bucketName string, keyName string, key api.StorageBucketKeyPut, op *operations.Operation) error {
	l := b.logger.AddContext(logger.Ctx{"project": projectName, "bucketName": bucketName, "keyName": keyName, "desc": key.Description, "role": key.Role})
	l.Debug("UpdateBucketKey started")
	defer l.Debug("UpdateBucketKey finished")

	err := b.isStatusReady()
	if err != nil {
		return err
	}

	if !b.Driver().Info().Buckets {
		return errors.New("Storage pool does not support buckets")
	}

	memberSpecific := !b.Driver().Info().Remote // Member specific if storage pool isn't remote.

	// Get current config to compare what has changed.
	var bucket *db.StorageBucket
	var curBucketKey *db.StorageBucketKey
	err = b.state.DB.Cluster.Transaction(context.TODO(), func(ctx context.Context, tx *db.ClusterTx) error {
		bucket, err = tx.GetStoragePoolBucket(ctx, b.id, projectName, memberSpecific, bucketName)
		if err != nil {
			return err
		}

		curBucketKey, err = tx.GetStoragePoolBucketKey(ctx, bucket.ID, keyName)
		if err != nil {
			return err
		}

		return nil
	})
	if err != nil {
		return err
	}

	curBucketKeyEtagHash, err := localUtil.EtagHash(curBucketKey.Etag())
	if err != nil {
		return err
	}

	newBucketKey := api.StorageBucketKey{
		Name:                curBucketKey.Name,
		StorageBucketKeyPut: key,
	}

	newBucketKeyEtagHash, err := localUtil.EtagHash(newBucketKey.Etag())
	if err != nil {
		return err
	}

	if curBucketKeyEtagHash == newBucketKeyEtagHash {
		return nil // Nothing has changed.
	}

	bucketVolName := project.StorageVolume(projectName, bucket.Name)
	bucketVol := b.GetVolume(drivers.VolumeTypeBucket, drivers.ContentTypeFS, bucketVolName, bucket.Config)

	creds := drivers.S3Credentials{
		AccessKey: newBucketKey.AccessKey,
		SecretKey: newBucketKey.SecretKey,
	}

	err = b.driver.ValidateBucketKey(keyName, creds, key.Role)
	if err != nil {
		return err
	}

	if memberSpecific {
		// For local buckets the key fields are stored only in the DB;
		// generate any missing values here.
		newCreds, err := generateLocalBucketKey(creds.AccessKey, creds.SecretKey)
		if err != nil {
			return err
		}

		key.AccessKey = newCreds.AccessKey
		key.SecretKey = newCreds.SecretKey
	} else {
		// Handle per-driver implementation for remote storage drivers.
		newCreds, err := b.driver.UpdateBucketKey(bucketVol, keyName, creds, key.Role, op)
		if err != nil {
			return err
		}

		key.AccessKey = newCreds.AccessKey
		key.SecretKey = newCreds.SecretKey
	}

	err = b.state.DB.Cluster.Transaction(context.TODO(), func(ctx context.Context, tx *db.ClusterTx) error {
		// Update the database record.
		return tx.UpdateStoragePoolBucketKey(ctx, bucket.ID, curBucketKey.ID, &key)
	})
	if err != nil {
		return err
	}

	return nil
}

// DeleteBucketKey deletes an object bucket key.
func (b *backend) DeleteBucketKey(projectName string, bucketName string, keyName string, op *operations.Operation) error {
	l := b.logger.AddContext(logger.Ctx{"project": projectName, "bucketName": bucketName, "keyName": keyName})
	l.Debug("DeleteBucketKey started")
	defer l.Debug("DeleteBucketKey finished")

	err := b.isStatusReady()
	if err != nil {
		return err
	}

	if !b.Driver().Info().Buckets {
		return errors.New("Storage pool does not support buckets")
	}

	memberSpecific := !b.Driver().Info().Remote // Member specific if storage pool isn't remote.

	var bucket *db.StorageBucket
	var bucketKey *db.StorageBucketKey
	err = b.state.DB.Cluster.Transaction(context.TODO(), func(ctx context.Context, tx *db.ClusterTx) error {
		bucket, err = tx.GetStoragePoolBucket(ctx, b.id, projectName, memberSpecific, bucketName)
		if err != nil {
			return err
		}

		bucketKey, err = tx.GetStoragePoolBucketKey(ctx, bucket.ID, keyName)
		if err != nil {
			return err
		}

		return nil
	})
	if err != nil {
		return err
	}

	if !memberSpecific {
		// Handle per-driver implementation for remote storage drivers.
		bucketVolName := project.StorageVolume(projectName, bucket.Name)
		bucketVol := b.GetVolume(drivers.VolumeTypeBucket, drivers.ContentTypeFS, bucketVolName, bucket.Config)

		// Delete the bucket key from the storage device.
		err = b.driver.DeleteBucketKey(bucketVol, keyName, op)
		if err != nil {
			return err
		}
	}

	err = b.state.DB.Cluster.Transaction(context.TODO(), func(ctx context.Context, tx *db.ClusterTx) error {
		return tx.DeleteStoragePoolBucketKey(ctx, bucket.ID, bucketKey.ID)
	})
	if err != nil {
		return fmt.Errorf("Failed deleting bucket key from database: %w", err)
	}

	return nil
}

// MountLocalBucket mounts the local bucket volume and returns its mount path
// along with an unmount function that the caller must invoke when finished.
func (b *backend) MountLocalBucket(projectName string, bucketName string, op *operations.Operation) (string, func() error, error) {
	if !b.Driver().Info().Buckets {
		return "", nil, errors.New("Storage pool does not support buckets")
	}

	if b.Driver().Info().Remote {
		return "", nil, errors.New("Remote buckets cannot be mounted locally")
	}

	bucketVolName := project.StorageVolume(projectName, bucketName)
	bucketVol := b.GetVolume(drivers.VolumeTypeBucket, drivers.ContentTypeFS, bucketVolName, nil)

	err := b.driver.MountVolume(bucketVol, op)
	if err != nil {
		return "", nil, err
	}

	unmount := func() error {
		_, err := b.driver.UnmountVolume(bucketVol, false, op)
		if err != nil && !errors.Is(err, drivers.ErrInUse) {
			return err
		}

		return nil
	}

	return bucketVol.MountPath(), unmount, nil
}

// GetBucketURL returns S3 URL for bucket.
func (b *backend) GetBucketURL(bucketName string) *url.URL {
	err := b.isStatusReady()
	if err != nil {
		return nil
	}

	if !b.Driver().Info().Buckets {
		return nil
	}

	memberSpecific := !b.Driver().Info().Remote // Member specific if storage pool isn't remote.

	if memberSpecific {
		// Handle common MinIO implementation for local storage drivers.

		// Check that the storage buckets listener is configured via core.storage_buckets_address.
		storageBucketsAddress := b.state.Endpoints.StorageBucketsAddress()
		if storageBucketsAddress == "" {
			return nil
		}

		return &api.NewURL().Scheme("https").Host(storageBucketsAddress).Path(bucketName).URL
	}

	// Handle per-driver implementation for remote storage drivers.
	return b.driver.GetBucketURL(bucketName)
}

// bucketServerCert returns the certificate to pin for the local storage buckets
// endpoint or, for remote drivers, the CAs to verify their endpoint against.
func (b *backend) bucketServerCert() (*x509.Certificate, *x509.CertPool, error) {
	if b.Driver().Info().Remote {
		certs := b.driver.Config()["cephobject.radosgw.endpoint_cert"]
		if certs == "" {
			return nil, nil, nil
		}

		rootCAs := x509.NewCertPool()

		ok := rootCAs.AppendCertsFromPEM([]byte(certs))
		if !ok {
			return nil, nil, errors.New("Failed adding S3 endpoint certificates")
		}

		return nil, rootCAs, nil
	}

	serverCert, err := b.state.Endpoints.NetworkCert().PublicKeyX509()

	return serverCert, nil, err
}

// lockCustomVolume takes the operation lock held while a custom volume's content is put in place,
// so that access to the volume waits until it is ready.
func (b *backend) lockCustomVolume(projectName string, volName string) (locking.UnlockFunc, error) {
	volStorageName := project.StorageVolume(projectName, volName)
	vol := b.GetVolume(drivers.VolumeTypeCustom, drivers.ContentTypeFS, volStorageName, nil)
	return locking.Lock(context.TODO(), vol.OperationLockName())
}

// holdCustomVolume is lockCustomVolume for the operation that puts the content in place. It first keeps instances from
// starting with the volume or attaching it, as those take the lock on the volume's snapshots before they wait here,
// while putting the content in place can need that lock too.
func (b *backend) holdCustomVolume(projectName string, volName string) (locking.UnlockFunc, error) {
	release, err := ReserveCustomVolumeOverwrite(b.name, projectName, volName)
	if err != nil {
		return nil, err
	}

	unlock, err := b.lockCustomVolume(projectName, volName)
	if err != nil {
		release()
		return nil, err
	}

	return func() {
		unlock()
		release()
	}, nil
}

// CreateCustomVolume creates an empty custom volume.
func (b *backend) CreateCustomVolume(projectName string, volName string, desc string, config map[string]string, contentType drivers.ContentType, op *operations.Operation) error {
	l := b.logger.AddContext(logger.Ctx{"project": projectName, "volName": volName, "desc": desc, "config": config, "contentType": contentType})
	l.Debug("CreateCustomVolume started")
	defer l.Debug("CreateCustomVolume finished")

	// Hold the operation lock while the volume's content is put in place.
	volOpUnlock, volOpErr := b.holdCustomVolume(projectName, volName)
	if volOpErr != nil {
		return volOpErr
	}

	defer volOpUnlock()

	err := b.isStatusReady()
	if err != nil {
		return err
	}

	_, found := config[drivers.BlockFormatCheckKey]
	if found {
		return fmt.Errorf("Config key %q is managed by the server", drivers.BlockFormatCheckKey)
	}

	// Get the volume name on storage.
	volStorageName := project.StorageVolume(projectName, volName)
	vol := b.GetVolume(drivers.VolumeTypeCustom, contentType, volStorageName, config)

	storagePoolSupported := slices.Contains(b.Driver().Info().VolumeTypes, drivers.VolumeTypeCustom)
	if !storagePoolSupported {
		return errors.New("Storage pool does not support custom volume type")
	}

	reverter := revert.New()
	defer reverter.Fail()

	// Validate config and create database entry for new storage volume.
	err = VolumeDBCreate(b, projectName, volName, desc, vol.Type(), false, vol.Config(), time.Now().UTC(), time.Time{}, vol.ContentType(), false, false)
	if err != nil {
		return err
	}

	reverter.Add(func() { _ = VolumeDBDelete(b, projectName, volName, vol.Type()) })

	// Create the empty custom volume on the storage device.
	err = b.driver.CreateVolume(vol, nil, op)
	if err != nil {
		return err
	}

	eventCtx := logger.Ctx{"type": vol.Type()}

	var location string
	if b.state.ServerClustered && !b.Driver().Info().Remote {
		eventCtx["location"] = b.state.ServerName
		location = b.state.ServerName
	}

	// Record new volume with authorizer.
	err = b.state.Authorizer.AddStoragePoolVolume(b.state.ShutdownCtx, projectName, b.Name(), vol.Type().Singular(), volName, location)
	if err != nil {
		logger.Error("Failed to add storage volume to authorizer", logger.Ctx{"name": volName, "type": vol.Type(), "pool": b.Name(), "project": projectName, "error": err})
	}

	b.state.Events.SendLifecycle(projectName, lifecycle.StorageVolumeCreated.Event(vol, string(vol.Type()), projectName, op, eventCtx))

	reverter.Success()
	return nil
}

// CreateCustomVolumeFromCopy creates a custom volume from an existing custom volume.
// It copies the snapshots from the source volume by default, but can be disabled if requested.
func (b *backend) CreateCustomVolumeFromCopy(projectName string, srcProjectName string, volName string, desc string, config map[string]string, srcPoolName, srcVolName string, snapshots bool, op *operations.Operation) error {
	return b.createCustomVolumeFromCopy(projectName, srcProjectName, volName, desc, config, srcPoolName, srcVolName, snapshots, 0, op)
}

// CreateCustomVolumeFromMove copies a custom volume with its snapshots, description and config for a move to another pool, which
// deletes the volume with the record srcVolID afterwards. So a move within a project doesn't count the volume twice.
func (b *backend) CreateCustomVolumeFromMove(projectName string, srcProjectName string, volName string, srcPoolName string, srcVolName string, srcVolID int64, op *operations.Operation) error {
	return b.createCustomVolumeFromCopy(projectName, srcProjectName, volName, "", nil, srcPoolName, srcVolName, true, srcVolID, op)
}

// createCustomVolumeFromCopy is CreateCustomVolumeFromCopy. For a move, movedVolumeID is the record of the source, otherwise 0.
func (b *backend) createCustomVolumeFromCopy(projectName string, srcProjectName string, volName string, desc string, config map[string]string, srcPoolName string, srcVolName string, snapshots bool, movedVolumeID int64, op *operations.Operation) error {
	l := b.logger.AddContext(logger.Ctx{"project": projectName, "srcProjectName": srcProjectName, "volName": volName, "desc": desc, "config": config, "srcPoolName": srcPoolName, "srcVolName": srcVolName, "snapshots": snapshots})
	l.Debug("CreateCustomVolumeFromCopy started")
	defer l.Debug("CreateCustomVolumeFromCopy finished")

	err := b.isStatusReady()
	if err != nil {
		return err
	}

	if srcProjectName == "" {
		srcProjectName = projectName
	}

	// Setup the source pool backend instance.
	var srcPool Pool
	if b.name == srcPoolName {
		srcPool = b // Source and target are in the same pool so share pool var.
	} else {
		// Source is in a different pool to target, so load the pool.
		srcPool, err = LoadByName(b.state, srcPoolName)
		if err != nil {
			return err
		}
	}

	// Check source volume exists and is custom type, and get its config.
	srcConfig, err := srcPool.GenerateCustomVolumeBackupConfig(srcProjectName, srcVolName, snapshots, op)
	if err != nil {
		return fmt.Errorf("Failed generating volume copy config: %w", err)
	}

	// Use the source volume's config if not supplied.
	if config == nil {
		config = srcConfig.Volume.Config
	} else {
		// A pending block format check comes with the source's data, never from the request. Clients copy the
		// source's config into the request, so a supplied key is ignored rather than refused.
		config = util.CloneMap(config)
		delete(config, drivers.BlockFormatCheckKey)

		if util.IsTrue(srcConfig.Volume.Config[drivers.BlockFormatCheckKey]) {
			config[drivers.BlockFormatCheckKey] = "true"
		}
	}

	// Check project restrictions against the effective config.
	err = b.state.DB.Cluster.Transaction(b.state.ShutdownCtx, func(ctx context.Context, tx *db.ClusterTx) error {
		return project.AllowVolumeConfig(tx, projectName, b.name, config, nil)
	})
	if err != nil {
		return err
	}

	// Use the source volume's description if not supplied.
	if desc == "" {
		desc = srcConfig.Volume.Description
	}

	contentDBType, err := VolumeContentTypeNameToContentType(srcConfig.Volume.ContentType)
	if err != nil {
		return err
	}

	// Get the source volume's content type.
	contentType, err := VolumeDBContentTypeToContentType(contentDBType)
	if err != nil {
		return err
	}

	storagePoolSupported := slices.Contains(b.Driver().Info().VolumeTypes, drivers.VolumeTypeCustom)

	if !storagePoolSupported {
		return errors.New("Storage pool does not support custom volume type")
	}

	// If we are copying snapshots, retrieve a list of snapshots from source volume.
	var snapshotNames []string
	if snapshots {
		snapshotNames = make([]string, 0, len(srcConfig.VolumeSnapshots))
		for _, snapshot := range srcConfig.VolumeSnapshots {
			snapshotNames = append(snapshotNames, snapshot.Name)
		}
	}

	reverter := revert.New()
	defer reverter.Fail()

	// Get the src volume name on storage.
	srcVolStorageName := project.StorageVolume(srcProjectName, srcVolName)
	srcVol := srcPool.GetVolume(drivers.VolumeTypeCustom, contentType, srcVolStorageName, srcConfig.Volume.Config)

	// If the source and target are in the same pool then use CreateVolumeFromCopy rather than
	// migration system as it will be quicker.
	if srcPool == b {
		l.Debug("CreateCustomVolumeFromCopy same-pool mode detected")

		// Hold the operation lock while the volume's content is put in place, or a failed copy is removed.
		volOpUnlock, err := b.holdCustomVolume(projectName, volName)
		if err != nil {
			return err
		}

		reverter.Add(revert.Hook(volOpUnlock))

		// Get the volume name on storage.
		volStorageName := project.StorageVolume(projectName, volName)
		vol := b.GetVolume(drivers.VolumeTypeCustom, contentType, volStorageName, config)

		// The volume is copied byte for byte, so it keeps the source's format unless one was requested.
		if vol.Config()["block.type"] == "" && srcConfig.Volume.Config["block.type"] != "" {
			vol.Config()["block.type"] = srcConfig.Volume.Config["block.type"]
		}

		b.pinKeylessBlockFormat(srcConfig.Volume.Config, vol)

		// A snapshot layer of an earlier release can hold raw data, so a head copied from it is checked once.
		if internalInstance.IsSnapshot(srcVolName) && drivers.IsQcow2Block(vol) {
			vol.Config()[drivers.BlockFormatCheckKey] = "true"
		}

		// Validate config and create database entry for new storage volume.
		err = VolumeDBCreate(b, projectName, volName, desc, vol.Type(), false, vol.Config(), time.Now().UTC(), time.Time{}, vol.ContentType(), false, true)
		if err != nil {
			return err
		}

		reverter.Add(func() { _ = VolumeDBDelete(b, projectName, volName, vol.Type()) })

		// Create database entries for new storage volume snapshots.
		for i, snapName := range snapshotNames {
			newSnapshotName := drivers.GetSnapshotVolumeName(volName, snapName)
			var volumeSnapExpiryDate time.Time
			if srcConfig.VolumeSnapshots[i].ExpiresAt != nil {
				volumeSnapExpiryDate = *srcConfig.VolumeSnapshots[i].ExpiresAt
			}

			// Validate config and create database entry for new storage volume.
			err = VolumeDBCreate(b, projectName, newSnapshotName, srcConfig.VolumeSnapshots[i].Description, vol.Type(), true, srcConfig.VolumeSnapshots[i].Config, srcConfig.VolumeSnapshots[i].CreatedAt, volumeSnapExpiryDate, vol.ContentType(), false, true)
			if err != nil {
				return err
			}

			reverter.Add(func() { _ = VolumeDBDelete(b, projectName, newSnapshotName, vol.Type()) })
		}

		err = b.driver.CreateVolumeFromCopy(vol, srcVol, snapshots, false, op)
		if err != nil {
			return err
		}

		// A snapshot of the source created meanwhile leaves the copied head without a base.
		if len(snapshotNames) > 0 {
			err = b.qcow2SortLayers(vol, projectName, op)
			if err != nil {
				l.Warn("Failed putting the qcow2 layers in the order of the snapshots", logger.Ctx{"err": err})
			}
		}

		eventCtx := logger.Ctx{"type": vol.Type()}

		var location string
		if b.state.ServerClustered && !b.Driver().Info().Remote {
			eventCtx["location"] = b.state.ServerName
			location = b.state.ServerName
		}

		// Record new volume with authorizer.
		err = b.state.Authorizer.AddStoragePoolVolume(b.state.ShutdownCtx, projectName, b.Name(), vol.Type().Singular(), volName, location)
		if err != nil {
			logger.Error("Failed to add storage volume to authorizer", logger.Ctx{"name": volName, "type": vol.Type(), "pool": b.Name(), "project": projectName, "error": err})
		}

		b.state.Events.SendLifecycle(projectName, lifecycle.StorageVolumeCreated.Event(vol, string(vol.Type()), projectName, op, eventCtx))

		reverter.Success()
		volOpUnlock()
		return nil
	}

	// We are copying volumes between storage pools so use migration system as it will be able
	// to negotiate a common transfer method between pool types.
	l.Debug("CreateCustomVolumeFromCopy cross-pool mode detected")

	// Negotiate the migration type to use.
	offeredTypes := srcPool.MigrationTypes(contentType, false, snapshots, false, true)
	offerHeader := localMigration.TypesToHeader(offeredTypes...)
	migrationTypes, err := localMigration.MatchTypes(offerHeader, FallbackMigrationType(contentType), b.MigrationTypes(contentType, false, snapshots, false, true))
	if err != nil {
		return fmt.Errorf("Failed to negotiate copy migration type: %w", err)
	}

	// If we're copying block volumes, the target block volume needs to be
	// at least the size of the source volume, otherwise we'll run into
	// "no space left on device".
	var volSize int64

	if drivers.IsContentBlock(contentType) {
		err = srcVol.MountTask(func(mountPath string, op *operations.Operation) error {
			srcPoolBackend, ok := srcPool.(*backend)
			if !ok {
				return errors.New("Pool is not a backend")
			}

			volDiskPath, err := srcPoolBackend.driver.GetVolumeDiskPath(srcVol)
			if err != nil {
				return err
			}

			volSize, err = drivers.VolumeBlockSizeBytes(srcVol, volDiskPath)
			if err != nil {
				return err
			}

			return nil
		}, nil)
		if err != nil {
			return err
		}
	}

	var migrationSnapshots []*migration.Snapshot
	if snapshots {
		migrationSnapshots, err = VolumeSnapshotsToMigrationSnapshots(srcConfig.VolumeSnapshots, srcProjectName, srcPool, contentType, drivers.VolumeTypeCustom, srcVolName)
		if err != nil {
			return err
		}
	}

	ctx, cancel := context.WithCancel(context.Background())

	// Use in-memory pipe pair to simulate a connection between the sender and receiver.
	aEnd, bEnd := memorypipe.NewPipePair(ctx)

	// Run sender and receiver in separate go routines to prevent deadlocks.
	aEndErrCh := make(chan error, 1)
	bEndErrCh := make(chan error, 1)
	go func() {
		err := srcPool.MigrateCustomVolume(srcProjectName, aEnd, &localMigration.VolumeSourceArgs{
			IndexHeaderVersion: localMigration.IndexHeaderVersion,
			Name:               srcVolName,
			Snapshots:          snapshotNames,
			MigrationType:      migrationTypes[0],
			TrackProgress:      true, // Do use a progress tracker on sender.
			ContentType:        string(contentType),
			Info:               &localMigration.Info{Config: srcConfig},
			VolumeOnly:         !snapshots,
			StorageMove:        true,
		}, op)
		if err != nil {
			cancel()
		}

		aEndErrCh <- err
	}()

	go func() {
		err := b.CreateCustomVolumeFromMigration(projectName, bEnd, localMigration.VolumeTargetArgs{
			IndexHeaderVersion: localMigration.IndexHeaderVersion,
			Name:               volName,
			Description:        desc,
			Config:             config,
			Snapshots:          migrationSnapshots,
			MigrationType:      migrationTypes[0],
			TrackProgress:      false, // Do not use a progress tracker on receiver.
			ContentType:        string(contentType),
			VolumeSize:         volSize, // Block size setting override.
			VolumeOnly:         !snapshots,
			StoragePool:        srcPool.Name(),
			MovedVolumeID:      movedVolumeID,
		}, op)
		if err != nil {
			cancel()
		}

		bEndErrCh <- err
	}()

	// Capture errors from the sender and receiver from their result channels.
	errs := []error{}
	aEndErr := <-aEndErrCh
	if aEndErr != nil {
		_ = aEnd.Close()
		errs = append(errs, aEndErr)
	}

	bEndErr := <-bEndErrCh
	if bEndErr != nil {
		errs = append(errs, bEndErr)
	}

	cancel()

	if len(errs) > 0 {
		// The receiver can end on an early end of the stream, so a volume it created for a failed copy is removed.
		if bEndErr == nil {
			err := b.DeleteCustomVolume(projectName, volName, op)
			if err != nil {
				errs = append(errs, fmt.Errorf("Failed removing incomplete target volume %q: %w", volName, err))
			}
		}

		return fmt.Errorf("Create custom volume from copy failed: %v", errs)
	}

	reverter.Success()
	return nil
}

// migrationIndexHeaderSend sends the migration index header to target and waits for confirmation of receipt.
func (b *backend) migrationIndexHeaderSend(l logger.Logger, indexHeaderVersion uint32, conn io.ReadWriteCloser, info *localMigration.Info) (*localMigration.InfoResponse, error) {
	infoResp := localMigration.InfoResponse{}

	// Send migration index header frame to target if applicable and wait for receipt.
	if indexHeaderVersion > 0 {
		// Those allowed to migrate the instance may not be allowed to see the pool config.
		if info.Config != nil {
			info.Config.StripPoolConfig()
		}

		headerJSON, err := json.Marshal(info)
		if err != nil {
			return nil, fmt.Errorf("Failed encoding migration index header: %w", err)
		}

		_, err = conn.Write(headerJSON)
		if err != nil {
			return nil, fmt.Errorf("Failed sending migration index header: %w", err)
		}

		err = conn.Close() // End the frame.
		if err != nil {
			return nil, fmt.Errorf("Failed closing migration index header frame: %w", err)
		}

		l.Debug("Sent migration index header, waiting for response", logger.Ctx{"version": indexHeaderVersion})

		respBuf, err := migration.ReadMessage(conn)
		if err != nil {
			return nil, fmt.Errorf("Failed reading migration index header: %w", err)
		}

		err = json.Unmarshal(respBuf, &infoResp)
		if err != nil {
			return nil, fmt.Errorf("Failed decoding migration index header response: %w", err)
		}

		if infoResp.Err() != nil {
			return nil, fmt.Errorf("Failed negotiating migration options: %w", err)
		}

		l.Debug("Received migration index header response", logger.Ctx{"response": fmt.Sprintf("%+v", infoResp), "version": indexHeaderVersion})
	}

	return &infoResp, nil
}

// migrationIndexHeaderReceive receives migration index header from source and sends confirmation of receipt.
// Returns the received source index header info.
func (b *backend) migrationIndexHeaderReceive(l logger.Logger, indexHeaderVersion uint32, conn io.ReadWriteCloser, refresh bool) (*localMigration.Info, error) {
	info := localMigration.Info{}

	// Receive index header from source if applicable and respond confirming receipt.
	if indexHeaderVersion > 0 {
		l.Debug("Waiting for migration index header", logger.Ctx{"version": indexHeaderVersion})

		buf, err := migration.ReadMessage(conn)
		if err != nil {
			return nil, fmt.Errorf("Failed reading migration index header: %w", err)
		}

		err = json.Unmarshal(buf, &info)
		if err != nil {
			return nil, fmt.Errorf("Failed decoding migration index header: %w", err)
		}

		// The index header comes from the source, don't trust its entries.
		if info.Config != nil && slices.Contains(info.Config.VolumeSnapshots, nil) {
			return nil, errors.New("Bad volume snapshot definition found in index header")
		}

		l.Debug("Received migration index header, sending response", logger.Ctx{"version": indexHeaderVersion})

		infoResp := localMigration.InfoResponse{StatusCode: http.StatusOK, Refresh: &refresh}
		headerJSON, err := json.Marshal(infoResp)
		if err != nil {
			return nil, fmt.Errorf("Failed encoding migration index header response: %w", err)
		}

		_, err = conn.Write(headerJSON)
		if err != nil {
			return nil, fmt.Errorf("Failed sending migration index header response: %w", err)
		}

		err = conn.Close() // End the frame.
		if err != nil {
			return nil, fmt.Errorf("Failed closing migration index header response frame: %w", err)
		}

		l.Debug("Sent migration index header response", logger.Ctx{"version": indexHeaderVersion})
	}

	return &info, nil
}

// MigrateCustomVolume sends a volume for migration.
func (b *backend) MigrateCustomVolume(projectName string, conn io.ReadWriteCloser, args *localMigration.VolumeSourceArgs, op *operations.Operation) error {
	l := b.logger.AddContext(logger.Ctx{"project": projectName, "volName": args.Name, "args": fmt.Sprintf("%+v", args)})
	l.Debug("MigrateCustomVolume started")
	defer l.Debug("MigrateCustomVolume finished")

	// The refresh target chooses which snapshots to send, so validate the names used as path segments.
	for _, snapshot := range args.Snapshots {
		err := validateSnapshotPathName(snapshot)
		if err != nil {
			return fmt.Errorf("Invalid snapshot name: %w", err)
		}
	}

	// Get the volume name on storage.
	volStorageName := project.StorageVolume(projectName, args.Name)

	dbContentType, err := VolumeContentTypeNameToContentType(args.ContentType)
	if err != nil {
		return err
	}

	contentType, err := VolumeDBContentTypeToContentType(dbContentType)
	if err != nil {
		return err
	}

	if args.Info == nil {
		return errors.New("Migration info required")
	}

	if args.Info.Config == nil || args.Info.Config.Volume == nil || args.Info.Config.Volume.Config == nil {
		return errors.New("Volume config is required")
	}

	// When refreshing, the number of snapshots in args can differ, as not every snapshot is sent.
	if !args.Refresh && len(args.Snapshots) != len(args.Info.Config.VolumeSnapshots) {
		return fmt.Errorf("Requested snapshots count (%d) doesn't match volume snapshot config count (%d)", len(args.Snapshots), len(args.Info.Config.VolumeSnapshots))
	}

	volConfig := args.Info.Config.Volume.Config
	vol := b.GetVolume(drivers.VolumeTypeCustom, contentType, volStorageName, volConfig)

	// The data leaves the pool unless a cluster member move uses the volume in place.
	dataSent := !b.driver.Info().Remote || !args.ClusterMove || args.StorageMove

	// A pending block format check runs before the volume's data leaves the pool.
	if dataSent {
		err = b.checkBlockFormatBeforeUse(projectName, args.Name, vol, nil, op)
		if err != nil {
			return err
		}
	}

	qcow2Transfer := volConfig["block.type"] == drivers.BlockVolumeTypeQcow2 && dataSent

	// QEMU selects the block devices of a running instance by position, so check the chain before the target starts receiving.
	if qcow2Transfer {
		parentName, _, _ := api.GetParentAndSnapshotName(args.Name)
		inst, devName, err := InstanceByVolumeName(b.state, b.name, projectName, parentName, db.StoragePoolVolumeTypeCustom)
		if err != nil && !errors.Is(err, ErrVolumeNotAttachedToRunningInstance) {
			return err
		}

		err = b.qcow2CheckRunningChain(inst, vol, projectName, parentName, devName)
		if err != nil {
			return err
		}
	}

	// Send migration index header frame with volume info and wait for receipt.
	resp, err := b.migrationIndexHeaderSend(l, args.IndexHeaderVersion, conn, args.Info)
	if err != nil {
		return err
	}

	if resp.Refresh != nil {
		args.Refresh = *resp.Refresh
	}

	if qcow2Transfer {
		err = b.qcow2MigrateVolume(b.state, vol, projectName, conn, args, op)
		if err != nil {
			return err
		}
	} else {
		err = b.driver.MigrateVolume(vol, conn, args, op)
		if err != nil {
			return err
		}
	}

	return nil
}

// CreateCustomVolumeFromMigration receives a volume being migrated.
func (b *backend) CreateCustomVolumeFromMigration(projectName string, conn io.ReadWriteCloser, args localMigration.VolumeTargetArgs, op *operations.Operation) error {
	l := b.logger.AddContext(logger.Ctx{"project": projectName, "volName": args.Name, "args": fmt.Sprintf("%+v", args)})
	l.Debug("CreateCustomVolumeFromMigration started")
	defer l.Debug("CreateCustomVolumeFromMigration finished")

	// Validate the snapshot names as they're used as path segments.
	for _, snapshot := range args.Snapshots {
		err := validateSnapshotPathName(snapshot.GetName())
		if err != nil {
			return fmt.Errorf("Invalid snapshot name: %w", err)
		}
	}

	err := b.isStatusReady()
	if err != nil {
		return err
	}

	storagePoolSupported := slices.Contains(b.Driver().Info().VolumeTypes, drivers.VolumeTypeCustom)

	if !storagePoolSupported {
		return errors.New("Storage pool does not support custom volume type")
	}

	// Hold the operation lock while the volume's content is put in place.
	volOpUnlock, volOpErr := b.holdCustomVolume(projectName, args.Name)
	if volOpErr != nil {
		return volOpErr
	}

	defer volOpUnlock()

	// Don't let the source send snapshots for content types that don't support them.
	contentType := drivers.ContentType(args.ContentType)
	if len(args.Snapshots) > 0 && contentType != drivers.ContentTypeFS && contentType != drivers.ContentTypeBlock {
		return fmt.Errorf("Volume of content type %q does not support snapshots", contentType)
	}

	var volumeConfig map[string]string

	// Check if the volume exists in database.
	dbVol, err := VolumeDBGet(b, projectName, args.Name, drivers.VolumeTypeCustom)
	if err != nil && !response.IsNotFoundError(err) {
		return err
	}

	// A refresh must not change an existing volume's content type, otherwise the two layouts get mixed.
	if dbVol != nil && dbVol.ContentType != args.ContentType {
		return fmt.Errorf("Volume of content type %q cannot be refreshed from a volume of content type %q", dbVol.ContentType, args.ContentType)
	}

	// Prefer using existing volume config (to allow mounting existing volume correctly).
	if dbVol != nil {
		volumeConfig = util.CloneMap(dbVol.Config)
	} else {
		volumeConfig = args.Config
	}

	// Check if the volume exists on storage.
	volStorageName := project.StorageVolume(projectName, args.Name)
	vol := b.GetVolume(drivers.VolumeTypeCustom, contentType, volStorageName, volumeConfig)
	volExists, err := b.driver.HasVolume(vol)
	if err != nil {
		return err
	}

	// Check for inconsistencies between database and storage before continuing.
	if dbVol == nil && volExists {
		return errors.New("Volume already exists on storage but not in database")
	}

	if dbVol != nil && !volExists {
		return errors.New("Volume exists in database but not on storage")
	}

	// Disable refresh mode if volume doesn't exist yet.
	// Unlike in CreateInstanceFromMigration there is no existing check for if the volume exists, so we must do
	// it here and disable refresh mode if the volume doesn't exist.
	if args.Refresh && !volExists {
		args.Refresh = false
	} else if !args.Refresh && volExists {
		return errors.New("Cannot create volume, already exists on migration target storage")
	}

	// A refresh must not write into a volume that a running instance uses.
	if args.Refresh {
		release, err := ReserveCustomVolumeOverwrite(b.name, projectName, args.Name)
		if err != nil {
			return err
		}

		defer release()

		err = CheckCustomVolumeRefresh(b.state, b.name, projectName, &dbVol.StorageVolume)
		if err != nil {
			return err
		}
	}

	// A refreshed volume grows to the size requested, or to the source's device where that is bigger.
	newSize := args.Config["size"]

	// VolumeSize is set to the actual size of the underlying block device.
	// The target should use this value if present, otherwise it might get an error like
	// "no space left on device".
	if args.VolumeSize > 0 {
		deviceSize := fmt.Sprintf("%d", args.VolumeSize)
		vol.SetConfigSize(deviceSize)
		newBytes, sizeErr := units.ParseByteSizeString(newSize)
		if newBytes <= 0 || sizeErr != nil || sizeGivesMoreRoom(deviceSize, newSize) {
			newSize = deviceSize
		}
	}

	finishSize := func(bool) error { return nil }
	if args.Refresh {
		finishSize, err = b.prepareCustomVolumeRefreshSize(projectName, args.Name, vol, dbVol.Config["size"], newSize, true, op)
		if err != nil {
			return err
		}

		defer func() { _ = finishSize(false) }()
	}

	if args.Refresh {
		for _, name := range args.DeleteSnapshots {
			err = b.DeleteCustomVolumeSnapshot(projectName, name, op)
			if err != nil && !response.IsNotFoundError(err) { // Another refresh of the volume may have deleted it.
				return err
			}
		}
	}

	// Receive index header from source if applicable and respond confirming receipt.
	// This will also let the source know whether to actually perform a refresh, as the target
	// will set Refresh to false if the volume doesn't exist.
	srcInfo, err := b.migrationIndexHeaderReceive(l, args.IndexHeaderVersion, conn, args.Refresh)
	if err != nil {
		return err
	}

	// A pending block format check comes with the source's own config, never from the request.
	var srcConfig map[string]string
	if srcInfo != nil && srcInfo.Config != nil && srcInfo.Config.Volume != nil {
		srcConfig = srcInfo.Config.Volume.Config
	}

	if args.Refresh {
		err = b.inheritBlockFormatCheck(srcConfig, projectName, args.Name, vol)
		if err != nil {
			return err
		}
	} else {
		delete(vol.Config(), drivers.BlockFormatCheckKey)

		if util.IsTrue(srcConfig[drivers.BlockFormatCheckKey]) && b.declaresBlockType(vol) {
			vol.Config()[drivers.BlockFormatCheckKey] = "true"
		}
	}

	reverter := revert.New()
	defer reverter.Fail()

	if !args.Refresh {
		// Validate config and create database entry for new storage volume.
		// Strip unsupported config keys (in case the export was made from a different type of storage pool).
		err = volumeDBCreate(b, projectName, args.Name, args.Description, vol.Type(), false, vol.Config(), time.Now().UTC(), time.Time{}, vol.ContentType(), true, true, args.MovedVolumeID)
		if err != nil {
			return err
		}

		reverter.Add(func() { _ = VolumeDBDelete(b, projectName, args.Name, vol.Type()) })
	}

	if len(args.Snapshots) > 0 {
		// Create database entries for new storage volume snapshots.
		for _, snapshot := range args.Snapshots {
			snapName := snapshot.GetName()
			newSnapshotName := drivers.GetSnapshotVolumeName(args.Name, snapName)

			snapConfig := vol.Config() // Use parent volume config by default.
			snapDescription := args.Description
			snapExpiryDate := time.Time{}
			snapCreationDate := time.Time{}

			// If the source snapshot config is available, use that.
			if srcInfo != nil && srcInfo.Config != nil {
				for _, srcSnap := range srcInfo.Config.VolumeSnapshots {
					if srcSnap.Name != snapName {
						continue
					}

					snapConfig = srcSnap.Config
					snapDescription = srcSnap.Description

					if srcSnap.ExpiresAt != nil {
						snapExpiryDate = *srcSnap.ExpiresAt
					}

					snapCreationDate = srcSnap.CreatedAt

					break
				}
			}

			// Validate config and create database entry for new storage volume.
			// Strip unsupported config keys (in case the export was made from a different type of storage pool).
			err = VolumeDBCreate(b, projectName, newSnapshotName, snapDescription, vol.Type(), true, snapConfig, snapCreationDate, snapExpiryDate, vol.ContentType(), true, true)
			if err != nil {
				return err
			}

			reverter.Add(func() { _ = VolumeDBDelete(b, projectName, newSnapshotName, vol.Type()) })
		}
	}

	qcow2Received := drivers.IsQcow2Block(vol) && vol.ContentType() == drivers.ContentTypeBlock && (!b.driver.Info().Remote || args.ClusterMoveSourceName == "" || args.StoragePool != "")
	if qcow2Received {
		err = b.qcow2CreateVolumeFromMigration(vol, projectName, conn, args, nil, op)
		if err != nil {
			return err
		}
	} else {
		err = b.driver.CreateVolumeFromMigration(vol, conn, args, nil, op)
		if err != nil {
			return err
		}
	}

	eventCtx := logger.Ctx{"type": vol.Type()}

	var location string
	if b.state.ServerClustered && !b.Driver().Info().Remote {
		eventCtx["location"] = b.state.ServerName
		location = b.state.ServerName
	}

	// Record new volume with authorizer.
	err = b.state.Authorizer.AddStoragePoolVolume(b.state.ShutdownCtx, projectName, b.Name(), vol.Type().Singular(), args.Name, location)
	if err != nil {
		logger.Error("Failed to add storage volume to authorizer", logger.Ctx{"name": args.Name, "type": vol.Type(), "pool": b.Name(), "project": projectName, "error": err})
	}

	b.state.Events.SendLifecycle(projectName, lifecycle.StorageVolumeCreated.Event(vol, string(vol.Type()), projectName, op, eventCtx))

	// A refresh puts the snapshots it brings back on top of the chain, whatever their dates.
	if qcow2Received && args.Refresh {
		err = b.qcow2SortLayers(vol, projectName, op)
		if err != nil {
			l.Warn("Failed putting the qcow2 layers in the order of the snapshots", logger.Ctx{"err": err})
		}
	}

	reverter.Success()

	return finishSize(true)
}

// RenameCustomVolume renames a custom volume and its snapshots.
func (b *backend) RenameCustomVolume(projectName string, volName string, newVolName string, op *operations.Operation) error {
	l := b.logger.AddContext(logger.Ctx{"project": projectName, "volName": volName, "newVolName": newVolName})
	l.Debug("RenameCustomVolume started")
	defer l.Debug("RenameCustomVolume finished")

	// Wait for any in-progress operation still putting this volume's content in place.
	volOpUnlock, volOpErr := b.lockCustomVolume(projectName, volName)
	if volOpErr != nil {
		return volOpErr
	}

	volOpUnlock()

	if internalInstance.IsSnapshot(volName) {
		return errors.New("Volume name cannot be a snapshot")
	}

	if internalInstance.IsSnapshot(newVolName) {
		return errors.New("New volume name cannot be a snapshot")
	}

	// Get the volume name on storage.
	volStorageName := project.StorageVolume(projectName, volName)
	newVolStorageName := project.StorageVolume(projectName, newVolName)

	// Wait for creations, deletions and restores of the volume's snapshots before reading its state.
	unlock, err := b.lockVolumeSnapshots(drivers.VolumeTypeCustom, volStorageName)
	if err != nil {
		return err
	}

	defer unlock()

	reverter := revert.New()
	defer reverter.Fail()

	volume, err := VolumeDBGet(b, projectName, volName, drivers.VolumeTypeCustom)
	if err != nil {
		return err
	}

	// Rename each snapshot to have the new parent volume prefix.
	snapshots, err := VolumeDBSnapshotsGet(b, projectName, volName, drivers.VolumeTypeCustom)
	if err != nil {
		return err
	}

	vol := b.GetVolume(drivers.VolumeTypeCustom, drivers.ContentType(volume.ContentType), volStorageName, volume.Config)

	// The driver refuses to rename a volume that is read on this member, such as by a copy, only after a long wait.
	if drivers.IsQcow2Block(vol) && len(snapshots) > 0 && vol.MountInUse() {
		return api.StatusErrorf(http.StatusConflict, "Volume %q in project %q is in use", volName, projectName)
	}

	for _, srcSnapshot := range snapshots {
		_, snapName, _ := api.GetParentAndSnapshotName(srcSnapshot.Name)
		newSnapVolName := drivers.GetSnapshotVolumeName(newVolName, snapName)

		err = b.state.DB.Cluster.Transaction(context.TODO(), func(ctx context.Context, tx *db.ClusterTx) error {
			return tx.RenameStoragePoolVolume(ctx, projectName, srcSnapshot.Name, newSnapVolName, db.StoragePoolVolumeTypeCustom, b.ID())
		})
		if err != nil {
			return err
		}

		reverter.Add(func() {
			_ = b.state.DB.Cluster.Transaction(context.TODO(), func(ctx context.Context, tx *db.ClusterTx) error {
				return tx.RenameStoragePoolVolume(ctx, projectName, newSnapVolName, srcSnapshot.Name, db.StoragePoolVolumeTypeCustom, b.ID())
			})
		})
	}

	var backups []db.StoragePoolVolumeBackup

	// Rename each backup to have the new parent volume prefix.
	err = b.state.DB.Cluster.Transaction(context.TODO(), func(ctx context.Context, tx *db.ClusterTx) error {
		var err error
		backups, err = tx.GetStoragePoolVolumeBackups(ctx, projectName, volName, b.ID())
		return err
	})
	if err != nil {
		return err
	}

	for _, br := range backups {
		backupRow := br // Local var for revert.
		_, backupName, _ := api.GetParentAndSnapshotName(backupRow.Name)
		newVolBackupName := drivers.GetSnapshotVolumeName(newVolName, backupName)

		// A shared volume's backup stored on another member is renamed there, file and record.
		probeURL := api.NewURL().Path(version.APIVersion, "storage-pools", b.name, "volumes", "custom", volName, "backups", backupName).Project(projectName).String()
		holder, unchecked, missing, err := b.backupFileHolder(internalUtil.VarPath("backups", "custom", b.name, project.StorageVolume(projectName, backupRow.Name)), probeURL)
		if missing && len(unchecked) > 0 {
			err = api.StatusErrorf(http.StatusServiceUnavailable, "Backup file not found on any reachable cluster member (not checked: %s)", strings.Join(unchecked, ", "))
		} else if missing {
			err = api.StatusErrorf(http.StatusNotFound, "Backup file not found on any cluster member")
		}

		if err != nil {
			return fmt.Errorf("Failed renaming backup %q to %q: %w", backupRow.Name, newVolBackupName, err)
		}

		if holder != nil {
			op, err := holder.UseProject(projectName).RenameStorageVolumeBackup(b.name, volName, backupName, api.StorageVolumeBackupPost{Name: newVolBackupName})
			err = b.handOffBackup(backupRow.Name, holder, op, err, false)
			if err != nil {
				return fmt.Errorf("Failed renaming backup %q to %q: %w", backupRow.Name, newVolBackupName, err)
			}

			reverter.Add(func() {
				op, err := holder.UseProject(projectName).RenameStorageVolumeBackup(b.name, newVolName, backupName, api.StorageVolumeBackupPost{Name: backupRow.Name})
				_ = b.handOffBackup(newVolBackupName, holder, op, err, false)
			})

			continue
		}

		volBackup := backup.NewVolumeBackup(b.state, projectName, b.name, volName, backupRow.ID, backupRow.Name, backupRow.CreationDate, backupRow.ExpiryDate, backupRow.VolumeOnly, backupRow.OptimizedStorage)
		err = volBackup.Rename(newVolBackupName)
		if err != nil {
			return fmt.Errorf("Failed renaming backup %q to %q: %w", backupRow.Name, newVolBackupName, err)
		}

		reverter.Add(func() {
			_ = volBackup.Rename(backupRow.Name)
		})
	}

	// Perform qcow2 renaming before renaming the volume's record.
	cleanup, err := b.qcow2Rename(vol, snapshots, newVolName, projectName, op)
	if err != nil {
		return err
	}

	reverter.Add(cleanup)

	err = b.state.DB.Cluster.Transaction(context.TODO(), func(ctx context.Context, tx *db.ClusterTx) error {
		return tx.RenameStoragePoolVolume(ctx, projectName, volName, newVolName, db.StoragePoolVolumeTypeCustom, b.ID())
	})
	if err != nil {
		return err
	}

	reverter.Add(func() {
		_ = b.state.DB.Cluster.Transaction(context.TODO(), func(ctx context.Context, tx *db.ClusterTx) error {
			return tx.RenameStoragePoolVolume(ctx, projectName, newVolName, volName, db.StoragePoolVolumeTypeCustom, b.ID())
		})
	})

	// Stop forkfile for the volume and its snapshots during the rename, it's found by name.
	forkfileVols := []drivers.Volume{vol}
	for _, srcSnapshot := range snapshots {
		forkfileVols = append(forkfileVols, b.GetVolume(drivers.VolumeTypeCustom, vol.ContentType(), project.StorageVolume(projectName, srcSnapshot.Name), nil))
	}

	forkfileUnlocks := make([]locking.UnlockFunc, 0, len(forkfileVols))
	defer func() {
		for _, forkfileUnlock := range forkfileUnlocks {
			forkfileUnlock()
		}
	}()

	for _, forkfileVol := range forkfileVols {
		forkfileUnlock, err := forkfileVol.LockForkfile()
		if err != nil {
			return err
		}

		forkfileUnlocks = append(forkfileUnlocks, forkfileUnlock)
	}

	err = b.driver.RenameVolume(vol, newVolStorageName, op)
	if err != nil {
		return err
	}

	var location string
	if b.state.ServerClustered && !b.Driver().Info().Remote {
		location = b.state.ServerName
	}

	err = b.state.Authorizer.RenameStoragePoolVolume(b.state.ShutdownCtx, projectName, b.Name(), vol.Type().Singular(), volName, newVolName, location)
	if err != nil {
		logger.Error("Failed to rename storage volume in authorizer", logger.Ctx{"old_name": volName, "new_name": newVolName, "type": vol.Type(), "pool": b.Name(), "project": projectName, "error": err})
	}

	vol = b.GetVolume(drivers.VolumeTypeCustom, drivers.ContentType(volume.ContentType), newVolStorageName, nil)
	b.state.Events.SendLifecycle(projectName, lifecycle.StorageVolumeRenamed.Event(vol, string(vol.Type()), projectName, op, logger.Ctx{"old_name": volName}))

	reverter.Success()
	return nil
}

// detectChangedConfig returns the config that has changed between current and new config maps.
// Also returns a boolean indicating whether all of the changed keys start with "user.".
// Deleted keys will be returned as having an empty string value.
func (b *backend) detectChangedConfig(curConfig, newConfig map[string]string) (map[string]string, bool) {
	// Diff the configurations.
	changedConfig := make(map[string]string)
	userOnly := true
	for key := range curConfig {
		if curConfig[key] != newConfig[key] {
			if !strings.HasPrefix(key, "user.") {
				userOnly = false
			}

			changedConfig[key] = newConfig[key] // Will be empty string on deleted keys.
		}
	}

	for key := range newConfig {
		if curConfig[key] != newConfig[key] {
			if !strings.HasPrefix(key, "user.") {
				userOnly = false
			}

			changedConfig[key] = newConfig[key]
		}
	}

	return changedConfig, userOnly
}

// UpdateCustomVolume applies the supplied config to the custom volume.
func (b *backend) UpdateCustomVolume(projectName string, volName string, newDesc string, newConfig map[string]string, op *operations.Operation) error {
	l := b.logger.AddContext(logger.Ctx{"project": projectName, "volName": volName, "newDesc": newDesc, "newConfig": newConfig})
	l.Debug("UpdateCustomVolume started")
	defer l.Debug("UpdateCustomVolume finished")

	if internalInstance.IsSnapshot(volName) {
		return errors.New("Volume name cannot be a snapshot")
	}

	// Get the volume name on storage.
	volStorageName := project.StorageVolume(projectName, volName)

	// Serialize updates so that one can't record a config the other has since changed on storage.
	unlock, err := locking.Lock(context.TODO(), drivers.OperationLockName("UpdateCustomVolume", b.name, drivers.VolumeTypeCustom, "", volStorageName))
	if err != nil {
		return err
	}

	defer unlock()

	// Get current config to compare what has changed.
	curVol, err := VolumeDBGet(b, projectName, volName, drivers.VolumeTypeCustom)
	if err != nil {
		return err
	}

	// Get content type.
	dbContentType, err := VolumeContentTypeNameToContentType(curVol.ContentType)
	if err != nil {
		return err
	}

	contentType, err := VolumeDBContentTypeToContentType(dbContentType)
	if err != nil {
		return err
	}

	// Validate config.
	newVol := b.GetVolume(drivers.VolumeTypeCustom, contentType, volStorageName, newConfig)
	err = b.driver.ValidateVolume(newVol, false)
	if err != nil {
		return err
	}

	// Apply config changes if there are any.
	changedConfig, userOnly := b.detectChangedConfig(curVol.Config, newConfig)
	if len(changedConfig) != 0 {
		// Forbid changing the config for ISO custom volumes as they are read-only.
		if contentType == drivers.ContentTypeISO {
			return errors.New("Custom ISO volume config cannot be changed")
		}

		// Check that the volume's block.filesystem property isn't being changed.
		if changedConfig["block.filesystem"] != "" {
			return errors.New(`Custom volume "block.filesystem" property cannot be changed`)
		}

		// Check for config changing that is not allowed when running instances are using it, an unset (an empty value) included.
		_, shiftedChanged := changedConfig["security.shifted"]
		if shiftedChanged {
			err = VolumeUsedByInstanceDevices(b.state, b.name, projectName, &curVol.StorageVolume, true, func(dbInst db.InstanceArgs, project api.Project, usedByDevices []string) error {
				inst, err := instance.Load(b.state, dbInst, project)
				if err != nil {
					return err
				}

				// Confirm that no running instances are using it when changing shifted state.
				if inst.IsRunning() {
					return api.StatusErrorf(http.StatusConflict, "Cannot modify shifting with running instances using the volume")
				}

				return nil
			})
			if err != nil {
				return err
			}
		}

		sharedVolume, ok := changedConfig["security.shared"]
		if ok && util.IsFalseOrEmpty(sharedVolume) {
			var usedByProfileDevices []api.Profile

			err = VolumeUsedByProfileDevices(b.state, b.name, projectName, &curVol.StorageVolume, func(profileID int64, profile api.Profile, project api.Project, usedByDevices []string) error {
				usedByProfileDevices = append(usedByProfileDevices, profile)

				return nil
			})
			if err != nil {
				return err
			}

			if len(usedByProfileDevices) > 0 {
				return errors.New("Cannot un-share custom storage block volume if attached to profile")
			}

			var usedByInstanceDevices []string

			err = VolumeUsedByInstanceDevices(b.state, b.name, projectName, &curVol.StorageVolume, true, func(inst db.InstanceArgs, project api.Project, usedByDevices []string) error {
				usedByInstanceDevices = append(usedByInstanceDevices, inst.Name)

				return nil
			})
			if err != nil {
				return err
			}

			if len(usedByInstanceDevices) > 1 {
				return errors.New("Cannot un-share custom storage block volume if attached to more than one instance")
			}
		}

		followInstance, ok := changedConfig["migration.follow_instance"]
		if ok && util.IsTrue(followInstance) {
			err = VolumeUsedByProfileDevices(b.state, b.name, projectName, &curVol.StorageVolume, func(profileID int64, profile api.Profile, project api.Project, usedByDevices []string) error {
				return errors.New("Cannot set migration.follow_instance on a custom storage volume attached to a profile")
			})
			if err != nil {
				return err
			}

			usedByInstances := 0
			err = VolumeUsedByInstanceDevices(b.state, b.name, projectName, &curVol.StorageVolume, true, func(inst db.InstanceArgs, project api.Project, usedByDevices []string) error {
				if inst.Type != instancetype.VM {
					return errors.New("Cannot set migration.follow_instance on a custom storage volume attached to a container")
				}

				usedByInstances++

				return nil
			})
			if err != nil {
				return err
			}

			if usedByInstances > 1 {
				return errors.New("Cannot set migration.follow_instance on a custom storage volume attached to more than one instance")
			}
		}

		curVol := b.GetVolume(drivers.VolumeTypeCustom, contentType, volStorageName, curVol.Config)
		if !userOnly {
			err = b.driver.UpdateVolume(curVol, changedConfig)
			if err != nil {
				return err
			}
		}
	}

	// Unset idmap keys if volume is unmapped.
	if util.IsTrue(newConfig["security.unmapped"]) {
		delete(newConfig, "volatile.idmap.last")
		delete(newConfig, "volatile.idmap.next")
	}

	// Update the database before notifying the instances, as the storage has already been changed.
	if len(changedConfig) != 0 || newDesc != curVol.Description {
		err = b.state.DB.Cluster.Transaction(context.TODO(), func(ctx context.Context, tx *db.ClusterTx) error {
			return tx.UpdateStoragePoolVolume(ctx, projectName, volName, db.StoragePoolVolumeTypeCustom, b.ID(), newDesc, newConfig)
		})
		if err != nil {
			return err
		}
	}

	// Notify instances of disk size changes as needed.
	newSize, ok := changedConfig["size"]
	if len(changedConfig) == 0 && newDesc == curVol.Description {
		// Repeating a request completes a resize that failed after its size was recorded.
		newSize, ok = newConfig["size"]
	}

	if ok && newSize != "" && contentType == drivers.ContentTypeBlock {
		// Get the disk size in bytes.
		size, err := units.ParseByteSizeString(newSize)
		if err != nil {
			return err
		}

		type instDevice struct {
			args    db.InstanceArgs
			devices []string
		}

		instDevices := []instDevice{}
		err = VolumeUsedByInstanceDevices(b.state, b.name, projectName, &curVol.StorageVolume, true, func(dbInst db.InstanceArgs, project api.Project, usedByDevices []string) error {
			if dbInst.Type != instancetype.VM {
				return nil
			}

			instDevices = append(instDevices, instDevice{args: dbInst, devices: usedByDevices})
			return nil
		})
		if err != nil {
			return err
		}

		// The qcow2 image is grown here unless a running QEMU may hold it, which grows it over QMP.
		growImage := true

		for _, entry := range instDevices {
			c, err := ConnectIfInstanceIsRemote(b.state, entry.args.Project, entry.args.Name, nil)
			if err != nil {
				return err
			}

			if c != nil {
				// A VM on another member may be running there, so its image is not grown from here.
				growImage = false

				// Send a remote notification.
				devs := []string{}
				for _, devName := range entry.devices {
					devs = append(devs, fmt.Sprintf("%s:%#x", devName, size))
				}

				uri := fmt.Sprintf("/internal/virtual-machines/%d/onresize?devices=%s&pool=%s&volume_project=%s&volume=%s", entry.args.ID, strings.Join(devs, ","), url.QueryEscape(b.name), url.QueryEscape(projectName), url.QueryEscape(volName))
				_, _, err := c.RawQuery("GET", uri, nil, "")
				if err != nil {
					return err
				}
			} else {
				// Update the local instance.
				inst, err := instance.LoadByProjectAndName(b.state, entry.args.Project, entry.args.Name)
				if err != nil {
					return err
				}

				if !inst.IsRunning() {
					// A VM that is not cleanly stopped may still have a QEMU process holding the image.
					if inst.State() != strings.ToUpper(api.Stopped.String()) {
						growImage = false
					}

					continue
				}

				growImage = false

				for _, devName := range entry.devices {
					runConf := deviceConfig.RunConfig{}
					runConf.Mounts = []deviceConfig.MountEntryItem{
						{
							DevName: devName,
							Size:    size,
						},
					}

					err = inst.DeviceEventHandler(&runConf)
					if err != nil {
						return err
					}
				}
			}
		}

		if growImage && drivers.IsQcow2Block(newVol) {
			err = b.qcow2Resize(nil, newVol, newSize, op)
			if errors.Is(err, drivers.ErrCannotBeShrunk) && len(changedConfig) != 0 {
				// Repeating the request can't complete it, so don't keep a size the disk never gets.
				newConfig = maps.Clone(newConfig)
				newConfig["size"] = curVol.Config["size"]
				errRestore := b.state.DB.Cluster.Transaction(context.TODO(), func(ctx context.Context, tx *db.ClusterTx) error {
					return tx.UpdateStoragePoolVolume(ctx, projectName, volName, db.StoragePoolVolumeTypeCustom, b.ID(), newDesc, newConfig)
				})

				return errors.Join(err, errRestore)
			}

			if err != nil {
				return err
			}
		}
	}

	b.state.Events.SendLifecycle(projectName, lifecycle.StorageVolumeUpdated.Event(newVol, string(newVol.Type()), projectName, op, nil))

	return nil
}

// UpdateCustomVolumeSnapshot updates the description of a custom volume snapshot.
// Volume config is not allowed to be updated and will return an error.
func (b *backend) UpdateCustomVolumeSnapshot(projectName string, volName string, newDesc string, newConfig map[string]string, newExpiryDate time.Time, op *operations.Operation) error {
	l := b.logger.AddContext(logger.Ctx{"project": projectName, "volName": volName, "newDesc": newDesc, "newConfig": newConfig, "newExpiryDate": newExpiryDate})
	l.Debug("UpdateCustomVolumeSnapshot started")
	defer l.Debug("UpdateCustomVolumeSnapshot finished")

	if !internalInstance.IsSnapshot(volName) {
		return errors.New("Volume must be a snapshot")
	}

	// Get current config to compare what has changed.
	curVol, err := VolumeDBGet(b, projectName, volName, drivers.VolumeTypeCustom)
	if err != nil {
		return err
	}

	var curExpiryDate time.Time

	err = b.state.DB.Cluster.Transaction(context.TODO(), func(ctx context.Context, tx *db.ClusterTx) error {
		curExpiryDate, err = tx.GetStorageVolumeSnapshotExpiry(ctx, curVol.ID)

		return err
	})
	if err != nil {
		return err
	}

	if newConfig != nil {
		changedConfig, _ := b.detectChangedConfig(curVol.Config, newConfig)
		if len(changedConfig) != 0 {
			return errors.New("Volume config is not editable")
		}
	}

	// Update the database if description changed. Use current config.
	if newDesc != curVol.Description || newExpiryDate != curExpiryDate {
		err = b.state.DB.Cluster.Transaction(context.TODO(), func(ctx context.Context, tx *db.ClusterTx) error {
			return tx.UpdateStorageVolumeSnapshot(ctx, projectName, volName, db.StoragePoolVolumeTypeCustom, b.ID(), newDesc, curVol.Config, newExpiryDate)
		})
		if err != nil {
			return err
		}
	}

	vol := b.GetVolume(drivers.VolumeTypeCustom, drivers.ContentType(curVol.ContentType), curVol.Name, curVol.Config)
	b.state.Events.SendLifecycle(projectName, lifecycle.StorageVolumeSnapshotUpdated.Event(vol, string(vol.Type()), projectName, op, nil))

	return nil
}

// DeleteCustomVolume removes a custom volume and its snapshots.
func (b *backend) DeleteCustomVolume(projectName string, volName string, op *operations.Operation) error {
	l := b.logger.AddContext(logger.Ctx{"project": projectName, "volName": volName})
	l.Debug("DeleteCustomVolume started")
	defer l.Debug("DeleteCustomVolume finished")

	// Wait for any in-progress operation still putting this volume's content in place.
	volOpUnlock, volOpErr := b.lockCustomVolume(projectName, volName)
	if volOpErr != nil {
		return volOpErr
	}

	volOpUnlock()

	_, _, isSnap := api.GetParentAndSnapshotName(volName)
	if isSnap {
		return errors.New("Volume name cannot be a snapshot")
	}

	// Retrieve a list of snapshots.
	snapshots, err := VolumeDBSnapshotsGet(b, projectName, volName, drivers.VolumeTypeCustom)
	if err != nil {
		return err
	}

	// Find the other members holding a shared volume's stored backups, before deleting anything.
	var backupNames []string
	if b.state.ServerClustered && b.driver.Info().Remote {
		err = b.state.DB.Cluster.Transaction(context.TODO(), func(ctx context.Context, tx *db.ClusterTx) error {
			backupNames, err = tx.GetStoragePoolVolumeBackupsNames(ctx, projectName, volName, b.ID())
			return err
		})
		if err != nil {
			return err
		}
	}

	holders, err := b.backupFileHolders(backupNames, func(name string) string {
		return internalUtil.VarPath("backups", "custom", b.name, project.StorageVolume(projectName, name))
	}, func(name string) string {
		_, backupName, _ := api.GetParentAndSnapshotName(name)
		return api.NewURL().Path(version.APIVersion, "storage-pools", b.name, "volumes", "custom", volName, "backups", backupName).Project(projectName).String()
	})
	if err != nil {
		return err
	}

	// Remove each snapshot.
	for _, snapshot := range snapshots {
		err = b.DeleteCustomVolumeSnapshot(projectName, snapshot.Name, op)
		if err != nil {
			return err
		}
	}

	// Get the volume name on storage.
	volStorageName := project.StorageVolume(projectName, volName)

	// Get the volume.
	curVol, err := VolumeDBGet(b, projectName, volName, drivers.VolumeTypeCustom)
	if err != nil {
		return err
	}

	// Get the content type.
	dbContentType, err := VolumeContentTypeNameToContentType(curVol.ContentType)
	if err != nil {
		return err
	}

	contentType, err := VolumeDBContentTypeToContentType(dbContentType)
	if err != nil {
		return err
	}

	// There's no need to pass config as it's not needed when deleting a volume.
	vol := b.GetVolume(drivers.VolumeTypeCustom, contentType, volStorageName, nil)

	// Forcefully stop any forkfile process if running.
	vol.StopForkfile()

	// Delete the volume from the storage device. Must come after snapshots are removed.
	volExists, err := b.driver.HasVolume(vol)
	if err != nil {
		return err
	}

	if volExists {
		err = b.driver.DeleteVolume(vol, op)
		if err != nil {
			return err
		}
	}

	// Have the other members holding stored backups delete them.
	for name, holder := range holders {
		_, backupName, _ := api.GetParentAndSnapshotName(name)
		op, err := holder.UseProject(projectName).DeleteStorageVolumeBackup(b.name, volName, backupName)
		err = b.handOffBackup(name, holder, op, err, true)
		if err != nil {
			return err
		}
	}

	// Remove backups directory for volume.
	backupsPath := internalUtil.VarPath("backups", "custom", b.name, project.StorageVolume(projectName, volName))
	if util.PathExists(backupsPath) {
		err := os.RemoveAll(backupsPath)
		if err != nil {
			return err
		}
	}

	// Finally, remove the volume record from the database.
	err = VolumeDBDelete(b, projectName, volName, vol.Type())
	if err != nil {
		return err
	}

	var location string
	if b.state.ServerClustered && !b.Driver().Info().Remote {
		location = b.state.ServerName
	}

	// Record volume deletion with authorizer.
	err = b.state.Authorizer.DeleteStoragePoolVolume(b.state.ShutdownCtx, projectName, b.Name(), vol.Type().Singular(), volName, location)
	if err != nil {
		logger.Error("Failed to remove storage volume from authorizer", logger.Ctx{"name": volName, "type": vol.Type(), "pool": b.Name(), "project": projectName, "error": err})
	}

	b.state.Events.SendLifecycle(projectName, lifecycle.StorageVolumeDeleted.Event(vol, string(vol.Type()), projectName, op, nil))

	return nil
}

// RebuildCustomVolume wipes a custom volume and re-creates an empty one with the same configuration.
// It is only allowed when the volume has no snapshots and is not used by any running instance.
func (b *backend) RebuildCustomVolume(projectName string, volName string, op *operations.Operation) error {
	l := b.logger.AddContext(logger.Ctx{"project": projectName, "volName": volName})
	l.Debug("RebuildCustomVolume started")
	defer l.Debug("RebuildCustomVolume finished")

	// Hold the operation lock while the volume's content is put in place.
	volOpUnlock, volOpErr := b.holdCustomVolume(projectName, volName)
	if volOpErr != nil {
		return volOpErr
	}

	defer volOpUnlock()

	err := b.isStatusReady()
	if err != nil {
		return err
	}

	if internalInstance.IsSnapshot(volName) {
		return errors.New("Volume name cannot be a snapshot")
	}

	// Get the volume.
	curVol, err := VolumeDBGet(b, projectName, volName, drivers.VolumeTypeCustom)
	if err != nil {
		return err
	}

	// Check that the volume has no snapshots.
	snapshots, err := VolumeDBSnapshotsGet(b, projectName, volName, drivers.VolumeTypeCustom)
	if err != nil {
		return err
	}

	if len(snapshots) > 0 {
		return errors.New("Cannot rebuild custom volume with snapshots")
	}

	// Check that the volume isn't in use by running instances.
	err = VolumeUsedByInstanceDevices(b.state, b.Name(), projectName, &curVol.StorageVolume, true, func(dbInst db.InstanceArgs, project api.Project, usedByDevices []string) error {
		inst, err := instance.Load(b.state, dbInst, project)
		if err != nil {
			return err
		}

		if inst.IsRunning() {
			return errors.New("Cannot rebuild custom volume used by running instances")
		}

		return nil
	})
	if err != nil {
		return err
	}

	// Get the content type.
	dbContentType, err := VolumeContentTypeNameToContentType(curVol.ContentType)
	if err != nil {
		return err
	}

	contentType, err := VolumeDBContentTypeToContentType(dbContentType)
	if err != nil {
		return err
	}

	// Get the volume name on storage.
	volStorageName := project.StorageVolume(projectName, volName)
	vol := b.GetVolume(drivers.VolumeTypeCustom, contentType, volStorageName, curVol.Config)

	// Forcefully stop any forkfile process if running.
	vol.StopForkfile()

	// Delete the underlying storage volume if it exists.
	volExists, err := b.driver.HasVolume(vol)
	if err != nil {
		return err
	}

	if volExists {
		err = b.driver.DeleteVolume(vol, op)
		if err != nil {
			return err
		}
	}

	// Re-create the empty custom volume on the storage device.
	err = b.driver.CreateVolume(vol, nil, op)
	if err != nil {
		return err
	}

	b.state.Events.SendLifecycle(projectName, lifecycle.StorageVolumeUpdated.Event(vol, string(vol.Type()), projectName, op, nil))

	return nil
}

// GetCustomVolumeDisk returns the location of the disk.
func (b *backend) GetCustomVolumeDisk(projectName, volName string) (string, error) {
	volume, err := VolumeDBGet(b, projectName, volName, drivers.VolumeTypeCustom)
	if err != nil {
		return "", err
	}

	// Get the volume name on storage.
	volStorageName := project.StorageVolume(projectName, volName)

	// There's no need to pass config as it's not needed when getting the volume usage.
	vol := b.GetVolume(drivers.VolumeTypeCustom, drivers.ContentType(volume.ContentType), volStorageName, nil)

	return b.driver.GetVolumeDiskPath(vol)
}

// GetCustomVolumeUsage returns the disk space used by the custom volume.
func (b *backend) GetCustomVolumeUsage(projectName, volName string) (*VolumeUsage, error) {
	err := b.isStatusReady()
	if err != nil {
		return nil, err
	}

	volume, err := VolumeDBGet(b, projectName, volName, drivers.VolumeTypeCustom)
	if err != nil {
		return nil, err
	}

	val := VolumeUsage{}

	// Get the volume name on storage.
	volStorageName := project.StorageVolume(projectName, volName)

	// There's no need to pass config as it's not needed when getting the volume usage (the total size is
	// read from the DB record below instead).
	vol := b.GetVolume(drivers.VolumeTypeCustom, drivers.ContentType(volume.ContentType), volStorageName, nil)

	// Get the usage.
	size, err := b.driver.GetVolumeUsage(vol)
	if err != nil && !errors.Is(err, drivers.ErrNotSupported) {
		return nil, err
	}

	if err != nil {
		val.Used = -1
	} else {
		val.Used = size
	}

	// Get the total size.
	sizeStr, ok := volume.Config["size"]
	if ok {
		total, err := units.ParseByteSizeString(sizeStr)
		if err != nil {
			return nil, err
		}

		if total >= 0 {
			val.Total = total
		}
	}

	return &val, nil
}

// MountCustomVolume mounts a custom volume.
func (b *backend) MountCustomVolume(projectName, volName string, op *operations.Operation) (*MountInfo, error) {
	return b.mountCustomVolume(projectName, volName, nil, op)
}

// mountCustomVolume mounts a custom volume, or counts the mounts of its given running user again.
func (b *backend) mountCustomVolume(projectName, volName string, user func() (instance.Instance, string, error), op *operations.Operation) (*MountInfo, error) {
	l := b.logger.AddContext(logger.Ctx{"project": projectName, "volName": volName})
	l.Debug("MountCustomVolume started")
	defer l.Debug("MountCustomVolume finished")

	// Wait for any in-progress operation still putting this volume's content in place.
	volOpUnlock, volOpErr := b.lockCustomVolume(projectName, volName)
	if volOpErr != nil {
		return nil, volOpErr
	}

	volOpUnlock()

	err := b.isStatusReady()
	if err != nil {
		return nil, err
	}

	volume, err := VolumeDBGet(b, projectName, volName, drivers.VolumeTypeCustom)
	if err != nil {
		return nil, err
	}

	// Get the volume name on storage.
	volStorageName := project.StorageVolume(projectName, volName)
	vol := b.GetVolume(drivers.VolumeTypeCustom, drivers.ContentType(volume.ContentType), volStorageName, volume.Config)

	err = b.checkBlockFormat(projectName, volName, vol, op)
	if err != nil {
		return nil, err
	}

	registering := user != nil
	if !registering {
		user = func() (instance.Instance, string, error) { return b.volumeUsedByRunningInstance(volume, projectName) }
	}

	// Perform the mount.
	mountInfo := &MountInfo{Qcow2: drivers.IsQcow2Block(vol)}
	release, err := b.mountDisk(snapshotDisk{vol: vol, projectName: projectName, user: user}, registering, op)
	if err != nil {
		return nil, err
	}

	reverter := revert.New()
	defer reverter.Fail()

	reverter.Add(release)

	// Only block volumes have a qcow2 image, filesystem volumes just inherit the key from the pool.
	var backingPaths []string
	if vol.IsCustomBlock() && vol.Config()["block.type"] == drivers.BlockVolumeTypeQcow2 {
		// Get the location of the disk block device.
		diskPath, err := b.driver.GetVolumeDiskPath(vol)
		if err != nil {
			return nil, err
		}

		// Fetch backing chain for a qcow2 formatted volume.
		backingPaths, mountInfo.VolumePaths, err = b.qcow2BackingPaths(vol, diskPath, projectName)
		if err != nil {
			return nil, err
		}
	}

	l.Debug("Clustom volume backing paths", logger.Ctx{"backingPaths": backingPaths})

	mountInfo.BackingPath = append(mountInfo.BackingPath, backingPaths...)

	reverter.Success() // From here on it is up to caller to call UnmountCustomVolume() when done.

	// Handle delegation.
	if b.driver.CanDelegateVolume(vol) {
		mountInfo.PostHooks = append(mountInfo.PostHooks, func(inst instance.Instance) error {
			pid := inst.InitPID()

			// Only apply to running instances.
			if pid < 1 {
				return nil
			}

			return b.driver.DelegateVolume(vol, pid)
		})
	}

	return mountInfo, nil
}

// UnmountCustomVolume unmounts a custom volume.
func (b *backend) UnmountCustomVolume(projectName, volName string, op *operations.Operation) (bool, error) {
	l := b.logger.AddContext(logger.Ctx{"project": projectName, "volName": volName})
	l.Debug("UnmountCustomVolume started")
	defer l.Debug("UnmountCustomVolume finished")

	volume, err := VolumeDBGet(b, projectName, volName, drivers.VolumeTypeCustom)
	if err != nil {
		return false, err
	}

	// Get the volume name on storage.
	volStorageName := project.StorageVolume(projectName, volName)
	vol := b.GetVolume(drivers.VolumeTypeCustom, drivers.ContentType(volume.ContentType), volStorageName, volume.Config)

	disk := snapshotDisk{vol: vol, projectName: projectName}
	layers, err := b.qcow2Layers(disk)
	if err != nil {
		return false, err
	}

	// Unmount everything even if one unmount fails, and return the first error.
	firstErr := b.unmountDiskLayers(disk, layers, op)

	ourUnmount, err := b.driver.UnmountVolume(vol, false, op)
	if firstErr != nil {
		return false, firstErr
	}

	return ourUnmount, err
}

// ImportCustomVolume takes an existing custom volume on the storage backend and ensures that the DB records,
// volume directories and symlinks are restored as needed to make it operational with Incus.
// Used during the recovery import stage.
func (b *backend) ImportCustomVolume(projectName string, poolVol *backupConfig.Config, op *operations.Operation) (revert.Hook, error) {
	if poolVol.Volume == nil {
		return nil, errors.New("Invalid pool volume config supplied")
	}

	l := b.logger.AddContext(logger.Ctx{"project": projectName, "volName": poolVol.Volume.Name})
	l.Debug("ImportCustomVolume started")
	defer l.Debug("ImportCustomVolume finished")

	reverter := revert.New()
	defer reverter.Fail()

	// Copy volume config from backup file if present (so VolumeDBCreate can safely modify the copy if needed).
	volumeConfig := util.CloneMap(poolVol.Volume.Config)

	// Validate config and create database entry for restored storage volume.
	err := VolumeDBCreate(b, projectName, poolVol.Volume.Name, poolVol.Volume.Description, drivers.VolumeTypeCustom, false, volumeConfig, poolVol.Volume.CreatedAt, time.Time{}, drivers.ContentType(poolVol.Volume.ContentType), false, true)
	if err != nil {
		return nil, err
	}

	reverter.Add(func() { _ = VolumeDBDelete(b, projectName, poolVol.Volume.Name, drivers.VolumeTypeCustom) })

	// Create the storage volume snapshot DB records.
	for _, poolVolSnap := range poolVol.VolumeSnapshots {
		fullSnapName := drivers.GetSnapshotVolumeName(poolVol.Volume.Name, poolVolSnap.Name)

		// Copy volume config from backup file if present
		// (so VolumeDBCreate can safely modify the copy if needed).
		snapVolumeConfig := util.CloneMap(poolVolSnap.Config)

		// Validate config and create database entry for restored storage volume.
		err = VolumeDBCreate(b, projectName, fullSnapName, poolVolSnap.Description, drivers.VolumeTypeCustom, true, snapVolumeConfig, poolVolSnap.CreatedAt, time.Time{}, drivers.ContentType(poolVolSnap.ContentType), false, true)
		if err != nil {
			return nil, err
		}

		reverter.Add(func() { _ = VolumeDBDelete(b, projectName, fullSnapName, drivers.VolumeTypeCustom) })
	}

	// Get the volume name on storage.
	volStorageName := project.StorageVolume(projectName, poolVol.Volume.Name)
	vol := b.GetVolume(drivers.VolumeTypeCustom, drivers.ContentType(poolVol.Volume.ContentType), volStorageName, volumeConfig)

	// Create the mount path if needed.
	err = vol.EnsureMountPath(false)
	if err != nil {
		return nil, err
	}

	// Create snapshot mount paths and snapshot parent directory if needed.
	for _, poolVolSnap := range poolVol.VolumeSnapshots {
		l.Debug("Ensuring instance snapshot mount path", logger.Ctx{"snapshot": poolVolSnap.Name})

		snapVol, err := vol.NewSnapshot(poolVolSnap.Name)
		if err != nil {
			return nil, err
		}

		err = snapVol.EnsureMountPath(false)
		if err != nil {
			return nil, err
		}
	}

	cleanup := reverter.Clone().Fail
	reverter.Success()
	return cleanup, err
}

// CreateCustomVolumeSnapshot creates a snapshot of a custom volume.
func (b *backend) CreateCustomVolumeSnapshot(projectName, volName string, newSnapshotName string, newExpiryDate time.Time, instanceStateful bool, op *operations.Operation) error {
	return b.createCustomVolumeSnapshot(projectName, volName, newSnapshotName, newExpiryDate, instanceStateful, nil, op)
}

// lockCustomSnapshot finds the live disk and excludes NBD exports during a standalone snapshot change.
func (b *backend) lockCustomSnapshot(vol *db.StorageVolume, projectName string) (instance.Instance, string, func(), error) {
	if vol.Config["block.type"] != drivers.BlockVolumeTypeQcow2 {
		return nil, "", func() {}, nil
	}

	inst, devName, err := b.volumeUsedByRunningInstance(vol, projectName)
	if err != nil {
		return nil, "", nil, err
	}

	// The instance snapshot operation already holds the lock for dependent volumes, and a VM whose QEMU has ended has no export left.
	if inst == nil || inst.Type() != instancetype.VM || util.IsTrue(vol.Config["dependent"]) || operationlock.Get(inst.Project().Name, inst.Name()).ProcessEnded() {
		return inst, devName, func() {}, nil
	}

	unlock, err := NBDOperationLock(inst.Project().Name, inst.Name(), 0)
	if err != nil {
		return nil, "", nil, ErrSnapshotNBD
	}

	return inst, devName, unlock, nil
}

// createCustomVolumeSnapshot creates a snapshot of a custom volume, as part of the batch if any.
func (b *backend) createCustomVolumeSnapshot(projectName, volName string, newSnapshotName string, newExpiryDate time.Time, instanceStateful bool, batch *qcow2SnapshotBatch, op *operations.Operation) error {
	l := b.logger.AddContext(logger.Ctx{"project": projectName, "volName": volName, "newSnapshotName": newSnapshotName, "newExpiryDate": newExpiryDate})
	l.Debug("CreateCustomVolumeSnapshot started")
	defer l.Debug("CreateCustomVolumeSnapshot finished")

	if internalInstance.IsSnapshot(volName) {
		return errors.New("Volume does not support snapshots")
	}

	if internalInstance.IsSnapshot(newSnapshotName) {
		return errors.New("Snapshot name is not a valid snapshot name")
	}

	// The name ends up in paths and can come from a pattern.
	err := validateSnapshotPathName(newSnapshotName)
	if err != nil {
		return fmt.Errorf("Invalid snapshot name: %w", err)
	}

	fullSnapshotName := drivers.GetSnapshotVolumeName(volName, newSnapshotName)

	// Check snapshot volume doesn't exist already.
	volume, err := VolumeDBGet(b, projectName, fullSnapshotName, drivers.VolumeTypeCustom)
	if err != nil && !response.IsNotFoundError(err) {
		return err
	} else if volume != nil {
		return api.StatusErrorf(http.StatusConflict, "Snapshot by that name already exists")
	}

	// Wait for other creations and deletions of the volume's snapshots before reading its state.
	unlock, err := b.lockVolumeSnapshots(drivers.VolumeTypeCustom, project.StorageVolume(projectName, volName))
	if err != nil {
		return err
	}

	// A batched volume isn't switched until the batch is committed, keep it locked until then.
	if batch != nil {
		batch.unlocks = append(batch.unlocks, unlock)
	} else {
		defer unlock()
	}

	// Load parent volume information and check it exists.
	parentVol, err := VolumeDBGet(b, projectName, volName, drivers.VolumeTypeCustom)
	if err != nil {
		if response.IsNotFoundError(err) {
			return api.StatusErrorf(http.StatusNotFound, "Parent volume doesn't exist")
		}

		return err
	}

	volDBContentType, err := VolumeContentTypeNameToContentType(parentVol.ContentType)
	if err != nil {
		return err
	}

	contentType, err := VolumeDBContentTypeToContentType(volDBContentType)
	if err != nil {
		return err
	}

	if contentType != drivers.ContentTypeFS && contentType != drivers.ContentTypeBlock {
		return fmt.Errorf("Volume of content type %q does not support snapshots", contentType)
	}

	err = b.checkQcow2SnapshotMember(projectName, parentVol)
	if err != nil {
		return err
	}

	inst, devName, unlockNBD, err := b.lockCustomSnapshot(parentVol, projectName)
	if err != nil {
		return err
	}

	defer unlockNBD()

	// A pending block format check runs before the snapshot turns the volume's content into a layer.
	if parentVol.Config["block.type"] == drivers.BlockVolumeTypeQcow2 && util.IsTrue(parentVol.Config[drivers.BlockFormatCheckKey]) {
		checkVol := b.GetVolume(drivers.VolumeTypeCustom, contentType, project.StorageVolume(projectName, volName), parentVol.Config)
		err = b.checkBlockFormatBeforeUse(projectName, volName, checkVol, nil, op)
		if err != nil {
			return err
		}

		// The snapshot holds the checked content.
		delete(parentVol.Config, drivers.BlockFormatCheckKey)
	}

	reverter := revert.New()
	defer reverter.Fail()

	// Validate config and create database entry for new storage volume.
	// Copy volume config from parent.
	err = VolumeDBCreate(b, projectName, fullSnapshotName, parentVol.Description, drivers.VolumeTypeCustom, true, parentVol.Config, time.Now().UTC(), newExpiryDate, drivers.ContentType(parentVol.ContentType), false, true)
	if err != nil {
		return err
	}

	reverter.Add(func() { _ = VolumeDBDelete(b, projectName, fullSnapshotName, drivers.VolumeTypeCustom) })

	// Get the volume name on storage.
	volStorageName := project.StorageVolume(projectName, fullSnapshotName)
	vol := b.GetVolume(drivers.VolumeTypeCustom, contentType, volStorageName, parentVol.Config)

	releaseLayer := func() {}
	if vol.IsCustomBlock() && inst != nil {
		releaseLayer = holdQcow2Layer(vol, reverter)
	}

	// Create the snapshot on the storage device.
	err = b.driver.CreateVolumeSnapshot(vol, op)
	if err != nil {
		return err
	}

	if parentVol.Config["block.type"] == drivers.BlockVolumeTypeQcow2 {
		// Get the parent volume.
		volStorageParentName := project.StorageVolume(projectName, volName)
		parentVolume := b.GetVolume(drivers.VolumeTypeCustom, contentType, volStorageParentName, parentVol.Config)

		reverter.Add(func() { _ = b.driver.Qcow2DeletionCleanup(vol, volStorageParentName) })

		// parentVol should already be prepared as an overlay by CreateVolumeSnapshot.
		// vol will be used as the base.
		undo, err := b.qcow2CreateSnapshot(parentVolume, vol, projectName, inst, devName, instanceStateful, batch, op)
		if err != nil {
			return err
		}

		if undo != nil {
			reverter.Add(undo)
		} else {
			reverter.Add(func() { _ = b.qcow2DeleteSnapshot(parentVolume, vol, projectName, inst, devName, nil) })
		}

		// A running VM has its own reference now.
		releaseLayer()

		// The batch switches the disk, until then this snapshot can only be reverted.
		if undo != nil {
			batch.reverter.Add(reverter.Clone().Fail)
		}
	}

	b.state.Events.SendLifecycle(projectName, lifecycle.StorageVolumeSnapshotCreated.Event(vol, string(vol.Type()), projectName, op, logger.Ctx{"type": vol.Type()}))

	reverter.Success()
	return nil
}

// RenameCustomVolumeSnapshot renames a custom volume.
func (b *backend) RenameCustomVolumeSnapshot(projectName, volName string, newSnapshotName string, op *operations.Operation) error {
	l := b.logger.AddContext(logger.Ctx{"project": projectName, "volName": volName, "newSnapshotName": newSnapshotName})
	l.Debug("RenameCustomVolumeSnapshot started")
	defer l.Debug("RenameCustomVolumeSnapshot finished")

	parentName, oldSnapshotName, isSnap := api.GetParentAndSnapshotName(volName)
	if !isSnap {
		return errors.New("Volume name must be a snapshot")
	}

	if internalInstance.IsSnapshot(newSnapshotName) {
		return errors.New("Invalid new snapshot name")
	}

	volume, err := VolumeDBGet(b, projectName, volName, drivers.VolumeTypeCustom)
	if err != nil {
		return err
	}

	// Get the parent volume.
	parentVolume, err := VolumeDBGet(b, projectName, parentName, drivers.VolumeTypeCustom)
	if err != nil {
		return err
	}

	err = b.checkQcow2SnapshotMember(projectName, parentVolume)
	if err != nil {
		return err
	}

	// Get the volume name on storage.
	volStorageName := project.StorageVolume(projectName, volName)

	vol := b.GetVolume(drivers.VolumeTypeCustom, drivers.ContentType(volume.ContentType), volStorageName, volume.Config)
	newVolName := drivers.GetSnapshotVolumeName(parentName, newSnapshotName)

	// Stop forkfile during the rename, it's found by name.
	forkfileUnlock, err := vol.LockForkfile()
	if err != nil {
		return err
	}

	defer forkfileUnlock()

	reverter := revert.New()
	defer reverter.Fail()

	running := false
	if parentVolume.Config["block.type"] == drivers.BlockVolumeTypeQcow2 {
		inst, devName, err := b.volumeUsedByRunningInstance(parentVolume, projectName)
		if err != nil {
			return err
		}

		// A running instance keeps its qcow2 snapshots mounted under their name.
		running = inst != nil
		if running {
			err = b.qcow2CheckRunningChain(inst, vol, projectName, parentName, devName)
			if err != nil {
				return err
			}

			mountedVol := b.GetVolume(drivers.VolumeTypeCustom, drivers.ContentType(volume.ContentType), volStorageName, parentVolume.Config)
			err = b.qcow2UnmountRunningSnapshot(mountedVol, op)
			if err != nil {
				return err
			}

			reverter.Add(func() { _ = b.driver.MountVolumeSnapshot(mountedVol, op) })
		}

		parentVol := b.GetVolume(drivers.VolumeTypeCustom, drivers.ContentType(parentVolume.ContentType), project.StorageVolume(projectName, parentName), parentVolume.Config)
		cleanup, err := b.qcow2RenameSnapshot(parentVol, vol, newVolName, projectName, inst, devName, op)
		if err != nil {
			return err
		}

		reverter.Add(cleanup)
	}

	err = b.driver.RenameVolumeSnapshot(vol, newSnapshotName, op)
	if err != nil {
		return err
	}

	newVolStorageName := project.StorageVolume(projectName, newVolName)
	reverter.Add(func() {
		newVol := b.GetVolume(drivers.VolumeTypeCustom, drivers.ContentType(volume.ContentType), newVolStorageName, nil)
		_ = b.driver.RenameVolumeSnapshot(newVol, oldSnapshotName, op)
	})

	if running {
		newVol := b.GetVolume(drivers.VolumeTypeCustom, drivers.ContentType(volume.ContentType), newVolStorageName, parentVolume.Config)
		err = b.driver.MountVolumeSnapshot(newVol, op)
		if err != nil {
			return err
		}

		reverter.Add(func() { _ = b.qcow2UnmountRunningSnapshot(newVol, op) })
	}

	err = b.state.DB.Cluster.Transaction(context.TODO(), func(ctx context.Context, tx *db.ClusterTx) error {
		return tx.RenameStoragePoolVolume(ctx, projectName, volName, newVolName, db.StoragePoolVolumeTypeCustom, b.ID())
	})
	if err != nil {
		return err
	}

	reverter.Success()

	b.state.Events.SendLifecycle(projectName, lifecycle.StorageVolumeSnapshotRenamed.Event(vol, string(vol.Type()), projectName, op, logger.Ctx{"old_name": oldSnapshotName}))

	return nil
}

// DeleteCustomVolumeSnapshot removes a custom volume snapshot.
func (b *backend) DeleteCustomVolumeSnapshot(projectName, volName string, op *operations.Operation) error {
	l := b.logger.AddContext(logger.Ctx{"project": projectName, "volName": volName})
	l.Debug("DeleteCustomVolumeSnapshot started")
	defer l.Debug("DeleteCustomVolumeSnapshot finished")

	parentName, _, isSnap := api.GetParentAndSnapshotName(volName)

	if !isSnap {
		return errors.New("Volume name must be a snapshot")
	}

	// Wait for other creations and deletions of the volume's snapshots before reading its state.
	unlock, err := b.lockVolumeSnapshots(drivers.VolumeTypeCustom, project.StorageVolume(projectName, parentName))
	if err != nil {
		return err
	}

	defer unlock()

	return b.deleteCustomVolumeSnapshotLocked(projectName, volName, op)
}

// deleteCustomVolumeSnapshotLocked removes a custom volume snapshot, its caller holds the lock of the volume's snapshots.
func (b *backend) deleteCustomVolumeSnapshotLocked(projectName, volName string, op *operations.Operation) error {
	parentName, _, _ := api.GetParentAndSnapshotName(volName)

	// Get the volume.
	volume, err := VolumeDBGet(b, projectName, volName, drivers.VolumeTypeCustom)
	if err != nil {
		return err
	}

	// Get the parent volume.
	parentVolume, err := VolumeDBGet(b, projectName, parentName, drivers.VolumeTypeCustom)
	if err != nil {
		return err
	}

	err = b.checkQcow2SnapshotMember(projectName, parentVolume)
	if err != nil {
		return err
	}

	_, _, unlockNBD, err := b.lockCustomSnapshot(parentVolume, projectName)
	if err != nil {
		return err
	}

	defer unlockNBD()

	// Get the content type.
	dbContentType, err := VolumeContentTypeNameToContentType(volume.ContentType)
	if err != nil {
		return err
	}

	contentType, err := VolumeDBContentTypeToContentType(dbContentType)
	if err != nil {
		return err
	}

	// Get the volume name on storage.
	volStorageName := project.StorageVolume(projectName, volName)

	vol := b.GetVolume(drivers.VolumeTypeCustom, contentType, volStorageName, volume.Config)

	// Delete the snapshot from the storage device.
	// Must come before DB VolumeDBDelete so that the volume ID is still available.
	disk := snapshotDisk{
		vol:         b.GetVolume(drivers.VolumeTypeCustom, contentType, project.StorageVolume(projectName, parentName), parentVolume.Config),
		projectName: projectName,
		user: func() (instance.Instance, string, error) {
			return b.volumeUsedByRunningInstance(parentVolume, projectName)
		},
	}

	volExists, err := b.prepareSnapshotDeletion(disk, vol, op)
	if err != nil {
		return err
	}

	if volExists {
		if parentVolume.Config["block.type"] == drivers.BlockVolumeTypeQcow2 {
			inst, devName, err := disk.user()
			if err != nil {
				return err
			}

			err = b.qcow2DeleteSnapshot(disk.vol, vol, projectName, inst, devName, op)
			if err != nil {
				return err
			}
		} else {
			err := b.driver.DeleteVolumeSnapshot(vol, op)
			if err != nil {
				return err
			}
		}
	} else if disk.layered() {
		// A merge finished while the mounts of a running instance were counted left the snapshot's reference under its old name.
		vol.MountRefCountDecrement()
	}

	// Remove the snapshot volume record from the database.
	err = VolumeDBDelete(b, projectName, volName, vol.Type())
	if err != nil {
		return err
	}

	b.state.Events.SendLifecycle(projectName, lifecycle.StorageVolumeSnapshotDeleted.Event(vol, string(vol.Type()), projectName, op, nil))

	return nil
}

// RestoreCustomVolume restores the data of a custom volume from a snapshot, and gives it its configured size again with applySize.
func (b *backend) RestoreCustomVolume(projectName, volName string, snapshotName string, applySize bool, op *operations.Operation) error {
	l := b.logger.AddContext(logger.Ctx{"project": projectName, "volName": volName, "snapshotName": snapshotName})
	l.Debug("RestoreCustomVolume started")
	defer l.Debug("RestoreCustomVolume finished")

	// Hold the operation lock while the volume's content is put in place.
	volOpUnlock, volOpErr := b.holdCustomVolume(projectName, volName)
	if volOpErr != nil {
		return volOpErr
	}

	defer volOpUnlock()

	// Quick checks.
	if internalInstance.IsSnapshot(volName) {
		return errors.New("Volume cannot be snapshot")
	}

	if internalInstance.IsSnapshot(snapshotName) {
		return errors.New("Invalid snapshot name")
	}

	// Keep other changes of the volume's snapshots out until the volume is complete.
	unlock, err := b.lockVolumeSnapshots(drivers.VolumeTypeCustom, project.StorageVolume(projectName, volName))
	if err != nil {
		return err
	}

	defer unlock()

	// Get current volume.
	curVol, err := VolumeDBGet(b, projectName, volName, drivers.VolumeTypeCustom)
	if err != nil {
		return err
	}

	// Check that the snapshot exists.
	_, err = VolumeDBGet(b, projectName, drivers.GetSnapshotVolumeName(volName, snapshotName), drivers.VolumeTypeCustom)
	if err != nil {
		return err
	}

	err = b.checkQcow2SnapshotMember(projectName, curVol)
	if err != nil {
		return err
	}

	// Check that the volume isn't in use by running instances.
	err = VolumeUsedByInstanceDevices(b.state, b.Name(), projectName, &curVol.StorageVolume, true, func(dbInst db.InstanceArgs, project api.Project, usedByDevices []string) error {
		inst, err := instance.Load(b.state, dbInst, project)
		if err != nil {
			return err
		}

		if inst.IsRunning() {
			return api.StatusErrorf(http.StatusConflict, "Cannot restore custom volume used by running instances")
		}

		return nil
	})
	if err != nil {
		return err
	}

	dbContentType, err := VolumeContentTypeNameToContentType(curVol.ContentType)
	if err != nil {
		return err
	}

	contentType, err := VolumeDBContentTypeToContentType(dbContentType)
	if err != nil {
		return err
	}

	// Get the volume name on storage.
	volStorageName := project.StorageVolume(projectName, volName)
	vol := b.GetVolume(drivers.VolumeTypeCustom, contentType, volStorageName, curVol.Config)

	deleteSnapshots := func(snapshots []string) error {
		for _, snapName := range snapshots {
			err := b.deleteCustomVolumeSnapshotLocked(projectName, fmt.Sprintf("%s/%s", volName, snapName), op)
			if err != nil {
				return err
			}
		}

		return nil
	}

	restore := func() error {
		if curVol.Config["block.type"] == drivers.BlockVolumeTypeQcow2 {
			fullSnapName := fmt.Sprintf("%s/%s", volName, snapshotName)
			snapVol := b.GetVolume(drivers.VolumeTypeCustom, contentType, project.StorageVolume(projectName, fullSnapName), curVol.Config)
			return b.qcow2RestoreSnapshotLocked(vol, snapVol, projectName, op)
		}

		return b.driver.RestoreVolume(vol, snapshotName, op)
	}

	err = restore()
	snapErr, ok := errors.AsType[drivers.ErrDeleteSnapshots](err)
	if ok {
		err = deleteSnapshots(snapErr.Snapshots)
		if err != nil {
			return err
		}

		// Now try again.
		err = restore()
	}

	if err != nil {
		return err
	}

	// Without a configured size some drivers would apply the pool's default.
	if applySize && curVol.Config["size"] != "" {
		err = b.applyCustomVolumeSize(vol, curVol.Config["size"], op)
		// The data is restored, a failed resize must not interrupt what the restore is part of.
		if err != nil {
			l.Warn("Failed resizing restored volume to its configured size", logger.Ctx{"size": curVol.Config["size"], "err": err})
		}
	}

	b.state.Events.SendLifecycle(projectName, lifecycle.StorageVolumeRestored.Event(vol, string(vol.Type()), projectName, op, logger.Ctx{"snapshot": snapshotName}))

	return nil
}

// applyCustomVolumeSize gives a custom volume the size, also to its qcow2 image. An empty size changes nothing, as some
// drivers would apply the pool's default.
func (b *backend) applyCustomVolumeSize(vol drivers.Volume, size string, op *operations.Operation) error {
	if size == "" {
		return nil
	}

	err := b.driver.SetVolumeQuota(vol, size, false, op)
	if err != nil {
		return err
	}

	return b.qcow2Resize(nil, vol, size, op)
}

// ApplyCustomVolumeSize gives a custom volume its recorded size again, as a restore does. Without one it's left as it is.
func (b *backend) ApplyCustomVolumeSize(projectName string, volName string, op *operations.Operation) error {
	curVol, err := VolumeDBGet(b, projectName, volName, drivers.VolumeTypeCustom)
	if err != nil {
		return err
	}

	if curVol.Config["size"] == "" {
		return nil
	}

	dbContentType, err := VolumeContentTypeNameToContentType(curVol.ContentType)
	if err != nil {
		return err
	}

	contentType, err := VolumeDBContentTypeToContentType(dbContentType)
	if err != nil {
		return err
	}

	vol := b.GetVolume(drivers.VolumeTypeCustom, contentType, project.StorageVolume(projectName, volName), curVol.Config)

	return b.applyCustomVolumeSize(vol, curVol.Config["size"], op)
}

// recordCustomVolumeSize writes the size of a custom volume into its record. With check, the project's limits are checked
// in the same transaction, as for the creation of a volume.
func (b *backend) recordCustomVolumeSize(projectName string, volName string, size string, check bool) error {
	return b.state.DB.Cluster.Transaction(b.state.ShutdownCtx, func(ctx context.Context, tx *db.ClusterTx) error {
		dbVol, err := tx.GetStoragePoolVolume(ctx, b.ID(), projectName, db.StoragePoolVolumeTypeCustom, volName, true)
		if err != nil {
			return err
		}

		config := util.CloneMap(dbVol.Config)
		if size == "" {
			delete(config, "size")
		} else {
			config["size"] = size
		}

		err = tx.UpdateStoragePoolVolume(ctx, projectName, volName, db.StoragePoolVolumeTypeCustom, b.ID(), dbVol.Description, config)
		if err != nil {
			return err
		}

		if !check {
			return nil
		}

		return project.CheckLimits(tx, projectName, 0, nil)
	})
}

// sizeGivesMoreRoom returns whether the size a gives a volume more room than the size b, where 0 is unlimited. A refresh never
// takes 0 from its source, as the project's limits couldn't count it.
func sizeGivesMoreRoom(a string, b string) bool {
	aBytes, aErr := units.ParseByteSizeString(a)
	bBytes, bErr := units.ParseByteSizeString(b)
	if a == "" || aErr != nil || bErr != nil || bBytes == 0 {
		return false
	}

	return aBytes > bBytes
}

// prepareCustomVolumeRefreshSize gives the volume that a refresh writes into the size it keeps: its recorded size, or the
// size the refresh brings where that gives more room. A grown size is recorded first, checked against the project's
// limits as for a creation, and the volume gets it before the transfer. With image, as a migration writes into a qcow2
// image, a qcow2 volume gets its size first in any case. The returned function gives the volume that size after a
// successful transfer, or tries to give it and the record their old size again after a failed one. Only its first call
// counts. A volume without a recorded size is left to the driver, as before.
func (b *backend) prepareCustomVolumeRefreshSize(projectName string, volName string, vol drivers.Volume, oldSize string, newSize string, image bool, op *operations.Operation) (func(success bool) error, error) {
	if oldSize == "" {
		return func(bool) error { return nil }, nil
	}

	size := oldSize
	if sizeGivesMoreRoom(newSize, oldSize) {
		size = newSize
	}

	recorded := size != oldSize
	if recorded {
		err := b.recordCustomVolumeSize(projectName, volName, size, true)
		if err != nil {
			return nil, err
		}
	}

	vol.SetConfigSize(size)

	// The record keeps the new size, which passed the limits, when the volume can't go back.
	restore := func() {
		vol.SetConfigSize(oldSize)
		err := b.applyCustomVolumeSize(vol, oldSize, op)
		if err == nil && recorded {
			err = b.recordCustomVolumeSize(projectName, volName, oldSize, false)
		}

		if err != nil {
			b.logger.Warn("Failed giving custom volume its size again after a failed refresh", logger.Ctx{"project": projectName, "volume": volName, "size": oldSize, "err": err})
		}
	}

	// A copy of the device brings its own qcow2 header, so it only needs the room.
	var err error
	if image && drivers.IsQcow2Block(vol) {
		err = b.applyCustomVolumeSize(vol, size, op)
	} else if recorded {
		err = b.driver.SetVolumeQuota(vol, size, false, op)
	}

	if err != nil {
		restore()
		return nil, err
	}

	done := false
	finish := func(success bool) error {
		if done {
			return nil
		}

		done = true
		if !success {
			restore()
			return nil
		}

		err := b.applyCustomVolumeSize(vol, size, op)
		if err != nil && recorded {
			restore()
		}

		return err
	}

	return finish, nil
}

func (b *backend) createStorageStructure(path string) error {
	for _, volType := range b.driver.Info().VolumeTypes {
		for _, name := range drivers.BaseDirectories[volType].Paths {
			path := filepath.Join(path, name)

			err := os.MkdirAll(path, drivers.BaseDirectories[volType].Mode)
			if err != nil && !os.IsExist(err) {
				return fmt.Errorf("Failed to create directory %q: %w", path, err)
			}
		}
	}

	return nil
}

// GenerateBucketBackupConfig returns the backup config entry for this bucket.
func (b *backend) GenerateBucketBackupConfig(projectName string, bucketName string, op *operations.Operation) (*backupConfig.Config, error) {
	bucket, err := BucketDBGet(b, projectName, bucketName, true)
	if err != nil {
		return nil, err
	}

	dbBucketKeys, err := BucketKeysDBGet(b, bucket.ID)
	if err != nil {
		return nil, err
	}

	var bucketKeys []*api.StorageBucketKey
	for _, key := range dbBucketKeys {
		bucketKeys = append(bucketKeys, &key.StorageBucketKey)
	}

	config := &backupConfig.Config{
		Bucket:     &bucket.StorageBucket,
		BucketKeys: bucketKeys,
	}

	return config, nil
}

// GenerateCustomVolumeBackupConfig returns the backup config entry for this volume.
func (b *backend) GenerateCustomVolumeBackupConfig(projectName string, volName string, snapshots bool, op *operations.Operation) (*backupConfig.Config, error) {
	vol, err := VolumeDBGet(b, projectName, volName, drivers.VolumeTypeCustom)
	if err != nil {
		return nil, err
	}

	if vol.Type != db.StoragePoolVolumeTypeNameCustom {
		return nil, fmt.Errorf("Unsupported volume type %q", vol.Type)
	}

	// A snapshot without block.type inherits its parent's format.
	if vol.ContentType == string(drivers.ContentTypeBlock) {
		vol.Config, err = snapshotBlockFormatConfig(b, projectName, volName, drivers.VolumeTypeCustom, vol.Config)
		if err != nil {
			return nil, err
		}
	}

	config := &backupConfig.Config{
		Volume: &vol.StorageVolume,
	}

	if snapshots {
		dbVolSnaps, err := VolumeDBSnapshotsGet(b, projectName, vol.Name, drivers.VolumeTypeCustom)
		if err != nil {
			return nil, err
		}

		config.VolumeSnapshots = make([]*api.StorageVolumeSnapshot, 0, len(dbVolSnaps))
		for i := range dbVolSnaps {
			_, snapName, _ := api.GetParentAndSnapshotName(dbVolSnaps[i].Name)

			snapshot := api.StorageVolumeSnapshot{
				StorageVolumeSnapshotPut: api.StorageVolumeSnapshotPut{
					Description: dbVolSnaps[i].Description,
					ExpiresAt:   &dbVolSnaps[i].ExpiryDate,
				},
				Name:        snapName, // Snapshot only name, not full name.
				Config:      dbVolSnaps[i].Config,
				ContentType: dbVolSnaps[i].ContentType,
				CreatedAt:   dbVolSnaps[i].CreationDate,
			}

			config.VolumeSnapshots = append(config.VolumeSnapshots, &snapshot)
		}
	}

	return config, nil
}

// GenerateInstanceBackupConfig returns the backup config entry for this instance.
// The Container field is only populated for non-snapshot instances.
func (b *backend) GenerateInstanceBackupConfig(inst instance.Instance, snapshots bool, dependentVolumes bool, op *operations.Operation) (*backupConfig.Config, error) {
	// Generate the YAML.
	ci, _, err := inst.Render()
	if err != nil {
		return nil, fmt.Errorf("Failed to render instance metadata: %w", err)
	}

	volType, err := InstanceTypeToVolumeType(inst.Type())
	if err != nil {
		return nil, err
	}

	volume, err := VolumeDBGet(b, inst.Project().Name, inst.Name(), volType)
	if err != nil {
		return nil, err
	}

	// A snapshot without block.type inherits its parent's format.
	if volType == drivers.VolumeTypeVM {
		volume.Config, err = snapshotBlockFormatConfig(b, inst.Project().Name, inst.Name(), volType, volume.Config)
		if err != nil {
			return nil, err
		}
	}

	config := &backupConfig.Config{
		Pool:   &b.db,
		Volume: &volume.StorageVolume,
	}

	// Add profiles from instance.
	instProfiles := inst.Profiles()
	config.Profiles = make([]*api.Profile, len(instProfiles))
	for i := range instProfiles {
		config.Profiles[i] = &instProfiles[i]
	}

	if dependentVolumes {
		config.DependentVolumes = []*backupConfig.Config{}
		err = inst.ForEachDependentDiskType(func(dev deviceConfig.DeviceNamed) error {
			// Load the pool for the disk.
			diskPool, err := LoadByName(b.state, dev.Config["pool"])
			if err != nil {
				return fmt.Errorf("Failed loading storage pool: %w", err)
			}

			storageProjectName, err := project.StorageVolumeProject(b.state.DB.Cluster, inst.Project().Name, db.StoragePoolVolumeTypeCustom)
			if err != nil {
				return err
			}

			volName, _ := internalInstance.SplitVolumeSource(dev.Config["source"])
			lookupName := volName
			if inst.IsSnapshot() {
				// A snapshot instance copies the matching volume snapshot.
				_, snapName, _ := api.GetParentAndSnapshotName(inst.Name())
				lookupName = drivers.GetSnapshotVolumeName(volName, snapName)
			}

			diskConfig, err := diskPool.GenerateCustomVolumeBackupConfig(storageProjectName, lookupName, snapshots && !inst.IsSnapshot(), op)
			if err != nil {
				return err
			}

			poolDB := diskPool.ToAPI()
			diskConfig.Pool = &poolDB
			if inst.IsSnapshot() {
				// It keeps the volume's name, and the dependent flag a volume snapshot backfilled on attach lacks.
				diskConfig.Volume.Name = volName
				diskConfig.Volume.Config["dependent"] = "true"
			}

			config.DependentVolumes = append(config.DependentVolumes, diskConfig)

			return nil
		})
		if err != nil {
			return nil, err
		}
	}

	// Only populate Container field for non-snapshot instances.
	if !inst.IsSnapshot() {
		apiInst, ok := ci.(*api.Instance)
		if !ok {
			return nil, fmt.Errorf("Unexpected instance type %T for non-snapshot instance", ci)
		}

		config.Container = apiInst

		if snapshots {
			snapshots, err := inst.Snapshots()
			if err != nil {
				return nil, fmt.Errorf("Failed to get snapshots: %w", err)
			}

			config.Snapshots = make([]*api.InstanceSnapshot, 0, len(snapshots))
			for _, s := range snapshots {
				si, _, err := s.Render()
				if err != nil {
					return nil, err
				}

				config.Snapshots = append(config.Snapshots, si.(*api.InstanceSnapshot))
			}

			dbVolSnaps, err := VolumeDBSnapshotsGet(b, inst.Project().Name, inst.Name(), volType)
			if err != nil {
				return nil, err
			}

			if len(snapshots) != len(dbVolSnaps) {
				return nil, errors.New("Instance snapshot record count doesn't match instance snapshot volume record count")
			}

			config.VolumeSnapshots = make([]*api.StorageVolumeSnapshot, 0, len(dbVolSnaps))
			for i := range dbVolSnaps {
				foundInstanceSnapshot := false
				for _, snap := range snapshots {
					if snap.Name() == dbVolSnaps[i].Name {
						foundInstanceSnapshot = true
						break
					}
				}

				if !foundInstanceSnapshot {
					return nil, fmt.Errorf("Instance snapshot record missing for %q", dbVolSnaps[i].Name)
				}

				_, snapName, _ := api.GetParentAndSnapshotName(dbVolSnaps[i].Name)

				config.VolumeSnapshots = append(config.VolumeSnapshots, &api.StorageVolumeSnapshot{
					StorageVolumeSnapshotPut: api.StorageVolumeSnapshotPut{
						Description: dbVolSnaps[i].Description,
						ExpiresAt:   &dbVolSnaps[i].ExpiryDate,
					},
					Name:        snapName,
					Config:      dbVolSnaps[i].Config,
					ContentType: dbVolSnaps[i].ContentType,
					CreatedAt:   dbVolSnaps[i].CreationDate,
				})
			}
		}
	}

	return config, nil
}

// UpdateInstanceBackupFile writes the instance's config to the backup.yaml file on the storage device.
func (b *backend) UpdateInstanceBackupFile(inst instance.Instance, snapshots bool, op *operations.Operation) error {
	l := b.logger.AddContext(logger.Ctx{"project": inst.Project().Name, "instance": inst.Name()})
	l.Debug("UpdateInstanceBackupFile started")
	defer l.Debug("UpdateInstanceBackupFile finished")

	return b.writeInstanceBackupFile(inst, snapshots, false, op)
}

// writeInstanceBackupFile writes the instance's backup.yaml file, optionally without the pool config.
func (b *backend) writeInstanceBackupFile(inst instance.Instance, snapshots bool, stripPoolConfig bool, op *operations.Operation) error {
	// We only write backup files out for actual instances.
	if inst.IsSnapshot() {
		return nil
	}

	config, err := b.GenerateInstanceBackupConfig(inst, snapshots, true, op)
	if err != nil {
		return err
	}

	if stripPoolConfig {
		config.StripPoolConfig()
	}

	data, err := yaml.Dump(config, yaml.WithV2Defaults())
	if err != nil {
		return err
	}

	// Get the volume name on storage.
	volStorageName := project.Instance(inst.Project().Name, inst.Name())
	volType, err := InstanceTypeToVolumeType(inst.Type())
	if err != nil {
		return err
	}

	contentType := InstanceContentType(inst)
	vol := b.GetVolume(volType, contentType, volStorageName, config.Volume.Config)

	// Only need to activate and mount the VM's config volume.
	if inst.Type() == instancetype.VM {
		vol = vol.NewVMBlockFilesystemVolume()
	}

	// Update pool information in the backup.yaml file.
	err = vol.MountTask(func(mountPath string, op *operations.Operation) error {
		// Confine the write to the instance directory to avoid following image-planted symlinks.
		root, err := os.OpenRoot(inst.Path())
		if err != nil {
			return err
		}

		defer func() { _ = root.Close() }()

		// Write the YAML
		path := filepath.Join(inst.Path(), "backup.yaml")

		// Remove any existing entry first so we never write through a planted hard link.
		err = root.Remove("backup.yaml")
		if err != nil && !errors.Is(err, fs.ErrNotExist) {
			return err
		}

		f, err := root.OpenFile("backup.yaml", os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o400)
		if err != nil {
			return fmt.Errorf("Failed to create file %q: %w", path, err)
		}

		// An open file keeps the volume from being unmounted.
		defer func() { _ = f.Close() }()

		err = f.Chmod(0o400)
		if err != nil {
			return err
		}

		err = internalIO.WriteAll(f, data)
		if err != nil {
			return err
		}

		err = f.Sync()
		if err != nil {
			return err
		}

		return f.Close()
	}, op)

	return err
}

// CheckInstanceBackupFileSnapshots compares the snapshots on the storage device to those defined in the backup
// config supplied and returns an error if they do not match (if deleteMissing argument is false).
// If deleteMissing argument is true, then any snapshots that exist on the storage device but not in the backup
// config are removed from the storage device, and any snapshots that exist in the backup config but do not exist
// on the storage device are ignored. The remaining set of snapshots that exist on both the storage device and the
// backup config are returned. They set can be used to re-create the snapshot database entries when importing.
func (b *backend) CheckInstanceBackupFileSnapshots(backupConf *backupConfig.Config, projectName string, deleteMissing bool, op *operations.Operation) ([]*api.InstanceSnapshot, error) {
	l := b.logger.AddContext(logger.Ctx{"project": projectName, "instance": backupConf.Container.Name, "deleteMissing": deleteMissing})
	l.Debug("CheckInstanceBackupFileSnapshots started")
	defer l.Debug("CheckInstanceBackupFileSnapshots finished")

	instType, err := instancetype.New(string(backupConf.Container.Type))
	if err != nil {
		return nil, err
	}

	volType, err := InstanceTypeToVolumeType(instType)
	if err != nil {
		return nil, err
	}

	// Get the volume name on storage.
	volStorageName := project.Instance(projectName, backupConf.Container.Name)

	contentType := drivers.ContentTypeFS
	if volType == drivers.VolumeTypeVM {
		contentType = drivers.ContentTypeBlock
	}

	// We don't need to use the volume's config for mounting so set to nil.
	vol := b.GetVolume(volType, contentType, volStorageName, nil)

	// Get a list of snapshots that exist on storage device.
	driverSnapshots, err := vol.Snapshots(op)
	if err != nil {
		return nil, err
	}

	if len(backupConf.Snapshots) != len(driverSnapshots) {
		if !deleteMissing {
			return nil, fmt.Errorf("Snapshot count in backup config (%d) and storage device (%d) are different: %w", len(backupConf.Snapshots), len(driverSnapshots), ErrBackupSnapshotsMismatch)
		}
	}

	// Check (and optionally delete) snapshots that do not exist in backup config.
	for _, driverSnapVol := range driverSnapshots {
		_, driverSnapOnly, _ := api.GetParentAndSnapshotName(driverSnapVol.Name())

		inBackupFile := false
		for _, backupFileSnap := range backupConf.Snapshots {
			backupFileSnapOnly := backupFileSnap.Name

			if driverSnapOnly == backupFileSnapOnly {
				inBackupFile = true
				break
			}
		}

		if inBackupFile {
			continue
		}

		if !deleteMissing {
			return nil, fmt.Errorf("Snapshot %q exists on storage device but not in backup config: %w", driverSnapOnly, ErrBackupSnapshotsMismatch)
		}

		err = b.driver.DeleteVolumeSnapshot(driverSnapVol, op)
		if err != nil {
			return nil, fmt.Errorf("Failed to delete snapshot %q: %w", driverSnapOnly, err)
		}

		l.Warn("Deleted snapshot as not present in backup config", logger.Ctx{"snapshot": driverSnapOnly})
	}

	// Check the snapshots in backup config exist on storage device.
	existingSnapshots := []*api.InstanceSnapshot{}
	for _, backupFileSnap := range backupConf.Snapshots {
		backupFileSnapOnly := backupFileSnap.Name

		onStorageDevice := false
		for _, driverSnapVol := range driverSnapshots {
			_, driverSnapOnly, _ := api.GetParentAndSnapshotName(driverSnapVol.Name())
			if driverSnapOnly == backupFileSnapOnly {
				onStorageDevice = true
				break
			}
		}

		if !onStorageDevice {
			if !deleteMissing {
				return nil, fmt.Errorf("Snapshot %q exists in backup config but not on storage device: %w", backupFileSnapOnly, ErrBackupSnapshotsMismatch)
			}

			l.Warn("Skipped snapshot in backup config as not present on storage device", logger.Ctx{"snapshot": backupFileSnap})
			continue // Skip snapshots missing on storage device.
		}

		existingSnapshots = append(existingSnapshots, backupFileSnap)
	}

	return existingSnapshots, nil
}

// ListUnknownVolumes returns volumes that exist on the storage pool but don't have records in the database.
// Returns the unknown volumes parsed/generated backup config in a slice (keyed on project name).
func (b *backend) ListUnknownVolumes(op *operations.Operation) (map[string][]*backupConfig.Config, error) {
	// Get a list of volumes on the storage pool. We only expect to get 1 volume per logical Incus volume.
	// So for VMs we only expect to get the block volume for a VM and not its filesystem one too. This way we
	// can operate on the volume using the existing storage pool functions and let the pool then handle the
	// associated filesystem volume as needed.
	poolVols, err := b.driver.ListVolumes()
	if err != nil {
		return nil, fmt.Errorf("Failed getting pool volumes: %w", err)
	}

	projectVols := make(map[string][]*backupConfig.Config)

	for _, poolVol := range poolVols {
		volType := poolVol.Type()

		// If the storage driver has returned a filesystem volume for a VM, this is a break of protocol.
		if volType == drivers.VolumeTypeVM && poolVol.ContentType() == drivers.ContentTypeFS {
			return nil, fmt.Errorf("Storage driver returned unexpected VM volume with filesystem content type (%q)", poolVol.Name())
		}

		switch volType {
		case drivers.VolumeTypeVM, drivers.VolumeTypeContainer:
			err = b.detectUnknownInstanceVolume(&poolVol, projectVols, op)
			if err != nil {
				return nil, err
			}

		case drivers.VolumeTypeCustom:
			err = b.detectUnknownCustomVolume(&poolVol, projectVols, op)
			if err != nil {
				return nil, err
			}

		case drivers.VolumeTypeBucket:
			err = b.detectUnknownBuckets(&poolVol, projectVols, op)
			if err != nil {
				return nil, err
			}
		}
	}

	return projectVols, nil
}

// detectUnknownInstanceVolume detects if a volume is unknown and if so attempts to mount the volume and parse the
// backup stored on it. It then runs a series of consistency checks that compare the contents of the backup file to
// the state of the volume on disk, and if all checks out, it adds the parsed backup file contents to projectVols.
func (b *backend) detectUnknownInstanceVolume(vol *drivers.Volume, projectVols map[string][]*backupConfig.Config, op *operations.Operation) error {
	volType := vol.Type()

	projectName, instName := project.InstanceParts(vol.Name())

	var instID int
	var instSnapshots []string

	err := b.state.DB.Cluster.Transaction(context.TODO(), func(ctx context.Context, tx *db.ClusterTx) error {
		var err error

		// Check if an entry for the instance already exists in the DB.
		instID, err = tx.GetInstanceID(ctx, projectName, instName)
		if err != nil && !response.IsNotFoundError(err) {
			return err
		}

		instSnapshots, err = tx.GetInstanceSnapshotsNames(ctx, projectName, instName)
		if err != nil {
			return err
		}

		return nil
	})
	if err != nil {
		return err
	}

	// Check if any entry for the instance volume already exists in the DB.
	// This will return no record for any temporary pool structs being used (as ID is -1).
	volume, err := VolumeDBGet(b, projectName, instName, volType)
	if err != nil && !response.IsNotFoundError(err) {
		return err
	}

	if instID > 0 && volume != nil {
		return nil // Instance record and storage record already exists in DB, no recovery needed.
	} else if instID > 0 {
		return fmt.Errorf("Instance %q in project %q already has instance DB record", instName, projectName)
	} else if volume != nil {
		return fmt.Errorf("Instance %q in project %q already has storage DB record", instName, projectName)
	}

	backupYamlPath := filepath.Join(vol.MountPath(), "backup.yaml")
	var backupConf *backupConfig.Config

	// If the instance is running, it should already be mounted, so check if the backup file
	// is already accessible, and if so parse it directly, without disturbing the mount count.
	if util.PathExists(backupYamlPath) {
		backupConf, err = backup.ParseConfigYamlFile(backupYamlPath)
		if err != nil {
			return fmt.Errorf("Failed parsing backup file %q: %w", backupYamlPath, err)
		}
	} else {
		// If backup file not accessible, we take this to mean the instance isn't running
		// and so we need to mount the volume to access the backup file and then unmount.
		// This will also create the mount path if needed.
		err = vol.MountTask(func(_ string, _ *operations.Operation) error {
			backupConf, err = backup.ParseConfigYamlFile(backupYamlPath)
			if err != nil {
				return fmt.Errorf("Failed parsing backup file %q: %w", backupYamlPath, err)
			}

			return nil
		}, op)
		if err != nil {
			return err
		}
	}

	// Run some consistency checks on the backup file contents.
	if backupConf.Pool != nil {
		if backupConf.Pool.Name != b.name {
			return fmt.Errorf("Instance %q in project %q has pool name mismatch in its backup file (%q doesn't match's pool's %q)", instName, projectName, backupConf.Pool.Name, b.name)
		}

		if backupConf.Pool.Driver != b.Driver().Info().Name {
			return fmt.Errorf("Instance %q in project %q has pool driver mismatch in its backup file (%q doesn't match's pool's %q)", instName, projectName, backupConf.Pool.Driver, b.Driver().Name())
		}
	}

	if backupConf.Container == nil {
		return fmt.Errorf("Instance %q in project %q has no instance information in its backup file", instName, projectName)
	}

	if instName != backupConf.Container.Name {
		return fmt.Errorf("Instance %q in project %q has a different instance name in its backup file (%q)", instName, projectName, backupConf.Container.Name)
	}

	apiInstType, err := VolumeTypeToAPIInstanceType(volType)
	if err != nil {
		return fmt.Errorf("Failed checking instance type for instance %q in project %q: %w", instName, projectName, err)
	}

	if apiInstType != api.InstanceType(backupConf.Container.Type) {
		return fmt.Errorf("Instance %q in project %q has a different instance type in its backup file (%q)", instName, projectName, backupConf.Container.Type)
	}

	if backupConf.Volume == nil {
		return fmt.Errorf("Instance %q in project %q has no volume information in its backup file", instName, projectName)
	}

	if instName != backupConf.Volume.Name {
		return fmt.Errorf("Instance %q in project %q has a different volume name in its backup file (%q)", instName, projectName, backupConf.Volume.Name)
	}

	instVolDBType, err := VolumeTypeNameToDBType(backupConf.Volume.Type)
	if err != nil {
		return fmt.Errorf("Failed checking instance volume type for instance %q in project %q: %w", instName, projectName, err)
	}

	instVolType, err := VolumeDBTypeToType(instVolDBType)
	if err != nil {
		return fmt.Errorf("Failed checking instance volume type for instance %q in project %q: %w", instName, projectName, err)
	}

	if volType != instVolType {
		return fmt.Errorf("Instance %q in project %q has a different volume type in its backup file (%q)", instName, projectName, backupConf.Volume.Type)
	}

	// Add to volume to unknown volumes list for the project.
	if projectVols[projectName] == nil {
		projectVols[projectName] = []*backupConfig.Config{backupConf}
	} else {
		projectVols[projectName] = append(projectVols[projectName], backupConf)
	}

	// Check snapshots are consistent between storage layer and backup config file.
	_, err = b.CheckInstanceBackupFileSnapshots(backupConf, projectName, false, nil)
	if err != nil {
		return fmt.Errorf("Instance %q in project %q has snapshot inconsistency: %w", instName, projectName, err)
	}

	// Check there are no existing DB records present for snapshots.
	for _, snapshot := range backupConf.Snapshots {
		fullSnapshotName := drivers.GetSnapshotVolumeName(instName, snapshot.Name)

		// Check if an entry for the instance already exists in the DB.
		if slices.Contains(instSnapshots, fullSnapshotName) {
			return fmt.Errorf("Instance %q snapshot %q in project %q already has instance DB record", instName, snapshot.Name, projectName)
		}

		// Check if any entry for the instance snapshot volume already exists in the DB.
		// This will return no record for any temporary pool structs being used (as ID is -1).
		volume, err := VolumeDBGet(b, projectName, fullSnapshotName, volType)
		if err != nil && !response.IsNotFoundError(err) {
			return err
		} else if volume != nil {
			return fmt.Errorf("Instance %q snapshot %q in project %q already has storage DB record", instName, snapshot.Name, projectName)
		}
	}

	return nil
}

// detectUnknownCustomVolume detects if a volume is unknown and if so attempts to discover the filesystem of the
// volume (for filesystem volumes). It then runs a series of consistency checks, and if all checks out, it adds
// generates a simulated backup config for the custom volume and adds it to projectVols.
func (b *backend) detectUnknownCustomVolume(vol *drivers.Volume, projectVols map[string][]*backupConfig.Config, op *operations.Operation) error {
	volType := vol.Type()

	projectName, volName := project.StorageVolumeParts(vol.Name())

	// Check if any entry for the custom volume already exists in the DB.
	// This will return no record for any temporary pool structs being used (as ID is -1).
	volume, err := VolumeDBGet(b, projectName, volName, volType)
	if err != nil && !response.IsNotFoundError(err) {
		return err
	} else if volume != nil {
		return nil // Storage record already exists in DB, no recovery needed.
	}

	// Get a list of snapshots that exist on storage device.
	snapshots, err := b.driver.VolumeSnapshots(*vol, op)
	if err != nil {
		return err
	}

	// The snapshots of a qcow2 volume are the layers of one chain, and their records must keep its order.
	if drivers.IsQcow2Block(*vol) && len(snapshots) > 1 {
		ordered, err := b.qcow2ChainSnapshots(*vol, snapshots, op)
		if err != nil {
			b.logger.Warn("Failed reading the order of the qcow2 snapshots, keeping the order of the pool", logger.Ctx{"volName": vol.Name(), "err": err})
		} else {
			snapshots = ordered
		}
	}

	contentType := vol.ContentType()
	var apiContentType string

	switch contentType {
	case drivers.ContentTypeBlock:
		apiContentType = db.StoragePoolVolumeContentTypeNameBlock
	case drivers.ContentTypeISO:
		apiContentType = db.StoragePoolVolumeContentTypeNameISO
	case drivers.ContentTypeFS:
		apiContentType = db.StoragePoolVolumeContentTypeNameFS

		// Detect block volume filesystem (by mounting it (if not already) with filesystem probe mode).
		if vol.IsBlockBacked() {
			var blockFS string
			mountPath := vol.MountPath()
			if linux.IsMountPoint(mountPath) {
				blockFS, err = linux.DetectFilesystem(mountPath)
				if err != nil {
					return err
				}
			} else {
				err = vol.MountTask(func(mountPath string, op *operations.Operation) error {
					blockFS, err = linux.DetectFilesystem(mountPath)
					if err != nil {
						return err
					}

					return nil
				}, op)
				if err != nil {
					return err
				}
			}

			// Record detected filesystem in config.
			vol.Config()["block.filesystem"] = blockFS
		}

	default:
		return fmt.Errorf("Unknown custom volume content type %q", contentType)
	}

	// This may not always be the correct thing to do, but seeing as we don't know what the volume's config
	// was lets take a best guess that it was the default config.
	err = b.driver.FillVolumeConfig(*vol)
	if err != nil {
		return fmt.Errorf("Failed filling custom volume default config: %w", err)
	}

	// Check the filesystem detected is valid for the storage driver.
	err = b.driver.ValidateVolume(*vol, false)
	if err != nil {
		return fmt.Errorf("Failed custom volume validation: %w", err)
	}

	backupConf := &backupConfig.Config{
		Volume: &api.StorageVolume{
			Name:        volName,
			Type:        db.StoragePoolVolumeTypeNameCustom,
			ContentType: apiContentType,
			StorageVolumePut: api.StorageVolumePut{
				Config: vol.Config(),
			},
		},
	}

	// Populate snapshot volumes.
	for _, snapOnlyName := range snapshots {
		backupConf.VolumeSnapshots = append(backupConf.VolumeSnapshots, &api.StorageVolumeSnapshot{
			Name:        snapOnlyName, // Snapshot only name, not full name.
			Config:      vol.Config(), // Have to assume the snapshot volume config is same as parent.
			ContentType: apiContentType,
		})
	}

	// Add to volume to unknown volumes list for the project.
	if projectVols[projectName] == nil {
		projectVols[projectName] = []*backupConfig.Config{backupConf}
	} else {
		projectVols[projectName] = append(projectVols[projectName], backupConf)
	}

	return nil
}

// detectUnknownBuckets detects if a bucket is unknown and if so attempts to discover the filesystem of the
// bucket. It then runs a series of consistency checks, and if all checks out, it generates a simulated backup
// config for the bucket and adds it to projectVols.
func (b *backend) detectUnknownBuckets(vol *drivers.Volume, projectVols map[string][]*backupConfig.Config, op *operations.Operation) error {
	projectName, bucketName := project.StorageVolumeParts(vol.Name())

	// Check if any entry for the bucket already exists in the DB.
	bucket, err := BucketDBGet(b, projectName, bucketName, true)
	if err != nil && !response.IsNotFoundError(err) {
		return err
	} else if bucket != nil {
		return nil // Storage record already exists in DB, no recovery needed.
	}

	// This may not always be the correct thing to do, but seeing as we don't know what the volume's config
	// was lets take a best guess that it was the default config.
	err = b.driver.FillVolumeConfig(*vol)
	if err != nil {
		return fmt.Errorf("Failed filling bucket default config: %w", err)
	}

	// Check the detected filesystem is valid for the storage driver.
	err = b.driver.ValidateVolume(*vol, false)
	if err != nil {
		return fmt.Errorf("Failed bucket validation: %w", err)
	}

	backupConf := &backupConfig.Config{
		Bucket: &api.StorageBucket{
			StorageBucketPut: api.StorageBucketPut{
				Config: vol.Config(),
			},
			Name: bucketName,
		},
	}

	// Add the bucket to unknown volumes list for the project.
	if projectVols[projectName] == nil {
		projectVols[projectName] = []*backupConfig.Config{backupConf}
	} else {
		projectVols[projectName] = append(projectVols[projectName], backupConf)
	}

	return nil
}

// ImportInstance takes an existing instance volume on the storage backend and ensures that the volume directories
// and symlinks are restored as needed to make it operational with Incus. Used during the recovery import stage.
// If the instance exists on the local cluster member then the local mount status is restored as needed.
// If the optional poolVol argument is provided then it is used to create the storage volume database records.
func (b *backend) ImportInstance(inst instance.Instance, poolVol *backupConfig.Config, op *operations.Operation) (revert.Hook, error) {
	l := b.logger.AddContext(logger.Ctx{"project": inst.Project().Name, "instance": inst.Name()})
	l.Debug("ImportInstance started")
	defer l.Debug("ImportInstance finished")

	volType, err := InstanceTypeToVolumeType(inst.Type())
	if err != nil {
		return nil, err
	}

	var snapshots []string

	err = b.state.DB.Cluster.Transaction(context.TODO(), func(ctx context.Context, tx *db.ClusterTx) error {
		var err error

		// Get any snapshots the instance has in the format <instance name>/<snapshot name>.
		snapshots, err = tx.GetInstanceSnapshotsNames(ctx, inst.Project().Name, inst.Name())

		return err
	})
	if err != nil {
		return nil, err
	}

	contentType := InstanceContentType(inst)

	reverter := revert.New()
	defer reverter.Fail()

	var volumeConfig map[string]string

	// Create storage volume database records if in recover mode.
	if poolVol != nil {
		creationDate := inst.CreationDate()

		// Copy volume config from backup file config if present,
		// so VolumeDBCreate can safely modify the copy if needed.
		if poolVol.Volume != nil {
			volumeConfig = util.CloneMap(poolVol.Volume.Config)

			if !poolVol.Volume.CreatedAt.IsZero() {
				creationDate = poolVol.Volume.CreatedAt
			}
		}

		// Validate config and create database entry for recovered storage volume.
		err = VolumeDBCreate(b, inst.Project().Name, inst.Name(), "", volType, false, volumeConfig, creationDate, time.Time{}, contentType, false, true)
		if err != nil {
			return nil, err
		}

		reverter.Add(func() { _ = VolumeDBDelete(b, inst.Project().Name, inst.Name(), volType) })

		if len(snapshots) > 0 && len(poolVol.VolumeSnapshots) > 0 {
			// Create storage volume snapshot DB records from the entries in the backup file config.
			for _, poolVolSnap := range poolVol.VolumeSnapshots {
				fullSnapName := drivers.GetSnapshotVolumeName(inst.Name(), poolVolSnap.Name)

				// Copy volume config from backup file if present,
				// so VolumeDBCreate can safely modify the copy if needed.
				snapVolumeConfig := util.CloneMap(poolVolSnap.Config)

				// Validate config and create database entry for recovered storage volume.
				err = VolumeDBCreate(b, inst.Project().Name, fullSnapName, poolVolSnap.Description, volType, true, snapVolumeConfig, poolVolSnap.CreatedAt, time.Time{}, contentType, false, true)
				if err != nil {
					return nil, err
				}

				reverter.Add(func() { _ = VolumeDBDelete(b, inst.Project().Name, fullSnapName, volType) })
			}
		} else {
			b.logger.Warn("Missing volume snapshot info in backup config, using parent volume config")

			// Create storage volume snapshot DB records based on instance snapshot list, as the
			// backup config doesn't contain the required info. This is needed because there was a
			// historical bug that meant that the instance's backup file didn't store the storage
			// volume snapshot info.
			for _, i := range snapshots {
				fullSnapName := i // Local var for revert.

				// Validate config and create database entry for new storage volume.
				// Use parent volume config.
				err = VolumeDBCreate(b, inst.Project().Name, fullSnapName, "", volType, true, volumeConfig, time.Time{}, time.Time{}, contentType, false, true)
				if err != nil {
					return nil, err
				}

				reverter.Add(func() { _ = VolumeDBDelete(b, inst.Project().Name, fullSnapName, volType) })
			}
		}
	}

	// Generate the effective root device volume for instance.
	volStorageName := project.Instance(inst.Project().Name, inst.Name())
	vol := b.GetVolume(volType, contentType, volStorageName, volumeConfig)
	err = b.applyInstanceRootDiskOverrides(inst, &vol)
	if err != nil {
		return nil, err
	}

	err = vol.EnsureMountPath(false)
	if err != nil {
		return nil, err
	}

	// Only attempt to restore mount status on instance's local cluster member.
	if inst.Location() == b.state.ServerName {
		l.Debug("Restoring local instance mount status")

		if inst.IsRunning() {
			// If the instance is running then this implies the volume is mounted, but if the Incus
			// daemon has been restarted since the DB records were removed then there will be no mount
			// reference counter showing the volume is in use. If this is the case then call mount the
			// volume to increment the reference counter.
			if !vol.MountInUse() {
				_, err = b.MountInstance(inst, op)
				if err != nil {
					return nil, fmt.Errorf("Failed mounting instance: %w", err)
				}
			}
		} else {
			// If the instance isn't running then try and unmount it to ensure consistent state after
			// import.
			err = b.UnmountInstance(inst, op)
			if err != nil {
				return nil, fmt.Errorf("Failed unmounting instance: %w", err)
			}
		}
	}

	// Create symlink.
	err = b.ensureInstanceSymlink(inst.Type(), inst.Project().Name, inst.Name(), vol.MountPath())
	if err != nil {
		return nil, err
	}

	reverter.Add(func() {
		// Remove symlinks.
		_ = b.removeInstanceSymlink(inst.Type(), inst.Project().Name, inst.Name())
		_ = b.removeInstanceSnapshotSymlinkIfUnused(inst.Type(), inst.Project().Name, inst.Name())
	})

	// Create snapshot mount paths and snapshot symlink if needed.
	if len(snapshots) > 0 {
		for _, snapName := range snapshots {
			_, snapOnlyName, _ := api.GetParentAndSnapshotName(snapName)
			l.Debug("Ensuring instance snapshot mount path", logger.Ctx{"snapshot": snapOnlyName})

			snapVol, err := vol.NewSnapshot(snapOnlyName)
			if err != nil {
				return nil, err
			}

			err = snapVol.EnsureMountPath(false)
			if err != nil {
				return nil, err
			}
		}

		err = b.ensureInstanceSnapshotSymlink(inst.Type(), inst.Project().Name, inst.Name())
		if err != nil {
			return nil, err
		}
	}

	cleanup := reverter.Clone().Fail
	reverter.Success()
	return cleanup, err
}

// BackupCustomVolume creates a custom volume backup.
func (b *backend) BackupCustomVolume(projectName string, volName string, writer instancewriter.InstanceWriter, basePrefix string, optimized bool, snapshots bool, op *operations.Operation) error {
	return b.backupCustomVolume(projectName, volName, writer, basePrefix, optimized, snapshots, op, nil)
}

// qcow2BackupDevices returns the devices of a running VM's qcow2 disks that its backup reads, none for other instances, and with an error those it found.
func (b *backend) qcow2BackupDevices(inst instance.Instance, rootVol *db.StorageVolume, dependentVolumes bool) ([]string, error) {
	if inst.Type() != instancetype.VM || !inst.IsRunning() {
		return nil, nil
	}

	rootDevName, _, err := internalInstance.GetRootDiskDevice(inst.ExpandedDevices().CloneNative())
	if err != nil {
		return nil, err
	}

	devices := []string{}
	if rootVol.Config["block.type"] == drivers.BlockVolumeTypeQcow2 {
		devices = append(devices, rootDevName)
	}

	if !dependentVolumes {
		return devices, nil
	}

	storageProjectName, err := project.StorageVolumeProject(b.state.DB.Cluster, inst.Project().Name, db.StoragePoolVolumeTypeCustom)
	if err != nil {
		return devices, err
	}

	// The dependent disks the backup goes through.
	err = inst.ForEachDependentDiskType(func(dev deviceConfig.DeviceNamed) error {
		diskPool, err := LoadByName(b.state, dev.Config["pool"])
		if err != nil {
			return err
		}

		volName, _ := internalInstance.SplitVolumeSource(dev.Config["source"])
		vol, err := VolumeDBGet(diskPool, storageProjectName, volName, drivers.VolumeTypeCustom)
		if err == nil && vol.Config["block.type"] == drivers.BlockVolumeTypeQcow2 && vol.ContentType == db.StoragePoolVolumeContentTypeNameBlock {
			devices = append(devices, dev.Name)
		}

		return err
	})

	return devices, err
}

// backupCustomVolume is BackupCustomVolume, which reads a qcow2 volume through view if given.
func (b *backend) backupCustomVolume(projectName string, volName string, writer instancewriter.InstanceWriter, basePrefix string, optimized bool, snapshots bool, op *operations.Operation, view *BackupNBD) error {
	l := b.logger.AddContext(logger.Ctx{"project": projectName, "volume": volName, "optimized": optimized, "snapshots": snapshots})
	l.Debug("BackupCustomVolume started")
	defer l.Debug("BackupCustomVolume finished")

	volume, err := VolumeDBGet(b, projectName, volName, drivers.VolumeTypeCustom)
	if err != nil {
		return err
	}

	// Get the volume name on storage.
	volStorageName := project.StorageVolume(projectName, volume.Name)

	contentDBType, err := VolumeContentTypeNameToContentType(volume.ContentType)
	if err != nil {
		return err
	}

	contentType, err := VolumeDBContentTypeToContentType(contentDBType)
	if err != nil {
		return err
	}

	if contentType != drivers.ContentTypeFS && contentType != drivers.ContentTypeBlock && contentType != drivers.ContentTypeISO {
		return fmt.Errorf("Volume of content type %q cannot be backed up", contentType)
	}

	// A snapshot without block.type inherits its parent's format.
	if contentType == drivers.ContentTypeBlock {
		volume.Config, err = snapshotBlockFormatConfig(b, projectName, volName, drivers.VolumeTypeCustom, volume.Config)
		if err != nil {
			return err
		}
	}

	var snapNames []string
	if snapshots {
		// Get snapshots in age order, oldest first, and pass names to storage driver.
		volSnaps, err := VolumeDBSnapshotsGet(b, projectName, volName, drivers.VolumeTypeCustom)
		if err != nil {
			return err
		}

		snapNames = make([]string, 0, len(volSnaps))
		for _, volSnap := range volSnaps {
			_, snapName, _ := api.GetParentAndSnapshotName(volSnap.Name)
			snapNames = append(snapNames, snapName)
		}
	}

	vol := b.GetVolume(drivers.VolumeTypeCustom, drivers.ContentType(volume.ContentType), volStorageName, volume.Config)

	// A pending block format check runs before the volume's data is exported.
	err = b.checkBlockFormatBeforeUse(projectName, volName, vol, nil, op)
	if err != nil {
		return err
	}

	if volume.Config["block.type"] == drivers.BlockVolumeTypeQcow2 {
		err = b.qcow2BackupVolume(vol, volume, projectName, writer, basePrefix, snapNames, op, view)
		if err != nil {
			return err
		}
	} else {
		err = b.driver.BackupVolume(vol, writer, basePrefix, optimized, snapNames, op)
		if err != nil {
			return err
		}
	}

	return nil
}

// CreateCustomVolumeFromISO creates a custom volume from an ISO image.
func (b *backend) CreateCustomVolumeFromISO(projectName string, volName string, srcData io.ReadSeeker, size int64, op *operations.Operation) error {
	l := b.logger.AddContext(logger.Ctx{"project": projectName, "volume": volName})
	l.Debug("CreateCustomVolumeFromISO started")
	defer l.Debug("CreateCustomVolumeFromISO finished")

	// Hold the operation lock while the volume's content is put in place.
	volOpUnlock, volOpErr := b.holdCustomVolume(projectName, volName)
	if volOpErr != nil {
		return volOpErr
	}

	defer volOpUnlock()

	// Check whether we are allowed to create volumes.
	req := api.StorageVolumesPost{
		Name: volName,
		StorageVolumePut: api.StorageVolumePut{
			Config: map[string]string{
				"size": fmt.Sprintf("%d", size),
			},
		},
	}

	err := b.state.DB.Cluster.Transaction(b.state.ShutdownCtx, func(ctx context.Context, tx *db.ClusterTx) error {
		return project.AllowVolumeCreation(tx, projectName, b.name, 0, req)
	})
	if err != nil {
		return fmt.Errorf("Failed checking volume creation allowed: %w", err)
	}

	reverter := revert.New()
	defer reverter.Fail()

	// Get the volume name on storage.
	volStorageName := project.StorageVolume(projectName, volName)

	vol := b.GetVolume(drivers.VolumeTypeCustom, drivers.ContentTypeISO, volStorageName, req.Config)

	volExists, err := b.driver.HasVolume(vol)
	if err != nil {
		return err
	}

	if volExists {
		return errors.New("Cannot create volume, already exists on target storage")
	}

	// Validate config and create database entry for new storage volume.
	err = VolumeDBCreate(b, projectName, volName, "", vol.Type(), false, vol.Config(), time.Now(), time.Time{}, vol.ContentType(), true, true)
	if err != nil {
		return fmt.Errorf("Failed creating database entry for custom volume: %w", err)
	}

	reverter.Add(func() { _ = VolumeDBDelete(b, projectName, volName, vol.Type()) })

	_, err = srcData.Seek(0, io.SeekStart)
	if err != nil {
		return err
	}

	volFiller := drivers.VolumeFiller{
		Fill: b.isoFiller(srcData),
	}

	// Unpack the ISO into the new storage volume(s).
	err = b.driver.CreateVolume(vol, &volFiller, op)
	if err != nil {
		return fmt.Errorf("Failed creating volume: %w", err)
	}

	eventCtx := logger.Ctx{"type": vol.Type()}
	if !b.Driver().Info().Remote {
		eventCtx["location"] = b.state.ServerName
	}

	var location string
	if b.state.ServerClustered && !b.Driver().Info().Remote {
		location = b.state.ServerName
	}

	// Record new volume with authorizer.
	err = b.state.Authorizer.AddStoragePoolVolume(b.state.ShutdownCtx, projectName, b.Name(), vol.Type().Singular(), volName, location)
	if err != nil {
		logger.Error("Failed to add storage volume to authorizer", logger.Ctx{"name": volName, "type": vol.Type(), "pool": b.Name(), "project": projectName, "error": err})
	}

	b.state.Events.SendLifecycle(projectName, lifecycle.StorageVolumeCreated.Event(vol, string(vol.Type()), projectName, op, eventCtx))

	reverter.Success()
	return nil
}

// CreateCustomVolumeFromBackup creates a custom volume from a backup.
func (b *backend) CreateCustomVolumeFromBackup(srcBackup backup.Info, srcData io.ReadSeeker, basePrefix string, op *operations.Operation) error {
	l := b.logger.AddContext(logger.Ctx{"project": srcBackup.Project, "volume": srcBackup.Name, "snapshots": srcBackup.Snapshots, "optimizedStorage": *srcBackup.OptimizedStorage})
	l.Debug("CreateCustomVolumeFromBackup started")
	defer l.Debug("CreateCustomVolumeFromBackup finished")

	// Hold the operation lock while the volume's content is put in place.
	volOpUnlock, volOpErr := b.holdCustomVolume(srcBackup.Project, srcBackup.Name)
	if volOpErr != nil {
		return volOpErr
	}

	defer volOpUnlock()

	if srcBackup.Config == nil || srcBackup.Config.Volume == nil {
		return errors.New("Valid volume config not found in index")
	}

	if len(srcBackup.Snapshots) != len(srcBackup.Config.VolumeSnapshots) {
		return errors.New("Valid volume snapshot config not found in index")
	}

	// Check whether we are allowed to create volumes.
	req := api.StorageVolumesPost{
		StorageVolumePut: api.StorageVolumePut{
			Config: srcBackup.Config.Volume.Config,
		},
		Name: srcBackup.Name,
	}

	err := b.state.DB.Cluster.Transaction(b.state.ShutdownCtx, func(ctx context.Context, tx *db.ClusterTx) error {
		return project.AllowVolumeCreation(tx, srcBackup.Project, b.name, 0, req)
	})
	if err != nil {
		return fmt.Errorf("Failed checking volume creation allowed: %w", err)
	}

	reverter := revert.New()
	defer reverter.Fail()

	// Get the volume name on storage.
	volStorageName := project.StorageVolume(srcBackup.Project, srcBackup.Name)

	vol := b.GetVolume(drivers.VolumeTypeCustom, drivers.ContentType(srcBackup.Config.Volume.ContentType), volStorageName, srcBackup.Config.Volume.Config)

	// The volume is restored as is, in the block format of the backup.
	b.prepareRestoredBlockVolume(vol)

	// Check if the volume exists in database.
	dbVol, err := VolumeDBGet(b, srcBackup.Project, srcBackup.Name, vol.Type())
	if err != nil && !response.IsNotFoundError(err) {
		return err
	}

	if dbVol != nil {
		return fmt.Errorf("Volume %q already exists in pool %q", srcBackup.Name, b.name)
	}

	// Validate config and create database entry for new storage volume.
	// Strip unsupported config keys (in case the export was made from a different type of storage pool).
	err = VolumeDBCreate(b, srcBackup.Project, srcBackup.Name, srcBackup.Config.Volume.Description, vol.Type(), false, vol.Config(), srcBackup.Config.Volume.CreatedAt, time.Time{}, vol.ContentType(), true, true)
	if err != nil {
		return err
	}

	reverter.Add(func() { _ = VolumeDBDelete(b, srcBackup.Project, srcBackup.Name, vol.Type()) })

	// Create database entries for new storage volume snapshots.
	for _, s := range srcBackup.Config.VolumeSnapshots {
		if s == nil {
			return errors.New("Bad snapshot definition found in index")
		}

		snapshot := s // Local var for revert.
		snapName := snapshot.Name

		// Due to a historical bug, the volume snapshot names were sometimes written in their full form
		// (<parent>/<snap>) rather than the expected snapshot name only form, so we need to handle both.
		if internalInstance.IsSnapshot(snapshot.Name) {
			_, snapName, _ = api.GetParentAndSnapshotName(snapshot.Name)
		}

		// The name is used as a path segment and must match the backup content.
		err = validate.IsAPIName(snapName, false)
		if err != nil {
			return fmt.Errorf("Invalid snapshot name: %w", err)
		}

		if !slices.Contains(srcBackup.Snapshots, snapName) {
			return fmt.Errorf("Snapshot %q in index doesn't match backup content", snapName)
		}

		fullSnapName := drivers.GetSnapshotVolumeName(srcBackup.Name, snapName)
		snapVolStorageName := project.StorageVolume(srcBackup.Project, fullSnapName)
		snapVol := b.GetVolume(drivers.VolumeTypeCustom, drivers.ContentType(srcBackup.Config.Volume.ContentType), snapVolStorageName, snapshot.Config)

		var snapExpiryDate time.Time
		if snapshot.ExpiresAt != nil {
			snapExpiryDate = *snapshot.ExpiresAt
		}

		// Validate config and create database entry for new storage volume.
		// Strip unsupported config keys (in case the export was made from a different type of storage pool).
		err = VolumeDBCreate(b, srcBackup.Project, fullSnapName, snapshot.Description, snapVol.Type(), true, snapVol.Config(), snapshot.CreatedAt, snapExpiryDate, snapVol.ContentType(), true, true)
		if err != nil {
			return err
		}

		reverter.Add(func() { _ = VolumeDBDelete(b, srcBackup.Project, fullSnapName, snapVol.Type()) })
	}

	// Unpack the backup into the new storage volume(s).
	var volPostHook drivers.VolumePostHook
	var revertHook revert.Hook

	// Use the qcow2 unpacker only when both the source and target volume use qcow2.
	if srcBackup.Config.Volume.Config["block.type"] == drivers.BlockVolumeTypeQcow2 && vol.Config()["block.type"] == drivers.BlockVolumeTypeQcow2 {
		volPostHook, revertHook, err = b.qcow2UnpackVolume(vol, srcBackup.Snapshots, srcData, basePrefix, op)
		if err != nil {
			return err
		}
	} else {
		volPostHook, revertHook, err = b.driver.CreateVolumeFromBackup(vol, srcBackup, srcData, basePrefix, op)
		if err != nil {
			return err
		}
	}

	if revertHook != nil {
		reverter.Add(revertHook)
	}

	// If the driver returned a post hook, return error as custom volumes don't need post hooks and we expect
	// the storage driver to understand this distinction and ensure that all activities done in the postHook
	// normally are done in CreateVolumeFromBackup as the DB record is created ahead of time.
	if volPostHook != nil {
		return errors.New("Custom volume restore doesn't support post hooks")
	}

	eventCtx := logger.Ctx{"type": vol.Type()}
	if !b.Driver().Info().Remote {
		eventCtx["location"] = b.state.ServerName
	}

	var location string
	if b.state.ServerClustered && !b.Driver().Info().Remote {
		location = b.state.ServerName
	}

	// Record new volume with authorizer.
	err = b.state.Authorizer.AddStoragePoolVolume(b.state.ShutdownCtx, srcBackup.Project, b.Name(), vol.Type().Singular(), srcBackup.Name, location)
	if err != nil {
		logger.Error("Failed to add storage volume to authorizer", logger.Ctx{"name": srcBackup.Name, "type": vol.Type(), "pool": b.Name(), "project": srcBackup.Project, "error": err})
	}

	b.state.Events.SendLifecycle(srcBackup.Project, lifecycle.StorageVolumeCreated.Event(vol, string(vol.Type()), srcBackup.Project, op, eventCtx))

	reverter.Success()
	return nil
}

// BackupBucket backups up a bucket to a tarball.
func (b *backend) BackupBucket(projectName string, bucketName string, tarWriter *instancewriter.InstanceTarWriter, op *operations.Operation) error {
	l := b.logger.AddContext(logger.Ctx{"project": projectName, "bucket": bucketName})
	l.Debug("BackupBucket started")
	defer l.Debug("BackupBucket finished")

	err := b.isStatusReady()
	if err != nil {
		return err
	}

	if !b.Driver().Info().Buckets {
		return errors.New("Storage pool does not support buckets")
	}

	memberSpecific := !b.Driver().Info().Remote // Member specific if storage pool isn't remote.

	var bucket *db.StorageBucket
	err = b.state.DB.Cluster.Transaction(context.TODO(), func(ctx context.Context, tx *db.ClusterTx) error {
		bucket, err = tx.GetStoragePoolBucket(ctx, b.id, projectName, memberSpecific, bucketName)
		return err
	})
	if err != nil {
		return err
	}

	backupKey, err := b.getFirstReadStorageBucketPoolKey(bucket.ID)
	if err != nil {
		return err
	}

	bucketURL := b.GetBucketURL(bucket.Name)
	if bucketURL == nil {
		return errors.New("The server is lacking a storage buckets listener address")
	}

	serverCert, rootCAs, err := b.bucketServerCert()
	if err != nil {
		return err
	}

	transferManager := s3.NewTransferManager(bucketURL, backupKey.AccessKey, backupKey.SecretKey, serverCert, rootCAs)

	err = transferManager.DownloadAllFiles(bucket.Name, tarWriter)
	if err != nil {
		return err
	}

	return nil
}

// CreateBucketFromBackup creates a bucket from a tarball.
func (b *backend) CreateBucketFromBackup(srcBackup backup.Info, srcData io.ReadSeeker, op *operations.Operation) error {
	l := b.logger.AddContext(logger.Ctx{"project": srcBackup.Project, "bucket": srcBackup.Name})
	l.Debug("CreateBucketFromBackup started")
	defer l.Debug("CreateBucketFromBackup finished")

	err := b.isStatusReady()
	if err != nil {
		return err
	}

	if !b.Driver().Info().Buckets {
		return errors.New("Storage pool does not support buckets")
	}

	if srcBackup.Config == nil || srcBackup.Config.Bucket == nil {
		return errors.New("Valid bucket config not found in index")
	}

	reverter := revert.New()
	defer reverter.Fail()

	bucketRequest := api.StorageBucketsPost{
		Name:             srcBackup.Name,
		StorageBucketPut: srcBackup.Config.Bucket.StorageBucketPut,
	}

	// Create the bucket to import.
	err = b.CreateBucket(srcBackup.Project, bucketRequest, op)
	if err != nil {
		return err
	}

	reverter.Add(func() { _ = b.DeleteBucket(srcBackup.Project, bucketRequest.Name, op) })

	// Upload all keys from the backup.
	for _, bucketKey := range srcBackup.Config.BucketKeys {
		if bucketKey == nil {
			return errors.New("Bad bucket key found in index")
		}

		bucketKeyRequest := api.StorageBucketKeysPost{
			Name:                bucketKey.Name,
			StorageBucketKeyPut: bucketKey.StorageBucketKeyPut,
		}

		_, err := b.CreateBucketKey(srcBackup.Project, srcBackup.Name, bucketKeyRequest, op)
		if err != nil {
			return err
		}
	}

	// Upload all files from the backup.
	backupKey, err := b.getFirstAdminStorageBucketPoolKey(srcBackup.Project, srcBackup.Name)
	if err != nil {
		return err
	}

	bucketURL := b.GetBucketURL(srcBackup.Name)
	if bucketURL == nil {
		return errors.New("The server is lacking a storage buckets listener address")
	}

	serverCert, rootCAs, err := b.bucketServerCert()
	if err != nil {
		return err
	}

	transferManager := s3.NewTransferManager(bucketURL, backupKey.AccessKey, backupKey.SecretKey, serverCert, rootCAs)
	err = transferManager.UploadAllFiles(srcBackup.Name, srcData)
	if err != nil {
		return err
	}

	reverter.Success()
	return nil
}

func (b *backend) getFirstReadStorageBucketPoolKey(bucketID int64) (*db.StorageBucketKey, error) {
	var backupKey *db.StorageBucketKey

	err := b.state.DB.Cluster.Transaction(context.TODO(), func(ctx context.Context, tx *db.ClusterTx) error {
		bucketKeys, err := tx.GetStoragePoolBucketKeys(ctx, bucketID)
		bucketKeysLen := len(bucketKeys)
		if (err == nil && bucketKeysLen <= 0) || errors.Is(err, sql.ErrNoRows) {
			return api.StatusErrorf(http.StatusNotFound, "Storage bucket key not found")
		} else if err != nil {
			return err
		}

		backupKey = bucketKeys[0]

		return nil
	})
	if err != nil {
		return nil, err
	}

	return backupKey, nil
}

func (b *backend) getFirstAdminStorageBucketPoolKey(projectName string, bucketName string) (*db.StorageBucketKey, error) {
	memberSpecific := !b.Driver().Info().Remote // Member specific if storage pool isn't remote.

	var bucket *db.StorageBucket
	err := b.state.DB.Cluster.Transaction(context.TODO(), func(ctx context.Context, tx *db.ClusterTx) error {
		var err error
		bucket, err = tx.GetStoragePoolBucket(ctx, b.id, projectName, memberSpecific, bucketName)
		return err
	})
	if err != nil {
		return nil, err
	}

	var bucketKey *db.StorageBucketKey

	err = b.state.DB.Cluster.Transaction(context.TODO(), func(ctx context.Context, tx *db.ClusterTx) error {
		bucketKeys, err := tx.GetStoragePoolBucketKeys(ctx, bucket.ID)
		bucketKeysLen := len(bucketKeys)
		if (err == nil && bucketKeysLen <= 0) || errors.Is(err, sql.ErrNoRows) {
			return api.StatusErrorf(http.StatusNotFound, "Storage bucket key not found")
		} else if err != nil {
			return err
		}

		for _, key := range bucketKeys {
			if key.Role == "admin" {
				bucketKey = key
				break
			}
		}

		if bucketKey == nil {
			return api.StatusErrorf(http.StatusNotFound, "No storage bucket admin key found")
		}

		return nil
	})
	if err != nil {
		return nil, err
	}

	return bucketKey, nil
}

// qcow2Rename points the layers of a QCOW2 volume at the paths that its snapshots get with the new volume name.
// The returned hook restores them, it must run while the volume has its current name.
func (b *backend) qcow2Rename(vol drivers.Volume, volSnaps []db.StorageVolumeArgs, newVolName string, projectName string, op *operations.Operation) (revert.Hook, error) {
	// Return if this is not a qcow2 image or if it has a single layer.
	if !drivers.IsQcow2Block(vol) || len(volSnaps) == 0 {
		return func() {}, nil
	}

	volPath, err := b.driver.GetQcow2BackingFilePath(vol)
	if err != nil {
		return nil, err
	}

	snapshotPath := func(snapVolName string) (string, error) {
		return b.driver.GetQcow2BackingFilePath(b.GetVolume(vol.Type(), vol.ContentType(), ProjectVolume(projectName, snapVolName, vol.Type()), nil))
	}

	type layer struct {
		path    string
		suffix  string
		newPath string
	}

	layers := make([]layer, 0, len(volSnaps)+1)
	for _, snap := range volSnaps {
		path, err := snapshotPath(snap.Name)
		if err != nil {
			return nil, err
		}

		_, snapName, _ := api.GetParentAndSnapshotName(snap.Name)
		newPath, err := snapshotPath(drivers.GetSnapshotVolumeName(newVolName, snapName))
		if err != nil {
			return nil, err
		}

		// What a snapshot adds to the path of its volume is the same with any volume name.
		common := 0
		for common < min(len(volPath), len(path)) && volPath[common] == path[common] {
			common++
		}

		layers = append(layers, layer{path: path, suffix: path[common:], newPath: newPath})
	}

	layers = append(layers, layer{path: volPath})

	// Lock the head before the first change, so that a chain held by another member is left untouched.
	lockedTask := func(task func() error, op *operations.Operation) error {
		return vol.MountWithSnapshotsTask(func(_ string, _ map[string]string, _ *operations.Operation) error {
			release, err := b.driver.AcquireVolumeExclusive(vol)
			if err != nil {
				return err
			}

			defer release()

			return task()
		}, op)
	}

	type change struct {
		path        string
		backingPath string
	}

	var changes []change

	rewrite := func() error {
		for i, current := range layers {
			imgInfo, err := drivers.Qcow2Info(current.path)
			if err != nil {
				return err
			}

			// A layer without a backing file holds all of its data.
			if imgInfo.BackingFilename == "" {
				continue
			}

			// Follow the layer's own link, as a refresh can leave links that differ from the order of the snapshots.
			// Only a link that names no snapshot of the volume follows that order.
			newPath, suffix := "", ""
			if i > 0 {
				newPath = layers[i-1].newPath
			}

			for _, snap := range layers {
				if len(snap.suffix) > len(suffix) && strings.HasSuffix(imgInfo.BackingFilename, snap.suffix) {
					newPath, suffix = snap.newPath, snap.suffix
				}
			}

			if newPath == "" || newPath == imgInfo.BackingFilename {
				continue
			}

			err = drivers.Qcow2Rebase(current.path, newPath)
			if err != nil {
				return err
			}

			changes = append(changes, change{path: current.path, backingPath: imgInfo.BackingFilename})
		}

		return nil
	}

	restore := func() error {
		var errs []error
		for _, c := range slices.Backward(changes) {
			errs = append(errs, drivers.Qcow2Rebase(c.path, c.backingPath))
		}

		return errors.Join(errs...)
	}

	warnOnError := func(f func() error) {
		logger.WarnOnError(f, "Failed restoring the backing files of a volume, rename it to repair them", logger.Ctx{"pool": b.name, "volume": vol.Name()})
	}

	err = lockedTask(func() error {
		err := rewrite()
		if err != nil {
			warnOnError(restore)
		}

		return err
	}, op)
	if err != nil {
		return nil, err
	}

	return func() { warnOnError(func() error { return lockedTask(restore, nil) }) }, nil
}

// qcow2SnapshotBatch collects the disks of a running VM so they all switch to their new overlay at once.
type qcow2SnapshotBatch struct {
	switches  []instance.Qcow2SnapshotSwitch
	reverter  *revert.Reverter
	unlocks   []locking.UnlockFunc
	committed bool
}

// newQcow2SnapshotBatch returns a new snapshot batch and a function ending it, which reverts what was
// prepared unless it was committed and then releases the batch's volume locks.
func newQcow2SnapshotBatch() (*qcow2SnapshotBatch, func()) {
	batch := &qcow2SnapshotBatch{reverter: revert.New()}

	return batch, func() {
		if !batch.committed {
			batch.reverter.Fail()
		}

		for _, unlock := range batch.unlocks {
			unlock()
		}
	}
}

// holdQcow2Layer keeps the disk of a running VM active under the name of its new snapshot until the returned function runs, and during a rollback until the disk has its name back.
func holdQcow2Layer(snapVol drivers.Volume, reverter *revert.Reverter) func() {
	snapVol.MountRefCountIncrement()
	reverter.Add(func() { snapVol.MountRefCountDecrement() })

	return func() {
		snapVol.MountRefCountDecrement()
		reverter.Add(func() { snapVol.MountRefCountIncrement() })
	}
}

// qcow2CreateSnapshot creates the QCOW2 volume snapshot.
// With a batch, which needs a running instance, the disk is only prepared and the returned hook reverts that
// preparation, it must be kept until the batch is committed.
func (b *backend) qcow2CreateSnapshot(vol drivers.Volume, snapVol drivers.Volume, projectName string, inst instance.Instance, devName string, stateful bool, batch *qcow2SnapshotBatch, op *operations.Operation) (revert.Hook, error) {
	// Return if this is not a qcow2 image.
	if vol.Config()["block.type"] != drivers.BlockVolumeTypeQcow2 {
		return nil, nil
	}

	reverter := revert.New()
	defer reverter.Fail()

	if vol.IsVMBlock() {
		fsParentVol := vol.NewVMBlockFilesystemVolume()
		fsVol := snapVol.NewVMBlockFilesystemVolume()

		// The helper can fail after creating the config snapshot.
		reverter.Add(func() { _ = drivers.Qcow2DeleteConfigSnapshot(fsParentVol, fsVol, nil) })

		err := drivers.Qcow2CreateConfigSnapshot(fsParentVol, fsVol, op)
		if err != nil {
			return nil, err
		}
	}

	running := inst != nil && inst.IsRunning()
	if stateful {
		batch = nil
	}

	// Only the running instance can switch the disks of a batch, so a snapshot completed without it would never be reverted.
	if batch != nil && !running {
		return nil, errors.New("The instance stopped during the creation of its snapshot")
	}

	// For a running instance, mount the snapshot to increase the volume's refCount.
	// The increased refCount protects against deallocating a volume that is
	// currently in use by the instance.
	if running {
		err := b.driver.MountVolumeSnapshot(snapVol, op)
		if err != nil {
			return nil, err
		}

		// Until the instance switches to the new overlay, the snapshot volume is still its disk and must stay active.
		reverter.Add(func() {
			snapVol.MountRefCountDecrement()
			if snapVol.IsVMBlock() {
				_, _ = b.driver.UnmountVolumeSnapshot(snapVol.NewVMBlockFilesystemVolume(), nil)
			}
		})
	}

	snapVolDevPath, err := b.driver.GetQcow2BackingFilePath(snapVol)
	if err != nil {
		return nil, err
	}

	var parentDiskPath string
	err = vol.MountWithSnapshotsTask(func(_ string, _ map[string]string, parentOp *operations.Operation) error {
		// Only a mounted volume keeps its device, another user of a stopped VM can deactivate it until then.
		var err error
		parentDiskPath, err = b.driver.GetVolumeDiskPath(vol)
		if err != nil {
			return err
		}

		// CreateVolumeSnapshot already made the new head's image.
		if running {
			return nil
		}

		// The new head takes over the disk's dirty bitmaps, as it does for a running instance.
		return drivers.Qcow2MoveSnapshotBitmaps(snapVolDevPath, parentDiskPath)
	}, op)
	if err != nil {
		return nil, err
	}

	if running {
		if batch != nil {
			sw, cleanup, err := inst.PrepareQcow2Snapshot(parentDiskPath, devName)
			if err != nil {
				return nil, err
			}

			reverter.Add(cleanup)
			batch.switches = append(batch.switches, sw)

			undo := reverter.Clone().Fail
			reverter.Success()

			return undo, nil
		}

		_, snapshotName, isSnap := api.GetParentAndSnapshotName(snapVol.Name())
		if !isSnap {
			return nil, errors.New("Volume name must be a snapshot")
		}

		err = inst.CreateQcow2Snapshot(parentDiskPath, devName, snapshotName, snapVolDevPath, stateful)
		if err != nil {
			return nil, err
		}
	}

	reverter.Success()
	return nil, nil
}

// qcow2CanRestoreSnapshot checks if a qcow2 snapshot can be restored.
func (b *backend) qcow2CanRestoreSnapshot(vol drivers.Volume, snapVol drivers.Volume, projectName string) error {
	if vol.Config()["block.type"] != drivers.BlockVolumeTypeQcow2 {
		return fmt.Errorf("Not a QCOW2 volume type")
	}

	snapVolDevPath, err := b.driver.GetQcow2BackingFilePath(snapVol)
	if err != nil {
		return err
	}

	// Get snapshots.
	_, volName := project.StorageVolumeParts(vol.Name())
	volSnaps, err := VolumeDBSnapshotsGet(b, projectName, volName, vol.Type())
	if err != nil {
		return err
	}

	err = vol.MountWithSnapshotsTask(func(_ string, _ map[string]string, op *operations.Operation) error {
		parentDiskPath, err := b.driver.GetVolumeDiskPath(vol)
		if err != nil {
			return err
		}

		imgInfo, err := drivers.Qcow2Info(parentDiskPath)
		if err != nil {
			return err
		}

		// Restoring is allowed only for the most recent snapshot.
		if imgInfo.BackingFilename != snapVolDevPath {
			if util.IsFalseOrEmpty(vol.ExpandedConfig("lvmcluster.remove_snapshots")) {
				return fmt.Errorf("Snapshot %q cannot be restored due to subsequent snapshot(s). Set lvmcluster.remove_snapshots to override", snapVol.Name())
			}

			snapNames := make(map[string]string, len(volSnaps))
			for _, snap := range volSnaps {
				currentSnapVol := b.GetVolume(vol.Type(), vol.ContentType(), ProjectVolume(projectName, snap.Name, vol.Type()), nil)
				currentSnapVolDiskPath, err := b.driver.GetQcow2BackingFilePath(currentSnapVol)
				if err != nil {
					return err
				}

				_, snapNames[currentSnapVolDiskPath], _ = api.GetParentAndSnapshotName(snap.Name)
			}

			// The snapshots to delete are the layers above the restored one, which can have another order than the records.
			snapshots := []string{}
			for path := imgInfo.BackingFilename; path != snapVolDevPath; path = imgInfo.BackingFilename {
				snapName, ok := snapNames[path]
				if !ok {
					return fmt.Errorf("Snapshot %q not found while restoring", snapVol.Name())
				}

				// Each layer counts once, so that a damaged chain ends.
				delete(snapNames, path)
				snapshots = append(snapshots, snapName)
				imgInfo, err = drivers.Qcow2Info(path)
				if err != nil {
					return err
				}
			}

			// Setup custom error to tell the backend what to delete.
			return drivers.ErrDeleteSnapshots{Snapshots: snapshots}
		}

		return nil
	}, nil)
	if err != nil {
		return err
	}

	return nil
}

// qcow2RestoreSnapshot restores the QCOW2 volume snapshot.
func (b *backend) qcow2RestoreSnapshot(vol drivers.Volume, snapVol drivers.Volume, projectName string, op *operations.Operation) error {
	// Return if this is not a qcow2 image.
	if vol.Config()["block.type"] != drivers.BlockVolumeTypeQcow2 {
		return nil
	}

	// Keep creations and deletions of the volume's snapshots out from the check until the new head is complete.
	unlock, err := b.lockVolumeSnapshots(vol.Type(), vol.Name())
	if err != nil {
		return err
	}

	defer unlock()

	return b.qcow2RestoreSnapshotLocked(vol, snapVol, projectName, op)
}

// qcow2RestoreSnapshotLocked restores the QCOW2 volume snapshot, its caller holds the lock of the volume's snapshots.
func (b *backend) qcow2RestoreSnapshotLocked(vol drivers.Volume, snapVol drivers.Volume, projectName string, op *operations.Operation) error {
	err := b.qcow2CanRestoreSnapshot(vol, snapVol, projectName)
	if err != nil {
		return err
	}

	snapVolDevPath, err := b.driver.GetQcow2BackingFilePath(snapVol)
	if err != nil {
		return err
	}

	var imgInfo *drivers.ImageInfo
	var resizeErr error

	err = vol.MountWithSnapshotsTask(func(_ string, _ map[string]string, op *operations.Operation) error {
		parentDiskPath, err := b.driver.GetVolumeDiskPath(vol)
		if err != nil {
			return err
		}

		err = drivers.Qcow2Create(parentDiskPath, snapVolDevPath, 0)
		if err != nil {
			return err
		}

		if vol.IsVMBlock() {
			// The new image has the snapshot's size.
			imgInfo, resizeErr = drivers.Qcow2Info(parentDiskPath)
		}

		return nil
	}, op)
	if err != nil {
		return err
	}

	if vol.IsVMBlock() {
		fsParentVol := vol.NewVMBlockFilesystemVolume()
		fsVol := snapVol.NewVMBlockFilesystemVolume()
		err = drivers.Qcow2RestoreConfigSnapshot(fsParentVol, fsVol, op)
		if err != nil {
			return err
		}

		// Shrinking a volume grown since the snapshot is safe as its new image is still empty.
		if resizeErr == nil {
			resizeErr = b.driver.SetVolumeQuota(vol, strconv.Itoa(imgInfo.VirtualSize), true, op)
		}

		if resizeErr != nil {
			b.logger.Warn("Failed resizing restored volume to the snapshot's size", logger.Ctx{"volume": vol.Name(), "err": resizeErr})
		}
	}

	return nil
}

// qcow2RenameSnapshot renames the QCOW2 volume snapshot.
func (b *backend) qcow2RenameSnapshot(vol drivers.Volume, snapVol drivers.Volume, newVolName string, projectName string, inst instance.Instance, devName string, op *operations.Operation) (revert.Hook, error) {
	// Return if this is not a qcow2 image.
	if vol.Config()["block.type"] != drivers.BlockVolumeTypeQcow2 {
		return func() {}, nil
	}

	reverter := revert.New()
	defer reverter.Fail()

	newSnapVol := b.GetVolume(vol.Type(), vol.ContentType(), ProjectVolume(projectName, newVolName, vol.Type()), nil)
	newSnapVolDiskPath, err := b.driver.GetQcow2BackingFilePath(newSnapVol)
	if err != nil {
		return nil, err
	}

	snapVolDiskPath, err := b.driver.GetQcow2BackingFilePath(snapVol)
	if err != nil {
		return nil, err
	}

	// Get snapshots.
	_, volName := project.StorageVolumeParts(vol.Name())
	volSnaps, err := VolumeDBSnapshotsGet(b, projectName, volName, vol.Type())
	if err != nil {
		return nil, err
	}

	// QEMU holds the chain of a running instance open, so it has to update the child itself.
	if inst != nil && inst.IsRunning() {
		_, snapName, _ := api.GetParentAndSnapshotName(snapVol.Name())

		snapIndex := -1
		for index, snap := range volSnaps {
			_, currentSnapName, _ := api.GetParentAndSnapshotName(snap.Name)
			if currentSnapName == snapName {
				snapIndex = index
				break
			}
		}

		err = b.qcow2CheckRunningLayer(vol, snapVol, snapIndex, "")
		if err != nil {
			return nil, err
		}

		err = inst.RenameQcow2Snapshot(devName, snapIndex, newSnapVolDiskPath)
		if err != nil {
			return nil, err
		}

		reverter.Add(func() { _ = inst.RenameQcow2Snapshot(devName, snapIndex, snapVolDiskPath) })
	} else {
		err = b.qcow2RebaseRenamedSnapshot(vol, snapVolDiskPath, newSnapVolDiskPath, volSnaps, projectName, op)
		if err != nil {
			return nil, err
		}

		reverter.Add(func() {
			_ = b.qcow2RebaseRenamedSnapshot(vol, newSnapVolDiskPath, snapVolDiskPath, volSnaps, projectName, nil)
		})
	}

	if vol.IsVMBlock() {
		fsParentVol := vol.NewVMBlockFilesystemVolume()
		fsVol := snapVol.NewVMBlockFilesystemVolume()
		_, oldName, _ := api.GetParentAndSnapshotName(snapVol.Name())
		_, newName, _ := api.GetParentAndSnapshotName(newVolName)
		err = drivers.Qcow2RenameConfigSnapshot(fsParentVol, fsVol, newName, op)
		if err != nil {
			return nil, err
		}

		reverter.Add(func() {
			_ = drivers.Qcow2RenameConfigSnapshot(fsParentVol, newSnapVol.NewVMBlockFilesystemVolume(), oldName, nil)
		})
	}

	cleanup := reverter.Clone().Fail
	reverter.Success()

	return cleanup, nil
}

// qcow2UnmountRunningSnapshot drops the mount a running instance holds on a qcow2 snapshot, which stays active in its backing chain.
func (b *backend) qcow2UnmountRunningSnapshot(snapVol drivers.Volume, op *operations.Operation) error {
	snapVol.MountRefCountDecrement()

	if snapVol.IsVMBlock() {
		fsVol := snapVol.NewVMBlockFilesystemVolume()
		_, err := b.driver.UnmountVolumeSnapshot(fsVol, op)
		if err != nil {
			if linux.IsMountPoint(fsVol.MountPath()) {
				fsVol.MountRefCountIncrement()
			}

			snapVol.MountRefCountIncrement()
			return err
		}
	}

	return nil
}

// qcow2RebaseRenamedSnapshot points the qcow2 images backed by a renamed snapshot at its new path.
func (b *backend) qcow2RebaseRenamedSnapshot(vol drivers.Volume, snapVolDiskPath string, newSnapVolDiskPath string, volSnaps []db.StorageVolumeArgs, projectName string, op *operations.Operation) error {
	// Update the metadata of the parent if it points to a renamed volume.
	return vol.MountWithSnapshotsTask(func(_ string, _ map[string]string, op *operations.Operation) error {
		parentDiskPath, err := b.driver.GetVolumeDiskPath(vol)
		if err != nil {
			return err
		}

		imgInfo, err := drivers.Qcow2Info(parentDiskPath)
		if err != nil {
			return err
		}

		if imgInfo.BackingFilename == snapVolDiskPath {
			err = drivers.Qcow2Rebase(parentDiskPath, newSnapVolDiskPath)
			if err != nil {
				return err
			}
		}

		// Update the metadata of the snapshot which points to a renamed volume.
		for _, snap := range volSnaps {
			currentSnapVol := b.GetVolume(vol.Type(), vol.ContentType(), ProjectVolume(projectName, snap.Name, vol.Type()), nil)
			currentSnapVolDiskPath, err := b.driver.GetQcow2BackingFilePath(currentSnapVol)
			if err != nil {
				return err
			}

			imgInfo, err := drivers.Qcow2Info(currentSnapVolDiskPath)
			if err != nil {
				return err
			}

			if imgInfo.BackingFilename == snapVolDiskPath {
				err = drivers.Qcow2Rebase(currentSnapVolDiskPath, newSnapVolDiskPath)
				if err != nil {
					return err
				}
			}
		}

		return nil
	}, op)
}

// qcow2DeleteSnapshot deletes the QCOW2 volume snapshot.
func (b *backend) qcow2DeleteSnapshot(vol drivers.Volume, snapVol drivers.Volume, projectName string, inst instance.Instance, devName string, op *operations.Operation) error {
	l := b.logger.AddContext(logger.Ctx{"backend": b.name, "instance": vol.Name()})
	l.Debug("qcow2DeleteInstanceSnapshot started")
	defer l.Debug("qcow2DeleteInstanceSnapshot finished")

	// Return if this is not a qcow2 image.
	if vol.Config()["block.type"] != drivers.BlockVolumeTypeQcow2 {
		return nil
	}

	_, volName := project.StorageVolumeParts(vol.Name())

	// Get snapshots.
	volSnaps, err := VolumeDBSnapshotsGet(b, projectName, volName, vol.Type())
	if err != nil {
		return err
	}

	_, snapName, _ := api.GetParentAndSnapshotName(snapVol.Name())

	snapIndex := -1
	childName := vol.Name()
	backingFilename := ""

	// Find snapshot index to delete and its child if exists.
	for index, snap := range volSnaps {
		_, currentSnapName, _ := api.GetParentAndSnapshotName(snap.Name)
		if snapName == currentSnapName {
			snapIndex = index

			if index+1 < len(volSnaps) {
				childName = ProjectVolume(projectName, volSnaps[index+1].Name, vol.Type())
			}

			break
		}
	}

	// A live commit runs within the driver, which also gives the snapshot its child's name.
	committed := false

	// The stop that deletes an ephemeral VM still holds its operation after QEMU ended, which keeps it counted as running.
	if inst != nil && inst.IsRunning() && !operationlock.Get(inst.Project().Name, inst.Name()).ProcessEnded() {
		// An unfinished deletion took a node out of the running chain, so the positions of the snapshots after it no longer match.
		for index := 0; index < snapIndex; index++ {
			earlierVol := b.GetVolume(vol.Type(), vol.ContentType(), ProjectVolume(projectName, volSnaps[index].Name, vol.Type()), nil)
			exists, err := b.driver.HasVolume(earlierVol)
			if err != nil {
				return err
			}

			if !exists {
				return fmt.Errorf("Cannot delete qcow2 snapshot %q while the deletion of earlier snapshot %q is unfinished, retry its deletion first", volSnaps[snapIndex].Name, volSnaps[index].Name)
			}
		}

		// A later snapshot's unfinished deletion doesn't move this snapshot's nodes, so it's left out of the count.
		err = qcow2CheckBlockCount(inst, devName, volName, len(volSnaps), func() (int, error) {
			missing := 0
			for _, snap := range volSnaps[snapIndex+1:] {
				laterVol := b.GetVolume(vol.Type(), vol.ContentType(), ProjectVolume(projectName, snap.Name, vol.Type()), nil)
				exists, err := b.driver.HasVolume(laterVol)
				if err != nil {
					return 0, err
				}

				if !exists {
					missing++
				}
			}

			return missing, nil
		})
		if err != nil {
			return err
		}

		if snapIndex+1 < len(volSnaps) {
			tmpVol := b.GetVolume(vol.Type(), vol.ContentType(), ProjectVolume(projectName, volSnaps[snapIndex+1].Name, vol.Type()), nil)
			diskPath, err := b.driver.GetQcow2BackingFilePath(tmpVol)
			if err != nil {
				return err
			}

			backingFilename = diskPath
		}

		childPath := backingFilename
		if childPath == "" {
			childPath, err = b.driver.GetQcow2BackingFilePath(vol)
			if err != nil {
				return err
			}
		}

		// The records can have another order than the layers, and the commit would then replace a volume it didn't merge.
		err = b.qcow2CheckRunningLayer(vol, snapVol, snapIndex, childPath)
		if err != nil {
			return err
		}

		// A copy that has the snapshot's config mounted refuses the deletion. That has to come first, as a record left without its volume after the merge keeps the instance from stopping and starting.
		if snapVol.IsVMBlock() {
			// The instance mounted it with the parent's config.
			fsVol := b.GetVolume(vol.Type(), vol.ContentType(), snapVol.Name(), vol.Config()).NewVMBlockFilesystemVolume()
			_, err = b.driver.UnmountVolumeSnapshot(fsVol, op)

			defer func() {
				// An instance that has stopped meanwhile gave back its references, also the one of the snapshot's disk.
				if committed || !snapVol.MountInUse() {
					return
				}

				// The instance keeps the snapshot and its reference, whether the config is still mounted or not.
				err := b.driver.MountVolumeSnapshot(fsVol, op)
				if err != nil {
					l.Warn("Failed mounting the config volume of a snapshot that wasn't deleted", logger.Ctx{"snapshot": snapVol.Name(), "err": err})
				}
			}()

			if err != nil {
				return fmt.Errorf("Failed releasing snapshot %q for its deletion: %w", snapVol.Name(), err)
			}
		}

		err = b.qcow2GrowForCommit(vol, snapVol, childPath, op)
		if err != nil {
			return err
		}

		err = b.driver.Qcow2CommitHead(snapVol, childName, func(moveAside func() error) error {
			return inst.DeleteQcow2Snapshot(devName, snapIndex, backingFilename, moveAside)
		})
		if err != nil {
			return err
		}

		committed = true

		// QEMU had the snapshot's volume open until now, and it lives on under the child's name.
		snapVol.MountRefCountDecrement()
	} else {
		var destinationVol string

		snapVolDiskPath, err := b.driver.GetQcow2BackingFilePath(snapVol)
		if err != nil {
			return err
		}

		// Get parent volume backing file
		parentVolDiskPath, err := b.driver.GetQcow2BackingFilePath(vol)
		if err != nil {
			return err
		}

		// Check if the main volume is the parent of the snapshot to be deleted.
		err = vol.MountWithSnapshotsTask(func(_ string, _ map[string]string, op *operations.Operation) error {
			var childVol drivers.Volume

			parentDiskPath, err := b.driver.GetVolumeDiskPath(vol)
			if err != nil {
				return err
			}

			imgInfo, err := drivers.Qcow2Info(parentDiskPath)
			if err != nil {
				return err
			}

			if imgInfo.BackingFilename == snapVolDiskPath {
				destinationVol = parentVolDiskPath
				childVol = vol
			}

			// Check which snapshot is the parent of the snapshot to be deleted.
			// Record information about the snapshot that will be deleted.
			for _, snap := range volSnaps {
				currentSnapVol := b.GetVolume(vol.Type(), vol.ContentType(), ProjectVolume(projectName, snap.Name, vol.Type()), nil)
				currentSnapVolDiskPath, err := b.driver.GetQcow2BackingFilePath(currentSnapVol)
				if err != nil {
					return err
				}

				imgInfo, err := drivers.Qcow2Info(currentSnapVolDiskPath)
				if err != nil {
					// An interrupted deletion can leave the record of a snapshot whose volume was merged.
					exists, existsErr := b.driver.HasVolume(currentSnapVol)
					if existsErr == nil && !exists {
						continue
					}

					return err
				}

				if imgInfo.BackingFilename == snapVolDiskPath {
					// The merge would take the snapshot away from the other image.
					if destinationVol != "" {
						return fmt.Errorf("Cannot delete qcow2 snapshot %q as both %q and %q are based on it", snapVol.Name(), childVol.Name(), currentSnapVol.Name())
					}

					destinationVol = currentSnapVolDiskPath
					childVol = currentSnapVol
				}
			}

			if destinationVol == "" {
				return fmt.Errorf("Cannot delete qcow2 snapshot %q as no layer of the disk is based on it (a refresh by an older version can leave it so): refresh the volume once with --volume-only (an instance with --instance-only), from its source or from a copy of itself, then delete the snapshot", snapVol.Name())
			}

			// The records can lack the snapshot or have another order than the layers, so only the merged child gets replaced.
			childName = childVol.Name()

			// Growing the snapshot's volume takes and releases its lock, so it comes before the locks of the commit.
			err = b.qcow2GrowForCommit(vol, snapVol, destinationVol, op)
			if err != nil {
				return err
			}

			// Lock the images the commit changes, so that a chain still held by another member is left untouched.
			releaseSnap, err := b.driver.AcquireVolumeExclusive(snapVol)
			if err != nil {
				return err
			}

			defer releaseSnap()

			releaseChild, err := b.driver.AcquireVolumeExclusive(childVol)
			if err != nil {
				return err
			}

			defer releaseChild()

			// The snapshot takes the head's place, so it must not bring back bitmaps the head no longer has.
			if childVol.Name() == vol.Name() {
				err = drivers.Qcow2RemoveBaseOnlyBitmaps(destinationVol, snapVolDiskPath)
				if err != nil {
					return err
				}
			}

			// Commit the child into the snapshot before cleanup.
			err = drivers.Qcow2Commit(destinationVol)
			if err != nil {
				return err
			}

			return nil
		}, op)
		if err != nil {
			return err
		}
	}

	if vol.IsVMBlock() {
		fsParentVol := vol.NewVMBlockFilesystemVolume()
		fsVol := snapVol.NewVMBlockFilesystemVolume()
		err = drivers.Qcow2DeleteConfigSnapshot(fsParentVol, fsVol, op)
		if err != nil {
			return err
		}
	}

	if committed {
		return nil
	}

	// Performs post operation cleanup, including renaming and removing volumes.
	err = b.driver.Qcow2DeletionCleanup(snapVol, childName)
	if err != nil {
		return err
	}

	return nil
}

// qcow2CheckRunningLayer refuses when a snapshot of a running disk isn't at the position of its record or, if given, directly below childPath, as QEMU takes the layers by position.
func (b *backend) qcow2CheckRunningLayer(vol drivers.Volume, snapVol drivers.Volume, snapIndex int, childPath string) error {
	headPath, err := b.driver.GetQcow2BackingFilePath(vol)
	if err != nil {
		return err
	}

	snapPath, err := b.driver.GetQcow2BackingFilePath(snapVol)
	if err != nil {
		return err
	}

	chain, err := drivers.Qcow2BackingChain(headPath)
	if err != nil {
		return err
	}

	// The disk comes first, then its layers from the newest to the oldest.
	layers := append([]string{headPath}, chain...)
	index := len(chain) - snapIndex
	if index < 1 || index > len(chain) || layers[index] != snapPath || (childPath != "" && layers[index-1] != childPath) {
		return fmt.Errorf("Cannot use qcow2 snapshot %q of a running instance as the disk's layers have another order than its snapshots, stop the instance first", snapVol.Name())
	}

	return nil
}

// qcow2GrowForCommit makes room in a snapshot's volume for its child's layer, as the disk may have been grown since the snapshot.
func (b *backend) qcow2GrowForCommit(vol drivers.Volume, snapVol drivers.Volume, childPath string, op *operations.Operation) error {
	imgInfo, err := drivers.Qcow2Info(childPath)
	if err != nil {
		return fmt.Errorf("Failed growing the volume of snapshot %q to take over newer data from %q: %w", snapVol.Name(), childPath, err)
	}

	// The snapshot may have lost its record, so its volume is described by the parent's config.
	targetVol := b.GetVolume(vol.Type(), vol.ContentType(), snapVol.Name(), vol.Config())
	err = b.driver.SetVolumeQuota(targetVol, strconv.Itoa(imgInfo.VirtualSize), false, op)
	if err != nil && !errors.Is(err, drivers.ErrCannotBeShrunk) {
		return fmt.Errorf("Failed growing the volume of snapshot %q to take over newer data: %w", snapVol.Name(), err)
	}

	return nil
}

// GrowCustomVolumeImage grows the qcow2 image of a custom volume whose instance the caller found cleanly stopped on this member.
func GrowCustomVolumeImage(s *state.State, poolName string, projectName string, volName string, size int64, op *operations.Operation) error {
	pool, err := LoadByName(s, poolName)
	if err != nil {
		return err
	}

	b, ok := pool.(*backend)
	if !ok {
		return errors.New("Pool is not a backend")
	}

	dbVol, err := VolumeDBGet(b, projectName, volName, drivers.VolumeTypeCustom)
	if err != nil {
		return err
	}

	vol := b.GetVolume(drivers.VolumeTypeCustom, drivers.ContentTypeBlock, project.StorageVolume(projectName, volName), dbVol.Config)
	return b.qcow2Resize(nil, vol, strconv.FormatInt(size, 10), op)
}

// qcow2Resize resizes a QCOW2 volume; a nil instance means the caller found no running instance using it.
func (b *backend) qcow2Resize(inst instance.Instance, vol drivers.Volume, size string, op *operations.Operation) error {
	// Return if this is not a qcow2 image.
	if !drivers.IsQcow2Block(vol) {
		return nil
	}

	if inst != nil {
		// A running instance is resized over QMP, and one in status Error may still have a QEMU holding the image.
		status := inst.State()
		if status == strings.ToUpper(api.Error.String()) {
			return fmt.Errorf("Cannot resize the qcow2 disk of instance %q in status %q", inst.Name(), status)
		}

		if status != strings.ToUpper(api.Stopped.String()) {
			return nil
		}
	}

	sizeBytes, err := units.ParseByteSizeString(size)
	if err != nil {
		return err
	}

	if sizeBytes <= 0 {
		return nil
	}

	const minSizeBytes = 512

	// Round the size to closest minSizeBytes bytes.
	sizeBytes = drivers.RoundAbove(minSizeBytes, sizeBytes)

	// The volume of a stopped instance is deactivated, mount it with the snapshots backing it for the resize.
	return vol.MountWithSnapshotsTask(func(_ string, _ map[string]string, _ *operations.Operation) error {
		volDiskPath, err := b.driver.GetVolumeDiskPath(vol)
		if err != nil {
			return err
		}

		imgInfo, err := drivers.Qcow2Info(volDiskPath)
		if err != nil {
			return err
		}

		// An equal size needs no resize, as after an earlier attempt or with an equivalent size string.
		if sizeBytes == int64(imgInfo.VirtualSize) {
			return nil
		}

		if sizeBytes < int64(imgInfo.VirtualSize) {
			return fmt.Errorf("Qcow2 volume cannot be shrunk: %w", drivers.ErrCannotBeShrunk)
		}

		err = drivers.Qcow2Resize(volDiskPath, sizeBytes)
		if err != nil {
			return err
		}

		// Move the GPT alt header to the end of the guest disk.
		if vol.IsVMBlock() {
			nbdPath, err := drivers.ConnectQemuNbd(volDiskPath, "qcow2", "", false)
			if err != nil {
				return err
			}

			defer func() {
				_ = drivers.DisconnectQemuNbdWait(nbdPath)
			}()

			err = drivers.MoveGPTAltHeader(b.logger, nbdPath)
			if err != nil {
				return err
			}
		}

		return nil
	}, op)
}

// qcow2BackingPaths returns the devices of the backing chain of a qcow2 image, and the paths that name the volumes of the image and of its chain.
func (b *backend) qcow2BackingPaths(vol drivers.Volume, diskPath string, projectName string) ([]string, []string, error) {
	if vol.Config()["block.type"] != drivers.BlockVolumeTypeQcow2 {
		return nil, nil, nil
	}

	volumePath, err := b.driver.GetQcow2BackingFilePath(vol)
	if err != nil {
		return nil, nil, err
	}

	backingPaths := []string{}
	diskPathSnapshot := map[string]string{}

	// Get snapshots.
	_, volName := project.StorageVolumeParts(vol.Name())
	volSnaps, err := VolumeDBSnapshotsGet(b, projectName, volName, vol.Type())
	if err != nil {
		return nil, nil, err
	}

	for _, snap := range volSnaps {
		currentSnapVol := b.GetVolume(vol.Type(), vol.ContentType(), ProjectVolume(projectName, snap.Name, vol.Type()), nil)
		currentSnapVolDiskPath, err := b.driver.GetQcow2BackingFilePath(currentSnapVol)
		if err != nil {
			return nil, nil, err
		}

		_, snapName, _ := api.GetParentAndSnapshotName(snap.Name)
		diskPathSnapshot[currentSnapVolDiskPath] = snapName
	}

	b.logger.Debug("Disk path snapshots map:", logger.Ctx{"diskPathSnapshots": diskPathSnapshot})

	var chainPaths []string
	err = vol.MountWithSnapshotsTask(func(_ string, _ map[string]string, op *operations.Operation) error {
		chainPaths, err = drivers.Qcow2BackingChain(diskPath)
		if err != nil {
			return err
		}

		for _, p := range chainPaths {
			snapName, ok := diskPathSnapshot[p]
			if !ok {
				return b.qcow2MissingBackingSnapshotError(vol, p, projectName, volName)
			}

			snapVolName := drivers.GetSnapshotVolumeName(vol.Name(), snapName)
			snapVol := b.GetVolume(vol.Type(), vol.ContentType(), snapVolName, nil)

			volDiskPath, err := b.driver.GetVolumeDiskPath(snapVol)
			if err != nil {
				return err
			}

			backingPaths = append(backingPaths, volDiskPath)
		}

		return nil
	}, nil)
	if err != nil {
		return nil, nil, err
	}

	return backingPaths, append([]string{volumePath}, chainPaths...), nil
}

// qcow2MissingBackingSnapshotError returns the error for a layer of a qcow2 volume's chain that matches none of its
// snapshot records. For a VM it names the instance snapshot the layer belongs to, so that it can be deleted.
func (b *backend) qcow2MissingBackingSnapshotError(vol drivers.Volume, layerPath string, projectName string, volName string) error {
	missingErr := fmt.Errorf("Layer %q of volume %q belongs to none of its recorded snapshots", layerPath, volName)
	if vol.Type() != drivers.VolumeTypeVM {
		return missingErr
	}

	var snapNames []string
	err := b.state.DB.Cluster.Transaction(context.TODO(), func(ctx context.Context, tx *db.ClusterTx) error {
		var err error
		snapNames, err = tx.GetInstanceSnapshotsNames(ctx, projectName, volName)
		return err
	})
	if err != nil {
		return missingErr
	}

	for _, snapName := range snapNames {
		snapVol := b.GetVolume(vol.Type(), vol.ContentType(), ProjectVolume(projectName, snapName, vol.Type()), nil)
		snapPath, err := b.driver.GetQcow2BackingFilePath(snapVol)
		if err != nil || snapPath != layerPath {
			continue
		}

		return fmt.Errorf("Snapshot %q of volume %q has no storage volume record for its layer %q, if the snapshot is no longer needed delete it and try again", snapName, volName, layerPath)
	}

	return missingErr
}

// qcow2CheckRunningChain checks snapshot LVs and the running block-node count.
func (b *backend) qcow2CheckRunningChain(inst instance.Instance, vol drivers.Volume, projectName string, volName string, devName string) error {
	if inst == nil || !inst.IsRunning() {
		return nil
	}

	volSnaps, err := VolumeDBSnapshotsGet(b, projectName, volName, vol.Type())
	if err != nil {
		return err
	}

	for _, snap := range volSnaps {
		snapVol := b.GetVolume(vol.Type(), vol.ContentType(), ProjectVolume(projectName, snap.Name, vol.Type()), nil)
		exists, err := b.driver.HasVolume(snapVol)
		if err != nil {
			return err
		}

		if !exists {
			return fmt.Errorf("Cannot use live qcow2 volume %q while a snapshot deletion is unfinished: the volume of snapshot %q is missing, repeat the interrupted deletion first", volName, snap.Name)
		}
	}

	// QEMU selects the layers by position, so each one must be a snapshot.
	_, _, err = b.qcow2BlockIndexes(vol, projectName, volName, true)
	if err != nil {
		return err
	}

	// A VM volume is the instance's root disk.
	if devName == "" && vol.IsVMBlock() {
		devName, _, err = internalInstance.GetRootDiskDevice(inst.ExpandedDevices().CloneNative())
		if err != nil {
			return err
		}
	}

	return qcow2CheckBlockCount(inst, devName, volName, len(volSnaps), nil)
}

// qcow2CheckBlockCount refuses when a running disk's qcow2 block-node count differs from its snapshots plus head.
func qcow2CheckBlockCount(inst instance.Instance, devName string, volName string, snapshotCount int, unfinished func() (int, error)) error {
	blockCount, err := inst.Qcow2BlockCount(devName)
	if err != nil {
		return fmt.Errorf("Failed checking running qcow2 block chain for volume %q: %w", volName, err)
	}

	// Snapshots whose deletion is unfinished have already left the chain, they're only looked up on a mismatch.
	if blockCount != snapshotCount+1 && unfinished != nil {
		missing, err := unfinished()
		if err != nil {
			return err
		}

		snapshotCount -= missing
	}

	expectedCount := snapshotCount + 1
	// One layer less is what a snapshot creation that ended before QEMU's switch leaves until a restart.
	if blockCount == expectedCount-1 && snapshotCount > 0 {
		return fmt.Errorf("Cannot use live qcow2 volume %q: its running chain has one layer less than expected, as when a snapshot creation was interrupted before the instance switched to its new layer: stop and start the instance; the newest snapshots may hold writes made after they were taken", volName)
	}

	if blockCount != expectedCount {
		return fmt.Errorf("Cannot use live qcow2 volume %q: running block chain has %d nodes, expected %d for %d snapshots", volName, blockCount, expectedCount, snapshotCount)
	}

	return nil
}

// qcow2BlockIndexes returns the position of each snapshot of a qcow2 volume in its block chain, oldest first,
// along with the position of the volume itself. For a running disk they come from the chain of its images, as the
// records can have another order, such as after a refresh brought back a deleted snapshot. Otherwise only the names count.
func (b *backend) qcow2BlockIndexes(vol drivers.Volume, projectName string, volName string, running bool) (map[string]int, int, error) {
	if running {
		// Creations and deletions move the images around, so take the chain between them.
		unlock, err := b.lockVolumeSnapshots(vol.Type(), ProjectVolume(projectName, volName, vol.Type()))
		if err != nil {
			return nil, 0, err
		}

		defer unlock()
	}

	volSnaps, err := VolumeDBSnapshotsGet(b, projectName, volName, vol.Type())
	if err != nil {
		return nil, 0, err
	}

	indexes := make(map[string]int, len(volSnaps))
	if !running {
		for i, snap := range volSnaps {
			_, snapName, _ := api.GetParentAndSnapshotName(snap.Name)
			indexes[snapName] = i
		}

		return indexes, len(volSnaps), nil
	}

	layerPath := func(name string) (string, error) {
		return b.driver.GetQcow2BackingFilePath(b.GetVolume(vol.Type(), vol.ContentType(), ProjectVolume(projectName, name, vol.Type()), nil))
	}

	snapNames := make(map[string]string, len(volSnaps))
	for _, snap := range volSnaps {
		path, err := layerPath(snap.Name)
		if err != nil {
			return nil, 0, err
		}

		_, snapNames[path], _ = api.GetParentAndSnapshotName(snap.Name)
	}

	headPath, err := layerPath(volName)
	if err != nil {
		return nil, 0, err
	}

	chain, err := drivers.Qcow2BackingChain(headPath)
	if err != nil {
		return nil, 0, err
	}

	// The chain lists the layers below the disk from the newest to the oldest, each of them one snapshot.
	errMismatch := fmt.Errorf("Cannot use live qcow2 volume %q as its layers don't match its snapshots", volName)
	if len(chain) != len(volSnaps) {
		return nil, 0, errMismatch
	}

	for i, path := range chain {
		snapName, ok := snapNames[path]
		if !ok {
			return nil, 0, errMismatch
		}

		delete(snapNames, path)
		indexes[snapName] = len(chain) - 1 - i
	}

	return indexes, len(chain), nil
}

// qcow2TransferError adds to the error of a transfer that read a running instance's disk through its QEMU whether the
// instance has stopped since, as the reads end with it.
func qcow2TransferError(inst instance.Instance, running bool, err error) error {
	if !running || inst.IsRunning() {
		return err
	}

	return fmt.Errorf("%w (instance %q stopped during the transfer, try again)", err, inst.Name())
}

// qcow2SortLayers bases each layer of a stopped qcow2 volume on the layer of the snapshot recorded before it, keeping what every layer reads.
func (b *backend) qcow2SortLayers(vol drivers.Volume, projectName string, op *operations.Operation) error {
	if !drivers.IsQcow2Block(vol) {
		return nil
	}

	// Creations and deletions move the images around, so the layers are sorted between them.
	unlock, err := b.lockVolumeSnapshots(vol.Type(), vol.Name())
	if err != nil {
		return err
	}

	defer unlock()

	_, volName := project.StorageVolumeParts(vol.Name())
	volSnaps, err := VolumeDBSnapshotsGet(b, projectName, volName, vol.Type())
	if err != nil {
		return err
	}

	// The layers oldest first, the head last.
	layers := make([]drivers.Volume, 0, len(volSnaps)+1)
	for _, snap := range volSnaps {
		layers = append(layers, b.GetVolume(vol.Type(), vol.ContentType(), ProjectVolume(projectName, snap.Name, vol.Type()), nil))
	}

	layers = append(layers, vol)

	paths := make([]string, 0, len(layers))
	for _, layer := range layers {
		path, err := b.driver.GetQcow2BackingFilePath(layer)
		if err != nil {
			return err
		}

		paths = append(paths, path)
	}

	return vol.MountWithSnapshotsTask(func(_ string, _ map[string]string, _ *operations.Operation) error {
		// The head's chain names the snapshots from the newest to the oldest when nothing has to move.
		chain, err := drivers.Qcow2BackingChain(paths[len(paths)-1])
		if err != nil {
			return err
		}

		newestFirst := slices.Clone(paths[:len(paths)-1])
		slices.Reverse(newestFirst)
		if slices.Equal(chain, newestFirst) {
			return nil
		}

		// A rebase copies data from the whole chain below a layer, so every layer must be based on one of the volume's own layers.
		current := make([]string, len(layers))
		for i := range layers {
			imgInfo, err := drivers.Qcow2Info(paths[i])
			if err != nil {
				return err
			}

			if imgInfo.BackingFilename != "" && !slices.Contains(paths, imgInfo.BackingFilename) {
				return fmt.Errorf("Backing file %q of qcow2 layer %q isn't a layer of the volume", imgInfo.BackingFilename, layers[i].Name())
			}

			current[i] = imgInfo.BackingFilename
		}

		rebase := func(i int, backingPath string) error {
			release, err := b.driver.AcquireVolumeExclusive(layers[i])
			if err != nil {
				return err
			}

			defer release()

			// Both keep what the layer reads.
			if backingPath == "" {
				err = drivers.Qcow2Flatten(paths[i])
			} else {
				err = drivers.Qcow2RebaseSafe(paths[i], backingPath)
			}

			if err != nil {
				return fmt.Errorf("Failed basing qcow2 layer %q on %q: %w", layers[i].Name(), backingPath, err)
			}

			return nil
		}

		// A sort that stops halfway can leave a layer with two children, so the layers moved so far go back.
		moved := map[int]string{}
		undo := func(err error) error {
			for i := len(layers) - 1; i >= 0; i-- {
				former, ok := moved[i]
				if !ok {
					continue
				}

				undoErr := rebase(i, former)
				if undoErr != nil {
					return fmt.Errorf("%w (moving the layers back also failed: %w)", err, undoErr)
				}
			}

			return err
		}

		// Oldest first, so that no layer is ever based on one above it.
		backingPath := ""
		for i := range layers {
			if current[i] != backingPath {
				err := rebase(i, backingPath)
				if err != nil {
					return undo(err)
				}

				moved[i] = current[i]
			}

			backingPath = paths[i]
		}

		return nil
	}, op)
}

// qcow2ChainSnapshots orders the snapshots of a qcow2 volume as its layers, a snapshot beside the head's chain right after the layer it is based on.
func (b *backend) qcow2ChainSnapshots(vol drivers.Volume, snapshots []string, op *operations.Operation) ([]string, error) {
	paths := make(map[string]string, len(snapshots))
	names := make(map[string]string, len(snapshots))
	for _, snapName := range snapshots {
		snapVol, err := vol.NewSnapshot(snapName)
		if err != nil {
			return nil, err
		}

		path, err := b.driver.GetQcow2BackingFilePath(snapVol)
		if err != nil {
			return nil, err
		}

		paths[snapName] = path
		names[path] = snapName
	}

	var chain []string
	bases := map[string]string{}
	err := vol.MountWithSnapshotsTask(func(_ string, _ map[string]string, _ *operations.Operation) error {
		headPath, err := b.driver.GetVolumeDiskPath(vol)
		if err != nil {
			return err
		}

		chain, err = drivers.Qcow2BackingChain(headPath)
		if err != nil {
			return err
		}

		for _, snapName := range snapshots {
			if slices.Contains(chain, paths[snapName]) {
				continue
			}

			imgInfo, err := drivers.Qcow2Info(paths[snapName])
			if err != nil {
				return err
			}

			bases[snapName] = imgInfo.BackingFilename
		}

		return nil
	}, op)
	if err != nil {
		return nil, err
	}

	ordered := make([]string, 0, len(snapshots))
	for _, path := range slices.Backward(chain) {
		snapName, ok := names[path]
		if ok && !slices.Contains(ordered, snapName) {
			ordered = append(ordered, snapName)
		}
	}

	// Branches with an unknown base go last, so that their children can follow them.
	for _, snapName := range snapshots {
		base := bases[snapName]
		if base != "" && names[base] == "" {
			ordered = append(ordered, snapName)
		}
	}

	rest := slices.DeleteFunc(slices.Clone(snapshots), func(snapName string) bool { return slices.Contains(ordered, snapName) })
	for len(rest) > 0 {
		placed := false
		for i, snapName := range rest {
			// A snapshot beside the chain was brought back by a refresh, so it is older than the layer that follows its base.
			at := -1
			base := names[bases[snapName]]
			if bases[snapName] == "" {
				at = 0
			} else if base != "" && slices.Contains(ordered, base) {
				at = slices.Index(ordered, base) + 1
			}

			if at >= 0 {
				ordered = slices.Insert(ordered, at, snapName)
				rest = slices.Delete(rest, i, i+1)
				placed = true
				break
			}
		}

		if !placed {
			break
		}
	}

	return append(ordered, rest...), nil
}

// qcow2MigrateVolume migrates QCOW2 volume.
func (b *backend) qcow2MigrateVolume(s *state.State, vol drivers.Volume, projectName string, conn io.ReadWriteCloser, volSrcArgs *localMigration.VolumeSourceArgs, op *operations.Operation) error {
	l := b.logger.AddContext(logger.Ctx{"volName": vol.Name()})
	l.Debug("qcow2MigrateVolume started")
	defer l.Debug("qcow2MigrateVolume finished")

	bwlimit := b.driver.Config()["rsync.bwlimit"]
	var rsyncArgs []string

	// For VM volumes, exclude the generic root disk image file from being transferred via rsync, as it will
	// be transferred later using a different method.
	if vol.IsVMBlock() {
		if volSrcArgs.MigrationType.FSType != migration.MigrationFSType_BLOCK_AND_RSYNC {
			return drivers.ErrNotSupported
		}

		rsyncArgs = []string{"--exclude", "root.img"}
	} else if vol.ContentType() == drivers.ContentTypeBlock && volSrcArgs.MigrationType.FSType != migration.MigrationFSType_BLOCK_AND_RSYNC || vol.ContentType() == drivers.ContentTypeFS && volSrcArgs.MigrationType.FSType != migration.MigrationFSType_RSYNC {
		return drivers.ErrNotSupported
	}

	// The instance backup file holds the pool config, the target writes its own.
	if vol.Type() == drivers.VolumeTypeContainer || vol.Type() == drivers.VolumeTypeVM {
		rsyncArgs = append(rsyncArgs, "--exclude", "/backup.yaml")
	}

	// Convert the volume type name to our internal integer representation.
	volumeDbType, err := VolumeTypeToDBType(vol.Type())
	if err != nil {
		return err
	}

	_, volName := project.StorageVolumeParts(vol.Name())
	parentVolName, _, _ := api.GetParentAndSnapshotName(volName)

	inst, diskName, err := InstanceByVolumeName(b.state, vol.Pool(), projectName, parentVolName, volumeDbType)
	if err != nil && !errors.Is(err, ErrVolumeNotAttachedToRunningInstance) {
		return err
	}

	if inst != nil {
		unlock, err := nbdOperationLock(inst.Project().Name, inst.Name())
		if err != nil {
			return err
		}

		defer unlock()
	}

	// QEMU is unaware of snapshot names, so block devices are selected by their position in the chain,
	// which a refresh can't derive from the snapshots it sends. The positions hold for the disk as it runs now.
	running := inst != nil && inst.IsRunning()
	blockIndexes, volBlockIndex, err := b.qcow2BlockIndexes(vol, projectName, parentVolName, running)
	if err != nil {
		return err
	}

	// Define function to send a filesystem volume.
	sendFSVol := func(vol drivers.Volume, conn io.ReadWriteCloser, mountPath string) error {
		// A snapshot that is gone since the transfer started has no mount path.
		if mountPath == "" {
			return fmt.Errorf("Volume %q isn't mounted, it was deleted or renamed during the transfer", vol.Name())
		}

		var wrapper *ioprogress.ProgressTracker
		if volSrcArgs.TrackProgress {
			wrapper = localMigration.ProgressTracker(op, "fs_progress", vol.Name())
		}

		path := internalUtil.AddSlash(mountPath)

		b.logger.Debug("Sending filesystem volume", logger.Ctx{"volName": vol.Name(), "path": path, "bwlimit": bwlimit, "rsyncArgs": rsyncArgs})
		err := rsync.Send(vol.Name(), path, conn, wrapper, volSrcArgs.MigrationType.Features, bwlimit, s.OS.ExecPath, rsyncArgs...)

		status, _ := linux.ExitStatus(err)
		if volSrcArgs.AllowInconsistent && status == 24 {
			return nil
		}

		return err
	}

	// Compress block volumes if negotiated with the target.
	compress := slices.Contains(volSrcArgs.MigrationType.Features, migration.BlockFeatureCompress)

	// Define function to send a block volume.
	sendBlockVol := func(vol drivers.Volume, conn io.ReadWriteCloser, blockIndex int) error {
		// Close when done to indicate to target side we are finished sending this volume.
		defer logger.WarnOnError(conn.Close, "Failed to close connection")

		var wrapper *ioprogress.ProgressTracker
		if volSrcArgs.TrackProgress {
			wrapper = localMigration.ProgressTracker(op, "block_progress", vol.Name())
		}

		var nbdPath string
		if running {
			cleanupExport, path, err := inst.ExportQcow2Block(diskName, blockIndex)
			if err != nil {
				return err
			}

			// A failed attach must release the export so later NBD sessions and backups can start.
			defer cleanupExport()

			nbdPath, err = drivers.ConnectQemuNbd(path, "", "", true)
			if err != nil {
				return err
			}

			defer func() {
				_ = drivers.DisconnectQemuNbd(nbdPath)
			}()
		} else {
			path, err := b.driver.GetVolumeDiskPath(vol)
			if err != nil {
				return fmt.Errorf("Error getting VM block volume disk path: %w", err)
			}

			nbdPath, err = drivers.ConnectQemuNbd(path, "qcow2", "", true)
			if err != nil {
				return err
			}

			defer func() {
				_ = drivers.DisconnectQemuNbd(nbdPath)
			}()
		}

		from, err := os.Open(nbdPath)
		if err != nil {
			return fmt.Errorf("Error opening file for reading %q: %w", nbdPath, err)
		}

		defer logger.WarnOnErrorExcept(from.Close, []error{os.ErrClosed}, "Failed to close source file")

		// Setup progress tracker.
		fromPipe := io.ReadCloser(from)
		if wrapper != nil {
			fromPipe = &ioprogress.ProgressReader{
				ReadCloser: fromPipe,
				Tracker:    wrapper,
			}
		}

		b.logger.Debug("Sending block volume", logger.Ctx{"volName": vol.Name(), "path": nbdPath, "compress": compress})
		to, err := migration.NewBlockWriter(conn, compress)
		if err != nil {
			return err
		}

		_, err = util.SafeCopy(to, fromPipe)
		if err != nil {
			_ = to.Close()
			return qcow2TransferError(inst, running, fmt.Errorf("Error copying %q to migration connection: %w", nbdPath, err))
		}

		err = to.Close()
		if err != nil {
			return fmt.Errorf("Error completing transfer of %q: %w", nbdPath, err)
		}

		err = from.Close()
		if err != nil {
			return fmt.Errorf("Failed to close file %q: %w", nbdPath, err)
		}

		return nil
	}

	// Send a snapshot on its own, read through its backing chain.
	if vol.IsSnapshot() {
		parentName, _, _ := api.GetParentAndSnapshotName(vol.Name())
		parentVol := b.GetVolume(vol.Type(), vol.ContentType(), parentName, vol.Config())

		_, snapName, _ := api.GetParentAndSnapshotName(volName)
		snapIndex, ok := blockIndexes[snapName]
		if !ok {
			return fmt.Errorf("Snapshot %q not found", volName)
		}

		return parentVol.MountWithSnapshotsTask(func(_ string, snapshotMountPaths map[string]string, op *operations.Operation) error {
			if vol.ContentType() != drivers.ContentTypeBlock || vol.Type() != drivers.VolumeTypeCustom {
				err := sendFSVol(vol, conn, snapshotMountPaths[vol.Name()])
				if err != nil {
					return err
				}
			}

			if vol.IsVMBlock() || (vol.ContentType() == drivers.ContentTypeBlock && vol.Type() == drivers.VolumeTypeCustom) {
				err := sendBlockVol(vol, conn, snapIndex)
				if err != nil {
					return err
				}
			}

			return nil
		}, op)
	}

	// Send all snapshots to target.
	for _, snapName := range volSrcArgs.Snapshots {
		snapshot, err := vol.NewSnapshot(snapName)
		if err != nil {
			return err
		}

		blockIndex, ok := blockIndexes[snapName]
		if !ok {
			return fmt.Errorf("Snapshot %q not found in the block chain of %q", snapName, vol.Name())
		}

		// Send snapshot to target (ensure local snapshot volume is mounted if needed).
		err = vol.MountWithSnapshotsTask(func(parentMountPath string, snapshotMountPaths map[string]string, op *operations.Operation) error {
			if vol.ContentType() != drivers.ContentTypeBlock || vol.Type() != drivers.VolumeTypeCustom {
				err := sendFSVol(snapshot, conn, snapshotMountPaths[snapshot.Name()])
				if err != nil {
					return err
				}
			}

			if vol.IsVMBlock() || (vol.ContentType() == drivers.ContentTypeBlock && vol.Type() == drivers.VolumeTypeCustom) {
				err = sendBlockVol(snapshot, conn, blockIndex)
				if err != nil {
					return err
				}
			}

			return nil
		}, op)
		if err != nil {
			return err
		}
	}

	// Send volume to target (ensure local volume is mounted if needed).
	return vol.MountWithSnapshotsTask(func(parentMountPath string, _ map[string]string, op *operations.Operation) error {
		if !drivers.IsContentBlock(vol.ContentType()) || vol.Type() != drivers.VolumeTypeCustom {
			err := sendFSVol(vol, conn, parentMountPath)
			if err != nil {
				return err
			}
		}

		if vol.IsVMBlock() || (drivers.IsContentBlock(vol.ContentType()) && vol.Type() == drivers.VolumeTypeCustom) {
			err := sendBlockVol(vol, conn, volBlockIndex)
			if err != nil {
				return err
			}
		}

		return nil
	}, op)
}

// qcow2CreateVolumeFromMigration creates a QCOW2 volume from a migration.
func (b *backend) qcow2CreateVolumeFromMigration(vol drivers.Volume, projectName string, conn io.ReadWriteCloser, volTargetArgs localMigration.VolumeTargetArgs, preFiller *drivers.VolumeFiller, op *operations.Operation) error {
	l := b.logger.AddContext(nil)
	l.Debug("qcow2CreateVolumeFromMigration started")
	defer l.Debug("qcow2CreateVolumeFromMigration finished")

	// Check migration transport type matches volume type.
	if drivers.IsContentBlock(vol.ContentType()) {
		if volTargetArgs.MigrationType.FSType != migration.MigrationFSType_BLOCK_AND_RSYNC {
			return drivers.ErrNotSupported
		}
	} else if volTargetArgs.MigrationType.FSType != migration.MigrationFSType_RSYNC {
		return drivers.ErrNotSupported
	}

	reverter := revert.New()
	defer reverter.Fail()

	// Convert the volume type name to our internal integer representation.
	volumeDbType, err := VolumeTypeToDBType(vol.Type())
	if err != nil {
		return err
	}

	_, volName := project.StorageVolumeParts(vol.Name())

	inst, _, err := InstanceByVolumeName(b.state, vol.Pool(), projectName, volName, volumeDbType)
	if err != nil && !errors.Is(err, ErrVolumeNotAttachedToRunningInstance) {
		return err
	}

	if inst != nil {
		unlock, err := nbdOperationLock(inst.Project().Name, inst.Name())
		if err != nil {
			return err
		}

		defer unlock()
	}

	// Create the main volume if not refreshing.
	if !volTargetArgs.Refresh {
		err := b.driver.CreateVolume(vol, preFiller, op)
		if err != nil {
			return err
		}

		reverter.Add(func() { _ = b.driver.DeleteVolume(vol, op) })
	}

	recvFSVol := func(volName string, conn io.ReadWriteCloser, path string) error {
		var wrapper *ioprogress.ProgressTracker
		if volTargetArgs.TrackProgress {
			wrapper = localMigration.ProgressTracker(op, "fs_progress", volName)
		}

		b.logger.Debug("Receiving filesystem volume started", logger.Ctx{"volName": volName, "path": path, "features": volTargetArgs.MigrationType.Features})
		defer b.logger.Debug("Receiving filesystem volume stopped", logger.Ctx{"volName": volName, "path": path})

		// Keep the target directory's owner and mode for instance volumes, as the source controls them otherwise.
		return rsync.Recv(path, conn, wrapper, volTargetArgs.MigrationType.Features, vol.Type() != drivers.VolumeTypeCustom)
	}

	// Block volumes are compressed if negotiated with the source.
	compress := slices.Contains(volTargetArgs.MigrationType.Features, migration.BlockFeatureCompress)

	// Furthest point written by the previous layers of this image.
	var written int64

	// Receives into the head. Its device is only looked up now, as a snapshot of the volume can have replaced it while the filesystem volume was received.
	recvBlockVol := func(volName string, conn io.ReadWriteCloser) error {
		var wrapper *ioprogress.ProgressTracker
		if volTargetArgs.TrackProgress {
			wrapper = localMigration.ProgressTracker(op, "block_progress", volName)
		}

		path, err := b.driver.GetVolumeDiskPath(vol)
		if err != nil {
			return fmt.Errorf("Error getting block volume disk path: %w", err)
		}

		nbdPath, err := b.qcow2ConnectHead(vol, path)
		if err != nil {
			return err
		}

		defer func() {
			_ = drivers.DisconnectQemuNbd(nbdPath)
		}()

		// Only a sparse write needs a reset, a full one stores zeroes as qcow2 zero clusters.
		if !b.driver.Info().ZeroUnpack {
			err = linux.ClearBlock(nbdPath, 0)
			if err != nil {
				return err
			}
		}

		to, err := os.OpenFile(nbdPath, os.O_WRONLY|os.O_TRUNC, 0)
		if err != nil {
			return fmt.Errorf("Error opening file for writing %q: %w", path, err)
		}

		defer logger.WarnOnErrorExcept(to.Close, []error{os.ErrClosed}, "Failed to close destination file")

		// Setup progress tracker.
		fromPipe := migration.NewBlockReader(conn, compress)
		if wrapper != nil {
			fromPipe = &ioprogress.ProgressReader{
				ReadCloser: fromPipe,
				Tracker:    wrapper,
			}
		}

		b.logger.Debug("Receiving block volume started", logger.Ctx{"volName": volName, "path": path, "compress": compress})
		defer b.logger.Debug("Receiving block volume stopped", logger.Ctx{"volName": volName, "path": path})

		toPipe := io.Writer(to)
		if !b.driver.Info().ZeroUnpack {
			toPipe = linux.NewSparseFileWrapper(to)
		}

		n, err := util.SafeCopy(toPipe, fromPipe)
		if err != nil {
			return fmt.Errorf("Error copying from migration connection to %q: %w", path, err)
		}

		size, err := to.Seek(0, io.SeekEnd)
		if err != nil {
			return err
		}

		// Reset what the stream didn't cover if it may hold older data, as on refresh or below a smaller layer.
		if b.driver.Info().ZeroUnpack && n < size && (volTargetArgs.Refresh || n < written) {
			err = linux.ClearBlock(nbdPath, n)
			if err != nil {
				return err
			}
		}

		written = max(written, n)

		// Sync after clearing the tail so the flush covers those writes too.
		return drivers.SyncAndClose(to)
	}

	// Snapshots are sent first by the sender, so create these first.
	for _, snapshot := range volTargetArgs.Snapshots {
		snapVol, err := vol.NewSnapshot(snapshot.GetName())
		if err != nil {
			return err
		}

		// Ensure the volume is mounted.
		err = vol.MountWithSnapshotsTask(func(parentMountPath string, snapshotMountPaths map[string]string, op *operations.Operation) error {
			var err error

			// Setup paths to the main volume. We will receive each snapshot to these paths and then create
			// a snapshot of the main volume for each one.
			path := internalUtil.AddSlash(parentMountPath)

			if snapVol.ContentType() != drivers.ContentTypeBlock || snapVol.Type() != drivers.VolumeTypeCustom { // Receive the filesystem snapshot first (as it is sent first).
				err = recvFSVol(snapVol.Name(), conn, path)
				if err != nil {
					return err
				}
			}

			// Receive the block snapshot next (if needed).
			if vol.IsVMBlock() || (vol.ContentType() == drivers.ContentTypeBlock && vol.Type() == drivers.VolumeTypeCustom) {
				err = recvBlockVol(snapVol.Name(), conn)
				if err != nil {
					return err
				}
			}

			// Create the snapshot itself.
			err = b.driver.CreateVolumeSnapshot(snapVol, op)
			if err != nil {
				return err
			}

			// The new head depends on the snapshot, so a revert makes the snapshot the head again.
			reverter.Add(func() { _ = b.driver.Qcow2DeletionCleanup(snapVol, vol.Name()) })

			_, err = b.qcow2CreateSnapshot(vol, snapVol, projectName, nil, "", false, nil, op)
			if err != nil {
				return err
			}

			if vol.IsVMBlock() {
				reverter.Add(func() {
					fsVol := vol.NewVMBlockFilesystemVolume()
					fsSnapVol := snapVol.NewVMBlockFilesystemVolume()

					err := drivers.Qcow2RestoreConfigSnapshot(fsVol, fsSnapVol, nil)
					if err == nil {
						_ = drivers.Qcow2DeleteConfigSnapshot(fsVol, fsSnapVol, nil)
					}
				})
			}

			return nil
		}, op)
		if err != nil {
			return err
		}
	}

	err = vol.MountWithSnapshotsTask(func(parentMountPath string, snapshotMountPaths map[string]string, op *operations.Operation) error {
		var err error

		// Setup paths to the main volume. We will receive each snapshot to these paths and then create
		// a snapshot of the main volume for each one.
		path := internalUtil.AddSlash(parentMountPath)

		if !drivers.IsContentBlock(vol.ContentType()) || vol.Type() != drivers.VolumeTypeCustom {
			// Receive main volume.
			err = recvFSVol(vol.Name(), conn, path)
			if err != nil {
				return err
			}
		}

		// Receive the final main volume sync if needed.
		if volTargetArgs.Live && (!drivers.IsContentBlock(vol.ContentType()) || (vol.Type() != drivers.VolumeTypeCustom && vol.Type() != drivers.VolumeTypeVM)) {
			b.logger.Debug("Starting main volume final sync", logger.Ctx{"volName": vol.Name(), "path": path})
			err = recvFSVol(vol.Name(), conn, path)
			if err != nil {
				return err
			}
		}

		// Run EnsureMountPath after mounting and syncing to ensure the mounted directory has the
		// correct permissions set.
		err = vol.EnsureMountPath(false)
		if err != nil {
			return err
		}

		// Receive the block volume next (if needed).
		if vol.IsVMBlock() || (drivers.IsContentBlock(vol.ContentType()) && vol.Type() == drivers.VolumeTypeCustom) {
			err = recvBlockVol(vol.Name(), conn)
			if err != nil {
				return err
			}
		}

		return nil
	}, op)
	if err != nil {
		return err
	}

	reverter.Success()
	return nil
}

// qcow2ConnectHead serves the head of a mounted qcow2 volume at diskPath for writing on an NBD device and returns the device's path.
func (b *backend) qcow2ConnectHead(vol drivers.Volume, diskPath string) (string, error) {
	volumePath, err := b.driver.GetQcow2BackingFilePath(vol)
	if err != nil {
		return "", err
	}

	// An open device can't be deactivated, so its number stays with it until qemu-nbd has opened it too.
	device, err := os.Open(diskPath)
	if err != nil {
		return "", err
	}

	defer func() { _ = device.Close() }()

	err = drivers.CheckVolumeDevice(device, volumePath)
	if err != nil {
		return "", err
	}

	return drivers.ConnectQemuNbd(diskPath, "qcow2", "unmap", false)
}

func (b *backend) qcow2BackupVolume(vol drivers.Volume, dbVol *db.StorageVolume, projectName string, writer instancewriter.InstanceWriter, basePrefix string, snapshots []string, op *operations.Operation, view *BackupNBD) error {
	if len(snapshots) > 0 {
		// Check requested snapshot match those in storage.
		err := vol.SnapshotsMatch(snapshots, op)
		if err != nil {
			return err
		}
	}

	// Convert the volume type name to our internal integer representation.
	volumeDBType, err := VolumeTypeNameToDBType(dbVol.Type)
	if err != nil {
		return err
	}

	inst, deviceName, err := InstanceByVolumeName(b.state, b.name, projectName, dbVol.Name, volumeDBType)
	if err != nil && (view != nil || !errors.Is(err, ErrVolumeNotAttachedToRunningInstance)) {
		return err
	}

	// The volume of a running VM is read at one moment, on its own unless its VM's backup froze it with the other disks.
	if inst != nil && inst.IsRunning() && view == nil {
		var end func()
		view, end, err = openBackupNBD(inst, []string{deviceName})
		if err != nil {
			return err
		}

		defer end()
	} else if inst != nil && view == nil {
		unlock, err := nbdOperationLock(inst.Project().Name, inst.Name())
		if err != nil {
			return err
		}

		defer unlock()
	}

	// QEMU selects the block devices of a running instance by position.
	err = b.qcow2CheckRunningChain(inst, vol, projectName, dbVol.Name, deviceName)
	if err != nil {
		return err
	}

	getDiskPath := func(v drivers.Volume, blockIndex int) (string, func(), error) {
		blockPath, err := b.driver.GetVolumeDiskPath(v)
		if err != nil {
			errMsg := "Error getting VM block volume disk path"
			if v.Type() == drivers.VolumeTypeCustom {
				errMsg = "Error getting custom block volume disk path"
			}

			return "", nil, fmt.Errorf(errMsg+": %w", err)
		}

		if view != nil {
			path, err := view.Path(deviceName, blockIndex, v.IsSnapshot())
			if err != nil {
				return "", nil, err
			}

			nbdPath, err := drivers.ConnectQemuNbd(path, "", "", true)
			if err != nil {
				return "", nil, err
			}

			return nbdPath, func() { _ = drivers.DisconnectQemuNbd(nbdPath) }, nil
		}

		nbdPath, err := drivers.ConnectQemuNbd(blockPath, "qcow2", "", true)
		if err != nil {
			return "", nil, err
		}

		cleanup := func() {
			_ = drivers.DisconnectQemuNbd(nbdPath)
		}

		return nbdPath, cleanup, nil
	}

	// A frozen view is read by the chain it froze, and a failed read tells why it broke.
	running := view != nil || inst != nil && inst.IsRunning()
	transferError := func(err error) error {
		if view != nil && len(view.Failed) > 0 {
			err = fmt.Errorf("%w: %w", <-view.Failed, err)
		}

		return qcow2TransferError(inst, running, err)
	}

	// QEMU is unaware of snapshot names, so block devices are selected by their position in the chain.
	blockIndexes, volBlockIndex, err := b.qcow2BlockIndexes(vol, projectName, dbVol.Name, running)
	if err != nil {
		return err
	}

	// Handle snapshots.
	if len(snapshots) > 0 {
		for _, snapName := range snapshots {
			prefix := filepath.Join(basePrefix, drivers.BackupSnapshotPrefix(vol), snapName)
			snapVol, err := vol.NewSnapshot(snapName)
			if err != nil {
				return err
			}

			blockIndex, ok := blockIndexes[snapName]
			if !ok {
				return fmt.Errorf("Snapshot %q not found in the block chain of %q", snapName, vol.Name())
			}

			err = vol.MountWithSnapshotsTask(func(parentMountPath string, snapsMountPath map[string]string, op *operations.Operation) error {
				mountPath := snapsMountPath[snapVol.Name()]
				diskPath, cleanup, err := getDiskPath(snapVol, blockIndex)
				if err != nil {
					return transferError(err)
				}

				err = drivers.BackupVolume(b.driver, snapVol, writer, mountPath, diskPath, prefix)
				if err != nil {
					cleanup()
					return transferError(err)
				}

				cleanup()

				return nil
			}, op)
			if err != nil {
				return err
			}
		}
	}

	// Copy the main volume itself.
	err = vol.MountWithSnapshotsTask(func(mountPath string, _ map[string]string, op *operations.Operation) error {
		diskPath, cleanup, err := getDiskPath(vol, volBlockIndex)
		if err != nil {
			return transferError(err)
		}

		err = drivers.BackupVolume(b.driver, vol, writer, mountPath, diskPath, filepath.Join(basePrefix, drivers.BackupPrefix(vol)))
		if err != nil {
			cleanup()
			return transferError(err)
		}

		cleanup()
		return nil
	}, op)
	if err != nil {
		return err
	}

	return nil
}

func (b *backend) qcow2UnpackVolume(vol drivers.Volume, snapshots []string, srcData io.ReadSeeker, basePrefix string, op *operations.Operation) (drivers.VolumePostHook, revert.Hook, error) {
	reverter := revert.New()
	defer reverter.Fail()

	// Find the compression algorithm used for backup source data.
	_, err := srcData.Seek(0, io.SeekStart)
	if err != nil {
		return nil, nil, err
	}

	tarArgs, _, unpacker, err := archive.DetectCompressionFile(srcData)
	if err != nil {
		return nil, nil, err
	}

	volExists, err := b.driver.HasVolume(vol)
	if err != nil {
		return nil, nil, err
	}

	if volExists {
		return nil, nil, errors.New("Cannot restore volume, already exists on target")
	}

	// Create new empty volume.
	err = b.driver.CreateVolume(vol, nil, nil)
	if err != nil {
		return nil, nil, err
	}

	reverter.Add(func() { _ = b.driver.DeleteVolume(vol, op) })

	getDiskPath := func(v drivers.Volume) (string, func(), error) {
		blockPath, err := b.driver.GetVolumeDiskPath(v)
		if err != nil {
			errMsg := "Error getting VM block volume disk path"
			if v.Type() == drivers.VolumeTypeCustom {
				errMsg = "Error getting custom block volume disk path"
			}

			return "", nil, fmt.Errorf(errMsg+": %w", err)
		}

		nbdPath, err := drivers.ConnectQemuNbd(blockPath, "qcow2", "unmap", false)
		if err != nil {
			return "", nil, err
		}

		cleanup := func() {
			_ = drivers.DisconnectQemuNbd(nbdPath)
		}

		return nbdPath, cleanup, nil
	}

	if len(snapshots) > 0 {
		// Create new snapshots directory.
		err := drivers.CreateParentSnapshotDirIfMissing(b.driver.Name(), vol.Type(), vol.Name())
		if err != nil {
			return nil, nil, err
		}
	}

	// Only the first layer lands on a fresh image, the later ones sit on top of earlier data.
	cleared := b.driver.Info().ZeroUnpack

	for _, snapName := range snapshots {
		err = vol.MountWithSnapshotsTask(func(mountPath string, _ map[string]string, op *operations.Operation) error {
			backupSnapshotPrefix := filepath.Join(basePrefix, drivers.BackupSnapshotPrefix(vol), snapName)
			diskPath, cleanup, err := getDiskPath(vol)
			if err != nil {
				return err
			}

			err = drivers.UnpackVolume(b.driver, vol, srcData, tarArgs, unpacker, backupSnapshotPrefix, mountPath, diskPath, cleared)
			if err != nil {
				cleanup()
				return err
			}

			cleared = false

			cleanup()
			return nil
		}, op)
		if err != nil {
			return nil, nil, err
		}

		snapVol, err := vol.NewSnapshot(snapName)
		if err != nil {
			return nil, nil, err
		}

		b.logger.Debug("Creating volume snapshot", logger.Ctx{"snapshotName": snapVol.Name()})
		err = b.driver.CreateVolumeSnapshot(snapVol, op)
		if err != nil {
			return nil, nil, err
		}

		reverter.Add(func() { _ = b.driver.DeleteVolumeSnapshot(snapVol, op) })

		_, err = b.qcow2CreateSnapshot(vol, snapVol, "", nil, "", false, nil, op)
		if err != nil {
			return nil, nil, err
		}
	}

	err = b.driver.MountVolume(vol, op)
	if err != nil {
		return nil, nil, err
	}

	reverter.Add(func() { _, _ = b.driver.UnmountVolume(vol, false, op) })

	for _, snapName := range snapshots {
		snapVol, err := vol.NewSnapshot(snapName)
		if err != nil {
			return nil, nil, err
		}

		err = b.driver.MountVolumeSnapshot(snapVol, op)
		if err != nil {
			return nil, nil, err
		}
	}

	reverter.Add(func() {
		for _, snapName := range snapshots {
			snapVol, _ := vol.NewSnapshot(snapName)
			_, _ = b.driver.UnmountVolumeSnapshot(snapVol, op)
		}
	})

	mountPath := vol.MountPath()
	diskPath, cleanupNBD, err := getDiskPath(vol)
	if err != nil {
		return nil, nil, err
	}

	err = drivers.UnpackVolume(b.driver, vol, srcData, tarArgs, unpacker, filepath.Join(basePrefix, drivers.BackupPrefix(vol)), mountPath, diskPath, cleared)
	if err != nil {
		cleanupNBD()
		return nil, nil, err
	}

	cleanupNBD()

	// Run EnsureMountPath after mounting and unpacking to ensure the mounted directory has the
	// correct permissions set.
	err = vol.EnsureMountPath(false)
	if err != nil {
		return nil, nil, err
	}

	// Unmount the snapshots, then the volume.
	release := func(vol drivers.Volume) error {
		for _, snapName := range snapshots {
			snapVol, err := vol.NewSnapshot(snapName)
			if err != nil {
				return err
			}

			_, err = b.driver.UnmountVolumeSnapshot(snapVol, op)
			if err != nil {
				return err
			}
		}

		_, err := b.driver.UnmountVolume(vol, false, op)
		if err != nil {
			return err
		}

		return nil
	}

	// For custom volumes unmount now, there is no post hook as there is no backup.yaml to generate.
	if vol.Type() == drivers.VolumeTypeCustom {
		err = release(vol)
		if err != nil {
			return nil, nil, err
		}
	}

	cleanup := reverter.Clone().Fail // Clone before calling reverter.Success() so we can return the Fail func.
	reverter.Success()

	var postHook drivers.VolumePostHook
	if vol.Type() != drivers.VolumeTypeCustom {
		// Leave volume mounted (as is needed during backup.yaml generation during latter parts of the
		// backup restoration process). Create a post hook function that will be called at the end of the
		// backup restore process to unmount the volume if needed.
		postHook = release
	}

	return postHook, cleanup, nil
}

// checkQcow2SnapshotMember refuses snapshot work on a qcow2 custom volume whose instance is on another cluster member.
func (b *backend) checkQcow2SnapshotMember(projectName string, vol *db.StorageVolume) error {
	if !b.state.ServerClustered || !b.driver.Info().Remote || vol.Config["block.type"] != drivers.BlockVolumeTypeQcow2 {
		return nil
	}

	// Only the instance's member can tell whether the instance holds the chain open.
	return VolumeUsedByInstanceDevices(b.state, b.name, projectName, &vol.StorageVolume, true, func(dbInst db.InstanceArgs, _ api.Project, _ []string) error {
		if dbInst.Node == b.state.ServerName {
			return nil
		}

		return api.StatusErrorf(http.StatusConflict, "Snapshot operations on qcow2 custom volume %q in project %q must run on cluster member %q, where its instance %q in project %q is located", vol.Name, projectName, dbInst.Node, dbInst.Name, dbInst.Project)
	})
}

// volumeUsedByRunningInstance returns the name of the running instance and the
// device name through which the specified volume is attached.
//
// If the volume is attached to more than one running instance, an error is
// returned, as the caller expects the volume to be in use by at most one
// running instance.
func (b *backend) volumeUsedByRunningInstance(vol *db.StorageVolume, projectName string) (instance.Instance, string, error) {
	var inst instance.Instance
	var devName string
	runningInstCount := 0

	err := VolumeUsedByInstanceDevices(b.state, b.Name(), projectName, &vol.StorageVolume, true, func(dbInst db.InstanceArgs, project api.Project, usedByDevices []string) error {
		i, err := instance.Load(b.state, dbInst, project)
		if err != nil {
			return err
		}

		if !i.IsRunning() {
			return nil
		}

		runningInstCount += 1
		inst = i

		if len(usedByDevices) > 0 {
			devName = usedByDevices[0]
		}

		return nil
	})
	if err != nil {
		return nil, "", err
	}

	if runningInstCount > 1 {
		return nil, "", errors.New("Volume is attached to multiple running instances")
	}

	return inst, devName, nil
}

// createDependentVolumesFromBackup creates dependent volumes from a backup, returning where each went and a hook removing them.
func (b *backend) createDependentVolumesFromBackup(srcBackup backup.Info, srcData io.ReadSeeker, op *operations.Operation) (map[backup.DependentVolumeRef]backup.DependentVolumeRef, revert.Hook, error) {
	// Dependent volumes always live in the instance's project, ignore the project stored in the backup.
	volProject, err := project.StorageVolumeProject(b.state.DB.Cluster, srcBackup.Project, db.StoragePoolVolumeTypeCustom)
	if err != nil {
		return nil, nil, err
	}

	devicesMap := map[backup.DependentVolumeRef]string{}
	for devName, dev := range srcBackup.Config.Container.ExpandedDevices {
		if dev["type"] != "disk" || util.IsFalseOrEmpty(dev["dependent"]) || dev["path"] == "/" || dev["pool"] == "" {
			continue
		}

		// Validate the device name to avoid path traversal when used as a path segment.
		err = validate.IsDeviceName(devName)
		if err != nil {
			return nil, nil, fmt.Errorf("Invalid dependent volume device name: %w", err)
		}

		volName, _ := internalInstance.SplitVolumeSource(dev["source"])
		devicesMap[backup.DependentVolumeRef{Pool: dev["pool"], Name: volName}] = devName
	}

	type dependentVolumeImport struct {
		pool    Pool
		devName string
		info    backup.Info
	}

	imports := make([]dependentVolumeImport, 0, len(srcBackup.Config.DependentVolumes))
	targets := map[backup.DependentVolumeRef]backup.DependentVolumeRef{}
	targetDevices := map[backup.DependentVolumeRef]string{}

	// Check every volume and its target before creating any of them.
	for _, disk := range srcBackup.Config.DependentVolumes {
		if disk == nil {
			return nil, nil, errors.New("Bad dependent volume definition found in index")
		}

		if disk.Volume == nil || disk.Pool == nil {
			return nil, nil, errors.New("Bad dependent volume definition found in index")
		}

		optimizedStorage := srcBackup.OptimizedStorage
		optimizedHeader := srcBackup.OptimizedHeader

		// Validate the volume and snapshot names to avoid path traversal when used as path segments.
		err = validate.IsAPIName(disk.Volume.Name, false)
		if err != nil {
			return nil, nil, fmt.Errorf("Invalid dependent volume name: %w", err)
		}

		snapshots := []string{}
		for _, snap := range disk.VolumeSnapshots {
			if snap == nil {
				return nil, nil, errors.New("Bad dependent volume snapshot definition found in index")
			}

			err = validate.IsAPIName(snap.Name, false)
			if err != nil {
				return nil, nil, fmt.Errorf("Invalid dependent volume snapshot name: %w", err)
			}

			snapshots = append(snapshots, snap.Name)
		}

		source := backup.DependentVolumeRef{Pool: disk.Pool.Name, Name: disk.Volume.Name}
		devName, ok := devicesMap[source]
		if !ok {
			return nil, nil, fmt.Errorf("Requested volume %s on pool %s is not attached to the instance", disk.Volume.Name, disk.Pool.Name)
		}

		// The request's device overrides decide which pool and name the volume is imported as.
		target := source
		override := srcBackup.DeviceOverrides[devName]

		for _, key := range []string{"pool", "source"} {
			value, found := override[key]
			if found && value == "" {
				return nil, nil, fmt.Errorf("Dependent disk %q needs a non-empty %q override", devName, key)
			}
		}

		if override["pool"] != "" {
			target.Pool = override["pool"]
		}

		if override["source"] != "" {
			target.Name, _ = internalInstance.SplitVolumeSource(override["source"])
		}

		err = validate.IsAPIName(target.Name, false)
		if err != nil {
			return nil, nil, fmt.Errorf("Invalid dependent volume name: %w", err)
		}

		otherDevName, found := targetDevices[target]
		if found {
			return nil, nil, fmt.Errorf("Dependent disks %q and %q would both import volume %q in pool %q (project %q)", otherDevName, devName, target.Name, target.Pool, volProject)
		}

		pool, err := LoadByName(b.state, target.Pool)
		if err != nil {
			return nil, nil, err
		}

		// Check if the backup is optimized that the source pool driver matches the target pool driver.
		if *optimizedStorage && pool.Driver().Info().Name != disk.Pool.Driver {
			return nil, nil, fmt.Errorf("Optimized backup storage driver %q differs from the target storage pool driver %q", disk.Pool.Driver, pool.Driver().Info().Name)
		}

		_, err = VolumeDBGet(pool, volProject, target.Name, drivers.VolumeTypeCustom)
		if err == nil {
			return nil, nil, fmt.Errorf("Volume %q of dependent disk %q already exists in pool %q (project %q), override the device's source or pool to import it elsewhere", target.Name, devName, target.Pool, volProject)
		}

		if !response.IsNotFoundError(err) {
			return nil, nil, err
		}

		if target != source {
			targets[source] = target
		}

		targetDevices[target] = devName
		imports = append(imports, dependentVolumeImport{
			pool:    pool,
			devName: devName,
			info: backup.Info{
				Project:          volProject,
				Name:             target.Name,
				Backend:          disk.Pool.Driver,
				Pool:             target.Pool,
				OptimizedStorage: optimizedStorage,
				OptimizedHeader:  optimizedHeader,
				Snapshots:        snapshots,
				Type:             backup.TypeCustom,
				Config:           disk,
			},
		})
	}

	reverter := revert.New()
	defer reverter.Fail()

	for _, depImport := range imports {
		b.logger.Debug("Create dependent volume from backup", logger.Ctx{"name": depImport.info.Name, "pool": depImport.info.Pool})

		// Dump tarball to storage.
		err = depImport.pool.CreateCustomVolumeFromBackup(depImport.info, srcData, filepath.Join(backup.DefaultBackupPrefix, depImport.devName), op)
		if err != nil {
			return nil, nil, fmt.Errorf("Create custom volume from backup: %w", err)
		}

		reverter.Add(func() { _ = depImport.pool.DeleteCustomVolume(volProject, depImport.info.Name, nil) })
	}

	cleanup := reverter.Clone().Fail
	reverter.Success()

	return targets, cleanup, nil
}

// migrateDependentVolumes migrates dependent volumes.
func (b *backend) migrateDependentVolumes(inst instance.Instance, conn io.ReadWriteCloser, args *localMigration.VolumeSourceArgs, op *operations.Operation) error {
	storageProjectName, err := project.StorageVolumeProject(b.state.DB.Cluster, inst.Project().Name, db.StoragePoolVolumeTypeCustom)
	if err != nil {
		return err
	}

	for _, dependentVol := range args.DependentVolumes {
		diskPool, err := LoadByName(b.state, dependentVol.Pool)
		if err != nil {
			return fmt.Errorf("Failed loading storage pool: %w", err)
		}

		b.logger.Debug("migrateDependentVolumes", logger.Ctx{"name": dependentVol.Name, "pool": dependentVol.Pool, "deviceName": dependentVol.DeviceName, "type": dependentVol.MigrationType})

		// A volume snapshot (when copying from an instance snapshot) has no snapshots of its own.
		_, _, isSnapshot := api.GetParentAndSnapshotName(dependentVol.Name)

		diskConfig, err := diskPool.GenerateCustomVolumeBackupConfig(storageProjectName, dependentVol.Name, !args.VolumeOnly && !isSnapshot, op)
		if err != nil {
			return err
		}

		snapshotNames := []string{}
		if !args.VolumeOnly {
			offered := make([]string, 0, len(diskConfig.VolumeSnapshots))
			for _, snap := range diskConfig.VolumeSnapshots {
				offered = append(offered, snap.Name)
			}

			for _, snap := range dependentVol.Snapshots {
				// The target can only pick from the snapshots the volume has.
				if !slices.Contains(offered, snap.GetName()) {
					continue
				}

				// During a refresh only the new snapshots should be transferred. The root
				// volume's args.Snapshots list has already been reduced to the snapshots the
				// target is missing, and dependent volume snapshots share the same names, so
				// use it as the source of truth and skip snapshots that aren't in it.
				if args.Refresh && !slices.Contains(args.Snapshots, snap.GetName()) {
					continue
				}

				snapshotNames = append(snapshotNames, snap.GetName())
			}
		}

		volumeArgs := &localMigration.VolumeSourceArgs{
			IndexHeaderVersion: localMigration.IndexHeaderVersion,
			Name:               dependentVol.Name,
			MigrationType:      dependentVol.MigrationType,
			TrackProgress:      true,
			ContentType:        dependentVol.ContentType,
			Info:               &localMigration.Info{Config: diskConfig},
			VolumeOnly:         args.VolumeOnly,
			Refresh:            args.Refresh,
			Snapshots:          snapshotNames,
		}

		err = diskPool.MigrateCustomVolume(storageProjectName, conn, volumeArgs, op)
		if err != nil {
			return err
		}
	}

	return nil
}

// checkDependentVolumeRefreshOwner refuses a refresh into a dependent volume that an instance other than inst uses. With
// requireOwn, the volume must also be on record as a dependent disk of inst, as the source and the request pick its name.
func checkDependentVolumeRefreshOwner(s *state.State, poolName string, storageProjectName string, vol *api.StorageVolume, inst instance.Instance, requireOwn bool) error {
	own := false
	var consumers []db.InstanceArgs
	err := VolumeUsedByInstanceDevices(s, poolName, storageProjectName, vol, true, func(consumer db.InstanceArgs, _ api.Project, usedByDevices []string) error {
		consumers = append(consumers, consumer)

		if consumer.Project == inst.Project().Name && consumer.Name == inst.Name() {
			devices := db.ExpandInstanceDevices(consumer.Devices.Clone(), consumer.Profiles)
			own = slices.ContainsFunc(usedByDevices, func(devName string) bool {
				return util.IsTrue(devices[devName]["dependent"])
			})
		}

		return nil
	})
	if err != nil {
		return err
	}

	for _, consumer := range consumers {
		if consumer.Project != inst.Project().Name || consumer.Name != inst.Name() {
			return api.StatusErrorf(http.StatusConflict, "Cannot refresh dependent volume %q in project %q on pool %q for instance %q because it is used by instance %q in project %q", vol.Name, storageProjectName, poolName, inst.Name(), consumer.Name, consumer.Project)
		}
	}

	if requireOwn && !own {
		return api.StatusErrorf(http.StatusConflict, "Cannot refresh into existing volume %q in project %q on pool %q because it isn't a dependent disk of instance %q", vol.Name, storageProjectName, poolName, inst.Name())
	}

	return nil
}

// createDependentVolumesFromMigration creates dependent volumes from a migration.
func (b *backend) createDependentVolumesFromMigration(inst instance.Instance, conn io.ReadWriteCloser, args localMigration.VolumeTargetArgs, info *localMigration.Info, op *operations.Operation) (func(), error) {
	l := b.logger.AddContext(logger.Ctx{"project": inst.Project().Name, "instance": inst.Name(), "args": fmt.Sprintf("%+v", args)})
	l.Debug("createDependentVolumesFromMigration started")
	defer l.Debug("createDependentVolumesFromMigration finished")

	storageProjectName, err := project.StorageVolumeProject(b.state.DB.Cluster, inst.Project().Name, db.StoragePoolVolumeTypeCustom)
	if err != nil {
		return nil, err
	}

	// Refuse if the requestor isn't allowed to create volumes in that project.
	if !args.AllowDependentVolumes {
		return nil, api.StatusErrorf(http.StatusForbidden, "Not allowed to create dependent volumes in project %q", storageProjectName)
	}

	reverter := revert.New()
	defer reverter.Fail()

	createdVolumes := []localMigration.DependentVolumeArgs{}
	createdSnapshots := []localMigration.DependentVolumeArgs{}
	cleanup := func() {
		DeleteDependentVolumes(b.state, storageProjectName, createdVolumes)

		for _, snap := range createdSnapshots {
			diskPool, err := LoadByName(b.state, snap.Pool)
			if err != nil {
				continue
			}

			_ = diskPool.DeleteCustomVolumeSnapshot(storageProjectName, snap.Name, nil)
		}
	}

	reverter.Add(func() { cleanup() })

	for idx, dependentVol := range args.DependentVolumes {
		diskPool, err := LoadByName(b.state, dependentVol.Pool)
		if err != nil {
			return nil, fmt.Errorf("Failed loading storage pool: %w", err)
		}

		b.logger.Debug("Creating dependent volume from migration", logger.Ctx{"name": dependentVol.Name, "type": dependentVol.MigrationType, "size": dependentVol.VolumeSize})

		// Validate the volume name as it's used as a path segment.
		err = validate.IsAPIName(dependentVol.Name, false)
		if err != nil {
			return nil, fmt.Errorf("Invalid dependent volume name: %w", err)
		}

		// Enforce the target project's storage pool restrictions.
		if !project.StoragePoolAllowed(inst.Project().Config, dependentVol.Pool) {
			return nil, fmt.Errorf("Storage pool %q not allowed for project %q", dependentVol.Pool, inst.Project().Name)
		}

		// The offer and index headers both come from the source, don't assume they match.
		if info == nil || info.Config == nil || len(info.Config.DependentVolumes) <= idx || info.Config.DependentVolumes[idx] == nil || info.Config.DependentVolumes[idx].Volume == nil {
			return nil, errors.New("Bad dependent volume definition found in index header")
		}

		volumeConfig := info.Config.DependentVolumes[idx].Volume.Config

		// During a refresh only the new snapshots should be received. The root volume's
		// args.Snapshots list has already been reduced to the snapshots the target is
		// missing, and dependent volume snapshots share the same names, so use it as the
		// source of truth and drop any dependent volume snapshots that aren't in it.
		snapshots := dependentVol.Snapshots
		if args.Refresh {
			rootSnapshotNames := make([]string, 0, len(args.Snapshots))
			for _, snap := range args.Snapshots {
				rootSnapshotNames = append(rootSnapshotNames, snap.GetName())
			}

			snapshots = make([]*migration.Snapshot, 0, len(dependentVol.Snapshots))
			for _, snap := range dependentVol.Snapshots {
				if slices.Contains(rootSnapshotNames, snap.GetName()) {
					snapshots = append(snapshots, snap)
				}
			}
		}

		volumeArgs := localMigration.VolumeTargetArgs{
			IndexHeaderVersion: localMigration.IndexHeaderVersion,
			Name:               dependentVol.Name,
			MigrationType:      dependentVol.MigrationType,
			TrackProgress:      true,
			ContentType:        dependentVol.ContentType,
			VolumeOnly:         args.VolumeOnly,
			Refresh:            args.Refresh,
			Config:             volumeConfig,
			Snapshots:          snapshots,
			VolumeSize:         dependentVol.VolumeSize,
		}

		// Only clean up dependent volumes that didn't exist before the receive.
		dbVol, err := VolumeDBGet(diskPool, storageProjectName, dependentVol.Name, drivers.VolumeTypeCustom)
		if err != nil && !response.IsNotFoundError(err) {
			return nil, err
		}

		volumeExists := err == nil

		// Check project restrictions against the volume config from the source, an existing volume keeps its own.
		if !volumeExists {
			err = b.state.DB.Cluster.Transaction(b.state.ShutdownCtx, func(ctx context.Context, tx *db.ClusterTx) error {
				return project.AllowVolumeConfig(tx, inst.Project().Name, dependentVol.Pool, volumeConfig, nil)
			})
			if err != nil {
				return nil, err
			}
		}

		// A refresh must never write into a dependent volume that another instance uses, such as its source's.
		if args.Refresh && volumeExists {
			err = checkDependentVolumeRefreshOwner(b.state, dependentVol.Pool, storageProjectName, &dbVol.StorageVolume, inst, args.ClusterMoveSourceName == "")
			if err != nil {
				return nil, err
			}
		}

		err = diskPool.CreateCustomVolumeFromMigration(storageProjectName, conn, volumeArgs, op)
		if err != nil {
			return nil, err
		}

		if !volumeExists {
			createdVolumes = append(createdVolumes, dependentVol)
		} else {
			// A successful receive created every snapshot in the filtered list.
			for _, snap := range snapshots {
				createdSnapshots = append(createdSnapshots, localMigration.DependentVolumeArgs{
					Name: drivers.GetSnapshotVolumeName(dependentVol.Name, snap.GetName()),
					Pool: dependentVol.Pool,
				})
			}
		}
	}

	reverter.Success()
	return cleanup, nil
}

// GetInstanceNBD returns an NBD connection to the VM's root disk.
func (b *backend) GetInstanceNBD(inst instance.Instance, writable bool) (net.Conn, func(), error) {
	if writable && inst.IsRunning() {
		return nil, nil, errors.New("Writable NBD requires the instance be stopped")
	}

	instanceDeviceName, _, err := internalInstance.GetRootDiskDevice(inst.ExpandedDevices().CloneNative())
	if err != nil {
		return nil, nil, err
	}

	// Load the volume config so the disk format comes from it rather than from the disk's own bytes.
	dbVol, err := VolumeDBGet(b, inst.Project().Name, inst.Name(), drivers.VolumeTypeVM)
	if err != nil {
		return nil, nil, err
	}

	volStorageName := project.Instance(inst.Project().Name, inst.Name())
	vol := b.GetVolume(drivers.VolumeTypeVM, drivers.ContentTypeBlock, volStorageName, dbVol.Config)

	// The previous export of the instance may still be tearing down, so wait for it.
	unlock, err := NBDOperationLock(inst.Project().Name, inst.Name(), nbdRootDiskLockTimeout)
	if err != nil {
		return nil, nil, err
	}

	reverter := revert.New()
	defer reverter.Fail()

	reverter.Add(func() { unlock() })

	// The instance may have started while we waited for the previous export to disconnect.
	running := inst.IsRunning()
	if writable && running {
		return nil, nil, errors.New("Writable NBD requires the instance be stopped")
	}

	if !running {
		b.logger.Debug("NBD connection (offline mode)")

		// The export trusts the declared format, so a pending check of it runs first.
		err = b.checkBlockFormatBeforeUse(inst.Project().Name, inst.Name(), vol, nil, nil)
		if err != nil {
			return nil, nil, err
		}

		conn, disconnect, err := b.connectOfflineNBD(vol, writable)
		if err != nil {
			return nil, nil, err
		}

		cleanup := func() {
			disconnect()
			unlock()
		}

		reverter.Success()

		return conn, cleanup, nil
	}

	var volSize int64
	var volDiskPath string
	err = vol.MountTask(func(devPath string, op *operations.Operation) error {
		volDiskPath, err = b.Driver().GetVolumeDiskPath(vol)
		if err != nil {
			return err
		}

		volSize, err = drivers.BlockDiskSizeBytes(volDiskPath)
		if err != nil {
			return err
		}

		return nil
	}, nil)
	if err != nil {
		return nil, nil, err
	}

	conn, disconnect, err := inst.ConnectNBD(instanceDeviceName, volSize, writable)
	if err != nil {
		return nil, nil, err
	}

	cleanup := func() {
		disconnect()
		unlock()
	}

	reverter.Success()

	return conn, cleanup, nil
}

// GetInstanceAllDisksNBD returns a single NBD connection exporting all of the instance's disks.
func (b *backend) GetInstanceAllDisksNBD(inst instance.Instance, reuse bool) (net.Conn, func(), error) {
	if !inst.IsRunning() {
		return nil, nil, errors.New("Exporting all disks over NBD is only available on running instances")
	}

	// The session holds the instance's NBD lock until its teardown is done, see ConnectNBDAllDisks.
	return inst.ConnectNBDAllDisks(reuse)
}

// GetCustomVolumeNBD returns an NBD connection to a VM's additional disk.
func (b *backend) GetCustomVolumeNBD(projectName string, volName string, writable bool) (net.Conn, func(), error) {
	// Get the volume.
	dbVol, err := VolumeDBGet(b, projectName, volName, drivers.VolumeTypeCustom)
	if err != nil {
		return nil, nil, err
	}

	// Only block volumes have a disk image; on a filesystem volume the path would be under user control.
	if dbVol.ContentType == db.StoragePoolVolumeContentTypeNameFS {
		return nil, nil, api.StatusErrorf(http.StatusBadRequest, "Only block volumes support NBD access")
	}

	volStorageName := project.StorageVolume(projectName, volName)
	vol := b.GetVolume(drivers.VolumeTypeCustom, drivers.ContentTypeBlock, volStorageName, dbVol.Config)

	// Convert the volume type name to our internal integer representation.
	volumeDbType, err := VolumeTypeNameToDBType(dbVol.Type)
	if err != nil {
		return nil, nil, err
	}

	offline := func() (net.Conn, func(), error) {
		b.logger.Debug("NBD connection (offline mode)")

		// The export trusts the declared format, so a pending check of it runs first.
		err := b.checkBlockFormatBeforeUse(projectName, volName, vol, nil, nil)
		if err != nil {
			return nil, nil, err
		}

		return b.connectOfflineNBD(vol, writable)
	}

	inst, instanceDeviceName, err := InstanceByVolumeName(b.state, b.name, projectName, volName, volumeDbType)
	if err != nil {
		if errors.Is(err, ErrVolumeNotAttachedToRunningInstance) {
			return offline()
		}

		return nil, nil, err
	}

	if !inst.IsRunning() {
		return offline()
	}

	if writable && inst.IsRunning() {
		return nil, nil, errors.New("Writable NBD requires the instance be stopped")
	}

	unlock, err := NBDOperationLock(inst.Project().Name, inst.Name(), nbdRootDiskLockTimeout)
	if err != nil {
		return nil, nil, err
	}

	reverter := revert.New()
	defer reverter.Fail()
	reverter.Add(func() { unlock() })

	var volSize int64
	var volDiskPath string
	err = vol.MountTask(func(devPath string, op *operations.Operation) error {
		volDiskPath, err = b.Driver().GetVolumeDiskPath(vol)
		if err != nil {
			return err
		}

		volSize, err = drivers.BlockDiskSizeBytes(volDiskPath)
		if err != nil {
			return err
		}

		return nil
	}, nil)
	if err != nil {
		return nil, nil, err
	}

	conn, disconnect, err := inst.ConnectNBD(instanceDeviceName, volSize, writable)
	if err != nil {
		return nil, nil, err
	}

	reverter.Add(disconnect)
	cleanup := reverter.Clone().Fail
	reverter.Success()
	return conn, cleanup, nil
}

// connectOfflineNBD spawns qemu-nbd for the given volume.
func (b *backend) connectOfflineNBD(vol drivers.Volume, writable bool) (net.Conn, func(), error) {
	// Give each export its own socket and keep the name short.
	socketPath := internalUtil.RunPath(fmt.Sprintf("nbd-%s.sock", rand.Text()))

	cmd := exec.Command("qemu-nbd", fmt.Sprintf("--socket=%s", socketPath))
	if !writable {
		cmd.Args = append(cmd.Args, "--read-only")
	}

	// Set the format from the volume config so qemu-nbd can't auto-detect a tenant-crafted header.
	nbdFormat := "raw"
	if drivers.IsQcow2Block(vol) {
		nbdFormat = drivers.BlockVolumeTypeQcow2
	}

	cmd.Args = append(cmd.Args, fmt.Sprintf("--format=%s", nbdFormat))

	// Share the qemu-nbd process safely between the worker and this goroutine.
	var procMu sync.Mutex
	var proc *os.Process
	aborted := false

	// Buffered so the worker never blocks if the request gave up.
	errCh := make(chan string, 1)

	// Notify the caller once qemu-nbd has started.
	startedCh := make(chan struct{})

	// Bound preparation before starting the worker.
	prepareTimeout := time.After(offlineNBDPrepareTimeout)

	go func() {
		// A snapshot change can replace the head after it released it, so the volume's snapshots stay as they are while qemu-nbd runs.
		if drivers.IsQcow2Block(vol) {
			unlock, err := b.lockVolumeSnapshots(vol.Type(), vol.Name())
			if err != nil {
				errCh <- fmt.Sprintf("Failed locking volume snapshots: %v", err)
				return
			}

			defer unlock()
		}

		err := b.Driver().ActivateTask(vol, func(devPath string, op *operations.Operation) error {
			volDiskPath, err := b.Driver().GetVolumeDiskPath(vol)
			if err != nil {
				return err
			}

			// Only probe for bitmaps on a volume the config says is qcow2.
			if drivers.IsQcow2Block(vol) {
				imgInfo, err := drivers.Qcow2Info(volDiskPath)
				if err != nil {
					return err
				}

				for _, b := range imgInfo.FormatSpecific.Data.Bitmaps {
					cmd.Args = append(cmd.Args, fmt.Sprintf("--bitmap=%s", b.Name))
				}
			}

			cmd.Args = append(cmd.Args, volDiskPath)

			procMu.Lock()
			if aborted {
				procMu.Unlock()
				return errors.New("Request timed out before qemu-nbd could be started")
			}

			err = cmd.Start()
			if err != nil {
				procMu.Unlock()
				return fmt.Errorf("Failed to start qemu-nbd: %w", err)
			}

			proc = cmd.Process
			close(startedCh)
			procMu.Unlock()

			err = cmd.Wait()
			if err != nil {
				return fmt.Errorf("Failed when running qemu-nbd: %w", err)
			}

			return nil
		}, nil)
		if err != nil {
			b.logger.Error("Failed when running qemu-nbd", logger.Ctx{"err": err})
			errCh <- fmt.Sprintf("Failed when running qemu-nbd: %v", err)
		}
	}()

	// killNBD aborts the worker and kills qemu-nbd if it was started.
	killNBD := func() {
		procMu.Lock()
		defer procMu.Unlock()

		aborted = true
		if proc != nil {
			_ = proc.Kill()
		}

		_ = os.Remove(socketPath)
	}

	// Wait for volume preparation and qemu-nbd startup.
	select {
	case <-startedCh:
	case <-prepareTimeout:
		killNBD()
		return nil, nil, api.StatusErrorf(http.StatusServiceUnavailable, "Timeout preparing volume for qemu-nbd")
	case res := <-errCh:
		return nil, nil, fmt.Errorf("qemu-nbd failed: %s", res)
	}

	// Wait for the qemu-nbd socket.
	timeout := time.After(offlineNBDSocketTimeout)
	tick := time.Tick(50 * time.Millisecond)
	isReady := false

	for {
		select {
		case <-timeout:
			killNBD()
			return nil, nil, api.StatusErrorf(http.StatusServiceUnavailable, "Timeout waiting for qemu-nbd socket")
		case <-tick:
			_, err := os.Stat(socketPath)
			if err == nil {
				isReady = true
			}

		case res := <-errCh:
			return nil, nil, fmt.Errorf("qemu-nbd failed: %s", res)
		}

		if isReady {
			break
		}
	}

	b.logger.Debug("Dial NBD server (offline mode)", logger.Ctx{"volName": vol.Name(), "volType": vol.Type(), "socketPath": socketPath})
	nbdConn, err := net.Dial("unix", socketPath)
	if err != nil {
		killNBD()
		return nil, nil, fmt.Errorf("Failed to connect to NBD socket: %w", err)
	}

	disconnect := func() {
		b.logger.Debug("User requested NBD server stopped")
		_ = nbdConn.Close()

		procMu.Lock()
		defer procMu.Unlock()

		if proc != nil {
			_ = proc.Signal(syscall.SIGTERM)
		}

		_ = os.Remove(socketPath)
	}

	return nbdConn, disconnect, nil
}
