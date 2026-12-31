package drivers

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"

	"golang.org/x/sys/unix"

	"github.com/lxc/incus/v7/internal/instancewriter"
	"github.com/lxc/incus/v7/internal/linux"
	"github.com/lxc/incus/v7/internal/rsync"
	"github.com/lxc/incus/v7/internal/server/backup"
	"github.com/lxc/incus/v7/internal/server/migration"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/logger"
	"github.com/lxc/incus/v7/shared/revert"
	"github.com/lxc/incus/v7/shared/subprocess"
	"github.com/lxc/incus/v7/shared/util"
	"github.com/lxc/incus/v7/shared/validate"
)

// CreateVolume creates an empty volume and can optionally fill it by executing the supplied filler function.
func (d *lvm) CreateVolume(vol Volume, filler *VolumeFiller, op *operations.Operation) error {
	reverter := revert.New()
	defer reverter.Fail()

	volPath := vol.MountPath()
	err := vol.EnsureMountPath(true)
	if err != nil {
		return err
	}

	reverter.Add(func() { _ = os.RemoveAll(volPath) })

	err = d.createLogicalVolume(d.config["lvm.vg_name"], d.thinpoolName(), vol, d.usesThinpool())
	if err != nil {
		return fmt.Errorf("Error creating LVM logical volume: %w", err)
	}

	reverter.Add(func() { _ = d.DeleteVolume(vol, op) })

	// For VMs, also create the filesystem volume.
	if vol.IsVMBlock() {
		fsVol := vol.NewVMBlockFilesystemVolume()
		err := d.CreateVolume(fsVol, nil, op)
		if err != nil {
			return err
		}

		reverter.Add(func() { _ = d.DeleteVolume(fsVol, op) })
	}

	// Format LV as qcow2 (lvmcluster).
	if IsQcow2Block(vol) {
		// Get the device path.
		devPath, err := d.GetVolumeDiskPath(vol)
		if err != nil {
			return err
		}

		qcow2SizeBytes, err := d.roundedSizeBytesString(vol.ConfigSize())
		if err != nil {
			return err
		}

		err = Qcow2Create(devPath, "", qcow2SizeBytes)
		if err != nil {
			return err
		}
	} else if vol.IsVMFilesystem() && vol.ExpandedConfig("block.type") == BlockVolumeTypeQcow2 {
		err = Qcow2CreateConfig(vol, op)
		if err != nil {
			return err
		}
	}

	err = vol.MountTask(func(mountPath string, op *operations.Operation) error {
		// Run the volume filler function if supplied.
		if filler != nil && filler.Fill != nil {
			var err error
			var devPath string

			if IsContentBlock(vol.contentType) {
				// Get the device path.
				devPath, err = d.GetVolumeDiskPath(vol)
				if err != nil {
					return err
				}
			}

			allowUnsafeResize := false
			if vol.volType == VolumeTypeImage || !d.usesThinpool() {
				// Allow filler to resize initial image and non-thin volumes as needed.
				// Some storage drivers don't normally allow image volumes to be resized due to
				// them having read-only snapshots that cannot be resized. However when creating
				// the initial volume and filling it unsafe resizing can be allowed and is required
				// in order to support unpacking images larger than the default volume size.
				// The filler function is still expected to obey any volume size restrictions
				// configured on the pool.
				// Unsafe resize is also needed to disable filesystem resize safety checks.
				// This is safe because if for some reason an error occurs the volume will be
				// discarded rather than leaving a corrupt filesystem.
				allowUnsafeResize = true
			}

			// Run the filler.
			err = genericRunFiller(d, vol, devPath, filler, allowUnsafeResize)
			if err != nil {
				return err
			}

			if IsQcow2Block(vol) {
				qcow2SizeBytes, err := d.roundedSizeBytesString(vol.ConfigSize())
				if err != nil {
					return err
				}

				err = Qcow2Resize(devPath, qcow2SizeBytes)
				if err != nil {
					return err
				}
			}

			// Move the GPT alt header to end of disk if needed (the device holds a qcow2 container when qcow2).
			if vol.IsVMBlock() && !IsQcow2Block(vol) {
				err = d.moveGPTAltHeader(devPath)
				if err != nil {
					return err
				}
			}
		}

		if vol.contentType == ContentTypeFS {
			// Run EnsureMountPath again after mounting and filling to ensure the mount directory has
			// the correct permissions set.
			err = vol.EnsureMountPath(true)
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

// CreateVolumeFromBackup restores a backup tarball onto the storage device.
func (d *lvm) CreateVolumeFromBackup(vol Volume, srcBackup backup.Info, srcData io.ReadSeeker, basePrefix string, op *operations.Operation) (VolumePostHook, revert.Hook, error) {
	return genericVFSBackupUnpack(d, d.state.OS, vol, srcBackup.Snapshots, srcData, basePrefix, op)
}

// CreateVolumeFromCopy provides same-pool volume copying functionality.
func (d *lvm) CreateVolumeFromCopy(vol Volume, srcVol Volume, copySnapshots bool, allowInconsistent bool, op *operations.Operation) error {
	var err error
	var srcSnapshots []Volume

	if copySnapshots && !srcVol.IsSnapshot() {
		// Get the list of snapshots from the source.
		srcSnapshots, err = srcVol.Snapshots(op)
		if err != nil {
			return err
		}
	}

	// We can use optimised copying when the pool is backed by an LVM thinpool.
	if d.usesThinpool() {
		return d.copyThinpoolVolume(vol, srcVol, srcSnapshots, false)
	}

	// Otherwise run the generic copy.
	err = genericVFSCopyVolume(d, nil, vol, srcVol, srcSnapshots, false, allowInconsistent, op)
	if err != nil {
		return err
	}

	return d.qcow2FixCopiedChain(vol, srcVol, false, "", op)
}

// CreateVolumeFromMigration creates a volume being sent via a migration.
func (d *lvm) CreateVolumeFromMigration(vol Volume, conn io.ReadWriteCloser, volTargetArgs migration.VolumeTargetArgs, preFiller *VolumeFiller, op *operations.Operation) error {
	if d.clustered && volTargetArgs.ClusterMoveSourceName != "" && volTargetArgs.StoragePool == "" {
		err := vol.EnsureMountPath(false)
		if err != nil {
			return err
		}

		reverter := revert.New()
		defer reverter.Fail()

		// The source keeps using the volume until the live migration completes.
		if volTargetArgs.Live && d.exclusiveVolume(vol) {
			err := d.activateVolumeShared(vol)
			if err != nil {
				return err
			}

			reverter.Add(func() { _, _ = d.deactivateVolume(vol) })
		}

		if vol.IsVMBlock() {
			fsVol := vol.NewVMBlockFilesystemVolume()
			err := d.CreateVolumeFromMigration(fsVol, conn, volTargetArgs, preFiller, op)
			if err != nil {
				return err
			}
		}

		reverter.Success()
		return nil
	}

	return genericVFSCreateVolumeFromMigration(d, nil, vol, conn, volTargetArgs, preFiller, op)
}

// RefreshVolume provides same-pool volume and specific snapshots syncing functionality.
func (d *lvm) RefreshVolume(vol Volume, srcVol Volume, srcSnapshots []Volume, allowInconsistent bool, op *operations.Operation) error {
	// We can use optimised copying when the pool is backed by an LVM thinpool.
	if d.usesThinpool() {
		return d.copyThinpoolVolume(vol, srcVol, srcSnapshots, true)
	}

	// Otherwise run the generic copy.
	return d.qcow2Refresh(vol, srcVol, func() error {
		return genericVFSCopyVolume(d, nil, vol, srcVol, srcSnapshots, true, allowInconsistent, op)
	}, op)
}

// qcow2Refresh runs the copy of a refresh, then points the volume's qcow2 chain at its own snapshots.
// Without reconciled snapshots the target's are its own, so its head goes back on the snapshot found before the copy.
func (d *lvm) qcow2Refresh(vol Volume, srcVol Volume, copyVolume func() error, op *operations.Operation) error {
	keepOwn := IsQcow2Block(vol) && !vol.snapshotsReconciled
	base := ""
	if keepOwn {
		var err error

		// A refresh from one of the volume's own snapshots copies that snapshot's header, which names an older one.
		srcParent, _, _ := api.GetParentAndSnapshotName(srcVol.name)
		base, err = d.qcow2RefreshBase(vol, srcVol.IsSnapshot() && srcParent == vol.name, op)
		if err != nil {
			return err
		}
	}

	err := copyVolume()
	if err != nil {
		return err
	}

	return d.qcow2FixCopiedChain(vol, srcVol, keepOwn, base, op)
}

// qcow2RefreshBase returns the path of the volume's own snapshot that its head sits on, or "" for a standalone head.
// A head on none of them (after an interrupted refresh, or one of an older build) gets the only snapshot that no other is based on.
// With onlyTip, as after an interrupted refresh from one of the volume's own snapshots, a head on a snapshot that another one is based on gets that tip too.
func (d *lvm) qcow2RefreshBase(vol Volume, onlyTip bool, op *operations.Operation) (string, error) {
	snapshots, err := d.VolumeSnapshots(vol, op)
	if err != nil {
		return "", err
	}

	if len(snapshots) == 0 {
		return "", nil
	}

	vgName := d.config["lvm.vg_name"]
	layers := make([]Volume, 0, len(snapshots))
	own := make(map[string]bool, len(snapshots))
	for _, snapName := range snapshots {
		layer := NewVolume(d, d.name, vol.volType, vol.contentType, GetSnapshotVolumeName(vol.name, snapName), vol.config, vol.poolConfig)
		layers = append(layers, layer)
		own[filepath.Join("/dev", d.lvmPath(vgName, layer.volType, layer.contentType, layer.name))] = true
	}

	activated := []Volume{}
	defer func() {
		for _, v := range activated {
			_, _ = d.deactivateVolume(v)
		}
	}()

	activate := func(layer Volume) (string, error) {
		ok, err := d.activateVolume(layer)
		if err != nil {
			return "", err
		}

		// A clustered snapshot is left active by its creation, so release it here too.
		if ok || (d.clustered && layer.IsSnapshot()) {
			activated = append(activated, layer)
		}

		return filepath.Join("/dev", d.lvmPath(vgName, layer.volType, layer.contentType, layer.name)), nil
	}

	headPath, err := activate(vol)
	if err != nil {
		return "", err
	}

	// An interrupted refresh can leave a head that can't be read, which the copy replaces, so the snapshots tell its place.
	headBase := ""
	info, err := Qcow2Info(headPath)
	if err == nil && own[info.BackingFilename] {
		if !onlyTip {
			return info.BackingFilename, nil
		}

		headBase = info.BackingFilename
	}

	based := map[string]bool{}
	for _, layer := range layers {
		layerPath, err := activate(layer)
		if err != nil {
			return "", err
		}

		info, err := Qcow2Info(layerPath)
		if err != nil {
			return "", err
		}

		based[info.BackingFilename] = true
	}

	if headBase != "" && !based[headBase] {
		return headBase, nil
	}

	// Several separate histories leave the head standalone.
	tip := ""
	for path := range own {
		if based[path] {
			continue
		}

		if tip != "" {
			return "", nil
		}

		tip = path
	}

	return tip, nil
}

// qcow2FixCopiedChain points a copied qcow2 chain at the volume's own snapshots, merging in any layer that wasn't copied.
// With keepOwn the volume's snapshots are its own rather than copies, so its head is put back on base, or stands alone.
func (d *lvm) qcow2FixCopiedChain(vol Volume, srcVol Volume, keepOwn bool, base string, op *operations.Operation) error {
	if !IsQcow2Block(vol) {
		return nil
	}

	snapshots, err := d.VolumeSnapshots(vol, op)
	if err != nil {
		return err
	}

	// Backing files refer to the snapshots of the source's parent volume.
	srcParent := srcVol
	if srcVol.IsSnapshot() {
		parentName, _, _ := api.GetParentAndSnapshotName(srcVol.name)
		srcParent = NewVolume(d, d.name, srcVol.volType, srcVol.contentType, parentName, srcVol.config, srcVol.poolConfig)
	}

	// Merging a layer reads the source chain.
	srcSnapshots, err := srcParent.Snapshots(op)
	if err != nil {
		return err
	}

	// Deactivate temporary activations and copied clustered snapshots on return.
	activated := []Volume{}
	defer func() {
		for _, v := range activated {
			// Another copy may have mounted a source snapshot meanwhile, its mount keeps it active.
			unlock, err := v.MountLock()
			if err != nil {
				continue
			}

			if !v.MountInUse() {
				_, _ = d.deactivateVolume(v)
			}

			unlock()
		}
	}()

	for _, srcSnap := range srcSnapshots {
		ok, err := d.activateVolume(srcSnap)
		if err != nil {
			return err
		}

		if ok {
			activated = append(activated, srcSnap)
		}
	}

	layers := make([]Volume, 0, len(snapshots)+1)
	for _, snapName := range snapshots {
		layers = append(layers, NewVolume(d, d.name, vol.volType, vol.contentType, GetSnapshotVolumeName(vol.name, snapName), vol.config, vol.poolConfig))
	}

	layers = append(layers, vol)

	for _, layer := range layers {
		ok, err := d.activateVolume(layer)
		if err != nil {
			return err
		}

		// A clustered snapshot is left active by its creation, so release it here too.
		if ok || (d.clustered && layer.IsSnapshot()) {
			activated = append(activated, layer)
		}

		layerPath := filepath.Join("/dev", d.lvmPath(d.config["lvm.vg_name"], layer.volType, layer.contentType, layer.name))
		info, err := Qcow2Info(layerPath)
		if err != nil {
			return err
		}

		// A snapshot of the same name can hold other data, so the source's data is compared against the base.
		if keepOwn && layer.name == vol.name {
			// The copied head can only name one of the source's snapshots.
			if info.BackingFilename != "" && !slices.ContainsFunc(srcSnapshots, func(snap Volume) bool {
				return info.BackingFilename == filepath.Join("/dev", d.lvmPath(d.config["lvm.vg_name"], snap.volType, snap.contentType, snap.name))
			}) {
				return fmt.Errorf("Unexpected backing file %q for volume %q", info.BackingFilename, layer.name)
			}

			if base != "" {
				err = Qcow2RebaseSafe(layerPath, base)
			} else if info.BackingFilename != "" {
				err = Qcow2Flatten(layerPath)
			}

			if err != nil {
				return err
			}

			continue
		}

		// Layers without a backing file or already pointing at our own snapshots are fine.
		if info.BackingFilename == "" || d.parseLogicalVolumeSnapshot(vol, filepath.Base(info.BackingFilename)) != "" {
			continue
		}

		snapName := d.parseLogicalVolumeSnapshot(srcParent, filepath.Base(info.BackingFilename))
		if snapName == "" {
			return fmt.Errorf("Unexpected backing file %q for volume %q", info.BackingFilename, layer.name)
		}

		if slices.Contains(snapshots, snapName) {
			err = Qcow2Rebase(layerPath, filepath.Join("/dev", d.lvmPath(d.config["lvm.vg_name"], vol.volType, vol.contentType, GetSnapshotVolumeName(vol.name, snapName))))
		} else {
			err = Qcow2Flatten(layerPath)
		}

		if err != nil {
			return err
		}
	}

	return nil
}

// DeleteVolume deletes a volume of the storage device. If any snapshots of the volume remain then this function
// will return an error.
func (d *lvm) DeleteVolume(vol Volume, op *operations.Operation) error {
	snapshots, err := d.VolumeSnapshots(vol, op)
	if err != nil {
		return err
	}

	if len(snapshots) > 0 {
		return errors.New("Cannot remove a volume that has snapshots")
	}

	volPath := d.lvmPath(d.config["lvm.vg_name"], vol.volType, vol.contentType, vol.name)
	lvExists, err := d.logicalVolumeExists(volPath)
	if err != nil {
		return err
	}

	if lvExists {
		if vol.contentType == ContentTypeFS {
			_, err = d.UnmountVolume(vol, false, op)
			if err != nil {
				return fmt.Errorf("Error unmounting LVM logical volume: %w", err)
			}
		}

		err = d.removeLogicalVolume(d.lvmPath(d.config["lvm.vg_name"], vol.volType, vol.contentType, vol.name))
		if err != nil {
			return fmt.Errorf("Error removing LVM logical volume: %w", err)
		}
	}

	if vol.contentType == ContentTypeFS {
		// Remove the volume from the storage device.
		mountPath := vol.MountPath()
		err = os.RemoveAll(mountPath)
		if err != nil && !errors.Is(err, fs.ErrNotExist) {
			return fmt.Errorf("Error removing LVM logical volume mount path %q: %w", mountPath, err)
		}

		// Although the volume snapshot directory should already be removed, lets remove it here to just in
		// case the top-level directory is left.
		err = deleteParentSnapshotDirIfEmpty(d.name, vol.volType, vol.name)
		if err != nil {
			return err
		}
	}

	// For VMs, also delete the filesystem volume.
	if vol.IsVMBlock() {
		fsVol := vol.NewVMBlockFilesystemVolume()
		err := d.DeleteVolume(fsVol, op)
		if err != nil {
			return err
		}
	}

	return nil
}

// HasVolume indicates whether a specific volume exists on the storage pool.
func (d *lvm) HasVolume(vol Volume) (bool, error) {
	volPath := d.lvmPath(d.config["lvm.vg_name"], vol.volType, vol.contentType, vol.name)
	return d.logicalVolumeExists(volPath)
}

// FillVolumeConfig populate volume with default config.
func (d *lvm) FillVolumeConfig(vol Volume) error {
	// Copy volume.* configuration options from pool.
	// Exclude "block.filesystem", "block.mount_options", and "block.create_options" as they depend on volume type (handled below).
	// Exclude "lvm.stripes", "lvm.stripes.size" as they only work on non-thin storage pools (handled below).
	// Exclude "block.type" as it only applies to block volumes (handled below).
	err := d.fillVolumeConfig(&vol, "block.filesystem", "block.mount_options", "block.create_options", "lvm.stripes", "lvm.stripes.size", "block.type")
	if err != nil {
		return err
	}

	// Only validate filesystem config keys for filesystem volumes or VM block volumes (which have an
	// associated filesystem volume).
	if vol.ContentType() == ContentTypeFS || vol.IsVMBlock() {
		// Inherit filesystem from pool if not set.
		if vol.config["block.filesystem"] == "" {
			vol.config["block.filesystem"] = d.config["volume.block.filesystem"]
		}

		// Default filesystem if neither volume nor pool specify an override.
		if vol.config["block.filesystem"] == "" {
			// Unchangeable volume property: Set unconditionally.
			vol.config["block.filesystem"] = DefaultFilesystem
		}

		// Inherit filesystem mount options from pool if not set.
		if vol.config["block.mount_options"] == "" {
			vol.config["block.mount_options"] = d.config["volume.block.mount_options"]
		}

		// Default filesystem mount options if neither volume nor pool specify an override.
		if vol.config["block.mount_options"] == "" {
			// Unchangeable volume property: Set unconditionally.
			vol.config["block.mount_options"] = "discard"
		}

		// Inherit filesystem creation options from pool if not set.
		if vol.config["block.create_options"] == "" {
			vol.config["block.create_options"] = d.config["volume.block.create_options"]
		}
	}

	if d.clustered && (vol.IsVMBlock() || vol.IsCustomBlock()) {
		// Inherit the block type from the pool if not set.
		if vol.config["block.type"] == "" {
			vol.config["block.type"] = d.config["volume.block.type"]
		}

		// Set default block type to qcow2.
		if vol.config["block.type"] == "" {
			vol.config["block.type"] = BlockVolumeTypeQcow2
		}

		// If on qcow2, the block filesystem is btrfs.
		if vol.config["block.type"] == BlockVolumeTypeQcow2 && vol.IsVMBlock() {
			vol.config["block.filesystem"] = "btrfs"
		}
	}

	// Inherit stripe settings from pool if not set and not using thin pool.
	if !d.usesThinpool() {
		if vol.config["lvm.stripes"] == "" && d.config["volume.lvm.stripes"] != "" {
			vol.config["lvm.stripes"] = d.config["volume.lvm.stripes"]
		}

		if vol.config["lvm.stripes.size"] == "" && d.config["volume.lvm.stripes.size"] != "" {
			vol.config["lvm.stripes.size"] = d.config["volume.lvm.stripes.size"]
		}
	}

	return nil
}

// commonVolumeRules returns validation rules which are common for pool and volume.
func (d *lvm) commonVolumeRules() map[string]func(value string) error {
	rules := map[string]func(value string) error{
		// gendoc:generate(entity=storage_volume_lvm, group=common, key=block.mount_options)
		//
		// ---
		//  type: string
		//  condition: block-based volume with content type `filesystem`
		//  default: same as `volume.block.mount_options`
		//  shortdesc: Mount options for block-backed file system volumes
		"block.mount_options": validate.IsAny,

		// gendoc:generate(entity=storage_volume_lvm, group=common, key=block.create_options)
		//
		// ---
		//  type: string
		//  condition: block-based volume with content type `filesystem`
		//  default: same as `volume.block.create_options`
		//  shortdesc: Additional options to pass to the file system creation tool when formatting the volume
		"block.create_options": validate.IsAny,

		// gendoc:generate(entity=storage_volume_lvm, group=common, key=block.filesystem)
		//
		// ---
		//  type: string
		//  condition: block-based volume with content type `filesystem`
		//  default: same as `volume.block.filesystem`
		//  shortdesc: {{block_filesystem}}
		"block.filesystem": validate.Optional(validate.IsOneOf(blockBackedAllowedFilesystems...)),

		// gendoc:generate(entity=storage_volume_lvm, group=common, key=lvm.stripes)
		//
		// ---
		//  type: string
		//  condition: -
		//  default: same as `volume.lvm.stripes`
		//  shortdesc: Number of stripes to use for new volumes (or thin pool volume)
		"lvm.stripes": validate.Optional(validate.IsUint32),

		// gendoc:generate(entity=storage_volume_lvm, group=common, key=lvm.stripes.size)
		//
		// ---
		//  type: string
		//  condition: -
		//  default: same as `volume.lvm.stripes.size`
		//  shortdesc: Size of stripes to use (at least 4096 bytes and multiple of 512 bytes)
		"lvm.stripes.size": validate.Optional(validate.IsSize),
	}

	if d.clustered {
		// gendoc:generate(entity=storage_lvm, group=common, key=block.type)
		//
		// ---
		//  type:string
		//  condition: block-based volume
		//  default: same as `volume.block.type`
		//  shortdesc: Type of the block volume
		rules["block.type"] = validate.Optional(validate.IsOneOf(BlockVolumeTypeRaw, BlockVolumeTypeQcow2))

		// gendoc:generate(entity=storage_volume_lvm, group=common, key=lvmcluster.remove_snapshots)
		//
		// ---
		//  type: bool
		//  condition: -
		//  default: same as `volume.lvmcluster.remove_snapshots` or `false`
		//  shortdesc: Remove snapshots as needed
		rules["lvmcluster.remove_snapshots"] = validate.Optional(validate.IsBool)
	}

	return rules
}

// ValidateVolume validates the supplied volume config.
func (d *lvm) ValidateVolume(vol Volume, removeUnknownKeys bool) error {
	// gendoc:generate(entity=storage_volume_lvm, group=common, key=initial.gid)
	//
	// ---
	//  type: int
	//  condition: custom volume with content type `filesystem`
	//  default: same as `volume.initial.gid` or `0`
	//  shortdesc: GID of the volume owner in the instance

	// gendoc:generate(entity=storage_volume_lvm, group=common, key=initial.mode)
	//
	// ---
	//  type: int
	//  condition: custom volume with content type `filesystem`
	//  default: same as `volume.initial.mode` or `711`
	//  shortdesc: Mode of the volume in the instance

	// gendoc:generate(entity=storage_volume_lvm, group=common, key=initial.uid)
	//
	// ---
	//  type: int
	//  condition: custom volume with content type `filesystem`
	//  default: same as `volume.initial.uid` or `0`
	//  shortdesc: UID of the volume owner in the instance

	// gendoc:generate(entity=storage_volume_lvm, group=common, key=migration.follow_instance)
	//
	// ---
	//  type: bool
	//  condition: custom volume
	//  default: `false`
	//  shortdesc: Move the volume along with the virtual machine it's attached to when it moves to another cluster member

	// gendoc:generate(entity=storage_volume_lvm, group=common, key=security.shared)
	//
	// ---
	//  type: bool
	//  condition: custom block volume
	//  default: same as `volume.security.shared` or `false`
	//  shortdesc: Enable sharing the volume across multiple instances

	// gendoc:generate(entity=storage_volume_lvm, group=common, key=security.shifted)
	//
	// ---
	//  type: bool
	//  condition: custom volume
	//  default: same as `volume.security.shifted` or `false`
	//  shortdesc: {{enable_ID_shifting}}

	// gendoc:generate(entity=storage_volume_lvm, group=common, key=security.unmapped)
	//
	// ---
	//  type: bool
	//  condition: custom volume
	//  default: same as `volume.security.unmapped` or `false`
	//  shortdesc: Disable ID mapping for the volume

	// gendoc:generate(entity=storage_volume_lvm, group=common, key=size)
	//
	// ---
	//  type: string
	//  condition:
	//  default: same as `volume.size`
	//  shortdesc: Size/quota of the storage volume

	// gendoc:generate(entity=storage_volume_lvm, group=common, key=snapshots.expiry)
	// {{snapshot_expiry_detail}}
	// ---
	//  type: string
	//  condition: custom volume
	//  default: same as `volume.snapshot.expiry`
	//  shortdesc: {{snapshot_expiry_format}}

	// gendoc:generate(entity=storage_volume_lvm, group=common, key=snapshots.expiry.manual)
	// {{snapshot_expiry_detail}}
	// ---
	//  type: string
	//  condition: custom volume
	//  default: same as `volume.snapshot.expiry.manual`
	//  shortdesc: {{snapshot_expiry_format}}

	// gendoc:generate(entity=storage_volume_lvm, group=common, key=snapshots.pattern)
	//
	// ---
	//  type: string
	//  condition: custom volume
	//  default: same as `volume.snapshot.pattern` or `snap%d`
	//  shortdesc: {{snapshot_pattern_format}}  [^*]

	// gendoc:generate(entity=storage_volume_lvm, group=common, key=snapshots.schedule)
	//
	// ---
	//  type: string
	//  condition: custom volume
	//  default: same as `volume.snapshot.schedule`
	//  shortdesc: {{snapshot_schedule_format}}

	// gendoc:generate(entity=storage_bucket_lvm, group=common, key=size)
	//
	// ---
	//  type: string
	//  condition: appropriate driver
	//  default: same as `volume.size`
	//  shortdesc: Size/quota of the storage bucket

	commonRules := d.commonVolumeRules()

	// Disallow block.* settings for regular custom block volumes. These settings only make sense
	// when using custom filesystem volumes. Incus will create the filesystem
	// for these volumes, and use the mount options. When attaching a regular block volume to a VM,
	// these are not mounted by Incus and therefore don't need these config keys.
	if vol.IsVMBlock() || vol.volType == VolumeTypeCustom && vol.contentType == ContentTypeBlock {
		delete(commonRules, "block.filesystem")
		delete(commonRules, "block.mount_options")
	}

	// The server marks the block volumes whose content it still has to check once against their block.type.
	if d.clustered && (vol.IsVMBlock() || vol.IsCustomBlock()) {
		commonRules[BlockFormatCheckKey] = validate.Optional(validate.IsOneOf("true"))
	}

	err := d.validateVolume(vol, commonRules, removeUnknownKeys)
	if err != nil {
		return err
	}

	if d.usesThinpool() && vol.config["lvm.stripes"] != "" {
		return errors.New("lvm.stripes cannot be used with thin pool volumes")
	}

	if d.usesThinpool() && vol.config["lvm.stripes.size"] != "" {
		return errors.New("lvm.stripes.size cannot be used with thin pool volumes")
	}

	if vol.config["block.type"] == BlockVolumeTypeQcow2 && util.IsTrue(vol.config["security.shared"]) {
		return errors.New("QCOW2 volume type is incompatible with the 'security.shared' option.")
	}

	if vol.config["block.type"] != "" && !IsContentBlock(vol.contentType) {
		return errors.New("block.type can only be used with block volumes")
	}

	return nil
}

// UpdateVolume applies config changes to the volume.
func (d *lvm) UpdateVolume(vol Volume, changedConfig map[string]string) error {
	_, changed := changedConfig[BlockFormatCheckKey]
	if changed {
		return fmt.Errorf("%s is managed by the server", BlockFormatCheckKey)
	}

	newSize, sizeChanged := changedConfig["size"]
	if sizeChanged {
		err := d.SetVolumeQuota(vol, newSize, false, nil)
		if err != nil {
			return err
		}
	}

	_, changed = changedConfig["lvm.stripes"]
	if changed {
		return errors.New("lvm.stripes cannot be changed")
	}

	_, changed = changedConfig["lvm.stripes.size"]
	if changed {
		return errors.New("lvm.stripes.size cannot be changed")
	}

	_, changed = changedConfig["block.type"]
	if changed {
		return errors.New("block.type cannot be changed after creation")
	}

	return d.updateVolume(vol, changedConfig)
}

// GetVolumeUsage returns the disk space used by the volume (this is not currently supported).
func (d *lvm) GetVolumeUsage(vol Volume) (int64, error) {
	// Snapshot usage not supported for LVM.
	if vol.IsSnapshot() {
		return -1, ErrNotSupported
	}

	// For non-snapshot filesystem volumes, we only return usage when the volume is mounted.
	// This is because to get an accurate value we cannot use blocks allocated, as the filesystem will likely
	// consume blocks and not free them when files are deleted in the volume. This avoids returning different
	// values depending on whether the volume is mounted or not.
	if vol.contentType == ContentTypeFS && linux.IsMountPoint(vol.MountPath()) {
		var stat unix.Statfs_t
		err := unix.Statfs(vol.MountPath(), &stat)
		if err != nil {
			return -1, err
		}

		return int64(stat.Blocks-stat.Bfree) * int64(stat.Bsize), nil
	} else if vol.contentType == ContentTypeBlock && d.usesThinpool() {
		// For non-snapshot thin pool block volumes we can calculate an approximate usage using the space
		// allocated to the volume from the thin pool.
		volPath := d.lvmPath(d.config["lvm.vg_name"], vol.volType, vol.contentType, vol.name)

		_, usedSize, ok, err := d.getCachedThinPoolVolumeUsage(volPath)
		if !ok {
			_, usedSize, err = d.thinPoolVolumeUsage(volPath)
		}

		if err != nil {
			return -1, err
		}

		return int64(usedSize), nil
	}

	return -1, ErrNotSupported
}

// SetVolumeQuota applies a size limit on volume.
// Does nothing if supplied with an empty/zero size.
func (d *lvm) SetVolumeQuota(vol Volume, size string, allowUnsafeResize bool, op *operations.Operation) error {
	// Do nothing if size isn't specified.
	if size == "" || size == "0" {
		return nil
	}

	sizeBytes, err := d.volumeBackingSizeBytes(vol, size)
	if err != nil {
		return err
	}

	// Read actual size of current volume.
	volPath := d.lvmPath(d.config["lvm.vg_name"], vol.volType, vol.contentType, vol.name)
	oldSizeBytes, err := d.logicalVolumeSize(volPath)
	if err != nil {
		return err
	}

	// Get the volume group's physical extent size, as we use this to figure out if the new and old sizes are
	// going to change beyond 1 extent size, otherwise there is no point in trying to resize as LVM do it.
	vgExtentSize, err := d.volumeGroupExtentSize(d.config["lvm.vg_name"])
	if err != nil {
		return err
	}

	// Round up the number of extents required for new quota size, as this is what the lvresize tool will do.
	newNumExtents := math.Ceil(float64(sizeBytes) / float64(vgExtentSize))
	oldNumExtents := math.Ceil(float64(oldSizeBytes) / float64(vgExtentSize))
	extentDiff := int(newNumExtents - oldNumExtents)

	// If old and new extents required are the same, nothing to do, as LVM won't resize them.
	if extentDiff == 0 {
		return nil
	}

	l := d.logger.AddContext(logger.Ctx{"dev": volPath, "size": fmt.Sprintf("%db", sizeBytes)})

	inUse := vol.MountInUse()

	// Resize filesystem if needed.
	if vol.contentType == ContentTypeFS {
		fsType := vol.ConfigBlockFilesystem()

		if sizeBytes < oldSizeBytes {
			if !filesystemTypeCanBeShrunk(fsType) {
				return fmt.Errorf("Filesystem %q cannot be shrunk: %w", fsType, ErrCannotBeShrunk)
			}

			// LVM can't reduce the origin of a classic snapshot, so refuse before shrinking its filesystem.
			isOrigin, err := d.isClassicSnapshotOrigin(volPath)
			if err != nil {
				return err
			}

			if isOrigin {
				return fmt.Errorf("LVM volumes with snapshots cannot be shrunk without a thin pool: %w", ErrCannotBeShrunk)
			}

			if inUse {
				return ErrInUse // We don't allow online shrinking of filesystem volumes.
			}

			// Activate volume if needed.
			activated, err := d.activateVolume(vol)
			if err != nil {
				return err
			}

			if !activated {
				defer func() {
					_, _ = d.activateVolume(vol)
				}()
			}

			// Shrink filesystem first.
			// Pass allowUnsafeResize to allow disabling of filesystem resize safety checks.
			// We do this as a separate step rather than passing -r to lvresize in resizeLogicalVolume
			// so that we can have more control over when we trigger unsafe filesystem resize mode,
			// otherwise by passing -f to lvresize (required for other reasons) this would then pass
			// -f onto resize2fs as well.
			volDevPath, err := d.lvmDevPath(volPath)
			if err != nil {
				return err
			}

			err = shrinkFileSystem(fsType, volDevPath, vol, sizeBytes, allowUnsafeResize)
			if err != nil {
				_, _ = d.deactivateVolume(vol)
				return err
			}

			// Deactivate the volume for resizing.
			_, err = d.deactivateVolume(vol)
			if err != nil {
				return err
			}

			l.Debug("Logical volume filesystem shrunk")

			// Shrink the block device.
			err = d.resizeLogicalVolume(volPath, sizeBytes)
			if err != nil {
				return err
			}
		} else if sizeBytes > oldSizeBytes {
			// Get exclusive mode if active.
			release, err := d.acquireExclusiveIfActive(vol)
			if err != nil {
				return err
			}

			defer release()

			// Grow block device first.
			err = d.resizeLogicalVolume(volPath, sizeBytes)
			if err != nil {
				return err
			}

			// Activate the volume for resizing.
			activated, err := d.activateVolume(vol)
			if err != nil {
				return err
			}

			if activated {
				defer func() {
					_, _ = d.deactivateVolume(vol)
				}()
			}

			// Grow the filesystem to fill block device.
			volDevPath, err := d.lvmDevPath(volPath)
			if err != nil {
				return err
			}

			err = growFileSystem(fsType, volDevPath, vol)
			if err != nil {
				return err
			}

			l.Debug("Logical volume filesystem grown")
		}
	} else {
		// Only perform pre-resize checks if we are not in "unsafe" mode.
		// In unsafe mode we expect the caller to know what they are doing and understand the risks.
		if !allowUnsafeResize {
			if sizeBytes < oldSizeBytes {
				return fmt.Errorf("Block volumes cannot be shrunk: %w", ErrCannotBeShrunk)
			}
		}

		// Get exclusive mode if active.
		release, err := d.acquireExclusiveIfActive(vol)
		if err != nil {
			return err
		}

		defer release()

		// Resize the block device.
		err = d.resizeLogicalVolume(volPath, sizeBytes)
		if err != nil {
			return err
		}

		// On thick pools, discard the blocks in the additional space when a raw volume is grown.
		if !d.usesThinpool() && !IsQcow2Block(vol) && oldSizeBytes < sizeBytes {
			// Activate the volume for discarding.
			activated, err := d.activateVolume(vol)
			if err != nil {
				return err
			}

			if activated {
				defer func() {
					_, _ = d.deactivateVolume(vol)
				}()
			}

			// Discard the new blocks.
			volDevPath, err := d.lvmDevPath(volPath)
			if err != nil {
				return err
			}

			err = linux.ClearBlock(volDevPath, oldSizeBytes)
			if err != nil {
				return err
			}
		}

		// Move the VM GPT alt header to end of disk if needed (not needed in unsafe resize mode as it is
		// expected the caller will do all necessary post resize actions themselves).
		// The device holds a qcow2 container when qcow2, not the guest disk.
		if vol.IsVMBlock() && !allowUnsafeResize && !IsQcow2Block(vol) {
			// Activate the volume for resizing.
			activated, err := d.activateVolume(vol)
			if err != nil {
				return err
			}

			if activated {
				defer func() {
					_, _ = d.deactivateVolume(vol)
				}()
			}

			// Move the GPT alt header.
			volDevPath, err := d.lvmDevPath(volPath)
			if err != nil {
				return err
			}

			err = d.moveGPTAltHeader(volDevPath)
			if err != nil {
				return err
			}
		}
	}

	return nil
}

// GetVolumeDiskPath returns the location of a disk volume.
func (d *lvm) GetVolumeDiskPath(vol Volume) (string, error) {
	if vol.IsVMBlock() || (vol.volType == VolumeTypeCustom && IsContentBlock(vol.contentType)) {
		return d.lvmDevPath(d.lvmPath(d.config["lvm.vg_name"], vol.volType, vol.contentType, vol.name))
	}

	return "", ErrNotSupported
}

// ListVolumes returns a list of volumes in storage pool.
func (d *lvm) ListVolumes() ([]Volume, error) {
	vols := make(map[string]Volume)

	cmd := exec.Command("lvs", "-qq", "--noheadings", "-o", "lv_name", d.config["lvm.vg_name"])
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, err
	}

	stderr, err := cmd.StderrPipe()
	if err != nil {
		return nil, err
	}

	err = cmd.Start()
	if err != nil {
		return nil, err
	}

	scanner := bufio.NewScanner(stdout)
	for scanner.Scan() {
		rawName := strings.TrimSpace(scanner.Text())
		var volType VolumeType
		var volName string

		for _, volumeType := range d.Info().VolumeTypes {
			prefix := fmt.Sprintf("%s_", volumeType)
			if strings.HasPrefix(rawName, prefix) {
				volType = volumeType
				volName = strings.TrimPrefix(rawName, prefix)
			}
		}

		if volType == "" {
			d.logger.Debug("Ignoring unrecognised volume type", logger.Ctx{"name": rawName})
			continue // Ignore unrecognised volume.
		}

		lvSnapSepCount := strings.Count(volName, lvmSnapshotSeparator)
		if lvSnapSepCount%2 != 0 {
			// If snapshot separator count is odd, then this means we have a lone lvmSnapshotSeparator
			// that is not part of the lvmEscapedHyphen pair, which means this volume is a snapshot.
			d.logger.Debug("Ignoring snapshot volume", logger.Ctx{"name": rawName})
			continue // Ignore snapshot volumes.
		}

		isBlock := strings.HasSuffix(volName, lvmBlockVolSuffix)

		if volType == VolumeTypeVM && !isBlock {
			continue // Ignore VM filesystem volumes as we will just return the VM's block volume.
		}

		// Unescape raw LVM name to storage volume name. Safe to do now we know we are not dealing
		// with snapshot volumes.
		volName = strings.ReplaceAll(volName, lvmEscapedHyphen, "-")

		contentType := ContentTypeFS
		if volType == VolumeTypeCustom && strings.HasSuffix(volName, lvmISOVolSuffix) {
			contentType = ContentTypeISO
			volName = strings.TrimSuffix(volName, lvmISOVolSuffix)
		} else if volType == VolumeTypeVM || isBlock {
			contentType = ContentTypeBlock
			volName = strings.TrimSuffix(volName, lvmBlockVolSuffix)
		}

		// If a new volume has been found, or the volume will replace an existing image filesystem volume
		// then proceed to add the volume to the map. We allow image volumes to overwrite existing
		// filesystem volumes of the same name so that for VM images we only return the block content type
		// volume (so that only the single "logical" volume is returned).
		existingVol, foundExisting := vols[volName]
		if !foundExisting || (existingVol.Type() == VolumeTypeImage && existingVol.ContentType() == ContentTypeFS) {
			v := NewVolume(d, d.name, volType, contentType, volName, make(map[string]string), d.config)

			if contentType == ContentTypeFS {
				v.SetMountFilesystemProbe(true)
			}

			vols[volName] = v
			continue
		}

		return nil, fmt.Errorf("Unexpected duplicate volume %q found", volName)
	}

	errMsg, err := io.ReadAll(stderr)
	if err != nil {
		return nil, err
	}

	err = cmd.Wait()
	if err != nil {
		return nil, fmt.Errorf("Failed getting volume list: %v: %w", strings.TrimSpace(string(errMsg)), err)
	}

	// On clustered pools, block volumes can be either raw or qcow2 formatted, detect which is in
	// use so that the volumes (and their associated filesystem volumes) get handled correctly.
	if d.clustered {
		for _, v := range vols {
			if !v.IsVMBlock() && !v.IsCustomBlock() {
				continue
			}

			blockType, err := d.detectBlockVolumeType(v)
			if err != nil {
				// The volume may be in exclusive use on another cluster member.
				d.logger.Warn("Failed detecting block type of volume", logger.Ctx{"volName": v.Name(), "err": err})
				continue
			}

			v.config["block.type"] = blockType
		}
	}

	volList := make([]Volume, 0, len(vols))
	for _, v := range vols {
		volList = append(volList, v)
	}

	return volList, nil
}

// ActivateTask allows running a function while the volume is active (but not mounted).
func (d *lvm) ActivateTask(vol Volume, task func(devPath string, op *operations.Operation) error, op *operations.Operation) (retErr error) {
	// Prevent concurrent mounting actions.
	unlock, err := vol.MountLock()
	if err != nil {
		return err
	}

	defer unlock()

	// Activate the volume.
	activated, err := d.activateVolume(vol)
	if err != nil {
		return err
	}

	if !activated {
		return errors.New("Volume is already active, can't run exclusive activation task")
	}

	// Release the layers, then deactivate the volume, on every return. A deactivation failure wins over the task's error.
	var releases []func() error
	defer func() {
		var layerErr error
		for _, release := range slices.Backward(releases) {
			layerErr = errors.Join(layerErr, release())
		}

		_, err := d.deactivateVolume(vol)
		if err != nil {
			retErr = err
		}

		if layerErr != nil {
			retErr = errors.Join(retErr, layerErr)
		}
	}()

	// Get the device path.
	volDevPath, err := d.lvmDevPath(d.lvmPath(d.config["lvm.vg_name"], vol.volType, vol.contentType, vol.name))
	if err != nil {
		return err
	}

	// A qcow2 image with a backing file reads its older layers from the volume's snapshots.
	var snapshots []Volume
	if IsQcow2Block(vol) {
		standalone, err := Qcow2IsStandalone(volDevPath)
		if err != nil {
			return err
		}

		if !standalone {
			snapshots, err = vol.Snapshots(op)
			if err != nil {
				return err
			}
		}
	}

	for _, snap := range snapshots {
		release, err := d.activateQcow2Layer(snap)
		if err != nil {
			return err
		}

		releases = append(releases, release)
	}

	// Run the task.
	return task(volDevPath, op)
}

// activateQcow2Layer keeps a snapshot's block volume active and referenced, without a VM's config filesystem, until the returned function deactivates it once no one uses it, unless it was active before without a mount.
func (d *lvm) activateQcow2Layer(snap Volume) (func() error, error) {
	unlock, err := snap.MountLock()
	if err != nil {
		return nil, err
	}

	defer unlock()
	owned, err := d.activateVolume(snap)
	if err != nil {
		return nil, err
	}

	hadMount := snap.MountRefCountIncrement() > 1
	return func() error {
		unlock, err := snap.MountLock()
		if err != nil {
			return err
		}

		defer unlock()
		if snap.MountRefCountDecrement() == 0 && (owned || hadMount) {
			_, err = d.deactivateVolume(snap)
		}

		return err
	}, nil
}

// MountVolume mounts a volume and increments ref counter. Please call UnmountVolume() when done with the volume.
func (d *lvm) MountVolume(vol Volume, op *operations.Operation) error {
	unlock, err := vol.MountLock()
	if err != nil {
		return err
	}

	defer unlock()

	reverter := revert.New()
	defer reverter.Fail()

	// Activate LVM volume if needed.
	activated, err := d.activateVolume(vol)
	if err != nil && d.clustered && IsQcow2Block(vol) && !vol.IsSnapshot() {
		finished, finishErr := d.qcow2FinishSnapshot(vol)
		if finishErr != nil {
			return finishErr
		}

		if finished {
			activated, err = d.activateVolume(vol)
		}
	}

	if err != nil {
		return err
	}

	if activated {
		reverter.Add(func() { _, _ = d.deactivateVolume(vol) })
	}

	switch vol.contentType {
	case ContentTypeFS:
		// Check if already mounted.
		mountPath := vol.MountPath()
		if !linux.IsMountPoint(mountPath) {
			fsType := vol.ConfigBlockFilesystem()
			volDevPath, err := d.lvmDevPath(d.lvmPath(d.config["lvm.vg_name"], vol.volType, vol.contentType, vol.name))
			if err != nil {
				return err
			}

			if vol.mountFilesystemProbe {
				fsType, err = fsProbe(volDevPath)
				if err != nil {
					return fmt.Errorf("Failed probing filesystem: %w", err)
				}
			}

			err = vol.EnsureMountPath(false)
			if err != nil {
				return err
			}

			// VM config volumes are small and unmounted while stopped, so repair them when needed.
			if vol.volType == VolumeTypeVM && !vol.mountReadOnly {
				fsckIfErrors(volDevPath, fsType)
			}

			mountFlags, mountOptions := linux.ResolveMountOptions(strings.Split(vol.ConfigBlockMountOptions(), ","))
			if vol.mountReadOnly {
				mountFlags |= unix.MS_RDONLY
			}

			err = TryMount(volDevPath, mountPath, fsType, mountFlags, mountOptions)
			if err != nil {
				return fmt.Errorf("Failed to mount LVM logical volume: %w", err)
			}

			d.logger.Debug("Mounted logical volume", logger.Ctx{"volName": vol.name, "dev": volDevPath, "path": mountPath, "options": mountOptions})
		}

	case ContentTypeBlock, ContentTypeISO:
		// For VMs, mount the filesystem volume.
		if vol.IsVMBlock() {
			fsVol := vol.NewVMBlockFilesystemVolume()
			err = d.MountVolume(fsVol, op)
			if err != nil {
				return err
			}
		}
	}

	vol.MountRefCountIncrement() // From here on it is up to caller to call UnmountVolume() when done.
	reverter.Success()
	return nil
}

// UnmountVolume unmounts volume if mounted and not in use. Returns true if this unmounted the volume.
// keepBlockDev indicates if backing block device should be not be deactivated when volume is unmounted.
func (d *lvm) UnmountVolume(vol Volume, keepBlockDev bool, op *operations.Operation) (bool, error) {
	unlock, err := vol.MountLock()
	if err != nil {
		return false, err
	}

	defer unlock()

	ourUnmount := false
	mountPath := vol.MountPath()

	refCount := vol.MountRefCountDecrement()

	// Check if already mounted.
	if vol.contentType == ContentTypeFS && linux.IsMountPoint(mountPath) {
		if refCount > 0 {
			d.logger.Debug("Skipping unmount as in use", logger.Ctx{"volName": vol.name, "refCount": refCount})
			return false, ErrInUse
		}

		err = TryUnmount(mountPath, 0)
		if err != nil {
			return false, fmt.Errorf("Failed to unmount LVM logical volume: %w", err)
		}

		// Another user may have mounted the volume at its own path, the last one to leave unmounts it there too.
		if vol.mountCustomPath != "" {
			ownVol := vol
			ownVol.mountCustomPath = ""
			if linux.IsMountPoint(ownVol.MountPath()) {
				err = TryUnmount(ownVol.MountPath(), 0)
				if err != nil {
					return false, fmt.Errorf("Failed to unmount LVM logical volume: %w", err)
				}
			}
		}

		d.logger.Debug("Unmounted logical volume", logger.Ctx{"volName": vol.name, "path": mountPath, "keepBlockDev": keepBlockDev})

		if !keepBlockDev {
			_, err = d.deactivateVolume(vol)
			if err != nil {
				return false, err
			}
		}

		ourUnmount = true
	} else if IsContentBlock(vol.contentType) {
		// For VMs and ISOs, unmount the filesystem volume.
		if vol.IsVMBlock() {
			fsVol := vol.NewVMBlockFilesystemVolume()
			ourUnmount, err = d.UnmountVolume(fsVol, false, op)
			if errors.Is(err, ErrInUse) && refCount == 0 && !keepBlockDev {
				// The config volume has users of its own, none of them deactivates the block volume.
				_, deactivateErr := d.deactivateVolume(vol)
				if deactivateErr != nil {
					return false, deactivateErr
				}
			}

			if err != nil {
				return false, err
			}
		}

		volDevPath, err := d.lvmDevPath(d.lvmPath(d.config["lvm.vg_name"], vol.volType, vol.contentType, vol.name))
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return false, err
		}

		if !keepBlockDev && volDevPath != "" {
			if refCount > 0 {
				d.logger.Debug("Skipping unmount as in use", logger.Ctx{"volName": vol.name, "refCount": refCount})
				return false, ErrInUse
			}

			_, err = d.deactivateVolume(vol)
			if err != nil {
				return false, err
			}

			ourUnmount = true
		}
	} else if d.clustered && vol.volType == VolumeTypeVM && vol.contentType == ContentTypeFS &&
		!vol.IsSnapshot() && refCount == 0 && !keepBlockDev {
		// A failed live move can leave the VM's config volume active without mounting it.
		_, err = d.deactivateVolume(vol)
		return false, err
	}

	return ourUnmount, nil
}

// RenameVolume renames a volume and its snapshots.
func (d *lvm) RenameVolume(vol Volume, newVolName string, op *operations.Operation) error {
	volPath := d.lvmPath(d.config["lvm.vg_name"], vol.volType, vol.contentType, vol.name)

	return vol.UnmountTask(func(op *operations.Operation) error {
		snapNames, err := d.VolumeSnapshots(vol, op)
		if err != nil {
			return err
		}

		reverter := revert.New()
		defer reverter.Fail()

		// Rename snapshots (change volume prefix to use new parent volume name).
		for _, snapName := range snapNames {
			snapVolName := GetSnapshotVolumeName(vol.name, snapName)
			snapVolPath := d.lvmPath(d.config["lvm.vg_name"], vol.volType, vol.contentType, snapVolName)
			newSnapVolName := GetSnapshotVolumeName(newVolName, snapName)
			newSnapVolPath := d.lvmPath(d.config["lvm.vg_name"], vol.volType, vol.contentType, newSnapVolName)

			snapVol, err := vol.NewSnapshot(snapName)
			if err != nil {
				return err
			}

			wasActive, err := d.lvActive(snapVol)
			if err != nil {
				return err
			}

			_, err = d.acquireExclusive(snapVol)
			if err != nil {
				return err
			}

			err = d.renameLogicalVolume(snapVolPath, newSnapVolPath)
			if err != nil {
				d.restoreActivation(snapVol, wasActive)
				return err
			}

			d.restoreActivation(NewVolume(d, d.name, vol.volType, vol.contentType, newSnapVolName, snapVol.config, snapVol.poolConfig), wasActive)

			reverter.Add(func() { _ = d.renameLogicalVolume(newSnapVolPath, snapVolPath) })
		}

		// Rename snapshots dir if present.
		if vol.contentType == ContentTypeFS {
			srcSnapshotDir := GetVolumeSnapshotDir(d.name, vol.volType, vol.name)
			dstSnapshotDir := GetVolumeSnapshotDir(d.name, vol.volType, newVolName)
			if util.PathExists(srcSnapshotDir) {
				err = os.Rename(srcSnapshotDir, dstSnapshotDir)
				if err != nil {
					return fmt.Errorf("Error renaming LVM logical volume snapshot directory from %q to %q: %w", srcSnapshotDir, dstSnapshotDir, err)
				}

				reverter.Add(func() { _ = os.Rename(dstSnapshotDir, srcSnapshotDir) })
			}
		}

		// Rename actual volume.
		newVolPath := d.lvmPath(d.config["lvm.vg_name"], vol.volType, vol.contentType, newVolName)
		err = d.renameLogicalVolume(volPath, newVolPath)
		if err != nil {
			return err
		}

		reverter.Add(func() { _ = d.renameLogicalVolume(newVolPath, volPath) })

		// Rename volume dir.
		if vol.contentType == ContentTypeFS {
			srcVolumePath := GetVolumeMountPath(d.name, vol.volType, vol.name)
			dstVolumePath := GetVolumeMountPath(d.name, vol.volType, newVolName)
			err = os.Rename(srcVolumePath, dstVolumePath)
			if err != nil {
				return fmt.Errorf("Error renaming LVM logical volume mount path from %q to %q: %w", srcVolumePath, dstVolumePath, err)
			}

			reverter.Add(func() { _ = os.Rename(dstVolumePath, srcVolumePath) })
		}

		// For VMs, also rename the filesystem volume.
		if vol.IsVMBlock() {
			fsVol := vol.NewVMBlockFilesystemVolume()
			err = d.RenameVolume(fsVol, newVolName, op)
			if err != nil {
				return err
			}
		}

		reverter.Success()
		return nil
	}, false, op)
}

// SetVolumeAccessMode switches the lock of an active volume to the given access mode.
func (d *lvm) SetVolumeAccessMode(vol Volume, mode VolumeAccessMode) error {
	// Custom block volumes get switched both ways when their dependent setting changes.
	if !d.clustered || vol.IsSnapshot() || (vol.volType != VolumeTypeVM && !vol.IsCustomBlock()) {
		return nil
	}

	activation := "ey"
	revertActivation := "sy"
	if mode == VolumeAccessModeShared {
		activation = "sy"
		revertActivation = "ey"
	}

	// Switch the VM's config volume before its block volume.
	vols := []Volume{vol}
	if vol.IsVMBlock() {
		vols = []Volume{vol.NewVMBlockFilesystemVolume(), vol}
	}

	lvmActivation.Lock()
	defer lvmActivation.Unlock()

	reverter := revert.New()
	defer reverter.Fail()

	for _, v := range vols {
		volPath := d.lvmPath(d.config["lvm.vg_name"], v.volType, v.contentType, v.name)
		volDevPath, err := d.lvmDevPath(volPath)
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}

		if volDevPath == "" {
			continue
		}

		_, err = subprocess.RunCommand("lvchange", "--activate", activation, "--ignoreactivationskip", volPath)
		if err != nil {
			return fmt.Errorf("Failed to switch lock mode of LVM logical volume %q: %w", volPath, err)
		}

		reverter.Add(func() {
			_, _ = subprocess.RunCommand("lvchange", "--activate", revertActivation, "--ignoreactivationskip", volPath)
		})
	}

	reverter.Success()

	return nil
}

// IsVolumeLocked checks whether a volume is locked by another cluster member.
func (d *lvm) IsVolumeLocked(vol Volume) (bool, error) {
	if !d.clustered {
		return false, nil
	}

	vols := []Volume{vol}
	if vol.IsVMBlock() {
		vols = append(vols, vol.NewVMBlockFilesystemVolume())
	}

	lvmActivation.Lock()
	defer lvmActivation.Unlock()

	for _, v := range vols {
		volPath := d.lvmPath(d.config["lvm.vg_name"], v.volType, v.contentType, v.name)

		// A local shared activation doesn't tell whether another member also holds the volume.
		_, err := subprocess.RunCommand("lvchange", "--activate", "ey", "--ignoreactivationskip", volPath)
		if err != nil {
			runError, ok := errors.AsType[subprocess.RunError](err)
			if ok && strings.Contains(runError.StdErr().String(), "locked by other host") {
				return true, nil
			}

			return false, fmt.Errorf("Failed to activate LVM logical volume %q: %w", volPath, err)
		}

		_, err = subprocess.TryRunCommand("lvchange", "--activate", "n", "--ignoreactivationskip", volPath)
		if err != nil {
			return false, fmt.Errorf("Failed to deactivate LVM logical volume %q: %w", volPath, err)
		}
	}

	return false, nil
}

// MigrateVolume sends a volume for migration.
func (d *lvm) MigrateVolume(vol Volume, conn io.ReadWriteCloser, volSrcArgs *migration.VolumeSourceArgs, op *operations.Operation) error {
	if d.clustered && volSrcArgs.ClusterMove && !volSrcArgs.StorageMove {
		return nil // When performing a cluster member move don't do anything on the source member.
	}

	return genericVFSMigrateVolume(d, d.state, vol, conn, volSrcArgs, op)
}

// BackupVolume copies a volume (and optionally its snapshots) to a specified target path.
// This driver does not support optimized backups.
func (d *lvm) BackupVolume(vol Volume, writer instancewriter.InstanceWriter, basePrefix string, _ bool, snapshots []string, op *operations.Operation) error {
	return genericVFSBackupVolume(d, vol, writer, basePrefix, snapshots, op)
}

// CreateVolumeSnapshot creates a snapshot of a volume.
func (d *lvm) CreateVolumeSnapshot(snapVol Volume, op *operations.Operation) error {
	reverter := revert.New()
	defer reverter.Fail()

	parentName, _, _ := api.GetParentAndSnapshotName(snapVol.name)
	parentVol := NewVolume(d, d.name, snapVol.volType, snapVol.contentType, parentName, snapVol.config, snapVol.poolConfig)
	snapPath := snapVol.MountPath()

	if d.isRemote() && snapVol.ContentType() == ContentTypeBlock {
		// Determine sharing from the volume's own configuration.
		if util.IsTrue(snapVol.config["security.shared"]) {
			return fmt.Errorf(`Snapshots of shared custom storage volumes aren't supported on "lvmcluster"`)
		}

		if snapVol.ExpandedConfig("block.type") != BlockVolumeTypeQcow2 {
			return fmt.Errorf(`Snapshots of raw block volumes aren't supported on "lvmcluster"`)
		}

		parentVolPath := d.lvmPath(d.config["lvm.vg_name"], parentVol.volType, parentVol.contentType, parentName)
		snapVolPath := d.lvmPath(d.config["lvm.vg_name"], snapVol.volType, snapVol.contentType, snapVol.name)

		releaseParent, err := d.acquireExclusive(parentVol)
		if err != nil {
			return err
		}

		defer releaseParent()

		// The new head is complete before anything is renamed, so whenever incusd ends, the disk's name never belongs to a volume without an image or without its backing file.
		newVolPath, err := d.qcow2PrepareHead(parentVol, snapVol)
		if err != nil {
			return err
		}

		reverter.Add(func() { _ = d.removeLogicalVolume(newVolPath) })

		// The mounts of the disk wait until a volume has its name again.
		unlock, err := parentVol.MountLock()
		if err != nil {
			return err
		}

		reverter.Add(func() { unlock() })

		err = d.renameLogicalVolume(parentVolPath, snapVolPath)
		if err != nil {
			return fmt.Errorf("Error temporarily renaming original LVM logical volume: %w", err)
		}

		reverter.Add(func() {
			_, _ = d.acquireExclusive(snapVol)
			_ = d.renameLogicalVolume(snapVolPath, parentVolPath)

			// acquireExclusive is called on the parent volume to obtain a release function
			// that switches the volume back to shared mode.
			releaseParent, err := d.acquireExclusive(parentVol)
			if err != nil {
				return
			}

			releaseParent()
		})

		releaseSnap, err := d.acquireExclusive(snapVol)
		if err != nil {
			return err
		}

		defer releaseSnap()

		err = d.renameLogicalVolume(newVolPath, parentVolPath)
		if err != nil {
			return fmt.Errorf("Error renaming new LVM logical volume: %w", err)
		}

		reverter.Success()
		unlock()

		return nil
	}

	// Create the parent directory.
	err := CreateParentSnapshotDirIfMissing(d.name, snapVol.volType, parentName)
	if err != nil {
		return err
	}

	// Create snapshot directory.
	err = snapVol.EnsureMountPath(false)
	if err != nil {
		return err
	}

	reverter.Add(func() { _ = os.RemoveAll(snapPath) })

	_, err = d.createLogicalVolumeSnapshot(d.config["lvm.vg_name"], parentVol, snapVol, true, d.usesThinpool())
	if err != nil {
		return fmt.Errorf("Error creating LVM logical volume snapshot: %w", err)
	}

	volPath := d.lvmPath(d.config["lvm.vg_name"], snapVol.volType, snapVol.contentType, snapVol.name)

	reverter.Add(func() {
		_ = d.removeLogicalVolume(volPath)
	})

	// For VMs, also snapshot the filesystem.
	if snapVol.IsVMBlock() {
		parentFSVol := parentVol.NewVMBlockFilesystemVolume()
		fsVol := snapVol.NewVMBlockFilesystemVolume()
		_, err = d.createLogicalVolumeSnapshot(d.config["lvm.vg_name"], parentFSVol, fsVol, true, d.usesThinpool())
		if err != nil {
			return fmt.Errorf("Error creating LVM logical volume snapshot: %w", err)
		}
	}

	reverter.Success()
	return nil
}

// DeleteVolumeSnapshot removes a snapshot from the storage device. The volName and snapshotName
// must be bare names and should not be in the format "volume/snapshot".
func (d *lvm) DeleteVolumeSnapshot(snapVol Volume, op *operations.Operation) error {
	// Remove the snapshot from the storage device.
	volPath := d.lvmPath(d.config["lvm.vg_name"], snapVol.volType, snapVol.contentType, snapVol.name)
	lvExists, err := d.logicalVolumeExists(volPath)
	if err != nil {
		return err
	}

	if lvExists {
		_, err = d.UnmountVolume(snapVol, false, op)
		if err != nil {
			return fmt.Errorf("Error unmounting LVM logical volume: %w", err)
		}

		err = d.removeLogicalVolume(d.lvmPath(d.config["lvm.vg_name"], snapVol.volType, snapVol.contentType, snapVol.name))
		if err != nil {
			return fmt.Errorf("Error removing LVM logical volume: %w", err)
		}
	}

	// For VMs, also remove the snapshot filesystem volume.
	if snapVol.IsVMBlock() {
		fsVol := snapVol.NewVMBlockFilesystemVolume()
		err = d.DeleteVolumeSnapshot(fsVol, op)
		if err != nil {
			return err
		}
	}

	// Remove the snapshot mount path from the storage device.
	snapPath := snapVol.MountPath()
	err = os.RemoveAll(snapPath)
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("Error removing LVM snapshot mount path %q: %w", snapPath, err)
	}

	// Remove the parent snapshot directory if this is the last snapshot being removed.
	parentName, _, _ := api.GetParentAndSnapshotName(snapVol.name)
	err = deleteParentSnapshotDirIfEmpty(d.name, snapVol.volType, parentName)
	if err != nil {
		return err
	}

	return nil
}

// MountVolumeSnapshot sets up a read-only mount on top of the snapshot to avoid accidental modifications.
func (d *lvm) MountVolumeSnapshot(snapVol Volume, op *operations.Operation) error {
	unlock, err := snapVol.MountLock()
	if err != nil {
		return err
	}

	defer unlock()

	reverter := revert.New()
	defer reverter.Fail()

	mountPath := snapVol.MountPath()

	// Check if already mounted.
	if snapVol.contentType == ContentTypeFS && !linux.IsMountPoint(mountPath) {
		err = snapVol.EnsureMountPath(false)
		if err != nil {
			return err
		}

		// Default to mounting the original snapshot directly. This may be changed below if a temporary
		// snapshot needs to be taken.
		mountVol := snapVol
		mountFlags, mountOptions := linux.ResolveMountOptions(strings.Split(mountVol.ConfigBlockMountOptions(), ","))

		if isQcow2VMFilesystem(snapVol) {
			parentName, _, _ := api.GetParentAndSnapshotName(snapVol.name)
			mountVol = NewVolume(d, d.name, snapVol.volType, snapVol.contentType, parentName, snapVol.config, snapVol.poolConfig)

			// Keep the config LV active until the subvolume mount is visible.
			unlockParent, err := mountVol.MountLock()
			if err != nil {
				return err
			}

			defer unlockParent()

			// Activate volume if needed.
			activated, err := d.activateVolume(mountVol)
			if err != nil {
				return err
			}

			if activated {
				reverter.Add(func() { _, _ = d.deactivateVolume(snapVol) })
			}

			// Get volume path.
			volPath := d.lvmPath(d.config["lvm.vg_name"], mountVol.volType, mountVol.contentType, mountVol.name)

			volDevPath, err := d.lvmDevPath(volPath)
			if err != nil {
				return err
			}

			// Finally attempt to mount the volume that needs mounting.
			err = TryMount(volDevPath, mountPath, mountVol.ConfigBlockFilesystem(), mountFlags|unix.MS_RDONLY, mountOptions)
			if err != nil {
				// If the config subvolume is somehow missing, create an empty one.
				_, snapName, _ := api.GetParentAndSnapshotName(snapVol.name)
				subvolName := fmt.Sprintf("%s-%s", Qcow2ConfigVolumeBase, snapName)

				created, createErr := d.qcow2CreateMissingConfigSubvolume(volDevPath, subvolName)
				if createErr != nil {
					return fmt.Errorf("Failed to create missing config subvolume for LVM snapshot volume: %w", createErr)
				}

				if !created {
					return fmt.Errorf("Failed to mount LVM snapshot volume: %w", err)
				}

				d.logger.Warn("Created missing config subvolume for snapshot", logger.Ctx{"volName": snapVol.name, "subvol": subvolName})

				err = TryMount(volDevPath, mountPath, mountVol.ConfigBlockFilesystem(), mountFlags|unix.MS_RDONLY, mountOptions)
				if err != nil {
					return fmt.Errorf("Failed to mount LVM snapshot volume: %w", err)
				}
			}

			d.logger.Debug("Mounted logical volume snapshot", logger.Ctx{"dev": volPath, "path": mountPath, "options": mountOptions})
		} else {
			// Regenerate filesystem UUID if needed. This is because some filesystems do not allow mounting
			// multiple volumes that share the same UUID. As snapshotting a volume will copy its UUID we need
			// to potentially regenerate the UUID of the snapshot now that we are trying to mount it.
			// This is done at mount time rather than snapshot time for 2 reasons; firstly snapshots need to be
			// as fast as possible, and on some filesystems regenerating the UUID is a slow process, secondly
			// we do not want to modify a snapshot in case it is corrupted for some reason, so at mount time
			// we take another snapshot of the snapshot, regenerate the temporary snapshot's UUID and then
			// mount that.
			// Only thin pools support that. When mounting the snapshot directly, we may
			// make the LV writable for log replay while keeping the mount read-only.
			fsType := snapVol.ConfigBlockFilesystem()
			regenerateFSUUID := d.usesThinpool() && renegerateFilesystemUUIDNeeded(fsType)
			if regenerateFSUUID {
				// Instantiate a new volume to be the temporary writable snapshot.
				tmpVolName := fmt.Sprintf("%s%s", snapVol.name, tmpVolSuffix)
				tmpVol := NewVolume(d, d.name, snapVol.volType, snapVol.contentType, tmpVolName, snapVol.config, snapVol.poolConfig)

				// Create writable snapshot from source snapshot named with a tmpVolSuffix suffix.
				_, err = d.createLogicalVolumeSnapshot(d.config["lvm.vg_name"], snapVol, tmpVol, false, d.usesThinpool())
				if err != nil {
					return fmt.Errorf("Error creating temporary LVM logical volume snapshot: %w", err)
				}

				reverter.Add(func() {
					_ = d.removeLogicalVolume(d.lvmPath(d.config["lvm.vg_name"], tmpVol.volType, tmpVol.contentType, tmpVol.name))
				})

				// We are going to mount the temporary volume instead.
				mountVol = tmpVol
			}

			// Activate volume if needed.
			activated, err := d.activateVolume(mountVol)
			if err != nil {
				return err
			}

			if activated {
				reverter.Add(func() { _, _ = d.deactivateVolume(mountVol) })
			}

			// Get volume path.
			volPath := d.lvmPath(d.config["lvm.vg_name"], mountVol.volType, mountVol.contentType, mountVol.name)

			volDevPath, err := d.lvmDevPath(volPath)
			if err != nil {
				return err
			}

			if fsType == "xfs" {
				// When mounting XFS filesystems temporarily we can use the nouuid option rather than fully
				// regenerating the filesystem UUID.
				idx := strings.Index(mountOptions, "nouuid")
				if idx < 0 {
					mountOptions += ",nouuid"
				}
			} else if regenerateFSUUID {
				d.logger.Debug("Regenerating filesystem UUID", logger.Ctx{"dev": volPath, "fs": fsType})
				err = regenerateFilesystemUUID(fsType, volDevPath)
				if err != nil {
					return err
				}
			}

			// Finally attempt to mount the volume that needs mounting.
			mountFlags |= unix.MS_RDONLY
			mount := func() error {
				return TryMount(volDevPath, mountPath, fsType, mountFlags, mountOptions)
			}

			if regenerateFSUUID {
				err = mount()
			} else {
				err = unix.Mount(volDevPath, mountPath, fsType, mountFlags, mountOptions)
				if err != nil {
					// Log replay may require a writable device even for a read-only mount.
					d.logger.Debug("Retrying mount of LVM snapshot volume while writable", logger.Ctx{"dev": volPath, "err": err})
					err = d.withWritableSnapshot(volPath, mount)
				}
			}

			if err != nil {
				return fmt.Errorf("Failed to mount LVM snapshot volume: %w", err)
			}

			d.logger.Debug("Mounted logical volume snapshot", logger.Ctx{"dev": volPath, "path": mountPath, "options": mountOptions})
		}
	} else if snapVol.contentType == ContentTypeBlock {
		// Activate volume if needed.
		activated, err := d.activateVolume(snapVol)
		if err != nil {
			return err
		}

		if activated {
			reverter.Add(func() { _, _ = d.deactivateVolume(snapVol) })
		}

		// For VMs, mount the filesystem volume.
		if snapVol.IsVMBlock() {
			fsVol := snapVol.NewVMBlockFilesystemVolume()
			err = d.MountVolumeSnapshot(fsVol, op)
			if err != nil {
				return err
			}
		}
	}

	snapVol.MountRefCountIncrement() // From here on it is up to caller to call UnmountVolumeSnapshot() when done.
	reverter.Success()
	return nil
}

// qcow2CreateMissingConfigSubvolume creates an empty subvolume in the btrfs config filesystem if it's missing.
// It returns true if the subvolume was created.
func (d *lvm) qcow2CreateMissingConfigSubvolume(devPath string, subvolName string) (bool, error) {
	tmpMountPath, err := os.MkdirTemp("", "incus_config_")
	if err != nil {
		return false, err
	}

	err = TryMount(devPath, tmpMountPath, "btrfs", 0, "")
	if err != nil {
		_ = os.Remove(tmpMountPath)
		return false, err
	}

	// Only remove the directory once unmounted as it otherwise holds the config filesystem.
	defer func() {
		err := TryUnmount(tmpMountPath, 0)
		if err != nil {
			d.logger.Warn("Failed unmounting temporary config filesystem mount", logger.Ctx{"path": tmpMountPath, "err": err})
			return
		}

		_ = os.Remove(tmpMountPath)
	}()

	path := filepath.Join(tmpMountPath, subvolName)

	// Nothing to do if the subvolume already exists.
	if util.PathExists(path) {
		return false, nil
	}

	_, err = subprocess.RunCommand("btrfs", "subvolume", "create", path)
	if err != nil {
		return false, err
	}

	_, err = subprocess.RunCommand("btrfs", "filesystem", "sync", tmpMountPath)
	if err != nil {
		return false, err
	}

	return true, nil
}

// UnmountVolumeSnapshot removes the read-only mount placed on top of a snapshot.
// If a temporary snapshot volume exists then it will attempt to remove it.
func (d *lvm) UnmountVolumeSnapshot(snapVol Volume, op *operations.Operation) (bool, error) {
	unlock, err := snapVol.MountLock()
	if err != nil {
		return false, err
	}

	defer unlock()

	ourUnmount := false
	mountPath := snapVol.MountPath()

	refCount := snapVol.MountRefCountDecrement()

	// Check if already mounted.
	if snapVol.contentType == ContentTypeFS && linux.IsMountPoint(mountPath) {
		if refCount > 0 {
			d.logger.Debug("Skipping unmount as in use", logger.Ctx{"volName": snapVol.name, "refCount": refCount})
			return false, ErrInUse
		}

		err = TryUnmount(mountPath, 0)
		if err != nil {
			return false, fmt.Errorf("Failed to unmount LVM snapshot volume: %w", err)
		}

		d.logger.Debug("Unmounted logical volume snapshot", logger.Ctx{"path": mountPath})

		// Check if a temporary snapshot exists, and if so remove it. Only thin pools have them.
		if d.usesThinpool() {
			tmpVolName := fmt.Sprintf("%s%s", snapVol.name, tmpVolSuffix)
			tmpVolPath := d.lvmPath(d.config["lvm.vg_name"], snapVol.volType, snapVol.contentType, tmpVolName)
			exists, err := d.logicalVolumeExists(tmpVolPath)
			if err != nil {
				return true, fmt.Errorf("Failed to check existence of temporary LVM snapshot volume %q: %w", tmpVolPath, err)
			}

			if exists {
				err = d.removeLogicalVolume(tmpVolPath)
				if err != nil {
					return true, fmt.Errorf("Failed to remove temporary LVM snapshot volume %q: %w", tmpVolPath, err)
				}
			}
		}

		// We only deactivate filesystem volumes if an unmount was needed to better align with our
		// unmount return value indicator.
		_, err = d.deactivateVolume(snapVol)
		if err != nil {
			return false, err
		}

		ourUnmount = true
	} else if snapVol.contentType == ContentTypeBlock {
		// For VMs, unmount the filesystem volume.
		if snapVol.IsVMBlock() {
			fsVol := snapVol.NewVMBlockFilesystemVolume()
			ourUnmount, err = d.UnmountVolumeSnapshot(fsVol, op)
			if err != nil {
				return false, err
			}
		}

		volPath := d.lvmPath(d.config["lvm.vg_name"], snapVol.volType, snapVol.contentType, snapVol.name)
		volDevPath, err := d.lvmDevPath(volPath)
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return false, err
		}

		if volDevPath != "" {
			if refCount > 0 {
				d.logger.Debug("Skipping unmount as in use", logger.Ctx{"volName": snapVol.name, "refCount": refCount})
				return false, ErrInUse
			}

			_, err = d.deactivateVolume(snapVol)
			if err != nil {
				return false, err
			}

			ourUnmount = true
		}
	}

	return ourUnmount, nil
}

// VolumeSnapshots returns a list of snapshots for the volume (in no particular order).
func (d *lvm) VolumeSnapshots(vol Volume, op *operations.Operation) ([]string, error) {
	// We use the volume list rather than inspecting the logical volumes themselves because the origin
	// property of an LVM snapshot can be removed/changed when restoring snapshots, such that they are no
	// marked as origin of the parent volume. Instead we use prefix matching on the volume names to find the
	// snapshot volumes.
	cmd := exec.Command("lvs", "-qq", "--noheadings", "-o", "lv_name", d.config["lvm.vg_name"])
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, err
	}

	stderr, err := cmd.StderrPipe()
	if err != nil {
		return nil, err
	}

	err = cmd.Start()
	if err != nil {
		return nil, err
	}

	snapshots := []string{}
	scanner := bufio.NewScanner(stdout)
	for scanner.Scan() {
		snapName := d.parseLogicalVolumeSnapshot(vol, strings.TrimSpace(scanner.Text()))
		if snapName == "" {
			continue // Skip logical volumes that are not recognised as a snapshot of our parent vol.
		}

		snapshots = append(snapshots, snapName)
	}

	errMsg, err := io.ReadAll(stderr)
	if err != nil {
		return nil, err
	}

	err = cmd.Wait()
	if err != nil {
		return nil, fmt.Errorf("Failed to get snapshot list for volume %q: %v: %w", vol.name, strings.TrimSpace(string(errMsg)), err)
	}

	return snapshots, nil
}

// RestoreVolume restores a volume from a snapshot.
func (d *lvm) RestoreVolume(vol Volume, snapshotName string, op *operations.Operation) error {
	// Instantiate snapshot volume from snapshot name.
	snapVol, err := vol.NewSnapshot(snapshotName)
	if err != nil {
		return err
	}

	reverter := revert.New()
	defer reverter.Fail()

	// If the pool uses thinpools, then the process for restoring a snapshot is as follows:
	// 1. Rename the original volume to a temporary name (so we can revert later if needed).
	// 2. Create a writable snapshot with the original name from the snapshot being restored.
	// 3. Delete the renamed original volume.
	// For VMs both the block and filesystem volumes go through steps 1 and 2 before any original is deleted.
	if d.usesThinpool() {
		vols := []Volume{vol}
		if vol.IsVMBlock() {
			vols = append(vols, vol.NewVMBlockFilesystemVolume())
		}

		// Check that every snapshot volume exists before touching the original volumes.
		for _, v := range vols {
			snapVolPath := d.lvmPath(d.config["lvm.vg_name"], v.volType, v.contentType, snapVol.name)
			exists, err := d.logicalVolumeExists(snapVolPath)
			if err != nil {
				return err
			}

			if !exists {
				return fmt.Errorf("Snapshot LVM logical volume %q not found", snapVolPath)
			}
		}

		tmpVolPaths := []string{}
		for _, v := range vols {
			_, err = d.UnmountVolume(v, false, op)
			if err != nil {
				return fmt.Errorf("Error unmounting LVM logical volume: %w", err)
			}

			originalVolPath := d.lvmPath(d.config["lvm.vg_name"], v.volType, v.contentType, v.name)
			tmpVolPath := d.lvmPath(d.config["lvm.vg_name"], v.volType, v.contentType, fmt.Sprintf("%s%s", v.name, tmpVolSuffix))

			// Rename original logical volume to temporary new name so we can revert if needed.
			err = d.renameLogicalVolume(originalVolPath, tmpVolPath)
			if err != nil {
				return fmt.Errorf("Error temporarily renaming original LVM logical volume: %w", err)
			}

			reverter.Add(func() {
				// Rename the original volume back to the original name.
				_ = d.renameLogicalVolume(tmpVolPath, originalVolPath)
			})

			tmpVolPaths = append(tmpVolPaths, tmpVolPath)

			// Create writable snapshot from source snapshot named as target volume.
			vSnapVol, err := v.NewSnapshot(snapshotName)
			if err != nil {
				return err
			}

			_, err = d.createLogicalVolumeSnapshot(d.config["lvm.vg_name"], vSnapVol, v, false, true)
			if err != nil {
				return fmt.Errorf("Error restoring LVM logical volume snapshot: %w", err)
			}

			reverter.Add(func() {
				_ = d.removeLogicalVolume(originalVolPath)
			})

			// If the volume's filesystem needs to have its UUID regenerated to allow mount then do so now.
			if v.contentType == ContentTypeFS && renegerateFilesystemUUIDNeeded(v.ConfigBlockFilesystem()) {
				_, err = d.activateVolume(v)
				if err != nil {
					return err
				}

				d.logger.Debug("Regenerating filesystem UUID", logger.Ctx{"dev": originalVolPath, "fs": v.ConfigBlockFilesystem()})

				volDevPath, err := d.lvmDevPath(originalVolPath)
				if err != nil {
					return err
				}

				err = regenerateFilesystemUUID(v.ConfigBlockFilesystem(), volDevPath)
				if err != nil {
					return err
				}
			}
		}

		// The restore is complete, a leftover temporary volume is preferable to reverting from here.
		reverter.Success()

		// Finally remove the original logical volumes.
		for _, tmpVolPath := range tmpVolPaths {
			err = d.removeLogicalVolume(tmpVolPath)
			if err != nil {
				return fmt.Errorf("Error removing original LVM logical volume: %w", err)
			}
		}

		return nil
	}

	// If the pool uses classic logical volumes, then the process for restoring a snapshot is as follows:
	// 1. Ensure snapshot volumes have sufficient CoW capacity to allow restoration.
	// 2. Mount source and target.
	// 3. Copy (rsync or dd) source to target.
	// 4. Unmount source and target.

	// Ensure that the snapshot volumes have sufficient CoW capacity to allow restoration.
	// In the past we set snapshot sizes by specifying the same size as the origin volume. Unfortunately due to
	// the way that LVM extents work, this means that the snapshot CoW capacity can be just a little bit too
	// small to allow the entire snapshot to be restored to the origin. If this happens then we can end up
	// invalidating the snapshot meaning it cannot be used anymore!
	// Nowadays we use the "100%ORIGIN" size when creating snapshots, which lets LVM figure out what the number
	// of extents is required to restore the whole snapshot, but we need to support resizing older snapshots
	// taken before this change. So we use lvresize here to grow the snapshot volume to the size of the origin.
	// The use of "+100%ORIGIN" here rather than just "100%ORIGIN" like we use when taking new snapshots, is
	// rather counter intuitive. However there seems to be a bug in lvresize/lvextend so that when specifying
	// "100%ORIGIN", it fails to extend sufficiently, saying that the number of extents in the snapshot matches
	// that of the origin (which they do). However if we take take that at face value then the restore will
	// end up invalidating the snapshot. Instead if we specify a much larger value (such as adding 100% of
	// the origin to the snapshot size) then LVM is able to extend the snapshot a little bit more, and LVM
	// limits the new size to the maximum CoW size that the snapshot can be (which happens to be the same size
	// as newer snapshots are taken at using the "100%ORIGIN" size). Confusing isn't it.
	if snapVol.IsVMBlock() || snapVol.contentType == ContentTypeFS {
		snapLVPath := d.lvmPath(d.config["lvm.vg_name"], snapVol.volType, ContentTypeFS, snapVol.name)
		needsGrow, err := d.snapshotNeedsCoWGrow(snapLVPath)
		if err != nil {
			return err
		}

		// Only resize when needed as newer LVM fails to grow snapshots already at full CoW capacity.
		if needsGrow {
			_, err = lvmTryRunCommand("lvresize", "-l", "+100%ORIGIN", "-f", snapLVPath)
			if err != nil {
				return err
			}
		}
	}

	if snapVol.IsVMBlock() || (snapVol.contentType == ContentTypeBlock && snapVol.volType == VolumeTypeCustom) {
		snapLVPath := d.lvmPath(d.config["lvm.vg_name"], snapVol.volType, ContentTypeBlock, snapVol.name)
		needsGrow, err := d.snapshotNeedsCoWGrow(snapLVPath)
		if err != nil {
			return err
		}

		// Only resize when needed as newer LVM fails to grow snapshots already at full CoW capacity.
		if needsGrow {
			_, err = lvmTryRunCommand("lvresize", "-l", "+100%ORIGIN", "-f", snapLVPath)
			if err != nil {
				return err
			}
		}
	}

	// Mount source and target, copy, then unmount.
	err = vol.MountTask(func(mountPath string, op *operations.Operation) error {
		// Copy source to destination (mounting each volume if needed).
		err = snapVol.MountTask(func(srcMountPath string, op *operations.Operation) error {
			if snapVol.IsVMBlock() || snapVol.contentType == ContentTypeFS {
				bwlimit := d.config["rsync.bwlimit"]
				d.Logger().Debug("Copying filesystem volume", logger.Ctx{"sourcePath": srcMountPath, "targetPath": mountPath, "bwlimit": bwlimit})
				_, err := rsync.LocalCopy(srcMountPath, mountPath, bwlimit, true)
				if err != nil {
					return err
				}
			}

			if snapVol.IsVMBlock() || (snapVol.contentType == ContentTypeBlock && snapVol.volType == VolumeTypeCustom) {
				srcDevPath, err := d.GetVolumeDiskPath(snapVol)
				if err != nil {
					return err
				}

				targetDevPath, err := d.GetVolumeDiskPath(vol)
				if err != nil {
					return err
				}

				d.Logger().Debug("Copying block volume", logger.Ctx{"srcDevPath": srcDevPath, "targetPath": targetDevPath})
				// The target holds data, so zeroes must be written too.
				err = copyDevice(srcDevPath, targetDevPath, false)
				if err != nil {
					return err
				}
			}

			return nil
		}, op)
		if err != nil {
			return err
		}

		// Run EnsureMountPath after mounting and syncing to ensure the mounted directory has the
		// correct permissions set.
		err = vol.EnsureMountPath(false)
		if err != nil {
			return err
		}

		return nil
	}, op)
	if err != nil {
		return fmt.Errorf("Error restoring LVM logical volume snapshot: %w", err)
	}

	reverter.Success()
	return nil
}

// RenameVolumeSnapshot renames a volume snapshot.
func (d *lvm) RenameVolumeSnapshot(snapVol Volume, newSnapshotName string, op *operations.Operation) error {
	volPath := d.lvmPath(d.config["lvm.vg_name"], snapVol.volType, snapVol.contentType, snapVol.name)

	parentName, _, _ := api.GetParentAndSnapshotName(snapVol.name)
	newSnapVolName := GetSnapshotVolumeName(parentName, newSnapshotName)
	newVolPath := d.lvmPath(d.config["lvm.vg_name"], snapVol.volType, snapVol.contentType, newSnapVolName)

	wasActive, err := d.lvActive(snapVol)
	if err != nil {
		return err
	}

	_, err = d.acquireExclusive(snapVol)
	if err != nil {
		return err
	}

	// The lock is released under whichever name the volume ends up with.
	lockedVol := snapVol
	defer func() { d.restoreActivation(lockedVol, wasActive) }()

	reverter := revert.New()
	defer reverter.Fail()

	err = d.renameLogicalVolume(volPath, newVolPath)
	if err != nil {
		return fmt.Errorf("Error renaming LVM logical volume: %w", err)
	}

	lockedVol = NewVolume(d, d.name, snapVol.volType, snapVol.contentType, newSnapVolName, snapVol.config, snapVol.poolConfig)
	reverter.Add(func() {
		_ = d.renameLogicalVolume(newVolPath, volPath)
		lockedVol = snapVol
	})

	oldPath := snapVol.MountPath()
	newPath := GetVolumeMountPath(d.name, snapVol.volType, newSnapVolName)

	if util.PathExists(oldPath) {
		err = os.Rename(oldPath, newPath)
		if err != nil {
			return fmt.Errorf("Error renaming snapshot mount path from %q to %q: %w", oldPath, newPath, err)
		}

		reverter.Add(func() { _ = os.Rename(newPath, oldPath) })
	}

	// For VMs, also rename the snapshot filesystem volume (qcow2 snapshots have none, their config is a subvolume of the parent's).
	if snapVol.IsVMBlock() {
		fsVol := snapVol.NewVMBlockFilesystemVolume()
		fsVolExists, err := d.logicalVolumeExists(d.lvmPath(d.config["lvm.vg_name"], fsVol.volType, fsVol.contentType, fsVol.name))
		if err != nil {
			return err
		}

		if fsVolExists {
			err = d.RenameVolumeSnapshot(fsVol, newSnapshotName, op)
			if err != nil {
				return err
			}
		}
	}

	reverter.Success()
	return nil
}

// GetQcow2BackingFilePath generates the backing file path for the specified volume.
func (d *lvm) GetQcow2BackingFilePath(vol Volume) (string, error) {
	pathName := d.lvmPath(d.config["lvm.vg_name"], vol.volType, vol.contentType, vol.name)
	return filepath.Join("/dev", pathName), nil
}

// AcquireVolumeExclusive locks a volume exclusively until the returned function restores its normal mode.
func (d *lvm) AcquireVolumeExclusive(vol Volume) (func(), error) {
	return d.acquireExclusive(vol)
}

// Qcow2DeletionCleanup performs post block-commit cleanup of qcow2 snapshot artifacts.
func (d *lvm) Qcow2DeletionCleanup(snapVol Volume, childName string) error {
	vgName := d.config["lvm.vg_name"]
	childVolPath := d.lvmPath(vgName, snapVol.volType, snapVol.contentType, childName)
	snapVolPath := d.lvmPath(vgName, snapVol.volType, snapVol.contentType, snapVol.name)
	tmpVolPath := d.qcow2TemporaryPath(snapVol, childName)
	childVol := NewVolume(d, d.name, snapVol.volType, snapVol.contentType, childName, snapVol.config, snapVol.poolConfig)

	// The snapshot rollback hooks discard the returned error, so failures are logged here.
	logFailure := func(stage string, err error) {
		d.logger.Warn("Failed qcow2 snapshot cleanup", logger.Ctx{"stage": stage, "snapshot": snapVolPath, "child": childVolPath, "err": err})
	}

	// Activate volume if needed.
	activated, err := d.activateVolume(childVol)
	if err != nil {
		logFailure("activate child", err)
		return err
	}

	defer func() {
		// Deactivate volume if was not active before operation.
		if activated {
			_, _ = d.deactivateVolume(childVol)
		}
	}()

	_, err = d.acquireExclusive(snapVol)
	if err != nil {
		// A snapshot creation rollback finds the snapshot already renamed back by its nested deletion.
		if !d.isLVMNotFoundExitError(err) {
			logFailure("lock snapshot", err)
		}

		return err
	}

	// The merged volume's lock is released under whichever name it ends up with.
	mergedVol := snapVol
	defer func() { d.releaseExclusive(mergedVol) }()

	_, err = d.acquireExclusive(childVol)
	if err != nil {
		logFailure("lock child", err)
		return err
	}

	// The old child's lock is released where it is, or dropped by deactivating it under its temporary name.
	childVolAt := childVolPath
	defer func() {
		switch childVolAt {
		case childVolPath:
			d.releaseExclusive(childVol)
		case tmpVolPath:
			_, err := lvmTryRunCommand("lvchange", "--activate", "n", "--ignoreactivationskip", tmpVolPath)
			if err != nil {
				d.logger.Warn("Failed deactivating replaced LVM logical volume", logger.Ctx{"dev": tmpVolPath, "err": err})
			}
		}
	}()

	// Move the old child aside first, so that it can be put back if the merged volume can't take its name.
	err = d.qcow2MoveAside(childVolPath, tmpVolPath)
	if err != nil {
		logFailure("move child aside", err)
		return fmt.Errorf("Failed moving LVM logical volume %q aside: %w", childVolPath, err)
	}

	childVolAt = tmpVolPath

	err = d.renameLogicalVolume(snapVolPath, childVolPath)
	if err != nil {
		err = fmt.Errorf("Failed renaming LVM logical volume %q to %q: %w", snapVolPath, childVolPath, err)

		// After a live commit a running guest writes to the merged volume, so an old head is only put back when it's closed.
		putBack := childVol.IsSnapshot()
		failCtx := logger.Ctx{"snapshot": snapVolPath, "child": childVolPath, "replaced": tmpVolPath, "err": err}
		if !putBack {
			open, openErr := d.logicalVolumeOpen(snapVolPath)
			if openErr != nil {
				failCtx["openErr"] = openErr
			}

			putBack = openErr == nil && !open
		}

		if putBack {
			putBackErr := d.renameLogicalVolume(tmpVolPath, childVolPath)
			if putBackErr == nil {
				childVolAt = childVolPath
				d.logger.Warn("Put back qcow2 child LVM logical volume after failed rename", logger.Ctx{"snapshot": snapVolPath, "child": childVolPath, "replaced": tmpVolPath, "err": err})
				return err
			}

			failCtx["putBackErr"] = putBackErr
		}

		d.logger.Error("Failed replacing qcow2 child LVM logical volume, its data is in the snapshot: rename the snapshot to the child, remove the replaced volume and retry the snapshot deletion", failCtx)
		return err
	}

	mergedVol = childVol

	err = d.removeLogicalVolume(tmpVolPath)
	if err != nil {
		d.logger.Warn("Failed removing replaced LVM logical volume", logger.Ctx{"dev": tmpVolPath, "err": err})
		return nil
	}

	childVolAt = ""

	return nil
}

// Qcow2CommitHead runs a live commit into a snapshot, which then takes the name of the volume it replaces (the head or the next snapshot).
// The commit moves that volume aside with all data copied and before it switches: its name is right for as long as the copy takes, whatever happens to the daemon or the host, and never refers to an outdated image.
func (d *lvm) Qcow2CommitHead(snapVol Volume, headName string, commit func(moveAside func() error) error) error {
	vgName := d.config["lvm.vg_name"]
	headVolPath := d.lvmPath(vgName, snapVol.volType, snapVol.contentType, headName)
	snapVolPath := d.lvmPath(vgName, snapVol.volType, snapVol.contentType, snapVol.name)
	tmpVolPath := d.qcow2TemporaryPath(snapVol, headName)
	headVol := NewVolume(d, d.name, snapVol.volType, snapVol.contentType, headName, snapVol.config, snapVol.poolConfig)

	// The snapshot rollback hooks discard the returned error, so failures are logged here.
	logFailure := func(stage string, err error) {
		d.logger.Warn("Failed qcow2 live commit", logger.Ctx{"stage": stage, "snapshot": snapVolPath, "head": headVolPath, "err": err})
	}

	// Activate volume if needed.
	activated, err := d.activateVolume(headVol)
	if err != nil {
		logFailure("activate head", err)
		return err
	}

	defer func() {
		// Deactivate volume if was not active before operation.
		if activated {
			_, _ = d.deactivateVolume(headVol)
		}
	}()

	_, err = d.acquireExclusive(snapVol)
	if err != nil {
		logFailure("lock snapshot", err)
		return err
	}

	// The snapshot's lock is released under whichever name it ends up with.
	mergedVol := snapVol
	defer func() { d.releaseExclusive(mergedVol) }()

	_, err = d.acquireExclusive(headVol)
	if err != nil {
		logFailure("lock head", err)
		return err
	}

	// The head's lock is released where it is, or dropped by deactivating the replaced head under its temporary name.
	headVolAt := headVolPath
	defer func() {
		switch headVolAt {
		case headVolPath:
			d.releaseExclusive(headVol)
		case tmpVolPath:
			_, err := lvmTryRunCommand("lvchange", "--activate", "n", "--ignoreactivationskip", tmpVolPath)
			if err != nil {
				d.logger.Warn("Failed deactivating replaced LVM logical volume", logger.Ctx{"dev": tmpVolPath, "err": err})
			}
		}
	}()

	// A leftover in the way has to go before anything is merged.
	_, err = d.qcow2RemoveLeftover(tmpVolPath)
	if err != nil {
		logFailure("remove leftover", err)
		return err
	}

	moveAside := func() error {
		if headVolAt == tmpVolPath {
			return nil
		}

		err := d.renameLogicalVolume(headVolPath, tmpVolPath)
		if err != nil {
			logFailure("move head aside", err)
			return fmt.Errorf("Failed moving LVM logical volume %q aside: %w", headVolPath, err)
		}

		headVolAt = tmpVolPath

		return nil
	}

	err = commit(moveAside)
	if err == nil {
		err = moveAside()
	}

	if err != nil {
		if headVolAt == headVolPath {
			return err
		}

		// A failed commit leaves the guest on the old head, so it goes back under its name.
		putBackErr := d.renameLogicalVolume(tmpVolPath, headVolPath)
		if putBackErr != nil {
			headVolAt = ""
			d.logger.Error("Failed putting back qcow2 head LVM logical volume after a failed commit: rename the replaced volume to the head", logger.Ctx{"head": headVolPath, "replaced": tmpVolPath, "err": err, "putBackErr": putBackErr})
			return err
		}

		headVolAt = headVolPath

		return err
	}

	err = d.renameLogicalVolume(snapVolPath, headVolPath)
	if err != nil {
		err = fmt.Errorf("Failed renaming LVM logical volume %q to %q: %w", snapVolPath, headVolPath, err)

		// The old child stays aside: put back, a running retry would commit the wrong layer of the shortened chain.
		if headVol.IsSnapshot() {
			d.logger.Error("Failed replacing qcow2 child LVM logical volume after a live commit, its data is in the snapshot: rename the snapshot to the child, remove the replaced volume and retry the snapshot deletion", logger.Ctx{"snapshot": snapVolPath, "child": headVolPath, "replaced": tmpVolPath, "err": err})
			return err
		}

		d.logger.Error("Failed replacing qcow2 head LVM logical volume after a live commit, the instance runs on the snapshot: rename the snapshot to the head, remove the replaced volume and retry the snapshot deletion", logger.Ctx{"snapshot": snapVolPath, "head": headVolPath, "replaced": tmpVolPath, "err": err})
		return err
	}

	mergedVol = headVol

	err = d.removeLogicalVolume(tmpVolPath)
	if err != nil {
		d.logger.Warn("Failed removing replaced LVM logical volume", logger.Ctx{"dev": tmpVolPath, "err": err})
		return nil
	}

	headVolAt = ""

	return nil
}

// qcow2TemporaryPath returns where a qcow2 volume is moved aside: as long as its own name, so any volume fits, and lacking a volume type prefix, so listings skip it.
func (d *lvm) qcow2TemporaryPath(vol Volume, name string) string {
	return fmt.Sprintf("%s/%s", d.config["lvm.vg_name"], strings.Replace(d.lvmFullVolumeName(vol.volType, vol.contentType, name), "_", ".", 1))
}

// qcow2NewHeadPath returns where the new head of a qcow2 disk is prepared. Like the temporary path it's skipped by listings, but never holds data that could be needed.
func (d *lvm) qcow2NewHeadPath(vol Volume) string {
	return fmt.Sprintf("%s/%s", d.config["lvm.vg_name"], strings.Replace(d.lvmFullVolumeName(vol.volType, vol.contentType, vol.name), "_", "+", 1))
}

// qcow2PrepareHead creates the new head of a disk, which is backed by the snapshot the disk's volume is about to become, and returns its temporary path.
func (d *lvm) qcow2PrepareHead(vol Volume, snapVol Volume) (string, error) {
	volDevPath, err := d.lvmDevPath(d.lvmPath(d.config["lvm.vg_name"], vol.volType, vol.contentType, vol.name))
	if err != nil {
		return "", err
	}

	imgInfo, err := Qcow2Info(volDevPath)
	if err != nil {
		return "", err
	}

	if imgInfo.Format != BlockVolumeTypeQcow2 {
		return "", fmt.Errorf("Volume %q holds no qcow2 image", vol.name)
	}

	// The disk is in place, so a new head already there was left by a creation that ended before its renames.
	newVolPath := d.qcow2NewHeadPath(vol)
	_, err = d.qcow2RemoveLeftover(newVolPath)
	if err != nil {
		return "", err
	}

	reverter := revert.New()
	defer reverter.Fail()

	err = d.createNamedLogicalVolume(d.config["lvm.vg_name"], d.thinpoolName(), filepath.Base(newVolPath), vol, d.usesThinpool())
	if err != nil {
		return "", fmt.Errorf("Error creating LVM logical volume: %w", err)
	}

	reverter.Add(func() { _ = d.removeLogicalVolume(newVolPath) })

	newVolDevPath, err := d.lvmDevPath(newVolPath)
	if err != nil {
		return "", err
	}

	snapVolDevPath, err := d.GetQcow2BackingFilePath(snapVol)
	if err != nil {
		return "", err
	}

	err = Qcow2CreateOverlay(newVolDevPath, snapVolDevPath, int64(imgInfo.VirtualSize))
	if err != nil {
		return "", err
	}

	reverter.Success()
	return newVolPath, nil
}

// qcow2FinishSnapshot gives a disk that has no volume the new head left by a snapshot creation that ended between its renames, and returns whether it did. The disk's mount lock must be held.
func (d *lvm) qcow2FinishSnapshot(vol Volume) (bool, error) {
	// A disk moved aside by a snapshot deletion has another repair.
	volPath := d.lvmPath(d.config["lvm.vg_name"], vol.volType, vol.contentType, vol.name)
	for _, path := range []string{volPath, d.qcow2TemporaryPath(vol, vol.name)} {
		exists, err := d.logicalVolumeExists(path)
		if err != nil || exists {
			return false, err
		}
	}

	newVolPath := d.qcow2NewHeadPath(vol)
	exists, err := d.logicalVolumeExists(newVolPath)
	if err != nil || !exists {
		return false, err
	}

	err = d.renameLogicalVolume(newVolPath, volPath)
	if err != nil {
		return false, fmt.Errorf("Failed renaming LVM logical volume %q to %q: %w", newVolPath, volPath, err)
	}

	d.logger.Warn("Finished an interrupted qcow2 snapshot creation", logger.Ctx{"dev": volPath, "new": newVolPath})

	return true, nil
}

// qcow2MoveAside renames a qcow2 volume to its temporary name, removing a leftover there, which only ever holds a replaced image.
func (d *lvm) qcow2MoveAside(volPath string, tmpVolPath string) error {
	renameErr := d.renameLogicalVolume(volPath, tmpVolPath)
	if renameErr == nil {
		return nil
	}

	removed, err := d.qcow2RemoveLeftover(tmpVolPath)
	if err != nil {
		return err
	}

	if !removed {
		return renameErr
	}

	return d.renameLogicalVolume(volPath, tmpVolPath)
}

// Qcow2RepairMovedAside puts back a qcow2 volume left under its temporary name, or lets the merged snapshot take its name if decide says so.
func (d *lvm) Qcow2RepairMovedAside(vol Volume, decide func() (mergedName string, finish bool, err error)) (bool, error) {
	vgName := d.config["lvm.vg_name"]
	volPath := d.lvmPath(vgName, vol.volType, vol.contentType, vol.name)
	tmpVolPath := d.qcow2TemporaryPath(vol, vol.name)

	exists, err := d.logicalVolumeExists(tmpVolPath)
	if err != nil {
		return false, err
	}

	if !exists {
		return false, nil
	}

	mergedName, finish, err := decide()
	if err != nil && mergedName == "" {
		return false, fmt.Errorf("Kept LVM logical volume %q: %w", tmpVolPath, err)
	}

	mergedVolPath := d.lvmPath(vgName, vol.volType, vol.contentType, mergedName)
	if err != nil {
		return false, fmt.Errorf("Kept LVM logical volumes %q and %q: %w", tmpVolPath, mergedVolPath, err)
	}

	if !finish {
		err = d.renameLogicalVolume(tmpVolPath, volPath)
		if err != nil {
			return false, fmt.Errorf("Failed putting back LVM logical volume %q: %w", tmpVolPath, err)
		}

		d.logger.Warn("Put back qcow2 LVM logical volume left aside by an interrupted snapshot deletion", logger.Ctx{"dev": volPath, "replaced": tmpVolPath})
		return true, nil
	}

	// An active volume is only renamed under its exclusive lock, which a deletion that failed without a crash gave back.
	mergedVol := NewVolume(d, d.name, vol.volType, vol.contentType, mergedName, vol.config, vol.poolConfig)
	_, err = d.acquireExclusive(mergedVol)
	if err != nil {
		return false, err
	}

	err = d.renameLogicalVolume(mergedVolPath, volPath)
	if err != nil {
		d.releaseExclusive(mergedVol)
		return false, fmt.Errorf("Failed renaming LVM logical volume %q to %q: %w", mergedVolPath, volPath, err)
	}

	d.logger.Warn("Gave the merged qcow2 LVM logical volume the name an interrupted snapshot deletion left missing", logger.Ctx{"dev": volPath, "merged": mergedVolPath, "replaced": tmpVolPath})
	d.Qcow2CleanupReplaced(vol)

	return true, nil
}

// Qcow2CleanupReplaced gives a qcow2 volume that took another one's name in an interrupted snapshot deletion its normal lock and removes the other one, left under its temporary name.
func (d *lvm) Qcow2CleanupReplaced(vol Volume) {
	tmpVolPath := d.qcow2TemporaryPath(vol, vol.name)

	// As long as nothing has taken the name, the replaced volume may hold the only copy of its data.
	exists, err := d.HasVolume(vol)
	if err != nil {
		d.logger.Warn("Failed checking merged LVM logical volume", logger.Ctx{"volName": vol.name, "err": err})
		return
	}

	if !exists {
		return
	}

	// The interrupted deletion locked the merged volume exclusively, which keeps other members from activating it.
	if d.sharedActivation(vol) {
		active, err := d.lvActive(vol)
		if err != nil {
			d.logger.Warn("Failed checking the lock of merged LVM logical volume", logger.Ctx{"volName": vol.name, "err": err})
		} else if active {
			d.releaseExclusive(vol)
		}
	}

	exists, err = d.logicalVolumeExists(tmpVolPath)
	if err == nil && !exists {
		return
	}

	// It only goes once nothing holds it anymore, the next commit removes a leftover.
	open := false
	if err == nil {
		open, err = d.logicalVolumeOpen(tmpVolPath)

		// Nothing on this member holds an inactive volume, and the lock manager refuses to remove one that is active on another.
		if errors.Is(err, os.ErrNotExist) {
			err = nil
		}
	}

	if err != nil || open {
		d.logger.Warn("Kept replaced LVM logical volume", logger.Ctx{"dev": tmpVolPath, "open": open, "err": err})
		return
	}

	err = d.removeLogicalVolume(tmpVolPath)
	if err != nil {
		d.logger.Warn("Failed removing replaced LVM logical volume", logger.Ctx{"dev": tmpVolPath, "err": err})
	}
}

// qcow2RemoveLeftover removes the volume an earlier deletion or creation left under a temporary name, and returns whether there was one.
func (d *lvm) qcow2RemoveLeftover(tmpVolPath string) (bool, error) {
	exists, err := d.logicalVolumeExists(tmpVolPath)
	if err != nil {
		return false, fmt.Errorf("Failed checking leftover LVM logical volume %q: %w", tmpVolPath, err)
	}

	if !exists {
		return false, nil
	}

	err = d.removeLogicalVolume(tmpVolPath)
	if err != nil {
		return false, fmt.Errorf("Failed removing leftover LVM logical volume %q: %w", tmpVolPath, err)
	}

	d.logger.Warn("Removed leftover LVM logical volume", logger.Ctx{"dev": tmpVolPath})

	return true, nil
}

// IsImageCloneSourceReady checks if the image clone source is ready if clustered LVM is used.
func (d *lvm) IsImageCloneSourceReady(vol Volume) (bool, error) {
	// TODO: Further implementation required
	// This will only be hit, if using clustered lvm
	return true, nil
}
