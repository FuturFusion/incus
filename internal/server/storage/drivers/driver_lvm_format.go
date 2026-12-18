package drivers

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/lxc/incus/v7/internal/linux"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/shared/logger"
	"github.com/lxc/incus/v7/shared/revert"
	"github.com/lxc/incus/v7/shared/subprocess"
)

// BlockFormatCheckKey marks a block volume whose content still has to be checked once against its block.type.
// Only the server sets and clears it.
const BlockFormatCheckKey = "volatile.block.format_check"

// ErrBlockFormatMismatch is returned when a block volume's content doesn't match its block.type and the volume
// can't be rewritten now because it's in use.
var ErrBlockFormatMismatch = errors.New("Block volume content doesn't match its block.type")

// Prefixes of the temporary logical volumes used while rewriting a block volume. They match no volume type
// prefix, so the volume listing ignores them.
const (
	lvmFormatNewPrefix = "fmtnew_"
	lvmFormatOldPrefix = "fmtold_"
)

// qcow2Magic is the magic at the start of a qcow2 image.
var qcow2Magic = []byte{'Q', 'F', 'I', 0xfb}

// Incompatible qcow2 feature bits that a standalone image may carry: dirty, compression type and extended L2.
const qcow2AllowedIncompatibleFeatures = uint64(1<<0 | 1<<3 | 1<<4)

// blockContentIsQcow2 returns whether the block device at path starts with the qcow2 magic.
func blockContentIsQcow2(path string) (bool, error) {
	f, err := os.Open(path)
	if err != nil {
		return false, err
	}

	defer func() { _ = f.Close() }()

	magic := make([]byte, len(qcow2Magic))
	_, err = io.ReadFull(f, magic)
	if err != nil {
		return false, err
	}

	return bytes.Equal(magic, qcow2Magic), nil
}

// qcow2StandaloneVirtualSize reads the qcow2 header at the start of path and returns the image's virtual size.
// It fails unless the image is a qcow2 version 2 or 3 image that names neither a backing file nor an external data
// file and carries no unknown or corrupt feature, as the content is tenant controlled.
func qcow2StandaloneVirtualSize(path string) (int64, error) {
	f, err := os.Open(path)
	if err != nil {
		return -1, err
	}

	defer func() { _ = f.Close() }()

	header := make([]byte, 104)
	n, err := io.ReadFull(f, header)
	if err != nil && !errors.Is(err, io.ErrUnexpectedEOF) {
		return -1, err
	}

	if n < 72 || !bytes.Equal(header[0:4], qcow2Magic) {
		return -1, errors.New("Not a qcow2 image")
	}

	version := binary.BigEndian.Uint32(header[4:8])
	if version != 2 && version != 3 {
		return -1, fmt.Errorf("Unsupported qcow2 version %d", version)
	}

	if binary.BigEndian.Uint64(header[8:16]) != 0 || binary.BigEndian.Uint32(header[16:20]) != 0 {
		return -1, errors.New("Image names a backing file")
	}

	clusterBits := binary.BigEndian.Uint32(header[20:24])
	if clusterBits < 9 || clusterBits > 21 {
		return -1, fmt.Errorf("Invalid qcow2 cluster bits %d", clusterBits)
	}

	if binary.BigEndian.Uint32(header[32:36]) != 0 {
		return -1, errors.New("Image is encrypted")
	}

	if version == 3 {
		if n < 104 {
			return -1, errors.New("Truncated qcow2 header")
		}

		features := binary.BigEndian.Uint64(header[72:80])
		if features&^qcow2AllowedIncompatibleFeatures != 0 {
			return -1, fmt.Errorf("Unsupported qcow2 incompatible features %#x", features)
		}

		headerLength := binary.BigEndian.Uint32(header[100:104])
		if headerLength < 104 || uint64(headerLength) > uint64(1)<<clusterBits {
			return -1, fmt.Errorf("Invalid qcow2 header length %d", headerLength)
		}
	}

	virtualSize := binary.BigEndian.Uint64(header[24:32])
	if virtualSize == 0 || virtualSize > uint64(1<<62) {
		return -1, fmt.Errorf("Invalid qcow2 virtual size %d", virtualSize)
	}

	return int64(virtualSize), nil
}

// lvmFormatTempPath returns the VG/LV path of a temporary logical volume used while rewriting lvName.
// A hash keeps the name short, so it's valid whatever the length of lvName.
func lvmFormatTempPath(vgName string, prefix string, lvName string) string {
	hash := sha256.Sum256([]byte(lvName))

	return fmt.Sprintf("%s/%s%s", vgName, prefix, hex.EncodeToString(hash[:])[:24])
}

// setActivation switches the activation of the logical volume at the VG/LV path ("ey", "sy" or "n"). An
// activation is tried once, as it fails while another member holds the logical volume; a deactivation is retried
// while the device is still being flushed.
func (d *lvm) setActivation(lvPath string, activation string) error {
	lvmActivation.Lock()
	defer lvmActivation.Unlock()

	if activation == "n" {
		_, err := subprocess.TryRunCommand("lvchange", "--activate", activation, "--ignoreactivationskip", lvPath)
		return err
	}

	_, err := subprocess.RunCommand("lvchange", "--activate", activation, "--ignoreactivationskip", lvPath)

	return err
}

// releaseActivation deactivates the logical volume at the VG/LV path, reporting a failure through err unless it
// already holds one, so that a check isn't reported done while it still holds the logical volume.
func (d *lvm) releaseActivation(lvPath string, err *error) {
	deactivateErr := d.setActivation(lvPath, "n")
	if deactivateErr != nil && *err == nil {
		*err = fmt.Errorf("Failed deactivating %q after its format check: %w", lvPath, deactivateErr)
	}
}

// RepairBlockFormat checks once that a block volume of a clustered pool holds the format its block.type declares.
// When it doesn't and nothing uses the volume, convert writes the content in the declared format (qcow2 if toQcow2
// is set, raw otherwise) into a new logical volume, which then replaces the original. A volume in use whose content
// doesn't match fails with ErrBlockFormatMismatch and is left untouched.
func (d *lvm) RepairBlockFormat(vol Volume, convert func(srcPath string, dstPath string, toQcow2 bool) error, op *operations.Operation) (retErr error) {
	if !d.clustered || vol.IsSnapshot() || (!vol.IsVMBlock() && !vol.IsCustomBlock()) {
		return nil
	}

	unlock, err := vol.MountLock()
	if err != nil {
		return err
	}

	defer unlock()

	vgName := d.config["lvm.vg_name"]
	lvName := d.lvmFullVolumeName(vol.volType, vol.contentType, vol.name)
	lvPath := fmt.Sprintf("%s/%s", vgName, lvName)
	newPath := lvmFormatTempPath(vgName, lvmFormatNewPrefix, lvName)
	oldPath := lvmFormatTempPath(vgName, lvmFormatOldPrefix, lvName)

	// Only this daemon's own users are counted, so the caller also makes sure no instance runs on the volume.
	quiet := !vol.MountInUse()

	err = d.reconcileBlockFormat(lvPath, newPath, oldPath, quiet)
	if err != nil {
		return err
	}

	wantQcow2 := IsQcow2Block(vol)

	activeHere, err := d.lvActive(vol)
	if err != nil {
		return err
	}

	wasActiveHere := activeHere

	// A VM's volume left active here while its instance doesn't run is deactivated first. That fails while any
	// process still has it open, which leaves the volume to the read-only check.
	if quiet && activeHere && vol.volType == VolumeTypeVM && d.setActivation(lvPath, "n") == nil {
		activeHere = false
	}

	if quiet && !activeHere && d.setActivation(lvPath, "ey") == nil {
		defer d.releaseActivation(lvPath, &retErr)

		devPath, err := d.lvmDevPath(lvPath)
		if err != nil {
			return err
		}

		isQcow2, err := blockContentIsQcow2(devPath)
		if err != nil {
			return fmt.Errorf("Failed reading volume %q: %w", vol.name, err)
		}

		if isQcow2 == wantQcow2 {
			return nil
		}

		return d.rewriteBlockFormat(vol, lvPath, newPath, oldPath, devPath, wantQcow2, convert)
	}

	// The volume is in use, here or on another member: check it without changing it.
	if !activeHere {
		err = d.setActivation(lvPath, "sy")
		if err != nil {
			return fmt.Errorf("Failed activating volume %q to check its format: %w", vol.name, err)
		}

		// An activation found here is given back, as the target of a live move relies on it to start the instance.
		if !wasActiveHere {
			defer d.releaseActivation(lvPath, &retErr)
		}
	}

	devPath, err := d.lvmDevPath(lvPath)
	if err != nil {
		return err
	}

	isQcow2, err := blockContentIsQcow2(devPath)
	if err != nil {
		return fmt.Errorf("Failed reading volume %q: %w", vol.name, err)
	}

	if isQcow2 != wantQcow2 {
		// The target of a live move gives up the activations its receive took, as the move fails here, so the
		// source can take the volumes exclusively again once stopped. A volume still in use fails to deactivate.
		if wasActiveHere && quiet && vol.IsVMBlock() {
			_ = d.setActivation(lvPath, "n")
			_ = d.setActivation(d.lvmPath(vgName, vol.volType, ContentTypeFS, vol.name), "n")
		}

		return fmt.Errorf("Volume %q holds %s data but its block.type is %s, stop every instance using it and start it again to repair it: %w", vol.name, blockFormatName(isQcow2), blockFormatName(wantQcow2), ErrBlockFormatMismatch)
	}

	return nil
}

// blockFormatName returns the block.type value matching a qcow2 flag.
func blockFormatName(qcow2 bool) string {
	if qcow2 {
		return BlockVolumeTypeQcow2
	}

	return BlockVolumeTypeRaw
}

// lvmFormatAction renames the logical volume at from to to, or removes it when to is empty.
type lvmFormatAction struct {
	from string
	to   string
}

// lvmFormatRecovery returns the actions finishing or undoing an interrupted rewrite of the logical volume at lvPath,
// from which of it and its temporary logical volumes exist.
func lvmFormatRecovery(lvPath string, newPath string, oldPath string, hasCurrent bool, hasNew bool, hasOld bool) ([]lvmFormatAction, error) {
	switch {
	case !hasNew && !hasOld:
		// Nothing was interrupted.
		return nil, nil
	case hasCurrent && hasNew && !hasOld:
		// The rewrite didn't finish: the original is still in place.
		return []lvmFormatAction{{from: newPath}}, nil
	case !hasCurrent && hasNew && hasOld:
		// The rewrite finished but its result wasn't put in place yet.
		return []lvmFormatAction{{from: newPath, to: lvPath}, {from: oldPath}}, nil
	case hasCurrent && !hasNew && hasOld:
		// The result is in place, only the original is left to remove.
		return []lvmFormatAction{{from: oldPath}}, nil
	case !hasCurrent && !hasNew && hasOld:
		// The original was moved away but no result exists, put it back.
		return []lvmFormatAction{{from: oldPath, to: lvPath}}, nil
	}

	return nil, fmt.Errorf("Unexpected logical volumes left by a format repair of %q, leaving them untouched", lvPath)
}

// reconcileBlockFormat finishes or undoes a rewrite of the logical volume at lvPath that was interrupted.
func (d *lvm) reconcileBlockFormat(lvPath string, newPath string, oldPath string, quiet bool) error {
	exists := map[string]bool{}
	for _, path := range []string{lvPath, newPath, oldPath} {
		found, err := d.logicalVolumeExists(path)
		if err != nil {
			return err
		}

		exists[path] = found
	}

	actions, err := lvmFormatRecovery(lvPath, newPath, oldPath, exists[lvPath], exists[newPath], exists[oldPath])
	if err != nil || len(actions) == 0 {
		return err
	}

	if !quiet {
		return fmt.Errorf("Interrupted format repair of %q can only be completed while the volume is unused", lvPath)
	}

	// An exclusive activation fails while another member uses the logical volume. One left active here can only
	// come from the interrupted rewrite, as the pending check stops every other user from attaching the volume.
	for _, path := range []string{lvPath, newPath, oldPath} {
		if !exists[path] {
			continue
		}

		err = d.setActivation(path, "ey")
		if err != nil {
			return fmt.Errorf("Failed getting exclusive access to %q to complete its format repair: %w", path, err)
		}

		err = d.setActivation(path, "n")
		if err != nil {
			return err
		}
	}

	for _, action := range actions {
		if action.to == "" {
			err = d.removeLogicalVolume(action.from)
		} else {
			err = d.renameLogicalVolume(action.from, action.to)
		}

		if err != nil {
			return err
		}
	}

	return nil
}

// rewriteBlockFormat writes the content of the logical volume at lvPath in the declared format into a new logical
// volume, then puts that in place of the original. The caller holds the volume exclusively at devPath.
func (d *lvm) rewriteBlockFormat(vol Volume, lvPath string, newPath string, oldPath string, devPath string, toQcow2 bool, convert func(srcPath string, dstPath string, toQcow2 bool) error) error {
	lvSize, err := d.logicalVolumeSize(lvPath)
	if err != nil {
		return err
	}

	// The guest keeps seeing the disk size it sees today, or the volume size where that's larger.
	var contentSize, newSize int64
	if toQcow2 {
		contentSize = lvSize

		newSize, err = Qcow2MeasureFullyAllocated(contentSize)
		if err != nil {
			return err
		}
	} else {
		contentSize, err = qcow2StandaloneVirtualSize(devPath)
		if err != nil {
			return fmt.Errorf("Refusing to rewrite volume %q: %w", vol.name, err)
		}

		// The header is tenant controlled, it must not size the new logical volume. Product written data always
		// fits the logical volume holding it.
		if contentSize > lvSize {
			return fmt.Errorf("Refusing to rewrite volume %q: qcow2 virtual size %d exceeds the volume size %d", vol.name, contentSize, lvSize)
		}

		newSize = lvSize
	}

	newSize = RoundAbove(512, newSize)

	d.logger.Info("Rewriting block volume in its declared format", logger.Ctx{"volName": vol.name, "format": blockFormatName(toQcow2), "size": newSize})

	reverter := revert.New()
	defer reverter.Fail()

	vgName, newName, _ := strings.Cut(newPath, "/")
	args := []string{"--name", newName, "--yes", "--wipesignatures", "y", "--size", fmt.Sprintf("%db", newSize)}

	stripes := vol.ExpandedConfig("lvm.stripes")
	if stripes != "" {
		args = append(args, "--stripes", stripes)

		stripeSize := vol.ExpandedConfig("lvm.stripes.size")
		if stripeSize != "" {
			stripeSizeBytes, err := d.roundedSizeBytesString(stripeSize)
			if err != nil {
				return fmt.Errorf("Invalid volume stripe size %q: %w", stripeSize, err)
			}

			args = append(args, "--stripesize", fmt.Sprintf("%db", stripeSizeBytes))
		}
	}

	args = append(args, vgName)

	_, err = lvmTryRunCommand("lvcreate", args...)
	if err != nil {
		return fmt.Errorf("Failed creating logical volume to rewrite volume %q: %w", vol.name, err)
	}

	reverter.Add(func() { _ = d.removeLogicalVolume(newPath) })

	// Disable auto activation, as for every other logical volume of the pool.
	_, err = subprocess.TryRunCommand("lvchange", "--setactivationskip", "y", newPath)
	if err != nil {
		return fmt.Errorf("Failed to set activation skip on LVM logical volume %q: %w", newPath, err)
	}

	err = d.setActivation(newPath, "ey")
	if err != nil {
		return err
	}

	newDevPath, err := d.lvmDevPath(newPath)
	if err != nil {
		return err
	}

	if toQcow2 {
		err = Qcow2Create(newDevPath, "", contentSize)
		if err != nil {
			return err
		}
	}

	err = convert(devPath, newDevPath, toQcow2)
	if err != nil {
		return fmt.Errorf("Failed rewriting volume %q: %w", vol.name, err)
	}

	// Leave nothing from earlier users of the new logical volume past the end of the disk, up to its allocated size.
	if !toQcow2 {
		newSize, err = d.logicalVolumeSize(newPath)
		if err != nil {
			return err
		}
	}

	if !toQcow2 && newSize > contentSize {
		err = linux.ClearBlock(newDevPath, contentSize)
		if err != nil {
			return err
		}
	}

	err = syncBlockDevice(newDevPath)
	if err != nil {
		return err
	}

	err = d.setActivation(newPath, "n")
	if err != nil {
		return err
	}

	err = d.setActivation(lvPath, "n")
	if err != nil {
		return err
	}

	// Swap the logical volumes; an interruption is completed or undone by reconcileBlockFormat.
	err = d.renameLogicalVolume(lvPath, oldPath)
	if err != nil {
		return err
	}

	err = d.renameLogicalVolume(newPath, lvPath)
	if err != nil {
		_ = d.renameLogicalVolume(oldPath, lvPath)
		return err
	}

	reverter.Success()

	// A failed cleanup keeps the check pending, so the next use completes it.
	err = d.removeLogicalVolume(oldPath)
	if err != nil {
		return fmt.Errorf("Failed removing original logical volume after rewrite: %w", err)
	}

	return nil
}

// syncBlockDevice flushes the writes to the block device at path.
func syncBlockDevice(path string) error {
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return err
	}

	defer func() { _ = f.Close() }()

	return f.Sync()
}
