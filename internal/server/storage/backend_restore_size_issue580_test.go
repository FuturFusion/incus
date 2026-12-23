//go:build linux && cgo && !agent

package storage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/db"
	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/storage/drivers"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/units"
)

const (
	issue580Small = 10 * issue53GiB // Virtual size of the snapshot's image.
	issue580Large = 14 * issue53GiB // Size the disk was grown to after the snapshot.
)

// issue580FakeQemuImg keeps each image's info in a file, a new image takes its virtual size from its backing image.
const issue580FakeQemuImg = `#!/bin/sh
for last; do :; done
case "$1" in
info)
	IFS= read -r info < "$QCOW2_TEST_DIR/${last##*/}.info" || exit 1
	case " $* " in
	*" --backing-chain "*) printf '[%s]\n' "$info" ;;
	*)
		if [ "$ISSUE580_FAIL_NEW_INFO" = "1" ] && [ -s "$QCOW2_TEST_DIR/trace" ]; then
			echo "Inspection failed" >&2
			exit 1
		fi

		printf '%s\n' "$info"
		;;
	esac
	;;
create)
	while [ "$1" != "-b" ]; do shift; done
	IFS= read -r info < "$QCOW2_TEST_DIR/${2##*/}.info" || exit 1
	size="${info##*\"virtual-size\":}"
	printf '{"backing-filename":"%s","format":"qcow2","virtual-size":%s\n' "$2" "$size" > "$QCOW2_TEST_DIR/${last##*/}.info"
	echo "create ${last##*/}" >> "$QCOW2_TEST_DIR/trace"
	;;
resize)
	IFS= read -r info < "$QCOW2_TEST_DIR/${2##*/}.info" || exit 1
	printf '%s"virtual-size":%s}\n' "${info%%\"virtual-size\":*}" "${3%b}" > "$QCOW2_TEST_DIR/${2##*/}.info"
	;;
*)
	echo "unexpected qemu-img $1" >&2
	exit 1
	;;
esac
`

// issue580FakeBtrfs accepts the commands that restore the config filesystem.
const issue580FakeBtrfs = `#!/bin/sh
echo "btrfs $1 $2" >> "$QCOW2_TEST_DIR/trace"
`

// issue580Driver keeps the size of each block volume apart from its image's and refuses to shrink it, as LVM does.
type issue580Driver struct {
	*qcow2ChainDriver

	sizes     map[string]int64
	shrinkErr error
	quotaErr  error // Fails every resize.
}

// MountVolume creates the directory that a real mount would provide.
func (d *issue580Driver) MountVolume(vol drivers.Volume, op *operations.Operation) error {
	return os.MkdirAll(vol.MountPath(), 0o700)
}

// SetVolumeQuota resizes a block volume, refusing a smaller size unless the caller allows it.
func (d *issue580Driver) SetVolumeQuota(vol drivers.Volume, size string, allowUnsafeResize bool, op *operations.Operation) error {
	if vol.ContentType() != drivers.ContentTypeBlock {
		return nil
	}

	if d.quotaErr != nil {
		return d.quotaErr
	}

	sizeBytes, err := units.ParseByteSizeString(size)
	if err != nil {
		return err
	}

	d.trace(fmt.Sprintf("resize %s %d %t", vol.Name(), sizeBytes, allowUnsafeResize))
	if sizeBytes < d.sizes[vol.Name()] {
		if !allowUnsafeResize {
			return fmt.Errorf("Block volumes cannot be shrunk: %w", drivers.ErrCannotBeShrunk)
		}

		if d.shrinkErr != nil {
			return d.shrinkErr
		}
	}

	d.sizes[vol.Name()] = sizeBytes

	return nil
}

// setImage creates a volume's image with its virtual size and backing image.
func (d *issue580Driver) setImage(t *testing.T, name string, size int, backing string) {
	t.Helper()

	// The virtual size comes last for the fake qemu-img.
	info := struct {
		BackingFilename string `json:"backing-filename"`
		Format          string `json:"format"`
		VirtualSize     int    `json:"virtual-size"`
	}{Format: "qcow2", VirtualSize: size}
	if backing != "" {
		info.BackingFilename = filepath.Join(d.dir, backing)
	}

	data, err := json.Marshal(info)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(d.dir, name), nil, 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(d.dir, name+".info"), append(data, '\n'), 0o600))
}

// imageSize returns the virtual size of a volume's image.
func (d *issue580Driver) imageSize(t *testing.T, name string) int {
	t.Helper()

	info, err := drivers.Qcow2Info(filepath.Join(d.dir, name))
	require.NoError(t, err)

	return info.VirtualSize
}

// issue580Instance is a stopped VM or its snapshot.
type issue580Instance struct {
	*dependentRestoreTestInstance
}

// State returns STOPPED.
func (i *issue580Instance) State() string {
	return "STOPPED"
}

// newIssue580Fixture returns a backend whose driver keeps volume and image sizes apart.
func newIssue580Fixture(t *testing.T) (*backend, *issue580Driver) {
	t.Helper()

	t.Setenv("INCUS_DIR", t.TempDir())
	f := newQcow2Fixture(t, []string{"s0"}, map[string]string{"size": "14GiB"})
	d := &issue580Driver{qcow2ChainDriver: f.d, sizes: map[string]int64{}}
	f.b.driver = d

	binDir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(binDir, "qemu-img"), []byte(issue580FakeQemuImg), 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(binDir, "btrfs"), []byte(issue580FakeBtrfs), 0o700))
	t.Setenv("PATH", binDir)

	return f.b, d
}

// TestIssue580RestoreQcow2VM checks that a VM grown after a snapshot accepts the snapshot's size once it's restored.
func TestIssue580RestoreQcow2VM(t *testing.T) {
	wantTrace := []string{
		"create v1",
		"btrfs subvolume delete",
		"btrfs subvolume snapshot",
		"btrfs filesystem sync",
		"resize v1 " + strconv.Itoa(issue580Small) + " true",
	}

	rows := []struct {
		name      string
		later     bool // A later snapshot has to be deleted first.
		shrinkErr error
		failInfo  bool
		wantSize  int64
	}{
		{name: "latest", wantSize: issue580Small},
		{name: "older", later: true, wantSize: issue580Small},
		{name: "shrink-failed", shrinkErr: errors.New("Shrink failed"), wantSize: issue580Large},
		{name: "inspection-failed", failInfo: true, wantSize: issue580Large},
	}

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			b, d := newIssue580Fixture(t)
			d.shrinkErr = row.shrinkErr

			// The recorded sizes differ from the image's, which is the one that counts.
			config := map[string]string{"block.type": drivers.BlockVolumeTypeQcow2, "block.filesystem": "btrfs", "size": "9GiB", "lvmcluster.remove_snapshots": "true"}
			err := b.state.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
				created := time.Unix(1700000000, 0).UTC()
				_, err := tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, "v1", "", db.StoragePoolVolumeTypeVM, b.id, config, db.StoragePoolVolumeContentTypeBlock, created)
				if err != nil {
					return err
				}

				_, err = tx.CreateStorageVolumeSnapshot(ctx, api.ProjectDefaultName, "v1/s0", "", db.StoragePoolVolumeTypeVM, b.id, config, created.Add(time.Hour), time.Time{})
				if err != nil || !row.later {
					return err
				}

				_, err = tx.CreateStorageVolumeSnapshot(ctx, api.ProjectDefaultName, "v1/s1", "", db.StoragePoolVolumeTypeVM, b.id, config, created.Add(2*time.Hour), time.Time{})
				return err
			})
			require.NoError(t, err)

			d.sizes["v1"] = issue580Large
			d.setImage(t, "v1@s0", issue580Small, "")
			d.setImage(t, "v1", issue580Large, "v1@s0")

			devices := deviceConfig.Devices{"root": {"type": "disk", "path": "/", "pool": "qcow2pool", "size": "14GiB"}}
			snapshot := &dependentRestoreTestInstance{name: "v1/s0", snapshot: true, devices: devices}
			current := &issue580Instance{&dependentRestoreTestInstance{name: "v1", snapshots: []instance.Instance{snapshot}, devices: devices}}

			deleted := []restoreConfigDeletion{}
			if row.later {
				d.setImage(t, "v1@s1", issue580Large, "v1@s0")
				d.setImage(t, "v1", issue580Large, "v1@s1")
				later := &restoreConfigSnapshot{dependentRestoreTestInstance: &dependentRestoreTestInstance{name: "v1/s1", snapshot: true, devices: devices}, deleted: &deleted}
				later.onDelete = func() error {
					d.setImage(t, "v1", issue580Large, "v1@s0")
					return nil
				}

				current.snapshots = append(current.snapshots, later)
			}

			trace := wantTrace
			if row.failInfo {
				t.Setenv("ISSUE580_FAIL_NEW_INFO", "1")
				trace = wantTrace[:len(wantTrace)-1]
			}

			require.NoError(t, b.RestoreInstanceSnapshot(current, snapshot, nil))
			t.Setenv("ISSUE580_FAIL_NEW_INFO", "")
			require.Equal(t, issue580Small, d.imageSize(t, "v1"))
			require.Equal(t, row.wantSize, d.sizes["v1"])
			require.Equal(t, trace, d.readTrace(t))
			require.Len(t, deleted, len(current.snapshots)-1)

			// The configuration update asks for the snapshot's size next.
			err = b.SetInstanceQuota(current, "10GiB", "", nil)
			if row.shrinkErr == nil && !row.failInfo {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, drivers.ErrCannotBeShrunk)
			}
		})
	}
}

// A migration can receive into an image smaller than its recorded size.
func TestRefreshQcow2BeforeReceive(t *testing.T) {
	b, d := newIssue580Fixture(t)
	d.sizes["default_vol"] = issue580Large
	d.setImage(t, "default_vol@s0", issue580Small, "")
	d.setImage(t, "default_vol", issue580Small, "default_vol@s0")

	dbVol, err := VolumeDBGet(b, api.ProjectDefaultName, "vol", drivers.VolumeTypeCustom)
	require.NoError(t, err)
	vol := b.GetVolume(drivers.VolumeTypeCustom, drivers.ContentTypeBlock, "default_vol", dbVol.Config)
	finish, err := b.prepareCustomVolumeRefreshSize(api.ProjectDefaultName, "vol", vol, dbVol.Config["size"], "12GiB", true, nil)
	require.NoError(t, err)
	require.Equal(t, issue580Large, d.imageSize(t, "default_vol"))
	require.NoError(t, finish(true))
}

// TestIssue580RestoreQcow2CustomVolume checks that a restore can leave the size of a custom volume to its caller.
func TestIssue580RestoreQcow2CustomVolume(t *testing.T) {
	b, d := newIssue580Fixture(t)
	d.sizes["default_vol"] = issue580Large
	d.setImage(t, "default_vol@s0", issue580Small, "")
	d.setImage(t, "default_vol", issue580Large, "default_vol@s0")

	require.NoError(t, b.RestoreCustomVolume(api.ProjectDefaultName, "vol", "s0", false, nil))
	require.Equal(t, int64(issue580Large), d.sizes["default_vol"])
	require.Equal(t, issue580Small, d.imageSize(t, "default_vol"))
	require.Equal(t, []string{"create default_vol"}, d.readTrace(t))
}

// TestIssue580Qcow2ShrinkError checks that the refusal to shrink an image is recognised as such.
func TestIssue580Qcow2ShrinkError(t *testing.T) {
	b, d := newIssue580Fixture(t)
	d.setImage(t, "v1@s0", issue580Small, "")
	d.setImage(t, "v1", issue580Large, "v1@s0")

	vol := b.GetVolume(drivers.VolumeTypeVM, drivers.ContentTypeBlock, "v1", map[string]string{"block.type": drivers.BlockVolumeTypeQcow2})
	require.ErrorIs(t, b.qcow2Resize(nil, vol, "10GiB", nil), drivers.ErrCannotBeShrunk)
}
