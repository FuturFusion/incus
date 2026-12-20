package drivers

import (
	"bytes"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/migration"
	"github.com/lxc/incus/v7/internal/rsync"
	localMigration "github.com/lxc/incus/v7/internal/server/migration"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/shared/logger"
)

// issue582DeviceSize is the size of the device holding the ISO, rounded up like a logical volume.
const issue582DeviceSize = 4 * 1024 * 1024

// issue582ISO returns an ISO image ending in zeroes whose size isn't a multiple of the 8KiB volume files are rounded to.
func issue582ISO() []byte {
	return append(bytes.Repeat([]byte("issue582"), 115968), make([]byte, 300*1024)...)
}

// issue582Pad returns data padded with zeroes to size.
func issue582Pad(data []byte, size int) []byte {
	return append(bytes.Clone(data), make([]byte, size-len(data))...)
}

// issue582Driver is a dir driver keeping each volume's data in a device outside of its mount path, like a thick LVM pool.
type issue582Driver struct {
	Driver

	devices string
}

// GetVolumeDiskPath returns the volume's device.
func (d *issue582Driver) GetVolumeDiskPath(vol Volume) (string, error) {
	return filepath.Join(d.devices, vol.name), nil
}

// CreateVolume creates the mount path and an empty device.
func (d *issue582Driver) CreateVolume(vol Volume, filler *VolumeFiller, op *operations.Operation) error {
	err := vol.EnsureMountPath(true)
	if err != nil {
		return err
	}

	return os.WriteFile(filepath.Join(d.devices, vol.name), make([]byte, issue582DeviceSize), 0o600)
}

// DeleteVolume does nothing.
func (d *issue582Driver) DeleteVolume(vol Volume, op *operations.Operation) error {
	return nil
}

// MountVolume does nothing, the data isn't in the mount path.
func (d *issue582Driver) MountVolume(vol Volume, op *operations.Operation) error {
	return nil
}

// UnmountVolume does nothing.
func (d *issue582Driver) UnmountVolume(vol Volume, keepBlockDev bool, op *operations.Operation) (bool, error) {
	return false, nil
}

// issue582Setup prepares the pool's directories and returns the number of rsync calls, which succeed without copying.
func issue582Setup(t *testing.T) *int {
	t.Helper()

	t.Setenv("INCUS_DIR", t.TempDir())

	for _, volType := range []VolumeType{VolumeTypeCustom, VolumeTypeVM} {
		require.NoError(t, os.MkdirAll(filepath.Join(GetPoolMountPath("pool"), string(volType)), 0o711))
	}

	calls := 0
	runWrapper := rsync.RunWrapper
	t.Cleanup(func() { rsync.RunWrapper = runWrapper })

	rsync.RunWrapper = func(cmd *exec.Cmd, source string, destination string) (func(), error) {
		calls++
		*cmd = *exec.Command("true")

		return func() {}, nil
	}

	return &calls
}

// issue582Dir returns a dir driver that skips quotas.
func issue582Dir() *dir {
	d := &dir{}
	d.init(nil, "pool", map[string]string{}, logger.Log, func(VolumeType, string) (int64, error) { return volIDQuotaSkip, nil }, nil)

	return d
}

// TestIssue582CopyVolume checks which volumes a copy within a pool copies by device and which by mount path.
func TestIssue582CopyVolume(t *testing.T) {
	data := issue582Pad(issue582ISO(), issue582DeviceSize)

	tests := []struct {
		name        string
		volType     VolumeType
		contentType ContentType
		noSourceDir bool
		want        []byte
		wantRsync   int
	}{
		{name: "iso", volType: VolumeTypeCustom, contentType: ContentTypeISO, want: data},
		{name: "iso_without_source_directory", volType: VolumeTypeCustom, contentType: ContentTypeISO, noSourceDir: true, want: data},
		{name: "block", volType: VolumeTypeCustom, contentType: ContentTypeBlock, want: data},
		{name: "vm", volType: VolumeTypeVM, contentType: ContentTypeBlock, want: data, wantRsync: 1},
		{name: "filesystem", volType: VolumeTypeCustom, contentType: ContentTypeFS, want: make([]byte, issue582DeviceSize), wantRsync: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			calls := issue582Setup(t)
			d := &issue582Driver{Driver: issue582Dir(), devices: t.TempDir()}
			srcVol := NewVolume(d, "pool", tt.volType, tt.contentType, "source", map[string]string{}, nil)
			vol := NewVolume(d, "pool", tt.volType, tt.contentType, "target", map[string]string{}, nil)

			require.NoError(t, d.CreateVolume(srcVol, nil, nil))
			require.NoError(t, os.WriteFile(filepath.Join(d.devices, "source"), data, 0o600))

			if tt.noSourceDir {
				require.NoError(t, os.Remove(srcVol.MountPath()))
			}

			require.NoError(t, genericVFSCopyVolume(d, nil, vol, srcVol, nil, false, false, nil))

			got, err := os.ReadFile(filepath.Join(d.devices, "target"))
			require.NoError(t, err)
			require.True(t, bytes.Equal(tt.want, got), "Unexpected data on the target device")
			require.Equal(t, tt.wantRsync, *calls)
		})
	}
}

// TestIssue582CopyDirVolume checks that a copy within a dir pool keeps the data and size of an ISO volume.
func TestIssue582CopyDirVolume(t *testing.T) {
	calls := issue582Setup(t)
	d := issue582Dir()
	data := issue582ISO()
	config := map[string]string{"size": "1234944"}
	srcVol := NewVolume(d, "pool", VolumeTypeCustom, ContentTypeISO, "source", config, nil)
	vol := NewVolume(d, "pool", VolumeTypeCustom, ContentTypeISO, "target", config, nil)

	filler := &VolumeFiller{Fill: func(vol Volume, rootBlockPath string, allowUnsafeResize bool, targetIsZero bool, targetFormat string) (int64, error) {
		return int64(len(data)), os.WriteFile(rootBlockPath, data, 0o600)
	}}

	require.NoError(t, d.CreateVolume(srcVol, filler, nil))
	require.NoError(t, d.CreateVolumeFromCopy(vol, srcVol, true, false, nil))

	got, err := os.ReadFile(filepath.Join(vol.MountPath(), genericVolumeDiskFile))
	require.NoError(t, err)
	require.True(t, bytes.Equal(issue582Pad(data, 151*8192), got), "Unexpected data in the target file")
	require.Zero(t, *calls)
}

// TestIssue582ReceiveVolume checks that a received volume file keeps the length of the transferred data.
func TestIssue582ReceiveVolume(t *testing.T) {
	data := issue582ISO()

	tests := []struct {
		name        string
		contentType ContentType
		streamSize  int
		volumeSize  int64
	}{
		{name: "iso_from_file", contentType: ContentTypeISO, streamSize: 151 * 8192},
		{name: "iso_from_device", contentType: ContentTypeISO, streamSize: issue582DeviceSize},
		{name: "iso_with_size", contentType: ContentTypeISO, streamSize: issue582DeviceSize, volumeSize: issue582DeviceSize},
		{name: "block", contentType: ContentTypeBlock, streamSize: issue582DeviceSize, volumeSize: issue582DeviceSize},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			issue582Setup(t)
			d := issue582Dir()
			vol := NewVolume(d, "pool", VolumeTypeCustom, tt.contentType, "target", map[string]string{"size": "1234944"}, nil)
			stream := issue582Pad(data, tt.streamSize)

			conn := struct {
				io.ReadCloser
				io.Writer
			}{io.NopCloser(bytes.NewReader(stream)), io.Discard}

			args := localMigration.VolumeTargetArgs{
				MigrationType: localMigration.Type{FSType: migration.MigrationFSType_BLOCK_AND_RSYNC},
				VolumeSize:    tt.volumeSize,
			}

			require.NoError(t, d.CreateVolumeFromMigration(vol, conn, args, nil, nil))

			got, err := os.ReadFile(filepath.Join(vol.MountPath(), genericVolumeDiskFile))
			require.NoError(t, err)
			require.Equal(t, len(stream), len(got))
			require.True(t, bytes.Equal(stream, got), "Unexpected data in the target file")
			require.Equal(t, "1234944", vol.config["size"])
		})
	}
}

// TestIssue582CephMigrationTypes checks the transfer type negotiated with a ceph pool.
func TestIssue582CephMigrationTypes(t *testing.T) {
	tests := []struct {
		name        string
		source      Driver
		target      Driver
		contentType ContentType
		want        migration.MigrationFSType
	}{
		{name: "iso_to_ceph", source: &dir{}, target: &ceph{}, contentType: ContentTypeISO, want: migration.MigrationFSType_BLOCK_AND_RSYNC},
		{name: "iso_from_ceph", source: &ceph{}, target: &dir{}, contentType: ContentTypeISO, want: migration.MigrationFSType_BLOCK_AND_RSYNC},
		{name: "iso_within_ceph", source: &ceph{}, target: &ceph{}, contentType: ContentTypeISO, want: migration.MigrationFSType_RBD},
		{name: "block_to_ceph", source: &dir{}, target: &ceph{}, contentType: ContentTypeBlock, want: migration.MigrationFSType_BLOCK_AND_RSYNC},
		{name: "filesystem_to_ceph", source: &dir{}, target: &ceph{}, contentType: ContentTypeFS, want: migration.MigrationFSType_RSYNC},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fallback := migration.MigrationFSType_RSYNC
			if IsContentBlock(tt.contentType) {
				fallback = migration.MigrationFSType_BLOCK_AND_RSYNC
			}

			offer := localMigration.TypesToHeader(tt.source.MigrationTypes(tt.contentType, false, false, false, true)...)
			types, err := localMigration.MatchTypes(offer, fallback, tt.target.MigrationTypes(tt.contentType, false, false, false, true))
			require.NoError(t, err)
			require.Equal(t, tt.want, types[0].FSType)
		})
	}
}
