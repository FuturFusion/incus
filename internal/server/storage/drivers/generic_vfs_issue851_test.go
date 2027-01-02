package drivers

import (
	"errors"
	"io"
	"os"
	"strings"
	"syscall"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/migration"
	localMigration "github.com/lxc/incus/v7/internal/server/migration"
	"github.com/lxc/incus/v7/internal/server/operations"
)

var errIssue851Snapshot = errors.New("unexpected snapshot creation")

// issue851Driver receives a fresh block volume on a device that accepts writes but rejects sync.
type issue851Driver struct {
	issue582Driver

	snapshots int
}

// Info skips the initial clear of /dev/null.
func (d *issue851Driver) Info() Info {
	info := d.Driver.Info()
	info.ZeroUnpack = true
	return info
}

// CreateVolume only needs the mount directory because the device already exists.
func (d *issue851Driver) CreateVolume(vol Volume, _ *VolumeFiller, _ *operations.Operation) error {
	return vol.EnsureMountPath(true)
}

// GetVolumeDiskPath returns a device outside the mount directory.
func (d *issue851Driver) GetVolumeDiskPath(_ Volume) (string, error) {
	return os.DevNull, nil
}

// CreateVolumeSnapshot stops the receive before the next layer tries to clear /dev/null.
func (d *issue851Driver) CreateVolumeSnapshot(_ Volume, _ *operations.Operation) error {
	d.snapshots++
	return errIssue851Snapshot
}

// TestIssue851ReceiveSync checks that a failed sync stops both the head and a snapshot.
func TestIssue851ReceiveSync(t *testing.T) {
	for _, name := range []string{"head", "snapshot"} {
		t.Run(name, func(t *testing.T) {
			issue582Setup(t)
			d := &issue851Driver{}
			d.Driver = issue582Dir()
			vol := NewVolume(d, "pool", VolumeTypeCustom, ContentTypeBlock, "target", nil, nil)
			args := localMigration.VolumeTargetArgs{
				MigrationType: localMigration.Type{FSType: migration.MigrationFSType_BLOCK_AND_RSYNC},
			}

			if name == "snapshot" {
				snapName := "s0"
				args.Snapshots = []*migration.Snapshot{{Name: &snapName}}
			}

			conn := struct {
				io.ReadCloser
				io.Writer
			}{io.NopCloser(strings.NewReader("payload")), io.Discard}

			err := genericVFSCreateVolumeFromMigration(d, nil, vol, conn, args, nil, nil)
			require.Zero(t, d.snapshots)
			require.ErrorContains(t, err, "sync "+os.DevNull)
			require.ErrorIs(t, err, syscall.EINVAL)
		})
	}
}
