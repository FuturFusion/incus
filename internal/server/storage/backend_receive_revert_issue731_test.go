//go:build linux && cgo && !agent

package storage

import (
	"bytes"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	"github.com/lxc/incus/v7/internal/migration"
	"github.com/lxc/incus/v7/internal/rsync"
	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/internal/server/instance"
	localMigration "github.com/lxc/incus/v7/internal/server/migration"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/state"
	"github.com/lxc/incus/v7/internal/server/storage/drivers"
	"github.com/lxc/incus/v7/shared/api"
)

var errIssue731Cut = errors.New("Connection lost")

// issue731Driver keeps qcow2 layers as files and the config volume's btrfs subvolumes as directories.
type issue731Driver struct {
	issue523Qcow2Driver
}

// configPath returns where the whole config volume is mounted.
func (d *issue731Driver) configPath(vol drivers.Volume) string {
	return vol.MountPath() + ".incustmp"
}

// MountVolume mounts the head's config subvolume.
func (d *issue731Driver) MountVolume(vol drivers.Volume, _ *operations.Operation) error {
	if strings.HasSuffix(vol.MountPath(), ".incustmp") {
		return nil
	}

	return unix.Mount(filepath.Join(d.configPath(vol), drivers.Qcow2ConfigVolumeBase), vol.MountPath(), "", unix.MS_BIND, "")
}

// UnmountVolume unmounts it.
func (d *issue731Driver) UnmountVolume(vol drivers.Volume, _ bool, _ *operations.Operation) (bool, error) {
	if strings.HasSuffix(vol.MountPath(), ".incustmp") {
		return false, nil
	}

	return true, unix.Unmount(vol.MountPath(), 0)
}

// VolumeSnapshots returns no snapshots, as their mounts don't matter here.
func (d *issue731Driver) VolumeSnapshots(_ drivers.Volume, _ *operations.Operation) ([]string, error) {
	return nil, nil
}

// DeleteVolume removes the head.
func (d *issue731Driver) DeleteVolume(vol drivers.Volume, _ *operations.Operation) error {
	return os.Remove(d.imagePath(vol.Name()))
}

// DeleteVolumeSnapshot removes the snapshot's layer.
func (d *issue731Driver) DeleteVolumeSnapshot(vol drivers.Volume, _ *operations.Operation) error {
	return os.Remove(d.imagePath(vol.Name()))
}

// Qcow2DeletionCleanup gives the snapshot's layer the name of the layer above it.
func (d *issue731Driver) Qcow2DeletionCleanup(snapVol drivers.Volume, childName string) error {
	return os.Rename(d.imagePath(snapVol.Name()), d.imagePath(childName))
}

// issue731Conn returns the streams one after the other, each with its end, then a part of the next one and the loss of the connection.
type issue731Conn struct {
	streams [][]byte
	part    []byte
}

// Read returns the next part of the current stream.
func (c *issue731Conn) Read(p []byte) (int, error) {
	if len(c.streams) == 0 {
		if len(c.part) == 0 {
			return 0, errIssue731Cut
		}

		n := copy(p, c.part)
		c.part = c.part[n:]

		return n, nil
	}

	if len(c.streams[0]) == 0 {
		c.streams = c.streams[1:]
		return 0, io.EOF
	}

	n := copy(p, c.streams[0])
	c.streams[0] = c.streams[0][n:]

	return n, nil
}

// Write discards what the receiver sends.
func (c *issue731Conn) Write(p []byte) (int, error) {
	return len(p), nil
}

// Close does nothing.
func (c *issue731Conn) Close() error {
	return nil
}

// TestIssue731FailedReceive checks what a connection lost at each stage of a received refresh leaves of the replica, and that the next refresh completes it.
func TestIssue731FailedReceive(t *testing.T) {
	if os.Geteuid() != 0 {
		t.Skip("NBD and bind mounts need root")
	}

	for _, command := range []string{"qemu-img", "qemu-nbd", "blkdiscard"} {
		_, err := exec.LookPath(command)
		if err != nil {
			t.Skipf("%s is needed: %v", command, err)
		}
	}

	const size = 4 << 20

	// The connection carries the config volume and the disk of n1, of n2 and of the head.
	tests := []struct {
		name    string
		arrived int  // Streams that arrive completely.
		fresh   bool // A new copy instead of a refresh.
		want    byte // What the disk and its config volume hold afterwards.
	}{
		{name: "config_n1", arrived: 0, want: 0x10},
		{name: "config_n2", arrived: 2, want: 0x21},
		{name: "disk_n2", arrived: 3, want: 0x21},
		{name: "config_head", arrived: 4, want: 0x21},
		{name: "disk_head", arrived: 5, want: 0x21},
		{name: "new_copy", arrived: 5, fresh: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv("INCUS_DIR", t.TempDir())
			b, _ := newMigrationDispatchTestBackend(t, migrationDispatchCases[1], db.StoragePoolVolumeTypeVM)
			d := &issue731Driver{issue523Qcow2Driver{Driver: b.driver, imageDir: t.TempDir(), zeroUnpack: true}}
			b.driver = d

			previousLoad := instance.Load
			instance.Load = func(_ *state.State, _ db.InstanceArgs, _ api.Project) (instance.Instance, error) {
				return nil, ErrVolumeNotAttachedToRunningInstance
			}

			t.Cleanup(func() { instance.Load = previousLoad })
			previousWrapper := rsync.RunWrapper
			rsync.RunWrapper = nil
			t.Cleanup(func() { rsync.RunWrapper = previousWrapper })

			bin := t.TempDir()
			for command, script := range map[string]string{
				// The last argument is the target. What arrives is the state, nothing means that the connection is lost.
				"rsync": `for last; do :; done; state=$(cat); [ -n "$state" ] && printf %s "$state" > "$last/state"`,
				"btrfs": `case "$1 $2" in "subvolume snapshot") cp -a "$3" "$4" ;; "subvolume delete") rm -r "$3" ;; esac`,
			} {
				require.NoError(t, os.WriteFile(filepath.Join(bin, command), []byte("#!/bin/sh\n"+script+"\n"), 0o755))
			}

			t.Setenv("PATH", bin+":"+os.Getenv("PATH"))

			vol := b.GetVolume(drivers.VolumeTypeVM, drivers.ContentTypeBlock, "vol", map[string]string{"block.type": drivers.BlockVolumeTypeQcow2, "size": "4MiB"})
			require.NoError(t, os.MkdirAll(vol.MountPath(), 0o711))
			require.NoError(t, os.MkdirAll(drivers.GetVolumeSnapshotDir("dispatch", drivers.VolumeTypeVM, "vol"), 0o711))

			fill := func(state byte) []byte { return bytes.Repeat([]byte{state}, size) }
			addConfig := func(name string, state byte) {
				dir := filepath.Join(d.configPath(vol), name)
				require.NoError(t, os.MkdirAll(dir, 0o700))
				require.NoError(t, os.WriteFile(filepath.Join(dir, "state"), []byte{state}, 0o600))
			}

			addConfig(drivers.Qcow2ConfigVolumeBase, 0x10)
			if !tt.fresh {
				addConfig(drivers.Qcow2ConfigVolumeBase+"-o1", 0x01)
				issue471Image(t, d.imagePath("vol/o1"), fill(0x01), "")
				issue471Image(t, d.imagePath("vol"), fill(0x10), d.imagePath("vol/o1"))
			}

			receive := func(arrived int) error {
				conn := &issue731Conn{}
				for _, state := range []byte{0x21, 0x22, 0x30} {
					conn.streams = append(conn.streams, []byte{state}, fill(state))
				}

				if arrived < len(conn.streams) {
					next := conn.streams[arrived]
					conn.streams, conn.part = conn.streams[:arrived], next[:len(next)/2]
				}

				names := []string{"n1", "n2"}

				return b.qcow2CreateVolumeFromMigration(vol, api.ProjectDefaultName, conn, localMigration.VolumeTargetArgs{
					AllowDependentVolumes: true,
					Refresh:               !tt.fresh,
					MigrationType:         localMigration.Type{FSType: migration.MigrationFSType_BLOCK_AND_RSYNC},
					Snapshots:             []*migration.Snapshot{{Name: &names[0]}, {Name: &names[1]}},
				}, nil, nil)
			}

			// requireLayers checks the content of every layer on storage, "" being the head.
			requireLayers := func(want map[string]byte) {
				t.Helper()

				for name, state := range want {
					image, config := "vol", drivers.Qcow2ConfigVolumeBase
					if name != "" {
						image, config = image+"/"+name, config+"-"+name
					}

					require.True(t, bytes.Equal(fill(state), issue523GuestData(t, d.imagePath(image))), "Wrong disk content of %q", image)
					content, err := os.ReadFile(filepath.Join(d.configPath(vol), config, "state"))
					require.NoError(t, err)
					require.Equal(t, []byte{state}, content, "Wrong config content of %q", image)
				}

				disks, err := os.ReadDir(d.imageDir)
				require.NoError(t, err)
				require.Len(t, disks, len(want), "Wrong number of disk layers")
				if len(want) == 0 {
					return
				}

				configs, err := os.ReadDir(d.configPath(vol))
				require.NoError(t, err)
				require.Len(t, configs, len(want), "Wrong number of config subvolumes")
			}

			require.Error(t, receive(tt.arrived))
			if tt.fresh {
				requireLayers(nil)
				return
			}

			requireLayers(map[string]byte{"": tt.want, "o1": 0x01})

			require.NoError(t, receive(6))
			requireLayers(map[string]byte{"": 0x30, "o1": 0x01, "n1": 0x21, "n2": 0x22})
		})
	}
}
