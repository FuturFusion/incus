//go:build linux && cgo && !agent

package drivers

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/migration"
	localMigration "github.com/lxc/incus/v7/internal/server/migration"
	"github.com/lxc/incus/v7/shared/logger"
)

// TestCephMigrationReceiveUUID checks that UUID tools run only on Incus-managed XFS and Btrfs filesystems.
func TestCephMigrationReceiveUUID(t *testing.T) {
	const xfsAdmin = "xfs_admin -U generate /dev/rbd/"

	rows := []struct {
		name       string
		volType    VolumeType
		content    ContentType
		volumeFS   string // The volume's own block.filesystem.
		poolFS     string // The default of the receiving pool.
		wantTools  []string
		wantImages []string
		wantErr    string
	}{
		{name: "custom-block-pool-xfs", volType: VolumeTypeCustom, content: ContentTypeBlock, poolFS: "xfs", wantImages: []string{"custom_vol.block"}},
		{name: "custom-block-pool-btrfs", volType: VolumeTypeCustom, content: ContentTypeBlock, poolFS: "btrfs", wantImages: []string{"custom_vol.block"}},
		{name: "custom-iso-pool-xfs", volType: VolumeTypeCustom, content: ContentTypeISO, poolFS: "xfs", wantImages: []string{"custom_vol.iso"}},
		{name: "custom-iso-pool-btrfs", volType: VolumeTypeCustom, content: ContentTypeISO, poolFS: "btrfs", wantImages: []string{"custom_vol.iso"}},
		{name: "vm-xfs", volType: VolumeTypeVM, content: ContentTypeBlock, volumeFS: "xfs", poolFS: "ext4", wantTools: []string{xfsAdmin + "virtual-machine_vol"}, wantImages: []string{"virtual-machine_vol", "virtual-machine_vol.block"}},
		{name: "vm-ext4-pool-xfs", volType: VolumeTypeVM, content: ContentTypeBlock, volumeFS: "ext4", poolFS: "xfs", wantImages: []string{"virtual-machine_vol", "virtual-machine_vol.block"}},
		{name: "container-xfs", volType: VolumeTypeContainer, content: ContentTypeFS, volumeFS: "xfs", poolFS: "ext4", wantTools: []string{xfsAdmin + "container_vol"}, wantImages: []string{"container_vol"}},
		{name: "custom-fs-xfs", volType: VolumeTypeCustom, content: ContentTypeFS, volumeFS: "xfs", poolFS: "ext4", wantTools: []string{xfsAdmin + "custom_vol"}, wantImages: []string{"custom_vol"}},
		{name: "custom-fs-btrfs", volType: VolumeTypeCustom, content: ContentTypeFS, volumeFS: "btrfs", poolFS: "ext4", wantErr: `Failed to mount the btrfs filesystem on "/dev/rbd/custom_vol" to replay its log`}, // The fake device can't be mounted.
	}

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			t.Setenv("INCUS_DIR", t.TempDir())

			state := t.TempDir()
			t.Setenv("ISSUE528_DIR", state)
			require.NoError(t, os.Mkdir(filepath.Join(state, "images"), 0o700))

			// Map each image to a device of its own name, so that the log shows which one a tool ran on.
			fakeRbd := strings.Replace(issue528FakeRbd, `echo "/dev/rbd0"`, `echo "/dev/rbd/$name"`, 1)
			require.NotEqual(t, issue528FakeRbd, fakeRbd)

			bin := t.TempDir()
			require.NoError(t, os.WriteFile(filepath.Join(bin, "rbd"), []byte(fakeRbd), 0o700))
			for _, tool := range []string{"xfs_admin", "xfs_repair", "btrfs", "btrfstune"} {
				script := "#!/bin/sh\necho \"" + tool + " $*\" >> \"$ISSUE528_DIR/tools\"\n"
				if tool == "xfs_admin" {
					script += "echo 'Clearing log and setting UUID\nwriting all SBs\nnew UUID = 27f9a382-f469-45b4-af75-a49b4a52615e'\n"
				}

				require.NoError(t, os.WriteFile(filepath.Join(bin, tool), []byte(script), 0o700))
			}

			t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))

			for _, dir := range BaseDirectories[row.volType].Paths {
				require.NoError(t, os.MkdirAll(filepath.Join(GetPoolMountPath("cephpool"), dir), 0o711))
			}

			d := &ceph{}
			d.name = "cephpool"
			d.config = map[string]string{"ceph.user.name": "admin", "ceph.cluster_name": "ceph", "ceph.osd.pool_name": "osdpool"}
			d.logger = logger.Log

			config := map[string]string{}
			if row.volumeFS != "" {
				config["block.filesystem"] = row.volumeFS
			}

			vol := NewVolume(d, "cephpool", row.volType, row.content, "vol", config, map[string]string{"volume.block.filesystem": row.poolFS})
			args := localMigration.VolumeTargetArgs{Name: "vol", MigrationType: localMigration.Type{FSType: migration.MigrationFSType_RBD}}
			err := d.CreateVolumeFromMigration(vol, &issue528Conn{Reader: bytes.NewReader([]byte("stream"))}, args, nil, nil)
			if row.wantErr == "" {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, row.wantErr)
			}

			tools := []string(nil)
			logged, err := os.ReadFile(filepath.Join(state, "tools"))
			if err == nil {
				tools = strings.Split(strings.TrimSpace(string(logged)), "\n")
			} else {
				require.ErrorIs(t, err, os.ErrNotExist)
			}

			require.Equal(t, row.wantTools, tools)

			images, err := filepath.Glob(filepath.Join(state, "images", "*"))
			require.NoError(t, err)
			for i := range images {
				images[i] = filepath.Base(images[i])
			}

			require.ElementsMatch(t, row.wantImages, images)
		})
	}
}
