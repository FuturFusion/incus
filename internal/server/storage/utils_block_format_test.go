//go:build linux && cgo && !agent

package storage

import (
	"bytes"
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/backup"
	backupConfig "github.com/lxc/incus/v7/internal/server/backup/config"
	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/internal/server/storage/drivers"
	"github.com/lxc/incus/v7/internal/version"
	"github.com/lxc/incus/v7/shared/api"
)

// runBlockFormatCommand runs a command built by blockFormatCommands without AppArmor and returns its output.
func runBlockFormatCommand(t *testing.T, cmd []string) (string, error) {
	t.Helper()

	out, err := exec.Command(cmd[0], cmd[1:]...).Output()

	return string(out), err
}

// TestBlockFormatCommands checks that the rewrite commands turn raw data into a qcow2 image holding the same data
// and back, and that the check refuses a qcow2 image naming another file.
func TestBlockFormatCommands(t *testing.T) {
	_, err := exec.LookPath("qemu-img")
	if err != nil {
		t.Skip("qemu-img not available")
	}

	dir := t.TempDir()
	rawPath := filepath.Join(dir, "disk.raw")
	qcow2Path := filepath.Join(dir, "disk.qcow2")
	backPath := filepath.Join(dir, "back.raw")

	const size = 8 * 1024 * 1024

	// Raw data with content at the start and in the middle.
	data := make([]byte, size)
	copy(data, []byte("first sector"))
	copy(data[5*1024*1024:], bytes.Repeat([]byte{0x5a}, 4096))
	require.NoError(t, os.WriteFile(rawPath, data, 0o600))

	// Raw to qcow2, into a container created the way lvm creates one.
	require.NoError(t, drivers.Qcow2Create(qcow2Path, "", size))

	info, convert := blockFormatCommands(rawPath, qcow2Path, true)
	require.Nil(t, info)
	_, err = runBlockFormatCommand(t, convert)
	require.NoError(t, err)

	// Qcow2 back to raw, into an existing target.
	require.NoError(t, os.WriteFile(backPath, make([]byte, size), 0o600))

	info, convert = blockFormatCommands(qcow2Path, backPath, false)
	require.NotNil(t, info)

	imgJSON, err := runBlockFormatCommand(t, info)
	require.NoError(t, err)
	require.NoError(t, checkStandaloneQcow2(imgJSON))

	_, err = runBlockFormatCommand(t, convert)
	require.NoError(t, err)

	back, err := os.ReadFile(backPath)
	require.NoError(t, err)
	require.True(t, bytes.Equal(data, back))

	// A qcow2 image naming a backing file or an external data file is refused.
	overlayPath := filepath.Join(dir, "overlay.qcow2")
	out, err := exec.Command("qemu-img", "create", "-f", "qcow2", "-b", qcow2Path, "-F", "qcow2", overlayPath).CombinedOutput()
	require.NoError(t, err, string(out))

	dataFilePath := filepath.Join(dir, "datafile.qcow2")
	out, err = exec.Command("qemu-img", "create", "-f", "qcow2", "-o", "data_file="+filepath.Join(dir, "data.raw"), dataFilePath, "1M").CombinedOutput()
	require.NoError(t, err, string(out))

	for _, path := range []string{overlayPath, dataFilePath} {
		info, _ = blockFormatCommands(path, backPath, false)

		imgJSON, err = runBlockFormatCommand(t, info)
		require.NoError(t, err)
		require.Error(t, checkStandaloneQcow2(imgJSON))
	}

	// Raw data read as qcow2 is refused by qemu-img itself.
	info, _ = blockFormatCommands(rawPath, backPath, false)
	_, err = runBlockFormatCommand(t, info)
	require.Error(t, err)
}

// TestCheckInstanceRefreshBlockFormat checks refreshes against source and snapshot formats, inheriting undeclared snapshot formats.
func TestCheckInstanceRefreshBlockFormat(t *testing.T) {
	b, d := newBlockFormatTestBackend(t, db.StoragePoolVolumeTypeVM, map[string]string{"block.type": drivers.BlockVolumeTypeQcow2})
	addBlockFormatTestVolume(t, b, "dst", db.StoragePoolVolumeTypeVM, db.StoragePoolVolumeContentTypeBlock, map[string]string{"block.type": drivers.BlockVolumeTypeQcow2})
	addBlockFormatTestVolume(t, b, "dstraw", db.StoragePoolVolumeTypeVM, db.StoragePoolVolumeContentTypeBlock, map[string]string{"block.type": drivers.BlockVolumeTypeRaw})

	addSnapshot := func(name string, config map[string]string) {
		err := b.state.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
			_, err := tx.CreateStorageVolumeSnapshot(ctx, api.ProjectDefaultName, name, "", db.StoragePoolVolumeTypeVM, b.ID(), config, time.Unix(1700000001, 0).UTC(), time.Time{})
			return err
		})
		require.NoError(t, err)
	}

	// A snapshot received from a pool of another driver has no block.type in its record.
	addSnapshot("vol/snap0", map[string]string{})

	b.state.OS.MockMode = false
	dst := &blockFormatTestInstance{name: "dst", path: t.TempDir()}
	dstRaw := &blockFormatTestInstance{name: "dstraw", path: t.TempDir()}
	src := &blockFormatTestInstance{name: "vol", path: t.TempDir()}
	snap := &blockFormatTestInstance{name: "vol/snap0", path: t.TempDir()}

	require.NoError(t, CheckInstanceRefreshBlockFormat(b.state, dst, src, false))
	require.NoError(t, CheckInstanceRefreshBlockFormat(b.state, dst, src, true))
	require.ErrorContains(t, CheckInstanceRefreshBlockFormat(b.state, dstRaw, src, true), "different block.type")

	// A snapshot used as the source has its parent's format, in the preflight and in the refresh itself.
	require.NoError(t, CheckInstanceRefreshBlockFormat(b.state, dst, snap, false))
	require.ErrorIs(t, b.RefreshInstance(dst, snap, nil, false, nil), errFormatRecorded)
	require.ErrorContains(t, CheckInstanceRefreshBlockFormat(b.state, dstRaw, snap, false), "different block.type")
	require.ErrorContains(t, b.RefreshInstance(dstRaw, snap, nil, false, nil), "different block.type")
	require.Len(t, d.recorded, 1)

	// A snapshot record declaring another block.type is compared too.
	addSnapshot("vol/snap1", map[string]string{"block.type": drivers.BlockVolumeTypeRaw})
	require.ErrorContains(t, CheckInstanceRefreshBlockFormat(b.state, dst, src, true), "different block.type")
}

// setBlockFormatTestMemberExtensions records the given API extension count for the local cluster member.
func setBlockFormatTestMemberExtensions(t *testing.T, b *backend, count int) {
	t.Helper()

	err := b.state.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		members, err := tx.GetNodes(ctx)
		if err != nil {
			return err
		}

		for _, member := range members {
			err = tx.SetNodeVersion(member.ID, [2]int{member.Schema, count})
			if err != nil {
				return err
			}
		}

		return nil
	})
	require.NoError(t, err)
}

// TestBlockFormatCheckReady checks that the block format check is enabled only once every member supports it.
func TestBlockFormatCheckReady(t *testing.T) {
	b, _ := newBlockFormatTestBackend(t, db.StoragePoolVolumeTypeCustom, map[string]string{})
	const required = BlockFormatCheckMinAPIExtensions
	require.Equal(t, 584, required)
	require.GreaterOrEqual(t, slices.Index(version.APIExtensions, "fincus_storage_block_format_check")+1, required)

	setBlockFormatTestMemberExtensions(t, b, required-1)
	ready, err := BlockFormatCheckReady(b.state)
	require.NoError(t, err)
	require.False(t, ready)

	setBlockFormatTestMemberExtensions(t, b, required)
	ready, err = BlockFormatCheckReady(b.state)
	require.NoError(t, err)
	require.True(t, ready)
}

// TestBackupImportWaitsForBlockFormatCheckReady checks that a backup import, even of a backup carrying the key,
// keeps its raw format but isn't marked while a cluster member doesn't support the block format check yet.
func TestBackupImportWaitsForBlockFormatCheckReady(t *testing.T) {
	b, d := newBlockFormatTestBackend(t, db.StoragePoolVolumeTypeCustom, map[string]string{})
	setBlockFormatTestMemberExtensions(t, b, BlockFormatCheckMinAPIExtensions-1)

	optimized := false
	err := b.CreateCustomVolumeFromBackup(backup.Info{
		Name:             "dst",
		Project:          api.ProjectDefaultName,
		Pool:             b.Name(),
		Type:             backup.TypeCustom,
		OptimizedStorage: &optimized,
		Config: &backupConfig.Config{Volume: &api.StorageVolume{
			Name:             "dst",
			ContentType:      "block",
			StorageVolumePut: api.StorageVolumePut{Config: map[string]string{testFormatCheckKey: "true"}},
		}},
	}, bytes.NewReader(nil), backup.DefaultBackupPrefix, nil)
	require.ErrorIs(t, err, errFormatRecorded)
	require.Len(t, d.recorded, 1)
	require.Equal(t, "raw", d.recorded[0].Config()["block.type"])
	require.Empty(t, d.recorded[0].Config()[testFormatCheckKey])
	require.Empty(t, d.database[0][testFormatCheckKey])
}

// TestRefreshWaitsForBlockFormatCheckReady checks that a refresh from a marked source doesn't mark its target while
// a cluster member doesn't support the block format check yet.
func TestRefreshWaitsForBlockFormatCheckReady(t *testing.T) {
	b, d := newBlockFormatTestBackend(t, db.StoragePoolVolumeTypeCustom, map[string]string{"block.type": "raw", testFormatCheckKey: "true"})
	addBlockFormatTestVolume(t, b, "dst", db.StoragePoolVolumeTypeCustom, db.StoragePoolVolumeContentTypeBlock, map[string]string{"block.type": "raw"})
	setBlockFormatTestMemberExtensions(t, b, BlockFormatCheckMinAPIExtensions-1)

	err := b.RefreshCustomVolume(api.ProjectDefaultName, "", "dst", "", nil, b.Name(), "vol", false, false, nil)
	require.ErrorIs(t, err, errFormatRecorded)
	require.Len(t, d.recorded, 1)
	require.Empty(t, d.database[0][testFormatCheckKey])
}

// TestRefreshInheritsBlockFormatCheckAt584 pins the first supporting release across upstream insertions.
func TestRefreshInheritsBlockFormatCheckAt584(t *testing.T) {
	b, d := newBlockFormatTestBackend(t, db.StoragePoolVolumeTypeCustom, map[string]string{"block.type": "raw", testFormatCheckKey: "true"})
	addBlockFormatTestVolume(t, b, "dst", db.StoragePoolVolumeTypeCustom, db.StoragePoolVolumeContentTypeBlock, map[string]string{"block.type": "raw"})
	setBlockFormatTestMemberExtensions(t, b, 584)

	err := b.RefreshCustomVolume(api.ProjectDefaultName, "", "dst", "", nil, b.Name(), "vol", false, false, nil)
	require.ErrorIs(t, err, errFormatRecorded)
	require.Len(t, d.recorded, 1)
	require.Equal(t, "true", d.database[0][testFormatCheckKey])
}
