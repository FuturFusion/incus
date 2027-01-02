//go:build linux && cgo && !agent

package storage

import (
	"bytes"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	"github.com/lxc/incus/v7/internal/migration"
	localMigration "github.com/lxc/incus/v7/internal/server/migration"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/project"
	"github.com/lxc/incus/v7/internal/server/response"
	"github.com/lxc/incus/v7/internal/server/storage/drivers"
	"github.com/lxc/incus/v7/shared/api"
)

// issue851RequireTools checks the prerequisites for the privileged tests.
func issue851RequireTools(t *testing.T, commands ...string) {
	t.Helper()

	if os.Geteuid() != 0 {
		t.Skip("This test needs root")
	}

	for _, command := range commands {
		_, err := exec.LookPath(command)
		if err != nil {
			t.Skipf("%s is needed: %v", command, err)
		}
	}
}

// issue851CleanupNBD catches any export left by either end of the migration.
func issue851CleanupNBD(t *testing.T, imagePath string) {
	t.Helper()

	t.Cleanup(func() {
		paths, err := drivers.QemuNbdDevices(imagePath)
		assert.NoError(t, err)
		for _, path := range paths {
			assert.NoError(t, drivers.DisconnectQemuNbdWait(path))
		}
	})
}

// issue851Receiver records the destination device at the first payload read and counts the bytes received.
type issue851Receiver struct {
	*issue523ReadLog

	imagePath string
	devices   []string
	received  int
}

// Read excludes the index header from the byte count.
func (c *issue851Receiver) Read(p []byte) (int, error) {
	if !c.headerDone {
		return c.issue523ReadLog.Read(p)
	}

	if c.received == 0 {
		devices, err := drivers.QemuNbdDevices(c.imagePath)
		if err != nil {
			return 0, err
		}

		c.devices = devices
	}

	n, err := c.issue523ReadLog.Read(p)
	c.received += n
	return n, err
}

// TestIssue851Qcow2ReceiveSync fills the destination filesystem during NBD writeback.
func TestIssue851Qcow2ReceiveSync(t *testing.T) {
	issue851RequireTools(t, "qemu-img", "qemu-nbd")
	imageDir, err := filepath.EvalSymlinks(t.TempDir())
	require.NoError(t, err)

	err = unix.Mount("tmpfs", imageDir, "tmpfs", 0, "size=8m")
	if err != nil {
		t.Skipf("Cannot mount a tmpfs: %v", err)
	}

	t.Cleanup(func() { assert.NoError(t, unix.Unmount(imageDir, unix.MNT_DETACH)) })

	f := newImportTestFixture(t)
	loaded, err := LoadByName(f.s, "datapool")
	require.NoError(t, err)
	sourcePool, ok := loaded.(*backend)
	require.True(t, ok)
	src := issue523WrapBackend(sourcePool, &issue471BackingDriver{Driver: sourcePool.driver})

	loaded, err = LoadByName(f.s, "otherpool")
	require.NoError(t, err)
	targetPool, ok := loaded.(*backend)
	require.True(t, ok)
	targetDriver := &issue523Qcow2Driver{Driver: targetPool.driver, imageDir: imageDir, zeroUnpack: true}
	dst := issue523WrapBackend(targetPool, targetDriver)

	const (
		size       = 32 << 20
		sourceName = "issue851-src"
		destName   = "issue851-dst"
	)

	issue523AddVolume(t, src, sourceName, size)
	sourcePath := importTestDiskPath(src.Name(), sourceName)
	issue471Image(t, sourcePath, bytes.Repeat([]byte{0x33}, size), "")
	sourcePath, err = filepath.EvalSymlinks(sourcePath)
	require.NoError(t, err)
	issue851CleanupNBD(t, sourcePath)

	targetPath := targetDriver.imagePath(project.StorageVolume(api.ProjectDefaultName, destName))
	issue851CleanupNBD(t, targetPath)

	config, err := src.GenerateCustomVolumeBackupConfig(api.ProjectDefaultName, sourceName, false, nil)
	require.NoError(t, err)
	logPath := filepath.Join(t.TempDir(), "events")
	receiver := &issue851Receiver{imagePath: targetPath}
	migrationType := localMigration.Type{FSType: migration.MigrationFSType_BLOCK_AND_RSYNC}
	sendErr, receiveErr := migrationCleanupRunPipe(t, func(conn io.ReadWriteCloser) error {
		return src.MigrateCustomVolume(api.ProjectDefaultName, conn, &localMigration.VolumeSourceArgs{
			IndexHeaderVersion: localMigration.IndexHeaderVersion,
			Name:               sourceName,
			MigrationType:      migrationType,
			ContentType:        string(drivers.ContentTypeBlock),
			Info:               &localMigration.Info{Config: config},
			VolumeOnly:         true,
			StorageMove:        true,
		}, &operations.Operation{})
	}, func(conn io.ReadWriteCloser) error {
		receiver.issue523ReadLog = &issue523ReadLog{ReadWriteCloser: conn, logPath: logPath}
		return dst.CreateCustomVolumeFromMigration(api.ProjectDefaultName, receiver, localMigration.VolumeTargetArgs{
			AllowDependentVolumes: true,
			IndexHeaderVersion:    localMigration.IndexHeaderVersion,
			Name:                  destName,
			Config:                config.Volume.Config,
			MigrationType:         migrationType,
			ContentType:           string(drivers.ContentTypeBlock),
			VolumeSize:            size,
			VolumeOnly:            true,
			StoragePool:           src.Name(),
		}, &operations.Operation{})
	})

	require.NoErrorf(t, sendErr, "Receiver returned %v", receiveErr)
	require.Len(t, receiver.devices, 1, "Expected one export of %q", targetPath)
	require.Equal(t, size, receiver.received, "Receiver returned %v", receiveErr)
	events, err := os.ReadFile(logPath)
	require.NoError(t, err)
	require.Contains(t, string(events), "read\neof\n")
	require.ErrorContains(t, receiveErr, "sync "+receiver.devices[0]+":")
	require.ErrorIs(t, receiveErr, syscall.EIO)

	_, err = VolumeDBGet(dst, api.ProjectDefaultName, destName, drivers.VolumeTypeCustom)
	require.Truef(t, response.IsNotFoundError(err), "The failed receive kept its volume record: %v", err)
}

// TestIssue851ISOFillerSync checks that the ISO filler reports a late write error.
func TestIssue851ISOFillerSync(t *testing.T) {
	const data = "ISO payload"
	fill := (&backend{}).isoFiller(strings.NewReader(data))
	n, err := fill(drivers.Volume{}, os.DevNull, false, false, "")
	require.Equal(t, int64(len(data)), n)
	require.ErrorContains(t, err, "sync "+os.DevNull)
	require.ErrorIs(t, err, syscall.EINVAL)
}

// TestIssue851ImageUnpackSync checks the direct copy of a split image to a qcow2 volume.
func TestIssue851ImageUnpackSync(t *testing.T) {
	issue851RequireTools(t, "prlimit", "qemu-img")

	// AppArmor resolves its profile directory at package initialization, before the fixture sets INCUS_DIR.
	if os.Getenv("INCUS_ISSUE851_UNPACK") != "1" {
		dir := t.TempDir()
		require.NoError(t, os.MkdirAll(filepath.Join(dir, "security", "apparmor", "profiles"), 0o700))
		exe, err := os.Executable()
		require.NoError(t, err)
		cmd := exec.Command(exe, "-test.run=^"+t.Name()+"$", "-test.v", "-test.count=1")
		cmd.Env = append(os.Environ(), "INCUS_DIR="+dir, "INCUS_SECURITY_APPARMOR=false", "INCUS_ISSUE851_UNPACK=1")
		out, err := cmd.CombinedOutput()
		require.NoErrorf(t, err, "%s", out)
		require.Containsf(t, string(out), "--- PASS: "+t.Name()+" ", "The unpack didn't run: %s", out)
		return
	}

	f := newImportTestFixture(t)
	pool, err := LoadByName(f.s, "datapool")
	require.NoError(t, err)
	d := &issue523Qcow2Driver{Driver: pool.Driver()}
	vol := drivers.NewVolume(d, pool.Name(), drivers.VolumeTypeVM, drivers.ContentTypeBlock, "issue851", map[string]string{"block.type": drivers.BlockVolumeTypeQcow2}, nil)
	require.NoError(t, os.MkdirAll(vol.MountPath(), 0o700))

	imageFile := filepath.Join(t.TempDir(), "image")
	metadata, err := io.ReadAll(importTestTarball(t, map[string][]byte{"metadata.yaml": []byte("architecture: x86_64\ncreation_date: 1\n")}))
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(imageFile, metadata, 0o600))
	issue471Image(t, imageFile+".rootfs", bytes.Repeat([]byte{0x55}, 1<<20), "")

	size, err := ImageUnpack(imageFile, vol, os.DevNull, f.s.OS, false, false, nil, drivers.BlockVolumeTypeQcow2)
	require.ErrorContains(t, err, "sync "+os.DevNull)
	require.ErrorIs(t, err, syscall.EINVAL)
	require.Equal(t, int64(-1), size)
}
