//go:build linux && cgo && !agent

package storage

import (
	"bytes"
	"context"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/migration"
	"github.com/lxc/incus/v7/internal/server/db"
	localMigration "github.com/lxc/incus/v7/internal/server/migration"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/project"
	"github.com/lxc/incus/v7/internal/server/storage/drivers"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/units"
)

// issue523Qcow2Driver models qcow2 layers using a real dir driver.
type issue523Qcow2Driver struct {
	drivers.Driver

	imageDir   string
	zeroUnpack bool
}

// Info selects full or sparse writes for the receiver.
func (d *issue523Qcow2Driver) Info() drivers.Info {
	info := d.Driver.Info()
	info.ZeroUnpack = d.zeroUnpack
	return info
}

// imagePath keeps qcow2 images outside the volume mount paths.
func (d *issue523Qcow2Driver) imagePath(name string) string {
	return filepath.Join(d.imageDir, strings.ReplaceAll(name, "/", "_")+".img")
}

// ValidateVolume retains the block format that dir would otherwise remove.
func (d *issue523Qcow2Driver) ValidateVolume(vol drivers.Volume, removeUnknownKeys bool) error {
	blockType, present := vol.Config()["block.type"]
	delete(vol.Config(), "block.type")
	err := d.Driver.ValidateVolume(vol, removeUnknownKeys)
	if present {
		vol.Config()["block.type"] = blockType
	}

	return err
}

// CreateVolume creates an empty qcow2 image at the requested virtual size.
func (d *issue523Qcow2Driver) CreateVolume(vol drivers.Volume, _ *drivers.VolumeFiller, _ *operations.Operation) error {
	err := vol.EnsureMountPath(true)
	if err != nil {
		return err
	}

	size, err := units.ParseByteSizeString(vol.ConfigSize())
	if err != nil {
		return err
	}

	return drivers.Qcow2Create(d.imagePath(vol.Name()), "", size)
}

// CreateVolumeSnapshot moves the received head into its snapshot image and creates a new head on it.
func (d *issue523Qcow2Driver) CreateVolumeSnapshot(vol drivers.Volume, _ *operations.Operation) error {
	err := vol.EnsureMountPath(false)
	if err != nil {
		return err
	}

	parent, _, _ := api.GetParentAndSnapshotName(vol.Name())
	err = os.Rename(d.imagePath(parent), d.imagePath(vol.Name()))
	if err != nil {
		return err
	}

	return drivers.Qcow2Create(d.imagePath(parent), d.imagePath(vol.Name()), 0)
}

// GetVolumeDiskPath returns the canonical image path.
func (d *issue523Qcow2Driver) GetVolumeDiskPath(vol drivers.Volume) (string, error) {
	return d.imagePath(vol.Name()), nil
}

// GetQcow2BackingFilePath returns the snapshot's canonical image path.
func (d *issue523Qcow2Driver) GetQcow2BackingFilePath(vol drivers.Volume) (string, error) {
	return d.imagePath(vol.Name()), nil
}

// SetVolumeQuota keeps the existing target capacity for refresh tests.
func (d *issue523Qcow2Driver) SetVolumeQuota(_ drivers.Volume, _ string, _ bool, _ *operations.Operation) error {
	return nil
}

// MountVolumeSnapshot acquires a reference without a dir bind mount.
func (d *issue523Qcow2Driver) MountVolumeSnapshot(vol drivers.Volume, _ *operations.Operation) error {
	vol.MountRefCountIncrement()
	return nil
}

// UnmountVolumeSnapshot releases the snapshot reference.
func (d *issue523Qcow2Driver) UnmountVolumeSnapshot(vol drivers.Volume, _ *operations.Operation) (bool, error) {
	refs := vol.MountRefCountDecrement()
	if refs > 0 {
		return false, drivers.ErrInUse
	}

	return true, nil
}

// issue523ReadLog records payload reads after the index header's EOF.
type issue523ReadLog struct {
	io.ReadWriteCloser

	logPath    string
	headerDone bool
}

// issue523AppendEvent appends a complete event with a separate file descriptor.
func issue523AppendEvent(path string, event string) error {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0o600)
	if err != nil {
		return err
	}

	_, err = f.WriteString(event)
	closeErr := f.Close()
	if err != nil {
		return err
	}

	return closeErr
}

// Read logs data and EOF only after the migration index header has been consumed.
func (c *issue523ReadLog) Read(p []byte) (int, error) {
	n, err := c.ReadWriteCloser.Read(p)
	if !c.headerDone {
		if err == io.EOF {
			c.headerDone = true
		}

		return n, err
	}

	event := ""
	if n > 0 {
		event += "read\n"
	}

	if err == io.EOF {
		event += "eof\n"
	}

	if event != "" {
		logErr := issue523AppendEvent(c.logPath, event)
		if logErr != nil {
			return n, logErr
		}
	}

	return n, err
}

// issue523RecordDiscard installs a recorder that forwards to the resolved real executable.
func issue523RecordDiscard(t *testing.T, executable string) string {
	t.Helper()

	binDir := t.TempDir()
	logPath := filepath.Join(binDir, "events")
	err := os.WriteFile(logPath, nil, 0o600)
	require.NoError(t, err)

	script := "#!/bin/sh\nset -eu\nprintf 'blkdiscard %s\\n' \"$*\" >> \"$ISSUE523_LOG\"\nexec \"$ISSUE523_BLKDISCARD\" \"$@\"\n"
	err = os.WriteFile(filepath.Join(binDir, "blkdiscard"), []byte(script), 0o700)
	require.NoError(t, err)

	t.Setenv("ISSUE523_LOG", logPath)
	t.Setenv("ISSUE523_BLKDISCARD", executable)
	t.Setenv("PATH", binDir+string(os.PathListSeparator)+os.Getenv("PATH"))
	return logPath
}

// issue523WrapBackend replaces only the driver of a loaded test pool.
func issue523WrapBackend(pool *backend, driver drivers.Driver) *backend {
	return &backend{driver: driver, id: pool.id, db: pool.db, name: pool.name, state: pool.state, logger: pool.logger, nodes: pool.nodes}
}

// issue523AddVolume records a custom qcow2 volume and returns its configuration.
func issue523AddVolume(t *testing.T, pool *backend, name string, size int) map[string]string {
	t.Helper()

	config := map[string]string{"block.type": drivers.BlockVolumeTypeQcow2, "size": strconv.Itoa(size)}
	err := pool.state.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		_, err := tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, name, "", db.StoragePoolVolumeTypeCustom, pool.id, config, db.StoragePoolVolumeContentTypeBlock, time.Unix(1700000000, 0).UTC())
		return err
	})
	require.NoError(t, err)
	return config
}

// issue523GuestData reads the full guest-visible contents of a qcow2 backing chain.
func issue523GuestData(t *testing.T, imagePath string) []byte {
	t.Helper()

	rawPath := filepath.Join(t.TempDir(), "guest.raw")
	out, err := exec.Command("qemu-img", "convert", "-U", "-f", "qcow2", "-O", "raw", imagePath, rawPath).CombinedOutput()
	require.NoErrorf(t, err, "qemu-img failed: %s", out)

	data, err := os.ReadFile(rawPath)
	require.NoError(t, err)
	return data
}

// TestIssue523Qcow2MigrationClear checks clearing order and guest data through real migrations.
func TestIssue523Qcow2MigrationClear(t *testing.T) {
	if os.Geteuid() != 0 {
		t.Skip("NBD and snapshot mounts need root")
	}

	var realDiscard string
	for _, command := range []string{"qemu-img", "qemu-nbd", "blkdiscard"} {
		path, err := exec.LookPath(command)
		if err != nil {
			t.Skipf("%s is needed: %v", command, err)
		}

		if command == "blkdiscard" {
			realDiscard = path
		}
	}

	realDiscard, err := filepath.Abs(realDiscard)
	require.NoError(t, err)

	const small = 4 << 20
	const large = 16 << 20

	tests := []struct {
		name       string
		sourceSize int
		targetSize int
		snapshot   bool
		refresh    bool
		sparse     bool
		wantError  bool
	}{
		{name: "fresh", sourceSize: large, targetSize: large},
		{name: "grown_head", sourceSize: large, targetSize: large, snapshot: true},
		{name: "refresh", sourceSize: small, targetSize: large, refresh: true},
		{name: "sparse_refresh", sourceSize: small, targetSize: large, refresh: true, sparse: true},
		// A bigger source grows the target first (issue 733).
		{name: "grows", sourceSize: large, targetSize: small, refresh: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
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

			imageDir, err := filepath.EvalSymlinks(t.TempDir())
			require.NoError(t, err)
			targetDriver := &issue523Qcow2Driver{Driver: targetPool.driver, imageDir: imageDir, zeroUnpack: !tc.sparse}
			dst := issue523WrapBackend(targetPool, targetDriver)
			logPath := issue523RecordDiscard(t, realDiscard)

			sourceName := "issue523-src-" + tc.name
			destName := "issue523-dst-" + tc.name
			targetName := project.StorageVolume(api.ProjectDefaultName, destName)
			issue523AddVolume(t, src, sourceName, tc.sourceSize)

			head := bytes.Repeat([]byte{0x33}, tc.sourceSize)
			clear(head[1<<20 : 2<<20])

			var snapshot []byte
			var snapshotNames []string
			var targetSnapshots []*migration.Snapshot
			backingPath := ""
			if tc.snapshot {
				snapshot = bytes.Repeat([]byte{0x55}, small)
				snapshotName := "s0"
				snapshotNames = []string{snapshotName}
				targetSnapshots = []*migration.Snapshot{{Name: &snapshotName}}
				config := map[string]string{"block.type": drivers.BlockVolumeTypeQcow2, "size": strconv.Itoa(small)}
				issue471AddSnapshot(t, src.id, f.s, sourceName+"/"+snapshotName, db.StoragePoolVolumeTypeCustom, config, time.Unix(1700000001, 0).UTC())
				backingPath = importTestDiskPath("datapool", sourceName+"/"+snapshotName)
				issue471Image(t, backingPath, snapshot, "")
			}

			issue471Image(t, importTestDiskPath("datapool", sourceName), head, backingPath)

			if tc.refresh {
				config := issue523AddVolume(t, dst, destName, tc.targetSize)
				vol := dst.GetVolume(drivers.VolumeTypeCustom, drivers.ContentTypeBlock, targetName, config)
				require.NoError(t, vol.EnsureMountPath(true))
				issue471Image(t, targetDriver.imagePath(targetName), bytes.Repeat([]byte{0x55}, tc.targetSize), "")
			}

			srcConfig, err := src.GenerateCustomVolumeBackupConfig(api.ProjectDefaultName, sourceName, tc.snapshot, nil)
			require.NoError(t, err)

			srcVol := src.GetVolume(drivers.VolumeTypeCustom, drivers.ContentTypeBlock, project.StorageVolume(api.ProjectDefaultName, sourceName), srcConfig.Volume.Config)
			var volumeSize int64
			err = srcVol.MountTask(func(_ string, _ *operations.Operation) error {
				diskPath, err := src.driver.GetVolumeDiskPath(srcVol)
				if err != nil {
					return err
				}

				volumeSize, err = drivers.VolumeBlockSizeBytes(srcVol, diskPath)
				return err
			}, nil)
			require.NoError(t, err)
			require.Equal(t, int64(tc.sourceSize), volumeSize)

			migrationType := localMigration.Type{FSType: migration.MigrationFSType_BLOCK_AND_RSYNC}
			sendErr, receiveErr := migrationCleanupRunPipe(t, func(conn io.ReadWriteCloser) error {
				return src.MigrateCustomVolume(api.ProjectDefaultName, conn, &localMigration.VolumeSourceArgs{
					IndexHeaderVersion: localMigration.IndexHeaderVersion,
					Name:               sourceName,
					Snapshots:          snapshotNames,
					MigrationType:      migrationType,
					TrackProgress:      true,
					ContentType:        string(drivers.ContentTypeBlock),
					Info:               &localMigration.Info{Config: srcConfig},
					VolumeOnly:         !tc.snapshot,
					StorageMove:        true,
				}, &operations.Operation{})
			}, func(conn io.ReadWriteCloser) error {
				recorded := &issue523ReadLog{ReadWriteCloser: conn, logPath: logPath}
				return dst.CreateCustomVolumeFromMigration(api.ProjectDefaultName, recorded, localMigration.VolumeTargetArgs{
					AllowDependentVolumes: true,
					IndexHeaderVersion:    localMigration.IndexHeaderVersion,
					Name:                  destName,
					Config:                srcConfig.Volume.Config,
					Snapshots:             targetSnapshots,
					MigrationType:         migrationType,
					ContentType:           string(drivers.ContentTypeBlock),
					VolumeSize:            volumeSize,
					VolumeOnly:            !tc.snapshot,
					Refresh:               tc.refresh,
					StoragePool:           src.Name(),
				}, &operations.Operation{})
			})
			if tc.wantError {
				require.ErrorContains(t, receiveErr, "Error copying from migration connection")
				return
			}

			require.NoError(t, sendErr)
			require.NoError(t, receiveErr)

			want := make([]byte, max(tc.targetSize, tc.sourceSize))
			copy(want, head)
			got := issue523GuestData(t, targetDriver.imagePath(targetName))
			require.True(t, bytes.Equal(want, got), "Received head differs from the expected guest data")

			if tc.snapshot {
				wantSnapshot := make([]byte, tc.targetSize)
				copy(wantSnapshot, snapshot)
				got = issue523GuestData(t, targetDriver.imagePath(targetName+"/s0"))
				require.True(t, bytes.Equal(wantSnapshot, got), "Received snapshot or its zero tail differs")
			}

			events, err := os.ReadFile(logPath)
			require.NoError(t, err)
			lines := strings.Split(strings.TrimSpace(string(events)), "\n")
			firstRead, lastRead, lastEOF := -1, -1, -1
			var discards []int
			for i, line := range lines {
				if line == "read" {
					if firstRead < 0 {
						firstRead = i
					}

					lastRead = i
				}

				if line == "eof" {
					lastEOF = i
				}

				if strings.HasPrefix(line, "blkdiscard ") {
					discards = append(discards, i)
				}
			}

			require.GreaterOrEqual(t, firstRead, 0, "No block payload read was recorded")
			require.Greater(t, lastEOF, lastRead, "No payload EOF was recorded")

			if !tc.refresh || tc.sourceSize > tc.targetSize {
				require.Empty(t, discards, "A fresh image, a grown head or a grown target was cleared")
				return
			}

			require.NotEmpty(t, discards, "The reused target was not cleared")
			for _, index := range discards {
				offset := tc.sourceSize
				if tc.sparse {
					offset = 0
					require.Less(t, index, firstRead, "Sparse target was cleared after copying started")
				} else {
					require.Greater(t, index, lastEOF, "Tail was cleared before the payload finished")
				}

				require.Contains(t, " "+lines[index]+" ", " -o "+strconv.Itoa(offset)+" ")
			}
		})
	}
}
