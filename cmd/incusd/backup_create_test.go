package main

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/suite"

	incus "github.com/lxc/incus/v7/client"
	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/project"
	internalUtil "github.com/lxc/incus/v7/internal/util"
	"github.com/lxc/incus/v7/shared/api"
)

type backupCreateTestSuite struct {
	daemonTestSuite
}

func TestBackupCreateTestSuite(t *testing.T) {
	suite.Run(t, &backupCreateTestSuite{})
}

// leftoverSize is the size of a file left at a new backup's path, larger than any backup of these tests.
const leftoverSize = 1024 * 1024

// plantLeftover writes a file that has no backup record at a backup's path.
func (s *backupCreateTestSuite) plantLeftover(path string) {
	s.T().Helper()

	s.Req.NoError(os.MkdirAll(filepath.Dir(path), 0o700))
	s.Req.NoError(os.WriteFile(path, bytes.Repeat([]byte{0xa5}, leftoverSize), 0o600))
}

// cleanBackupSize returns the size of a backup that was created where no file existed.
func (s *backupCreateTestSuite) cleanBackupSize(path string) int64 {
	s.T().Helper()

	info, err := os.Stat(path)
	s.Req.NoError(err)
	s.Req.Positive(info.Size())
	s.Req.Less(info.Size(), int64(leftoverSize))

	return info.Size()
}

// requireReplaced checks that the backup at path is a whole new archive, without the tail of the leftover file.
func (s *backupCreateTestSuite) requireReplaced(path string, cleanSize int64) {
	s.T().Helper()

	info, err := os.Stat(path)
	s.Req.NoError(err)
	s.True(info.Mode().IsRegular(), "The backup isn't a regular file")
	s.Equal(cleanSize, info.Size(), "The backup keeps the tail of the leftover file")

	content, err := os.ReadFile(path)
	s.Req.NoError(err)
	s.False(bytes.Contains(content, bytes.Repeat([]byte{0xa5}, 64)), "The backup keeps bytes of the leftover file")
}

// TestInstanceBackupReplacesLeftoverFile checks that a new instance backup replaces a leftover file at its path.
func (s *backupCreateTestSuite) TestInstanceBackupReplacesLeftoverFile() {
	st := s.d.State()

	inst, op, _, err := instance.CreateInternal(st, db.InstanceArgs{Type: instancetype.Container, Name: "c1"}, nil, true, true, false)
	s.Req.NoError(err)
	op.Done(nil)

	err = st.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		poolID, err := tx.GetStoragePoolID(ctx, daemonTestSuiteDefaultStoragePool)
		if err != nil {
			return err
		}

		_, err = tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, "c1", "", db.StoragePoolVolumeTypeContainer, poolID, nil, db.StoragePoolVolumeContentTypeFS, time.Now())

		return err
	})
	s.Req.NoError(err)

	// The backup index needs the instance directory, and "none" needs no compressor.
	s.Req.NoError(os.MkdirAll(inst.Path(), 0o711))

	client, err := incus.ConnectIncusUnix(st.OS.GetUnixSocket(), nil)
	s.Req.NoError(err)

	defer client.Disconnect()

	httpClient, err := client.GetHTTPClient()
	s.Req.NoError(err)
	httpClient.Timeout = 30 * time.Second

	create := func(name string) {
		backupOp, err := client.CreateInstanceBackup("c1", api.InstanceBackupsPost{Name: name, InstanceOnly: true, CompressionAlgorithm: "none"})
		s.Req.NoError(err)

		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()

		s.Req.NoError(backupOp.WaitContext(ctx))
	}

	path := func(name string) string {
		return internalUtil.VarPath("backups", "instances", project.Instance(api.ProjectDefaultName, "c1/"+name))
	}

	create("clean")
	cleanSize := s.cleanBackupSize(path("clean"))

	// An empty name gets the default name "backup0", the path of the leftover file.
	s.plantLeftover(path("backup0"))
	create("")
	s.requireReplaced(path("backup0"), cleanSize)
}

// TestVolumeBackupReplacesLeftoverFile checks that a new custom volume backup replaces a leftover file at its path.
func (s *backupCreateTestSuite) TestVolumeBackupReplacesLeftoverFile() {
	st := s.d.State()
	ctx := context.Background()

	poolID, err := dbStoragePoolCreateAndUpdateCache(ctx, st, "dirpool", "", "dir", map[string]string{"source": s.T().TempDir()})
	s.Req.NoError(err)

	var volID int64
	err = st.DB.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
		err := tx.StoragePoolCreated("dirpool")
		if err != nil {
			return err
		}

		volID, err = tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, "vol1", "", db.StoragePoolVolumeTypeCustom, poolID, nil, db.StoragePoolVolumeContentTypeFS, time.Now())

		return err
	})
	s.Req.NoError(err)

	// The dir driver backs up the files in the volume's directory.
	volPath := internalUtil.VarPath("storage-pools", "dirpool", "custom", project.StorageVolume(api.ProjectDefaultName, "vol1"))
	s.Req.NoError(os.MkdirAll(volPath, 0o711))
	s.Req.NoError(os.MkdirAll(internalUtil.VarPath("storage-pools", "dirpool", "custom-snapshots"), 0o711))
	s.Req.NoError(os.WriteFile(filepath.Join(volPath, "data"), []byte("volume data"), 0o600))

	create := func(name string) {
		// The dir pool is only a real pool when MockMode is off.
		mockMode := s.d.os.MockMode
		s.d.os.MockMode = false
		defer func() { s.d.os.MockMode = mockMode }()

		args := db.StoragePoolVolumeBackup{Name: "vol1/" + name, VolumeID: volID, CreationDate: time.Now(), VolumeOnly: true, CompressionAlgorithm: "none"}
		s.Req.NoError(volumeBackupCreate(context.Background(), st, args, api.ProjectDefaultName, "dirpool", "vol1", nil))
	}

	path := func(name string) string {
		return internalUtil.VarPath("backups", "custom", "dirpool", project.StorageVolume(api.ProjectDefaultName, "vol1/"+name))
	}

	create("clean")
	cleanSize := s.cleanBackupSize(path("clean"))

	s.plantLeftover(path("backup0"))
	create("backup0")
	s.requireReplaced(path("backup0"), cleanSize)
}
