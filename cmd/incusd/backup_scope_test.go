package main

import (
	"context"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/suite"

	"github.com/lxc/incus/v7/internal/server/db"
	dbCluster "github.com/lxc/incus/v7/internal/server/db/cluster"
	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/project"
	internalUtil "github.com/lxc/incus/v7/internal/util"
	"github.com/lxc/incus/v7/shared/api"
)

type backupScopeTestSuite struct {
	daemonTestSuite
}

// TestBackupScope runs the tests of the stored backups' owner scope.
func TestBackupScope(t *testing.T) {
	suite.Run(t, &backupScopeTestSuite{})
}

// TestInstanceBackupCreateRollback checks that a failed instance backup creation removes only its own record, not that of a same-named instance in another project.
func (s *backupScopeTestSuite) TestInstanceBackupCreateRollback() {
	st := s.d.State()
	ctx := context.Background()

	// A same-named instance in another project has a backup of the same name.
	var otherID int64
	err := st.DB.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
		_, err := dbCluster.CreateProject(ctx, tx.Tx(), dbCluster.Project{Name: "p2"})
		if err != nil {
			return err
		}

		otherID, err = dbCluster.CreateInstance(ctx, tx.Tx(), dbCluster.Instance{Project: "p2", Name: "c1", Node: st.ServerName, Type: instancetype.Container, Architecture: 1, CreationDate: time.Now()})
		if err != nil {
			return err
		}

		return tx.CreateInstanceBackup(ctx, db.InstanceBackup{InstanceID: int(otherID), Name: "c1/backup0", CreationDate: time.Now()})
	})
	s.Req.NoError(err)

	inst, op, _, err := instance.CreateInternal(st, db.InstanceArgs{Type: instancetype.Container, Name: "c1", Devices: deviceConfig.Devices{"root": {"type": "disk", "path": "/", "pool": daemonTestSuiteDefaultStoragePool}}}, nil, true, true, false)
	s.Req.NoError(err)
	op.Done(nil)

	otherFile := internalUtil.VarPath("backups", "instances", project.Instance("p2", "c1/backup0"))
	s.Req.NoError(os.MkdirAll(filepath.Dir(otherFile), 0o700))
	s.Req.NoError(os.WriteFile(otherFile, []byte("p2 backup"), 0o600))

	// The backup file can't be opened, which rolls the creation back.
	s.Req.NoError(os.MkdirAll(internalUtil.VarPath("backups", "instances", project.Instance(api.ProjectDefaultName, "c1/backup0")), 0o700))

	err = backupCreate(context.Background(), st, db.InstanceBackup{InstanceID: inst.ID(), Name: "c1/backup0", CreationDate: time.Now(), InstanceOnly: true, CompressionAlgorithm: "none"}, inst, nil, nil)
	s.Req.ErrorIs(err, syscall.EISDIR)

	content, err := os.ReadFile(otherFile)
	s.Req.NoError(err)
	s.Equal("p2 backup", string(content))

	var names []string
	var other db.InstanceBackup
	err = st.DB.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
		var err error
		names, err = tx.GetInstanceBackups(ctx, api.ProjectDefaultName, "c1")
		if err != nil {
			return err
		}

		other, err = tx.GetInstanceBackup(ctx, "p2", "c1/backup0")

		return err
	})
	s.Req.NoError(err)
	s.Empty(names)
	s.Equal(int(otherID), other.InstanceID)
}

// TestVolumeBackupCreateRollback checks that a failed custom volume backup creation removes only its own record, not that of a same-named volume on another pool.
func (s *backupScopeTestSuite) TestVolumeBackupCreateRollback() {
	st := s.d.State()
	ctx := context.Background()

	_, err := dbStoragePoolCreateAndUpdateCache(ctx, st, "dirpool", "", "dir", map[string]string{"source": s.T().TempDir()})
	s.Req.NoError(err)

	// Custom volumes "v" on both pools; the one on the other pool has a backup of the same name.
	volIDs := map[string]int64{}
	poolIDs := map[string]int64{}
	err = st.DB.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
		for _, pool := range []string{daemonTestSuiteDefaultStoragePool, "dirpool"} {
			poolID, err := tx.GetStoragePoolID(ctx, pool)
			if err != nil {
				return err
			}

			poolIDs[pool] = poolID
			volIDs[pool], err = tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, "v", "", db.StoragePoolVolumeTypeCustom, poolID, nil, db.StoragePoolVolumeContentTypeFS, time.Now())
			if err != nil {
				return err
			}
		}

		return tx.CreateStoragePoolVolumeBackup(ctx, db.StoragePoolVolumeBackup{VolumeID: volIDs[daemonTestSuiteDefaultStoragePool], Name: "v/backup0", CreationDate: time.Now()})
	})
	s.Req.NoError(err)

	otherFile := internalUtil.VarPath("backups", "custom", daemonTestSuiteDefaultStoragePool, project.StorageVolume(api.ProjectDefaultName, "v/backup0"))
	s.Req.NoError(os.MkdirAll(filepath.Dir(otherFile), 0o700))
	s.Req.NoError(os.WriteFile(otherFile, []byte("other pool backup"), 0o600))

	// The backup file can't be opened, which rolls the creation back.
	s.Req.NoError(os.MkdirAll(internalUtil.VarPath("backups", "custom", "dirpool", project.StorageVolume(api.ProjectDefaultName, "v/backup0")), 0o700))

	// The dir pool is only a real pool when MockMode is off.
	s.d.os.MockMode = false
	err = volumeBackupCreate(context.Background(), st, db.StoragePoolVolumeBackup{VolumeID: volIDs["dirpool"], Name: "v/backup0", CreationDate: time.Now(), VolumeOnly: true, CompressionAlgorithm: "none"}, api.ProjectDefaultName, "dirpool", "v", nil)
	s.d.os.MockMode = true
	s.Req.ErrorIs(err, syscall.EISDIR)

	content, err := os.ReadFile(otherFile)
	s.Req.NoError(err)
	s.Equal("other pool backup", string(content))

	backups := map[string][]db.StoragePoolVolumeBackup{}
	err = st.DB.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
		for pool, poolID := range poolIDs {
			rows, err := tx.GetStoragePoolVolumeBackups(ctx, api.ProjectDefaultName, "v", poolID)
			if err != nil {
				return err
			}

			backups[pool] = rows
		}

		return nil
	})
	s.Req.NoError(err)
	s.Empty(backups["dirpool"])
	s.Req.Len(backups[daemonTestSuiteDefaultStoragePool], 1)
	s.Equal(volIDs[daemonTestSuiteDefaultStoragePool], backups[daemonTestSuiteDefaultStoragePool][0].VolumeID)
}
