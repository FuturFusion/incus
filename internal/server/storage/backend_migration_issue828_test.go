//go:build linux && cgo && !agent

package storage

import (
	"io"
	"testing"

	"github.com/stretchr/testify/require"

	backupConfig "github.com/lxc/incus/v7/internal/server/backup/config"
	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	localMigration "github.com/lxc/incus/v7/internal/server/migration"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/shared/api"
)

// issue828Instance supplies a receiving VM with a configured root disk size.
type issue828Instance struct {
	*migrationCleanupInstance
}

// ExpandedDevices adds the target size to the fixture's root disk.
func (i *issue828Instance) ExpandedDevices() deviceConfig.Devices {
	devices := i.migrationCleanupInstance.ExpandedDevices()
	devices["root"]["size"] = "8192"
	return devices
}

// LocalDevices returns the same root disk configuration.
func (i *issue828Instance) LocalDevices() deviceConfig.Devices {
	return i.ExpandedDevices()
}

// TestIssue828RootSizeBeforeDependents checks that a root size refusal preserves an existing dependent.
func TestIssue828RootSizeBeforeDependents(t *testing.T) {
	f := newMigrationCleanupFixture(t, true)
	inst := &issue828Instance{migrationCleanupInstance: f.inst}
	source := ownerTestVolume("source-keep", "datapool")
	target := ownerTestVolume("keep", "otherpool")
	f.createVolume(t, source.Pool, source.Name, importTestData('S'))
	f.createVolume(t, target.Pool, target.Name, importTestData('O'))
	ownerTestStoppedInstances(t)
	ownerTestAttach(t, f.s, inst.Name(), target.Pool, target.Name)

	volumeInfo, err := f.source.GenerateCustomVolumeBackupConfig(api.ProjectDefaultName, source.Name, false, nil)
	require.NoError(t, err)
	info := &localMigration.Info{Config: &backupConfig.Config{DependentVolumes: []*backupConfig.Config{volumeInfo}}}
	sourceArgs := &localMigration.VolumeSourceArgs{
		Refresh:          true,
		VolumeOnly:       true,
		DependentVolumes: []localMigration.DependentVolumeArgs{source},
	}

	targetArgs := localMigration.VolumeTargetArgs{
		AllowDependentVolumes: true,
		IndexHeaderVersion:    localMigration.IndexHeaderVersion,
		Name:                  inst.Name(),
		MigrationType:         target.MigrationType,
		Refresh:               true,
		VolumeOnly:            true,
		VolumeSize:            8 << 20,
		DependentVolumes:      []localMigration.DependentVolumeArgs{target},
	}

	_, receiveErr := migrationCleanupRunPipe(t, func(conn io.ReadWriteCloser) error {
		_, err := f.source.migrationIndexHeaderSend(f.source.logger, localMigration.IndexHeaderVersion, conn, info)
		if err != nil {
			return err
		}

		return f.source.migrateDependentVolumes(f.inst, conn, sourceArgs, &operations.Operation{})
	}, func(conn io.ReadWriteCloser) error {
		return f.root.CreateInstanceFromMigration(inst, conn, targetArgs, &operations.Operation{})
	})

	require.EqualError(t, receiveErr, "The configured target instance root disk size is smaller than the migration source")
	require.Zero(t, f.rootDriver.receiveCalls)
	f.requireVolumeData(t, target.Pool, target.Name, importTestData('O'))
}
