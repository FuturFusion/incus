package drivers

import (
	"context"
	"maps"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/db"
	dbCluster "github.com/lxc/incus/v7/internal/server/db/cluster"
	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/internal/server/instance"
	storageDrivers "github.com/lxc/incus/v7/internal/server/storage/drivers"
	"github.com/lxc/incus/v7/internal/server/storage/quota"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/logger"
)

// issue580QuotaLogger records the size of each quota request that a storage pool logs.
type issue580QuotaLogger struct {
	logger.Logger

	size   string
	record func(string)
}

// AddContext returns a logger that keeps recording.
func (l *issue580QuotaLogger) AddContext(ctx logger.Ctx) logger.Logger {
	size, ok := ctx["size"].(string)
	if !ok {
		size = l.size
	}

	return &issue580QuotaLogger{Logger: l.Logger.AddContext(ctx), size: size, record: l.record}
}

// Debug records the start of a quota request.
func (l *issue580QuotaLogger) Debug(msg string, args ...logger.Ctx) {
	if msg == "SetInstanceQuota started" {
		l.record(l.size)
	}

	l.Logger.Debug(msg, args...)
}

// issue580Root returns a root disk with the given sizes.
func issue580Root(size string, stateSize string) deviceConfig.Device {
	root := deviceConfig.Device{"type": "disk", "path": "/", "pool": "pool1"}
	if size != "" {
		root["size"] = size
	}

	if stateSize != "" {
		root["size.state"] = stateSize
	}

	return root
}

// issue580DirVolumes makes the instance's pool a real directory pool, with a grown volume and a snapshot of it, and returns the disk's path.
func issue580DirVolumes(t *testing.T, c *common, driver string, snapshotSize int64) string {
	t.Helper()

	// A real directory pool would change the project quotas of the host.
	supported, err := quota.Supported(t.TempDir())
	if err == nil && supported {
		t.Skip("The directory pool needs a filesystem without project quotas")
	}

	volType, dbType, contentType := storageDrivers.VolumeTypeVM, db.StoragePoolVolumeTypeVM, db.StoragePoolVolumeContentTypeBlock
	if driver == "lxc" {
		volType, dbType, contentType = storageDrivers.VolumeTypeContainer, db.StoragePoolVolumeTypeContainer, db.StoragePoolVolumeContentTypeFS
	}

	err = c.state.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		_, err := tx.Tx().ExecContext(ctx, "UPDATE storage_pools SET driver = 'dir' WHERE name = 'pool1'")
		if err != nil {
			return err
		}

		poolID, err := tx.GetStoragePoolID(ctx, "pool1")
		if err != nil {
			return err
		}

		created := time.Unix(1700000000, 0).UTC()
		_, err = tx.CreateStoragePoolVolume(ctx, c.project.Name, c.name, "", dbType, poolID, map[string]string{}, contentType, created)
		if err != nil {
			return err
		}

		_, err = tx.CreateStorageVolumeSnapshot(ctx, c.project.Name, c.name+"/snap0", "", dbType, poolID, map[string]string{}, created.Add(time.Hour), time.Time{})
		return err
	})
	require.NoError(t, err)

	for name, size := range map[string]int64{c.name: 32 << 20, c.name + "/snap0": snapshotSize} {
		path := storageDrivers.GetVolumeMountPath("pool1", volType, name)
		require.NoError(t, os.MkdirAll(path, 0o700))
		require.NoError(t, os.WriteFile(filepath.Join(path, "root.img"), nil, 0o600))
		require.NoError(t, os.Truncate(filepath.Join(path, "root.img"), size))
	}

	// The disk image is empty and isn't copied by rsync.
	binDir := t.TempDir()
	for _, tool := range []string{"rsync", "sgdisk"} {
		require.NoError(t, os.WriteFile(filepath.Join(binDir, tool), []byte("#!/bin/sh\n"), 0o700))
	}

	t.Setenv("PATH", binDir+string(os.PathListSeparator)+os.Getenv("PATH"))

	c.state.OS.MockMode = false
	t.Cleanup(func() { c.state.OS.MockMode = true })

	return filepath.Join(storageDrivers.GetVolumeMountPath("pool1", volType, c.name), "root.img")
}

// TestIssue580RestoreErrorStatus checks that the disk of a VM whose QEMU lives without a monitor isn't touched.
func TestIssue580RestoreErrorStatus(t *testing.T) {
	inst, c, _ := issue363Instance(t, "qemu", "issue580-error", false, false, issue363RuntimeConfig("old", "g-old"))
	source := issue363Snapshot(c, issue363RuntimeConfig("snap", "g-new"), false)
	diskPath := issue580DirVolumes(t, c, "qemu", 16<<20)

	d, ok := inst.(*qemu)
	require.True(t, ok)
	require.NoError(t, os.MkdirAll(filepath.Dir(d.pidFilePath()), 0o700))
	issue63PID(t, d)
	require.Equal(t, "ERROR", d.State())

	restoreErr := d.Restore(&qemu{common: source}, false, true)

	info, err := os.Stat(diskPath)
	require.NoError(t, err)
	require.Equal(t, int64(32<<20), info.Size())
	require.Equal(t, "g-old", issue363ReadStoredInstance(t, c).config["volatile.uuid.generation"])
	require.EqualError(t, restoreErr, "The instance cannot be restored as in Error status, forcefully stop it first")
}

// TestIssue580RestoreRootSize checks that the root disk has the configured size after a restore of a snapshot from before a grow.
func TestIssue580RestoreRootSize(t *testing.T) {
	rows := []struct {
		name         string
		driver       string
		diskOnly     bool
		profile      bool     // The root disk comes from a profile.
		snapshotSize int64    // Size of the snapshot's disk, 16 MiB if unset.
		want         []string // Sizes asked for, the configuration update repeats a changed one.
		wantStored   string
		wantDisk     int64
	}{
		{name: "full", driver: "qemu", want: []string{"16MiB", "16MiB"}, wantStored: "16MiB", wantDisk: 16 << 20},
		{name: "full-kept", driver: "qemu", snapshotSize: 24 << 20, want: []string{"16MiB", "32MiB"}, wantStored: "32MiB", wantDisk: 32 << 20},
		{name: "full-profile", driver: "qemu", profile: true, want: []string{"32MiB"}, wantDisk: 32 << 20},
		{name: "disk-only", driver: "qemu", diskOnly: true, want: []string{"32MiB"}, wantStored: "32MiB", wantDisk: 32 << 20},
		{name: "full", driver: "lxc", want: []string{"16MiB", "16MiB"}, wantStored: "16MiB"},
		{name: "full-profile", driver: "lxc", profile: true, want: []string{"32MiB"}},
		{name: "disk-only", driver: "lxc", diskOnly: true, want: []string{"32MiB"}, wantStored: "32MiB"},
	}

	for _, row := range rows {
		t.Run(row.driver+"-"+row.name, func(t *testing.T) {
			config := issue363RuntimeConfig("old", "g-old")
			config["volatile.last_state.power"] = instance.PowerStateStopped

			inst, c, _ := issue363Instance(t, row.driver, "issue580-"+row.name, false, false, config)
			source := issue363Snapshot(c, issue363RuntimeConfig("snap", "g-new"), false)

			grown := deviceConfig.Devices{"root": issue580Root("32MiB", "")}
			c.localDevices = grown.Clone()
			c.expandedDevices = grown.Clone()
			source.localDevices = deviceConfig.Devices{"root": issue580Root("16MiB", "")}
			if row.profile {
				profiles := []api.Profile{{Name: api.ProjectDefaultName, ProfilePut: api.ProfilePut{Devices: grown.CloneNative()}}}
				c.profiles, source.profiles = profiles, profiles
				c.localDevices, source.localDevices = deviceConfig.Devices{}, deviceConfig.Devices{}
			}

			source.expandedDevices = db.ExpandInstanceDevices(maps.Clone(source.localDevices), source.profiles)
			issue363SeedInstance(t, c, config)

			snapshotSize := row.snapshotSize
			if snapshotSize == 0 {
				snapshotSize = 16 << 20
			}

			diskPath := issue580DirVolumes(t, c, row.driver, snapshotSize)

			sizes := []string{}
			previousLog := logger.Log
			firstSize := ""
			logger.Log = &issue580QuotaLogger{Logger: previousLog, record: func(size string) {
				if len(sizes) == 0 {
					firstSize = inst.ExpandedDevices()["root"]["size"]
				}

				sizes = append(sizes, size)
			}}
			t.Cleanup(func() { logger.Log = previousLog })

			var snapshot instance.Instance = &qemu{common: source}
			if row.driver == "lxc" {
				snapshot = &lxc{common: source}
			}

			require.NoError(t, issue363Restore(t, inst, nil, snapshot, false, row.diskOnly))

			stored := dbCluster.DevicesToAPI(issue363ReadStoredInstance(t, c).devices)
			require.Equal(t, row.wantStored, stored["root"]["size"])
			if row.wantDisk != 0 {
				info, err := os.Stat(diskPath)
				require.NoError(t, err)
				require.Equal(t, row.wantDisk, info.Size())
			}

			require.Equal(t, "32MiB", firstSize)
			require.Equal(t, row.want, sizes)
		})
	}
}
