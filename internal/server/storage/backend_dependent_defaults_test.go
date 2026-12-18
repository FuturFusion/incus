//go:build linux && cgo && !agent

package storage

import (
	"context"
	"maps"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/storage/drivers"
	"github.com/lxc/incus/v7/shared/api"
)

// TestDependentVolumePoolDefaults checks that new dependent volumes don't inherit pool defaults their validation refuses.
func TestDependentVolumePoolDefaults(t *testing.T) {
	defaults := map[string]string{
		"volume.snapshots.schedule":      "@daily",
		"volume.snapshots.expiry":        "1w",
		"volume.snapshots.expiry.manual": "2w",
		"volume.snapshots.pattern":       "snap%d",
		"volume.security.shared":         "true",
		"volume.size":                    "8192",
	}

	sharedFalse := maps.Clone(defaults)
	sharedFalse["volume.security.shared"] = "false"

	// A dependent volume keeps its flag and the compatible size default only.
	dependentConfig := map[string]string{"dependent": "true", "size": "8192"}

	// loadPool sets the config of datapool and loads it.
	loadPool := func(t *testing.T, f *importTestFixture, poolConfig map[string]string) Pool {
		t.Helper()

		err := f.s.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
			return tx.UpdateStoragePool(ctx, "datapool", "", poolConfig)
		})
		require.NoError(t, err)

		pool, err := LoadByName(f.s, "datapool")
		require.NoError(t, err)

		return pool
	}

	// requireConfig checks the stored config of a custom volume.
	requireConfig := func(t *testing.T, pool Pool, name string, want map[string]string) {
		t.Helper()

		vol, err := VolumeDBGet(pool, api.ProjectDefaultName, name, drivers.VolumeTypeCustom)
		require.NoError(t, err)
		require.Equal(t, want, map[string]string(vol.Config))
	}

	copies := []struct {
		name    string
		srcPool string
	}{
		{name: "copy-same-pool", srcPool: "datapool"},
		{name: "copy-cross-pool", srcPool: "otherpool"},
	}

	for _, c := range copies {
		t.Run(c.name, func(t *testing.T) {
			f := newImportTestFixture(t)
			f.createVolume(t, c.srcPool, "src", importTestData(1))
			pool := loadPool(t, f, defaults)

			err := pool.CreateCustomVolumeFromCopy(api.ProjectDefaultName, api.ProjectDefaultName, "cp", "", nil, c.srcPool, "src", false, &operations.Operation{})
			require.NoError(t, err)

			requireConfig(t, pool, "cp", dependentConfig)
			f.requireVolumeData(t, "datapool", "cp", importTestData(1))
		})
	}

	t.Run("backup-import", func(t *testing.T) {
		f := newImportTestFixture(t)
		pool := loadPool(t, f, defaults)

		devices := map[string]map[string]string{
			"root": {"type": "disk", "path": "/", "pool": "rootpool"},
			"data": {"type": "disk", "pool": "datapool", "source": "data", "dependent": "true"},
		}

		info := importTestInfo(devices, devices, []importTestVolume{{"data", "datapool", "data"}})
		tarball := importTestTarball(t, map[string][]byte{
			"backup/data/volume.img":              importTestData(3),
			"backup/data/volume-snapshots/s0.img": importTestData(4),
		})

		_, _, err := f.rootPool.CreateInstanceFromBackup(info, tarball, nil)
		require.NoError(t, err)

		requireConfig(t, pool, "data", dependentConfig)
		f.requireVolumeData(t, "datapool", "data", importTestData(3))
		f.requireVolumeData(t, "datapool", "data/s0", importTestData(4))
	})

	creates := []struct {
		name        string
		poolConfig  map[string]string
		contentType drivers.ContentType
		config      map[string]string
		want        map[string]string
		err         string
	}{
		{
			name:        "create-plain",
			poolConfig:  defaults,
			contentType: drivers.ContentTypeBlock,
			config:      map[string]string{},
			want:        map[string]string{"snapshots.schedule": "@daily", "snapshots.expiry": "1w", "snapshots.expiry.manual": "2w", "snapshots.pattern": "snap%d", "security.shared": "true", "size": "8192"},
		},
		{
			name:        "create-dependent-fs",
			poolConfig:  defaults,
			contentType: drivers.ContentTypeFS,
			config:      map[string]string{"dependent": "true"},
			want:        dependentConfig,
		},
		{
			name:        "create-dependent-shared-false",
			poolConfig:  sharedFalse,
			contentType: drivers.ContentTypeBlock,
			config:      map[string]string{"dependent": "true"},
			want:        map[string]string{"dependent": "true", "security.shared": "false", "size": "8192"},
		},
		{
			name:        "create-explicit-snapshots",
			poolConfig:  map[string]string{},
			contentType: drivers.ContentTypeBlock,
			config:      map[string]string{"dependent": "true", "snapshots.schedule": "@weekly"},
			err:         `Dependent disk may not have a "snapshots.schedule" config`,
		},
		{
			name:        "create-explicit-shared",
			poolConfig:  map[string]string{},
			contentType: drivers.ContentTypeBlock,
			config:      map[string]string{"dependent": "true", "security.shared": "true"},
			err:         "dependent and security.shared are mutually exclusive",
		},
	}

	for _, c := range creates {
		t.Run(c.name, func(t *testing.T) {
			f := newImportTestFixture(t)
			pool := loadPool(t, f, c.poolConfig)

			err := VolumeDBCreate(pool, api.ProjectDefaultName, c.name, "", drivers.VolumeTypeCustom, false, c.config, time.Now(), time.Time{}, c.contentType, true, false)
			if c.err != "" {
				require.EqualError(t, err, c.err)
				f.requireNoVolume(t, "datapool", c.name)
				return
			}

			require.NoError(t, err)
			requireConfig(t, pool, c.name, c.want)
		})
	}
}
