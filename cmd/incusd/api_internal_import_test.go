package main

import (
	"context"
	"maps"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/suite"
	"go.yaml.in/yaml/v4"

	"github.com/lxc/incus/v7/internal/server/backup"
	backupConfig "github.com/lxc/incus/v7/internal/server/backup/config"
	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/internal/server/db/cluster"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/project"
	storageDrivers "github.com/lxc/incus/v7/internal/server/storage/drivers"
	"github.com/lxc/incus/v7/shared/api"
)

type importDeviceOverrideTestSuite struct {
	daemonTestSuite
}

func TestImportDeviceOverrideTestSuite(t *testing.T) {
	suite.Run(t, &importDeviceOverrideTestSuite{})
}

// TestDeviceOverrides checks that an import override of a profile device starts from the device the profiles supply.
func (s *importDeviceOverrideTestSuite) TestDeviceOverrides() {
	ctx := context.Background()
	st := s.d.State()

	profileDevices := map[string]map[string]string{
		"root": {"type": "disk", "path": "/", "pool": daemonTestSuiteDefaultStoragePool},
		"eth0": {"type": "nic", "nictype": "bridged", "parent": "br0", "name": "eth0", "mtu": "1400", "user.origin": "profile"},
		"eth9": {"type": "none", "user.origin": "profile"},
	}

	// cloneDevices returns a deep copy of a device map, empty values included.
	cloneDevices := func(devices map[string]map[string]string) map[string]map[string]string {
		clone := make(map[string]map[string]string, len(devices))
		for name, device := range devices {
			clone[name] = maps.Clone(device)
		}

		return clone
	}

	// withKeys returns a copy of a device with the given keys set, and the keys with an empty value removed.
	withKeys := func(device map[string]string, keys map[string]string) map[string]string {
		result := maps.Clone(device)
		for key, value := range keys {
			if value == "" {
				delete(result, key)
				continue
			}

			result[key] = value
		}

		return result
	}

	// readProfileDevices returns the devices stored in the default profile.
	readProfileDevices := func() (map[string]map[string]string, error) {
		var devices map[string]map[string]string
		err := st.DB.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
			profile, err := cluster.GetProfile(ctx, tx.Tx(), api.ProjectDefaultName, "default")
			if err != nil {
				return err
			}

			dbDevices, err := cluster.GetProfileDevices(ctx, tx.Tx(), profile.ID)
			if err != nil {
				return err
			}

			devices = cluster.DevicesToAPI(dbDevices)
			return nil
		})

		return devices, err
	}

	err := st.DB.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
		profile, err := cluster.GetProfile(ctx, tx.Tx(), api.ProjectDefaultName, "default")
		if err != nil {
			return err
		}

		devices, err := cluster.APIToDevices(cloneDevices(profileDevices))
		if err != nil {
			return err
		}

		return cluster.UpdateProfileDevices(ctx, tx.Tx(), int64(profile.ID), devices)
	})
	s.Require().NoError(err)

	// The backup was exported where the profile's eth0 had another MTU, so a base taken from the backup shows.
	backupEth0 := withKeys(profileDevices["eth0"], map[string]string{"mtu": "1300"})
	helperRoot := withKeys(profileDevices["root"], map[string]string{"size": "15GiB", "user.r": "1"})

	rows := []struct {
		name       string
		local      map[string]map[string]string
		backupRoot map[string]string
		overrides  map[string]map[string]string
		wantLocal  map[string]map[string]string
	}{
		{
			name:      "profile-set",
			overrides: map[string]map[string]string{"eth0": {"ipv4.address": "10.0.0.10/24"}},
			wantLocal: map[string]map[string]string{"eth0": withKeys(profileDevices["eth0"], map[string]string{"ipv4.address": "10.0.0.10/24"})},
		},
		{
			name:      "profile-unset",
			overrides: map[string]map[string]string{"eth0": {"mtu": ""}},
			wantLocal: map[string]map[string]string{"eth0": withKeys(profileDevices["eth0"], map[string]string{"mtu": ""})},
		},
		{
			name:      "profile-root-size",
			overrides: map[string]map[string]string{"root": {"size": "10GiB"}},
			wantLocal: map[string]map[string]string{"root": withKeys(profileDevices["root"], map[string]string{"size": "10GiB"})},
		},
		{
			name:      "profile-same-type",
			overrides: map[string]map[string]string{"eth0": {"type": "nic", "nictype": "bridged", "parent": "br1", "name": "eth0"}},
			wantLocal: map[string]map[string]string{"eth0": withKeys(profileDevices["eth0"], map[string]string{"parent": "br1"})},
		},
		{
			name:      "local-set-unset",
			local:     map[string]map[string]string{"eth0": {"type": "nic", "nictype": "bridged", "parent": "br1", "name": "eth0", "mtu": "1500"}},
			overrides: map[string]map[string]string{"eth0": {"ipv4.address": "10.0.1.10/24", "mtu": ""}},
			wantLocal: map[string]map[string]string{"eth0": {"type": "nic", "nictype": "bridged", "parent": "br1", "name": "eth0", "ipv4.address": "10.0.1.10/24"}},
		},
		{
			name:      "new-device",
			overrides: map[string]map[string]string{"marker": {"type": "none", "user.x": "y"}},
			wantLocal: map[string]map[string]string{"marker": {"type": "none", "user.x": "y"}},
		},
		{
			name: "profile-type-change",
			overrides: map[string]map[string]string{
				"eth0": {"type": "none"},
				"eth9": {"type": "nic", "nictype": "bridged", "parent": "br0", "name": "eth9"},
			},
			wantLocal: map[string]map[string]string{
				"eth0": {"type": "none"},
				"eth9": {"type": "nic", "nictype": "bridged", "parent": "br0", "name": "eth9"},
			},
		},
		{
			name:       "helper-root",
			backupRoot: helperRoot,
			overrides:  map[string]map[string]string{"root": {"size": "20GiB"}},
			wantLocal:  map[string]map[string]string{"root": withKeys(helperRoot, map[string]string{"size": "20GiB"})},
		},
	}

	for _, row := range rows {
		s.Run(row.name, func() {
			require := s.Require()
			instName := "import-" + row.name

			local := cloneDevices(row.local)
			if local == nil {
				local = map[string]map[string]string{}
			}

			expanded := cloneDevices(profileDevices)
			expanded["eth0"] = maps.Clone(backupEth0)
			if row.backupRoot != nil {
				expanded["root"] = maps.Clone(row.backupRoot)
			}

			maps.Copy(expanded, cloneDevices(row.local))

			conf := backupConfig.Config{
				Container: &api.Instance{
					Name: instName,
					Type: string(api.InstanceTypeContainer),
					InstancePut: api.InstancePut{
						Architecture: "x86_64",
						Profiles:     []string{"default"},
						Config:       map[string]string{},
						Devices:      local,
					},
					ExpandedConfig:  map[string]string{},
					ExpandedDevices: expanded,
				},
				Pool:   &api.StoragePool{Name: daemonTestSuiteDefaultStoragePool, Driver: "mock"},
				Volume: &api.StorageVolume{Name: instName, Type: "container"},
			}

			mountPath := storageDrivers.GetVolumeMountPath(daemonTestSuiteDefaultStoragePool, storageDrivers.VolumeTypeContainer, project.Instance(api.ProjectDefaultName, instName))
			require.NoError(os.MkdirAll(mountPath, 0o711))

			data, err := yaml.Dump(&conf, yaml.WithV2Defaults())
			require.NoError(err)
			require.NoError(os.WriteFile(filepath.Join(mountPath, "backup.yaml"), data, 0o600))

			overridesBefore := cloneDevices(row.overrides)

			err = internalImportFromBackup(ctx, st, api.ProjectDefaultName, instName, false, row.overrides, nil)
			require.NoError(err)

			inst, err := instance.LoadByProjectAndName(st, api.ProjectDefaultName, instName)
			require.NoError(err)

			wantExpanded := cloneDevices(profileDevices)
			maps.Copy(wantExpanded, cloneDevices(row.wantLocal))

			s.Equal(row.wantLocal, inst.LocalDevices().CloneNative(), "local devices")
			s.Equal(wantExpanded, inst.ExpandedDevices().CloneNative(), "expanded devices")
			s.Equal(overridesBefore, row.overrides, "request overrides")

			storedProfileDevices, err := readProfileDevices()
			require.NoError(err)
			s.Equal(profileDevices, storedProfileDevices, "default profile devices")
		})
	}
}

// TestConfigOverrides checks that an import config override applies whether or not the backup has an expanded config.
func (s *importDeviceOverrideTestSuite) TestConfigOverrides() {
	ctx := context.Background()
	st := s.d.State()

	// A missing expanded_config also stands for an empty one: the storage import rewrites backup.yaml and drops it.
	rows := []struct {
		name     string
		expanded map[string]string
		value    string
	}{
		{name: "unset-missing", value: ""},
		{name: "set-present", expanded: map[string]string{"user.a": "old", "user.keep": "keep"}, value: "1"},
		{name: "set-missing", value: "1"},
	}

	for _, row := range rows {
		s.Run(row.name, func() {
			require := s.Require()
			instName := "import-config-" + row.name

			conf := backupConfig.Config{
				Container: &api.Instance{
					Name: instName,
					Type: string(api.InstanceTypeContainer),
					InstancePut: api.InstancePut{
						Architecture: "x86_64",
						Profiles:     []string{"default"},
						Config:       map[string]string{"user.a": "old", "user.keep": "keep"},
						Devices:      map[string]map[string]string{"root": {"type": "disk", "path": "/", "pool": daemonTestSuiteDefaultStoragePool}},
					},
					ExpandedConfig: row.expanded,
				},
				Pool:   &api.StoragePool{Name: daemonTestSuiteDefaultStoragePool, Driver: "mock"},
				Volume: &api.StorageVolume{Name: instName, Type: "container"},
			}

			mountPath := storageDrivers.GetVolumeMountPath(daemonTestSuiteDefaultStoragePool, storageDrivers.VolumeTypeContainer, project.Instance(api.ProjectDefaultName, instName))
			require.NoError(os.MkdirAll(mountPath, 0o711))

			data, err := yaml.Dump(&conf, yaml.WithV2Defaults())
			require.NoError(err)

			backupPath := filepath.Join(mountPath, "backup.yaml")
			require.NoError(os.WriteFile(backupPath, data, 0o600))

			parsed, err := backup.ParseConfigYamlFile(backupPath)
			require.NoError(err)
			require.Equal(row.expanded == nil, parsed.Container.ExpandedConfig == nil, "parsed expanded config is nil")

			err = internalImportFromBackup(ctx, st, api.ProjectDefaultName, instName, false, nil, map[string]string{"user.a": row.value})
			require.NoError(err)

			inst, err := instance.LoadByProjectAndName(st, api.ProjectDefaultName, instName)
			require.NoError(err)

			value, found := inst.LocalConfig()["user.a"]
			s.Equal(row.value != "", found, "user.a present")
			s.Equal(row.value, value, "user.a")
			s.Equal("keep", inst.LocalConfig()["user.keep"], "user.keep")
		})
	}
}
