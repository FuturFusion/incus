package main

import (
	"context"
	"maps"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/suite"
	"go.yaml.in/yaml/v4"

	"github.com/lxc/incus/v7/internal/server/backup"
	backupConfig "github.com/lxc/incus/v7/internal/server/backup/config"
	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/internal/server/db/cluster"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/project"
	storageDrivers "github.com/lxc/incus/v7/internal/server/storage/drivers"
	internalUtil "github.com/lxc/incus/v7/internal/util"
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

// TestIdentity checks that an import is another instance next to the one its backup was taken of, and the same one otherwise.
func (s *importDeviceOverrideTestSuite) TestIdentity() {
	ctx := context.Background()
	st := s.d.State()

	const (
		backupUUID     = "11111111-1111-4111-8111-111111111111"
		backupInitID   = "22222222-2222-4222-8222-222222222222"
		otherUUID      = "33333333-3333-4333-8333-333333333333"
		backupHwaddr   = "10:66:6a:11:11:11"
		requestHwaddr  = "10:66:6a:22:22:22"
		requestInitID  = "44444444-4444-4444-8444-444444444444"
		restrictedText = "Project restrictions prevent setting the requested instance UUID"
	)

	// The volatile keys of a running container, with a template and a name that belong to its data.
	dataConfig := map[string]string{
		"user.keep":                 "keep",
		"volatile.apply_template":   "create",
		"volatile.eth0.name":        "eth0",
		"volatile.last_state.idmap": "[]",
	}

	backupOnly := map[string]string{
		"volatile.uuid":                    backupUUID,
		"volatile.cloud-init.instance-id":  backupInitID,
		"volatile.eth0.hwaddr":             backupHwaddr,
		"volatile.eth0.host_name":          "veth584",
		"volatile.eth0.last_state.created": "false",
		"volatile.last_state.power":        instance.PowerStateRunning,
	}

	merge := func(configs ...map[string]string) map[string]string {
		result := map[string]string{}
		for _, config := range configs {
			maps.Copy(result, config)
		}

		return result
	}

	err := st.DB.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
		_, err := cluster.CreateProject(ctx, tx.Tx(), cluster.Project{Name: "p2"})
		if err != nil {
			return err
		}

		id, err := cluster.CreateProject(ctx, tx.Tx(), cluster.Project{Name: "restricted"})
		if err != nil {
			return err
		}

		return cluster.CreateProjectConfig(ctx, tx.Tx(), id, map[string]string{"restricted": "true"})
	})
	s.Require().NoError(err)

	rows := []struct {
		name         string
		project      string
		original     string
		originalUUID string
		instName     string
		overrides    map[string]string
		failFirst    bool
		wantConfig   map[string]string
		wantErr      string
	}{
		{name: "new-name", original: "original", originalUUID: backupUUID, instName: "copy", wantConfig: dataConfig},
		{name: "other-project", project: "p2", original: "exported", originalUUID: backupUUID, instName: "exported", wantConfig: dataConfig},
		{name: "original-gone", instName: "exported", wantConfig: merge(dataConfig, backupOnly)},
		{name: "original-gone-new-name", instName: "renamed", wantConfig: merge(dataConfig, backupOnly)},
		{name: "original-gone-after-failed-import", instName: "retried", failFirst: true, wantConfig: merge(dataConfig, backupOnly)},
		{name: "unrelated-instance", original: "unrelated", originalUUID: otherUUID, instName: "copy", wantConfig: merge(dataConfig, backupOnly)},
		{
			name: "overrides", original: "original", originalUUID: backupUUID, instName: "copy",
			overrides:  map[string]string{"volatile.uuid": backupUUID, "volatile.eth0.hwaddr": requestHwaddr, "volatile.cloud-init.instance-id": requestInitID},
			wantConfig: merge(dataConfig, map[string]string{"volatile.uuid": backupUUID, "volatile.eth0.hwaddr": requestHwaddr, "volatile.cloud-init.instance-id": requestInitID}),
		},
		{
			name: "other-uuid-override", original: "original", originalUUID: backupUUID, instName: "copy",
			overrides:  map[string]string{"volatile.uuid": otherUUID},
			wantConfig: merge(dataConfig, map[string]string{"volatile.uuid": otherUUID}),
		},
		{name: "restricted-override", project: "restricted", instName: "copy", overrides: map[string]string{"volatile.uuid": otherUUID}, wantErr: restrictedText},
	}

	for _, row := range rows {
		s.Run(row.name, func() {
			require := s.Require()
			projectName := row.project
			if projectName == "" {
				projectName = api.ProjectDefaultName
			}

			if row.original != "" {
				var originalID int64
				err := st.DB.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
					var err error
					originalID, err = cluster.CreateInstance(ctx, tx.Tx(), cluster.Instance{Project: api.ProjectDefaultName, Name: row.original, Node: st.ServerName, Type: instancetype.Container, Architecture: 1, CreationDate: time.Now()})
					if err != nil {
						return err
					}

					return cluster.CreateInstanceConfig(ctx, tx.Tx(), originalID, map[string]string{"volatile.uuid": row.originalUUID})
				})
				require.NoError(err)

				defer func() {
					s.NoError(st.DB.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
						return cluster.DeleteInstance(ctx, tx.Tx(), api.ProjectDefaultName, row.original)
					}))
				}()
			}

			config := merge(dataConfig, backupOnly)
			conf := backupConfig.Config{
				Container: &api.Instance{
					Name: "exported",
					Type: string(api.InstanceTypeContainer),
					InstancePut: api.InstancePut{
						Architecture: "x86_64",
						Profiles:     []string{"default"},
						Config:       config,
						Devices:      map[string]map[string]string{"root": {"type": "disk", "path": "/", "pool": daemonTestSuiteDefaultStoragePool}},
					},
					ExpandedConfig: maps.Clone(config),
				},
				Pool:   &api.StoragePool{Name: daemonTestSuiteDefaultStoragePool, Driver: "mock"},
				Volume: &api.StorageVolume{Name: "exported", Type: "container"},
			}

			mountPath := storageDrivers.GetVolumeMountPath(daemonTestSuiteDefaultStoragePool, storageDrivers.VolumeTypeContainer, project.Instance(projectName, row.instName))
			require.NoError(os.MkdirAll(mountPath, 0o711))
			defer func() { s.NoError(os.RemoveAll(mountPath)) }()

			data, err := yaml.Dump(&conf, yaml.WithV2Defaults())
			require.NoError(err)
			require.NoError(os.WriteFile(filepath.Join(mountPath, "backup.yaml"), data, 0o600))

			if row.failFirst {
				// Without the directory of the instance links, the import fails after it has created its record.
				links := internalUtil.VarPath("containers")
				require.NoError(os.Rename(links, links+".away"))
				err = internalImportFromBackup(ctx, st, projectName, row.instName, true, nil, nil)
				require.NoError(os.Rename(links+".away", links))
				require.ErrorIs(err, os.ErrNotExist)
			}

			err = internalImportFromBackup(ctx, st, projectName, row.instName, true, nil, row.overrides)
			if row.wantErr != "" {
				require.EqualError(err, row.wantErr)
				_, err = instance.LoadByProjectAndName(st, projectName, row.instName)
				require.Error(err)
				return
			}

			require.NoError(err)

			inst, err := instance.LoadByProjectAndName(st, projectName, row.instName)
			require.NoError(err)
			defer func() { s.NoError(inst.Delete(true, false)) }()

			// The server's own keys: the generation follows the UUID, and the idmap is allocated anew.
			got := maps.Clone(inst.LocalConfig())
			s.Equal(got["volatile.uuid"], got["volatile.uuid.generation"], "generation")
			for _, key := range []string{"volatile.uuid.generation", "volatile.idmap.base", "volatile.idmap.next"} {
				delete(got, key)
			}

			for key, backupValue := range map[string]string{"volatile.uuid": backupUUID, "volatile.cloud-init.instance-id": backupInitID} {
				_, ok := row.wantConfig[key]
				if ok {
					continue
				}

				s.NotEmpty(got[key], key)
				s.NotEqual(backupValue, got[key], key)
				delete(got, key)
			}

			s.Equal(row.wantConfig, got, "stored config")
		})
	}
}
