//go:build linux && cgo && !agent

package storage

import (
	"archive/tar"
	"bytes"
	"context"
	"errors"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.yaml.in/yaml/v4"

	"github.com/lxc/incus/v7/internal/server/auth"
	"github.com/lxc/incus/v7/internal/server/backup"
	backupConfig "github.com/lxc/incus/v7/internal/server/backup/config"
	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/internal/server/events"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/project"
	"github.com/lxc/incus/v7/internal/server/response"
	"github.com/lxc/incus/v7/internal/server/state"
	"github.com/lxc/incus/v7/internal/server/storage/drivers"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/logger"
)

// importTestData returns the content of a test volume, one block boundary of the given byte.
func importTestData(value byte) []byte {
	return bytes.Repeat([]byte{value}, drivers.MinBlockBoundary)
}

// importTestDiskPath returns the image file of a custom block volume or volume snapshot on a dir pool.
func importTestDiskPath(poolName string, volName string) string {
	return filepath.Join(drivers.GetVolumeMountPath(poolName, drivers.VolumeTypeCustom, project.StorageVolume(api.ProjectDefaultName, volName)), "root.img")
}

// setImportDeviceOverrides sets the import's device overrides, on trees whose backup info has that field.
func setImportDeviceOverrides(info *backup.Info, overrides map[string]map[string]string) {
	field := reflect.ValueOf(info).Elem().FieldByName("DeviceOverrides")
	if field.IsValid() {
		field.Set(reflect.ValueOf(overrides))
	}
}

// importTestVolume is a dependent disk of the backed up instance.
type importTestVolume struct {
	device string
	pool   string
	name   string
}

// importTestInfo returns the backup of VM v1, to be imported as v2, with snapshot s0 and the given dependent volumes.
func importTestInfo(devices map[string]map[string]string, snapshotDevices map[string]map[string]string, volumes []importTestVolume) backup.Info {
	dependentVolumes := make([]*backupConfig.Config, 0, len(volumes))
	for _, vol := range volumes {
		dependentVolumes = append(dependentVolumes, &backupConfig.Config{
			Pool:            &api.StoragePool{Name: vol.pool, Driver: "dir"},
			Volume:          &api.StorageVolume{Name: vol.name, Type: "custom", ContentType: "block", StorageVolumePut: api.StorageVolumePut{Config: map[string]string{"dependent": "true"}}},
			VolumeSnapshots: []*api.StorageVolumeSnapshot{{Name: "s0", ContentType: "block"}},
		})
	}

	optimized := false

	return backup.Info{
		Project:          api.ProjectDefaultName,
		Name:             "v2",
		Backend:          "dir",
		Pool:             "rootpool",
		Snapshots:        []string{"s0"},
		OptimizedStorage: &optimized,
		OptimizedHeader:  &optimized,
		Type:             backup.TypeVM,
		Config: &backupConfig.Config{
			Container: &api.Instance{
				Name:            "v1",
				Type:            string(api.InstanceTypeVM),
				InstancePut:     api.InstancePut{Devices: devices},
				ExpandedDevices: devices,
			},
			Snapshots:        []*api.InstanceSnapshot{{Name: "s0", Devices: snapshotDevices, ExpandedDevices: snapshotDevices}},
			Pool:             &api.StoragePool{Name: "rootpool", Driver: "dir"},
			Volume:           &api.StorageVolume{Name: "v1", Type: "virtual-machine", ContentType: "block"},
			DependentVolumes: dependentVolumes,
		},
	}
}

// importTestTarball returns an uncompressed backup tarball holding the given files.
func importTestTarball(t *testing.T, files map[string][]byte) *bytes.Reader {
	t.Helper()

	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	for _, name := range slices.Sorted(maps.Keys(files)) {
		err := tw.WriteHeader(&tar.Header{Name: name, Mode: 0o600, Size: int64(len(files[name])), Typeflag: tar.TypeReg})
		require.NoError(t, err)

		_, err = tw.Write(files[name])
		require.NoError(t, err)
	}

	err := tw.Close()
	require.NoError(t, err)

	return bytes.NewReader(buf.Bytes())
}

// importTestFixture is a state with a mocked root pool and real dir pools for the dependent volumes.
type importTestFixture struct {
	s        *state.State
	rootPool Pool
	poolIDs  map[string]int64
}

// newImportTestFixture sets up the pools rootpool, datapool and otherpool for an import of v2.
func newImportTestFixture(t *testing.T) *importTestFixture {
	t.Helper()

	t.Setenv("INCUS_DIR", t.TempDir())

	s, cleanup := state.NewTestState(t)
	t.Cleanup(cleanup)
	s.Events = events.NewServer(false, false, nil)

	authorizer, err := auth.LoadAuthorizer(context.Background(), auth.DriverAllow, logger.Log, nil)
	require.NoError(t, err)
	s.Authorizer = authorizer

	previousRemoteDrivers := db.StorageRemoteDriverNames
	db.StorageRemoteDriverNames = func() []string { return nil }
	t.Cleanup(func() { db.StorageRemoteDriverNames = previousRemoteDrivers })

	f := &importTestFixture{s: s, poolIDs: map[string]int64{}}

	var rootPoolInfo *api.StoragePool
	var rootPoolMembers map[int64]db.StoragePoolNode

	err = s.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		for _, name := range []string{"rootpool", "datapool", "otherpool"} {
			poolID, err := tx.CreateStoragePool(ctx, name, "", "dir", nil)
			if err != nil {
				return err
			}

			err = tx.StoragePoolCreated(name)
			if err != nil {
				return err
			}

			f.poolIDs[name] = poolID
		}

		var err error
		_, rootPoolInfo, rootPoolMembers, err = tx.GetStoragePoolInAnyState(ctx, "rootpool")

		return err
	})
	require.NoError(t, err)

	f.rootPool, err = LoadByRecord(s, f.poolIDs["rootpool"], *rootPoolInfo, rootPoolMembers)
	require.NoError(t, err)

	// Keep the root driver mocked while dependent pools use real dir storage.
	s.OS.MockMode = false

	// The mock root driver creates nothing, the import walks the mount and links it.
	dirs := []string{f.rootMountPath(), filepath.Dir(InstancePath(instancetype.VM, api.ProjectDefaultName, "v2", false)), filepath.Dir(InstancePath(instancetype.VM, api.ProjectDefaultName, "v2", true))}

	// The dir pools aren't mounted, so give them the directories a mount would have.
	for _, name := range []string{"datapool", "otherpool"} {
		dirs = append(dirs, filepath.Join(drivers.GetPoolMountPath(name), "custom"), filepath.Join(drivers.GetPoolMountPath(name), "custom-snapshots"))
	}

	for _, dir := range dirs {
		err = os.MkdirAll(dir, 0o700)
		require.NoError(t, err)
	}

	return f
}

// rootMountPath returns the mount path of the imported instance's root volume.
func (f *importTestFixture) rootMountPath() string {
	return drivers.GetVolumeMountPath("rootpool", drivers.VolumeTypeVM, project.Instance(api.ProjectDefaultName, "v2"))
}

// createVolume adds an existing custom block volume holding data.
func (f *importTestFixture) createVolume(t *testing.T, poolName string, name string, data []byte) {
	t.Helper()

	err := f.s.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		_, err := tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, name, "", db.StoragePoolVolumeTypeCustom, f.poolIDs[poolName], map[string]string{"dependent": "true"}, db.StoragePoolVolumeContentTypeBlock, time.Now())
		return err
	})
	require.NoError(t, err)

	path := importTestDiskPath(poolName, name)
	err = os.MkdirAll(filepath.Dir(path), 0o700)
	require.NoError(t, err)

	err = os.WriteFile(path, data, 0o600)
	require.NoError(t, err)
}

// volumeExists reports whether the custom volume or volume snapshot has a database record.
func (f *importTestFixture) volumeExists(t *testing.T, poolName string, name string) bool {
	t.Helper()

	pool, err := LoadByName(f.s, poolName)
	require.NoError(t, err)

	_, err = VolumeDBGet(pool, api.ProjectDefaultName, name, drivers.VolumeTypeCustom)
	if response.IsNotFoundError(err) {
		return false
	}

	require.NoError(t, err)

	return true
}

// requireVolumeData checks that the custom volume or volume snapshot exists and holds data.
func (f *importTestFixture) requireVolumeData(t *testing.T, poolName string, name string, data []byte) {
	t.Helper()

	require.Truef(t, f.volumeExists(t, poolName, name), "Volume %q has no record in pool %q", name, poolName)

	got, err := os.ReadFile(importTestDiskPath(poolName, name))
	require.NoError(t, err)
	require.Truef(t, bytes.Equal(data, got), "Volume %q in pool %q holds bytes %v..., want %v...", name, poolName, got[:min(len(got), 4)], data[:4])
}

// requireNoVolume checks that neither the custom volume nor its snapshot s0 has a record or a directory.
func (f *importTestFixture) requireNoVolume(t *testing.T, poolName string, name string) {
	t.Helper()

	for _, volName := range []string{name, name + "/s0"} {
		require.Falsef(t, f.volumeExists(t, poolName, volName), "Volume %q was left in pool %q", volName, poolName)

		_, err := os.Stat(filepath.Dir(importTestDiskPath(poolName, volName)))
		require.Truef(t, errors.Is(err, fs.ErrNotExist), "Volume %q left a directory in pool %q", volName, poolName)
	}
}

// TestCreateInstanceFromBackupDependentVolumes checks where an instance import creates its dependent volumes.
func TestCreateInstanceFromBackupDependentVolumes(t *testing.T) {
	rootDisk := map[string]string{"type": "disk", "path": "/", "pool": "rootpool"}

	t.Run("rename", func(t *testing.T) {
		f := newImportTestFixture(t)
		f.createVolume(t, "datapool", "data", importTestData(1))
		f.createVolume(t, "datapool", "logs", importTestData(2))

		devices := map[string]map[string]string{
			"root": rootDisk,
			"data": {"type": "disk", "pool": "datapool", "source": "data", "dependent": "true"},
			"logs": {"type": "disk", "pool": "datapool", "source": "logs", "dependent": "true"},
		}

		snapshotDevices := map[string]map[string]string{
			"root":     rootDisk,
			"old-data": {"type": "disk", "pool": "datapool", "source": "data/sub", "dependent": "true"},
			"logs":     {"type": "disk", "pool": "datapool", "source": "logs", "dependent": "true"},
			"data":     {"type": "disk", "pool": "datapool", "source": "replaced", "dependent": "true"},
			"plain":    {"type": "disk", "pool": "datapool", "source": "data"},
		}

		info := importTestInfo(devices, snapshotDevices, []importTestVolume{{"data", "datapool", "data"}, {"logs", "datapool", "logs"}})
		setImportDeviceOverrides(&info, map[string]map[string]string{"data": {"source": "data2"}, "logs": {"pool": "otherpool"}})

		// The extracted root volume holds the backup.yaml the import rewrites.
		yamlData, err := yaml.Dump(info.Config, yaml.WithV2Defaults())
		require.NoError(t, err)
		err = os.WriteFile(filepath.Join(f.rootMountPath(), "backup.yaml"), yamlData, 0o600)
		require.NoError(t, err)

		tarball := importTestTarball(t, map[string][]byte{
			"backup/data/volume.img":              importTestData(3),
			"backup/data/volume-snapshots/s0.img": importTestData(4),
			"backup/logs/volume.img":              importTestData(5),
			"backup/logs/volume-snapshots/s0.img": importTestData(6),
		})

		_, _, err = f.rootPool.CreateInstanceFromBackup(info, tarball, nil)
		require.NoError(t, err)

		f.requireVolumeData(t, "datapool", "data2", importTestData(3))
		f.requireVolumeData(t, "datapool", "data2/s0", importTestData(4))
		f.requireVolumeData(t, "otherpool", "logs", importTestData(5))
		f.requireVolumeData(t, "otherpool", "logs/s0", importTestData(6))
		f.requireVolumeData(t, "datapool", "data", importTestData(1))
		f.requireVolumeData(t, "datapool", "logs", importTestData(2))

		conf, err := backup.ParseConfigYamlFile(filepath.Join(f.rootMountPath(), "backup.yaml"))
		require.NoError(t, err)
		require.Len(t, conf.Snapshots, 1)

		// Only the references to an imported volume follow it, whatever the device name.
		want := map[string][2]string{
			"old-data": {"datapool", "data2/sub"},
			"logs":     {"otherpool", "logs"},
			"data":     {"datapool", "replaced"},
			"plain":    {"datapool", "data"},
		}

		for _, snapDevices := range []map[string]map[string]string{conf.Snapshots[0].Devices, conf.Snapshots[0].ExpandedDevices} {
			for devName, poolAndSource := range want {
				require.Equalf(t, poolAndSource[0], snapDevices[devName]["pool"], "Pool of snapshot device %q", devName)
				require.Equalf(t, poolAndSource[1], snapDevices[devName]["source"], "Source of snapshot device %q", devName)
			}
		}
	})

	t.Run("refused", func(t *testing.T) {
		refusals := []struct {
			name      string
			volumes   []importTestVolume
			overrides map[string]map[string]string
			absent    []string
			err       string
		}{
			{
				name:    "existing",
				volumes: []importTestVolume{{"data", "datapool", "data"}},
				err:     `Volume "data" of dependent disk "data" already exists in pool "datapool"`,
			},
			{
				name:      "duplicate",
				volumes:   []importTestVolume{{"a", "datapool", "a"}, {"b", "datapool", "b"}},
				overrides: map[string]map[string]string{"a": {"source": "x"}, "b": {"source": "x"}},
				absent:    []string{"a", "b", "x"},
				err:       `Dependent disks "a" and "b" would both import volume "x" in pool "datapool"`,
			},
			{
				name:      "invalid",
				volumes:   []importTestVolume{{"a", "datapool", "a"}},
				overrides: map[string]map[string]string{"a": {"source": "../x"}},
				absent:    []string{"a"},
				err:       "Invalid dependent volume name",
			},
			{
				name:      "empty",
				volumes:   []importTestVolume{{"a", "datapool", "a"}},
				overrides: map[string]map[string]string{"a": {"source": ""}},
				absent:    []string{"a"},
				err:       `Dependent disk "a" needs a non-empty "source" override`,
			},
		}

		for _, refusal := range refusals {
			t.Run(refusal.name, func(t *testing.T) {
				f := newImportTestFixture(t)
				f.createVolume(t, "datapool", "data", importTestData(1))

				// A free volume comes first and its data is missing, so creating it before the checks fails differently.
				volumes := append([]importTestVolume{{"free", "datapool", "free"}}, refusal.volumes...)
				devices := map[string]map[string]string{"root": rootDisk}
				files := map[string][]byte{}
				for _, vol := range volumes {
					devices[vol.device] = map[string]string{"type": "disk", "pool": vol.pool, "source": vol.name, "dependent": "true"}
					if vol.device != "free" {
						files["backup/"+vol.device+"/volume.img"] = importTestData(2)
						files["backup/"+vol.device+"/volume-snapshots/s0.img"] = importTestData(3)
					}
				}

				info := importTestInfo(devices, map[string]map[string]string{"root": rootDisk}, volumes)
				setImportDeviceOverrides(&info, refusal.overrides)

				_, _, err := f.rootPool.CreateInstanceFromBackup(info, importTestTarball(t, files), nil)
				require.ErrorContains(t, err, refusal.err)

				for _, name := range append([]string{"free"}, refusal.absent...) {
					f.requireNoVolume(t, "datapool", name)
				}

				f.requireVolumeData(t, "datapool", "data", importTestData(1))
			})
		}
	})

	t.Run("cleanup", func(t *testing.T) {
		cleanups := []struct {
			name     string
			noRoot   bool
			noData   string
			err      string
			runHook  bool
			volNames []string
			renamed  string
		}{
			{name: "partial", noData: "two", err: `Could not find "backup/two/volume-snapshots/s0.img"`, volNames: []string{"one", "two"}},
			{name: "root", noRoot: true, err: "No root device could be found", volNames: []string{"one"}},
			{name: "hook", runHook: true, volNames: []string{"one"}, renamed: "one2"},
		}

		for _, cleanup := range cleanups {
			t.Run(cleanup.name, func(t *testing.T) {
				f := newImportTestFixture(t)

				// A renamed volume leaves its original in place, and the cleanup must not touch it.
				created := cleanup.volNames
				if cleanup.renamed != "" {
					f.createVolume(t, "datapool", cleanup.volNames[0], importTestData(1))
					created = []string{cleanup.renamed}
				}

				devices := map[string]map[string]string{}
				if !cleanup.noRoot {
					devices["root"] = rootDisk
				}

				volumes := []importTestVolume{}
				files := map[string][]byte{}
				for _, name := range cleanup.volNames {
					volumes = append(volumes, importTestVolume{name, "datapool", name})
					devices[name] = map[string]string{"type": "disk", "pool": "datapool", "source": name, "dependent": "true"}
					if name != cleanup.noData {
						files["backup/"+name+"/volume.img"] = importTestData(2)
						files["backup/"+name+"/volume-snapshots/s0.img"] = importTestData(3)
					}
				}

				info := importTestInfo(devices, devices, volumes)
				if cleanup.renamed != "" {
					setImportDeviceOverrides(&info, map[string]map[string]string{cleanup.volNames[0]: {"source": cleanup.renamed}})
				}

				_, revertHook, err := f.rootPool.CreateInstanceFromBackup(info, importTestTarball(t, files), nil)
				if cleanup.runHook {
					require.NoError(t, err)
					f.requireVolumeData(t, "datapool", created[0], importTestData(2))
					f.requireVolumeData(t, "datapool", created[0]+"/s0", importTestData(3))

					// The caller runs the hook when creating the instance fails later on.
					if revertHook != nil {
						revertHook()
					}
				} else {
					require.ErrorContains(t, err, cleanup.err)
				}

				for _, name := range created {
					f.requireNoVolume(t, "datapool", name)
				}

				if cleanup.renamed != "" {
					f.requireVolumeData(t, "datapool", cleanup.volNames[0], importTestData(1))
				}
			})
		}
	})
}
