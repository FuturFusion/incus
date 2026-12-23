//go:build linux && cgo && !agent

package storage

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/internal/server/db/cluster"
	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/project"
	"github.com/lxc/incus/v7/internal/server/response"
	"github.com/lxc/incus/v7/internal/server/state"
	"github.com/lxc/incus/v7/internal/server/storage/drivers"
	"github.com/lxc/incus/v7/shared/api"
)

var errRefresh545Root = errors.New("injected root refresh failure")

// refresh545RootDriver records root refreshes and writes the head and snapshot data a refresh would.
type refresh545RootDriver struct {
	drivers.Driver

	refreshErr   error
	refreshCalls int
}

// RefreshVolume records the call, then writes the head and each snapshot's data unless an error is injected.
func (d *refresh545RootDriver) RefreshVolume(vol drivers.Volume, _ drivers.Volume, srcSnapshots []drivers.Volume, _ bool, _ *operations.Operation) error {
	d.refreshCalls++
	if d.refreshErr != nil {
		return d.refreshErr
	}

	err := os.WriteFile(filepath.Join(vol.MountPath(), "refreshed"), []byte("R"), 0o600)
	if err != nil {
		return err
	}

	for _, srcSnap := range srcSnapshots {
		_, snapName, _ := api.GetParentAndSnapshotName(srcSnap.Name())
		err = os.MkdirAll(refresh545SnapshotPath(snapName), 0o700)
		if err != nil {
			return err
		}
	}

	return nil
}

// refresh545SnapshotPath returns the storage directory of the target's container snapshot.
func refresh545SnapshotPath(snapName string) string {
	return drivers.GetVolumeMountPath("rootpool", drivers.VolumeTypeContainer, drivers.GetSnapshotVolumeName(project.Instance(api.ProjectDefaultName, "v2"), snapName))
}

// refresh545Instance is a container on rootpool with the dependent disk "data".
type refresh545Instance struct {
	instance.Instance

	name        string
	first       string // Volume of a dependent disk refreshed before "data", if any.
	volume      string
	snapshots   []instance.Instance
	templateErr error
}

// Name returns the instance's name.
func (i *refresh545Instance) Name() string { return i.name }

// Project returns the default project.
func (i *refresh545Instance) Project() api.Project { return api.Project{Name: api.ProjectDefaultName} }

// Type returns the container type.
func (i *refresh545Instance) Type() instancetype.Type { return instancetype.Container }

// IsSnapshot reports a parent instance.
func (i *refresh545Instance) IsSnapshot() bool { return false }

// IsRunning reports a stopped instance.
func (i *refresh545Instance) IsRunning() bool { return false }

// ID returns the fixture's instance ID.
func (i *refresh545Instance) ID() int { return 1 }

// ExpandedDevices returns the root disk and the dependent disks.
func (i *refresh545Instance) ExpandedDevices() deviceConfig.Devices {
	devices := deviceConfig.Devices{
		"root": {"type": "disk", "path": "/", "pool": "rootpool"},
		"data": {"type": "disk", "path": "/mnt", "pool": "datapool", "source": i.volume, "dependent": "true"},
	}

	if i.first != "" {
		devices["first"] = deviceConfig.Device{"type": "disk", "path": "/first", "pool": "datapool", "source": i.first, "dependent": "true"}
	}

	return devices
}

// LocalDevices returns the instance's devices.
func (i *refresh545Instance) LocalDevices() deviceConfig.Devices { return i.ExpandedDevices() }

// StoragePool returns the root pool.
func (i *refresh545Instance) StoragePool() (string, error) { return "rootpool", nil }

// ForEachDependentDiskType calls the action for the dependent disks, "first" first.
func (i *refresh545Instance) ForEachDependentDiskType(diskAction func(dev deviceConfig.DeviceNamed) error) error {
	if i.first != "" {
		err := diskAction(deviceConfig.DeviceNamed{Name: "first", Config: i.ExpandedDevices()["first"]})
		if err != nil {
			return err
		}
	}

	return diskAction(deviceConfig.DeviceNamed{Name: "data", Config: i.ExpandedDevices()["data"]})
}

// Render returns the API representation.
func (i *refresh545Instance) Render() (any, any, error) { return &api.Instance{Name: i.name}, "", nil }

// Profiles returns no profiles.
func (i *refresh545Instance) Profiles() []api.Profile { return nil }

// RunPath returns a run path without mirrored state.
func (i *refresh545Instance) RunPath() string {
	return filepath.Join(os.TempDir(), "incus-issue545-run")
}

// Snapshots returns the instance's snapshots.
func (i *refresh545Instance) Snapshots() ([]instance.Instance, error) { return i.snapshots, nil }

// DeferTemplateApply returns the injected error.
func (i *refresh545Instance) DeferTemplateApply(_ instance.TemplateTrigger) error {
	return i.templateErr
}

// refresh545Snapshot is a container snapshot of the source or the target.
type refresh545Snapshot struct {
	instance.Instance

	name string
}

// Name returns the snapshot's full name.
func (i *refresh545Snapshot) Name() string { return i.name }

// Project returns the default project.
func (i *refresh545Snapshot) Project() api.Project { return api.Project{Name: api.ProjectDefaultName} }

// Type returns the container type.
func (i *refresh545Snapshot) Type() instancetype.Type { return instancetype.Container }

// IsSnapshot reports a snapshot.
func (i *refresh545Snapshot) IsSnapshot() bool { return true }

// CreationDate returns the fixture's date.
func (i *refresh545Snapshot) CreationDate() time.Time { return time.Unix(1700000000, 0).UTC() }

// ExpiryDate returns no expiry.
func (i *refresh545Snapshot) ExpiryDate() time.Time { return time.Time{} }

// ExpandedDevices returns the root disk.
func (i *refresh545Snapshot) ExpandedDevices() deviceConfig.Devices {
	return deviceConfig.Devices{"root": {"type": "disk", "path": "/", "pool": "rootpool"}}
}

// Render returns the API representation.
func (i *refresh545Snapshot) Render() (any, any, error) {
	_, snapName, _ := api.GetParentAndSnapshotName(i.name)
	return &api.InstanceSnapshot{Name: snapName}, "", nil
}

// refresh545Fixture is a same-pool container refresh of src into v2 on rootpool, with the dependent volumes
// srcvol -> dstvol on datapool and the source snapshot s1 that the target lacks.
type refresh545Fixture struct {
	*migrationCleanupFixture

	driver *refresh545RootDriver
	src    *refresh545Instance
	target *refresh545Instance
}

func newRefresh545Fixture(t *testing.T) *refresh545Fixture {
	t.Helper()

	base := newMigrationCleanupFixture(t, false)
	rootDriver := &refresh545RootDriver{Driver: base.rootDriver.Driver}
	base.root.driver = rootDriver

	f := &refresh545Fixture{
		migrationCleanupFixture: base,
		driver:                  rootDriver,
		src:                     &refresh545Instance{name: "src", volume: "srcvol", snapshots: []instance.Instance{&refresh545Snapshot{name: "src/s1"}}},
		target:                  &refresh545Instance{name: "v2", volume: "dstvol", snapshots: []instance.Instance{&refresh545Snapshot{name: "v2/s1"}}},
	}

	created := time.Unix(1700000000, 0).UTC()
	err := f.s.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		for _, name := range []string{"v2", "src"} {
			_, err := tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, name, "", db.StoragePoolVolumeTypeContainer, f.root.id, map[string]string{}, db.StoragePoolVolumeContentTypeFS, created)
			if err != nil {
				return err
			}
		}

		_, err := tx.CreateStorageVolumeSnapshot(ctx, api.ProjectDefaultName, "src/s1", "", db.StoragePoolVolumeTypeContainer, f.root.id, map[string]string{}, created, time.Time{})
		if err != nil {
			return err
		}

		// The target instance, as the snapshot deletion loads it.
		member, err := tx.GetLocalNodeName(ctx)
		if err != nil {
			return err
		}

		_, err = cluster.CreateInstance(ctx, tx.Tx(), cluster.Instance{Project: api.ProjectDefaultName, Name: "v2", Node: member, Type: instancetype.Container, Architecture: 1, CreationDate: created})
		return err
	})
	require.NoError(t, err)

	f.createVolume(t, "datapool", "srcvol", importTestData('S'))
	f.createVolume(t, "datapool", "dstvol", importTestData('D'))
	f.createVolume(t, "datapool", "srcfirst", importTestData('F'))
	f.createVolume(t, "datapool", "dstfirst", importTestData('G'))

	for _, dir := range []string{
		drivers.GetVolumeMountPath("rootpool", drivers.VolumeTypeContainer, project.Instance(api.ProjectDefaultName, "v2")),
		filepath.Dir(InstancePath(instancetype.Container, api.ProjectDefaultName, "v2", false)),
	} {
		err = os.MkdirAll(dir, 0o700)
		require.NoError(t, err)
	}

	previousLoad := instance.Load
	instance.Load = func(_ *state.State, args db.InstanceArgs, _ api.Project) (instance.Instance, error) {
		if args.Name == f.target.name {
			return f.target, nil
		}

		return &customVolumeRefreshInstance{running: false}, nil
	}

	t.Cleanup(func() { instance.Load = previousLoad })

	return f
}

// requireSnapshot checks whether the target's snapshot s keeps its volume record and its storage.
func (f *refresh545Fixture) requireSnapshot(t *testing.T, s string, exists bool) {
	t.Helper()

	_, err := VolumeDBGet(f.root, api.ProjectDefaultName, "v2/"+s, drivers.VolumeTypeContainer)
	if exists {
		require.NoErrorf(t, err, "Snapshot %q lost its volume record", s)
	} else {
		require.Truef(t, response.IsNotFoundError(err), "Snapshot %q kept its volume record: %v", s, err)
	}

	_, err = os.Stat(refresh545SnapshotPath(s))
	if exists {
		require.NoErrorf(t, err, "Snapshot %q lost its storage", s)
	} else {
		require.Truef(t, errors.Is(err, os.ErrNotExist), "Snapshot %q kept its storage without a record: %v", s, err)
	}
}

func issue733PoolLimit(t *testing.T, f *importTestFixture, pool string, limit string) {
	t.Helper()

	err := f.s.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		id, err := cluster.GetProjectID(ctx, tx.Tx(), api.ProjectDefaultName)
		if err != nil {
			return err
		}

		return cluster.CreateProjectConfig(ctx, tx.Tx(), id, map[string]string{"limits.disk.pool." + pool: limit})
	})
	require.NoError(t, err)
}

func TestCheckLimitsVolumeSizes(t *testing.T) {
	f := newImportTestFixture(t)
	pool := issue644Setup(t, f, "datapool", map[string]string{"moved": "1MiB", "dst": "1MiB"})
	issue733PoolLimit(t, f, "datapool", "2MiB")

	moved, err := VolumeDBGet(pool, api.ProjectDefaultName, "moved", drivers.VolumeTypeCustom)
	require.NoError(t, err)
	dst, err := VolumeDBGet(pool, api.ProjectDefaultName, "dst", drivers.VolumeTypeCustom)
	require.NoError(t, err)

	check := func(size string) error {
		return f.s.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
			return project.CheckLimits(tx, api.ProjectDefaultName, moved.ID, map[int64]string{dst.ID: size})
		})
	}

	require.NoError(t, check("2MiB"))
	require.ErrorContains(t, check("3MiB"), `Reached maximum aggregate value "2MiB" for "limits.disk.pool.datapool"`)
	recorded, _ := issue644Sizes(t, pool, "dst")
	require.Equal(t, "1MiB", recorded)
}

func TestCheckInstanceRefreshDependentsLimit(t *testing.T) {
	f := newImportTestFixture(t)
	pool := issue644Setup(t, f, "datapool", map[string]string{"srcvol": "2MiB", "srcfirst": "2MiB", "dstvol": "1MiB", "dstfirst": "1MiB"})
	issue733PoolLimit(t, f, "datapool", "7MiB")

	// The four volumes use 6MiB. Either disk can grow by 1MiB.
	src := &refresh545Instance{name: "src", volume: "srcvol"}
	dst := &refresh545Instance{name: "v2", volume: "dstvol"}
	require.NoError(t, CheckInstanceRefreshDependents(f.s, dst, src, false))

	src.first = "srcfirst"
	dst.first = "dstfirst"
	err := CheckInstanceRefreshDependents(f.s, dst, src, false)
	require.ErrorContains(t, err, `Reached maximum aggregate value "7MiB" for "limits.disk.pool.datapool"`)

	for _, name := range []string{dst.first, dst.volume} {
		recorded, file := issue644Sizes(t, pool, name)
		require.Equal(t, "1MiB", recorded)
		require.EqualValues(t, 1, file)
	}
}

// TestRefreshInstanceSnapshotsFollowDependents checks what a same-pool instance refresh keeps when it fails.
func TestRefreshInstanceSnapshotsFollowDependents(t *testing.T) {
	t.Run("dependent_failure_removes_new_snapshot", func(t *testing.T) {
		f := newRefresh545Fixture(t)
		f.src.first = "srcfirst"
		f.target.first = "dstfirst"

		// The source dependent volume has a record but no data, so its copy fails after the root and the first one.
		err := os.Remove(importTestDiskPath("datapool", "srcvol"))
		require.NoError(t, err)

		err = f.root.RefreshInstance(f.target, f.src, f.src.snapshots, false, &operations.Operation{})
		require.Equal(t, 1, f.driver.refreshCalls)
		f.requireSnapshot(t, "s1", false)
		f.requireVolumeData(t, "datapool", "dstfirst", importTestData('F'))
		require.ErrorContains(t, err, `Failed refreshing dependent volume "dstvol" of instance "v2" after refreshing the root volume and dependent volumes "dstfirst", that volume may be partially refreshed: `)

		// The refreshed head stays, the error says so.
		_, err = os.Stat(filepath.Join(drivers.GetVolumeMountPath("rootpool", drivers.VolumeTypeContainer, project.Instance(api.ProjectDefaultName, "v2")), "refreshed"))
		require.NoError(t, err)
	})

	t.Run("tail_failure_keeps_snapshots", func(t *testing.T) {
		f := newRefresh545Fixture(t)
		f.target.templateErr = errors.New("injected template failure")

		err := f.root.RefreshInstance(f.target, f.src, f.src.snapshots, false, &operations.Operation{})
		f.requireVolumeData(t, "datapool", "dstvol", importTestData('S'))
		f.requireSnapshot(t, "s1", true)
		require.EqualError(t, err, `Failed completing the refresh of instance "v2" after refreshing its volumes: injected template failure`)
	})

	t.Run("repaired_record_kept", func(t *testing.T) {
		f := newRefresh545Fixture(t)
		f.driver.refreshErr = errRefresh545Root

		// The target's existing snapshot s0 lost its volume record, the refresh re-creates it.
		f.target.snapshots = append([]instance.Instance{&refresh545Snapshot{name: "v2/s0"}}, f.target.snapshots...)
		err := os.MkdirAll(refresh545SnapshotPath("s0"), 0o700)
		require.NoError(t, err)

		err = f.root.RefreshInstance(f.target, f.src, f.src.snapshots, false, &operations.Operation{})
		require.ErrorIs(t, err, errRefresh545Root)
		f.requireSnapshot(t, "s0", true)
		f.requireSnapshot(t, "s1", false)
		f.requireVolumeData(t, "datapool", "dstvol", importTestData('D'))
	})

	t.Run("success", func(t *testing.T) {
		f := newRefresh545Fixture(t)

		err := f.root.RefreshInstance(f.target, f.src, f.src.snapshots, false, &operations.Operation{})
		require.NoError(t, err)
		f.requireVolumeData(t, "datapool", "dstvol", importTestData('S'))
		f.requireSnapshot(t, "s1", true)
	})
}
