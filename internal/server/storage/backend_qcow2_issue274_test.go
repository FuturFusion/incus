//go:build linux && cgo && !agent

package storage

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/linux"
	"github.com/lxc/incus/v7/internal/migration"
	backupConfig "github.com/lxc/incus/v7/internal/server/backup/config"
	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/operationlock"
	localMigration "github.com/lxc/incus/v7/internal/server/migration"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/state"
	"github.com/lxc/incus/v7/internal/server/storage/drivers"
	"github.com/lxc/incus/v7/shared/api"
)

// issue274Instance records the positional QEMU selections of live renames and exports on issue 256's running chain.
type issue274Instance struct {
	*issue256Instance
	stopped    bool
	calls      int
	selections []string
	errExport  error
}

// IsRunning reports whether the parent is running.
func (i *issue274Instance) IsRunning() bool {
	return !i.stopped
}

// RenameQcow2Snapshot records the node whose backing path would change.
func (i *issue274Instance) RenameQcow2Snapshot(_ string, index int, backingFile string) error {
	i.calls++
	if index < 0 || index+1 >= len(i.nodes) {
		return fmt.Errorf("Incorrect snapshot index: %d", index)
	}

	i.selections = append(i.selections, "rename:"+i.nodes[index+1]+"->"+backingFile)
	return nil
}

// ExportQcow2Block records the selected node and stops before NBD setup.
func (i *issue274Instance) ExportQcow2Block(_ string, index int) (func(), string, error) {
	i.calls++
	if index < 0 || index >= len(i.nodes) {
		return nil, "", fmt.Errorf("Incorrect block device index: %d", index)
	}

	i.selections = append(i.selections, "export:"+i.nodes[index])
	return nil, "", i.errExport
}

// OpenBackupNBD records the frozen reads of a backup like exports.
func (i *issue274Instance) OpenBackupNBD(view *BackupNBD) (func(), error) {
	view.Path = func(device string, layer int, _ bool) (string, error) {
		_, _, err := i.ExportQcow2Block(device, layer)
		return "", err
	}

	return func() {}, nil
}

// issue274SnapshotInstance is a snapshot of vm1, which never runs by itself.
type issue274SnapshotInstance struct {
	*issue153Instance
}

// IsRunning reports that the snapshot object is stopped.
func (i *issue274SnapshotInstance) IsRunning() bool {
	return false
}

// issue274Driver supplies what the fake LVM commands can't: a snapshot listing, device paths and lookup failures.
type issue274Driver struct {
	*issue153Driver
	diskPaths    []string
	errDisk      error
	failVolume   string
	errHasVolume error
}

// VolumeSnapshots omits snapshot mounts from the block export fixture.
func (d *issue274Driver) VolumeSnapshots(_ drivers.Volume, _ *operations.Operation) ([]string, error) {
	return nil, nil
}

// GetVolumeDiskPath records the named image lookup.
func (d *issue274Driver) GetVolumeDiskPath(vol drivers.Volume) (string, error) {
	d.diskPaths = append(d.diskPaths, vol.Name())
	if d.errDisk != nil {
		return "", d.errDisk
	}

	return d.GetQcow2BackingFilePath(vol)
}

// HasVolume injects an existence error or delegates to LVM.
func (d *issue274Driver) HasVolume(vol drivers.Volume) (bool, error) {
	if vol.Name() == d.failVolume {
		return false, d.errHasVolume
	}

	return d.issue153Driver.HasVolume(vol)
}

// issue274Conn is a migration connection that refuses every write.
type issue274Conn struct {
	writes int
}

// Read prevents an unexpected header exchange from waiting.
func (c *issue274Conn) Read(_ []byte) (int, error) {
	return 0, io.EOF
}

// Write records and refuses every attempted migration write.
func (c *issue274Conn) Write(_ []byte) (int, error) {
	c.writes++
	return 0, errors.New("unexpected migration write")
}

// Close completes the recording connection cleanup.
func (c *issue274Conn) Close() error {
	return nil
}

// issue274Fixture is issue 256's fixture with recording instance and driver wrappers.
type issue274Fixture struct {
	*issue256Fixture
	inst       *issue274Instance
	driver     *issue274Driver
	parentName string
}

// issue274NewFixture creates snap0, snap1 and snap2 on a custom volume, or on the VM vm1, with recording wrappers.
func issue274NewFixture(t *testing.T, vm bool) *issue274Fixture {
	t.Helper()

	base := issue256NewFixture(t, vm, "snap2")
	driver, ok := base.b.driver.(*issue153Driver)
	require.True(t, ok)
	f := &issue274Fixture{
		issue256Fixture: base,
		inst:            &issue274Instance{issue256Instance: base.running, errExport: errors.New("export reached")},
		driver:          &issue274Driver{issue153Driver: driver},
		parentName:      "vol",
	}

	if vm {
		f.parentName = "vm1"
	}

	f.b.driver = f.driver
	f.vol = f.b.GetVolume(f.vol.Type(), f.vol.ContentType(), f.vol.Name(), f.vol.Config())
	f.selectSnapshot(t, "snap0", "snap1")
	instance.Load = func(_ *state.State, _ db.InstanceArgs, _ api.Project) (instance.Instance, error) {
		return f.inst, nil
	}

	t.Cleanup(func() {
		for _, vol := range f.volumes() {
			for vol.MountInUse() {
				vol.MountRefCountDecrement()
			}
		}
	})

	return f
}

// volumes returns the fixture's volumes whose mount references the tests observe.
func (f *issue274Fixture) volumes() []drivers.Volume {
	var volumes []drivers.Volume
	for _, suffix := range []string{"", "/snap0", "/snap1", "/snap2", "/renamed"} {
		vol := f.b.GetVolume(f.vol.Type(), f.vol.ContentType(), f.vol.Name()+suffix, f.vol.Config())
		volumes = append(volumes, vol)
		if vol.IsVMBlock() {
			volumes = append(volumes, vol.NewVMBlockFilesystemVolume())
		}
	}

	return volumes
}

// issue274Observation is the state a refused operation must leave unchanged.
type issue274Observation struct {
	records    []db.StorageVolumeArgs
	markers    map[string]string
	references []uint
	nodes      []string
	commits    []string
	unmounts   int
}

// observe records the snapshot records, LV markers, mount references, running chain and unmounts.
func (f *issue274Fixture) observe(t *testing.T) issue274Observation {
	t.Helper()

	records, err := VolumeDBSnapshotsGet(f.b, api.ProjectDefaultName, f.parentName, f.vol.Type())
	require.NoError(t, err)
	observation := issue274Observation{
		records:  records,
		markers:  map[string]string{},
		nodes:    append([]string(nil), f.running.nodes...),
		commits:  append([]string(nil), f.running.commits...),
		unmounts: f.driver.unmounts,
	}

	entries, err := os.ReadDir(f.d.dir)
	require.NoError(t, err)
	for _, entry := range entries {
		if !strings.HasPrefix(entry.Name(), "lv-") {
			continue
		}

		data, err := os.ReadFile(filepath.Join(f.d.dir, entry.Name()))
		require.NoError(t, err)
		observation.markers[entry.Name()] = string(data)
	}

	// Take and release a temporary reference to read each counter without leaving it changed.
	for _, vol := range f.volumes() {
		observation.references = append(observation.references, vol.MountRefCountIncrement()-1)
		vol.MountRefCountDecrement()
	}

	return observation
}

// assertUnchanged checks that nothing changed and that QEMU was never asked to select a node.
func (f *issue274Fixture) assertUnchanged(t *testing.T, before issue274Observation) {
	t.Helper()

	require.Equal(t, before, f.observe(t))
	require.Zero(t, f.inst.calls)
	require.Empty(t, f.inst.selections)
}

// assertRenamed checks that snap1 became "renamed" with QEMU rewriting snap2's backing file.
func (f *issue274Fixture) assertRenamed(t *testing.T) {
	t.Helper()

	newVol := f.b.GetVolume(f.vol.Type(), f.vol.ContentType(), f.vol.Name()+"/renamed", f.vol.Config())
	path, err := f.b.driver.GetQcow2BackingFilePath(newVol)
	require.NoError(t, err)
	require.Equal(t, []string{"rename:snap2->" + path}, f.inst.selections)
	require.Equal(t, 1, f.inst.calls)
	_, err = VolumeDBGet(f.b, api.ProjectDefaultName, "vol/renamed", drivers.VolumeTypeCustom)
	require.NoError(t, err)
	_, err = VolumeDBGet(f.b, api.ProjectDefaultName, "vol/snap1", drivers.VolumeTypeCustom)
	require.True(t, api.StatusErrorCheck(err, http.StatusNotFound), "%v", err)
	require.NotEmpty(t, f.marker(t, path))
}

// issue274SourceArgs returns the arguments of a qcow2 block volume migration source.
func issue274SourceArgs(name string) *localMigration.VolumeSourceArgs {
	return &localMigration.VolumeSourceArgs{
		Name:          name,
		ContentType:   "block",
		MigrationType: localMigration.Type{FSType: migration.MigrationFSType_BLOCK_AND_RSYNC},
		Info: &localMigration.Info{
			Config: &backupConfig.Config{
				Volume: &api.StorageVolume{
					StorageVolumePut: api.StorageVolumePut{
						Config: map[string]string{"block.type": drivers.BlockVolumeTypeQcow2},
					},
				},
			},
		},
	}
}

// TestQcow2Issue274Custom checks refusal, healthy selections and deletion retry.
func TestQcow2Issue274Custom(t *testing.T) {
	tests := []struct {
		name           string
		operation      string
		pending        string
		target         string
		stopped        bool
		hasVolumeError bool
		retry          bool
	}{
		{name: "rename_later", operation: "rename", pending: "snap0", target: "snap1"},
		{name: "rename_pending", operation: "rename", pending: "snap0", target: "snap0"},
		{name: "rename_older", operation: "rename", pending: "snap2", target: "snap0"},
		{name: "rename_healthy", operation: "rename", target: "snap1"},
		{name: "copy_later", operation: "copy", pending: "snap0"},
		{name: "migrate_later", operation: "migrate", pending: "snap0"},
		{name: "copy_healthy", operation: "copy"},
		{name: "migrate_healthy", operation: "migrate"},
		{name: "backup", operation: "backup", pending: "snap0"},
		{name: "backup_healthy", operation: "backup"},
		{name: "stopped_parent", operation: "migrate", pending: "snap0", stopped: true},
		{name: "has_volume_error", operation: "rename", target: "snap1", hasVolumeError: true},
		{name: "retry", operation: "rename", pending: "snap0", target: "snap1", retry: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := issue274NewFixture(t, false)
			if tt.pending != "" {
				child := "snap1"
				if tt.pending == "snap2" {
					child = ""
				}

				f.selectSnapshot(t, tt.pending, child)
				err := f.b.qcow2DeleteSnapshot(f.vol, f.snapVol, api.ProjectDefaultName, f.running, "data", nil)
				require.NoError(t, err)
				require.Empty(t, f.marker(t, f.paths[0]))
				require.Len(t, f.running.commits, 1)
				_, err = VolumeDBGet(f.b, api.ProjectDefaultName, "vol/"+tt.pending, drivers.VolumeTypeCustom)
				require.NoError(t, err)
			}

			f.inst.stopped = tt.stopped
			if tt.stopped {
				f.driver.errDisk = errors.New("named disk path reached")
			}

			if tt.hasVolumeError {
				f.driver.failVolume = "default_vol/snap1"
				f.driver.errHasVolume = errors.New("injected HasVolume failure")
			}

			if tt.operation != "rename" {
				mockMode := f.b.state.OS.MockMode
				f.b.state.OS.MockMode = false
				t.Cleanup(func() { f.b.state.OS.MockMode = mockMode })
			}

			before := f.observe(t)
			conn := &issue274Conn{}
			var err error
			switch tt.operation {
			case "rename":
				err = f.b.RenameCustomVolumeSnapshot(api.ProjectDefaultName, "vol/"+tt.target, "renamed", nil)

			case "copy", "migrate":
				args := issue274SourceArgs("vol/snap2")
				if tt.operation == "migrate" {
					args.Name = "vol"
					args.Snapshots = []string{"snap2"}
					args.Refresh = true
				}

				if tt.pending != "" && !tt.stopped {
					args.IndexHeaderVersion = 1
				}

				err = f.b.MigrateCustomVolume(api.ProjectDefaultName, conn, args, nil)

			case "backup":
				dbVol, errLoad := VolumeDBGet(f.b, api.ProjectDefaultName, "vol", drivers.VolumeTypeCustom)
				require.NoError(t, errLoad)
				err = f.b.qcow2BackupVolume(f.vol, dbVol, api.ProjectDefaultName, nil, "backup", nil, nil, nil)

			default:
				t.Fatalf("Unknown operation %q", tt.operation)
			}

			require.Zero(t, conn.writes)
			if tt.hasVolumeError {
				require.ErrorIs(t, err, f.driver.errHasVolume)
				f.assertUnchanged(t, before)
				return
			}

			if tt.stopped {
				require.ErrorIs(t, err, f.driver.errDisk)
				require.Equal(t, []string{"default_vol/snap2"}, f.driver.diskPaths)
				require.Zero(t, f.inst.calls)
				require.Empty(t, f.inst.selections)
				return
			}

			if tt.pending != "" {
				require.EqualError(t, err, fmt.Sprintf("Cannot use live qcow2 volume %q while a snapshot deletion is unfinished: the volume of snapshot %q is missing, repeat the interrupted deletion first", "vol", "vol/"+tt.pending))
				f.assertUnchanged(t, before)
				require.Empty(t, f.driver.diskPaths)
				if tt.retry {
					err = f.b.DeleteCustomVolumeSnapshot(api.ProjectDefaultName, "vol/snap0", nil)
					require.NoError(t, err)
					require.Equal(t, before.commits, f.running.commits)
					_, err = VolumeDBGet(f.b, api.ProjectDefaultName, "vol/snap0", drivers.VolumeTypeCustom)
					require.True(t, api.StatusErrorCheck(err, http.StatusNotFound), "%v", err)
					err = f.b.RenameCustomVolumeSnapshot(api.ProjectDefaultName, "vol/snap1", "renamed", nil)
					require.NoError(t, err)
					f.assertRenamed(t)
				}

				return
			}

			if tt.operation == "rename" {
				require.NoError(t, err)
				f.assertRenamed(t)
			} else {
				require.ErrorIs(t, err, f.inst.errExport)
				node := "snap2"
				if tt.operation == "backup" {
					node = "head"
				}

				require.Equal(t, []string{"export:" + node}, f.inst.selections)
				require.Equal(t, 1, f.inst.calls)
			}
		})
	}
}

// TestQcow2Issue767VM checks that a refused deletion leaves the running VM's snapshot intact.
func TestQcow2Issue767VM(t *testing.T) {
	f := issue274NewFixture(t, true)
	driver := &issue495Driver{issue274Driver: f.driver, deleting: true}
	f.b.driver = driver
	fsVol := issue625Mounted(t, f.vol, f.snapVol)
	configPath := filepath.Join(f.vol.MountPath()+".incustmp", drivers.Qcow2ConfigVolumeBase+"-snap0")
	snapshot := &issue153Instance{name: "vm1/snap0"}
	before := f.observe(t)

	unlock, err := NBDOperationLock(api.ProjectDefaultName, "vm1", 0)
	require.NoError(t, err)
	err = f.b.DeleteInstanceSnapshot(snapshot, false, nil)
	unlock()
	require.ErrorIs(t, err, ErrSnapshotNBD)
	require.ErrorIs(t, err, operationlock.ErrSnapshotsLocked)
	require.Empty(t, driver.lookups)
	f.assertUnchanged(t, before)
	require.True(t, linux.IsMountPoint(fsVol.MountPath()))
	require.DirExists(t, configPath)

	err = f.b.DeleteInstanceSnapshot(snapshot, false, nil)
	require.NoError(t, err)
	require.Equal(t, []string{"snap0<-snap1"}, f.running.commits)
	require.NoDirExists(t, configPath)
	_, err = VolumeDBGet(f.b, api.ProjectDefaultName, snapshot.Name(), drivers.VolumeTypeVM)
	require.True(t, api.StatusErrorCheck(err, http.StatusNotFound), "%v", err)
}

// TestQcow2Issue767Custom checks both snapshot operations under the attached VM's NBD lock.
func TestQcow2Issue767Custom(t *testing.T) {
	f := issue274NewFixture(t, false)
	before := f.observe(t)
	unlock, err := NBDOperationLock(api.ProjectDefaultName, "vm1", 0)
	require.NoError(t, err)
	defer unlock()

	err = f.b.CreateCustomVolumeSnapshot(api.ProjectDefaultName, "vol", "snap3", time.Time{}, false, nil)
	require.ErrorIs(t, err, ErrSnapshotNBD)
	f.assertUnchanged(t, before)

	err = f.b.DeleteCustomVolumeSnapshot(api.ProjectDefaultName, "vol/snap0", nil)
	require.ErrorIs(t, err, ErrSnapshotNBD)
	f.assertUnchanged(t, before)

	// A dependent disk must still resolve to the VM without taking its lock again.
	parent, err := VolumeDBGet(f.b, api.ProjectDefaultName, "vol", drivers.VolumeTypeCustom)
	require.NoError(t, err)
	parent.Config["dependent"] = "true"
	inst, devName, release, err := f.b.lockCustomSnapshot(parent, api.ProjectDefaultName)
	require.NoError(t, err)
	release()
	require.Equal(t, f.inst, inst)
	require.Equal(t, "data", devName)
}

// TestQcow2Issue767CustomNBD checks the lock on failed setup and during a live export's teardown.
func TestQcow2Issue767CustomNBD(t *testing.T) {
	nbd := issue571Setup(t, true)
	f := issue274NewFixture(t, false)
	issue765RealPools(t, f)
	nbd.inst.name = f.inst.Name()
	nbd.d.Driver = f.driver
	f.b.driver = nbd.d
	issue765Use(t, f, nbd.inst)

	var lockedAtDisconnect bool
	nbd.inst.teardown = func() {
		unlock, err := NBDOperationLock(api.ProjectDefaultName, "vm1", 0)
		lockedAtDisconnect = err != nil
		if err == nil {
			unlock()
		}
	}

	conn, cleanup, err := f.b.GetCustomVolumeNBD(api.ProjectDefaultName, "vol", false)
	require.NoError(t, err)
	_ = conn.Close()
	cleanup()
	require.True(t, lockedAtDisconnect)
	nbd.inst.requireUnlocked(t)

	nbd.inst.connectErr = errors.New("Connection failed")
	_, _, err = f.b.GetCustomVolumeNBD(api.ProjectDefaultName, "vol", false)
	require.ErrorIs(t, err, nbd.inst.connectErr)
	nbd.inst.requireUnlocked(t)
}

// TestQcow2Issue767ProcessEnded checks that the deletions within the stop that deletes an ephemeral VM take no NBD lock once its QEMU has ended: the
// instance's deletion still counts the VM as running, and the deletion of a dependent volume's snapshot, whose flag the device removal cleared, must not
// meet the lock of the instance's.
func TestQcow2Issue767ProcessEnded(t *testing.T) {
	for _, vm := range []bool{true, false} {
		t.Run(fmt.Sprintf("vm=%v", vm), func(t *testing.T) {
			f := issue274NewFixture(t, vm)
			op, err := operationlock.Create(api.ProjectDefaultName, "vm1", nil, operationlock.ActionStop, false, false)
			require.NoError(t, err)
			t.Cleanup(func() { op.Done(nil) })
			op.SetProcessEnded()

			// The instance's deletion holds the lock.
			unlock, err := NBDOperationLock(api.ProjectDefaultName, "vm1", 0)
			require.NoError(t, err)
			defer unlock()

			if vm {
				err = f.b.DeleteInstanceSnapshot(&issue153Instance{name: "vm1/snap0"}, false, nil)
				require.NotErrorIs(t, err, ErrSnapshotNBD)
				return
			}

			parent, err := VolumeDBGet(f.b, api.ProjectDefaultName, "vol", drivers.VolumeTypeCustom)
			require.NoError(t, err)
			inst, _, release, err := f.b.lockCustomSnapshot(parent, api.ProjectDefaultName)
			require.NoError(t, err)
			release()
			require.Equal(t, f.inst, inst)
		})
	}
}

// TestQcow2Issue274VM checks parent resolution and refusal before unmounting.
func TestQcow2Issue274VM(t *testing.T) {
	for _, name := range []string{"vm_snapshot_copy", "vm_rename_pending", "vm_stopped_parent"} {
		t.Run(name, func(t *testing.T) {
			f := issue274NewFixture(t, true)
			fsVol := f.snapVol.NewVMBlockFilesystemVolume()
			err := os.MkdirAll(filepath.Dir(fsVol.MountPath()), 0o700)
			require.NoError(t, err)
			err = os.Symlink("/proc", fsVol.MountPath())
			require.NoError(t, err)
			f.snapVol.MountRefCountIncrement()
			fsVol.MountRefCountIncrement()
			flag := filepath.Join(f.d.dir, "fail-config-delete")
			err = os.WriteFile(flag, nil, 0o600)
			require.NoError(t, err)

			configPath := filepath.Join(f.vol.MountPath()+".incustmp", drivers.Qcow2ConfigVolumeBase+"-snap0")
			err = os.MkdirAll(configPath, 0o700)
			require.NoError(t, err)
			err = f.b.DeleteInstanceSnapshot(&issue153Instance{name: "vm1/snap0"}, false, nil)
			require.Error(t, err)
			require.Equal(t, [4]string{"", "merged", "", "head"}, f.markers(t))
			require.Equal(t, []string{"snap0", "snap2", "head"}, f.running.nodes)
			require.Equal(t, []string{"snap0<-snap1"}, f.running.commits)
			err = os.Remove(flag)
			require.NoError(t, err)

			// Earlier versions left the config mounted too, when something else used it.
			owners := 2
			if name == "vm_rename_pending" {
				owners = 1
			}

			for range owners {
				f.snapVol.MountRefCountIncrement()
				require.NoError(t, f.b.driver.MountVolumeSnapshot(fsVol, nil))
			}

			f.inst.stopped = name == "vm_stopped_parent"
			before := f.observe(t)
			conn := &issue274Conn{}
			if name != "vm_rename_pending" {
				mockMode := f.b.state.OS.MockMode
				f.b.state.OS.MockMode = false
				t.Cleanup(func() { f.b.state.OS.MockMode = mockMode })
				snapshot := &issue274SnapshotInstance{issue153Instance: &issue153Instance{name: "vm1/snap2"}}
				args := issue274SourceArgs(snapshot.Name())
				args.IndexHeaderVersion = 1
				err = f.b.MigrateInstance(snapshot, conn, args, nil)
			} else {
				err = f.b.RenameInstanceSnapshot(&issue153Instance{name: "vm1/snap0"}, "renamed", nil)
			}

			if name == "vm_stopped_parent" {
				require.ErrorContains(t, err, "unexpected migration write")
				require.Equal(t, 1, conn.writes)
				f.assertUnchanged(t, before)
				return
			}

			require.EqualError(t, err, "Cannot use live qcow2 volume \"vm1\" while a snapshot deletion is unfinished: the volume of snapshot \"vm1/snap0\" is missing, repeat the interrupted deletion first")
			require.Zero(t, conn.writes)
			f.assertUnchanged(t, before)
			require.True(t, linux.IsMountPoint(fsVol.MountPath()))
			require.DirExists(t, configPath)
		})
	}
}
