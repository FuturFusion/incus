//go:build linux && cgo && !agent

package storage

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/response"
	"github.com/lxc/incus/v7/internal/server/state"
	"github.com/lxc/incus/v7/internal/server/storage/drivers"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/revert"
)

// Points of a snapshot creation at which a test can act.
const (
	issue597Before   = iota // Before the creation starts.
	issue597Renamed         // The disk has the snapshot's name, the VM has no reference under it yet.
	issue597Prepared        // The VM has its reference, the new layer is about to be prepared.
	issue597After           // The creation has ended.
)

// issue597Fixture is a running VM whose driver keeps track of the active volumes, as the LVM driver does.
type issue597Fixture struct {
	*issue585Fixture
	batched  bool // The custom volume is a dependent disk, switched together with the others.
	stateful bool

	active    map[string]bool // Active logical volumes and mounted config volumes.
	refused   []string        // Volumes that were to be deactivated while QEMU had them open.
	unheld    []string        // Volumes whose device was looked up without a reference to keep it.
	onPrepare func() error    // Runs once when the VM is told about a new layer.
	failPaths bool            // Lets the next mount of the whole chain fail once everything is mounted.
	onSwitch  func() error    // Runs once when the VM is to switch all its disks.
}

// issue597NewFixture returns a running VM with the layers snap0, snap1 and head on its root disk or on the custom volume "vol".
func issue597NewFixture(t *testing.T, vm bool) *issue597Fixture {
	t.Helper()

	f := &issue597Fixture{issue585Fixture: issue585NewFixture(t, vm), active: map[string]bool{}}
	f.b.driver = &issue597Driver{issue585Driver: f.b.driver.(*issue585Driver), f: f}
	f.vol = f.b.GetVolume(f.vol.Type(), f.vol.ContentType(), f.vol.Name(), f.vol.Config())

	// The volumes are files, so that a mounted chain can be resolved.
	err := os.Mkdir(filepath.Join(f.d.dir, "vg"), 0o700)
	require.NoError(t, err)

	script := strings.ReplaceAll(issue585QemuImg, "/dev/", "$INCUS_153_DIR/vg/")
	err = os.WriteFile(filepath.Join(os.Getenv("PATH"), "qemu-img"), []byte(script), 0o700)
	require.NoError(t, err)

	instance.Load = func(s *state.State, args db.InstanceArgs, p api.Project) (instance.Instance, error) {
		return f.instance(""), nil
	}

	// The counters belong to the process, not to the fixture.
	f.resetReferences()
	t.Cleanup(f.resetReferences)
	f.start(t)

	return f
}

// allVolumes returns the disk and all the snapshots the tests use.
func (f *issue597Fixture) allVolumes() []drivers.Volume {
	volumes := []drivers.Volume{f.vol}
	for _, snapName := range []string{"snap0", "snap1", "snap2", "snap3"} {
		volumes = append(volumes, f.snapshot(snapName))
	}

	return volumes
}

// snapshot returns the volume of a snapshot.
func (f *issue597Fixture) snapshot(snapName string) drivers.Volume {
	return f.b.GetVolume(f.vol.Type(), f.vol.ContentType(), f.vol.Name()+"/"+snapName, f.vol.Config())
}

// instance returns the VM, or one of its snapshots.
func (f *issue597Fixture) instance(snapName string) *issue597Instance {
	name := "vm1"
	if snapName != "" {
		name += "/" + snapName
	}

	return &issue597Instance{issue585Instance: &issue585Instance{issue153Instance: &issue153Instance{name: name}, f: f.issue585Fixture}, f: f}
}

// resetReferences forgets all references, as a restart of the daemon does.
func (f *issue597Fixture) resetReferences() {
	for _, vol := range f.allVolumes() {
		for vol.MountInUse() {
			vol.MountRefCountDecrement()
		}

		for config := vol.NewVMBlockFilesystemVolume(); vol.IsVMBlock() && config.MountInUse(); {
			config.MountRefCountDecrement()
		}
	}
}

// references returns the number of references of a volume.
func (f *issue597Fixture) references(vol drivers.Volume) int {
	count := vol.MountRefCountIncrement() - 1
	vol.MountRefCountDecrement()

	return int(count)
}

// start mounts the disk for the VM.
func (f *issue597Fixture) start(t *testing.T) {
	t.Helper()

	var err error
	if f.vm {
		_, err = f.b.MountInstance(f.instance(""), nil)
	} else {
		_, err = f.b.MountCustomVolume(api.ProjectDefaultName, "vol", nil)
	}

	require.NoError(t, err)
}

// stop ends QEMU and gives back the VM's mounts.
func (f *issue597Fixture) stop() error {
	f.mu.Lock()
	f.stopped = true
	f.nodes = nil
	f.mu.Unlock()

	_ = os.WriteFile(filepath.Join(f.d.dir, "open"), nil, 0o600)

	if f.vm {
		return f.b.UnmountInstance(f.instance(""), nil)
	}

	_, err := f.b.UnmountCustomVolume(api.ProjectDefaultName, "vol", nil)
	return err
}

// create creates a snapshot the way the kind of disk asks for.
func (f *issue597Fixture) create(snapName string) error {
	if f.vm {
		return f.b.CreateInstanceSnapshot(f.instance(snapName), f.instance(""), nil)
	}

	if !f.batched {
		return f.b.CreateCustomVolumeSnapshot(api.ProjectDefaultName, "vol", snapName, time.Time{}, false, nil)
	}

	batch, endBatch := newQcow2SnapshotBatch()
	defer endBatch()

	err := f.b.createCustomVolumeSnapshot(api.ProjectDefaultName, "vol", snapName, time.Time{}, false, batch, nil)
	if err != nil {
		return err
	}

	err = f.instance("").SwitchQcow2Snapshots(batch.switches)
	if err != nil {
		return err
	}

	batch.committed = true
	return nil
}

// remove deletes a snapshot.
func (f *issue597Fixture) remove(snapName string) error {
	if f.vm {
		return f.b.DeleteInstanceSnapshot(f.instance(snapName), true, nil)
	}

	return f.b.DeleteCustomVolumeSnapshot(api.ProjectDefaultName, "vol/"+snapName, nil)
}

// readFiles mounts the VM for a file request and returns what ends the request. Without the function for it, a request mounts the instance.
func (f *issue597Fixture) readFiles(t *testing.T) func() {
	t.Helper()

	pool, ok := any(f.b).(interface {
		MountInstanceFiles(inst instance.Instance, op *operations.Operation) (func() error, error)
	})
	if ok {
		unmount, err := pool.MountInstanceFiles(f.instance(""), nil)
		require.NoError(t, err)

		return func() { require.NoError(t, unmount()) }
	}

	_, err := f.b.MountInstance(f.instance(""), nil)
	require.NoError(t, err)

	return func() { _ = f.b.UnmountInstance(f.instance(""), nil) }
}

// readChain mounts all layers as a backup does and returns what ends it.
func (f *issue597Fixture) readChain(t *testing.T) func() {
	t.Helper()

	mounted := make(chan struct{})
	release := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- f.vol.MountWithSnapshotsTask(func(_ string, _ map[string]string, _ *operations.Operation) error {
			close(mounted)
			<-release

			return nil
		}, nil)
	}()

	select {
	case <-mounted:
	case err := <-done:
		require.NoError(t, err)
	}

	return func() {
		close(release)
		require.NoError(t, <-done)
	}
}

// requireRunning checks that the VM has one reference on each of its volumes and that none was taken from QEMU.
func (f *issue597Fixture) requireRunning(t *testing.T, snapshots ...string) {
	t.Helper()

	require.Empty(t, f.refused, "Volumes to be deactivated while QEMU has them open")
	require.Equal(t, snapshots, f.records(t))
	require.Len(t, f.nodes, len(snapshots)+1)

	for _, vol := range f.allVolumes() {
		_, snapName, _ := api.GetParentAndSnapshotName(vol.Name())
		want := 0
		if snapName == "" || slices.Contains(snapshots, snapName) {
			want = 1
		}

		require.Equal(t, want, f.references(vol), "References of %q", vol.Name())
		require.Equal(t, want == 1, f.active[f.volumeName(vol)], "%q is active", vol.Name())
		if vol.IsVMBlock() {
			config := vol.NewVMBlockFilesystemVolume()
			require.Equal(t, want, f.references(config), "References of the config of %q", vol.Name())
			require.Equal(t, want == 1, f.active[f.volumeName(config)], "The config of %q is mounted", vol.Name())
		}
	}
}

// requireStopped checks that nothing is referenced or active.
func (f *issue597Fixture) requireStopped(t *testing.T) {
	t.Helper()

	require.Empty(t, f.refused, "Volumes to be deactivated while QEMU has them open")
	require.Empty(t, f.active, "Active volumes")
	require.Empty(t, f.unheld, "Volumes whose device another user could have taken away")
	for _, vol := range f.allVolumes() {
		require.False(t, vol.MountInUse(), "%q is in use", vol.Name())
		require.False(t, vol.IsVMBlock() && vol.NewVMBlockFilesystemVolume().MountInUse(), "The config of %q is in use", vol.Name())
	}
}

// volumeName returns the name under which the driver keeps a volume.
func (f *issue597Fixture) volumeName(vol drivers.Volume) string {
	if vol.ContentType() == drivers.ContentTypeFS {
		return "config of " + vol.Name()
	}

	_, snapName, _ := api.GetParentAndSnapshotName(vol.Name())

	return f.lvName(f.running.t, snapName)
}

// issue597Driver mounts and unmounts in the order of the LVM driver, with its reference counts.
type issue597Driver struct {
	*issue585Driver
	f *issue597Fixture
}

// GetQcow2BackingFilePath returns a file for each existing logical volume.
func (d *issue597Driver) GetQcow2BackingFilePath(vol drivers.Volume) (string, error) {
	devPath, err := d.issue585Driver.GetQcow2BackingFilePath(vol)
	if err != nil {
		return "", err
	}

	path := filepath.Join(d.f.d.dir, "vg", filepath.Base(devPath))

	return path, os.WriteFile(path, nil, 0o600)
}

// GetVolumeDiskPath returns the same file, unless it's set to fail once.
func (d *issue597Driver) GetVolumeDiskPath(vol drivers.Volume) (string, error) {
	if os.Remove(filepath.Join(d.f.d.dir, "fail-path")) == nil {
		return "", errors.New("Injected path failure")
	}

	if d.f.failPaths && vol.IsSnapshot() {
		return "", errors.New("Failed to locate the device")
	}

	if !vol.MountInUse() {
		d.f.unheld = append(d.f.unheld, d.f.volumeName(vol))
	}

	return d.GetQcow2BackingFilePath(vol)
}

// VolumeSnapshots lists the logical volumes.
func (d *issue597Driver) VolumeSnapshots(vol drivers.Volume, op *operations.Operation) ([]string, error) {
	var names []string
	for _, snapName := range []string{"snap0", "snap1", "snap2", "snap3"} {
		if vol.ContentType() == drivers.ContentTypeBlock && d.f.marker(d.f.running.t, d.f.lvName(d.f.running.t, snapName)) != "" {
			names = append(names, snapName)
		}
	}

	return names, nil
}

// MountVolume activates the volume and takes a reference.
func (d *issue597Driver) MountVolume(vol drivers.Volume, op *operations.Operation) error {
	d.f.active[d.f.volumeName(vol)] = true
	if vol.IsVMBlock() {
		err := d.MountVolume(vol.NewVMBlockFilesystemVolume(), op)
		if err != nil {
			return err
		}
	}

	vol.MountRefCountIncrement()

	return os.MkdirAll(vol.MountPath(), 0o700)
}

// UnmountVolume drops a reference, with the last one the volume is deactivated.
func (d *issue597Driver) UnmountVolume(vol drivers.Volume, keepBlockDev bool, op *operations.Operation) (bool, error) {
	count := vol.MountRefCountDecrement()
	var configErr error
	if vol.IsVMBlock() {
		_, configErr = d.UnmountVolume(vol.NewVMBlockFilesystemVolume(), false, op)
		if configErr != nil && (count > 0 || !errors.Is(configErr, drivers.ErrInUse)) {
			return false, configErr
		}
	}

	name := d.f.volumeName(vol)
	if !d.f.active[name] {
		return false, nil
	}

	if count > 0 {
		return false, drivers.ErrInUse
	}

	// LVM retries for two minutes before it gives up.
	if vol.ContentType() == drivers.ContentTypeBlock && slices.Contains(d.f.nodes, d.f.marker(d.f.running.t, name)) {
		d.f.refused = append(d.f.refused, name)
		return false, fmt.Errorf("Logical volume %q in use", name)
	}

	delete(d.f.active, name)

	return configErr == nil, configErr
}

// MountVolumeSnapshot activates the snapshot and takes a reference.
func (d *issue597Driver) MountVolumeSnapshot(snapVol drivers.Volume, op *operations.Operation) error {
	return d.MountVolume(snapVol, op)
}

// UnmountVolumeSnapshot drops a reference, with the last one the snapshot is deactivated.
func (d *issue597Driver) UnmountVolumeSnapshot(snapVol drivers.Volume, op *operations.Operation) (bool, error) {
	return d.UnmountVolume(snapVol, false, op)
}

// CreateVolumeSnapshot leaves the disk active under the snapshot's name.
func (d *issue597Driver) CreateVolumeSnapshot(snapVol drivers.Volume, op *operations.Operation) error {
	if d.f.active[d.f.volumeName(d.f.vol)] {
		d.f.active[d.f.volumeName(snapVol)] = true
	}

	return d.issue585Driver.CreateVolumeSnapshot(snapVol, op)
}

// Qcow2DeletionCleanup gives the disk its name back.
func (d *issue597Driver) Qcow2DeletionCleanup(snapVol drivers.Volume, childName string) error {
	err := d.issue585Driver.Qcow2DeletionCleanup(snapVol, childName)
	if err == nil {
		delete(d.f.active, d.f.volumeName(snapVol))
	}

	return err
}

// Qcow2CommitHead gives the merged snapshot its child's name.
func (d *issue597Driver) Qcow2CommitHead(snapVol drivers.Volume, childName string, commit func(moveAside func() error) error) error {
	err := d.issue585Driver.Qcow2CommitHead(snapVol, childName, commit)
	if err == nil {
		delete(d.f.active, d.f.volumeName(snapVol))
	}

	return err
}

// issue597Instance is the VM of the fixture, or one of its snapshots.
type issue597Instance struct {
	*issue585Instance
	f *issue597Fixture
}

// IsStateful returns whether the snapshot includes the VM's memory.
func (i *issue597Instance) IsStateful() bool {
	return i.f.stateful
}

// IsFrozen returns whether the VM is paused, as it is during a stateful snapshot.
func (i *issue597Instance) IsFrozen() bool {
	return i.f.stateful
}

// prepare runs the hook, a stopped VM refuses.
func (i *issue597Instance) prepare() error {
	run := i.f.onPrepare
	i.f.onPrepare = nil
	if run != nil {
		err := run()
		if err != nil {
			return err
		}
	}

	if i.f.stopped {
		return errors.New("Monitor is disconnected")
	}

	return nil
}

// PrepareQcow2Snapshot tells the VM about a layer it switches to later.
func (i *issue597Instance) PrepareQcow2Snapshot(devPath string, devName string) (instance.Qcow2SnapshotSwitch, revert.Hook, error) {
	err := i.prepare()
	if err != nil {
		return instance.Qcow2SnapshotSwitch{}, nil, err
	}

	return i.issue585Instance.PrepareQcow2Snapshot(devPath, devName)
}

// SwitchQcow2Snapshots switches the VM to its prepared layers.
func (i *issue597Instance) SwitchQcow2Snapshots(switches []instance.Qcow2SnapshotSwitch) error {
	run := i.f.onSwitch
	i.f.onSwitch = nil
	if run != nil {
		err := run()
		if err != nil {
			return err
		}
	}

	return i.issue585Instance.SwitchQcow2Snapshots(switches)
}

// CreateQcow2Snapshot switches the VM to a new layer.
func (i *issue597Instance) CreateQcow2Snapshot(devPath string, devName string, snapshotName string, backingFilename string, stateful bool) error {
	err := i.prepare()
	if err != nil {
		return err
	}

	return i.issue585Instance.CreateQcow2Snapshot(devPath, devName, snapshotName, backingFilename, stateful)
}

// issue597Kind is a kind of disk that a snapshot is taken of.
type issue597Kind struct {
	name     string
	vm       bool
	batched  bool
	stateful bool
}

// issue597Kinds returns all kinds of disks.
func issue597Kinds() []issue597Kind {
	return []issue597Kind{
		{name: "root", vm: true},
		{name: "root_stateful", vm: true, stateful: true},
		{name: "custom"},
		{name: "dependent", batched: true},
	}
}

// fixture returns a running VM with the kind of disk.
func (k issue597Kind) fixture(t *testing.T) *issue597Fixture {
	f := issue597NewFixture(t, k.vm)
	f.batched = k.batched
	f.stateful = k.stateful

	return f
}

// TestIssue597ReaderDuringCreation checks that whoever mounts a running VM for a while, at any moment of a snapshot creation, leaves the VM's references alone.
func TestIssue597ReaderDuringCreation(t *testing.T) {
	readers := map[string]func(f *issue597Fixture, t *testing.T) func(){
		"files": (*issue597Fixture).readFiles,
		"chain": (*issue597Fixture).readChain,
		"failing_chain": func(f *issue597Fixture, t *testing.T) func() {
			f.failPaths = true
			err := f.vol.MountWithSnapshotsTask(func(_ string, _ map[string]string, _ *operations.Operation) error { return nil }, nil)
			f.failPaths = false
			require.ErrorContains(t, err, "Failed to locate the device")

			return func() {}
		},
	}

	points := []string{"before", "renamed", "prepared", "after"}
	for _, kind := range issue597Kinds() {
		for reader, mount := range readers {
			// Only an instance has files to read, and the chain is mounted alike for both kinds of snapshots of a root disk.
			if reader == "files" && !kind.vm || reader != "files" && kind.stateful {
				continue
			}

			for opened := range points {
				for closed := opened; closed < len(points); closed++ {
					// A failed mount has nothing to keep open, and a reader before or after the creation doesn't meet it.
					met := opened < closed || opened == issue597Renamed || opened == issue597Prepared
					if !met || reader == "failing_chain" && closed != opened {
						continue
					}

					t.Run(fmt.Sprintf("%s/%s/%s_to_%s", kind.name, reader, points[opened], points[closed]), func(t *testing.T) {
						f := kind.fixture(t)

						var unmount func()
						at := func(point int) {
							if point == opened {
								unmount = mount(f, t)
							}

							if point == closed {
								unmount()
							}
						}

						f.onSwap = func() { at(issue597Renamed) }
						f.onPrepare = func() error { at(issue597Prepared); return nil }
						at(issue597Before)
						err := f.create("snap2")
						require.NoError(t, err)
						require.Empty(t, f.refused, "Volumes to be deactivated while QEMU has them open")
						at(issue597After)
						f.requireRunning(t, "snap0", "snap1", "snap2")

						// A lost reference shows at the next reader at the latest.
						mount(f, t)()
						err = f.create("snap3")
						require.NoError(t, err)
						mount(f, t)()
						f.requireRunning(t, "snap0", "snap1", "snap2", "snap3")

						err = f.remove("snap2")
						require.NoError(t, err)
						f.requireRunning(t, "snap0", "snap1", "snap3")

						err = f.stop()
						require.NoError(t, err)
						f.requireStopped(t)
					})
				}
			}
		}
	}
}

// TestIssue597ReaderOfFailedCreation checks that a failed creation, with a file request at any moment of it, leaves no reference and no volume behind.
func TestIssue597ReaderOfFailedCreation(t *testing.T) {
	failures := map[string]func(f *issue597Fixture) (restore func()){
		"before_the_reference": func(f *issue597Fixture) func() {
			flag := filepath.Join(f.d.dir, "fail-path")
			_ = os.WriteFile(flag, nil, 0o600)

			return func() { _ = os.Remove(flag) }
		},
		"at_the_switch": func(f *issue597Fixture) func() {
			f.onPrepare = func() error { return errors.New("The VM refuses the layer") }

			return func() {}
		},
	}

	for _, kind := range issue597Kinds() {
		for failure, inject := range failures {
			for _, reading := range []string{"none", "renamed_to_failed", "renamed_to_after", "before_to_after"} {
				if reading != "none" && !kind.vm {
					continue
				}

				t.Run(kind.name+"/"+failure+"/"+reading, func(t *testing.T) {
					f := kind.fixture(t)
					restore := inject(f)
					unmount := func() {}
					switch reading {
					case "renamed_to_failed":
						f.onSwap = func() { unmount = f.readFiles(t) }
						f.onCleanup = func() {
							unmount()
							unmount = func() {}
						}

					case "renamed_to_after":
						f.onSwap = func() { unmount = f.readFiles(t) }
					case "before_to_after":
						unmount = f.readFiles(t)
					}

					err := f.create("snap2")
					require.Error(t, err)
					restore()
					unmount()
					f.requireRunning(t, "snap0", "snap1")

					// The name is free again.
					err = f.create("snap2")
					require.NoError(t, err)
					f.requireRunning(t, "snap0", "snap1", "snap2")

					err = f.stop()
					require.NoError(t, err)
					f.requireStopped(t)
				})
			}
		}
	}
}

// TestIssue597RefusedSwitch checks that a batch of disks that fails at its last step keeps the layers until they have their names back, and gives back the VM's references only.
func TestIssue597RefusedSwitch(t *testing.T) {
	for _, kind := range []issue597Kind{{name: "root", vm: true}, {name: "dependent", batched: true}} {
		for _, during := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/backup_ends_during_rollback=%v", kind.name, during), func(t *testing.T) {
				f := kind.fixture(t)
				var unmount func()
				f.onPrepare = func() error { unmount = f.readChain(t); return nil }
				f.onSwitch = func() error { return errors.New("The VM refuses the switch") }
				if during {
					f.onCleanup = func() { unmount() }
				}

				err := f.create("snap2")
				require.ErrorContains(t, err, "The VM refuses the switch")
				if !during {
					require.Equal(t, 1, f.references(f.snapshot("snap2")), "The reference of the backup")
					unmount()
				}

				f.requireRunning(t, "snap0", "snap1")

				err = f.create("snap2")
				require.NoError(t, err)
				f.requireRunning(t, "snap0", "snap1", "snap2")
			})
		}
	}
}

// TestIssue597StopDuringCreation checks that a VM that stops at any moment of a creation leaves nothing active, also while a request holds the disk.
func TestIssue597StopDuringCreation(t *testing.T) {
	for _, kind := range issue597Kinds() {
		for _, point := range []int{issue597Renamed, issue597Prepared, issue597After} {
			for _, reading := range []bool{false, true} {
				if reading && !kind.vm {
					continue
				}

				t.Run(fmt.Sprintf("%s/%d/%v", kind.name, point, reading), func(t *testing.T) {
					f := kind.fixture(t)
					unmount := func() {}
					if reading {
						unmount = f.readFiles(t)
					}

					stopAt := func(current int) {
						if current == point {
							err := f.stop()
							require.NoError(t, err)
						}
					}

					f.onSwap = func() { stopAt(issue597Renamed) }
					f.onPrepare = func() error { stopAt(issue597Prepared); return nil }
					err := f.create("snap2")
					stopAt(issue597After)
					unmount()
					f.requireStopped(t)

					// A snapshot has its record and its volume, or neither.
					want := []string{"snap0", "snap1"}
					if err == nil {
						want = append(want, "snap2")
					}

					require.Equal(t, want, f.records(t))
					require.Equal(t, err == nil, f.marker(t, f.lvName(t, "snap2")) != "")
				})
			}
		}
	}
}

// TestIssue597StoppedVM checks that a snapshot of a stopped VM leaves nothing referenced or active.
func TestIssue597StoppedVM(t *testing.T) {
	for _, kind := range issue597Kinds() {
		// Both need a running VM.
		if kind.stateful || kind.batched {
			continue
		}

		t.Run(kind.name, func(t *testing.T) {
			f := kind.fixture(t)
			err := f.stop()
			require.NoError(t, err)

			err = f.create("snap2")
			require.NoError(t, err)
			require.Equal(t, []string{"snap0", "snap1", "snap2"}, f.records(t))
			f.requireStopped(t)
		})
	}
}

// TestIssue597RestartedDaemon checks that a daemon that finds the VM running takes one reference per layer and gives it back at the stop.
func TestIssue597RestartedDaemon(t *testing.T) {
	for _, vm := range []bool{true, false} {
		t.Run(fmt.Sprintf("vm=%v", vm), func(t *testing.T) {
			f := issue597NewFixture(t, vm)
			err := f.create("snap2")
			require.NoError(t, err)

			f.resetReferences()
			f.start(t)
			f.requireRunning(t, "snap0", "snap1", "snap2")

			err = f.create("snap3")
			require.NoError(t, err)
			f.requireRunning(t, "snap0", "snap1", "snap2", "snap3")

			err = f.stop()
			require.NoError(t, err)
			f.requireStopped(t)
		})
	}
}

// TestIssue597FilesDuringDeletion checks that a file request doesn't let the deletion of a snapshot fail after its merge.
func TestIssue597FilesDuringDeletion(t *testing.T) {
	for _, snapName := range []string{"snap0", "snap1"} {
		for _, during := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/during=%v", snapName, during), func(t *testing.T) {
				f := issue597NewFixture(t, true)
				var unmount func()
				if during {
					f.onCommit = func() { unmount = f.readFiles(t) }
				} else {
					unmount = f.readFiles(t)
				}

				err := f.remove(snapName)
				require.NoError(t, err)
				unmount()

				left := []string{"snap0", "snap1"}
				left = slices.DeleteFunc(left, func(name string) bool { return name == snapName })
				f.requireRunning(t, left...)

				err = f.stop()
				require.NoError(t, err)
				f.requireStopped(t)
			})
		}
	}
}

// TestIssue597CreationAfterUnfinishedDeletion checks that a VM can be snapshotted while the deletion of an earlier snapshot waits for its retry.
func TestIssue597CreationAfterUnfinishedDeletion(t *testing.T) {
	f := issue597NewFixture(t, true)
	unmount := f.readChain(t)
	err := f.remove("snap1")
	require.ErrorIs(t, err, drivers.ErrInUse)
	unmount()
	require.Equal(t, []string{"snap0", "snap1"}, f.records(t))

	err = f.create("snap2")
	require.NoError(t, err)
	err = f.remove("snap1")
	require.NoError(t, err)
	f.requireRunning(t, "snap0", "snap2")

	err = f.stop()
	require.NoError(t, err)
	f.requireStopped(t)
}

// issue597SizeInstance is the VM whose disk size is asked for.
type issue597SizeInstance struct {
	*issue597Instance
	onMounted func()
}

// Type runs the hook once when the size query asks, which it does with the disk mounted.
func (i *issue597SizeInstance) Type() instancetype.Type {
	pc, _, _, _ := runtime.Caller(1)
	if i.onMounted != nil && strings.HasSuffix(runtime.FuncForPC(pc).Name(), ".InstanceDiskBlockSize") {
		run := i.onMounted
		i.onMounted = nil
		run()
	}

	return i.issue597Instance.Type()
}

// TestIssue597DiskSizeDuringCreation checks that the size query of a copy to another pool leaves the references of a running source alone.
func TestIssue597DiskSizeDuringCreation(t *testing.T) {
	f := issue597NewFixture(t, true)
	inst := &issue597SizeInstance{issue597Instance: f.instance("")}
	created := false
	inst.onMounted = func() {
		created = true
		err := f.create("snap2")
		require.NoError(t, err)
	}

	size, err := InstanceDiskBlockSize(f.b, inst, nil)
	require.NoError(t, err)
	require.True(t, created)
	require.Equal(t, int64(64*1024*1024), size)
	f.requireRunning(t, "snap0", "snap1", "snap2")
}

// issue597RecordingDriver records the volumes it's called with.
type issue597RecordingDriver struct {
	drivers.Driver
	calls      []string
	missing    []string // Names of volumes that aren't on storage.
	hasErr     error
	deleteErr  error
	busy       string // Name of the only volume that deleteErr is for, if any.
	mountErr   error
	unmountErr error
}

// record adds a call.
func (d *issue597RecordingDriver) record(call string, vol drivers.Volume) {
	d.calls = append(d.calls, fmt.Sprintf("%s %s %s %s %s", call, vol.Type(), vol.ContentType(), vol.Name(), vol.Config()["block.type"]))
}

// HasVolume returns whether the volume is on storage.
func (d *issue597RecordingDriver) HasVolume(vol drivers.Volume) (bool, error) {
	if vol.IsSnapshot() && d.hasErr != nil {
		return false, d.hasErr
	}

	return !slices.Contains(d.missing, vol.Name()), nil
}

// DeleteVolume records the deletion.
func (d *issue597RecordingDriver) DeleteVolume(vol drivers.Volume, op *operations.Operation) error {
	d.record("delete", vol)
	return nil
}

// DeleteVolumeSnapshot records the deletion.
func (d *issue597RecordingDriver) DeleteVolumeSnapshot(snapVol drivers.Volume, op *operations.Operation) error {
	d.record("delete", snapVol)
	if d.busy != "" && d.busy != snapVol.Name() {
		return nil
	}

	return d.deleteErr
}

// MountVolume records the mount.
func (d *issue597RecordingDriver) MountVolume(vol drivers.Volume, op *operations.Operation) error {
	d.record("mount", vol)
	return d.mountErr
}

// UnmountVolume records the unmount.
func (d *issue597RecordingDriver) UnmountVolume(vol drivers.Volume, keepBlockDev bool, op *operations.Operation) (bool, error) {
	d.record(fmt.Sprintf("unmount keep=%v", keepBlockDev), vol)
	return true, d.unmountErr
}

// UnmountVolumeSnapshot records the unmount.
func (d *issue597RecordingDriver) UnmountVolumeSnapshot(snapVol drivers.Volume, op *operations.Operation) (bool, error) {
	d.record("unmount", snapVol)
	return true, nil
}

// issue597RecordedInstance is the instance "vol".
type issue597RecordedInstance struct {
	*blockFormatTestInstance
	instType     instancetype.Type
	snapshots    []instance.Instance
	snapshotsErr error
}

// Type returns the type of the instance.
func (i *issue597RecordedInstance) Type() instancetype.Type {
	return i.instType
}

// Snapshots returns the snapshots that have an instance record.
func (i *issue597RecordedInstance) Snapshots() ([]instance.Instance, error) {
	return i.snapshots, i.snapshotsErr
}

// issue597RecordedBackend returns the instance "vol" of a type, with the volume snapshots s1 and s2, on a recording driver.
func issue597RecordedBackend(t *testing.T, instType instancetype.Type, format string) (*backend, *issue597RecordingDriver, *issue597RecordedInstance) {
	t.Helper()

	volType := db.StoragePoolVolumeTypeVM
	if instType == instancetype.Container {
		volType = db.StoragePoolVolumeTypeContainer
	}

	config := map[string]string{"block.type": format}
	b, _ := newBlockFormatTestBackend(t, volType, config)
	for i, snapName := range []string{"s1", "s2"} {
		issue471AddSnapshot(t, b.id, b.state, "vol/"+snapName, volType, config, time.Unix(int64(1700000001+i), 0).UTC())
	}

	d := &issue597RecordingDriver{Driver: b.driver}
	b.driver = d

	return b, d, &issue597RecordedInstance{blockFormatTestInstance: &blockFormatTestInstance{name: "vol", path: t.TempDir()}, instType: instType}
}

// TestIssue597FilesMount checks that a file request mounts and unmounts the same volume as a mount of the instance does, whatever its type, and handles the errors alike.
func TestIssue597FilesMount(t *testing.T) {
	for _, instType := range []instancetype.Type{instancetype.Container, instancetype.VM} {
		for _, running := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/running=%v", instType, running), func(t *testing.T) {
				b, d, inst := issue597RecordedBackend(t, instType, drivers.BlockVolumeTypeRaw)
				inst.running = running
				pool, ok := any(b).(interface {
					MountInstanceFiles(inst instance.Instance, op *operations.Operation) (func() error, error)
				})
				require.True(t, ok, "No mount for file requests")

				_, err := b.MountInstance(inst, nil)
				require.NoError(t, err)
				err = b.UnmountInstance(inst, nil)
				require.NoError(t, err)
				want := d.calls
				require.Len(t, want, 2)

				d.calls = nil
				unmount, err := pool.MountInstanceFiles(inst, nil)
				require.NoError(t, err)
				require.Equal(t, want[:1], d.calls)
				err = unmount()
				require.NoError(t, err)
				require.Equal(t, want, d.calls)

				// Somebody else still uses the volume.
				unmount, err = pool.MountInstanceFiles(inst, nil)
				require.NoError(t, err)
				d.unmountErr = drivers.ErrInUse
				err = unmount()
				require.NoError(t, err)

				unmount, err = pool.MountInstanceFiles(inst, nil)
				require.NoError(t, err)
				d.unmountErr = errors.New("Unmount failed")
				err = unmount()
				require.ErrorIs(t, err, d.unmountErr)

				d.calls = nil
				d.mountErr = errors.New("Mount failed")
				_, err = pool.MountInstanceFiles(inst, nil)
				require.ErrorIs(t, err, d.mountErr)
				require.Equal(t, want[:1], d.calls)
			})
		}
	}
}

// TestIssue597FilesOfStoppedVM checks that a request that activates the disk of a stopped VM deactivates it, also when two requests overlap.
func TestIssue597FilesOfStoppedVM(t *testing.T) {
	f := issue597NewFixture(t, true)
	err := f.stop()
	require.NoError(t, err)
	f.requireStopped(t)

	first := f.readFiles(t)
	second := f.readFiles(t)
	require.True(t, f.active[f.volumeName(f.vol)])
	first()
	require.True(t, f.active[f.volumeName(f.vol)])
	second()
	f.requireStopped(t)
}

// TestIssue597UnmountWithoutLayers checks that the unmount of a filesystem volume leaves its snapshots alone, as its mount does, also when it inherited the block type of its pool.
func TestIssue597UnmountWithoutLayers(t *testing.T) {
	for _, instType := range []instancetype.Type{instancetype.Container, instancetype.VM} {
		t.Run(instType.String(), func(t *testing.T) {
			b, d, inst := issue597RecordedBackend(t, instType, drivers.BlockVolumeTypeQcow2)
			err := b.UnmountInstance(inst, nil)
			require.NoError(t, err)

			var snapshots []string
			for _, call := range d.calls {
				if strings.Contains(call, "/") {
					snapshots = append(snapshots, call)
				}
			}

			if instType == instancetype.VM {
				require.Len(t, snapshots, 2)
			} else {
				require.Empty(t, snapshots)
			}
		})
	}

	t.Run("custom", func(t *testing.T) {
		config := map[string]string{"block.type": drivers.BlockVolumeTypeQcow2}
		b, _ := newBlockFormatTestBackend(t, db.StoragePoolVolumeTypeCustom, config)
		addBlockFormatTestVolume(t, b, "fs", db.StoragePoolVolumeTypeCustom, db.StoragePoolVolumeContentTypeFS, config)
		addBlockFormatTestSnapshot(t, b, "fs/s1", config)
		d := &issue597RecordingDriver{Driver: b.driver}
		b.driver = d

		_, err := b.UnmountCustomVolume(api.ProjectDefaultName, "fs", nil)
		require.NoError(t, err)
		require.Equal(t, []string{"unmount keep=false custom filesystem default_fs qcow2"}, d.calls)
	})
}

// TestIssue597DeleteInstanceLeftovers checks that the deletion of an instance takes the volume snapshots along that lost their instance record, and no others.
func TestIssue597DeleteInstanceLeftovers(t *testing.T) {
	tests := []struct {
		name      string
		format    string
		change    func(d *issue597RecordingDriver, inst *issue597RecordedInstance)
		wantErr   string
		deleted   []string // In their order.
		remaining int
	}{
		{name: "leftovers", deleted: []string{"vol/s2", "vol/s1", "vol"}},
		{
			name:    "missing",
			change:  func(d *issue597RecordingDriver, inst *issue597RecordedInstance) { d.missing = []string{"vol/s2"} },
			deleted: []string{"vol/s1", "vol"},
		},
		{
			name:    "merged_layer",
			format:  drivers.BlockVolumeTypeQcow2,
			change:  func(d *issue597RecordingDriver, inst *issue597RecordedInstance) { d.missing = []string{"vol/s2"} },
			deleted: []string{"vol/s2", "vol/s1", "vol"},
		},
		{
			name: "lookup_fails",
			change: func(d *issue597RecordingDriver, inst *issue597RecordedInstance) {
				d.hasErr = errors.New("Storage is away")
			},
			wantErr:   "Storage is away",
			remaining: 2,
		},
		{
			name: "deletion_fails",
			change: func(d *issue597RecordingDriver, inst *issue597RecordedInstance) {
				d.deleteErr = errors.New("Snapshot is busy")
			},
			wantErr:   "Snapshot is busy",
			deleted:   []string{"vol/s2"},
			remaining: 2,
		},
		{
			name: "later_deletion_fails",
			change: func(d *issue597RecordingDriver, inst *issue597RecordedInstance) {
				d.deleteErr = errors.New("Snapshot is busy")
				d.busy = "vol/s1"
			},
			wantErr:   "Snapshot is busy",
			deleted:   []string{"vol/s2", "vol/s1"},
			remaining: 1,
		},
		{
			name: "wanted_snapshots",
			change: func(d *issue597RecordingDriver, inst *issue597RecordedInstance) {
				inst.snapshots = []instance.Instance{inst}
			},
			wantErr:   "Cannot remove an instance volume that has snapshots",
			remaining: 2,
		},
		{
			name: "records_unreadable",
			change: func(d *issue597RecordingDriver, inst *issue597RecordedInstance) {
				inst.snapshotsErr = errors.New("Database is away")
			},
			wantErr:   "Database is away",
			remaining: 2,
		},
	}

	for _, instType := range []instancetype.Type{instancetype.Container, instancetype.VM} {
		for _, tt := range tests {
			// Only VMs have layers.
			if tt.format != "" && instType != instancetype.VM {
				continue
			}

			t.Run(instType.String()+"/"+tt.name, func(t *testing.T) {
				format := tt.format
				if format == "" {
					format = drivers.BlockVolumeTypeRaw
				}

				b, d, inst := issue597RecordedBackend(t, instType, format)
				if tt.change != nil {
					tt.change(d, inst)
				}

				err := b.DeleteInstance(inst, nil)
				if tt.wantErr == "" {
					require.NoError(t, err)
				} else {
					require.ErrorContains(t, err, tt.wantErr)
				}

				var deleted []string
				for _, call := range d.calls {
					fields := strings.Fields(call)
					if fields[0] == "delete" {
						deleted = append(deleted, fields[3])
					}
				}

				require.Equal(t, tt.deleted, deleted)

				volType, err := InstanceTypeToVolumeType(instType)
				require.NoError(t, err)
				snapshots, err := VolumeDBSnapshotsGet(b, api.ProjectDefaultName, "vol", volType)
				require.NoError(t, err)
				require.Len(t, snapshots, tt.remaining)

				_, err = VolumeDBGet(b, api.ProjectDefaultName, "vol", volType)
				if tt.wantErr == "" {
					require.True(t, response.IsNotFoundError(err), "The volume record is still there: %v", err)
				} else {
					require.NoError(t, err)
				}
			})
		}
	}
}
