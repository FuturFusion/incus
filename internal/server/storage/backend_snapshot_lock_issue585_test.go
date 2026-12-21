//go:build linux && cgo && !agent

package storage

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/internal/server/db/cluster"
	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/state"
	"github.com/lxc/incus/v7/internal/server/storage/drivers"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/revert"
)

// issue585QemuImg is a qemu-img that names each new layer, keeps its backing file, and refuses to format a volume QEMU has open, as the image lock does.
const issue585QemuImg = `#!/bin/sh
for arg in "$@"; do
	case "$previous $arg" in
		"-b /dev/"*) backing="$arg" ;;
		*" /dev/"*) path="$arg" ;;
	esac
	previous="$arg"
done

cd "$INCUS_153_DIR" || exit 1
IFS= read -r layer < "lv-${path##*/}"
[ -n "$layer" ] || exit 1
case "$1 $*" in
	"info "*" --backing-chain "*)
		chain='{}]'
		name="${path##*/}"
		for layer in "lv-${name%.block}"-*.block; do
			[ ! -s "$layer" ] || chain="{\"backing-filename\": \"${path%/*}/${layer#lv-}\"}, $chain"
		done

		printf '[%s\n' "$chain"
		;;
	"info "*)
		[ ! -e "backing-$layer" ] || IFS= read -r backing < "backing-$layer"
		printf '{"virtual-size": 67108864, "format": "qcow2", "backing-filename": "%s"}\n' "$backing"
		;;
	"create "*)
		while IFS= read -r open; do
			[ "$open" != "$layer" ] || exit 1
		done < open

		count=1
		while [ -e "backing-new$count" ]; do count=$((count + 1)); done
		printf '%s\n' "$backing" > "backing-new$count"
		printf 'new%d\n' "$count" > "lv-${path##*/}"
		;;
	*) exit 1 ;;
esac
`

// issue585Btrfs keeps the config subvolumes as directories.
const issue585Btrfs = `#!/bin/sh
case "$1 $2" in
	"subvolume snapshot") /bin/mkdir -p "$4" ;;
	"subvolume delete") [ ! -d "$3" ] || /bin/rmdir "$3" ;;
	"filesystem sync") ;;
	*) exit 1 ;;
esac
`

// issue585Fixture is a running VM with a qcow2 chain, whose volumes hold the name of the layer they contain.
type issue585Fixture struct {
	*issue256Fixture
	vm      bool
	stopped bool

	mu    sync.Mutex
	nodes []string // Layers of the running chain, oldest first.

	onCount   func() // Runs once after a deletion counted the nodes.
	onCommit  func() // Runs once inside a live commit.
	onSwap    func() // Runs once after a creation replaced the head's volume.
	onCleanup func() // Runs once when a creation starts to roll back its volumes.
	onFormat  func() // Runs once after a restore checked the head, before it formats a new one.
	mounts    int    // Mounts of the stopped VM's disk while onFormat is set.
}

// hook runs and clears a hook.
func (f *issue585Fixture) hook(hook *func()) {
	f.mu.Lock()
	run := *hook
	*hook = nil
	f.mu.Unlock()

	if run != nil {
		run()
	}
}

// setNodes changes the running chain and tells the fake qemu-img which layers are open; f.mu must be held.
func (f *issue585Fixture) setNodes(nodes []string) error {
	f.nodes = nodes

	return os.WriteFile(filepath.Join(f.d.dir, "open"), []byte(strings.Join(nodes, "\n")+"\n"), 0o600)
}

// volumes returns the layer each existing logical volume holds.
func (f *issue585Fixture) volumes(t *testing.T) map[string]string {
	t.Helper()

	files, err := filepath.Glob(filepath.Join(f.d.dir, "lv-*"))
	require.NoError(t, err)

	volumes := map[string]string{}
	for _, file := range files {
		layer := f.marker(t, strings.TrimPrefix(filepath.Base(file), "lv-"))
		if layer != "" {
			volumes[strings.TrimPrefix(filepath.Base(file), "lv-")] = layer
		}
	}

	return volumes
}

// lvName returns the logical volume name of the disk, or of one of its snapshots.
func (f *issue585Fixture) lvName(t *testing.T, snapName string) string {
	t.Helper()

	vol := f.vol
	if snapName != "" {
		vol = f.b.GetVolume(f.vol.Type(), f.vol.ContentType(), f.vol.Name()+"/"+snapName, f.vol.Config())
	}

	path, err := f.b.driver.GetQcow2BackingFilePath(vol)
	require.NoError(t, err)

	return filepath.Base(path)
}

// records returns the snapshot records of the disk in their order.
func (f *issue585Fixture) records(t *testing.T) []string {
	t.Helper()

	name := "vol"
	if f.vm {
		name = "vm1"
	}

	snaps, err := VolumeDBSnapshotsGet(f.b, api.ProjectDefaultName, name, f.vol.Type())
	require.NoError(t, err)

	records := []string{}
	for _, snap := range snaps {
		records = append(records, strings.TrimPrefix(snap.Name, name+"/"))
	}

	return records
}

// requireChain checks that records, logical volumes and running chain agree on the layers and their order.
func (f *issue585Fixture) requireChain(t *testing.T, snapshots []string, layers []string) {
	t.Helper()

	volumes := map[string]string{f.lvName(t, ""): layers[len(layers)-1]}
	for i, snapName := range snapshots {
		volumes[f.lvName(t, snapName)] = layers[i]
	}

	require.Equal(t, layers, f.nodes, "Running chain")
	require.Equal(t, volumes, f.volumes(t), "Logical volumes")
	require.Equal(t, snapshots, f.records(t), "Snapshot records")
}

// create creates a snapshot of the disk.
func (f *issue585Fixture) create(snapName string) error {
	if f.vm {
		snap := &issue585Instance{issue153Instance: &issue153Instance{name: "vm1/" + snapName}, f: f}
		src := &issue585Instance{issue153Instance: &issue153Instance{name: "vm1"}, f: f}

		return f.b.CreateInstanceSnapshot(snap, src, nil)
	}

	return f.b.CreateCustomVolumeSnapshot(api.ProjectDefaultName, "vol", snapName, time.Time{}, false, nil)
}

// remove deletes a snapshot of the disk.
func (f *issue585Fixture) remove(snapName string) error {
	if f.vm {
		return f.b.DeleteInstanceSnapshot(&issue585Instance{issue153Instance: &issue153Instance{name: "vm1/" + snapName}, f: f}, true, nil)
	}

	return f.b.DeleteCustomVolumeSnapshot(api.ProjectDefaultName, "vol/"+snapName, nil)
}

// issue585Driver replaces the volume creation of a snapshot; renames, locks and removals stay those of the lvmcluster driver.
type issue585Driver struct {
	drivers.Driver
	f *issue585Fixture
}

// CreateVolumeSnapshot creates a new head and gives the head's volume the snapshot's name, in the order of the LVM driver.
func (d *issue585Driver) CreateVolumeSnapshot(snapVol drivers.Volume, op *operations.Operation) error {
	if snapVol.Config()["block.type"] != drivers.BlockVolumeTypeQcow2 {
		return nil
	}

	_, snapName, _ := api.GetParentAndSnapshotName(snapVol.Name())
	head := d.f.lvName(d.f.running.t, "")
	layer := d.f.marker(d.f.running.t, head)
	if layer == "" {
		return errors.New("Failed to find logical volume")
	}

	snapPath, err := d.f.b.driver.GetQcow2BackingFilePath(snapVol)
	if err != nil {
		return err
	}

	newHead := strings.Replace(head, "_", "+", 1)
	d.f.writeMarker(d.f.running.t, newHead, "blank")
	err = drivers.Qcow2Create(filepath.Join(filepath.Dir(snapPath), newHead), snapPath, 0)
	newLayer := d.f.marker(d.f.running.t, newHead)
	d.f.writeMarker(d.f.running.t, newHead, "")
	if err != nil {
		return err
	}

	d.f.writeMarker(d.f.running.t, d.f.lvName(d.f.running.t, snapName), layer)
	d.f.writeMarker(d.f.running.t, head, newLayer)
	d.f.hook(&d.f.onSwap)

	return nil
}

// Qcow2DeletionCleanup runs the hook before the real clean-up.
func (d *issue585Driver) Qcow2DeletionCleanup(snapVol drivers.Volume, childName string) error {
	d.f.hook(&d.f.onCleanup)

	return d.Driver.Qcow2DeletionCleanup(snapVol, childName)
}

// MountVolume runs the hook at the second mount, as a restore mounts the disk for its check and then for the new head.
func (d *issue585Driver) MountVolume(vol drivers.Volume, op *operations.Operation) error {
	if d.f.stopped && d.f.onFormat != nil && vol.ContentType() == drivers.ContentTypeBlock {
		d.f.mounts++
		if d.f.mounts == 2 {
			d.f.hook(&d.f.onFormat)
		}
	}

	return d.Driver.MountVolume(vol, op)
}

// SetVolumeQuota accepts any size.
func (d *issue585Driver) SetVolumeQuota(vol drivers.Volume, size string, allowUnsafeResize bool, op *operations.Operation) error {
	return nil
}

// MountVolumeSnapshot takes a reference.
func (d *issue585Driver) MountVolumeSnapshot(snapVol drivers.Volume, op *operations.Operation) error {
	snapVol.MountRefCountIncrement()
	return nil
}

// VolumeSnapshots returns none, so that no task looks for the devices of the snapshots.
func (d *issue585Driver) VolumeSnapshots(vol drivers.Volume, op *operations.Operation) ([]string, error) {
	return nil, nil
}

// GetVolumeDiskPath returns the path without resolving it, unless it's set to fail once.
func (d *issue585Driver) GetVolumeDiskPath(vol drivers.Volume) (string, error) {
	if os.Remove(filepath.Join(d.f.d.dir, "fail-path")) == nil {
		return "", errors.New("Injected path failure")
	}

	return d.GetQcow2BackingFilePath(vol)
}

// ValidateVolume accepts any config.
func (d *issue585Driver) ValidateVolume(vol drivers.Volume, removeUnknownKeys bool) error {
	return nil
}

// issue585Instance is the running VM, or one of its snapshots.
type issue585Instance struct {
	*issue153Instance
	f *issue585Fixture
}

// ID returns an ID that has database records.
func (i *issue585Instance) ID() int {
	return 1
}

// IsRunning returns whether the VM runs.
func (i *issue585Instance) IsRunning() bool {
	return !i.f.stopped
}

// Snapshots returns none, as a restore looks at them for dependent disks only.
func (i *issue585Instance) Snapshots() ([]instance.Instance, error) {
	return nil, nil
}

// RunPath returns a directory without any mirror.
func (i *issue585Instance) RunPath() string {
	return filepath.Join(i.f.d.dir, "run")
}

// CreationDate returns now.
func (i *issue585Instance) CreationDate() time.Time {
	return time.Now().UTC()
}

// IsStateful returns false.
func (i *issue585Instance) IsStateful() bool {
	return false
}

// IsFrozen returns false.
func (i *issue585Instance) IsFrozen() bool {
	return false
}

// ForEachDependentDiskType finds no dependent disk.
func (i *issue585Instance) ForEachDependentDiskType(diskAction func(dev deviceConfig.DeviceNamed) error) error {
	return nil
}

// Qcow2BlockCount returns the length of the chain.
func (i *issue585Instance) Qcow2BlockCount(devName string) (int, error) {
	i.f.mu.Lock()
	count := len(i.f.nodes)
	i.f.mu.Unlock()

	i.f.hook(&i.f.onCount)

	return count, nil
}

// PrepareQcow2Snapshot records the layer the new overlay goes on top of.
func (i *issue585Instance) PrepareQcow2Snapshot(devPath string, devName string) (instance.Qcow2SnapshotSwitch, revert.Hook, error) {
	i.f.mu.Lock()
	defer i.f.mu.Unlock()

	return instance.Qcow2SnapshotSwitch{Node: i.f.nodes[len(i.f.nodes)-1], Overlay: i.f.marker(i.f.running.t, filepath.Base(devPath))}, func() {}, nil
}

// SwitchQcow2Snapshots puts the overlays on top, unless a layer below them is gone.
func (i *issue585Instance) SwitchQcow2Snapshots(switches []instance.Qcow2SnapshotSwitch) error {
	i.f.mu.Lock()
	defer i.f.mu.Unlock()

	for _, sw := range switches {
		if i.f.nodes[len(i.f.nodes)-1] != sw.Node {
			return fmt.Errorf("Block node %q not found", sw.Node)
		}

		err := i.f.setNodes(append(i.f.nodes, sw.Overlay))
		if err != nil {
			return err
		}
	}

	return nil
}

// CreateQcow2Snapshot puts the new overlay on top.
func (i *issue585Instance) CreateQcow2Snapshot(devPath string, devName string, snapshotName string, backingFilename string, stateful bool) error {
	i.f.mu.Lock()
	defer i.f.mu.Unlock()

	return i.f.setNodes(append(i.f.nodes, i.f.marker(i.f.running.t, filepath.Base(devPath))))
}

// DeleteQcow2Snapshot merges the layer above the snapshot's into it.
func (i *issue585Instance) DeleteQcow2Snapshot(devName string, snapshotIndex int, backingFilename string, beforeSwitch func() error) error {
	i.f.hook(&i.f.onCommit)

	err := beforeSwitch()
	if err != nil {
		return err
	}

	i.f.mu.Lock()
	defer i.f.mu.Unlock()

	if snapshotIndex < 0 || snapshotIndex+1 >= len(i.f.nodes) {
		return fmt.Errorf("Incorrect snapshot index: %d", snapshotIndex)
	}

	if snapshotIndex+2 < len(i.f.nodes) && backingFilename == "" {
		return errors.New("The running disk gained a newer layer")
	}

	merged := i.f.nodes[snapshotIndex] + "+" + i.f.nodes[snapshotIndex+1]
	for name, layer := range i.f.volumes(i.f.running.t) {
		if layer == i.f.nodes[snapshotIndex] {
			i.f.writeMarker(i.f.running.t, name, merged)
		}
	}

	return i.f.setNodes(slices.Concat(i.f.nodes[:snapshotIndex], []string{merged}, i.f.nodes[snapshotIndex+2:]))
}

// issue585NewFixture returns a running VM whose root disk or custom volume "vol" has the snapshots snap0, snap1 and the extra ones.
func issue585NewFixture(t *testing.T, vm bool, extraSnapshots ...string) *issue585Fixture {
	t.Helper()

	f := &issue585Fixture{issue256Fixture: issue256NewFixture(t, vm, extraSnapshots...), vm: vm}
	f.b.driver = &issue585Driver{Driver: f.b.driver, f: f}
	f.vol = f.b.GetVolume(f.vol.Type(), f.vol.ContentType(), f.vol.Name(), f.vol.Config())

	for name, script := range map[string]string{"qemu-img": issue585QemuImg, "btrfs": issue585Btrfs} {
		err := os.WriteFile(filepath.Join(os.Getenv("PATH"), name), []byte(script), 0o700)
		require.NoError(t, err)
	}

	for _, snapshots := range []bool{false, true} {
		err := os.MkdirAll(filepath.Dir(InstancePath((&issue153Instance{}).Type(), api.ProjectDefaultName, "vm1", snapshots)), 0o711)
		require.NoError(t, err)
	}

	err := f.setNodes(slices.Concat([]string{"snap0", "snap1"}, extraSnapshots, []string{"head"}))
	require.NoError(t, err)

	instance.Load = func(s *state.State, args db.InstanceArgs, p api.Project) (instance.Instance, error) {
		return &issue585Instance{issue153Instance: &issue153Instance{name: "vm1"}, f: f}, nil
	}

	return f
}

// issue585Run is a call in its own goroutine.
type issue585Run struct {
	fn   string
	err  error
	done chan struct{}
}

// issue585Go runs call, whose backend function is fn, in its own goroutine, which ends before the test's clean-up.
func issue585Go(t *testing.T, fn string, call func() error) *issue585Run {
	t.Helper()

	r := &issue585Run{fn: fn, done: make(chan struct{})}
	t.Cleanup(func() { _ = r.wait(t) })
	go func() {
		defer close(r.done)
		r.err = call()
	}()

	return r
}

// waits returns true once the call is parked on a named lock, or false once it ended or reached the barrier.
func (r *issue585Run) waits(t *testing.T, barrier <-chan struct{}) bool {
	t.Helper()

	buf := make([]byte, 4<<20)
	for deadline := time.Now().Add(time.Minute); time.Now().Before(deadline); time.Sleep(time.Millisecond) {
		select {
		case <-r.done:
			return false
		case <-barrier:
			return false
		default:
		}

		for _, stack := range strings.Split(string(buf[:runtime.Stack(buf, true)]), "\n\n") {
			status, frames, _ := strings.Cut(stack, "\n")
			if strings.Contains(status, "[select") && strings.HasPrefix(frames, "github.com/lxc/incus/v7/internal/server/locking.Lock(") && strings.Contains(frames, "."+r.fn+"(") {
				return true
			}
		}
	}

	t.Errorf("%s neither waits nor ends", r.fn)

	return false
}

// wait returns the result of the call.
func (r *issue585Run) wait(t *testing.T) error {
	t.Helper()

	select {
	case <-r.done:
		return r.err
	case <-time.After(time.Minute):
		require.Fail(t, r.fn+" doesn't end")
		return nil
	}
}

// restore restores the newest snapshot of the disk of the stopped VM.
func (f *issue585Fixture) restore(snapName string) error {
	if f.vm {
		snap := &issue585Instance{issue153Instance: &issue153Instance{name: "vm1/" + snapName}, f: f}
		inst := &issue585Instance{issue153Instance: &issue153Instance{name: "vm1"}, f: f}

		return f.b.RestoreInstanceSnapshot(inst, snap, nil)
	}

	return f.b.RestoreCustomVolume(api.ProjectDefaultName, "vol", snapName, false, nil)
}

// createName returns the backend function that creates a snapshot of the disk.
func (f *issue585Fixture) createName() string {
	if f.vm {
		return "CreateInstanceSnapshot"
	}

	return "createCustomVolumeSnapshot"
}

// removeName returns the backend function that deletes a snapshot of the disk.
func (f *issue585Fixture) removeName() string {
	if f.vm {
		return "DeleteInstanceSnapshot"
	}

	return "DeleteCustomVolumeSnapshot"
}

// issue585Disks runs a test for a custom volume and for a VM's root disk.
func issue585Disks(t *testing.T, test func(t *testing.T, vm bool)) {
	t.Helper()

	t.Run("custom", func(t *testing.T) { test(t, false) })
	t.Run("vm", func(t *testing.T) { test(t, true) })
}

// TestIssue585CreateDuringDelete checks that a creation waits for a deletion of the newest snapshot that already counted the layers.
func TestIssue585CreateDuringDelete(t *testing.T) {
	issue585Disks(t, func(t *testing.T, vm bool) {
		f := issue585NewFixture(t, vm)
		swapped := make(chan struct{})
		deleted := make(chan struct{})

		// Without exclusion the creation replaces the head's volume now and goes on once the deletion is done.
		f.onSwap = func() {
			close(swapped)
			<-deleted
		}

		var creation *issue585Run
		waited := false
		f.onCount = func() {
			creation = issue585Go(t, f.createName(), func() error { return f.create("snap2") })
			waited = creation.waits(t, swapped)
		}

		deleteErr := f.remove("snap1")
		close(deleted)
		createErr := creation.wait(t)

		require.NoError(t, deleteErr)
		require.NoError(t, createErr)
		f.requireChain(t, []string{"snap0", "snap2"}, []string{"snap0", "snap1+head", "new1"})
		require.True(t, waited, "The creation didn't wait")
	})
}

// TestIssue585CreateDuringCommit checks that a creation waits for a live commit, without a record of its own.
func TestIssue585CreateDuringCommit(t *testing.T) {
	issue585Disks(t, func(t *testing.T, vm bool) {
		f := issue585NewFixture(t, vm)

		var creation *issue585Run
		var records []string
		waited := false
		f.onCommit = func() {
			creation = issue585Go(t, f.createName(), func() error { return f.create("snap2") })
			waited = creation.waits(t, nil)
			records = f.records(t)
		}

		require.NoError(t, f.remove("snap0"))
		require.NoError(t, creation.wait(t))
		require.True(t, waited, "The creation didn't wait")
		require.Equal(t, []string{"snap0", "snap1"}, records, "Records during the commit")
		f.requireChain(t, []string{"snap1", "snap2"}, []string{"snap0+snap1", "head", "new1"})
	})
}

// TestIssue585DeleteNeighbours checks that deleting two neighbouring snapshots at once merges both layers.
func TestIssue585DeleteNeighbours(t *testing.T) {
	issue585Disks(t, func(t *testing.T, vm bool) {
		f := issue585NewFixture(t, vm, "snap2")

		// The volume of snap1 is moved aside during this commit.
		var deletion *issue585Run
		waited := false
		f.onCommit = func() {
			deletion = issue585Go(t, f.removeName(), func() error { return f.remove("snap1") })
			waited = deletion.waits(t, nil)
		}

		require.NoError(t, f.remove("snap0"))
		require.NoError(t, deletion.wait(t))
		f.requireChain(t, []string{"snap2"}, []string{"snap0+snap1+snap2", "head"})

		require.NoError(t, f.remove("snap2"))
		f.requireChain(t, []string{}, []string{"snap0+snap1+snap2+head"})
		require.True(t, waited, "The neighbouring deletion didn't wait")
	})
}

// TestIssue585RollbackExcludesDelete checks that a deletion waits for the whole rollback of a failed creation.
func TestIssue585RollbackExcludesDelete(t *testing.T) {
	issue585Disks(t, func(t *testing.T, vm bool) {
		f := issue585NewFixture(t, vm)
		err := os.WriteFile(filepath.Join(f.d.dir, "fail-path"), nil, 0o600)
		require.NoError(t, err)

		var deletion *issue585Run
		waited := false
		f.onCleanup = func() {
			deletion = issue585Go(t, f.removeName(), func() error { return f.remove("snap1") })
			waited = deletion.waits(t, nil)
		}

		require.Error(t, f.create("snap2"))
		require.NoError(t, deletion.wait(t))
		require.True(t, waited, "The deletion didn't wait")
		f.requireChain(t, []string{"snap0"}, []string{"snap0", "snap1+head"})
	})
}

// TestIssue585CreateDuringRestore checks that a creation waits for a restore, so that its snapshot is part of the restored chain.
func TestIssue585CreateDuringRestore(t *testing.T) {
	issue585Disks(t, func(t *testing.T, vm bool) {
		f := issue585NewFixture(t, vm)
		f.stopped = true
		require.NoError(t, f.setNodes(nil))

		backing := map[string]string{"snap1": "/dev/vg/" + f.lvName(t, "snap0"), "head": "/dev/vg/" + f.lvName(t, "snap1")}
		for layer, path := range backing {
			err := os.WriteFile(filepath.Join(f.d.dir, "backing-"+layer), []byte(path+"\n"), 0o600)
			require.NoError(t, err)
		}

		var creation *issue585Run
		waited := false
		f.onFormat = func() {
			creation = issue585Go(t, f.createName(), func() error { return f.create("snap2") })
			waited = creation.waits(t, nil)
		}

		require.NoError(t, f.restore("snap1"))
		require.NoError(t, creation.wait(t))

		// Follow the backing files from the head down.
		chain := []string{}
		for path := "/dev/vg/" + f.lvName(t, ""); path != ""; {
			require.NotContains(t, chain, filepath.Base(path), "Cycle in the backing chain")
			chain = append([]string{filepath.Base(path)}, chain...)
			info, err := drivers.Qcow2Info(path)
			require.NoError(t, err)
			path = info.BackingFilename
		}

		require.Equal(t, []string{"snap0", "snap1", "snap2"}, f.records(t))
		require.Equal(t, []string{f.lvName(t, "snap0"), f.lvName(t, "snap1"), f.lvName(t, "snap2"), f.lvName(t, "")}, chain)
		require.Equal(t, "new1", f.volumes(t)[f.lvName(t, "snap2")], "The snapshot doesn't hold the restored disk")
		require.True(t, waited, "The creation didn't wait")
	})
}

// TestIssue585OtherVolumes checks that volumes don't wait for each other, also with the same name in different projects.
func TestIssue585OtherVolumes(t *testing.T) {
	for _, tt := range []struct{ projectName, volName string }{{api.ProjectDefaultName, "vol2"}, {"p2", "vol"}} {
		t.Run(tt.projectName+"-"+tt.volName, func(t *testing.T) {
			f := issue585NewFixture(t, false)
			err := f.b.state.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
				if tt.projectName != api.ProjectDefaultName {
					_, err := cluster.CreateProject(ctx, tx.Tx(), cluster.Project{Name: tt.projectName})
					if err != nil {
						return err
					}
				}

				_, err := tx.CreateStoragePoolVolume(ctx, tt.projectName, tt.volName, "", db.StoragePoolVolumeTypeCustom, f.b.id, nil, db.StoragePoolVolumeContentTypeBlock, time.Now())

				return err
			})
			require.NoError(t, err)

			waited := false
			var other *issue585Run
			f.onSwap = func() {
				other = issue585Go(t, "createCustomVolumeSnapshot", func() error {
					return f.b.CreateCustomVolumeSnapshot(tt.projectName, tt.volName, "snap0", time.Time{}, false, nil)
				})

				waited = other.waits(t, nil)
			}

			require.NoError(t, f.create("snap2"))
			require.NoError(t, other.wait(t))
			require.False(t, waited, "The other volume waited")
		})
	}
}
