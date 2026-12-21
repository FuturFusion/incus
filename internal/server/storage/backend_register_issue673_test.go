//go:build linux && cgo && !agent

package storage

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/locking"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/storage/drivers"
)

// issue673Driver lets the mount of a layer whose logical volume is missing fail, as the LVM driver's activation does.
type issue673Driver struct {
	*issue597Driver
	failMount   string // Fails to mount although its logical volume exists.
	probeErr    error  // Answer of every existence check.
	probes      int
	unsupported bool // The driver can't repair layers.
}

// HasVolume counts the existence checks.
func (d *issue673Driver) HasVolume(vol drivers.Volume) (bool, error) {
	d.probes++
	if d.probeErr != nil {
		return false, d.probeErr
	}

	return d.issue597Driver.HasVolume(vol)
}

// Qcow2RepairMovedAside answers for a driver without the repair, or repairs.
func (d *issue673Driver) Qcow2RepairMovedAside(vol drivers.Volume, decide func() (string, bool, error)) (bool, error) {
	if d.unsupported {
		return false, drivers.ErrNotSupported
	}

	return d.issue597Driver.Qcow2RepairMovedAside(vol, decide)
}

// missing returns whether the logical volume of a block volume is gone.
func (d *issue673Driver) missing(vol drivers.Volume) bool {
	return vol.ContentType() == drivers.ContentTypeBlock && d.f.marker(d.f.running.t, d.f.volumeName(vol)) == ""
}

// MountVolume fails for a disk without its logical volume.
func (d *issue673Driver) MountVolume(vol drivers.Volume, op *operations.Operation) error {
	if d.missing(vol) {
		return fmt.Errorf("Failed to find logical volume %q", d.f.volumeName(vol))
	}

	return d.issue597Driver.MountVolume(vol, op)
}

// MountVolumeSnapshot fails for a snapshot without its logical volume.
func (d *issue673Driver) MountVolumeSnapshot(snapVol drivers.Volume, op *operations.Operation) error {
	if d.missing(snapVol) || snapVol.Name() == d.failMount {
		return fmt.Errorf("Failed to find logical volume %q", d.f.volumeName(snapVol))
	}

	return d.issue597Driver.MountVolumeSnapshot(snapVol, op)
}

// issue673Instance is the VM, whose QEMU answers whether an interrupted snapshot deletion switched its disk.
type issue673Instance struct {
	*issue597Instance
	switched bool
	err      error
	asked    []string
}

// Qcow2LeftMergeSwitched records the question and gives the configured answer.
func (i *issue673Instance) Qcow2LeftMergeSwitched(devName string, snapshotIndex int, snapshotCount int) (bool, error) {
	i.asked = append(i.asked, fmt.Sprintf("%s %d/%d", devName, snapshotIndex, snapshotCount))
	return i.switched, i.err
}

// issue673Fixture models a running VM whose layers an interrupted snapshot deletion can leave renamed.
type issue673Fixture struct {
	*issue597Fixture
	vm     *issue673Instance
	driver *issue673Driver
}

// issue673NewFixture returns a running VM with snap0, snap1 and its disk, mounted, with an lvs that reports closed volumes.
func issue673NewFixture(t *testing.T) *issue673Fixture {
	t.Helper()

	return issue673NewFixtureOn(t, true)
}

// issue673NewFixtureOn does the same for the VM's root disk or for the custom volume "vol" attached to it.
func issue673NewFixtureOn(t *testing.T, vm bool) *issue673Fixture {
	t.Helper()

	f := &issue673Fixture{issue597Fixture: issue597NewFixture(t, vm)}
	f.driver = &issue673Driver{issue597Driver: f.b.driver.(*issue597Driver)}
	f.b.driver = f.driver
	f.vm = &issue673Instance{issue597Instance: f.instance("")}

	open := `lv_device_open) printf '1\n' ;;`
	require.Equal(t, 1, strings.Count(issue153Commands, open))
	lvs := strings.Replace(issue153Commands, open, `lv_device_open) if [ -e "$state/closed-${last#*/}" ]; then printf '0\n'; elif [ -e "$state/inactive-${last#*/}" ]; then printf '%s\n' -1; else printf '1\n'; fi ;;`, 1)
	err := os.WriteFile(filepath.Join(os.Getenv("PATH"), "lvs"), []byte(lvs), 0o700)
	require.NoError(t, err)

	// Each layer names the one below it, the oldest none.
	f.backing(t, "head", "snap1")
	f.backing(t, "snap1", "snap0")
	return f
}

// backing lets the image of a layer name the volume of a snapshot as its backing file.
func (f *issue673Fixture) backing(t *testing.T, layer string, snapName string) {
	t.Helper()

	path, err := f.b.driver.GetQcow2BackingFilePath(f.snapshot(snapName))
	require.NoError(t, err)
	err = os.WriteFile(filepath.Join(f.d.dir, "backing-"+layer), []byte(path+"\n"), 0o600)
	require.NoError(t, err)
}

// mountedConfig makes the config of a snapshot look mounted, which the deletion of its record checks.
func (f *issue673Fixture) mountedConfig(t *testing.T, snapName string) {
	t.Helper()

	path := f.snapshot(snapName).NewVMBlockFilesystemVolume().MountPath()
	require.NoError(t, os.RemoveAll(path))
	require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o700))
	require.NoError(t, os.Symlink("/proc", path))
}

// lv returns the logical volume name of the disk, or of one of its snapshots, and its temporary name.
func (f *issue673Fixture) lv(t *testing.T, snapName string) (string, string) {
	t.Helper()

	name := f.lvName(t, snapName)
	return name, strings.Replace(name, "_", ".", 1)
}

// removeLV takes a logical volume away.
func (f *issue673Fixture) removeLV(t *testing.T, name string) {
	t.Helper()

	err := os.WriteFile(filepath.Join(f.d.dir, "lv-"+name), nil, 0o600)
	require.NoError(t, err)
}

// moveAside renames a layer's logical volume to its temporary name, as an interrupted live deletion leaves it.
func (f *issue673Fixture) moveAside(t *testing.T, snapName string) {
	t.Helper()

	name, tmp := f.lv(t, snapName)
	f.writeMarker(t, tmp, f.marker(t, name))
	f.removeLV(t, name)
}

// merge puts the layer above snapName into its volume and the running chain, as QEMU's switch does.
func (f *issue673Fixture) merge(t *testing.T, snapName string, above string) {
	t.Helper()

	name, _ := f.lv(t, snapName)
	aboveName, _ := f.lv(t, above)
	layer := f.marker(t, name)
	merged := layer + "+" + f.marker(t, aboveName)
	f.writeMarker(t, name, merged)

	f.mu.Lock()
	defer f.mu.Unlock()

	i := slices.Index(f.nodes, layer)
	require.GreaterOrEqual(t, i, 0)
	require.NoError(t, f.setNodes(slices.Concat(f.nodes[:i], []string{merged}, f.nodes[i+2:])))
}

// close marks a logical volume as held by nobody.
func (f *issue673Fixture) close(t *testing.T, name string) {
	t.Helper()

	err := os.WriteFile(filepath.Join(f.d.dir, "closed-"+name), nil, 0o600)
	require.NoError(t, err)
}

// requireRegistered checks the references of the disk and of each snapshot layer, and that the VM kept its config.
func (f *issue673Fixture) requireRegistered(t *testing.T, refs map[string]int) {
	t.Helper()

	require.Empty(t, f.refused, "Volumes to be deactivated while QEMU has them open")
	require.True(t, f.active[f.volumeName(f.vol.NewVMBlockFilesystemVolume())], "The running VM's config was unmounted")
	require.Equal(t, 1, f.references(f.vol), "References of the disk")
	require.Equal(t, 1, f.references(f.vol.NewVMBlockFilesystemVolume()), "References of the disk's config")
	for snapName, want := range refs {
		snap := f.snapshot(snapName)
		require.Equal(t, want, f.references(snap), "References of %q", snapName)
		require.Equal(t, want, f.references(snap.NewVMBlockFilesystemVolume()), "References of the config of %q", snapName)
	}
}

// TestIssue673RegisterMergedRecord checks that a restarted daemon keeps the mounts of a VM whose snapshot record outlived its merged volume, and that the repeated deletion ends it.
func TestIssue673RegisterMergedRecord(t *testing.T) {
	f := issue673NewFixture(t)
	f.merge(t, "snap0", "snap1")
	snap0, _ := f.lv(t, "snap0")
	snap1, _ := f.lv(t, "snap1")
	f.writeMarker(t, snap1, f.marker(t, snap0))
	f.removeLV(t, snap0)

	f.resetReferences()
	err := f.b.RegisterInstanceMount(f.vm)
	require.NoError(t, err)
	require.Empty(t, f.vm.asked, "QEMU was asked without a volume under a temporary name")
	f.requireRegistered(t, map[string]int{"snap0": 0, "snap1": 1})

	err = f.remove("snap0")
	require.NoError(t, err)
	require.Equal(t, []string{"snap1"}, f.records(t))
	f.requireRegistered(t, map[string]int{"snap1": 1})
}

// TestIssue673RegisterMovedAside checks that a restarted daemon gives a running VM's layer left under its temporary name its name back, as QEMU's settled graph says.
func TestIssue673RegisterMovedAside(t *testing.T) {
	tests := []struct {
		name     string
		layer    string // The layer left aside, the disk when empty.
		switched bool
		err      error
		open     bool              // The replaced volume is still held.
		want     map[string]string // Layer each logical volume holds afterwards, by snapshot name ("" the disk, "tmp" the temporary name).
		refs     map[string]int
		asked    string
		renamed  bool
	}{
		{name: "older-put-back", layer: "snap1", asked: "root 0/2", renamed: true, want: map[string]string{"snap0": "snap0", "snap1": "snap1", "": "head", "tmp": ""}, refs: map[string]int{"snap0": 1, "snap1": 1}},
		{name: "older-finished", layer: "snap1", switched: true, asked: "root 0/2", renamed: true, want: map[string]string{"snap0": "", "snap1": "snap0+snap1", "": "head", "tmp": ""}, refs: map[string]int{"snap0": 1, "snap1": 1}},
		{name: "older-finished-held", layer: "snap1", switched: true, open: true, asked: "root 0/2", renamed: true, want: map[string]string{"snap0": "", "snap1": "snap0+snap1", "": "head", "tmp": "snap1"}, refs: map[string]int{"snap0": 1, "snap1": 1}},
		{name: "older-undecided", layer: "snap1", err: errors.New("Unexpected chain"), asked: "root 0/2", want: map[string]string{"snap0": "snap0", "snap1": "", "": "head", "tmp": "snap1"}, refs: map[string]int{"snap0": 1, "snap1": 0}},
		{name: "newest-put-back", asked: "root 1/2", renamed: true, want: map[string]string{"snap0": "snap0", "snap1": "snap1", "": "head", "tmp": ""}, refs: map[string]int{"snap0": 1, "snap1": 1}},
		{name: "newest-finished", switched: true, asked: "root 1/2", renamed: true, want: map[string]string{"snap0": "snap0", "snap1": "", "": "snap1+head", "tmp": ""}, refs: map[string]int{"snap0": 1, "snap1": 0}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := issue673NewFixture(t)
			f.vm.switched, f.vm.err = tt.switched, tt.err
			above := "snap1"
			if tt.layer == "" {
				above = ""
			}

			below := map[string]string{"snap1": "snap0", "": "snap1"}[tt.layer]
			if tt.switched {
				f.merge(t, below, above)
			}

			f.moveAside(t, tt.layer)
			_, tmp := f.lv(t, tt.layer)
			if !tt.open {
				f.close(t, tmp)
			}

			f.resetReferences()
			err := f.b.RegisterInstanceMount(f.vm)
			if tt.err == nil {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, tt.err)
			}

			require.Equal(t, []string{tt.asked}, f.vm.asked)
			for snapName, layer := range tt.want {
				name := tmp
				if snapName != "tmp" {
					name, _ = f.lv(t, snapName)
				}

				require.Equal(t, layer, f.marker(t, name), "Layer in %q", name)
			}

			f.requireRegistered(t, tt.refs)
			if !tt.renamed || !tt.switched {
				return
			}

			// The record of the merged snapshot goes with its repeated deletion, along with what was counted for it.
			if below == "snap0" {
				f.mountedConfig(t, below)
			}

			err = f.remove(below)
			require.NoError(t, err)
			require.NotContains(t, f.records(t), below)
			f.requireRegistered(t, map[string]int{below: 0})
		})
	}
}

// TestIssue673RegisterHealthy checks that registering a VM whose layers are all there asks QEMU nothing and renames nothing.
func TestIssue673RegisterHealthy(t *testing.T) {
	f := issue673NewFixture(t)
	f.resetReferences()
	err := os.WriteFile(filepath.Join(f.d.dir, "trace"), nil, 0o600)
	require.NoError(t, err)

	err = f.b.RegisterInstanceMount(f.vm)
	require.NoError(t, err)
	require.Empty(t, f.vm.asked)
	f.requireRunning(t, "snap0", "snap1")

	trace, err := os.ReadFile(filepath.Join(f.d.dir, "trace"))
	require.NoError(t, err)
	require.NotContains(t, string(trace), "lvs ", "A healthy registration looked for missing volumes")
	require.NotContains(t, string(trace), "lvrename")
}

// TestIssue673RegisterBusySnapshots checks that a repair waits for nothing and renames nothing while the snapshots are in use.
func TestIssue673RegisterBusySnapshots(t *testing.T) {
	f := issue673NewFixture(t)
	f.moveAside(t, "snap1")
	unlock, err := locking.Lock(context.Background(), drivers.OperationLockName("VolumeSnapshots", f.b.name, f.vol.Type(), "", f.vol.Name()))
	require.NoError(t, err)
	defer unlock()

	f.resetReferences()
	err = f.b.RegisterInstanceMount(f.vm)
	require.NoError(t, err)
	require.Empty(t, f.vm.asked)
	_, tmp := f.lv(t, "snap1")
	require.Equal(t, "snap1", f.marker(t, tmp))
	f.requireRegistered(t, map[string]int{"snap0": 1, "snap1": 0})
}

// TestIssue673RegisterRepairError checks that registration counts the later layers before it reports a failed decision.
func TestIssue673RegisterRepairError(t *testing.T) {
	f := issue673NewFixture(t)
	require.NoError(t, f.create("snap2"))
	f.moveAside(t, "snap1")
	f.vm.err = drivers.ErrNotSupported
	f.resetReferences()

	err := f.b.RegisterInstanceMount(f.vm)
	require.ErrorIs(t, err, f.vm.err)
	require.Equal(t, []string{"root 0/3"}, f.vm.asked)
	f.requireRegistered(t, map[string]int{"snap0": 1, "snap1": 0, "snap2": 1})
}

// TestIssue673RegisterRepairedDiskFailure checks that a failed backing lookup can't undo the mount of a repaired disk.
func TestIssue673RegisterRepairedDiskFailure(t *testing.T) {
	f := issue673NewFixture(t)
	f.moveAside(t, "")
	f.resetReferences()
	f.failPaths = true

	err := f.b.RegisterInstanceMount(f.vm)
	require.ErrorContains(t, err, "Failed to locate the device")
	require.Equal(t, []string{"root 1/2"}, f.vm.asked)
	f.requireRegistered(t, map[string]int{"snap0": 1, "snap1": 1})
}

// TestIssue673RegisterNoTemporaryVolume checks that a missing layer without a temporary volume never asks QEMU.
func TestIssue673RegisterNoTemporaryVolume(t *testing.T) {
	f := issue673NewFixture(t)
	name, tmp := f.lv(t, "snap1")
	f.removeLV(t, name)
	f.resetReferences()

	err := f.b.RegisterInstanceMount(f.vm)
	require.NoError(t, err)
	require.Empty(t, f.vm.asked)
	require.Empty(t, f.marker(t, tmp))
	f.requireRegistered(t, map[string]int{"snap0": 1, "snap1": 0})
}

// TestIssue673RegisterStaleLeftover checks that a leftover under the temporary name of a layer no other layer names is left alone, running or stopped.
func TestIssue673RegisterStaleLeftover(t *testing.T) {
	for _, stopped := range []bool{false, true} {
		t.Run(fmt.Sprintf("stopped=%v", stopped), func(t *testing.T) {
			f := issue673NewFixture(t)

			// Snapshot snap1 was merged into the disk, which names snap0 since, and a leftover of an earlier deletion has its temporary name.
			f.merge(t, "snap1", "")
			disk, _ := f.lv(t, "")
			snap1, tmp := f.lv(t, "snap1")
			f.writeMarker(t, disk, f.marker(t, snap1))
			f.removeLV(t, snap1)
			f.writeMarker(t, tmp, "stale")
			f.backing(t, f.marker(t, disk), "snap0")
			f.close(t, tmp)

			var err error
			if stopped {
				require.NoError(t, f.stop())
				_, err = f.b.MountInstance(f.vm, nil)
				require.NoError(t, err)
			} else {
				f.resetReferences()
				err = f.b.RegisterInstanceMount(f.vm)
				require.NoError(t, err)
				f.requireRegistered(t, map[string]int{"snap0": 1, "snap1": 0})
			}

			require.Empty(t, f.vm.asked, "QEMU was asked about a leftover")
			snap0, _ := f.lv(t, "snap0")
			require.Equal(t, "snap0", f.marker(t, snap0))
			require.Empty(t, f.marker(t, snap1))
			require.Equal(t, "stale", f.marker(t, tmp))
		})
	}
}

// TestIssue673RegisterSkipThenFailure checks that a failed backing lookup after a skipped record keeps the running VM's mounts.
func TestIssue673RegisterSkipThenFailure(t *testing.T) {
	f := issue673NewFixture(t)
	name, _ := f.lv(t, "snap1")
	f.removeLV(t, name)
	f.resetReferences()
	f.failPaths = true

	err := f.b.RegisterInstanceMount(f.vm)
	require.ErrorContains(t, err, "Failed to locate the device")
	f.requireRegistered(t, map[string]int{"snap0": 1, "snap1": 0})
}

// TestIssue673RegisterOtherLayerMissing checks that QEMU isn't asked while another snapshot of the disk has lost its volume too.
func TestIssue673RegisterOtherLayerMissing(t *testing.T) {
	f := issue673NewFixture(t)
	require.NoError(t, f.create("snap2"))
	require.NoError(t, f.create("snap3"))
	snap3, _ := f.lv(t, "snap3")
	f.removeLV(t, snap3)
	f.moveAside(t, "snap1")
	f.resetReferences()

	err := f.b.RegisterInstanceMount(f.vm)
	require.ErrorContains(t, err, "is missing as well")
	require.Empty(t, f.vm.asked)
	_, tmp := f.lv(t, "snap1")
	require.Equal(t, "snap1", f.marker(t, tmp))
	f.requireRegistered(t, map[string]int{"snap0": 1, "snap1": 0, "snap2": 1, "snap3": 0})
}

// TestIssue673RegisterUndecidedDisk checks that a disk QEMU can't decide on stays under its temporary name.
func TestIssue673RegisterUndecidedDisk(t *testing.T) {
	f := issue673NewFixture(t)
	f.moveAside(t, "")
	f.vm.err = errors.New("Unexpected chain")
	f.resetReferences()

	err := f.b.RegisterInstanceMount(f.vm)
	require.ErrorIs(t, err, f.vm.err)
	require.Equal(t, []string{"root 1/2"}, f.vm.asked)
	disk, tmp := f.lv(t, "")
	require.Empty(t, f.marker(t, disk))
	require.Equal(t, "head", f.marker(t, tmp))
	require.Zero(t, f.references(f.vol))
}

// TestIssue673RegisterUnsupportedDriver checks that a driver without the repair leaves a missing layer to the skip.
func TestIssue673RegisterUnsupportedDriver(t *testing.T) {
	f := issue673NewFixture(t)
	f.moveAside(t, "snap1")
	f.driver.unsupported = true
	f.resetReferences()

	err := f.b.RegisterInstanceMount(f.vm)
	require.NoError(t, err)
	require.Empty(t, f.vm.asked)
	f.requireRegistered(t, map[string]int{"snap0": 1, "snap1": 0})
}

// TestIssue673RegisterMountFailure checks that a layer that exists, or whose existence can't be checked, still fails the registration as before.
func TestIssue673RegisterMountFailure(t *testing.T) {
	for _, probeErr := range []error{nil, errors.New("Failed checking the volume")} {
		t.Run(fmt.Sprintf("probeErr=%v", probeErr), func(t *testing.T) {
			f := issue673NewFixture(t)
			f.driver.failMount = f.snapshot("snap1").Name()
			f.driver.probeErr = probeErr
			f.resetReferences()

			err := f.b.RegisterInstanceMount(f.vm)
			require.ErrorContains(t, err, "Failed to find logical volume")
			require.Equal(t, 1, f.driver.probes)
			require.Empty(t, f.vm.asked)
			require.Zero(t, f.references(f.vol), "The failed registration kept its references")
		})
	}
}

// TestIssue673RegisterUnknownInstance checks that a failure before the disk's volume is known repairs nothing.
func TestIssue673RegisterUnknownInstance(t *testing.T) {
	f := issue673NewFixture(t)
	f.vm.issue597Instance = f.instance("")
	f.vm.name = "unknown"

	err := f.b.RegisterInstanceMount(f.vm)
	require.Error(t, err)
	require.Zero(t, f.driver.probes)
}

// TestIssue673StoppedVM checks the repair at the next mount of a stopped VM: a snapshot goes back under its name, the disk is left to the operator.
func TestIssue673StoppedVM(t *testing.T) {
	t.Run("older", func(t *testing.T) {
		f := issue673NewFixture(t)
		require.NoError(t, f.stop())
		f.moveAside(t, "snap1")

		_, err := f.b.MountInstance(f.vm, nil)
		require.NoError(t, err)
		require.Empty(t, f.vm.asked, "QEMU was asked about a stopped VM")
		snap1, tmp := f.lv(t, "snap1")
		require.Equal(t, "snap1", f.marker(t, snap1))
		require.Empty(t, f.marker(t, tmp))
		require.NoError(t, f.b.UnmountInstance(f.vm, nil))
	})

	t.Run("newest", func(t *testing.T) {
		f := issue673NewFixture(t)
		require.NoError(t, f.stop())
		f.moveAside(t, "")

		_, err := f.b.MountInstance(f.vm, nil)
		require.ErrorContains(t, err, "rename one of them to the disk by hand")
		require.Empty(t, f.vm.asked)
		disk, tmp := f.lv(t, "")
		require.Empty(t, f.marker(t, disk))
		require.Equal(t, "head", f.marker(t, tmp))
		snap1, _ := f.lv(t, "snap1")
		require.Equal(t, "snap1", f.marker(t, snap1))
	})
}

// TestIssue673OrdinaryRunningMount checks that an ordinary mount of a running VM renames nothing, as only its registration repairs its layers.
func TestIssue673OrdinaryRunningMount(t *testing.T) {
	f := issue673NewFixture(t)
	f.moveAside(t, "snap1")

	_, err := f.b.MountInstance(f.vm, nil)
	require.ErrorContains(t, err, "Failed to find logical volume")
	require.Empty(t, f.vm.asked)
	_, tmp := f.lv(t, "snap1")
	require.Equal(t, "snap1", f.marker(t, tmp))
}
