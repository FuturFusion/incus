//go:build linux && cgo && !agent

package storage

import (
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/state"
	"github.com/lxc/incus/v7/internal/server/storage/drivers"
	"github.com/lxc/incus/v7/shared/api"
)

// issue609Fixture returns a stopped volume with the snapshots snap0, snap1 and snap2, recorded in this order, whose images have the given backing images.
func issue609Fixture(t *testing.T, backing map[string]string) *qcow2Fixture {
	t.Helper()

	f := newQcow2Fixture(t, []string{"snap0", "snap1", "snap2"}, map[string]string{"lvmcluster.remove_snapshots": "true"})
	images := map[string]string{}
	for image, base := range backing {
		name := "default_vol"
		if image != "disk" {
			name += "@" + image
		}

		images[name] = "default_vol@" + base
	}

	f.setBacking(t, images)
	return f
}

// issue609Volume returns the volume, or one of its snapshots.
func issue609Volume(f *qcow2Fixture, snapName string) drivers.Volume {
	name := "default_vol"
	if snapName != "" {
		name += "/" + snapName
	}

	return f.b.GetVolume(drivers.VolumeTypeCustom, drivers.ContentTypeBlock, name, map[string]string{"block.type": drivers.BlockVolumeTypeQcow2, "lvmcluster.remove_snapshots": "true"})
}

// TestQcow2Issue609StoppedDelete checks that the deletion of a stopped disk's snapshot replaces the volume it merged, whatever the records say.
func TestQcow2Issue609StoppedDelete(t *testing.T) {
	ordered := map[string]string{"disk": "snap2", "snap2": "snap1", "snap1": "snap0"}
	disordered := map[string]string{"disk": "snap1", "snap1": "snap2", "snap2": "snap0"}
	tests := []struct {
		name     string
		backing  map[string]string
		target   string
		noRecord bool
		child    string
		wantErr  string
	}{
		{name: "ordered_oldest", backing: ordered, target: "snap0", child: "default_vol/snap1"},
		{name: "ordered_newest", backing: ordered, target: "snap2", child: "default_vol"},
		{name: "disordered_oldest", backing: disordered, target: "snap0", child: "default_vol/snap2"},
		{name: "disordered_newest_layer", backing: disordered, target: "snap1", child: "default_vol"},
		{name: "disordered_newest_record", backing: disordered, target: "snap2", child: "default_vol/snap1"},
		{name: "no_record", backing: ordered, target: "snap0", noRecord: true, child: "default_vol/snap1"},
		{name: "two_snapshots", backing: map[string]string{"disk": "snap2", "snap2": "snap0", "snap1": "snap0"}, target: "snap0", wantErr: `Cannot delete qcow2 snapshot "default_vol/snap0" as both "default_vol/snap1" and "default_vol/snap2" are based on it`},
		{name: "disk_and_snapshot", backing: map[string]string{"disk": "snap0", "snap2": "snap1", "snap1": "snap0"}, target: "snap0", wantErr: `Cannot delete qcow2 snapshot "default_vol/snap0" as both "default_vol" and "default_vol/snap1" are based on it`},
		{name: "no_child", backing: map[string]string{"disk": "snap2", "snap2": "snap0", "snap1": "snap0"}, target: "snap1", wantErr: `Cannot delete qcow2 snapshot "default_vol/snap1" as no layer of the disk is based on it (a refresh by an older version can leave it so): refresh the volume once with --volume-only (an instance with --instance-only), from its source or from a copy of itself, then delete the snapshot`},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := issue609Fixture(t, tt.backing)
			if tt.noRecord {
				err := VolumeDBDelete(f.b, api.ProjectDefaultName, "vol/"+tt.target, drivers.VolumeTypeCustom)
				require.NoError(t, err)
			}

			err := f.b.qcow2DeleteSnapshot(issue609Volume(f, ""), issue609Volume(f, tt.target), api.ProjectDefaultName, nil, "", nil)
			if tt.wantErr != "" {
				require.EqualError(t, err, tt.wantErr)
				require.Empty(t, f.d.readTrace(t))
				return
			}

			require.NoError(t, err)
			target := "default_vol/" + tt.target
			require.Equal(t, []string{"lock " + target, "lock " + tt.child, "commit " + tt.child, "release " + tt.child, "release " + target, "cleanup " + target + " " + tt.child}, f.d.readTrace(t))
		})
	}
}

// TestQcow2Issue609RestoreList checks that a restore deletes the layers above the restored snapshot, and never that snapshot itself.
func TestQcow2Issue609RestoreList(t *testing.T) {
	ordered := map[string]string{"disk": "snap2", "snap2": "snap1", "snap1": "snap0"}
	disordered := map[string]string{"disk": "snap1", "snap1": "snap2", "snap2": "snap0"}
	tests := []struct {
		name     string
		backing  map[string]string
		target   string
		noRecord string
		want     []string
		missing  bool
	}{
		{name: "ordered_oldest", backing: ordered, target: "snap0", want: []string{"snap2", "snap1"}},
		{name: "ordered_middle", backing: ordered, target: "snap1", want: []string{"snap2"}},
		{name: "latest", backing: ordered, target: "snap2"},
		{name: "disordered_oldest", backing: disordered, target: "snap0", want: []string{"snap1", "snap2"}},
		{name: "disordered_middle", backing: disordered, target: "snap2", want: []string{"snap1"}},
		{name: "beside_the_chain", backing: map[string]string{"disk": "snap2", "snap2": "snap0", "snap1": "snap0"}, target: "snap1", missing: true},
		{name: "layer_without_record", backing: ordered, target: "snap0", noRecord: "snap1", missing: true},
		{name: "endless_chain", backing: map[string]string{"disk": "snap2", "snap2": "snap1", "snap1": "snap2"}, target: "snap0", missing: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := issue609Fixture(t, tt.backing)
			if tt.noRecord != "" {
				err := VolumeDBDelete(f.b, api.ProjectDefaultName, "vol/"+tt.noRecord, drivers.VolumeTypeCustom)
				require.NoError(t, err)
			}

			err := f.b.qcow2CanRestoreSnapshot(issue609Volume(f, ""), issue609Volume(f, tt.target), api.ProjectDefaultName)
			if tt.missing {
				require.EqualError(t, err, fmt.Sprintf("Snapshot %q not found while restoring", "default_vol/"+tt.target))
				return
			}

			if tt.want == nil {
				require.NoError(t, err)
				return
			}

			require.Equal(t, drivers.ErrDeleteSnapshots{Snapshots: tt.want}, err)
		})
	}
}

// issue609Driver takes the mount references of a snapshot without mounting anything.
type issue609Driver struct {
	*issue274Driver
}

// MountVolumeSnapshot takes the references LVM takes.
func (d *issue609Driver) MountVolumeSnapshot(vol drivers.Volume, _ *operations.Operation) error {
	vol.MountRefCountIncrement()
	if vol.IsVMBlock() {
		vol.NewVMBlockFilesystemVolume().MountRefCountIncrement()
	}

	return nil
}

// TestQcow2Issue609Running checks that a running disk's snapshot is only used when QEMU would take the layers its records name.
func TestQcow2Issue609Running(t *testing.T) {
	tests := []struct {
		name   string
		layers []string // Oldest first.
		rename bool
		target string
		child  string // The layer above the snapshot, empty for the disk.
		refuse bool
	}{
		{name: "delete_ordered", layers: []string{"snap0", "snap1", "snap2"}, target: "snap0", child: "snap1"},
		{name: "delete_other_child", layers: []string{"snap0", "snap2", "snap1"}, target: "snap0", child: "snap2", refuse: true},
		{name: "delete_other_position", layers: []string{"snap1", "snap2", "snap0"}, target: "snap1", child: "snap2", refuse: true},
		{name: "delete_newest_layer", layers: []string{"snap0", "snap2", "snap1"}, target: "snap1", refuse: true},
		{name: "delete_newest_record", layers: []string{"snap0", "snap2", "snap1"}, target: "snap2", child: "snap1", refuse: true},
		{name: "delete_above_disorder", layers: []string{"snap1", "snap0", "snap2"}, target: "snap2"},
		{name: "rename_ordered", layers: []string{"snap0", "snap1", "snap2"}, rename: true, target: "snap1", child: "snap2"},
		{name: "rename_other_position", layers: []string{"snap0", "snap2", "snap1"}, rename: true, target: "snap1", refuse: true},
		{name: "rename_below_disorder", layers: []string{"snap0", "snap2", "snap1"}, rename: true, target: "snap0", child: "snap2"},
	}

	for _, tt := range tests {
		for _, vm := range []bool{false, true} {
			// An accepted rename of a VM's snapshot goes on with files this fixture doesn't have.
			if vm && tt.rename && !tt.refuse {
				continue
			}

			t.Run(fmt.Sprintf("%s/vm=%v", tt.name, vm), func(t *testing.T) {
				f := issue274NewFixture(t, vm)
				f.b.driver = &issue609Driver{issue274Driver: f.driver}
				running := &issue495Instance{issue274Instance: f.inst}
				instance.Load = func(_ *state.State, _ db.InstanceArgs, _ api.Project) (instance.Instance, error) { return running, nil }
				for _, command := range []string{"lvs", "vgs", "lvresize", "qemu-img"} {
					err := os.WriteFile(filepath.Join(os.Getenv("PATH"), command), []byte(issue599Commands), 0o700)
					require.NoError(t, err)
				}

				write := func(name string, value string) {
					err := os.WriteFile(filepath.Join(f.d.dir, name), []byte(value+"\n"), 0o600)
					require.NoError(t, err)
				}

				// Each layer names the one below it and is larger, so that every commit grows a volume first.
				backing := ""
				for i, layer := range append(append([]string{}, tt.layers...), "") {
					vol := f.vol
					if layer != "" {
						vol = f.b.GetVolume(f.vol.Type(), f.vol.ContentType(), f.vol.Name()+"/"+layer, f.vol.Config())

						// The running VM holds its snapshots.
						err := f.b.driver.MountVolumeSnapshot(vol, nil)
						require.NoError(t, err)
					}

					path, err := f.driver.GetQcow2BackingFilePath(vol)
					require.NoError(t, err)
					write("info-"+filepath.Base(path), fmt.Sprintf(`{"virtual-size": %d, "backing-filename": %q}`, (i+1)*256*1024*1024, backing))
					write("size-"+filepath.Base(path), strconv.Itoa(((i+1)*256+4)*1024*1024))
					backing = path
				}

				f.running.nodes = append(append([]string{}, tt.layers...), "head")
				f.selectSnapshot(t, tt.target, tt.child)
				before := f.observe(t)

				var err error
				snapshot := f.parentName + "/" + tt.target
				switch {
				case tt.rename && vm:
					err = f.b.RenameInstanceSnapshot(&issue495Snapshot{issue153Instance: &issue153Instance{name: snapshot}}, "renamed", nil)
				case tt.rename:
					err = f.b.RenameCustomVolumeSnapshot(api.ProjectDefaultName, snapshot, "renamed", nil)
				case vm:
					err = f.b.DeleteInstanceSnapshot(&issue495Snapshot{issue153Instance: &issue153Instance{name: snapshot}}, false, nil)
				default:
					err = f.b.DeleteCustomVolumeSnapshot(api.ProjectDefaultName, snapshot, nil)
				}

				if tt.refuse {
					require.EqualError(t, err, fmt.Sprintf("Cannot use qcow2 snapshot %q of a running instance as the disk's layers have another order than its snapshots, stop the instance first", f.vol.Name()+"/"+tt.target))

					// The rename of a VM's snapshot unmounts it first, and mounts it again.
					before.unmounts = f.driver.unmounts
					f.assertUnchanged(t, before)
					require.Empty(t, issue599Trace(t, f.issue256Fixture))
					return
				}

				require.NoError(t, err)
				child := tt.child
				if child == "" {
					child = "head"
				}

				if tt.rename {
					renamed, err := f.driver.GetQcow2BackingFilePath(f.b.GetVolume(f.vol.Type(), f.vol.ContentType(), f.vol.Name()+"/renamed", nil))
					require.NoError(t, err)
					require.Equal(t, []string{"rename:" + child + "->" + renamed}, f.inst.selections)
					return
				}

				// The merged snapshot has the name of the layer that QEMU merged into it.
				require.Equal(t, []string{tt.target + "<-" + child}, f.running.commits)
				require.Equal(t, "merged", f.marker(t, f.paths[1]))
				require.Empty(t, f.marker(t, f.paths[0]))
			})
		}
	}
}
