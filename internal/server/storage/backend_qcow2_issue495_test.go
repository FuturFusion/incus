//go:build linux && cgo && !agent

package storage

import (
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/db"
	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/state"
	"github.com/lxc/incus/v7/internal/server/storage/drivers"
	"github.com/lxc/incus/v7/shared/api"
)

// Qcow2BlockCount reports the independently modelled running chain.
func (i *issue256Instance) Qcow2BlockCount(_ string) (int, error) {
	return len(i.nodes), nil
}

// issue495Instance records count queries and can refuse them.
type issue495Instance struct {
	*issue274Instance
	devices  []string
	errCount error
}

// ExpandedDevices names the root disk vmroot, so the resolved device differs from a literal "root".
func (i *issue495Instance) ExpandedDevices() deviceConfig.Devices {
	return deviceConfig.Devices{"vmroot": {"type": "disk", "path": "/", "pool": "qcow2pool"}}
}

// issue495Snapshot is a snapshot of vm1, whose devices are its parent's as a real snapshot's are.
type issue495Snapshot struct {
	*issue153Instance
}

// ExpandedDevices names the root disk vmroot, as the parent does.
func (i *issue495Snapshot) ExpandedDevices() deviceConfig.Devices {
	return deviceConfig.Devices{"vmroot": {"type": "disk", "path": "/", "pool": "qcow2pool"}}
}

// Qcow2BlockCount records the disk before returning its count or an error.
func (i *issue495Instance) Qcow2BlockCount(devName string) (int, error) {
	i.devices = append(i.devices, devName)
	if i.errCount != nil {
		return 0, i.errCount
	}

	return len(i.nodes), nil
}

// issue495Driver records entry before the real driver's move-aside.
type issue495Driver struct {
	*issue274Driver
	commitCalls int
	lookups     []string
	deleting    bool
}

// VolumeSnapshots lists the snapshots for a deletion, the other operations are to mount none.
func (d *issue495Driver) VolumeSnapshots(vol drivers.Volume, op *operations.Operation) ([]string, error) {
	if d.deleting {
		return d.issue153Driver.VolumeSnapshots(vol, op)
	}

	return d.issue274Driver.VolumeSnapshots(vol, op)
}

// Qcow2CommitHead records entry before delegating to the LVM driver.
func (d *issue495Driver) Qcow2CommitHead(snapVol drivers.Volume, childName string, commit func(moveAside func() error) error) error {
	d.commitCalls++
	return d.issue274Driver.Qcow2CommitHead(snapVol, childName, commit)
}

// HasVolume records each LV lookup before the issue 274 driver answers it.
func (d *issue495Driver) HasVolume(vol drivers.Volume) (bool, error) {
	d.lookups = append(d.lookups, vol.Name())
	return d.issue274Driver.HasVolume(vol)
}

// TestQcow2Issue495RunningChain checks refusal before positional operations and their healthy controls.
func TestQcow2Issue495RunningChain(t *testing.T) {
	type testCase struct {
		name      string
		operation string
		target    string
		snapshots []string
		nodes     []string
		outcome   string
		missing   string
		vm        bool
	}

	actions := []testCase{
		{name: "copy_oldest", operation: "copy", target: "snap0"},
		{name: "copy_newest", operation: "copy", target: "snap2"},
		{name: "head_only", operation: "migrate"},
		{name: "refresh_subset", operation: "migrate", snapshots: []string{"snap2"}},
		{name: "refresh_all", operation: "migrate", snapshots: []string{"snap0", "snap1", "snap2"}},
		{name: "backup", operation: "backup"},
		{name: "rename", operation: "rename", target: "snap0"},
		{name: "delete", operation: "delete", target: "snap0"},
	}

	tests := []testCase{
		{name: "extra_node", operation: "rename", target: "snap0", nodes: []string{"snap0", "snap1", "snap2", "extra", "head"}, outcome: "mismatch"},
		{name: "missing_snapshot", operation: "rename", target: "snap0", nodes: []string{"snap0", "snap2", "head"}, outcome: "missing", missing: "snap0"},
		{name: "missing_earlier", operation: "delete", target: "snap1", nodes: []string{"snap0", "snap2", "head"}, outcome: "missing", missing: "snap0"},
		{name: "missing_target", operation: "delete", target: "snap0", nodes: []string{"snap0", "snap2", "head"}, outcome: "absent", missing: "snap0"},
		{name: "pending_later_delete", operation: "delete", target: "snap0", nodes: []string{"snap0", "snap1", "head"}, outcome: "healthy", missing: "snap2"},
		{name: "stopped_parent", operation: "copy", target: "snap2", nodes: []string{"head"}, outcome: "stopped"},
		{name: "detached_k2_delete_second", operation: "delete", target: "snap1", nodes: []string{"snap1", "snap2", "head"}, outcome: "mismatch"},
		{name: "vm_snapshot_copy", operation: "copy", target: "snap2", nodes: []string{"snap2", "head"}, outcome: "mismatch", vm: true},
		{name: "vm_snapshot_rename", operation: "rename", target: "snap0", nodes: []string{"snap2", "head"}, outcome: "mismatch", vm: true},
		{name: "vm_snapshot_delete", operation: "delete", target: "snap0", nodes: []string{"snap2", "head"}, outcome: "mismatch", vm: true},
		{name: "vm_head_send", operation: "migrate", nodes: []string{"snap2", "head"}, outcome: "mismatch", vm: true},
		{name: "vm_backup", operation: "backup", nodes: []string{"snap2", "head"}, outcome: "mismatch", vm: true},
		{name: "later_lookup_error", operation: "delete", target: "snap0", nodes: []string{"snap0", "snap1", "head"}, outcome: "lookup"},
	}

	chains := [][]string{{"head"}, {"snap2", "head"}, {"snap1", "snap2", "head"}}
	for _, action := range actions {
		healthy := action
		healthy.name = "healthy_" + action.name
		healthy.outcome = "healthy"
		tests = append(tests, healthy)
		for index, nodes := range chains {
			broken := action
			broken.name = fmt.Sprintf("detached_k%d_%s", index, action.name)
			broken.nodes = nodes
			broken.outcome = "mismatch"
			tests = append(tests, broken)
		}

		if action.name == "copy_newest" || action.name == "delete" {
			query := action
			query.name = "query_error_" + action.name
			query.outcome = "query"
			tests = append(tests, query)
		}
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := issue274NewFixture(t, tt.vm)
			running := &issue495Instance{issue274Instance: f.inst}
			driver := &issue495Driver{issue274Driver: f.driver, deleting: tt.operation == "delete"}
			f.b.driver = driver
			f.vol = f.b.GetVolume(f.vol.Type(), f.vol.ContentType(), f.vol.Name(), f.vol.Config())
			previousLoad := instance.Load
			instance.Load = func(_ *state.State, _ db.InstanceArgs, _ api.Project) (instance.Instance, error) {
				return running, nil
			}

			t.Cleanup(func() { instance.Load = previousLoad })
			if tt.nodes != nil {
				running.nodes = append([]string(nil), tt.nodes...)
			}

			if tt.operation == "delete" {
				child := "snap1"
				if tt.target == "snap1" {
					child = "snap2"
				}

				f.selectSnapshot(t, tt.target, child)
			}

			countErr := errors.New("count query refused")
			if tt.outcome == "query" || tt.outcome == "missing" || tt.outcome == "absent" || tt.outcome == "stopped" {
				running.errCount = countErr
			}

			if tt.missing != "" {
				missingVol := f.b.GetVolume(f.vol.Type(), f.vol.ContentType(), f.vol.Name()+"/"+tt.missing, f.vol.Config())
				path, err := driver.GetQcow2BackingFilePath(missingVol)
				require.NoError(t, err)
				err = os.WriteFile(filepath.Join(f.d.dir, "lv-"+filepath.Base(path)), nil, 0o600)
				require.NoError(t, err)
			}

			lookupErr := errors.New("later snapshot lookup refused")
			if tt.outcome == "lookup" {
				f.driver.failVolume = f.vol.Name() + "/snap2"
				f.driver.errHasVolume = lookupErr
			}

			diskErr := errors.New("offline disk reached")
			running.stopped = tt.outcome == "stopped"
			if running.stopped {
				f.driver.errDisk = diskErr
			}

			if tt.operation == "copy" || tt.operation == "migrate" || tt.operation == "backup" {
				mockMode := f.b.state.OS.MockMode
				f.b.state.OS.MockMode = false
				t.Cleanup(func() { f.b.state.OS.MockMode = mockMode })
			}

			before := f.observe(t)
			conn := &issue274Conn{}
			var err error
			switch tt.operation {
			case "copy", "migrate":
				name := f.parentName
				if tt.operation == "copy" {
					name += "/" + tt.target
				}

				args := issue274SourceArgs(name)
				args.Snapshots = tt.snapshots
				args.Refresh = len(tt.snapshots) > 0
				if tt.outcome != "healthy" && tt.outcome != "stopped" {
					args.IndexHeaderVersion = 1
				}

				if tt.vm && tt.operation == "migrate" {
					err = f.b.MigrateInstance(running, conn, args, nil)
				} else if tt.vm {
					source := &issue274SnapshotInstance{issue153Instance: &issue153Instance{name: name}}
					err = f.b.MigrateInstance(source, conn, args, nil)
				} else {
					err = f.b.MigrateCustomVolume(api.ProjectDefaultName, conn, args, nil)
				}

			case "backup":
				dbVol, loadErr := VolumeDBGet(f.b, api.ProjectDefaultName, f.parentName, f.vol.Type())
				require.NoError(t, loadErr)
				err = f.b.qcow2BackupVolume(f.vol, dbVol, api.ProjectDefaultName, nil, "backup", nil, nil, nil)

			case "rename":
				if tt.vm {
					err = f.b.RenameInstanceSnapshot(&issue153Instance{name: f.parentName + "/" + tt.target}, "renamed", nil)
				} else {
					err = f.b.RenameCustomVolumeSnapshot(api.ProjectDefaultName, f.parentName+"/"+tt.target, "renamed", nil)
				}

			case "delete":
				if tt.vm {
					err = f.b.DeleteInstanceSnapshot(&issue495Snapshot{issue153Instance: &issue153Instance{name: f.parentName + "/" + tt.target}}, false, nil)
				} else {
					err = f.b.DeleteCustomVolumeSnapshot(api.ProjectDefaultName, f.parentName+"/"+tt.target, nil)
				}

			default:
				t.Fatalf("Unknown operation %q", tt.operation)
			}

			require.Zero(t, conn.writes)
			if tt.outcome == "missing" || tt.outcome == "absent" || tt.outcome == "stopped" {
				require.Empty(t, running.devices)
			} else {
				deviceName := "data"
				if tt.vm {
					deviceName = "vmroot"
				}

				require.Equal(t, []string{deviceName}, running.devices)
			}

			switch tt.outcome {
			case "healthy":
				switch tt.operation {
				case "rename":
					require.NoError(t, err)
					renamedVol := f.b.GetVolume(f.vol.Type(), f.vol.ContentType(), f.vol.Name()+"/renamed", f.vol.Config())
					path, pathErr := driver.GetQcow2BackingFilePath(renamedVol)
					require.NoError(t, pathErr)
					require.Equal(t, []string{"rename:snap1->" + path}, f.inst.selections)
					require.Equal(t, 1, f.inst.calls)
					require.NotEmpty(t, f.marker(t, path))
					_, recordErr := VolumeDBGet(f.b, api.ProjectDefaultName, f.parentName+"/renamed", f.vol.Type())
					require.NoError(t, recordErr)

				case "delete":
					require.NoError(t, err)
					require.Equal(t, 1, driver.commitCalls)
					require.Equal(t, []string{"snap0<-snap1"}, f.running.commits)
					nodes := []string{"snap0", "snap2", "head"}
					if tt.nodes != nil {
						nodes = append([]string{tt.nodes[0]}, tt.nodes[2:]...)
					}

					require.Equal(t, nodes, f.running.nodes)
					if tt.missing == "" {
						// A matching count doesn't look up the later snapshots.
						require.NotContains(t, driver.lookups, f.vol.Name()+"/snap1")
						require.NotContains(t, driver.lookups, f.vol.Name()+"/snap2")
					} else {
						require.Contains(t, driver.lookups, f.vol.Name()+"/snap2")
					}

					require.Empty(t, f.marker(t, f.paths[0]))
					require.Equal(t, "merged", f.marker(t, f.paths[1]))

				default:
					require.ErrorIs(t, err, f.inst.errExport)
					node := "head"
					if tt.operation == "copy" {
						node = tt.target
					} else if len(tt.snapshots) > 0 {
						node = tt.snapshots[0]
					}

					require.Equal(t, []string{"export:" + node}, f.inst.selections)
					require.Equal(t, 1, f.inst.calls)
				}

				if tt.operation == "rename" || tt.operation == "delete" {
					_, recordErr := VolumeDBGet(f.b, api.ProjectDefaultName, f.parentName+"/"+tt.target, f.vol.Type())
					require.True(t, api.StatusErrorCheck(recordErr, http.StatusNotFound), "%v", recordErr)
				}

				return

			case "mismatch":
				want := fmt.Sprintf("Cannot use live qcow2 volume %q: running block chain has %d nodes, expected 4 for 3 snapshots", f.parentName, len(tt.nodes))
				if len(tt.nodes) == 3 {
					// One layer less names its likely cause and the remedy (issue 735).
					want = fmt.Sprintf("Cannot use live qcow2 volume %q: its running chain has one layer less than expected, as when a snapshot creation was interrupted before the instance switched to its new layer: stop and start the instance; the newest snapshots may hold writes made after they were taken", f.parentName)
				}

				require.EqualError(t, err, want)

			case "lookup":
				require.ErrorIs(t, err, lookupErr)

			case "query":
				require.ErrorIs(t, err, countErr)
				require.EqualError(t, err, fmt.Sprintf("Failed checking running qcow2 block chain for volume %q: %s", f.parentName, countErr))

			case "missing":
				if tt.operation == "delete" {
					require.EqualError(t, err, fmt.Sprintf("Cannot delete qcow2 snapshot %q while the deletion of earlier snapshot %q is unfinished, retry its deletion first", f.parentName+"/"+tt.target, f.parentName+"/"+tt.missing))
				} else {
					require.EqualError(t, err, fmt.Sprintf("Cannot use live qcow2 volume %q while a snapshot deletion is unfinished: the volume of snapshot %q is missing, repeat the interrupted deletion first", f.parentName, f.parentName+"/"+tt.missing))
				}

			case "absent":
				require.NoError(t, err)
				_, recordErr := VolumeDBGet(f.b, api.ProjectDefaultName, f.parentName+"/"+tt.target, f.vol.Type())
				require.True(t, api.StatusErrorCheck(recordErr, http.StatusNotFound), "%v", recordErr)
				before.records = slices.DeleteFunc(before.records, func(record db.StorageVolumeArgs) bool {
					return record.Name == f.parentName+"/"+tt.target
				})

			case "stopped":
				require.ErrorIs(t, err, diskErr)
				require.Equal(t, []string{f.vol.Name() + "/" + tt.target}, f.driver.diskPaths)

			default:
				t.Fatalf("Unknown outcome %q", tt.outcome)
			}

			f.assertUnchanged(t, before)
			require.Zero(t, driver.commitCalls)
			require.Empty(t, f.running.observations)
			if tt.outcome != "stopped" {
				require.Empty(t, f.driver.diskPaths)
			}
		})
	}
}

// TestQcow2Issue495ReplacementRetry checks a shortened single-snapshot chain after replacement fails.
func TestQcow2Issue495ReplacementRetry(t *testing.T) {
	for _, tt := range []struct {
		name string
		vm   bool
	}{
		{name: "custom"},
		{name: "vm", vm: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := newIssue153Fixture(t, tt.vm)
			parentName := "vol"
			if tt.vm {
				parentName = "vm1"
			}

			deleteSnapshot := func() error {
				if tt.vm {
					return f.b.DeleteInstanceSnapshot(&issue153Instance{name: parentName + "/snap0"}, false, nil)
				}

				return f.b.DeleteCustomVolumeSnapshot(api.ProjectDefaultName, parentName+"/snap0", nil)
			}

			markers := func() [3]string {
				var values [3]string
				for index, path := range f.paths {
					values[index] = f.marker(t, path)
				}

				return values
			}

			flag := filepath.Join(f.d.dir, "fail-replace")
			err := os.WriteFile(flag, nil, 0o600)
			require.NoError(t, err)
			err = deleteSnapshot()
			require.ErrorContains(t, err, "Failed renaming LVM logical volume")
			require.Len(t, f.observed, 1)
			beforeMarkers := markers()
			require.Equal(t, [3]string{"merged", "", "head"}, beforeMarkers)
			beforeRecords, err := VolumeDBSnapshotsGet(f.b, api.ProjectDefaultName, parentName, f.vol.Type())
			require.NoError(t, err)
			require.Len(t, beforeRecords, 1)

			err = os.Remove(flag)
			require.NoError(t, err)
			err = deleteSnapshot()
			require.ErrorContains(t, err, "Kept LVM logical volumes", "The disk was renamed without an answer from the instance")
			require.Len(t, f.observed, 1)
			require.Equal(t, beforeMarkers, markers())
			afterRecords, err := VolumeDBSnapshotsGet(f.b, api.ProjectDefaultName, parentName, f.vol.Type())
			require.NoError(t, err)
			require.EqualValues(t, beforeRecords, afterRecords)
		})
	}
}
