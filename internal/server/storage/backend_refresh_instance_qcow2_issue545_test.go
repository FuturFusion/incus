//go:build linux && cgo && !agent

package storage

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/internal/server/db/cluster"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/state"
	"github.com/lxc/incus/v7/internal/server/storage/drivers"
	"github.com/lxc/incus/v7/shared/api"
)

var errRefreshGuardProbe = errors.New("injected snapshot probe failure")

// refreshGuardDriver records which snapshots the cleanup of a failed refresh tries to delete, failing the chosen ones.
type refreshGuardDriver struct {
	drivers.Driver

	fail  string
	tried []string
}

// HasVolume records the snapshot; it fails for the chosen snapshot, else reports no storage, so only the record goes.
func (d *refreshGuardDriver) HasVolume(vol drivers.Volume) (bool, error) {
	d.tried = append(d.tried, vol.Name())
	if vol.Name() == d.fail {
		return false, errRefreshGuardProbe
	}

	return false, nil
}

// refreshGuardSnapshot is a snapshot of the virtual machine v2.
type refreshGuardSnapshot struct {
	instance.Instance

	name string
}

// Name returns the snapshot's full name.
func (i *refreshGuardSnapshot) Name() string { return "v2/" + i.name }

// Project returns the default project.
func (i *refreshGuardSnapshot) Project() api.Project {
	return api.Project{Name: api.ProjectDefaultName}
}

// Type returns the virtual machine type.
func (i *refreshGuardSnapshot) Type() instancetype.Type { return instancetype.VM }

// IsSnapshot reports a snapshot.
func (i *refreshGuardSnapshot) IsSnapshot() bool { return true }

// refreshGuardTarget is the virtual machine v2 with its snapshots.
type refreshGuardTarget struct {
	instance.Instance

	snapshots []instance.Instance
}

// Name returns the instance's name.
func (i *refreshGuardTarget) Name() string { return "v2" }

// Project returns the default project.
func (i *refreshGuardTarget) Project() api.Project { return api.Project{Name: api.ProjectDefaultName} }

// Snapshots returns the instance's snapshots.
func (i *refreshGuardTarget) Snapshots() ([]instance.Instance, error) { return i.snapshots, nil }

// Type returns a VM.
func (i *refreshGuardTarget) Type() instancetype.Type { return instancetype.VM }

// IsRunning reports the refreshed VM as stopped.
func (i *refreshGuardTarget) IsRunning() bool { return false }

// TestRefreshCleanupQcow2Guard checks which snapshots the cleanup of a failed refresh tries to delete, last transferred first.
func TestRefreshCleanupQcow2Guard(t *testing.T) {
	base := time.Unix(1700000000, 0).UTC()

	tests := []struct {
		name      string
		blockType string
		records   []string       // Snapshot records of v2 in creation order of the rows.
		dates     map[string]int // Seconds after base, per record.
		added     []string       // Snapshots the refresh added, in transfer order.
		fail      string         // Snapshot whose deletion fails.
		wantTried []string
		wantLeft  []string // Records left, in their order.
	}{
		{
			name:      "qcow2_last_records_first",
			blockType: drivers.BlockVolumeTypeQcow2,
			records:   []string{"s0", "s1", "s2"},
			dates:     map[string]int{"s0": 0, "s1": 1, "s2": 2},
			added:     []string{"s1", "s2"},
			wantTried: []string{"v2/s2", "v2/s1"},
			wantLeft:  []string{"s0"},
		},
		{
			name:      "qcow2_stops_before_same_date_later_record",
			blockType: drivers.BlockVolumeTypeQcow2,
			records:   []string{"s0", "s1", "kept", "s2"},
			dates:     map[string]int{"s0": 0, "s1": 1, "kept": 1, "s2": 2},
			added:     []string{"s0", "s1", "s2"},
			wantTried: []string{"v2/s2"},
			wantLeft:  []string{"s0", "s1", "kept"},
		},
		{
			name:      "qcow2_stops_before_newer_record",
			blockType: drivers.BlockVolumeTypeQcow2,
			records:   []string{"s1", "s2"},
			dates:     map[string]int{"s1": 1, "s2": 2},
			added:     []string{"s2", "s1"},
			wantLeft:  []string{"s1", "s2"},
		},
		{
			name:      "qcow2_records_reverted",
			blockType: drivers.BlockVolumeTypeQcow2,
			records:   []string{"s0"},
			dates:     map[string]int{"s0": 0},
			added:     []string{"s1", "s2"},
			wantTried: []string{"v2/s2", "v2/s1"},
			wantLeft:  []string{"s0"},
		},
		{
			name:      "qcow2_failure_stops",
			blockType: drivers.BlockVolumeTypeQcow2,
			records:   []string{"s0", "s1", "s2"},
			dates:     map[string]int{"s0": 0, "s1": 1, "s2": 2},
			added:     []string{"s1", "s2"},
			fail:      "v2/s2",
			wantTried: []string{"v2/s2"},
			wantLeft:  []string{"s0", "s1", "s2"},
		},
		{
			name:      "qcow2_failure_stops_without_records",
			blockType: drivers.BlockVolumeTypeQcow2,
			records:   []string{"s0"},
			dates:     map[string]int{"s0": 0},
			added:     []string{"s1", "s2"},
			fail:      "v2/s2",
			wantTried: []string{"v2/s2"},
			wantLeft:  []string{"s0"},
		},
		{
			name:      "raw_continues_after_failure",
			blockType: drivers.BlockVolumeTypeRaw,
			records:   []string{"s0", "s1", "s2"},
			dates:     map[string]int{"s0": 0, "s1": 1, "s2": 2},
			added:     []string{"s1", "s2"},
			fail:      "v2/s2",
			wantTried: []string{"v2/s2", "v2/s1"},
			wantLeft:  []string{"s0", "s2"},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f := newMigrationCleanupFixture(t, true)
			d := &refreshGuardDriver{Driver: f.rootDriver.Driver, fail: tc.fail}
			f.root.driver = d

			config := map[string]string{"block.type": tc.blockType}
			err := f.s.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
				// The parent instance, as the snapshot deletion loads it.
				member, err := tx.GetLocalNodeName(ctx)
				if err != nil {
					return err
				}

				_, err = cluster.CreateInstance(ctx, tx.Tx(), cluster.Instance{Project: api.ProjectDefaultName, Name: "v2", Node: member, Type: instancetype.VM, Architecture: 1, CreationDate: base})
				if err != nil {
					return err
				}

				for _, name := range tc.records {
					_, err := tx.CreateStorageVolumeSnapshot(ctx, api.ProjectDefaultName, "v2/"+name, "", db.StoragePoolVolumeTypeVM, f.root.id, config, base.Add(time.Duration(tc.dates[name])*time.Second), time.Time{})
					if err != nil {
						return err
					}
				}

				return nil
			})
			require.NoError(t, err)

			target := &refreshGuardTarget{}
			for _, name := range []string{"s0", "s1", "kept", "s2"} {
				target.snapshots = append(target.snapshots, &refreshGuardSnapshot{name: name})
			}

			previousLoad := instance.Load
			instance.Load = func(_ *state.State, _ db.InstanceArgs, _ api.Project) (instance.Instance, error) {
				return target, nil
			}

			t.Cleanup(func() { instance.Load = previousLoad })

			vol := f.root.GetVolume(drivers.VolumeTypeVM, drivers.ContentTypeBlock, "v2", config)
			f.root.removeRefreshedSnapshots(target, vol, tc.added, nil)
			require.Equal(t, tc.wantTried, d.tried)

			left, err := VolumeDBSnapshotsGet(f.root, api.ProjectDefaultName, "v2", drivers.VolumeTypeVM)
			require.NoError(t, err)

			leftNames := []string{}
			for _, snap := range left {
				_, name, _ := api.GetParentAndSnapshotName(snap.Name)
				leftNames = append(leftNames, name)
			}

			require.Equal(t, tc.wantLeft, leftNames)
		})
	}
}
