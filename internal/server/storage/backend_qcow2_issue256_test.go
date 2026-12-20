//go:build linux && cgo && !agent

package storage

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/linux"
	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/state"
	"github.com/lxc/incus/v7/internal/server/storage/drivers"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/logger"
)

// issue256Observation records the selected nodes and the child's names at callback entry.
type issue256Observation struct {
	selection   string
	markers     [2]string
	backingFile string
}

// issue256Instance keeps the positional QEMU chain independently of the snapshot records.
type issue256Instance struct {
	*issue153Instance

	t            *testing.T
	fixture      *issue256Fixture
	nodes        []string
	observations []issue256Observation
	commits      []string
	commitError  error
}

// DeleteQcow2Snapshot records positional selections and models the chain change after a commit.
func (i *issue256Instance) DeleteQcow2Snapshot(_ string, snapshotIndex int, backingFile string) error {
	if snapshotIndex < 0 || snapshotIndex+1 >= len(i.nodes) {
		return fmt.Errorf("Incorrect snapshot index: %d", snapshotIndex)
	}

	base := i.nodes[snapshotIndex]
	top := i.nodes[snapshotIndex+1]
	selection := base + "<-" + top
	i.fixture.d.trace("live-commit")
	i.observations = append(i.observations, issue256Observation{
		selection:   selection,
		markers:     [2]string{i.fixture.marker(i.t, i.fixture.paths[1]), i.fixture.marker(i.t, i.fixture.paths[2])},
		backingFile: backingFile,
	})

	// An injected refusal records the selection without executing a commit.
	if i.commitError != nil {
		return i.commitError
	}

	i.commits = append(i.commits, selection)
	if top == "head" && backingFile != "" {
		return fmt.Errorf("Incorrect snapshot index for backing file update: %d", snapshotIndex)
	}

	i.nodes = append(i.nodes[:snapshotIndex+1], i.nodes[snapshotIndex+2:]...)
	i.fixture.writeMarker(i.t, i.fixture.paths[0], "merged")
	return nil
}

// issue256Fixture exercises live qcow2 snapshot deletion on the real lvmcluster driver.
type issue256Fixture struct {
	*qcow2Fixture

	log     *issue153Log
	vol     drivers.Volume
	snapVol drivers.Volume
	paths   [4]string
	running *issue256Instance
}

// marker returns an LV's marker, or an empty string when it is absent.
func (f *issue256Fixture) marker(t *testing.T, path string) string {
	t.Helper()

	data, err := os.ReadFile(filepath.Join(f.d.dir, "lv-"+filepath.Base(path)))
	if os.IsNotExist(err) {
		return ""
	}

	require.NoError(t, err)
	return strings.TrimSpace(string(data))
}

// writeMarker creates an LV holding the supplied marker.
func (f *issue256Fixture) writeMarker(t *testing.T, path string, value string) {
	t.Helper()

	err := os.WriteFile(filepath.Join(f.d.dir, "lv-"+filepath.Base(path)), []byte(value+"\n"), 0o600)
	require.NoError(t, err)
}

// markers returns the markers of snap0, snap1, the temporary child and the head.
func (f *issue256Fixture) markers(t *testing.T) [4]string {
	t.Helper()

	var markers [4]string
	for index, path := range f.paths {
		markers[index] = f.marker(t, path)
	}

	return markers
}

// selectSnapshot configures the fake LVM commands for a snapshot and its child, or the head when child is empty.
func (f *issue256Fixture) selectSnapshot(t *testing.T, name string, child string) {
	t.Helper()

	f.snapVol = f.b.GetVolume(f.vol.Type(), f.vol.ContentType(), f.vol.Name()+"/"+name, f.vol.Config())
	childVol := f.vol
	if child != "" {
		childVol = f.b.GetVolume(f.vol.Type(), f.vol.ContentType(), f.vol.Name()+"/"+child, f.vol.Config())
	}

	for index, vol := range []drivers.Volume{f.snapVol, childVol} {
		path, err := f.b.driver.GetQcow2BackingFilePath(vol)
		require.NoError(t, err)
		f.paths[index] = strings.TrimPrefix(path, "/dev/")
	}

	f.paths[2] = "vg/" + strings.Replace(filepath.Base(f.paths[1]), "_", ".", 1)
	t.Setenv("INCUS_153_SNAPSHOT", f.paths[0])
	t.Setenv("INCUS_153_HEAD", f.paths[1])
	t.Setenv("INCUS_153_TEMPORARY", f.paths[2])
}

// issue256NewFixture creates snap0, snap1 and optional later snapshots with an independent running chain.
func issue256NewFixture(t *testing.T, vm bool, extraSnapshots ...string) *issue256Fixture {
	t.Helper()

	snapshots := append([]string{"snap0", "snap1"}, extraSnapshots...)
	base := newQcow2Fixture(t, snapshots, nil)
	base.addInstance(t, base.localName)
	t.Setenv("INCUS_DIR", t.TempDir())
	t.Setenv("INCUS_153_DIR", base.d.dir)
	binDir := t.TempDir()
	for _, command := range []string{"lvm", "dmsetup", "lvmlockctl", "sanlock", "modprobe", "btrfs", "lvdisplay", "lvs", "lvchange", "lvrename", "lvremove", "qemu-img"} {
		err := os.WriteFile(filepath.Join(binDir, command), []byte(issue153Commands), 0o700)
		require.NoError(t, err)
	}

	t.Setenv("PATH", binDir)
	captured := &issue153Log{Logger: logger.Log}
	mockMode := base.b.state.OS.MockMode
	base.b.state.OS.MockMode = false
	driver, err := drivers.Load(base.b.state, "lvmcluster", base.b.name, map[string]string{"lvm.vg_name": "vg"}, captured, nil, nil)
	base.b.state.OS.MockMode = mockMode
	require.NoError(t, err)
	require.Equal(t, "lvmcluster", driver.Info().Name)

	base.b.driver = &issue153Driver{Driver: driver, dir: base.d.dir}
	f := &issue256Fixture{qcow2Fixture: base, log: captured}
	volType := drivers.VolumeTypeCustom
	name := "default_vol"
	config := map[string]string{"block.type": drivers.BlockVolumeTypeQcow2}
	if vm {
		volType = drivers.VolumeTypeVM
		name = "vm1"
		err = base.b.state.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
			created := time.Unix(1700000000, 0).UTC()
			volID, err := tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, name, "", db.StoragePoolVolumeTypeVM, base.b.id, config, db.StoragePoolVolumeContentTypeBlock, created)
			if err != nil {
				return err
			}

			_, err = tx.Tx().ExecContext(ctx, "UPDATE storage_volumes SET node_id = NULL WHERE id = ?", volID)
			if err != nil {
				return err
			}

			for index, snapName := range snapshots {
				_, err = tx.CreateStorageVolumeSnapshot(ctx, api.ProjectDefaultName, name+"/"+snapName, "", db.StoragePoolVolumeTypeVM, base.b.id, config, created.Add(time.Duration(index+1)*time.Hour), time.Time{})
				if err != nil {
					return err
				}
			}

			return nil
		})
		require.NoError(t, err)
	}

	f.vol = base.b.GetVolume(volType, drivers.ContentTypeBlock, name, config)
	headPath, err := driver.GetQcow2BackingFilePath(f.vol)
	require.NoError(t, err)
	f.paths[3] = strings.TrimPrefix(headPath, "/dev/")
	f.selectSnapshot(t, "snap0", "snap1")
	for _, snapName := range snapshots {
		snapVol := base.b.GetVolume(volType, drivers.ContentTypeBlock, name+"/"+snapName, config)
		path, err := driver.GetQcow2BackingFilePath(snapVol)
		require.NoError(t, err)
		f.writeMarker(t, path, snapName)
	}

	f.writeMarker(t, f.paths[3], "head")

	f.running = &issue256Instance{
		issue153Instance: &issue153Instance{name: "vm1"},
		t:                t,
		fixture:          f,
		nodes:            append(append([]string(nil), snapshots...), "head"),
	}

	instance.Load = func(s *state.State, args db.InstanceArgs, p api.Project) (instance.Instance, error) {
		return f.running, nil
	}

	return f
}

// TestQcow2Issue256IntermediateDelete checks preparation refusals, positional retries and replacement failure.
func TestQcow2Issue256IntermediateDelete(t *testing.T) {
	merged := [4]string{"", "merged", "", "head"}
	unchanged := [4]string{"snap0", "snap1", "", "head"}
	committed := []string{"snap0<-snap1"}
	tests := []struct {
		name     string
		flag     string
		leftover bool
		refuse   bool
		wantErr  bool
		called   bool
		markers  [4]string
		commits  []string
	}{
		{name: "success", called: true, markers: merged, commits: committed},
		{name: "snapshot_lock_refused", flag: "fail-lock-snapshot", wantErr: true, markers: unchanged},
		{name: "child_lock_refused", flag: "fail-lock-head", wantErr: true, markers: unchanged},
		{name: "aside_refused", flag: "fail-aside", wantErr: true, markers: unchanged},
		{name: "leftover_t", leftover: true, called: true, markers: merged, commits: committed},
		{name: "commit_refused", refuse: true, wantErr: true, called: true, markers: unchanged},
		{name: "replacement_refused", flag: "fail-replace", wantErr: true, called: true, markers: [4]string{"merged", "", "snap1", "head"}, commits: committed},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := issue256NewFixture(t, false)
			flag := filepath.Join(f.d.dir, tt.flag)
			if tt.flag != "" {
				err := os.WriteFile(flag, nil, 0o600)
				require.NoError(t, err)
			}

			if tt.leftover {
				f.writeMarker(t, f.paths[2], "leftover")
			}

			if tt.refuse {
				f.running.commitError = errors.New("commit refused")
			}

			firstErr := f.b.DeleteCustomVolumeSnapshot(api.ProjectDefaultName, "vol/snap0", nil)
			firstMarkers := f.markers(t)
			firstCommits := append([]string(nil), f.running.commits...)
			firstObservations := append([]issue256Observation(nil), f.running.observations...)
			_, firstRecordErr := VolumeDBGet(f.b, api.ProjectDefaultName, "vol/snap0", drivers.VolumeTypeCustom)
			if tt.wantErr {
				require.Error(t, firstErr)
				require.NoError(t, firstRecordErr)
			} else {
				require.NoError(t, firstErr)
				require.True(t, api.StatusErrorCheck(firstRecordErr, http.StatusNotFound), "%v", firstRecordErr)
			}

			if tt.refuse {
				require.ErrorIs(t, firstErr, f.running.commitError)
			}

			// Retry before asserting the saved state so a shortened chain exposes the wrongly selected node.
			var retryErr error
			if tt.wantErr {
				if tt.flag != "" {
					err := os.Remove(flag)
					require.NoError(t, err)
				}

				f.running.commitError = nil
				retryErr = f.b.DeleteCustomVolumeSnapshot(api.ProjectDefaultName, "vol/snap0", nil)
			}

			require.Equal(t, committed, f.running.commits, "retry error: %v", retryErr)
			if tt.name == "replacement_refused" {
				require.ErrorContains(t, retryErr, f.paths[1])
			} else {
				require.NoError(t, retryErr)
			}

			require.Equal(t, tt.markers, firstMarkers)
			require.Equal(t, tt.commits, firstCommits)
			observation := issue256Observation{
				selection:   "snap0<-snap1",
				markers:     [2]string{"", "snap1"},
				backingFile: "/dev/" + f.paths[1],
			}

			var wantFirstObservations []issue256Observation
			if tt.called {
				wantFirstObservations = []issue256Observation{observation}
			}

			require.Equal(t, wantFirstObservations, firstObservations)
			wantObservations := []issue256Observation{observation}
			if tt.refuse {
				wantObservations = append(wantObservations, observation)
			}

			require.Equal(t, wantObservations, f.running.observations)
			require.Equal(t, []string{"snap0", "head"}, f.running.nodes)
			_, err := VolumeDBGet(f.b, api.ProjectDefaultName, "vol/snap0", drivers.VolumeTypeCustom)
			if tt.name == "replacement_refused" {
				require.NoError(t, err)
				require.Equal(t, tt.markers, f.markers(t))
				require.Len(t, f.log.errors, 1)
				for _, text := range []string{
					"Failed replacing qcow2 child LVM logical volume after a live commit",
					"its data is in the snapshot",
					"rename the snapshot to the child",
					"remove the replaced volume",
					"retry the snapshot deletion",
					f.paths[0],
					f.paths[1],
					f.paths[2],
				} {
					require.Contains(t, f.log.errors[0], text)
				}
			} else {
				require.True(t, api.StatusErrorCheck(err, http.StatusNotFound), "%v", err)
				require.Equal(t, merged, f.markers(t))
				require.Empty(t, f.log.errors)
			}
		})
	}
}

// TestQcow2Issue256PendingDelete checks which live sibling deletions must wait for a pending DB deletion.
func TestQcow2Issue256PendingDelete(t *testing.T) {
	tests := []struct {
		name         string
		pending      string
		pendingChild string
		target       string
		child        string
		blocked      bool
		wantCommit   string
	}{
		{name: "later_intermediate", pending: "snap0", pendingChild: "snap1", target: "snap1", child: "snap2", blocked: true, wantCommit: "snap0<-snap2"},
		{name: "later_newest", pending: "snap0", pendingChild: "snap1", target: "snap3", blocked: true, wantCommit: "snap3<-head"},
		{name: "pending_middle", pending: "snap1", pendingChild: "snap2", target: "snap2", child: "snap3", blocked: true, wantCommit: "snap1<-snap3"},
		{name: "older_sibling", pending: "snap2", pendingChild: "snap3", target: "snap0", child: "snap1", wantCommit: "snap0<-snap1"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := issue256NewFixture(t, false, "snap2", "snap3")
			f.selectSnapshot(t, tt.pending, tt.pendingChild)

			// Leave the record after storage deletion to model a failed final DB delete.
			err := f.b.qcow2DeleteSnapshot(f.vol, f.snapVol, api.ProjectDefaultName, f.running, "data", nil)
			require.NoError(t, err)
			require.Equal(t, [4]string{"", "merged", "", "head"}, f.markers(t))
			_, err = VolumeDBGet(f.b, api.ProjectDefaultName, "vol/"+tt.pending, drivers.VolumeTypeCustom)
			require.NoError(t, err)
			firstCommit := tt.pending + "<-" + tt.pendingChild
			require.Equal(t, []string{firstCommit}, f.running.commits)
			require.Len(t, f.running.nodes, 4)
			require.NotContains(t, f.running.nodes, tt.pendingChild)

			f.selectSnapshot(t, tt.target, tt.child)
			beforeMarkers := f.markers(t)
			beforeNodes := append([]string(nil), f.running.nodes...)
			beforeObservations := append([]issue256Observation(nil), f.running.observations...)
			err = f.b.DeleteCustomVolumeSnapshot(api.ProjectDefaultName, "vol/"+tt.target, nil)
			if tt.blocked {
				require.Equal(t, []string{firstCommit}, f.running.commits, "delete error: %v", err)
				require.ErrorContains(t, err, fmt.Sprintf("earlier snapshot %q", "vol/"+tt.pending))
				require.ErrorContains(t, err, "retry its deletion first")
				require.Equal(t, beforeMarkers, f.markers(t))
				require.Equal(t, beforeNodes, f.running.nodes)
				require.Equal(t, beforeObservations, f.running.observations)
				_, err = VolumeDBGet(f.b, api.ProjectDefaultName, "vol/"+tt.target, drivers.VolumeTypeCustom)
				require.NoError(t, err)

				// Retrying the missing-LV snapshot removes its row without another commit.
				err = f.b.DeleteCustomVolumeSnapshot(api.ProjectDefaultName, "vol/"+tt.pending, nil)
				require.NoError(t, err)
				require.Equal(t, []string{firstCommit}, f.running.commits)
				require.Equal(t, beforeObservations, f.running.observations)

				err = f.b.DeleteCustomVolumeSnapshot(api.ProjectDefaultName, "vol/"+tt.target, nil)
			}

			require.NoError(t, err)
			require.Equal(t, []string{firstCommit, tt.wantCommit}, f.running.commits)
			headMarker := "head"
			if tt.child == "" {
				headMarker = "merged"
			}

			require.Equal(t, [4]string{"", "merged", "", headMarker}, f.markers(t))
			_, err = VolumeDBGet(f.b, api.ProjectDefaultName, "vol/"+tt.target, drivers.VolumeTypeCustom)
			require.True(t, api.StatusErrorCheck(err, http.StatusNotFound), "%v", err)
			_, err = VolumeDBGet(f.b, api.ProjectDefaultName, "vol/"+tt.pending, drivers.VolumeTypeCustom)
			if tt.blocked {
				require.True(t, api.StatusErrorCheck(err, http.StatusNotFound), "%v", err)
			} else {
				require.NoError(t, err)
			}

			require.Empty(t, f.log.errors)
		})
	}
}

// TestQcow2Issue256TailRetry checks that VM tail failures finish without another positional commit.
func TestQcow2Issue256TailRetry(t *testing.T) {
	tests := []struct {
		name string
		flag string
	}{
		{name: "in_use"},
		{name: "config-delete", flag: "fail-config-delete"},
		{name: "after_unmount", flag: "fail-after-unmount"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := issue256NewFixture(t, true)
			fsVol := f.snapVol.NewVMBlockFilesystemVolume()
			err := os.MkdirAll(filepath.Dir(fsVol.MountPath()), 0o700)
			require.NoError(t, err)

			// A symlink to proc supplies mount-point detection without mounting anything.
			err = os.Symlink("/proc", fsVol.MountPath())
			require.NoError(t, err)
			require.True(t, linux.IsMountPoint(fsVol.MountPath()))

			f.snapVol.MountRefCountIncrement()
			fsVol.MountRefCountIncrement()
			t.Cleanup(func() {
				for f.snapVol.MountInUse() {
					f.snapVol.MountRefCountDecrement()
				}

				for fsVol.MountInUse() {
					fsVol.MountRefCountDecrement()
				}
			})

			configPath := filepath.Join(f.vol.MountPath()+".incustmp", drivers.Qcow2ConfigVolumeBase+"-snap0")
			err = os.MkdirAll(configPath, 0o700)
			require.NoError(t, err)
			flag := filepath.Join(f.d.dir, tt.flag)
			if tt.name == "in_use" {
				f.snapVol.MountRefCountIncrement()
				fsVol.MountRefCountIncrement()
			} else {
				err = os.WriteFile(flag, nil, 0o600)
				require.NoError(t, err)
			}

			snapshot := &issue153Instance{name: "vm1/snap0"}
			err = f.b.DeleteInstanceSnapshot(snapshot, false, nil)
			require.Error(t, err)
			if tt.name == "after_unmount" {
				require.ErrorContains(t, err, "injected failure after unmount")
				require.False(t, f.snapVol.MountInUse())
				require.False(t, fsVol.MountInUse())
			}

			_, err = VolumeDBGet(f.b, api.ProjectDefaultName, snapshot.Name(), drivers.VolumeTypeVM)
			require.NoError(t, err)
			merged := [4]string{"", "merged", "", "head"}
			require.Equal(t, merged, f.markers(t))
			committed := []string{"snap0<-snap1"}
			observations := []issue256Observation{{
				selection:   "snap0<-snap1",
				markers:     [2]string{"", "snap1"},
				backingFile: "/dev/" + f.paths[1],
			}}

			require.Equal(t, committed, f.running.commits)
			require.Equal(t, observations, f.running.observations)

			if tt.name == "in_use" {
				err = f.b.DeleteInstanceSnapshot(snapshot, false, nil)
				require.ErrorIs(t, err, drivers.ErrInUse)
				require.Equal(t, committed, f.running.commits)
				require.Equal(t, observations, f.running.observations)
				require.Equal(t, uint(1), f.snapVol.MountRefCountDecrement())
				require.Equal(t, uint(1), fsVol.MountRefCountDecrement())
			} else {
				err = os.Remove(flag)
				require.NoError(t, err)
			}

			err = f.b.DeleteInstanceSnapshot(snapshot, false, nil)
			require.NoError(t, err)
			require.Equal(t, merged, f.markers(t))
			require.False(t, f.snapVol.MountInUse())
			require.False(t, fsVol.MountInUse())
			require.NoDirExists(t, configPath)
			_, err = VolumeDBGet(f.b, api.ProjectDefaultName, snapshot.Name(), drivers.VolumeTypeVM)
			require.True(t, api.StatusErrorCheck(err, http.StatusNotFound), "%v", err)
			require.Equal(t, committed, f.running.commits)
			require.Equal(t, observations, f.running.observations)
			require.Equal(t, []string{"snap0", "head"}, f.running.nodes)
			require.Empty(t, f.log.errors)
		})
	}
}

// TestQcow2Issue256UnfinishedDeletion checks that a VM's later snapshot isn't deleted live while a backup keeps an earlier deletion unfinished.
func TestQcow2Issue256UnfinishedDeletion(t *testing.T) {
	f := issue256NewFixture(t, true, "snap2")
	fsVol := f.snapVol.NewVMBlockFilesystemVolume()
	err := os.MkdirAll(filepath.Dir(fsVol.MountPath()), 0o700)
	require.NoError(t, err)

	// A symlink to proc supplies mount-point detection without mounting anything.
	err = os.Symlink("/proc", fsVol.MountPath())
	require.NoError(t, err)

	// The instance and a second owner, such as a backup, hold the snapshot mounted.
	for range 2 {
		f.snapVol.MountRefCountIncrement()
		fsVol.MountRefCountIncrement()
	}

	t.Cleanup(func() {
		for f.snapVol.MountInUse() {
			f.snapVol.MountRefCountDecrement()
		}

		for fsVol.MountInUse() {
			fsVol.MountRefCountDecrement()
		}
	})

	configPath := filepath.Join(f.vol.MountPath()+".incustmp", drivers.Qcow2ConfigVolumeBase+"-snap0")
	err = os.MkdirAll(configPath, 0o700)
	require.NoError(t, err)

	snapshot := &issue153Instance{name: "vm1/snap0"}
	err = f.b.DeleteInstanceSnapshot(snapshot, false, nil)
	require.ErrorIs(t, err, drivers.ErrInUse)
	merged := [4]string{"", "merged", "", "head"}
	require.Equal(t, merged, f.markers(t))
	require.Equal(t, []string{"snap0<-snap1"}, f.running.commits)

	// The running chain lost snap1's node, so a positional commit for snap1 would select snap2 and the head.
	err = f.b.DeleteInstanceSnapshot(&issue153Instance{name: "vm1/snap1"}, false, nil)
	require.ErrorContains(t, err, `Cannot delete qcow2 snapshot "vm1/snap1" while the deletion of earlier snapshot "vm1/snap0" is unfinished, retry its deletion first`)
	require.Equal(t, merged, f.markers(t))
	snap2Path, err := f.b.driver.GetQcow2BackingFilePath(f.b.GetVolume(f.vol.Type(), f.vol.ContentType(), "vm1/snap2", f.vol.Config()))
	require.NoError(t, err)
	require.Equal(t, "snap2", f.marker(t, strings.TrimPrefix(snap2Path, "/dev/")))
	require.Equal(t, []string{"snap0<-snap1"}, f.running.commits)
	require.Len(t, f.running.observations, 1)
	require.Equal(t, []string{"snap0", "snap2", "head"}, f.running.nodes)
	_, err = VolumeDBGet(f.b, api.ProjectDefaultName, "vm1/snap1", drivers.VolumeTypeVM)
	require.NoError(t, err)

	// Once the second owner lets go, the unfinished deletion completes without another commit.
	require.Equal(t, uint(1), f.snapVol.MountRefCountDecrement())
	require.Equal(t, uint(1), fsVol.MountRefCountDecrement())
	err = f.b.DeleteInstanceSnapshot(snapshot, false, nil)
	require.NoError(t, err)
	require.Equal(t, []string{"snap0<-snap1"}, f.running.commits)
	require.NoDirExists(t, configPath)
	_, err = VolumeDBGet(f.b, api.ProjectDefaultName, snapshot.Name(), drivers.VolumeTypeVM)
	require.True(t, api.StatusErrorCheck(err, http.StatusNotFound), "%v", err)
	require.Empty(t, f.log.errors)
}
