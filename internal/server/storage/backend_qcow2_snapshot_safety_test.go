//go:build linux && cgo && !agent

package storage

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/internal/server/db/cluster"
	"github.com/lxc/incus/v7/internal/server/events"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/state"
	"github.com/lxc/incus/v7/internal/server/storage/drivers"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/logger"
)

var (
	errQcow2ChainTouched    = errors.New("qcow2 chain touched")
	errQcow2LockedElsewhere = errors.New("LV locked by other host")
)

// qcow2FakeQemuImg answers "info" from JSON fixtures and records each "commit" and "bitmap" in the trace.
const qcow2FakeQemuImg = `#!/bin/sh
for last; do :; done
case "$1" in
info)
	IFS= read -r info < "$QCOW2_TEST_DIR/${last##*/}.info" || exit 1
	printf '%s\n' "$info"
	;;
commit)
	echo "commit $last" >> "$QCOW2_TEST_DIR/trace"
	if [ -z "$last" ]; then
		echo "missing image" >&2
		exit 1
	fi
	;;
bitmap)
	echo "bitmap $2 $last" >> "$QCOW2_TEST_DIR/trace"
	;;
*)
	echo "unexpected qemu-img $1" >&2
	exit 1
	;;
esac
`

// qcow2ChainDriver stands in for lvmcluster: it serves image paths and traces what changes a qcow2 chain.
type qcow2ChainDriver struct {
	drivers.Driver

	dir           string            // Holds an empty file per volume, the backing file map and the trace.
	snapshots     []string          // Snapshot names of the volume.
	chainErr      error             // When set, every chain access is traced and fails with it.
	refuseLock    map[string]bool   // Volumes whose exclusive lock is refused.
	refuseCleanup bool              // Whether the cleanup's own lock is refused, as for a chain held elsewhere.
	lockDependent map[string]string // The "dependent" config each locked volume carried.
}

// trace appends a line to the trace shared with the fake qemu-img.
func (d *qcow2ChainDriver) trace(line string) {
	f, err := os.OpenFile(filepath.Join(d.dir, "trace"), os.O_WRONLY|os.O_APPEND|os.O_CREATE, 0o600)
	if err != nil {
		panic(err)
	}

	defer func() { _ = f.Close() }()

	_, err = f.WriteString(line + "\n")
	if err != nil {
		panic(err)
	}
}

// chain traces an access to the chain and fails it when the driver is set to.
func (d *qcow2ChainDriver) chain(call string, vol drivers.Volume) error {
	if d.chainErr == nil {
		return nil
	}

	d.trace(call + " " + vol.Name())

	return d.chainErr
}

// imagePath returns the path of the empty file standing for a volume's image.
func (d *qcow2ChainDriver) imagePath(vol drivers.Volume) string {
	return filepath.Join(d.dir, strings.ReplaceAll(vol.Name(), "/", "@"))
}

// Info reports a remote driver, as lvmcluster is.
func (d *qcow2ChainDriver) Info() drivers.Info {
	info := d.Driver.Info()
	info.Remote = true

	return info
}

// CreateVolumeSnapshot traces the call.
func (d *qcow2ChainDriver) CreateVolumeSnapshot(snapVol drivers.Volume, op *operations.Operation) error {
	return d.chain("create", snapVol)
}

// RenameVolumeSnapshot traces the call.
func (d *qcow2ChainDriver) RenameVolumeSnapshot(snapVol drivers.Volume, newSnapshotName string, op *operations.Operation) error {
	return d.chain("rename", snapVol)
}

// MountVolume traces the call.
func (d *qcow2ChainDriver) MountVolume(vol drivers.Volume, op *operations.Operation) error {
	return d.chain("mount", vol)
}

// UnmountVolume does nothing.
func (d *qcow2ChainDriver) UnmountVolume(vol drivers.Volume, keepBlockDev bool, op *operations.Operation) (bool, error) {
	return true, nil
}

// MountVolumeSnapshot traces the call.
func (d *qcow2ChainDriver) MountVolumeSnapshot(snapVol drivers.Volume, op *operations.Operation) error {
	return d.chain("mount", snapVol)
}

// UnmountVolumeSnapshot does nothing.
func (d *qcow2ChainDriver) UnmountVolumeSnapshot(snapVol drivers.Volume, op *operations.Operation) (bool, error) {
	return true, nil
}

// VolumeSnapshots returns the configured snapshot names.
func (d *qcow2ChainDriver) VolumeSnapshots(vol drivers.Volume, op *operations.Operation) ([]string, error) {
	return d.snapshots, nil
}

// GetVolumeDiskPath returns the volume's image file.
func (d *qcow2ChainDriver) GetVolumeDiskPath(vol drivers.Volume) (string, error) {
	err := d.chain("path", vol)
	if err != nil {
		return "", err
	}

	return d.imagePath(vol), nil
}

// GetQcow2BackingFilePath returns the volume's image file.
func (d *qcow2ChainDriver) GetQcow2BackingFilePath(vol drivers.Volume) (string, error) {
	err := d.chain("path", vol)
	if err != nil {
		return "", err
	}

	return d.imagePath(vol), nil
}

// AcquireVolumeExclusive traces the lock and its release, refusing the configured volumes.
func (d *qcow2ChainDriver) AcquireVolumeExclusive(vol drivers.Volume) (func(), error) {
	d.trace("lock " + vol.Name())
	d.lockDependent[vol.Name()] = vol.Config()["dependent"]

	if d.refuseLock[vol.Name()] {
		return nil, errQcow2LockedElsewhere
	}

	return func() { d.trace("release " + vol.Name()) }, nil
}

// Qcow2DeletionCleanup traces the call and refuses it when its lock is set to fail.
func (d *qcow2ChainDriver) Qcow2DeletionCleanup(vol drivers.Volume, childName string) error {
	d.trace("cleanup " + vol.Name() + " " + childName)

	if d.refuseCleanup {
		return errQcow2LockedElsewhere
	}

	return d.chainErr
}

// readTrace returns the lock, release, commit and cleanup lines of the trace, with image paths turned into volume names.
func (d *qcow2ChainDriver) readTrace(t *testing.T) []string {
	t.Helper()

	content, err := os.ReadFile(filepath.Join(d.dir, "trace"))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}

	require.NoError(t, err)

	lines := []string{}
	for _, line := range strings.Split(strings.TrimSpace(string(content)), "\n") {
		image, ok := strings.CutPrefix(line, "commit ")
		if ok {
			line = "commit " + strings.ReplaceAll(filepath.Base(image), "@", "/")
		}

		lines = append(lines, line)
	}

	return lines
}

// qcow2StoppedInstance is what a VM on another member looks like from here: no local QEMU, so not running.
type qcow2StoppedInstance struct {
	instance.Instance
}

// IsRunning returns false.
func (i *qcow2StoppedInstance) IsRunning() bool {
	return false
}

type qcow2Fixture struct {
	b         *backend
	d         *qcow2ChainDriver
	localName string
	loads     int
}

// newQcow2Fixture returns a backend on a clustered pool-wide qcow2 custom volume "vol" with the given snapshots.
func newQcow2Fixture(t *testing.T, snapshots []string, volConfig map[string]string) *qcow2Fixture {
	t.Helper()

	s, cleanup := state.NewTestState(t)
	t.Cleanup(cleanup)

	s.Events = events.NewServer(false, false, nil)

	previousRemoteDrivers := db.StorageRemoteDriverNames
	db.StorageRemoteDriverNames = func() []string { return []string{"lvmcluster"} }
	t.Cleanup(func() { db.StorageRemoteDriverNames = previousRemoteDrivers })

	f := &qcow2Fixture{}

	previousLoad := instance.Load
	instance.Load = func(s *state.State, args db.InstanceArgs, p api.Project) (instance.Instance, error) {
		f.loads++
		return &qcow2StoppedInstance{}, nil
	}

	t.Cleanup(func() { instance.Load = previousLoad })

	config := map[string]string{"block.type": drivers.BlockVolumeTypeQcow2}
	maps.Copy(config, volConfig)

	var poolID int64
	err := s.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		var err error

		f.localName, err = tx.GetLocalNodeName(ctx)
		if err != nil {
			return err
		}

		_, err = tx.CreateNode("node2", "192.0.2.2:8443")
		if err != nil {
			return err
		}

		poolID, err = tx.CreateStoragePool(ctx, "qcow2pool", "", "lvmcluster", nil)
		if err != nil {
			return err
		}

		created := time.Unix(1700000000, 0).UTC()
		volID, err := tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, "vol", "", db.StoragePoolVolumeTypeCustom, poolID, config, db.StoragePoolVolumeContentTypeBlock, created)
		if err != nil {
			return err
		}

		for i, snapName := range snapshots {
			_, err = tx.CreateStorageVolumeSnapshot(ctx, api.ProjectDefaultName, "vol/"+snapName, "", db.StoragePoolVolumeTypeCustom, poolID, map[string]string{"block.type": drivers.BlockVolumeTypeQcow2}, created.Add(time.Duration(i+1)*time.Hour), time.Time{})
			if err != nil {
				return err
			}
		}

		// Make the volume pool-wide, as on lvmcluster.
		_, err = tx.Tx().ExecContext(ctx, "UPDATE storage_volumes SET node_id = NULL WHERE id = ?", volID)
		return err
	})
	require.NoError(t, err)

	s.ServerClustered = true
	s.ServerName = f.localName

	dir, err := filepath.EvalSymlinks(t.TempDir())
	require.NoError(t, err)

	binDir := t.TempDir()
	err = os.WriteFile(filepath.Join(binDir, "qemu-img"), []byte(qcow2FakeQemuImg), 0o700)
	require.NoError(t, err)

	t.Setenv("QCOW2_TEST_DIR", dir)
	t.Setenv("PATH", binDir)

	driver, err := drivers.Load(s, "lvmcluster", "qcow2pool", nil, logger.Log, nil, nil)
	require.NoError(t, err)

	f.d = &qcow2ChainDriver{Driver: driver, dir: dir, snapshots: snapshots, refuseLock: map[string]bool{}, lockDependent: map[string]string{}}
	f.b = &backend{id: poolID, name: "qcow2pool", state: s, driver: f.d, logger: logger.Log}

	// An empty image file per volume, so that the chain's paths resolve.
	images := []string{"default_vol"}
	for _, snapName := range snapshots {
		images = append(images, "default_vol@"+snapName)
	}

	for _, image := range images {
		err = os.WriteFile(filepath.Join(dir, image), nil, 0o600)
		require.NoError(t, err)
	}

	f.setBacking(t, nil)

	return f
}

// setBacking writes the backing file of each image, as the fake qemu-img reports it.
func (f *qcow2Fixture) setBacking(t *testing.T, backing map[string]string) {
	t.Helper()

	images := []string{"default_vol"}
	for _, snapName := range f.d.snapshots {
		images = append(images, "default_vol@"+snapName)
	}

	for _, image := range images {
		base := backing[image]
		if base != "" {
			base = filepath.Join(f.d.dir, base)
		}

		data, err := json.Marshal(map[string]string{"backing-filename": base})
		require.NoError(t, err)
		err = os.WriteFile(filepath.Join(f.d.dir, image)+".info", append(data, '\n'), 0o600)
		require.NoError(t, err)
	}
}

// qcow2SnapshotOps runs each snapshot operation of the backend on "vol" and its snapshot "snap0".
var qcow2SnapshotOps = map[string]func(b *backend) error{
	"create": func(b *backend) error {
		return b.CreateCustomVolumeSnapshot(api.ProjectDefaultName, "vol", "snapnew", time.Time{}, false, nil)
	},
	"delete": func(b *backend) error {
		return b.DeleteCustomVolumeSnapshot(api.ProjectDefaultName, "vol/snap0", nil)
	},
	"rename": func(b *backend) error {
		return b.RenameCustomVolumeSnapshot(api.ProjectDefaultName, "vol/snap0", "snapx", nil)
	},
	"restore": func(b *backend) error {
		return b.RestoreCustomVolume(api.ProjectDefaultName, "vol", "snap0", false, nil)
	},
}

// TestQcow2SnapshotMemberGuard checks that qcow2 snapshot work is refused, before it touches the chain, when the volume's instance is on another member.
func TestQcow2SnapshotMemberGuard(t *testing.T) {
	for opName, op := range qcow2SnapshotOps {
		t.Run(opName+"/instance_on_other_member", func(t *testing.T) {
			f := newQcow2Fixture(t, []string{"snap0"}, nil)
			f.d.chainErr = errQcow2ChainTouched
			f.addInstance(t, "node2")

			err := op(f.b)
			require.EqualError(t, err, `Snapshot operations on qcow2 custom volume "vol" in project "default" must run on cluster member "node2", where its instance "vm1" in project "default" is located`)
			require.True(t, api.StatusErrorCheck(err, http.StatusConflict))
			require.Zero(t, f.loads)
			require.Empty(t, f.d.readTrace(t))

			_, err = VolumeDBGet(f.b, api.ProjectDefaultName, "vol/snap0", drivers.VolumeTypeCustom)
			require.NoError(t, err)
		})

		t.Run(opName+"/instance_on_local_member", func(t *testing.T) {
			f := newQcow2Fixture(t, []string{"snap0"}, nil)
			f.d.chainErr = errQcow2ChainTouched
			f.addInstance(t, f.localName)

			err := op(f.b)
			require.ErrorIs(t, err, errQcow2ChainTouched)
			require.NotEmpty(t, f.d.readTrace(t))
		})

		if opName != "delete" {
			continue
		}

		t.Run(opName+"/standalone", func(t *testing.T) {
			f := newQcow2Fixture(t, []string{"snap0"}, nil)
			f.d.chainErr = errQcow2ChainTouched
			f.addInstance(t, "node2")
			f.b.state.ServerClustered = false

			err := op(f.b)
			require.ErrorIs(t, err, errQcow2ChainTouched)
			require.NotEmpty(t, f.d.readTrace(t))
		})
	}
}

// addInstance adds the VM "vm1" using "vol" on the given member.
func (f *qcow2Fixture) addInstance(t *testing.T, member string) {
	t.Helper()

	err := f.b.state.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		instID, err := cluster.CreateInstance(ctx, tx.Tx(), cluster.Instance{Project: api.ProjectDefaultName, Name: "vm1", Node: member, Type: instancetype.VM, Architecture: 1, CreationDate: time.Now()})
		if err != nil {
			return err
		}

		devices, err := cluster.APIToDevices(map[string]map[string]string{"data": {"type": "disk", "pool": "qcow2pool", "source": "vol"}})
		if err != nil {
			return err
		}

		return cluster.CreateInstanceDevices(ctx, tx.Tx(), instID, devices)
	})
	require.NoError(t, err)
}

// TestQcow2DeleteSnapshotLocksBeforeCommit checks that a snapshot delete locks the images it commits before changing them.
func TestQcow2DeleteSnapshotLocksBeforeCommit(t *testing.T) {
	tests := []struct {
		name          string
		snapshots     []string
		volConfig     map[string]string
		backing       map[string]string
		headBitmap    bool
		refuseLock    string
		wantErr       string
		wantTrace     []string
		wantDeleted   bool
		wantDependent string
	}{
		{
			name:       "snapshot_lock_refused",
			snapshots:  []string{"snap0"},
			backing:    map[string]string{"default_vol": "default_vol@snap0"},
			refuseLock: "default_vol/snap0",
			wantErr:    errQcow2LockedElsewhere.Error(),
			wantTrace:  []string{"lock default_vol/snap0"},
		},
		{
			name:       "child_lock_refused",
			snapshots:  []string{"snap0"},
			backing:    map[string]string{"default_vol": "default_vol@snap0"},
			refuseLock: "default_vol",
			wantErr:    errQcow2LockedElsewhere.Error(),
			wantTrace:  []string{"lock default_vol/snap0", "lock default_vol", "release default_vol/snap0"},
		},
		{
			name:          "head_child",
			snapshots:     []string{"snap0"},
			volConfig:     map[string]string{"dependent": "true"},
			backing:       map[string]string{"default_vol": "default_vol@snap0"},
			wantTrace:     []string{"lock default_vol/snap0", "lock default_vol", "commit default_vol", "release default_vol", "release default_vol/snap0", "cleanup default_vol/snap0 default_vol"},
			wantDeleted:   true,
			wantDependent: "true",
		},
		{
			name:        "head_child_bitmap",
			snapshots:   []string{"snap0"},
			backing:     map[string]string{"default_vol": "default_vol@snap0"},
			headBitmap:  true,
			wantTrace:   []string{"lock default_vol/snap0", "lock default_vol", "bitmap --add b", "commit default_vol", "release default_vol", "release default_vol/snap0", "cleanup default_vol/snap0 default_vol"},
			wantDeleted: true,
		},
		{
			name:        "snapshot_child",
			snapshots:   []string{"snap0", "snap1"},
			backing:     map[string]string{"default_vol": "default_vol@snap1", "default_vol@snap1": "default_vol@snap0"},
			wantTrace:   []string{"lock default_vol/snap0", "lock default_vol/snap1", "commit default_vol/snap1", "release default_vol/snap1", "release default_vol/snap0", "cleanup default_vol/snap0 default_vol/snap1"},
			wantDeleted: true,
		},
		{
			name:      "no_child",
			snapshots: []string{"snap0"},
			wantErr:   `Cannot delete qcow2 snapshot "default_vol/snap0" as no layer of the disk is based on it (a refresh by an older version can leave it so): refresh the volume once with --volume-only (an instance with --instance-only), from its source or from a copy of itself, then delete the snapshot`,
			wantTrace: nil,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f := newQcow2Fixture(t, tc.snapshots, tc.volConfig)
			f.setBacking(t, tc.backing)

			// The head holds a dirty bitmap, which must move to the snapshot that takes its place.
			if tc.headBitmap {
				data, err := json.Marshal(map[string]any{
					"backing-filename": filepath.Join(f.d.dir, tc.backing["default_vol"]),
					"format-specific":  map[string]any{"data": map[string]any{"bitmaps": []map[string]any{{"name": "b", "granularity": 65536, "flags": []string{"auto"}}}}},
				})
				require.NoError(t, err)
				err = os.WriteFile(filepath.Join(f.d.dir, "default_vol.info"), append(data, '\n'), 0o600)
				require.NoError(t, err)
			}

			// The cleanup refuses as lvmlockd does when the chain is held elsewhere.
			if tc.refuseLock != "" {
				f.d.refuseLock[tc.refuseLock] = true
				f.d.refuseCleanup = true
			}

			err := f.b.DeleteCustomVolumeSnapshot(api.ProjectDefaultName, "vol/snap0", nil)
			if tc.wantErr != "" {
				require.EqualError(t, err, tc.wantErr)
			} else {
				require.NoError(t, err)
			}

			require.Equal(t, tc.wantTrace, f.d.readTrace(t))

			_, err = VolumeDBGet(f.b, api.ProjectDefaultName, "vol/snap0", drivers.VolumeTypeCustom)
			if tc.wantDeleted {
				require.True(t, api.StatusErrorCheck(err, http.StatusNotFound), "%v", err)
			} else {
				require.NoError(t, err)
			}

			if tc.wantDependent != "" {
				require.Equal(t, tc.wantDependent, f.d.lockDependent["default_vol"])
			}
		})
	}
}
