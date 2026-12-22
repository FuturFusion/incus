//go:build linux && cgo && !agent

package storage

import (
	"context"
	"encoding/json"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/instancewriter"
	"github.com/lxc/incus/v7/internal/server/db"
	dbCluster "github.com/lxc/incus/v7/internal/server/db/cluster"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/state"
	"github.com/lxc/incus/v7/internal/server/storage/drivers"
	"github.com/lxc/incus/v7/shared/api"
)

// issue653Chain makes the fake qemu-img list the given images, newest first, as the backing chain of head.
func issue653Chain(t *testing.T, f *qcow2Fixture, head string, images ...string) {
	t.Helper()

	chain := ""
	for _, image := range images {
		chain += `{"backing-filename": "` + filepath.Join(f.d.dir, image) + `"}, `
	}

	err := os.WriteFile(filepath.Join(f.d.dir, head+".info"), []byte("["+chain+"{}]\n"), 0o600)
	require.NoError(t, err)
}

// TestIssue653LayerWithoutRecord checks that a layer whose snapshot lost its volume record is named, rather than looked up under an empty snapshot name.
func TestIssue653LayerWithoutRecord(t *testing.T) {
	config := map[string]string{"block.type": drivers.BlockVolumeTypeQcow2}

	t.Run("vm", func(t *testing.T) {
		f := newQcow2Fixture(t, []string{"snap0", "snap1"}, nil)
		f.addInstance(t, f.localName)

		// The VM's volume, its snapshots and its instance snapshots, as on lvmcluster; volumes of the default project carry no project prefix.
		err := f.b.state.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
			created := time.Unix(1700000000, 0).UTC()
			volID, err := tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, "vm1", "", db.StoragePoolVolumeTypeVM, f.b.id, config, db.StoragePoolVolumeContentTypeBlock, created)
			if err != nil {
				return err
			}

			_, err = tx.Tx().ExecContext(ctx, "UPDATE storage_volumes SET node_id = NULL WHERE id = ?", volID)
			if err != nil {
				return err
			}

			for i, snapName := range []string{"snap0", "snap1"} {
				_, err = tx.CreateStorageVolumeSnapshot(ctx, api.ProjectDefaultName, "vm1/"+snapName, "", db.StoragePoolVolumeTypeVM, f.b.id, config, created.Add(time.Duration(i+1)*time.Hour), time.Time{})
				if err != nil {
					return err
				}

				_, err = dbCluster.CreateInstanceSnapshot(ctx, tx.Tx(), dbCluster.InstanceSnapshot{Project: api.ProjectDefaultName, Instance: "vm1", Name: snapName, CreationDate: created.Add(time.Duration(i+1) * time.Hour)})
				if err != nil {
					return err
				}
			}

			return nil
		})
		require.NoError(t, err)

		for _, image := range []string{"vm1", "vm1@snap0", "vm1@snap1"} {
			require.NoError(t, os.WriteFile(filepath.Join(f.d.dir, image), nil, 0o600))
		}

		issue653Chain(t, f, "vm1", "vm1@snap1", "vm1@snap0")
		vol := f.b.GetVolume(drivers.VolumeTypeVM, drivers.ContentTypeBlock, "vm1", config)

		paths, volumePaths, err := f.b.qcow2BackingPaths(vol, filepath.Join(f.d.dir, "vm1"), api.ProjectDefaultName)
		require.NoError(t, err)
		require.Equal(t, []string{filepath.Join(f.d.dir, "vm1"), filepath.Join(f.d.dir, "vm1@snap1"), filepath.Join(f.d.dir, "vm1@snap0")}, volumePaths)
		require.Equal(t, []string{filepath.Join(f.d.dir, "vm1@snap1"), filepath.Join(f.d.dir, "vm1@snap0")}, paths)

		require.NoError(t, VolumeDBDelete(f.b, api.ProjectDefaultName, "vm1/snap0", drivers.VolumeTypeVM))
		_, _, err = f.b.qcow2BackingPaths(vol, filepath.Join(f.d.dir, "vm1"), api.ProjectDefaultName)
		require.ErrorContains(t, err, `"vm1/snap0"`)
		require.ErrorContains(t, err, filepath.Join(f.d.dir, "vm1@snap0"))
		require.ErrorContains(t, err, "delete it")
	})

	t.Run("custom", func(t *testing.T) {
		f := newQcow2Fixture(t, []string{"snap0", "snap1"}, nil)
		issue653Chain(t, f, "default_vol", "default_vol@snap1", "default_vol@snap0")
		vol := f.b.GetVolume(drivers.VolumeTypeCustom, drivers.ContentTypeBlock, "default_vol", config)

		require.NoError(t, VolumeDBDelete(f.b, api.ProjectDefaultName, "vol/snap0", drivers.VolumeTypeCustom))
		_, _, err := f.b.qcow2BackingPaths(vol, filepath.Join(f.d.dir, "default_vol"), api.ProjectDefaultName)
		require.ErrorContains(t, err, filepath.Join(f.d.dir, "default_vol@snap0"))
		require.ErrorContains(t, err, `"vol"`)
	})
}

// issue657Instance serves its disk through a real NBD export, as QEMU does for a running VM.
type issue657Instance struct {
	*issue274Instance
	export string
}

// ExportQcow2Block returns the address of the export.
func (i *issue657Instance) ExportQcow2Block(_ string, _ int) (func(), string, error) {
	return func() {}, i.export, nil
}

// OpenBackupNBD serves a backup's frozen view from the same export.
func (i *issue657Instance) OpenBackupNBD(view *BackupNBD) (func(), error) {
	view.Path = func(_ string, _ int, _ bool) (string, error) {
		return i.export, nil
	}

	return func() {}, nil
}

// issue657Writer stops the export at its first write, which comes once the disk is attached for the transfer.
type issue657Writer struct {
	once    sync.Once
	stop    func()
	started bool
}

// Write stops the export before taking the first data.
func (w *issue657Writer) Write(p []byte) (int, error) {
	w.once.Do(func() {
		w.started = true
		w.stop()
	})

	return len(p), nil
}

// Read ends at once.
func (w *issue657Writer) Read(_ []byte) (int, error) {
	return 0, io.EOF
}

// Close does nothing.
func (w *issue657Writer) Close() error {
	return nil
}

// TestIssue657StoppedDuringTransfer checks that a transfer reading a running instance's disk says so when the instance stops meanwhile.
func TestIssue657StoppedDuringTransfer(t *testing.T) {
	if os.Geteuid() != 0 {
		t.Skip("NBD needs root")
	}

	tools := map[string]string{}
	for _, tool := range []string{"qemu-nbd", "qemu-storage-daemon"} {
		path, err := exec.LookPath(tool)
		if err != nil {
			t.Skipf("%s not available", tool)
		}

		tools[tool], err = filepath.Abs(path)
		require.NoError(t, err)
	}

	_ = exec.Command("modprobe", "nbd").Run()
	_, err := os.Stat("/sys/module/nbd")
	if err != nil {
		t.Skip("NBD not available")
	}

	for _, operation := range []string{"copy", "backup"} {
		t.Run(operation, func(t *testing.T) {
			// The stand-in for QEMU exports 64 MiB of disk data.
			dir, err := os.MkdirTemp("/tmp", "i657-")
			require.NoError(t, err)
			t.Cleanup(func() { _ = os.RemoveAll(dir) })
			disk := filepath.Join(dir, "disk")
			require.NoError(t, os.WriteFile(disk, []byte(strings.Repeat("x", 64<<20)), 0o600))
			socket := filepath.Join(dir, "qemu.sock")
			blockdev, err := json.Marshal(map[string]any{"driver": "file", "node-name": "disk", "read-only": true, "filename": disk})
			require.NoError(t, err)
			daemon := exec.Command(tools["qemu-storage-daemon"],
				"--blockdev", string(blockdev),
				"--nbd-server", "addr.type=unix,addr.path="+socket,
				"--export", "type=nbd,id=disk,node-name=disk")
			require.NoError(t, daemon.Start())
			t.Cleanup(func() {
				_ = daemon.Process.Kill()
				_ = daemon.Wait()
			})

			for range 100 {
				_, err = os.Stat(socket)
				if err == nil {
					break
				}

				time.Sleep(50 * time.Millisecond)
			}

			require.NoError(t, err)

			f, _ := issue601Fixture(t, []string{"snap0", "snap1", "snap2"}, []string{"snap2", "snap1", "snap0"})

			// Only the real qemu-nbd joins the fake commands.
			binDir := t.TempDir()
			require.NoError(t, os.Symlink(tools["qemu-nbd"], filepath.Join(binDir, "qemu-nbd")))
			t.Setenv("PATH", binDir+string(filepath.ListSeparator)+os.Getenv("PATH"))

			inst := &issue657Instance{issue274Instance: f.inst, export: "nbd+unix:///disk?socket=" + socket}
			instance.Load = func(_ *state.State, _ db.InstanceArgs, _ api.Project) (instance.Instance, error) {
				return inst, nil
			}

			// The instance stops once the transfer has started.
			w := &issue657Writer{stop: func() {
				_ = daemon.Process.Kill()
				_ = daemon.Wait()
				inst.stopped = true
			}}

			if operation == "copy" {
				err = f.b.MigrateCustomVolume(api.ProjectDefaultName, w, issue274SourceArgs("vol/snap1"), nil)
			} else {
				dbVol, errLoad := VolumeDBGet(f.b, api.ProjectDefaultName, "vol", drivers.VolumeTypeCustom)
				require.NoError(t, errLoad)
				vol := f.b.GetVolume(f.vol.Type(), f.vol.ContentType(), f.vol.Name(), f.vol.Config())
				err = f.b.qcow2BackupVolume(vol, dbVol, api.ProjectDefaultName, instancewriter.NewInstanceTarWriter(w, nil), "backup", []string{"snap1", "snap0", "snap2"}, nil, nil)
			}

			require.True(t, w.started, "The transfer didn't start: %v", err)

			require.ErrorContains(t, err, "input/output error")
			require.ErrorContains(t, err, `instance "vm1" stopped during the transfer`)
		})
	}
}
