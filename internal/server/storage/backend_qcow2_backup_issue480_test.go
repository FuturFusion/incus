//go:build linux && cgo && !agent

package storage

import (
	"archive/tar"
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/instancewriter"
	"github.com/lxc/incus/v7/internal/server/auth"
	"github.com/lxc/incus/v7/internal/server/backup"
	backupConfig "github.com/lxc/incus/v7/internal/server/backup/config"
	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/internal/server/events"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/project"
	"github.com/lxc/incus/v7/internal/server/response"
	"github.com/lxc/incus/v7/internal/server/state"
	"github.com/lxc/incus/v7/internal/server/storage/drivers"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/logger"
)

var errIssue480Injected = errors.New("Injected qcow2 import failure")

// issue480Driver models qcow2 layers and activation around a real dir driver.
type issue480Driver struct {
	drivers.Driver

	imageDir string
	head     string
	fault    string
	fired    int
	creating bool // A snapshot's volumes are renamed, but its creation still looks up the new head.
	armed    bool
	active   map[string]bool
	volumes  map[string]drivers.Volume
	events   []string
}

// imagePath keeps images outside the directories cleared by UnpackVolume.
func (d *issue480Driver) imagePath(name string) string {
	return filepath.Join(d.imageDir, strings.ReplaceAll(name, "/", "_")+".img")
}

// ValidateVolume preserves the block format that dir would otherwise remove.
func (d *issue480Driver) ValidateVolume(vol drivers.Volume, removeUnknownKeys bool) error {
	blockType, present := vol.Config()["block.type"]
	delete(vol.Config(), "block.type")
	err := d.Driver.ValidateVolume(vol, removeUnknownKeys)
	if present {
		vol.Config()["block.type"] = blockType
	}

	return err
}

// CreateVolume supplies a config directory and an external qcow2 image.
func (d *issue480Driver) CreateVolume(vol drivers.Volume, _ *drivers.VolumeFiller, _ *operations.Operation) error {
	err := vol.EnsureMountPath(true)
	if err != nil {
		return err
	}

	d.volumes[vol.Name()] = vol
	d.active[vol.Name()] = true
	return drivers.Qcow2Create(d.imagePath(vol.Name()), "", 16*1024*1024)
}

// CreateVolumeSnapshot renames the head image as lvmcluster renames its LV, and creates a new head on it.
func (d *issue480Driver) CreateVolumeSnapshot(vol drivers.Volume, _ *operations.Operation) error {
	err := vol.EnsureMountPath(false)
	if err != nil {
		return err
	}

	parent, _, _ := api.GetParentAndSnapshotName(vol.Name())
	err = os.Rename(d.imagePath(parent), d.imagePath(vol.Name()))
	if err != nil {
		return err
	}

	d.volumes[vol.Name()] = vol
	d.active[parent] = false
	d.active[vol.Name()] = true
	d.events = append(d.events, "snapshot "+vol.Name())
	d.creating = true
	return drivers.Qcow2Create(d.imagePath(parent), d.imagePath(vol.Name()), 0)
}

// GetVolumeDiskPath arms final-release faults when both snapshots are mounted below the head, except for the creation of a snapshot.
func (d *issue480Driver) GetVolumeDiskPath(vol drivers.Volume) (string, error) {
	if vol.Name() == d.head && (d.fault == "snapshot_unmount_error" || d.fault == "head_unmount_error") {
		s0, haveS0 := d.volumes[d.head+"/s0"]
		s1, haveS1 := d.volumes[d.head+"/s1"]
		if !d.creating && haveS0 && haveS1 && s0.MountInUse() && s1.MountInUse() {
			d.armed = true
		}

		d.creating = false
	}

	return d.imagePath(vol.Name()), nil
}

// GetQcow2BackingFilePath can fail once during initialization of s1.
func (d *issue480Driver) GetQcow2BackingFilePath(vol drivers.Volume) (string, error) {
	if d.fault == "snapshot_initialization_error" && d.fired == 0 && vol.Name() == d.head+"/s1" {
		d.fired++
		return "", errIssue480Injected
	}

	return d.imagePath(vol.Name()), nil
}

// SetVolumeQuota leaves the test image's capacity unchanged.
func (d *issue480Driver) SetVolumeQuota(_ drivers.Volume, _ string, _ bool, _ *operations.Operation) error {
	return nil
}

// MountVolume uses dir's reference counting and records activation.
func (d *issue480Driver) MountVolume(vol drivers.Volume, op *operations.Operation) error {
	err := d.Driver.MountVolume(vol, op)
	if err != nil {
		return err
	}

	d.active[vol.Name()] = true
	d.events = append(d.events, "mount "+vol.Name())
	return nil
}

// UnmountVolume injects the head fault after decrementing its reference.
func (d *issue480Driver) UnmountVolume(vol drivers.Volume, keepBlockDev bool, op *operations.Operation) (bool, error) {
	d.events = append(d.events, "unmount "+vol.Name())
	_, err := d.Driver.UnmountVolume(vol, keepBlockDev, op)
	if err != nil {
		return false, err
	}

	if d.armed && d.fault == "head_unmount_error" && d.fired == 0 && vol.Name() == d.head {
		d.fired++
		return false, errIssue480Injected
	}

	wasActive := d.active[vol.Name()]
	d.active[vol.Name()] = false
	return wasActive, nil
}

// MountVolumeSnapshot activates the layer without a dir bind mount.
func (d *issue480Driver) MountVolumeSnapshot(vol drivers.Volume, _ *operations.Operation) error {
	vol.MountRefCountIncrement()
	d.active[vol.Name()] = true
	d.events = append(d.events, "mount "+vol.Name())
	return nil
}

// UnmountVolumeSnapshot injects its fault between decrement and deactivation.
func (d *issue480Driver) UnmountVolumeSnapshot(vol drivers.Volume, _ *operations.Operation) (bool, error) {
	d.events = append(d.events, "unmount "+vol.Name())
	refs := vol.MountRefCountDecrement()
	if d.armed && d.fault == "snapshot_unmount_error" && d.fired == 0 && vol.Name() == d.head+"/s1" {
		d.fired++
		return false, errIssue480Injected
	}

	if refs > 0 {
		return false, drivers.ErrInUse
	}

	wasActive := d.active[vol.Name()]
	d.active[vol.Name()] = false
	return wasActive, nil
}

// removeImage tolerates an absent head after it was renamed to a snapshot.
func (d *issue480Driver) removeImage(vol drivers.Volume) error {
	err := os.Remove(d.imagePath(vol.Name()))
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}

	d.active[vol.Name()] = false
	return nil
}

// DeleteVolume retains dir's refusal to delete a head with remaining snapshots.
func (d *issue480Driver) DeleteVolume(vol drivers.Volume, op *operations.Operation) error {
	d.events = append(d.events, "delete "+vol.Name())
	err := d.Driver.DeleteVolume(vol, op)
	if err != nil {
		return err
	}

	return d.removeImage(vol)
}

// DeleteVolumeSnapshot releases the reference before removing the snapshot.
func (d *issue480Driver) DeleteVolumeSnapshot(vol drivers.Volume, op *operations.Operation) error {
	d.events = append(d.events, "delete "+vol.Name())
	_, err := d.UnmountVolume(vol, false, op)
	if err != nil {
		return err
	}

	err = d.Driver.DeleteVolumeSnapshot(vol, op)
	if err != nil {
		return err
	}

	return d.removeImage(vol)
}

// BackupVolume copies this wrapper's image path through the generic writer.
func (d *issue480Driver) BackupVolume(vol drivers.Volume, writer instancewriter.InstanceWriter, basePrefix string, _ bool, snapshots []string, op *operations.Operation) error {
	if len(snapshots) != 0 {
		return errors.New("Unexpected snapshot list in test backup")
	}

	return vol.MountTask(func(mountPath string, _ *operations.Operation) error {
		diskPath, err := d.GetVolumeDiskPath(vol)
		if err != nil {
			return err
		}

		return drivers.BackupVolume(d, vol, writer, mountPath, diskPath, filepath.Join(basePrefix, drivers.BackupPrefix(vol)))
	}, op)
}

// issue480RequireQemu skips hosts that cannot run the real qcow2 fixture.
func issue480RequireQemu(t *testing.T) {
	t.Helper()

	if os.Geteuid() != 0 {
		t.Skip("Root is required for the qcow2 fixture")
	}

	for _, name := range []string{"qemu-img", "qemu-nbd"} {
		_, err := exec.LookPath(name)
		if err != nil {
			t.Skipf("%s is required for the qcow2 fixture", name)
		}
	}
}

// issue480NewBackend installs the wrapper on a real dir pool.
func issue480NewBackend(t *testing.T) (*backend, *issue480Driver) {
	t.Helper()
	t.Setenv("INCUS_DIR", t.TempDir())

	s, cleanup := state.NewTestState(t)
	t.Cleanup(cleanup)
	s.Events = events.NewServer(false, false, nil)

	var err error
	s.Authorizer, err = auth.LoadAuthorizer(context.Background(), auth.DriverAllow, logger.Log, nil)
	require.NoError(t, err)

	previousRemoteDrivers := db.StorageRemoteDriverNames
	db.StorageRemoteDriverNames = func() []string { return nil }
	t.Cleanup(func() { db.StorageRemoteDriverNames = previousRemoteDrivers })

	const poolName = "issue480"
	err = s.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		_, err := tx.CreateStoragePool(ctx, poolName, "", "dir", nil)
		if err != nil {
			return err
		}

		return tx.StoragePoolCreated(poolName)
	})
	require.NoError(t, err)

	for _, dir := range []string{"custom", "custom-snapshots", "virtual-machines", "virtual-machines-snapshots"} {
		err = os.MkdirAll(filepath.Join(drivers.GetPoolMountPath(poolName), dir), 0o700)
		require.NoError(t, err)
	}

	s.OS.MockMode = false
	pool, err := LoadByName(s, poolName)
	require.NoError(t, err)
	b, ok := pool.(*backend)
	require.True(t, ok)

	imageDir, err := filepath.EvalSymlinks(t.TempDir())
	require.NoError(t, err)
	d := &issue480Driver{
		Driver:   b.driver,
		imageDir: imageDir,
		active:   map[string]bool{},
		volumes:  map[string]drivers.Volume{},
	}

	b.driver = d

	t.Cleanup(func() {
		for _, vol := range d.volumes {
			for vol.MountInUse() {
				vol.MountRefCountDecrement()
			}
		}
	})

	return b, d
}

// issue480Import restores a custom qcow2 head and the requested snapshots.
func issue480Import(t *testing.T, b *backend, name string, snapshots []string) error {
	t.Helper()

	optimized := false
	created := time.Unix(1700000000, 0).UTC()
	info := backup.Info{
		Project:          api.ProjectDefaultName,
		Name:             name,
		Backend:          "lvmcluster",
		Pool:             b.Name(),
		Snapshots:        snapshots,
		OptimizedStorage: &optimized,
		OptimizedHeader:  &optimized,
		Type:             backup.TypeCustom,
		Config: &backupConfig.Config{
			Volume: &api.StorageVolume{
				StorageVolumePut: api.StorageVolumePut{Config: map[string]string{"block.type": drivers.BlockVolumeTypeQcow2}},
				Name:             name,
				Type:             "custom",
				ContentType:      "block",
				CreatedAt:        created,
			},
		},
	}

	files := map[string][]byte{"backup/volume.img": importTestData(3)}
	for i, snapName := range snapshots {
		info.Config.VolumeSnapshots = append(info.Config.VolumeSnapshots, &api.StorageVolumeSnapshot{
			Name:        snapName,
			Config:      map[string]string{"block.type": drivers.BlockVolumeTypeQcow2},
			ContentType: "block",
			CreatedAt:   created.Add(time.Duration(i+1) * time.Second),
		})
		files["backup/volume-snapshots/"+snapName+".img"] = importTestData(byte(i + 1))
	}

	return b.CreateCustomVolumeFromBackup(info, importTestTarball(t, files), backup.DefaultBackupPrefix, nil)
}

// issue480ReadImage reads guest data through the complete qcow2 backing chain.
func issue480ReadImage(t *testing.T, imagePath string) []byte {
	t.Helper()

	outPath := filepath.Join(t.TempDir(), "disk.raw")
	output, err := exec.Command("qemu-img", "convert", "-f", "qcow2", "-O", "raw", imagePath, outPath).CombinedOutput()
	require.NoErrorf(t, err, "qemu-img convert: %s", output)
	data, err := os.ReadFile(outPath)
	require.NoError(t, err)
	return data
}

// issue480RequireMarker checks the data block written by the backup.
func issue480RequireMarker(t *testing.T, data []byte, marker byte) {
	t.Helper()

	want := importTestData(marker)
	require.GreaterOrEqual(t, len(data), len(want))
	require.Truef(t, bytes.Equal(want, data[:len(want)]), "Expected marker %d, data starts with %v", marker, data[:4])
}

// issue480RequireStorageGone checks both storage paths and activation state.
func issue480RequireStorageGone(t *testing.T, d *issue480Driver, vol drivers.Volume) {
	t.Helper()

	_, err := os.Stat(vol.MountPath())
	require.ErrorIs(t, err, os.ErrNotExist)
	_, err = os.Stat(d.imagePath(vol.Name()))
	require.ErrorIs(t, err, os.ErrNotExist)
	require.False(t, vol.MountInUse())
	require.False(t, d.active[vol.Name()])
}

// issue480DeleteEvents selects deletion attempts from the driver log.
func issue480DeleteEvents(entries []string) []string {
	var deletes []string
	for _, event := range entries {
		if strings.HasPrefix(event, "delete ") {
			deletes = append(deletes, event)
		}
	}

	return deletes
}

// issue480RequireImported checks data, chain order, records and final release.
func issue480RequireImported(t *testing.T, b *backend, d *issue480Driver, name string, snapshots []string) {
	t.Helper()

	dbSnapshots, err := VolumeDBSnapshotsGet(b, api.ProjectDefaultName, name, drivers.VolumeTypeCustom)
	require.NoError(t, err)
	require.Len(t, dbSnapshots, len(snapshots))

	names := make([]string, 0, len(snapshots)+1)
	for _, snapName := range snapshots {
		names = append(names, name+"/"+snapName)
	}

	names = append(names, name)
	var releaseEvents []string
	backing := ""
	for i, volName := range names {
		dbVol, err := VolumeDBGet(b, api.ProjectDefaultName, volName, drivers.VolumeTypeCustom)
		require.NoError(t, err)
		require.Equal(t, drivers.BlockVolumeTypeQcow2, dbVol.Config["block.type"])

		storageName := project.StorageVolume(api.ProjectDefaultName, volName)
		vol := b.GetVolume(drivers.VolumeTypeCustom, drivers.ContentTypeBlock, storageName, dbVol.Config)
		require.DirExists(t, vol.MountPath())
		info, err := drivers.Qcow2Info(d.imagePath(storageName))
		require.NoError(t, err)
		require.Equal(t, backing, info.BackingFilename)
		backing = d.imagePath(storageName)

		marker := byte(i + 1)
		if volName == name {
			marker = 3
		}

		issue480RequireMarker(t, issue480ReadImage(t, d.imagePath(storageName)), marker)
		require.False(t, vol.MountInUse(), volName)
		require.False(t, d.active[storageName], volName)
		releaseEvents = append(releaseEvents, "unmount "+storageName)
	}

	require.Empty(t, issue480DeleteEvents(d.events))
	require.GreaterOrEqual(t, len(d.events), len(releaseEvents))
	require.Equal(t, releaseEvents, d.events[len(d.events)-len(releaseEvents):])
	if len(snapshots) == 0 {
		for _, event := range d.events {
			require.NotContains(t, event, "/")
		}
	}
}

// TestIssue463Qcow2CustomImport checks successful release and rollback of single failures.
func TestIssue463Qcow2CustomImport(t *testing.T) {
	issue480RequireQemu(t)

	for _, row := range []string{"two_snapshots", "no_snapshots", "snapshot_initialization_error", "snapshot_unmount_error", "head_unmount_error"} {
		t.Run(row, func(t *testing.T) {
			b, d := issue480NewBackend(t)
			name := "issue463-" + strings.ReplaceAll(row, "_", "-")
			d.head = project.StorageVolume(api.ProjectDefaultName, name)
			snapshots := []string{"s0", "s1"}
			if row == "no_snapshots" {
				snapshots = nil
			}

			if strings.HasSuffix(row, "_error") {
				d.fault = row
			}

			err := issue480Import(t, b, name, snapshots)
			if d.fault != "" {
				require.ErrorIs(t, err, errIssue480Injected)
				require.Equal(t, 1, d.fired)
				require.Equal(t, []string{"delete " + d.head + "/s1", "delete " + d.head + "/s0", "delete " + d.head}, issue480DeleteEvents(d.events))
				for _, volName := range []string{name + "/s1", name + "/s0", name} {
					_, dbErr := VolumeDBGet(b, api.ProjectDefaultName, volName, drivers.VolumeTypeCustom)
					require.Truef(t, response.IsNotFoundError(dbErr), "Expected absent record %q, got %v", volName, dbErr)
					vol := b.GetVolume(drivers.VolumeTypeCustom, drivers.ContentTypeBlock, project.StorageVolume(api.ProjectDefaultName, volName), nil)
					issue480RequireStorageGone(t, d, vol)
				}

				d.fault = ""
				d.armed = false
				d.events = nil
				err = issue480Import(t, b, name, snapshots)
				require.NoError(t, err)
				require.Equal(t, 1, d.fired)
			} else {
				require.NoError(t, err)
			}

			issue480RequireImported(t, b, d, name, snapshots)
		})
	}
}

// TestIssue463Qcow2VMPostHook keeps the VM mounted until its post hook runs.
func TestIssue463Qcow2VMPostHook(t *testing.T) {
	issue480RequireQemu(t)
	b, d := issue480NewBackend(t)
	name := "issue463-vm"
	config := map[string]string{"block.type": drivers.BlockVolumeTypeQcow2}
	addBlockFormatTestVolume(t, b, name, db.StoragePoolVolumeTypeVM, db.StoragePoolVolumeContentTypeBlock, config)
	vol := b.GetVolume(drivers.VolumeTypeVM, drivers.ContentTypeBlock, ProjectVolume(api.ProjectDefaultName, name, drivers.VolumeTypeVM), config)
	src := importTestTarball(t, map[string][]byte{
		"backup/virtual-machine.img":         importTestData(3),
		"backup/virtual-machine/backup.yaml": []byte("{}\n"),
	})

	postHook, cleanup, err := b.qcow2UnpackVolume(vol, nil, src, backup.DefaultBackupPrefix, nil)
	t.Cleanup(func() {
		if cleanup != nil {
			cleanup()
		}
	})
	require.NoError(t, err)
	require.NotNil(t, cleanup)
	require.NotNil(t, postHook)
	require.True(t, vol.MountInUse())
	require.True(t, d.active[vol.Name()])
	data, err := os.ReadFile(filepath.Join(vol.MountPath(), "backup.yaml"))
	require.NoError(t, err)
	require.Equal(t, []byte("{}\n"), data)
	issue480RequireMarker(t, issue480ReadImage(t, d.imagePath(vol.Name())), 3)

	err = postHook(vol)
	require.NoError(t, err)
	require.False(t, vol.MountInUse())
	require.False(t, d.active[vol.Name()])

	cleanup()
	cleanup = nil
	issue480RequireStorageGone(t, d, vol)
	_, err = VolumeDBGet(b, api.ProjectDefaultName, name, drivers.VolumeTypeVM)
	require.NoError(t, err)
}

// issue480Export returns the archive entries and the backend's export error.
func issue480Export(t *testing.T, b *backend, name string) (map[string][]byte, error) {
	t.Helper()

	var buf bytes.Buffer
	writer := instancewriter.NewInstanceTarWriter(&buf, nil)
	exportErr := b.BackupCustomVolume(api.ProjectDefaultName, name, writer, backup.DefaultBackupPrefix, false, false, nil)
	err := writer.Close()
	require.NoError(t, err)

	files := map[string][]byte{}
	reader := tar.NewReader(bytes.NewReader(buf.Bytes()))
	for {
		header, err := reader.Next()
		if errors.Is(err, io.EOF) {
			break
		}

		require.NoError(t, err)
		data, err := io.ReadAll(reader)
		require.NoError(t, err)
		files[header.Name] = data
	}

	return files, exportErr
}

// TestIssue480KeylessSnapshotExport preserves working exports and resolves keyless qcow2.
func TestIssue480KeylessSnapshotExport(t *testing.T) {
	issue480RequireQemu(t)
	b, d := issue480NewBackend(t)
	for _, name := range []string{"keyed", "keyless"} {
		err := issue480Import(t, b, name, []string{"s0"})
		require.NoError(t, err)
	}

	wantSnapshotError := "Volume cannot be snapshot"
	t.Run("keyed_qcow2", func(t *testing.T) {
		files, err := issue480Export(t, b, "keyed/s0")
		require.EqualError(t, err, wantSnapshotError)
		require.Empty(t, files)
	})

	t.Run("keyless_qcow2_active", func(t *testing.T) {
		dbVol, err := VolumeDBGet(b, api.ProjectDefaultName, "keyless/s0", drivers.VolumeTypeCustom)
		require.NoError(t, err)
		vol := b.GetVolume(drivers.VolumeTypeCustom, drivers.ContentTypeBlock, project.StorageVolume(api.ProjectDefaultName, "keyless/s0"), dbVol.Config)
		err = d.MountVolumeSnapshot(vol, nil)
		t.Cleanup(func() { _, _ = d.UnmountVolumeSnapshot(vol, nil) })
		require.NoError(t, err)
		require.True(t, d.active[vol.Name()])

		_, err = b.state.DB.Cluster.ExecContext(context.Background(), "DELETE FROM storage_volumes_snapshots_config WHERE storage_volume_snapshot_id = ? AND key = ?", dbVol.ID, "block.type")
		require.NoError(t, err)
		dbVol, err = VolumeDBGet(b, api.ProjectDefaultName, "keyless/s0", drivers.VolumeTypeCustom)
		require.NoError(t, err)
		require.NotContains(t, dbVol.Config, "block.type")

		files, err := issue480Export(t, b, "keyless/s0")
		require.EqualError(t, err, wantSnapshotError)
		require.Empty(t, files)
		dbVol, err = VolumeDBGet(b, api.ProjectDefaultName, "keyless/s0", drivers.VolumeTypeCustom)
		require.NoError(t, err)
		require.NotContains(t, dbVol.Config, "block.type")
	})

	t.Run("qcow2_volume", func(t *testing.T) {
		want := issue480ReadImage(t, d.imagePath(project.StorageVolume(api.ProjectDefaultName, "keyed")))
		issue480RequireMarker(t, want, 3)
		files, err := issue480Export(t, b, "keyed")
		require.NoError(t, err)
		require.Len(t, files, 1)
		require.Truef(t, bytes.Equal(want, files["backup/volume.img"]), "The exported image differs from the head's guest data")
	})

	t.Run("raw_snapshot", func(t *testing.T) {
		b.driver = d.Driver
		t.Cleanup(func() { b.driver = d })
		addBlockFormatTestVolume(t, b, "rv", db.StoragePoolVolumeTypeCustom, db.StoragePoolVolumeContentTypeBlock, map[string]string{})
		addBlockFormatTestSnapshot(t, b, "rv/s0", map[string]string{})
		for i, name := range []string{"rv", "rv/s0"} {
			vol := b.GetVolume(drivers.VolumeTypeCustom, drivers.ContentTypeBlock, project.StorageVolume(api.ProjectDefaultName, name), nil)
			err := vol.EnsureMountPath(false)
			require.NoError(t, err)
			diskPath, err := b.driver.GetVolumeDiskPath(vol)
			require.NoError(t, err)
			err = os.WriteFile(diskPath, importTestData(byte(i+1)), 0o600)
			require.NoError(t, err)
		}

		files, err := issue480Export(t, b, "rv/s0")
		require.NoError(t, err)
		require.Len(t, files, 1)
		require.Equal(t, importTestData(2), files["backup/volume.img"])
	})
}
