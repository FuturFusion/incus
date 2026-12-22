//go:build linux && cgo && !agent

package storage

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/storage/drivers"
	"github.com/lxc/incus/v7/shared/api"
)

// issue601QemuImg prints the chain the test chose for --backing-chain, and leaves every other call to the fake LVM commands.
const issue601QemuImg = `#!/bin/sh
case " $* " in
	*" --backing-chain "*)
		if [ -s "$INCUS_601_CHAIN" ]; then
			chain=
			while IFS= read -r path; do
				chain="$chain{\"backing-filename\": \"$path\"}, "
			done < "$INCUS_601_CHAIN"
			printf '[%s{}]\n' "$chain"
			exit 0
		fi
		;;
esac
exec "$INCUS_601_NEXT" "$@"
`

// issue601Driver lists the snapshots for their mounts and gives each image a real file, so that a backup's mount check passes.
type issue601Driver struct {
	*issue274Driver
	dir       string
	snapshots []string
}

// VolumeSnapshots lists the snapshots the test chose.
func (d *issue601Driver) VolumeSnapshots(_ drivers.Volume, _ *operations.Operation) ([]string, error) {
	return d.snapshots, nil
}

// GetQcow2BackingFilePath returns the file standing for the volume's image.
func (d *issue601Driver) GetQcow2BackingFilePath(vol drivers.Volume) (string, error) {
	path := filepath.Join(d.dir, strings.ReplaceAll(vol.Name(), "/", "@"))
	err := os.WriteFile(path, nil, 0o600)
	if err != nil {
		return "", err
	}

	return path, nil
}

// GetVolumeDiskPath records the named lookup and returns the same file.
func (d *issue601Driver) GetVolumeDiskPath(vol drivers.Volume) (string, error) {
	d.diskPaths = append(d.diskPaths, vol.Name())
	return d.GetQcow2BackingFilePath(vol)
}

// issue601Fixture is issue 274's running custom volume with snap0, snap1 and snap2, whose layers have the given order, oldest first.
// The chain in the images lists the given layers, newest first, so that a test can also leave one out or add an unknown one.
func issue601Fixture(t *testing.T, layers []string, chain []string) (*issue274Fixture, *issue601Driver) {
	t.Helper()

	f := issue274NewFixture(t, false)
	d := &issue601Driver{issue274Driver: f.driver, dir: t.TempDir(), snapshots: []string{"snap0", "snap1", "snap2"}}
	f.b.driver = d
	f.running.nodes = append(append([]string(nil), layers...), "head")

	lines := ""
	for _, layer := range chain {
		path, err := d.GetQcow2BackingFilePath(f.b.GetVolume(f.vol.Type(), f.vol.ContentType(), f.vol.Name()+"/"+layer, nil))
		require.NoError(t, err)
		lines += path + "\n"
	}

	chainFile := filepath.Join(t.TempDir(), "chain")
	err := os.WriteFile(chainFile, []byte(lines), 0o600)
	require.NoError(t, err)
	issue601Commands(t, chainFile)

	// The copies and backups below read the real mount paths.
	mockMode := f.b.state.OS.MockMode
	f.b.state.OS.MockMode = false
	t.Cleanup(func() { f.b.state.OS.MockMode = mockMode })

	return f, d
}

// issue601Commands puts the fake qemu-img in front of the fake LVM commands.
func issue601Commands(t *testing.T, chainFile string) {
	t.Helper()

	binDir := t.TempDir()
	err := os.WriteFile(filepath.Join(binDir, "qemu-img"), []byte(issue601QemuImg), 0o700)
	require.NoError(t, err)

	next := ""
	for _, dir := range filepath.SplitList(os.Getenv("PATH")) {
		_, err := os.Stat(filepath.Join(dir, "qemu-img"))
		if err == nil {
			next = filepath.Join(dir, "qemu-img")
			break
		}
	}

	require.NotEmpty(t, next)
	t.Setenv("INCUS_601_NEXT", next)
	t.Setenv("INCUS_601_CHAIN", chainFile)
	t.Setenv("PATH", binDir+string(filepath.ListSeparator)+os.Getenv("PATH"))
}

// TestQcow2Issue601ExportedLayer checks that a running disk's layer is selected by the chain of its images, not by the order of the snapshot records.
func TestQcow2Issue601ExportedLayer(t *testing.T) {
	ordered := []string{"snap0", "snap1", "snap2"}
	disordered := []string{"snap1", "snap2", "snap0"}
	reversed := func(layers []string) []string {
		chain := []string{}
		for i := len(layers) - 1; i >= 0; i-- {
			chain = append(chain, layers[i])
		}

		return chain
	}

	tests := []struct {
		name      string
		layers    []string
		chain     []string
		operation string
		snapshot  string
		want      string
		wantErr   string
	}{
		{name: "ordered_copy_snap0", layers: ordered, operation: "copy", snapshot: "snap0", want: "snap0"},
		{name: "ordered_backup_snap1", layers: ordered, operation: "backup", snapshot: "snap1", want: "snap1"},
		{name: "disordered_copy_snap0", layers: disordered, operation: "copy", snapshot: "snap0", want: "snap0"},
		{name: "disordered_copy_snap1", layers: disordered, operation: "copy", snapshot: "snap1", want: "snap1"},
		{name: "disordered_copy_snap2", layers: disordered, operation: "copy", snapshot: "snap2", want: "snap2"},
		{name: "disordered_refresh_snap0", layers: disordered, operation: "refresh", snapshot: "snap0", want: "snap0"},
		{name: "disordered_refresh_snap2", layers: disordered, operation: "refresh", snapshot: "snap2", want: "snap2"},
		{name: "disordered_backup_snap0", layers: disordered, operation: "backup", snapshot: "snap0", want: "snap0"},
		{name: "disordered_backup_snap1", layers: disordered, operation: "backup", snapshot: "snap1", want: "snap1"},
		{name: "disordered_backup_head", layers: disordered, operation: "backup", want: "head"},
		{name: "layer_missing", layers: ordered, chain: []string{"snap2", "snap1"}, operation: "copy", snapshot: "snap1", wantErr: `Cannot use live qcow2 volume "vol" as its layers don't match its snapshots`},
		{name: "unknown_layer", layers: ordered, chain: []string{"snap2", "other", "snap0"}, operation: "backup", snapshot: "snap0", wantErr: `Cannot use live qcow2 volume "vol" as its layers don't match its snapshots`},
		{name: "layer_twice", layers: ordered, chain: []string{"snap2", "snap2", "snap0"}, operation: "refresh", snapshot: "snap0", wantErr: `Cannot use live qcow2 volume "vol" as its layers don't match its snapshots`},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			chain := tt.chain
			if chain == nil {
				chain = reversed(tt.layers)
			}

			f, _ := issue601Fixture(t, tt.layers, chain)
			conn := &issue274Conn{}
			var err error
			switch tt.operation {
			case "copy", "refresh":
				args := issue274SourceArgs("vol/" + tt.snapshot)
				if tt.operation == "refresh" {
					args = issue274SourceArgs("vol")
					args.Snapshots = []string{tt.snapshot}
					args.Refresh = true
				}

				// A refusal must come before the target is told anything.
				if tt.wantErr != "" {
					args.IndexHeaderVersion = 1
				}

				err = f.b.MigrateCustomVolume(api.ProjectDefaultName, conn, args, nil)

			case "backup":
				dbVol, errLoad := VolumeDBGet(f.b, api.ProjectDefaultName, "vol", drivers.VolumeTypeCustom)
				require.NoError(t, errLoad)
				// A backup has all snapshots; the one asked for is exported first.
				var snapshots []string
				if tt.snapshot != "" {
					snapshots = []string{tt.snapshot}
					for _, name := range []string{"snap0", "snap1", "snap2"} {
						if name != tt.snapshot {
							snapshots = append(snapshots, name)
						}
					}
				}

				// The fixture's volume still refers to the driver it was created with.
				vol := f.b.GetVolume(f.vol.Type(), f.vol.ContentType(), f.vol.Name(), f.vol.Config())
				err = f.b.qcow2BackupVolume(vol, dbVol, api.ProjectDefaultName, nil, "backup", snapshots, nil, nil)

			default:
				t.Fatalf("Unknown operation %q", tt.operation)
			}

			require.Zero(t, conn.writes)
			if tt.wantErr != "" {
				require.EqualError(t, err, tt.wantErr)
				require.Zero(t, f.inst.calls)
				return
			}

			require.ErrorIs(t, err, f.inst.errExport)
			require.Equal(t, []string{"export:" + tt.want}, f.inst.selections)
			require.Equal(t, 1, f.inst.calls)
		})
	}
}

// TestQcow2Issue601MissingMount checks that a requested snapshot whose configuration volume isn't mounted ends the copy with an error, rather than incusd with a panic.
func TestQcow2Issue601MissingMount(t *testing.T) {
	f := issue274NewFixture(t, true)
	d := &issue601Driver{issue274Driver: f.driver, dir: t.TempDir()}

	// The image paths stay those of the fake LVM commands, which list the layers in the records' order.
	f.b.driver = &issue601MountsDriver{issue601Driver: d}

	mockMode := f.b.state.OS.MockMode
	f.b.state.OS.MockMode = false
	t.Cleanup(func() { f.b.state.OS.MockMode = mockMode })

	conn := &issue274Conn{}
	snapshot := &issue274SnapshotInstance{issue153Instance: &issue153Instance{name: "vm1/snap2"}}
	err := f.b.MigrateInstance(snapshot, conn, issue274SourceArgs(snapshot.Name()), nil)
	require.EqualError(t, err, `Volume "vm1/snap2" isn't mounted, it was deleted or renamed during the transfer`)
	require.Zero(t, conn.writes)
	require.Empty(t, f.inst.selections)
	require.False(t, errors.Is(err, f.inst.errExport))
}

// issue601MountsDriver lists no snapshot, as after its deletion, and keeps the fake LVM image paths.
type issue601MountsDriver struct {
	*issue601Driver
}

// GetQcow2BackingFilePath returns the path the fake LVM commands know.
func (d *issue601MountsDriver) GetQcow2BackingFilePath(vol drivers.Volume) (string, error) {
	return d.issue274Driver.GetQcow2BackingFilePath(vol)
}

// GetVolumeDiskPath records the named lookup, as issue 274's driver does.
func (d *issue601MountsDriver) GetVolumeDiskPath(vol drivers.Volume) (string, error) {
	return d.issue274Driver.GetVolumeDiskPath(vol)
}
