//go:build linux

package drivers

import (
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/shared/logger"
)

// issue827Commands records attempted changes and injects a refusal or one bad device lookup.
const issue827Commands = `#!/bin/sh
set -eu
state="$INCUS_LVM_QCOW2_COPY_STATE"
cmd="${0##*/}"
if [ "$cmd" = lvchange ]; then
	printf '%s %s\n' "$2" "$4" >> "$state/changes"
	if [ "$2 $4" = "$ISSUE827_REFUSE" ]; then
		echo "LV locked by other host" >&2
		exit 1
	fi
fi

if [ "$cmd" = lvdisplay ] && [ "$3" = "$ISSUE827_BAD_LV" ]; then
	read -r count < "$state/count"
	count=$((count + 1))
	echo "$count" > "$state/count"
	if [ "$count" = "$ISSUE827_BAD_AT" ]; then
		echo malformed
		exit 0
	fi
fi

exec "$state/real/$cmd" "$@"
`

// TestIssue827SnapshotMountActivation checks that a failed snapshot mount releases only its own activations.
func TestIssue827SnapshotMountActivation(t *testing.T) {
	devNum := testBlockDevices(t)[0].number
	d := newTestLVM(true, nil, logger.Log)
	qcow2 := map[string]string{"block.type": BlockVolumeTypeQcow2}
	vm, block := testLVMVolume{volType: VolumeTypeVM, contentType: ContentTypeBlock, name: "vm/snap0", config: qcow2}.newVolume(d)
	configVol, config := testLVMVolume{volType: VolumeTypeVM, contentType: ContentTypeFS, name: "vm", config: qcow2}.newVolume(d)
	ct, ctSnap := testLVMVolume{volType: VolumeTypeContainer, contentType: ContentTypeFS, name: "ct/snap0"}.newVolume(d)
	ctVol, parent := testLVMVolume{volType: VolumeTypeContainer, contentType: ContentTypeFS, name: "ct"}.newVolume(d)
	custom, disk := testLVMVolume{volType: VolumeTypeCustom, contentType: ContentTypeBlock, name: "data/snap0", config: qcow2}.newVolume(d)

	for _, row := range []struct {
		name   string
		snap   Volume
		active string
		refuse string
		badLV  string
		badAt  int
		want   []string
	}{
		{name: "config-locked", snap: vm, refuse: "ey " + config, want: []string{"sy " + block, "ey " + config, "n " + block}},
		{name: "block-in-use", snap: vm, active: block, refuse: "ey " + config, want: []string{"ey " + config}},
		{name: "config-lookup", snap: vm, badLV: config, badAt: 2, want: []string{"sy " + block, "ey " + config, "n " + config, "n " + block}},
		{name: "config-in-use", snap: vm, active: config, badLV: config, badAt: 2, want: []string{"sy " + block, "n " + block}},
		{name: "container-lookup", snap: ct, badLV: ctSnap, badAt: 1, want: []string{"ey " + parent, "n " + parent}},
		{name: "container-in-use", snap: ct, active: parent, badLV: ctSnap, badAt: 1},
		{name: "block-locked", snap: vm, refuse: "sy " + block, want: []string{"sy " + block}},
		{name: "custom-success", snap: custom, want: []string{"sy " + disk, "n " + disk}},
	} {
		t.Run(row.name, func(t *testing.T) {
			t.Setenv("INCUS_DIR", t.TempDir())
			require.NoError(t, os.MkdirAll(GetVolumeTypeSnapshotsDir(d.name, row.snap.volType), 0o700))

			dir := t.TempDir()
			require.NoError(t, os.Mkdir(filepath.Join(dir, "real"), 0o755))
			for _, cmd := range []string{"lvdisplay", "lvchange"} {
				require.NoError(t, os.WriteFile(filepath.Join(dir, "real", cmd), []byte(qcow2CopyCommands), 0o755))
				require.NoError(t, os.WriteFile(filepath.Join(dir, cmd), []byte(issue827Commands), 0o755))
			}

			t.Setenv("INCUS_LVM_QCOW2_COPY_STATE", dir)
			t.Setenv("ISSUE827_REFUSE", row.refuse)
			t.Setenv("ISSUE827_BAD_LV", row.badLV)
			t.Setenv("ISSUE827_BAD_AT", strconv.Itoa(row.badAt))
			t.Setenv("PATH", dir)
			require.NoError(t, os.WriteFile(filepath.Join(dir, "devnum"), []byte(devNum+"\n"), 0o600))
			require.NoError(t, os.WriteFile(filepath.Join(dir, "count"), []byte("0\n"), 0o600))
			require.NoError(t, os.WriteFile(filepath.Join(dir, "changes"), nil, 0o600))

			initial := map[string]string{block: "", config: "", ctSnap: "", parent: "", disk: ""}
			if row.active == block {
				initial[block] = "sy\n"
			} else if row.active != "" {
				initial[row.active] = "ey\n"
			}

			lvFile := func(path string) string {
				return filepath.Join(dir, "lv-"+filepath.Base(path))
			}

			for path, mode := range initial {
				require.NoError(t, os.WriteFile(lvFile(path), []byte(mode), 0o600))
			}

			volumes := []Volume{row.snap}
			if row.snap.IsVMBlock() {
				volumes = append(volumes, row.snap.NewVMBlockFilesystemVolume(), configVol)
			} else if row.snap.volType == VolumeTypeContainer {
				volumes = append(volumes, ctVol)
			}

			for _, vol := range volumes {
				require.False(t, vol.MountInUse(), "%s", vol.Name())
			}

			done := make(chan error, 1)
			go func() {
				done <- d.MountVolumeSnapshot(row.snap, nil)
			}()

			select {
			case err := <-done:
				switch {
				case row.refuse != "":
					require.ErrorContains(t, err, "Failed to activate LVM logical volume")
					require.ErrorContains(t, err, "LV locked by other host")
				case row.badLV != "":
					require.ErrorContains(t, err, "Bad lvdisplay output")
				default:
					require.NoError(t, err)
					require.True(t, row.snap.MountInUse())
					data, err := os.ReadFile(lvFile(disk))
					require.NoError(t, err)
					require.Equal(t, "sy\n", string(data))
					unmounted, err := d.UnmountVolumeSnapshot(row.snap, nil)
					require.NoError(t, err)
					require.True(t, unmounted)
				}

			case <-time.After(10 * time.Second):
				t.Fatal("Snapshot mount or rollback did not complete")
			}

			changes, err := os.ReadFile(filepath.Join(dir, "changes"))
			require.NoError(t, err)
			require.Equal(t, strings.Join(row.want, "\n"), strings.TrimSuffix(string(changes), "\n"))
			for path, mode := range initial {
				data, err := os.ReadFile(lvFile(path))
				require.NoError(t, err)
				require.Equal(t, mode, string(data), "%s", path)
			}

			for _, vol := range volumes {
				require.False(t, vol.MountInUse(), "%s", vol.Name())
			}
		})
	}
}
