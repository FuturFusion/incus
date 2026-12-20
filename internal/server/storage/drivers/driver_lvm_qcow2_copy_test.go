package drivers

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/shared/logger"
)

// qcow2CopyCommands records activation and image access using only shell builtins.
const qcow2CopyCommands = `#!/bin/sh
set -eu
state="$INCUS_LVM_QCOW2_COPY_STATE"
last=
mode=
prev=
for arg in "$@"; do
	if [ "$prev" = "--activate" ]; then
		mode="$arg"
	fi

	prev="$arg"
	last="$arg"
done

lv="${last##*/}"
case "${0##*/}" in
	lvs)
		while IFS= read -r name; do
			printf '%s\n' "$name"
		done < "$state/lv-names"
		;;
	lvdisplay)
		[ -f "$state/lv-$lv" ] || exit 1
		if [ -s "$state/lv-$lv" ]; then
			IFS= read -r devnum < "$state/devnum"
			printf '%s:%s\n' "$last" "$devnum"
		else
			printf '%s:-1:-1\n' "$last"
		fi
		;;
	lvchange)
		[ -f "$state/lv-$lv" ] || exit 1
		printf 'change %s %s\n' "$mode" "$last" >> "$state/events"
		case "$mode" in
			n) : > "$state/lv-$lv" ;;
			sy|ey|y) printf '%s\n' "$mode" > "$state/lv-$lv" ;;
			*) exit 1 ;;
		esac
		;;
	qemu-img)
		[ "$1" = "info" ] || exit 1
		active=inactive
		if [ -s "$state/lv-$lv" ]; then
			active=active
		fi

		printf 'info %s %s\n' "$last" "$active" >> "$state/events"
		if [ "$active" != "active" ]; then
			printf 'Inactive qcow2 layer\n' >&2
			exit 1
		fi

		IFS= read -r fail_path < "$state/fail-info"
		if [ "$last" = "$fail_path" ]; then
			printf 'Injected qcow2 info failure\n' >&2
			exit 1
		fi

		printf '{"virtual-size":1048576,"filename":"%s","format":"qcow2"}\n' "$last"
		;;
	*) exit 1 ;;
esac
`

// TestLVMQcow2CopiedChainActivation checks activation ownership and deferred cleanup.
func TestLVMQcow2CopiedChainActivation(t *testing.T) {
	entries, err := os.ReadDir("/sys/dev/block")
	require.NoError(t, err)
	require.NotEmpty(t, entries, "An existing block device number is required for fake active LVs")

	type qcow2CopyLV struct {
		name       string
		active     bool
		wantActive bool
		wantModes  []string
	}

	cases := []struct {
		name      string
		clustered bool
		volType   VolumeType
		failInfo  bool
		lvs       []qcow2CopyLV
	}{
		{
			name:      "clustered_copied_snapshots",
			clustered: true,
			volType:   VolumeTypeCustom,
			lvs: []qcow2CopyLV{
				{name: "src/s0", wantModes: []string{"sy", "n"}},
				{name: "copy/s0", active: true, wantModes: []string{"n"}},
				{name: "copy/s1", active: true, wantModes: []string{"n"}},
				{name: "copy", wantModes: []string{"sy", "n"}},
			},
		},
		{
			name:      "vm_active_snapshot",
			clustered: true,
			volType:   VolumeTypeVM,
			lvs: []qcow2CopyLV{
				{name: "src/s0", wantModes: []string{"sy", "n"}},
				{name: "copy/s0", active: true, wantModes: []string{"n"}},
				{name: "copy", wantModes: []string{"ey", "n"}},
			},
		},
		{
			name:      "preserve_source_and_head",
			clustered: true,
			volType:   VolumeTypeCustom,
			lvs: []qcow2CopyLV{
				{name: "src/s0", active: true, wantActive: true},
				{name: "copy/s0", wantModes: []string{"sy", "n"}},
				{name: "copy", active: true, wantActive: true},
			},
		},
		{
			name:    "local_mixed_activation",
			volType: VolumeTypeCustom,
			lvs: []qcow2CopyLV{
				{name: "src/s0", wantModes: []string{"y", "n"}},
				{name: "copy/s0", active: true, wantActive: true},
				{name: "copy/s1", wantModes: []string{"y", "n"}},
				{name: "copy", wantModes: []string{"y", "n"}},
			},
		},
		{
			name:      "qemu_info_failure",
			clustered: true,
			volType:   VolumeTypeCustom,
			failInfo:  true,
			lvs: []qcow2CopyLV{
				{name: "src/s0", wantModes: []string{"sy", "n"}},
				{name: "copy/s0", active: true, wantModes: []string{"n"}},
				{name: "copy", wantModes: []string{"sy", "n"}},
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			for _, command := range []string{"lvs", "lvdisplay", "lvchange", "qemu-img"} {
				err := os.WriteFile(filepath.Join(dir, command), []byte(qcow2CopyCommands), 0o755)
				require.NoError(t, err)
			}

			t.Setenv("INCUS_LVM_QCOW2_COPY_STATE", dir)
			t.Setenv("PATH", dir)

			d := newTestLVM(tc.clustered, nil, logger.Log)
			vol := NewVolume(d, d.name, tc.volType, ContentTypeBlock, "copy", map[string]string{"block.type": BlockVolumeTypeQcow2}, d.config)
			srcVol := NewVolume(d, d.name, tc.volType, ContentTypeBlock, "src", map[string]string{"block.type": BlockVolumeTypeQcow2}, d.config)
			headPath := filepath.Join("/dev", d.lvmPath("vg", tc.volType, ContentTypeBlock, "copy"))

			var lvNames []string
			var wantInfo []string
			wantActive := map[string]bool{}
			wantModes := map[string][]string{}
			gotModes := map[string][]string{}
			for _, lv := range tc.lvs {
				lvPath := d.lvmPath("vg", tc.volType, ContentTypeBlock, lv.name)
				lvName := filepath.Base(lvPath)
				var data []byte
				if lv.active {
					data = []byte("active\n")
				}

				err := os.WriteFile(filepath.Join(dir, "lv-"+lvName), data, 0o644)
				require.NoError(t, err)
				lvNames = append(lvNames, lvName)
				wantActive[lvName] = lv.wantActive
				wantModes[lvPath] = lv.wantModes
				gotModes[lvPath] = nil
				if lv.name == "copy" || strings.HasPrefix(lv.name, "copy/") {
					wantInfo = append(wantInfo, filepath.Join("/dev", lvPath))
				}
			}

			files := map[string]string{
				"devnum":    entries[0].Name() + "\n",
				"lv-names":  strings.Join(lvNames, "\n") + "\n",
				"events":    "",
				"fail-info": "\n",
			}

			if tc.failInfo {
				files["fail-info"] = headPath + "\n"
			}

			for name, contents := range files {
				err := os.WriteFile(filepath.Join(dir, name), []byte(contents), 0o644)
				require.NoError(t, err)
			}

			err := d.qcow2FixCopiedChain(vol, srcVol, false, "", nil)
			if tc.failInfo {
				require.ErrorContains(t, err, "Injected qcow2 info failure")
			} else {
				require.NoError(t, err)
			}

			for lvName, active := range wantActive {
				data, err := os.ReadFile(filepath.Join(dir, "lv-"+lvName))
				require.NoError(t, err)
				require.Equal(t, active, len(data) > 0, "Final activation of %s", lvName)
			}

			data, err := os.ReadFile(filepath.Join(dir, "events"))
			require.NoError(t, err)
			var gotInfo []string
			var cleanupEvents []int
			lastInfo := -1
			for i, line := range strings.Split(strings.TrimSpace(string(data)), "\n") {
				fields := strings.Fields(line)
				require.Len(t, fields, 3, "Event %q", line)
				switch fields[0] {
				case "change":
					require.Contains(t, wantModes, fields[2])
					gotModes[fields[2]] = append(gotModes[fields[2]], fields[1])
					if fields[1] == "n" {
						cleanupEvents = append(cleanupEvents, i)
					}

				case "info":
					require.Equal(t, "active", fields[2], "Event %q", line)
					gotInfo = append(gotInfo, fields[1])
					lastInfo = i
				default:
					t.Fatalf("Unexpected event %q", line)
				}
			}

			require.Equal(t, wantModes, gotModes)
			require.ElementsMatch(t, wantInfo, gotInfo)
			for _, event := range cleanupEvents {
				require.Greater(t, event, lastInfo, "Cleanup must follow the last image access")
			}
		})
	}
}
