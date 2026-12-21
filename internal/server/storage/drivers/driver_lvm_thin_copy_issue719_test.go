//go:build linux && cgo && !agent

package drivers

import (
	"maps"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/shared/logger"
)

// issue719LVMTool keeps each logical volume as a file that holds what it's a snapshot of, down to the first origin.
const issue719LVMTool = `#!/bin/sh
set -eu
cd "$ISSUE719_LV"
case "${0##*/}" in
	lvs)
		for lv in "$@"; do :; done
		[ "$lv" != vg ] || { ls; exit; }
		[ -e "${lv#vg/}" ] || { echo "Failed to find logical volume" >&2; exit 5; }
		echo "  524288000"
		;;
	lvcreate)
		[ "$1 $3" = "-n -s" ]
		[ ! -e "$2" ]
		cp "${4#vg/}" "$2"
		;;
	lvrename)
		[ ! -e "${2#vg/}" ]
		mv "${1#vg/}" "${2#vg/}"
		;;
	lvremove)
		[ "$2" != "$ISSUE719_KEEP" ]
		rm "${2#vg/}"
		;;
	*) exit 1 ;;
esac
`

// issue719LVM is an LVM driver that doesn't mount.
type issue719LVM struct {
	*lvm

	mountErr error
}

// MountVolume returns the injected error.
func (d *issue719LVM) MountVolume(_ Volume, _ *operations.Operation) error {
	return d.mountErr
}

// UnmountVolume does nothing.
func (d *issue719LVM) UnmountVolume(_ Volume, _ bool, _ *operations.Operation) (bool, error) {
	return true, nil
}

// TestIssue719ThinCopyVM checks that a VM copied or refreshed on a thin pool gets the disk and the config volume of the source, also for its snapshots, or nothing.
func TestIssue719ThinCopyVM(t *testing.T) {
	const vm = "virtual-machines_"
	source := map[string]string{
		vm + "src.block": "disk", vm + "src-s1.block": "disk s1", vm + "src-s2.block": "disk s2",
		vm + "src": "config", vm + "src-s1": "config s1", vm + "src-s2": "config s2",
	}

	target := map[string]string{
		vm + "dst.block": "old disk", vm + "dst-s1.block": "disk s1",
		vm + "dst": "old config", vm + "dst-s1": "config s1",
	}

	complete := map[string]string{
		vm + "dst.block": "disk", vm + "dst-s1.block": "disk s1", vm + "dst-s2.block": "disk s2",
		vm + "dst": "config", vm + "dst-s1": "config s1", vm + "dst-s2": "config s2",
	}

	oldConfigStays := maps.Clone(complete)
	oldConfigStays[vm+"dst.incustmp"] = "old config"

	tests := []struct {
		name      string
		target    map[string]string // The volumes of the target before a refresh.
		snapshots []string          // The snapshots that a refresh brings.
		mountErr  error             // Fails the copy of the config volume, after that of the disk.
		keep      string            // The volume that can't be removed.
		want      map[string]string
	}{
		{name: "copy", want: complete},
		{name: "refresh", target: target, snapshots: []string{"s2"}, want: complete},
		{name: "refresh_without_snapshots", target: target, want: map[string]string{vm + "dst.block": "disk", vm + "dst-s1.block": "disk s1", vm + "dst": "config", vm + "dst-s1": "config s1"}},
		{name: "copy_fails", mountErr: errIssue719},
		{name: "refresh_fails", target: target, snapshots: []string{"s2"}, mountErr: errIssue719, want: target},
		{name: "refresh_old_config_stays", target: target, snapshots: []string{"s2"}, keep: "vg/" + vm + "dst.incustmp", want: oldConfigStays},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv("INCUS_DIR", t.TempDir())
			for _, dir := range BaseDirectories[VolumeTypeVM].Paths {
				require.NoError(t, os.MkdirAll(filepath.Join(GetPoolMountPath("pool"), dir), 0o700))
			}

			bin, lvDir := t.TempDir(), t.TempDir()
			for _, name := range []string{"lvs", "lvcreate", "lvrename", "lvremove"} {
				require.NoError(t, os.WriteFile(filepath.Join(bin, name), []byte(issue719LVMTool), 0o700))
			}

			t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
			t.Setenv("ISSUE719_LV", lvDir)
			t.Setenv("ISSUE719_KEEP", tt.keep)

			previousSizes, previousVersion := maps.Clone(lvmExtentSize), lvmVersion
			lvmExtentSize, lvmVersion = map[string]int64{"pool": 4 << 20}, "2.03.31"
			t.Cleanup(func() { lvmExtentSize, lvmVersion = previousSizes, previousVersion })

			want := maps.Clone(source)
			maps.Copy(want, tt.want)
			for _, volumes := range []map[string]string{source, tt.target} {
				for name, data := range volumes {
					require.NoError(t, os.WriteFile(filepath.Join(lvDir, name), []byte(data), 0o600))
				}
			}

			d := &issue719LVM{lvm: newTestLVM(false, map[string]string{"lvm.thinpool_name": "tp"}, logger.Log), mountErr: tt.mountErr}
			newVol := func(name string) Volume {
				return NewVolume(d, "pool", VolumeTypeVM, ContentTypeBlock, name, map[string]string{"block.filesystem": "ext4"}, d.config)
			}

			var err error
			if tt.target == nil {
				err = d.CreateVolumeFromCopy(newVol("dst"), newVol("src"), true, false, nil)
			} else {
				srcSnapshots := []Volume{}
				for _, name := range tt.snapshots {
					srcSnapshots = append(srcSnapshots, newVol("src/"+name))
				}

				err = d.RefreshVolume(newVol("dst"), newVol("src"), srcSnapshots, false, nil)
			}

			require.ErrorIs(t, err, tt.mountErr)

			entries, err := os.ReadDir(lvDir)
			require.NoError(t, err)
			got := map[string]string{}
			for _, entry := range entries {
				data, err := os.ReadFile(filepath.Join(lvDir, entry.Name()))
				require.NoError(t, err)
				got[entry.Name()] = string(data)
			}

			require.Equal(t, want, got)
		})
	}
}
