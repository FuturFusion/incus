package drivers

import (
	"errors"
	"maps"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/shared/logger"
)

// issue580FakeLVS reports a 14 GiB logical volume with the attributes in the attr file, and fails without that file.
const issue580FakeLVS = `#!/bin/sh
case " $* " in
*" lv_size "*)
	echo "  15032385536"
	;;
*" lv_attr "*)
	IFS= read -r attr < "${INCUS_LVM_TEST_DIR}/attr" || exit 1
	echo "  $attr"
	;;
*)
	echo "unexpected lvs $*" >&2
	exit 1
	;;
esac
`

// issue580FakeTool records its name.
const issue580FakeTool = `#!/bin/sh
echo "${0##*/}" >> "${INCUS_LVM_TEST_DIR}/tools"
`

// TestIssue580LVMShrinkOrigin checks that a classic snapshot origin is refused before its filesystem is shrunk.
func TestIssue580LVMShrinkOrigin(t *testing.T) {
	rows := []struct {
		name    string
		attr    string
		inUse   bool
		cluster bool
		thin    bool
		want    []string
		wantErr error
	}{
		{name: "origin", attr: "owi---s--k", wantErr: ErrCannotBeShrunk},
		{name: "merging-origin", attr: "Owi-a-s--k", cluster: true, wantErr: ErrCannotBeShrunk},
		{name: "origin-in-use", attr: "owi-aos--k", cluster: true, inUse: true, wantErr: ErrCannotBeShrunk},
		{name: "plain", attr: "-wi------k", want: []string{"e2fsck", "resize2fs", "lvresize"}},
		{name: "plain-in-use", attr: "-wi-ao---k", inUse: true, wantErr: ErrInUse},
		{name: "thin", thin: true, want: []string{"e2fsck", "resize2fs", "lvresize"}},
	}

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			// Any block device can stand for the logical volume, only a shrink looks it up.
			devNum := "-1:-1"
			devices, err := testBlockDevicesOnce()
			if err == nil {
				devNum = devices[0].number
			} else if !errors.Is(err, errNoTestLoopDevice) {
				require.NoError(t, err)
			} else if row.want != nil {
				t.Skipf("No block device to stand for the logical volume: %v", err)
			}

			t.Setenv("INCUS_DIR", t.TempDir())
			f := newFakeLVM(t, devNum)
			f.setFlag(t, "active")
			if row.attr != "" {
				require.NoError(t, os.WriteFile(filepath.Join(f.dir, "attr"), []byte(row.attr+"\n"), 0o600))
			}

			require.NoError(t, os.WriteFile(filepath.Join(f.dir, "lvs"), []byte(issue580FakeLVS), 0o700))
			for _, tool := range []string{"e2fsck", "resize2fs", "lvresize"} {
				require.NoError(t, os.WriteFile(filepath.Join(f.dir, tool), []byte(issue580FakeTool), 0o700))
			}

			previousSizes, previousVersion := maps.Clone(lvmExtentSize), lvmVersion
			lvmExtentSize, lvmVersion = map[string]int64{"pool": 4 << 20}, "2.03.31"
			t.Cleanup(func() { lvmExtentSize, lvmVersion = previousSizes, previousVersion })

			d := newTestLVM(row.cluster, map[string]string{"lvm.use_thinpool": strconv.FormatBool(row.thin)}, logger.Log)
			vol, _ := testLVMVolume{volType: VolumeTypeContainer, contentType: ContentTypeFS, name: "c1", config: map[string]string{"block.filesystem": "ext4"}}.newVolume(d)
			if row.inUse {
				vol.MountRefCountIncrement()
				t.Cleanup(func() { vol.MountRefCountDecrement() })
			}

			quotaErr := d.SetVolumeQuota(vol, "10GiB", false, nil)

			var tools []string
			content, err := os.ReadFile(filepath.Join(f.dir, "tools"))
			if !os.IsNotExist(err) {
				require.NoError(t, err)
				tools = strings.Fields(string(content))
			}

			require.Equal(t, row.want, tools)
			if row.wantErr == nil {
				require.NoError(t, quotaErr)
			} else {
				require.ErrorIs(t, quotaErr, row.wantErr)
			}
		})
	}
}
