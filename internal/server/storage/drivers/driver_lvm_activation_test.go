package drivers

import (
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/shared/logger"
)

// fakeLVMChange records each lvchange call and fails activations selected by flag files.
const fakeLVMChange = `#!/bin/sh
mode=
prev=
for arg in "$@"; do
	if [ "$prev" = "--activate" ]; then
		mode="$arg"
	fi

	prev="$arg"
done

if [ "$mode" = "sy" ] && [ -e "${INCUS_LVM_TEST_DIR}/fail-sy" ]; then
	echo "fail:$mode $arg" >> "${INCUS_LVM_TEST_DIR}/requests"
	echo "failed to find logical volume: injected restore failure" >&2
	exit 5
fi

if [ "$mode" = "ey" ] && [ -e "${INCUS_LVM_TEST_DIR}/fail-ey" ]; then
	echo "fail:$mode $arg" >> "${INCUS_LVM_TEST_DIR}/requests"
	echo "failed to find logical volume: injected exclusive activation failure" >&2
	exit 5
fi

echo "$mode $arg" >> "${INCUS_LVM_TEST_DIR}/requests"
`

// fakeLVMDisplay reports a logical volume as inactive, or as an existing block device while the active file exists.
const fakeLVMDisplay = `#!/bin/sh
for arg in "$@"; do
	lv="$arg"
done

if [ -e "${INCUS_LVM_TEST_DIR}/active" ]; then
	echo "  $lv:vg:3:1:1:1:0:-1:0:0:-1:@DEVNUM@"
else
	echo "  $lv:vg:3:1:-1:0:0:-1:0:0:-1:-1:-1"
fi
`

// fakeLVM is the only PATH entry, holding the fake lvchange and lvdisplay commands and their state files.
type fakeLVM struct {
	dir string
}

// newFakeLVM installs the fake LVM commands; devNum is the major:minor an active logical volume resolves to.
func newFakeLVM(t *testing.T, devNum string) *fakeLVM {
	t.Helper()

	dir := t.TempDir()
	scripts := map[string]string{
		"lvchange":  fakeLVMChange,
		"lvdisplay": strings.ReplaceAll(fakeLVMDisplay, "@DEVNUM@", devNum),
	}

	for name, script := range scripts {
		err := os.WriteFile(filepath.Join(dir, name), []byte(script), 0o755)
		require.NoError(t, err)
	}

	t.Setenv("INCUS_LVM_TEST_DIR", dir)
	t.Setenv("PATH", dir)

	return &fakeLVM{dir: dir}
}

// setFlag creates one of the flag files the fake commands check.
func (f *fakeLVM) setFlag(t *testing.T, name string) {
	t.Helper()

	err := os.WriteFile(filepath.Join(f.dir, name), nil, 0o644)
	require.NoError(t, err)
}

// requests returns the recorded lvchange calls as "<mode> <logical volume>".
func (f *fakeLVM) requests(t *testing.T) []string {
	t.Helper()

	content, err := os.ReadFile(filepath.Join(f.dir, "requests"))
	if os.IsNotExist(err) {
		return nil
	}

	require.NoError(t, err)

	return strings.Split(strings.TrimSpace(string(content)), "\n")
}

// lvmRequests builds the expected lvchange calls for one logical volume.
func lvmRequests(lvPath string, modes ...string) []string {
	var requests []string
	for _, mode := range modes {
		requests = append(requests, mode+" "+lvPath)
	}

	return requests
}

// logEntry is a message recorded by recordingLogger.
type logEntry struct {
	msg string
	ctx logger.Ctx
}

// recordingLogger records warnings and passes everything else to the default logger.
type recordingLogger struct {
	logger.Logger

	warnings []logEntry
}

// Warn records a warning.
func (l *recordingLogger) Warn(msg string, args ...logger.Ctx) {
	ctx := logger.Ctx{}
	for _, arg := range args {
		maps.Copy(ctx, arg)
	}

	l.warnings = append(l.warnings, logEntry{msg: msg, ctx: ctx})
}

// AddContext returns the same logger, so that warnings logged with extra context are recorded too.
func (l *recordingLogger) AddContext(logger.Ctx) logger.Logger {
	return l
}

// newTestLVM returns an LVM driver for volume group "vg" that runs no command at load time.
func newTestLVM(clustered bool, poolConfig map[string]string, log logger.Logger) *lvm {
	config := map[string]string{"lvm.vg_name": "vg"}
	maps.Copy(config, poolConfig)

	d := &lvm{clustered: clustered}
	d.init(nil, "pool", config, log, nil, nil)

	return d
}

// testLVMVolume describes a volume for the LVM activation tests.
type testLVMVolume struct {
	volType     VolumeType
	contentType ContentType
	name        string
	config      map[string]string
}

// newVolume returns the volume and the path of its logical volume.
func (v testLVMVolume) newVolume(d *lvm) (Volume, string) {
	config := map[string]string{}
	maps.Copy(config, v.config)

	vol := NewVolume(d, d.name, v.volType, v.contentType, v.name, config, d.config)

	return vol, d.lvmPath(d.config["lvm.vg_name"], vol.volType, vol.contentType, vol.name)
}

// TestLVMExclusiveActivationLifecycle checks that releasing an exclusive lock restores each volume's activation mode.
func TestLVMExclusiveActivationLifecycle(t *testing.T) {
	tests := []struct {
		name         string
		clustered    bool
		poolConfig   map[string]string
		vol          testLVMVolume
		activateOnly bool
		want         []string // Modes requested by activation, the exclusive lock and its release.
	}{
		{name: "raw_custom", clustered: true, poolConfig: map[string]string{"volume.block.type": BlockVolumeTypeQcow2}, vol: testLVMVolume{VolumeTypeCustom, ContentTypeBlock, "vol", map[string]string{"block.type": BlockVolumeTypeRaw}}, want: []string{"sy", "ey", "sy"}},
		{name: "qcow2_custom", clustered: true, vol: testLVMVolume{VolumeTypeCustom, ContentTypeBlock, "vol", map[string]string{"block.type": BlockVolumeTypeQcow2}}, want: []string{"sy", "ey", "sy"}},
		{name: "legacy_custom_no_type", clustered: true, vol: testLVMVolume{VolumeTypeCustom, ContentTypeBlock, "vol", nil}, want: []string{"sy", "ey", "sy"}},
		{name: "dependent_raw_custom", clustered: true, vol: testLVMVolume{VolumeTypeCustom, ContentTypeBlock, "vol", map[string]string{"block.type": BlockVolumeTypeRaw, "dependent": "true"}}, want: []string{"ey", "ey"}},
		{name: "vm_block", clustered: true, vol: testLVMVolume{VolumeTypeVM, ContentTypeBlock, "vm", map[string]string{"block.type": BlockVolumeTypeRaw}}, want: []string{"ey", "ey"}},
		{name: "vm_config", clustered: true, vol: testLVMVolume{VolumeTypeVM, ContentTypeFS, "vm", nil}, want: []string{"ey", "ey"}},
		{name: "custom_filesystem", clustered: true, vol: testLVMVolume{VolumeTypeCustom, ContentTypeFS, "vol", nil}, want: []string{"ey", "ey"}},
		{name: "container_filesystem", clustered: true, vol: testLVMVolume{VolumeTypeContainer, ContentTypeFS, "ct", nil}, want: []string{"ey", "ey"}},
		{name: "vm_qcow2_snapshot", clustered: true, vol: testLVMVolume{VolumeTypeVM, ContentTypeBlock, "vm/snap0", map[string]string{"block.type": BlockVolumeTypeQcow2}}, want: []string{"sy", "ey", "sy"}},
		{name: "dependent_custom_qcow2_snapshot", clustered: true, vol: testLVMVolume{VolumeTypeCustom, ContentTypeBlock, "vol/snap0", map[string]string{"block.type": BlockVolumeTypeQcow2, "dependent": "true"}}, want: []string{"sy", "ey", "sy"}},
		{name: "local_raw_custom", clustered: false, vol: testLVMVolume{VolumeTypeCustom, ContentTypeBlock, "vol", map[string]string{"block.type": BlockVolumeTypeRaw}}, want: []string{"y"}},
		{name: "custom_iso_activation", clustered: true, vol: testLVMVolume{VolumeTypeCustom, ContentTypeISO, "iso", nil}, activateOnly: true, want: []string{"sy"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newFakeLVM(t, "-1:-1")
			d := newTestLVM(tt.clustered, tt.poolConfig, logger.Log)
			vol, lvPath := tt.vol.newVolume(d)

			activated, err := d.activateVolume(vol)
			require.NoError(t, err)
			require.True(t, activated)

			if !tt.activateOnly {
				release, err := d.acquireExclusive(vol)
				require.NoError(t, err)
				release()
			}

			require.Equal(t, lvmRequests(lvPath, tt.want...), f.requests(t))
		})
	}
}

// TestLVMRestoreActivation checks the lock modes restoreActivation leaves after a rename under an exclusive lock.
func TestLVMRestoreActivation(t *testing.T) {
	tests := []struct {
		name      string
		vol       testLVMVolume
		wasActive bool
		want      []string // Modes requested by the exclusive lock and the restore.
	}{
		{name: "active_vm_config_snapshot", vol: testLVMVolume{VolumeTypeVM, ContentTypeFS, "vm/snap0", nil}, wasActive: true, want: []string{"ey", "sy"}},
		{name: "inactive_vm_config_snapshot", vol: testLVMVolume{VolumeTypeVM, ContentTypeFS, "vm/snap0", nil}, wasActive: false, want: []string{"ey", "n"}},
		{name: "active_custom_filesystem_snapshot", vol: testLVMVolume{VolumeTypeCustom, ContentTypeFS, "vol/snap0", nil}, wasActive: true, want: []string{"ey"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newFakeLVM(t, "-1:-1")
			d := newTestLVM(true, nil, logger.Log)
			vol, lvPath := tt.vol.newVolume(d)

			_, err := d.acquireExclusive(vol)
			require.NoError(t, err)

			d.restoreActivation(vol, tt.wasActive)

			require.Equal(t, lvmRequests(lvPath, tt.want...), f.requests(t))
		})
	}
}

// TestLVMReleaseExclusiveFailure checks that a failed return to shared mode is logged, not silently dropped.
func TestLVMReleaseExclusiveFailure(t *testing.T) {
	f := newFakeLVM(t, "-1:-1")
	recorder := &recordingLogger{Logger: logger.Log}
	d := newTestLVM(true, nil, recorder)
	vol, lvPath := testLVMVolume{VolumeTypeCustom, ContentTypeBlock, "vol", map[string]string{"block.type": BlockVolumeTypeQcow2}}.newVolume(d)

	activated, err := d.activateVolume(vol)
	require.NoError(t, err)
	require.True(t, activated)

	release, err := d.acquireExclusive(vol)
	require.NoError(t, err)

	f.setFlag(t, "fail-sy")
	release()

	require.Equal(t, lvmRequests(lvPath, "sy", "ey", "fail:sy"), f.requests(t))
	require.Len(t, recorder.warnings, 1)
	require.Equal(t, "Failed to restore shared activation of LVM logical volume", recorder.warnings[0].msg)
	require.Equal(t, "vol", recorder.warnings[0].ctx["volName"])
	require.Equal(t, lvPath, recorder.warnings[0].ctx["dev"])
	require.Contains(t, fmt.Sprint(recorder.warnings[0].ctx["err"]), "injected restore failure")
}

// TestLVMGrowLockRestoresActivation checks the exclusive lock of an online grow, taken through acquireExclusiveIfActive.
func TestLVMGrowLockRestoresActivation(t *testing.T) {
	// The fake lvdisplay needs a real block device number for an active volume, the driver only resolves its path.
	entries, err := os.ReadDir("/sys/dev/block")
	if err != nil || len(entries) == 0 {
		t.Skip("No block device in /sys/dev/block to stand in for an active logical volume")
	}

	devNum := entries[0].Name()

	tests := []struct {
		name   string
		vol    testLVMVolume
		active bool
		want   []string // Modes requested by activation, the exclusive lock and its release.
	}{
		{name: "raw_custom", vol: testLVMVolume{VolumeTypeCustom, ContentTypeBlock, "vol", map[string]string{"block.type": BlockVolumeTypeRaw}}, active: true, want: []string{"sy", "ey", "sy"}},
		{name: "qcow2_custom", vol: testLVMVolume{VolumeTypeCustom, ContentTypeBlock, "vol", map[string]string{"block.type": BlockVolumeTypeQcow2}}, active: true, want: []string{"sy", "ey", "sy"}},
		{name: "dependent_raw_custom", vol: testLVMVolume{VolumeTypeCustom, ContentTypeBlock, "vol", map[string]string{"block.type": BlockVolumeTypeRaw, "dependent": "true"}}, active: true, want: []string{"ey", "ey"}},
		{name: "inactive_raw_custom", vol: testLVMVolume{VolumeTypeCustom, ContentTypeBlock, "vol", map[string]string{"block.type": BlockVolumeTypeRaw}}, active: false, want: nil},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newFakeLVM(t, devNum)
			d := newTestLVM(true, nil, logger.Log)
			vol, lvPath := tt.vol.newVolume(d)

			if tt.active {
				activated, err := d.activateVolume(vol)
				require.NoError(t, err)
				require.True(t, activated)

				f.setFlag(t, "active")
			}

			release, err := d.acquireExclusiveIfActive(vol)
			require.NoError(t, err)
			release()

			require.Equal(t, lvmRequests(lvPath, tt.want...), f.requests(t))
		})
	}
}
