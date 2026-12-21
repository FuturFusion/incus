package drivers

import (
	"maps"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/shared/logger"
)

// Empty marker files represent absent LVs so the fake commands need only shell builtins.
const fakeLVMQcow2Cleanup = `#!/bin/sh
state="$INCUS_LVM_TEST_DIR"
mode=
field=
binary=
previous=
last=
for arg in "$@"; do
	case "$previous" in
		--activate) mode="$arg" ;;
		-o) field="$arg" ;;
	esac
	case "$arg" in
		--binary) binary=1 ;;
	esac
	previous="$arg"
	last="$arg"
done

missing() {
	printf 'Failed to find logical volume "%s"\n' "$1" >&2
	exit 5
}

file="$state/lv-${last#*/}"
case "${0##*/}" in
	lvdisplay)
		# Report all LVs, including missing ones, as inactive to avoid host devices and retry delays.
		printf '%s:vg:3:1:-1:0:0:-1:0:0:-1:-1:-1\n' "$last"
		;;
	lvchange)
		printf '%s %s\n' "$mode" "$last" >> "$state/requests"
		[ -s "$file" ] || missing "$last"
		if [ -e "$state/fail-lock" ] && [ "$last" = "$INCUS_LVM_TEST_SNAPSHOT" ] && [ "$mode" = "ey" ]; then
			printf 'Injected lock failure, already exists elsewhere\n' >&2
			exit 5
		fi
		;;
	lvs)
		case "$field" in
			lv_device_open)
				[ "$binary" = 1 ] || exit 1
				printf '%s\n' "$last" >> "$state/probes"
				[ -s "$file" ] || missing "$last"
				if [ -e "$state/fail-probe" ]; then
					printf 'Injected open-state probe failure\n' >&2
					exit 5
				fi
				IFS= read -r value < "$state/open"
				printf '%s\n' "$value"
				;;
			lv_name)
				case "$last" in
					*/*)
						[ -s "$file" ] || missing "$last"
						printf '%s\n' "${last#*/}"
						;;
					*)
						for candidate in "$state"/lv-*; do
							[ -s "$candidate" ] || continue
							printf '%s\n' "${candidate##*/lv-}"
						done
						;;
				esac
				;;
			*) exit 1 ;;
		esac
		;;
	lvrename)
		source="$state/lv-${1#*/}"
		target="$state/lv-${2#*/}"
		[ -s "$source" ] || missing "$1"
		if [ -s "$target" ]; then
			printf 'Logical volume "%s" already exists\n' "$2" >&2
			exit 5
		fi
		if [ -e "$state/fail-aside" ] && [ "$2" = "$INCUS_LVM_TEST_TEMPORARY" ]; then
			printf 'Logical volume "%s" already exists (injected aside failure)\n' "$2" >&2
			exit 5
		fi
		if [ -e "$state/fail-replace" ] && [ "$1" = "$INCUS_LVM_TEST_SNAPSHOT" ]; then
			printf 'Logical volume "%s" already exists (injected replacement failure)\n' "$2" >&2
			exit 5
		fi
		if [ -e "$state/fail-putback" ] && [ "$1" = "$INCUS_LVM_TEST_TEMPORARY" ]; then
			printf 'Logical volume "%s" already exists (injected put-back failure)\n' "$2" >&2
			exit 5
		fi
		IFS= read -r marker < "$source"
		printf '%s\n' "$marker" > "$target"
		: > "$source"
		;;
	lvremove)
		if [ -e "$state/fail-remove" ]; then
			printf 'Injected removal failure for "%s"\n' "$last" >&2
			exit 5
		fi
		[ -s "$file" ] || missing "$last"
		: > "$file"
		;;
	*) exit 1 ;;
esac
`

// qcow2CleanupLogger records errors as well as warnings.
type qcow2CleanupLogger struct {
	*recordingLogger

	errors []logEntry
}

// Error records recovery failures.
func (l *qcow2CleanupLogger) Error(msg string, args ...logger.Ctx) {
	ctx := logger.Ctx{}
	for _, arg := range args {
		maps.Copy(ctx, arg)
	}

	l.errors = append(l.errors, logEntry{msg: msg, ctx: ctx})
}

// TestLVMQcow2DeletionCleanup checks that a merged qcow2 snapshot replaces its child without losing the child on a failure.
func TestLVMQcow2DeletionCleanup(t *testing.T) {
	// Marker and mode arrays are ordered snapshot, child, temporary.
	tests := []struct {
		name              string
		volType           VolumeType
		snapshotChild     bool
		flags             []string
		openState         string
		existingTemporary bool
		longName          bool
		missingSnapshot   bool
		checkListings     bool
		wantErr           bool
		wantMarkers       [3]string
		wantModes         [3][]string
		wantWarning       string
		wantStage         string
		wantLogError      bool
		wantProbe         bool
		wantProbeErr      bool
	}{
		{
			name:        "head_child",
			wantMarkers: [3]string{"", "merged", ""},
			wantModes:   [3][]string{{"ey"}, {"ey", "ey"}, nil},
		},
		{
			name:          "snapshot_child",
			snapshotChild: true,
			wantMarkers:   [3]string{"", "merged", ""},
			wantModes:     [3][]string{{"ey"}, {"sy", "ey", "sy"}, nil},
		},
		{
			name:        "custom_head_child",
			volType:     VolumeTypeCustom,
			wantMarkers: [3]string{"", "merged", ""},
			wantModes:   [3][]string{{"ey"}, {"sy", "ey", "sy"}, nil},
		},
		{
			name:          "rename_refused_snapshot_child",
			snapshotChild: true,
			flags:         []string{"fail-replace"},
			wantErr:       true,
			wantMarkers:   [3]string{"merged", "child", ""},
			wantModes:     [3][]string{{"ey", "sy"}, {"sy", "ey", "sy"}, nil},
			wantWarning:   "Put back qcow2 child LVM logical volume after failed rename",
		},
		{
			name:        "rename_refused_head_closed",
			flags:       []string{"fail-replace"},
			wantErr:     true,
			wantMarkers: [3]string{"merged", "child", ""},
			wantModes:   [3][]string{{"ey", "sy"}, {"ey", "ey"}, nil},
			wantWarning: "Put back qcow2 child LVM logical volume after failed rename",
			wantProbe:   true,
		},
		{
			name:         "rename_refused_head_open",
			flags:        []string{"fail-replace"},
			openState:    "1",
			wantErr:      true,
			wantMarkers:  [3]string{"merged", "", "child"},
			wantModes:    [3][]string{{"ey", "sy"}, {"ey", "ey"}, {"n"}},
			wantLogError: true,
			wantProbe:    true,
		},
		{
			name:         "probe_failure",
			flags:        []string{"fail-replace", "fail-probe"},
			wantErr:      true,
			wantMarkers:  [3]string{"merged", "", "child"},
			wantModes:    [3][]string{{"ey", "sy"}, {"ey", "ey"}, {"n"}},
			wantLogError: true,
			wantProbe:    true,
			wantProbeErr: true,
		},
		{
			name:         "unexpected_probe_result",
			flags:        []string{"fail-replace"},
			openState:    "unknown",
			wantErr:      true,
			wantMarkers:  [3]string{"merged", "", "child"},
			wantModes:    [3][]string{{"ey", "sy"}, {"ey", "ey"}, {"n"}},
			wantLogError: true,
			wantProbe:    true,
			wantProbeErr: true,
		},
		{
			name:         "rename_refused_head_inactive",
			flags:        []string{"fail-replace"},
			openState:    "-1",
			wantErr:      true,
			wantMarkers:  [3]string{"merged", "", "child"},
			wantModes:    [3][]string{{"ey", "sy"}, {"ey", "ey"}, {"n"}},
			wantLogError: true,
			wantProbe:    true,
			wantProbeErr: true,
		},
		{
			name:          "remove_refused",
			volType:       VolumeTypeCustom,
			flags:         []string{"fail-remove"},
			checkListings: true,
			wantMarkers:   [3]string{"", "merged", "child"},
			wantModes:     [3][]string{{"ey"}, {"sy", "ey", "sy"}, {"n"}},
			wantWarning:   "Failed removing replaced LVM logical volume",
		},
		{
			name:        "aside_refused",
			flags:       []string{"fail-aside"},
			wantErr:     true,
			wantMarkers: [3]string{"merged", "child", ""},
			wantModes:   [3][]string{{"ey", "sy"}, {"ey", "ey"}, nil},
			wantWarning: "Failed qcow2 snapshot cleanup",
			wantStage:   "move child aside",
		},
		{
			name:              "temporary_exists",
			existingTemporary: true,
			wantMarkers:       [3]string{"", "merged", ""},
			wantModes:         [3][]string{{"ey"}, {"ey", "ey"}, nil},
			wantWarning:       "Removed leftover replaced LVM logical volume",
		},
		{
			name:              "temporary_remove_refused",
			existingTemporary: true,
			flags:             []string{"fail-remove"},
			wantErr:           true,
			wantMarkers:       [3]string{"merged", "child", "existing"},
			wantModes:         [3][]string{{"ey", "sy"}, {"ey", "ey"}, nil},
			wantWarning:       "Failed qcow2 snapshot cleanup",
			wantStage:         "move child aside",
		},
		{
			name:        "long_name",
			longName:    true,
			wantMarkers: [3]string{"", "merged", ""},
			wantModes:   [3][]string{{"ey"}, {"ey", "ey"}, nil},
		},
		{
			name:            "snapshot_missing",
			missingSnapshot: true,
			wantErr:         true,
			wantMarkers:     [3]string{"", "child", ""},
			wantModes:       [3][]string{{"ey"}, {"ey"}, nil},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()
			for _, command := range []string{"lvchange", "lvdisplay", "lvs", "lvrename", "lvremove"} {
				err := os.WriteFile(filepath.Join(dir, command), []byte(fakeLVMQcow2Cleanup), 0o755)
				require.NoError(t, err)
			}

			t.Setenv("INCUS_LVM_TEST_DIR", dir)
			t.Setenv("PATH", dir)

			recorder := &qcow2CleanupLogger{recordingLogger: &recordingLogger{Logger: logger.Log}}
			d := newTestLVM(true, nil, recorder)
			volType := tt.volType
			if volType == "" {
				volType = VolumeTypeVM
			}

			headName := "vol"
			if tt.longName {
				// The child's device-mapper name is within nine bytes of the limit, so a longer temporary name wouldn't fit.
				headName = strings.Repeat("v", 92)
			}

			childName := headName
			if tt.snapshotChild {
				childName += "/snap1"
			}

			config := map[string]string{"block.type": BlockVolumeTypeQcow2}
			snapSpec := testLVMVolume{volType: volType, contentType: ContentTypeBlock, name: headName + "/snap0", config: config}
			childSpec := testLVMVolume{volType: volType, contentType: ContentTypeBlock, name: childName, config: config}
			snapVol, snapPath := snapSpec.newVolume(d)
			childVol, childPath := childSpec.newVolume(d)
			tmpPath := "vg/" + strings.Replace(strings.TrimPrefix(childPath, "vg/"), "_", ".", 1)
			t.Setenv("INCUS_LVM_TEST_SNAPSHOT", snapPath)
			t.Setenv("INCUS_LVM_TEST_TEMPORARY", tmpPath)

			writeLV := func(lvPath string, marker string) {
				t.Helper()

				err := os.WriteFile(filepath.Join(dir, "lv-"+strings.TrimPrefix(lvPath, "vg/")), []byte(marker+"\n"), 0o600)
				require.NoError(t, err)
			}

			if !tt.missingSnapshot {
				writeLV(snapPath, "merged")
			}

			writeLV(childPath, "child")
			if tt.existingTemporary {
				writeLV(tmpPath, "existing")
			}

			for _, flag := range tt.flags {
				err := os.WriteFile(filepath.Join(dir, flag), nil, 0o600)
				require.NoError(t, err)
			}

			openState := tt.openState
			if openState == "" {
				openState = "0"
			}

			err := os.WriteFile(filepath.Join(dir, "open"), []byte(openState+"\n"), 0o600)
			require.NoError(t, err)

			err = d.Qcow2DeletionCleanup(snapVol, childName)
			if tt.wantErr {
				require.Error(t, err)

				if tt.existingTemporary {
					require.Contains(t, err.Error(), "Failed removing leftover LVM logical volume")
				}
			} else {
				require.NoError(t, err)
			}

			requestData, err := os.ReadFile(filepath.Join(dir, "requests"))
			require.NoError(t, err)
			requests := strings.Split(strings.TrimSpace(string(requestData)), "\n")
			requestCount := 0
			for i, lvPath := range [3]string{snapPath, childPath, tmpPath} {
				marker, err := os.ReadFile(filepath.Join(dir, "lv-"+strings.TrimPrefix(lvPath, "vg/")))
				if os.IsNotExist(err) {
					marker = nil
				} else {
					require.NoError(t, err)
				}

				require.Equal(t, tt.wantMarkers[i], strings.TrimSpace(string(marker)), lvPath)

				var actual []string
				for _, request := range requests {
					if strings.HasSuffix(request, " "+lvPath) {
						actual = append(actual, request)
					}
				}

				require.Equal(t, lvmRequests(lvPath, tt.wantModes[i]...), actual, lvPath)
				requestCount += len(tt.wantModes[i])
			}

			require.Len(t, requests, requestCount)
			if tt.wantWarning == "" {
				require.Empty(t, recorder.warnings)
			} else {
				require.Len(t, recorder.warnings, 1)
				entry := recorder.warnings[0]
				require.Contains(t, entry.msg, tt.wantWarning)
				if tt.wantWarning != "Removed leftover replaced LVM logical volume" {
					require.NotNil(t, entry.ctx["err"])
				}

				if tt.wantStage != "" {
					require.Equal(t, tt.wantStage, entry.ctx["stage"])
					require.Equal(t, snapPath, entry.ctx["snapshot"])
					require.Equal(t, childPath, entry.ctx["child"])
				}

				if tt.checkListings {
					require.Equal(t, tmpPath, entry.ctx["dev"])
				}
			}

			if tt.wantLogError {
				require.Len(t, recorder.errors, 1)
				entry := recorder.errors[0]
				require.Contains(t, entry.msg, "rename the snapshot to the child")
				require.Contains(t, entry.msg, "remove the replaced volume")
				require.Contains(t, entry.msg, "retry the snapshot deletion")
				require.Equal(t, snapPath, entry.ctx["snapshot"])
				require.Equal(t, childPath, entry.ctx["child"])
				require.Equal(t, tmpPath, entry.ctx["replaced"])
				loggedErr, ok := entry.ctx["err"].(error)
				require.True(t, ok)
				require.Contains(t, loggedErr.Error(), "Failed renaming LVM logical volume")
				require.Nil(t, entry.ctx["putBackErr"])
				if tt.wantProbeErr {
					require.NotNil(t, entry.ctx["openErr"])
				} else {
					require.Nil(t, entry.ctx["openErr"])
				}
			} else {
				require.Empty(t, recorder.errors)
			}

			probes, err := os.ReadFile(filepath.Join(dir, "probes"))
			if tt.wantProbe {
				require.NoError(t, err)
				require.Equal(t, snapPath+"\n", string(probes))
			} else {
				require.True(t, os.IsNotExist(err))
			}

			if tt.checkListings {
				snapshots, err := d.VolumeSnapshots(childVol, nil)
				require.NoError(t, err)
				require.Empty(t, snapshots)

				// The listing parser is shared; disable clustered probing of real block devices.
				listingDriver := newTestLVM(false, nil, logger.Log)
				volumes, err := listingDriver.ListVolumes()
				require.NoError(t, err)
				require.Len(t, volumes, 1)
				require.Equal(t, childName, volumes[0].Name())
				require.Equal(t, VolumeTypeCustom, volumes[0].Type())
				require.Equal(t, ContentTypeBlock, volumes[0].ContentType())
			}
		})
	}
}
