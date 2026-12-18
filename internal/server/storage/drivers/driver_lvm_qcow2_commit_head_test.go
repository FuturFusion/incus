package drivers

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/shared/logger"
)

// TestLVMQcow2CommitHead checks that the head's name never refers to the image a live commit leaves behind.
func TestLVMQcow2CommitHead(t *testing.T) {
	errCommit := errors.New("commit refused")

	// Marker and mode arrays are ordered snapshot, head, temporary.
	tests := []struct {
		name              string
		volType           VolumeType
		flags             []string
		existingTemporary bool
		commitErr         error
		wantErr           string
		wantCommits       []string
		wantMarkers       [3]string
		wantModes         [3][]string
		wantWarning       string
		wantStage         string
		wantLogError      string
	}{
		{
			name:        "success",
			wantCommits: []string{"head= temporary=head"},
			wantMarkers: [3]string{"", "snapshot", ""},
			wantModes:   [3][]string{{"ey"}, {"ey", "ey"}, nil},
		},
		{
			name:        "custom_head",
			volType:     VolumeTypeCustom,
			wantCommits: []string{"head= temporary=head"},
			wantMarkers: [3]string{"", "snapshot", ""},
			wantModes:   [3][]string{{"ey"}, {"sy", "ey", "sy"}, nil},
		},
		{
			name:        "lock_refused",
			flags:       []string{"fail-lock"},
			wantErr:     "Injected lock failure",
			wantMarkers: [3]string{"snapshot", "head", ""},
			wantModes:   [3][]string{{"ey"}, {"ey"}, nil},
			wantWarning: "Failed qcow2 live commit",
			wantStage:   "lock snapshot",
		},
		{
			name:        "aside_refused",
			flags:       []string{"fail-aside"},
			wantErr:     "injected aside failure",
			wantMarkers: [3]string{"snapshot", "head", ""},
			wantModes:   [3][]string{{"ey", "sy"}, {"ey", "ey"}, nil},
			wantWarning: "Failed qcow2 live commit",
			wantStage:   "move head aside",
		},
		{
			name:              "leftover_temporary",
			existingTemporary: true,
			wantCommits:       []string{"head= temporary=head"},
			wantMarkers:       [3]string{"", "snapshot", ""},
			wantModes:         [3][]string{{"ey"}, {"ey", "ey"}, nil},
			wantWarning:       "Removed leftover replaced LVM logical volume",
		},
		{
			name:              "leftover_remove_refused",
			existingTemporary: true,
			flags:             []string{"fail-remove"},
			wantErr:           "Failed removing leftover LVM logical volume",
			wantMarkers:       [3]string{"snapshot", "head", "leftover"},
			wantModes:         [3][]string{{"ey", "sy"}, {"ey", "ey"}, nil},
			wantWarning:       "Failed qcow2 live commit",
			wantStage:         "move head aside",
		},
		{
			name:        "commit_refused",
			commitErr:   errCommit,
			wantErr:     errCommit.Error(),
			wantCommits: []string{"head= temporary=head"},
			wantMarkers: [3]string{"snapshot", "head", ""},
			wantModes:   [3][]string{{"ey", "sy"}, {"ey", "ey"}, nil},
		},
		{
			name:         "put_back_refused",
			commitErr:    errCommit,
			flags:        []string{"fail-putback"},
			wantErr:      errCommit.Error(),
			wantCommits:  []string{"head= temporary=head"},
			wantMarkers:  [3]string{"snapshot", "", "head"},
			wantModes:    [3][]string{{"ey", "sy"}, {"ey", "ey"}, nil},
			wantLogError: "rename the replaced volume to the head",
		},
		{
			name:         "rename_refused",
			flags:        []string{"fail-replace"},
			wantErr:      "injected replacement failure",
			wantCommits:  []string{"head= temporary=head"},
			wantMarkers:  [3]string{"snapshot", "", "head"},
			wantModes:    [3][]string{{"ey", "sy"}, {"ey", "ey"}, {"n"}},
			wantLogError: "rename the snapshot to the head, remove the replaced volume and retry the snapshot deletion",
		},
		{
			name:        "remove_refused",
			flags:       []string{"fail-remove"},
			wantCommits: []string{"head= temporary=head"},
			wantMarkers: [3]string{"", "snapshot", "head"},
			wantModes:   [3][]string{{"ey"}, {"ey", "ey"}, {"n"}},
			wantWarning: "Failed removing replaced LVM logical volume",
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

			config := map[string]string{"block.type": BlockVolumeTypeQcow2}
			snapVol, snapPath := testLVMVolume{volType: volType, contentType: ContentTypeBlock, name: "vol/snap0", config: config}.newVolume(d)
			_, headPath := testLVMVolume{volType: volType, contentType: ContentTypeBlock, name: "vol", config: config}.newVolume(d)
			tmpPath := "vg/" + strings.Replace(strings.TrimPrefix(headPath, "vg/"), "_", ".", 1)
			t.Setenv("INCUS_LVM_TEST_SNAPSHOT", snapPath)
			t.Setenv("INCUS_LVM_TEST_TEMPORARY", tmpPath)

			marker := func(lvPath string) string {
				content, err := os.ReadFile(filepath.Join(dir, "lv-"+strings.TrimPrefix(lvPath, "vg/")))
				if os.IsNotExist(err) {
					return ""
				}

				require.NoError(t, err)

				return strings.TrimSpace(string(content))
			}

			writeLV := func(lvPath string, value string) {
				err := os.WriteFile(filepath.Join(dir, "lv-"+strings.TrimPrefix(lvPath, "vg/")), []byte(value+"\n"), 0o600)
				require.NoError(t, err)
			}

			writeLV(snapPath, "snapshot")
			writeLV(headPath, "head")
			if tt.existingTemporary {
				writeLV(tmpPath, "leftover")
			}

			for _, flag := range tt.flags {
				err := os.WriteFile(filepath.Join(dir, flag), nil, 0o600)
				require.NoError(t, err)
			}

			var commits []string
			err := d.Qcow2CommitHead(snapVol, "vol", func() error {
				commits = append(commits, fmt.Sprintf("head=%s temporary=%s", marker(headPath), marker(tmpPath)))
				return tt.commitErr
			})
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
			} else {
				require.NoError(t, err)
			}

			require.Equal(t, tt.wantCommits, commits)

			requestData, err := os.ReadFile(filepath.Join(dir, "requests"))
			require.NoError(t, err)
			requests := strings.Split(strings.TrimSpace(string(requestData)), "\n")
			requestCount := 0
			for i, lvPath := range [3]string{snapPath, headPath, tmpPath} {
				require.Equal(t, tt.wantMarkers[i], marker(lvPath), lvPath)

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
				require.NotNil(t, entry.ctx["err"])
				if tt.wantStage != "" {
					require.Equal(t, tt.wantStage, entry.ctx["stage"])
					require.Equal(t, snapPath, entry.ctx["snapshot"])
					require.Equal(t, headPath, entry.ctx["head"])
				}
			}

			if tt.wantLogError == "" {
				require.Empty(t, recorder.errors)
			} else {
				require.Len(t, recorder.errors, 1)
				entry := recorder.errors[0]
				require.Contains(t, entry.msg, tt.wantLogError)
				require.Equal(t, headPath, entry.ctx["head"])
				require.Equal(t, tmpPath, entry.ctx["replaced"])
				require.NotNil(t, entry.ctx["err"])
			}
		})
	}
}
