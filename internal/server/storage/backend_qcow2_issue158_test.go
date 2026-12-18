//go:build linux && cgo && !agent

package storage

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/storage/drivers"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/logger"
)

// issue158FakeQemuImg answers "info" from JSON fixtures, traces every other call and fails the one equal to ISSUE158_FAIL.
const issue158FakeQemuImg = `#!/bin/sh
for last; do :; done
if [ "$1" = "info" ]; then
	IFS= read -r info < "$QCOW2_TEST_DIR/${last##*/}.info" || exit 1
	printf '%s\n' "$info"
	exit 0
fi

echo "$*" >> "$QCOW2_TEST_DIR/trace"
if [ "$*" = "$ISSUE158_FAIL" ]; then
	exit 1
fi
`

// issue158ChainDriver models lvmcluster's LV renames on the fixture's image files.
type issue158ChainDriver struct {
	*qcow2ChainDriver
}

// CreateVolumeSnapshot gives the volume's image to the snapshot and the volume a new, empty one.
func (d *issue158ChainDriver) CreateVolumeSnapshot(snapVol drivers.Volume, op *operations.Operation) error {
	d.trace("create " + snapVol.Name())

	parentName, snapName, _ := api.GetParentAndSnapshotName(snapVol.Name())
	parentPath := filepath.Join(d.dir, parentName)
	snapPath := d.imagePath(snapVol)

	err := os.Rename(parentPath+".info", snapPath+".info")
	if err != nil {
		return err
	}

	err = os.WriteFile(parentPath+".info", []byte("{}\n"), 0o600)
	if err != nil {
		return err
	}

	err = os.WriteFile(snapPath, nil, 0o600)
	if err != nil {
		return err
	}

	d.snapshots = append(d.snapshots, snapName)

	return nil
}

// Qcow2DeletionCleanup traces the call and gives the snapshot's image the child's name.
func (d *issue158ChainDriver) Qcow2DeletionCleanup(vol drivers.Volume, childName string) error {
	err := d.qcow2ChainDriver.Qcow2DeletionCleanup(vol, childName)
	if err != nil {
		return err
	}

	return os.Rename(d.imagePath(vol)+".info", filepath.Join(d.dir, strings.ReplaceAll(childName, "/", "@"))+".info")
}

// issue158Log records the warnings logged through the global logger.
type issue158Log struct {
	logger.Logger

	warnings []string
}

// Warn records the message with the image, the bitmap and whether an error came with it.
func (l *issue158Log) Warn(msg string, args ...logger.Ctx) {
	for _, ctx := range args {
		msg = fmt.Sprintf("%s path=%v bitmap=%v err=%t", msg, ctx["path"], ctx["bitmap"], ctx["err"] != nil)
	}

	l.warnings = append(l.warnings, msg)
}

// issue158Setup returns the qcow2 fixture with the issue's driver, fake qemu-img and warning log.
func issue158Setup(t *testing.T, snapshots []string) (*qcow2Fixture, *issue158Log) {
	t.Helper()

	f := newQcow2Fixture(t, snapshots, nil)
	f.b.driver = &issue158ChainDriver{qcow2ChainDriver: f.d}

	binDir := t.TempDir()
	err := os.WriteFile(filepath.Join(binDir, "qemu-img"), []byte(issue158FakeQemuImg), 0o700)
	require.NoError(t, err)

	t.Setenv("PATH", binDir)

	previous := logger.Log
	captured := &issue158Log{Logger: previous}
	logger.Log = captured
	t.Cleanup(func() { logger.Log = previous })

	return f, captured
}

// issue158WriteInfo writes what qemu-img info reports for an image: its backing image and its bitmaps.
func issue158WriteInfo(t *testing.T, f *qcow2Fixture, image string, backing string, bitmaps []drivers.Bitmap) {
	t.Helper()

	info := map[string]any{"format-specific": map[string]any{"type": "qcow2", "data": map[string]any{"bitmaps": bitmaps}}}
	if backing != "" {
		info["backing-filename"] = filepath.Join(f.d.dir, backing)
	}

	data, err := json.Marshal(info)
	require.NoError(t, err)

	err = os.WriteFile(filepath.Join(f.d.dir, image)+".info", append(data, '\n'), 0o600)
	require.NoError(t, err)
}

// issue158Trace returns the trace with the image paths turned into their names.
func issue158Trace(t *testing.T, f *qcow2Fixture) []string {
	t.Helper()

	content, err := os.ReadFile(filepath.Join(f.d.dir, "trace"))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}

	require.NoError(t, err)

	return strings.Split(strings.TrimSpace(issue158Names(f).Replace(string(content))), "\n")
}

// issue158Names turns the fixture's image paths into short names, longest first.
func issue158Names(f *qcow2Fixture) *strings.Replacer {
	image := func(name string) string { return filepath.Join(f.d.dir, name) }

	return strings.NewReplacer(image("default_vol@snapnew"), "SNAP", image("default_vol@snap0"), "SNAP0", image("default_vol@snap1"), "SNAP1", image("default_vol"), "HEAD")
}

// issue158Paths turns the short image names back into the fixture's paths.
func issue158Paths(f *qcow2Fixture, command string) string {
	image := func(name string) string { return filepath.Join(f.d.dir, name) }

	return strings.NewReplacer("SNAP0", image("default_vol@snap0"), "SNAP1", image("default_vol@snap1"), "SNAP", image("default_vol@snapnew"), "HEAD", image("default_vol")).Replace(command)
}

// TestIssue158OfflineSnapshotMovesBitmaps checks that a snapshot of a volume no instance runs moves its dirty bitmaps to the new head.
func TestIssue158OfflineSnapshotMovesBitmaps(t *testing.T) {
	bitmaps := []drivers.Bitmap{
		{Name: "d", Granularity: 131072, Flags: []string{}},
		{Name: "bad", Granularity: 65536, Flags: []string{"in-use", "auto"}},
		{Name: "b", Granularity: 65536, Flags: []string{"auto"}},
	}

	created := []string{
		"create default_vol/snapnew",
		"create -f qcow2 -o lazy_refcounts=on -b SNAP -F qcow2 HEAD",
	}

	copies := []string{
		"bitmap --add -g 65536 --merge b -b SNAP -F qcow2 -f qcow2 HEAD b",
		"bitmap --add -g 131072 --disable --merge d -b SNAP -F qcow2 -f qcow2 HEAD d",
	}

	removals := []string{
		"bitmap --remove -f qcow2 SNAP b",
		"bitmap --remove -f qcow2 SNAP bad",
		"bitmap --remove -f qcow2 SNAP d",
	}

	tests := []struct {
		name         string
		bitmaps      []drivers.Bitmap
		fail         string
		wantErr      string
		wantTrace    []string
		wantWarnings []string
		wantCreated  bool
	}{
		{
			name:         "move",
			bitmaps:      bitmaps,
			wantTrace:    append(append(append([]string{}, created...), copies...), removals...),
			wantWarnings: []string{"Dropped inconsistent dirty bitmap path=SNAP bitmap=bad err=false"},
			wantCreated:  true,
		},
		{
			name:      "copy-fails",
			bitmaps:   bitmaps,
			fail:      copies[1],
			wantErr:   `Failed copying dirty bitmap "d" from "SNAP" to "HEAD": `,
			wantTrace: append(append(append([]string{}, created...), copies...), "cleanup default_vol/snapnew default_vol"),
		},
		{
			name:         "remove-fails",
			bitmaps:      bitmaps,
			fail:         removals[0],
			wantTrace:    append(append(append([]string{}, created...), copies...), removals...),
			wantWarnings: []string{"Failed removing dirty bitmap from snapshot image path=SNAP bitmap=b err=true", "Dropped inconsistent dirty bitmap path=SNAP bitmap=bad err=false"},
			wantCreated:  true,
		},
		{
			name:        "no-bitmaps",
			wantTrace:   created,
			wantCreated: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f, captured := issue158Setup(t, nil)
			issue158WriteInfo(t, f, "default_vol", "", tc.bitmaps)
			t.Setenv("ISSUE158_FAIL", issue158Paths(f, tc.fail))

			err := f.b.CreateCustomVolumeSnapshot(api.ProjectDefaultName, "vol", "snapnew", time.Time{}, false, nil)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, issue158Paths(f, tc.wantErr))
			} else {
				require.NoError(t, err)
			}

			require.Equal(t, tc.wantTrace, issue158Trace(t, f))
			var warnings []string
			for _, warning := range captured.warnings {
				warnings = append(warnings, issue158Names(f).Replace(warning))
			}

			require.Equal(t, tc.wantWarnings, warnings)

			_, err = VolumeDBGet(f.b, api.ProjectDefaultName, "vol/snapnew", drivers.VolumeTypeCustom)
			if tc.wantCreated {
				require.NoError(t, err)
			} else {
				require.True(t, api.StatusErrorCheck(err, http.StatusNotFound), "%v", err)
			}
		})
	}
}

// TestIssue158OfflineDeletePurgesBaseOnlyBitmaps checks that deleting the newest snapshot of a volume no instance runs doesn't bring back bitmaps the head lacks.
func TestIssue158OfflineDeletePurgesBaseOnlyBitmaps(t *testing.T) {
	b := drivers.Bitmap{Name: "b", Granularity: 65536, Flags: []string{"auto"}}
	old := drivers.Bitmap{Name: "old", Granularity: 65536, Flags: []string{"auto"}}

	tests := []struct {
		name        string
		snapshots   []string
		headBitmaps []drivers.Bitmap
		fail        string
		wantErr     string
		wantTrace   []string
		wantDeleted bool
	}{
		{
			name:        "empty-head",
			snapshots:   []string{"snap0"},
			wantTrace:   []string{"lock default_vol/snap0", "lock default_vol", "bitmap --remove -f qcow2 SNAP0 b", "bitmap --remove -f qcow2 SNAP0 old", "commit -f qcow2 HEAD", "release default_vol", "release default_vol/snap0", "cleanup default_vol/snap0 default_vol"},
			wantDeleted: true,
		},
		{
			name:        "head-bitmap",
			snapshots:   []string{"snap0"},
			headBitmaps: []drivers.Bitmap{b},
			wantTrace:   []string{"lock default_vol/snap0", "lock default_vol", "bitmap --remove -f qcow2 SNAP0 old", "bitmap --remove -f qcow2 SNAP0 b", "bitmap --add -g 65536 --merge b -b HEAD -F qcow2 -f qcow2 SNAP0 b", "commit -f qcow2 HEAD", "release default_vol", "release default_vol/snap0", "cleanup default_vol/snap0 default_vol"},
			wantDeleted: true,
		},
		{
			name:      "purge-fails",
			snapshots: []string{"snap0"},
			fail:      "bitmap --remove -f qcow2 SNAP0 old",
			wantErr:   `Failed removing base-only dirty bitmap "old" from "SNAP0": `,
			wantTrace: []string{"lock default_vol/snap0", "lock default_vol", "bitmap --remove -f qcow2 SNAP0 b", "bitmap --remove -f qcow2 SNAP0 old", "release default_vol", "release default_vol/snap0"},
		},
		{
			name:        "intermediate",
			snapshots:   []string{"snap0", "snap1"},
			wantTrace:   []string{"lock default_vol/snap0", "lock default_vol/snap1", "commit -f qcow2 SNAP1", "release default_vol/snap1", "release default_vol/snap0", "cleanup default_vol/snap0 default_vol/snap1"},
			wantDeleted: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f, _ := issue158Setup(t, tc.snapshots)

			// The head sits on the newest snapshot, which sits on the older one; snap0 holds the stranded bitmaps.
			newest := "default_vol@" + tc.snapshots[len(tc.snapshots)-1]
			issue158WriteInfo(t, f, "default_vol", newest, tc.headBitmaps)
			issue158WriteInfo(t, f, "default_vol@snap0", "", []drivers.Bitmap{b, old})
			if len(tc.snapshots) > 1 {
				issue158WriteInfo(t, f, "default_vol@snap1", "default_vol@snap0", nil)
			}

			t.Setenv("ISSUE158_FAIL", issue158Paths(f, tc.fail))

			err := f.b.DeleteCustomVolumeSnapshot(api.ProjectDefaultName, "vol/snap0", nil)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, issue158Paths(f, tc.wantErr))
			} else {
				require.NoError(t, err)
			}

			require.Equal(t, tc.wantTrace, issue158Trace(t, f))

			_, err = VolumeDBGet(f.b, api.ProjectDefaultName, "vol/snap0", drivers.VolumeTypeCustom)
			if tc.wantDeleted {
				require.True(t, api.StatusErrorCheck(err, http.StatusNotFound), "%v", err)
			} else {
				require.NoError(t, err)
			}
		})
	}
}
