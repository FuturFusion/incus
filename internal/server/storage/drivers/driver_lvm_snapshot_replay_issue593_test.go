package drivers

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/shared/logger"
)

// issue593FakeLVChange records its arguments and fails for the permission named by a flag file.
const issue593FakeLVChange = `#!/bin/sh
echo "$*" >> "${INCUS_LVM_TEST_DIR}/calls"
if [ -e "${INCUS_LVM_TEST_DIR}/fail-$2" ]; then
	echo "injected failure" >&2
	exit 5
fi
`

// TestIssue593WithWritableSnapshot checks that a snapshot is only writable while the task runs.
func TestIssue593WithWritableSnapshot(t *testing.T) {
	const lv = "vg/containers_c1-snap0"

	errTask := errors.New("task failed")
	rows := []struct {
		name     string
		fail     string
		taskErr  error
		calls    []string
		warnings int
	}{
		{name: "success", calls: []string{"--permission rw " + lv, "task", "--permission r " + lv}},
		{name: "task-fails", taskErr: errTask, calls: []string{"--permission rw " + lv, "task", "--permission r " + lv}},
		{name: "rw-refused", fail: "rw", calls: []string{"--permission rw " + lv}},
		{name: "r-refused", fail: "r", calls: []string{"--permission rw " + lv, "task", "--permission r " + lv}, warnings: 1},
		{name: "r-refused-task-fails", fail: "r", taskErr: errTask, calls: []string{"--permission rw " + lv, "task", "--permission r " + lv}, warnings: 1},
	}

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			f := newFakeLVM(t, "-1:-1")
			require.NoError(t, os.WriteFile(filepath.Join(f.dir, "lvchange"), []byte(issue593FakeLVChange), 0o700))
			if row.fail != "" {
				f.setFlag(t, "fail-"+row.fail)
			}

			log := &recordingLogger{Logger: logger.Log}
			d := newTestLVM(false, map[string]string{"lvm.use_thinpool": "false"}, log)
			calls := filepath.Join(f.dir, "calls")
			err := d.withWritableSnapshot(lv, func() error {
				file, err := os.OpenFile(calls, os.O_APPEND|os.O_WRONLY, 0)
				require.NoError(t, err)
				_, err = file.WriteString("task\n")
				require.NoError(t, err)
				require.NoError(t, file.Close())

				return row.taskErr
			})

			content, readErr := os.ReadFile(calls)
			require.NoError(t, readErr)
			require.Equal(t, row.calls, strings.Split(strings.TrimSpace(string(content)), "\n"))
			require.Len(t, log.warnings, row.warnings)
			if row.warnings > 0 {
				require.Equal(t, lv, log.warnings[0].ctx["dev"])
				require.ErrorContains(t, log.warnings[0].ctx["err"].(error), "injected failure")
			}

			switch {
			case row.fail == "rw":
				var exitErr *exec.ExitError
				require.ErrorAs(t, err, &exitErr)
				require.ErrorContains(t, err, lv)
				require.ErrorContains(t, err, "injected failure")
			case row.taskErr != nil:
				require.ErrorIs(t, err, errTask)
			default:
				require.NoError(t, err)
			}
		})
	}
}
