package drivers

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/shared/logger"
)

// issue61FakeQemuImg answers "info" from JSON fixtures, traces every other call and fails the one matching QCOW2_FAIL.
const issue61FakeQemuImg = `#!/bin/sh
for last; do :; done
if [ "$1" = "info" ]; then
	IFS= read -r info < "$QCOW2_TEST_DIR/${last##*/}.info" || exit 1
	printf '%s\n' "$info"
	exit 0
fi

echo "$*" >> "$QCOW2_TEST_DIR/trace"
if [ -n "$QCOW2_FAIL" ]; then
	case "$*" in
	*"$QCOW2_FAIL"*)
		exit 1
		;;
	esac
fi
`

// issue610Logger counts the warnings about dropped dirty bitmaps.
type issue610Logger struct {
	logger.Logger
	dropped int
}

// Warn counts the warning.
func (l *issue610Logger) Warn(msg string, args ...logger.Ctx) {
	if strings.Contains(msg, "the next backup using this bitmap must be full") {
		l.dropped++
	}
}

// TestIssue61Qcow2CommitCarriesBitmaps checks that committing an image keeps its dirty bitmaps on the backing image.
func TestIssue61Qcow2CommitCarriesBitmaps(t *testing.T) {
	tests := []struct {
		name       string
		bitmaps    []map[string]any
		size       int // The virtual size of the image, that of its backing image when zero.
		fail       string
		wantErr    bool
		dropped    int // Bitmaps that the backing image doesn't take over.
		wantTraces []string
	}{
		{
			name: "carry",
			bitmaps: []map[string]any{
				{"name": "d", "granularity": 131072, "flags": []string{}},
				{"name": "bad", "granularity": 65536, "flags": []string{"in-use", "auto"}},
				{"name": "a", "granularity": 65536, "flags": []string{"auto"}},
			},
			wantTraces: []string{
				"bitmap --remove -f qcow2 BASE a",
				"bitmap --add -g 65536 --merge a -b HEAD -F qcow2 -f qcow2 BASE a",
				"bitmap --add -g 131072 --disable --merge d -b HEAD -F qcow2 -f qcow2 BASE d",
				"commit -f qcow2 HEAD",
			},
		},
		{
			name: "grown",
			bitmaps: []map[string]any{
				{"name": "a", "granularity": 65536, "flags": []string{"auto"}},
				{"name": "d", "granularity": 65536, "flags": []string{"auto"}},
			},
			size:    2 * 67108864,
			dropped: 2,
			wantTraces: []string{
				"bitmap --remove -f qcow2 BASE a",
				"commit -f qcow2 HEAD",
			},
		},
		{
			name:       "no-bitmaps",
			wantTraces: []string{"commit -f qcow2 HEAD"},
		},
		{
			name: "add-fails",
			bitmaps: []map[string]any{
				{"name": "a", "granularity": 65536, "flags": []string{"auto"}},
				{"name": "d", "granularity": 65536, "flags": []string{"auto"}},
			},
			fail:    "--merge d",
			wantErr: true,
			wantTraces: []string{
				"bitmap --remove -f qcow2 BASE a",
				"bitmap --add -g 65536 --merge a -b HEAD -F qcow2 -f qcow2 BASE a",
				"bitmap --add -g 65536 --merge d -b HEAD -F qcow2 -f qcow2 BASE d",
				"bitmap --remove -f qcow2 BASE a",
				"bitmap --remove -f qcow2 BASE d",
			},
		},
		{
			name: "commit-fails",
			bitmaps: []map[string]any{
				{"name": "d", "granularity": 65536, "flags": []string{"auto"}},
			},
			fail:    "commit -f qcow2",
			wantErr: true,
			wantTraces: []string{
				"bitmap --add -g 65536 --merge d -b HEAD -F qcow2 -f qcow2 BASE d",
				"commit -f qcow2 HEAD",
				"bitmap --remove -f qcow2 BASE d",
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			dir, err := filepath.EvalSymlinks(t.TempDir())
			require.NoError(t, err)

			binDir := t.TempDir()
			err = os.WriteFile(filepath.Join(binDir, "qemu-img"), []byte(issue61FakeQemuImg), 0o700)
			require.NoError(t, err)

			t.Setenv("QCOW2_TEST_DIR", dir)
			t.Setenv("QCOW2_FAIL", tc.fail)
			t.Setenv("PATH", binDir)

			head := filepath.Join(dir, "head")
			base := filepath.Join(dir, "base")
			bitmaps := tc.bitmaps
			if bitmaps == nil {
				bitmaps = []map[string]any{}
			}

			size := tc.size
			if size == 0 {
				size = 67108864
			}

			// The backing image holds a stale "a" and a bitmap of its own.
			infos := map[string]map[string]any{
				"head": {"backing-filename": "base", "full-backing-filename": base, "virtual-size": size, "format-specific": map[string]any{"type": "qcow2", "data": map[string]any{"bitmaps": bitmaps}}},
				"base": {"virtual-size": 67108864, "format-specific": map[string]any{"type": "qcow2", "data": map[string]any{"bitmaps": []map[string]any{
					{"name": "a", "granularity": 131072, "flags": []string{"in-use"}},
					{"name": "own", "granularity": 65536, "flags": []string{"auto"}},
				}}}},
			}

			for name, info := range infos {
				data, err := json.Marshal(info)
				require.NoError(t, err)
				err = os.WriteFile(filepath.Join(dir, name+".info"), append(data, '\n'), 0o600)
				require.NoError(t, err)
			}

			previousLog := logger.Log
			log := &issue610Logger{Logger: previousLog}
			logger.Log = log
			t.Cleanup(func() { logger.Log = previousLog })
			err = Qcow2Commit(head)
			if tc.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}

			require.Equal(t, tc.dropped, log.dropped)
			trace, err := os.ReadFile(filepath.Join(dir, "trace"))
			require.NoError(t, err)

			got := strings.Split(strings.TrimSpace(strings.NewReplacer(head, "HEAD", base, "BASE").Replace(string(trace))), "\n")
			require.Equal(t, tc.wantTraces, got)
		})
	}
}
