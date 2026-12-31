//go:build linux

package drivers

import (
	"encoding/json"
	"errors"
	"net"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/linux"
	"github.com/lxc/incus/v7/internal/server/instance/drivers/qmp"
)

// issue831UseExport checks that the caller can connect before releasing the export.
func issue831UseExport(t *testing.T, model *bug107Monitor, path string, cleanup func()) {
	t.Helper()
	defer cleanup()

	model.mu.Lock()
	stops := bug107Commands(model.commands, "nbd-server-stop")
	model.mu.Unlock()
	require.Empty(t, stops)

	_, socket, ok := strings.Cut(path, "?socket=")
	require.True(t, ok)
	conn, err := net.DialTimeout("unix", socket, time.Second)
	require.NoError(t, err)
	require.NoError(t, conn.Close())
}

// TestQcow2Issue831Export checks when the transfer owns the NBD server and its socket.
func TestQcow2Issue831Export(t *testing.T) {
	tests := []struct {
		name    string
		fail    string
		index   int
		wantErr string
		want    []string
	}{
		{
			name: "getfd", fail: "getfd", wantErr: "Descriptor refused",
			want: []string{"getfd"},
		},
		{
			name: "start", fail: "nbd-server-start", wantErr: "NBD server already running",
			want: []string{"getfd", "nbd-server-start", "closefd"},
		},
		{
			name: "chain", fail: "query-named-block-nodes", wantErr: "Chain query refused",
			want: []string{"getfd", "nbd-server-start", "query-named-block-nodes", "nbd-server-stop"},
		},
		{
			name: "index", index: 1, wantErr: "Incorrect block device index: 1",
			want: []string{"getfd", "nbd-server-start", "query-named-block-nodes", "nbd-server-stop"},
		},
		{
			name: "add", fail: "block-export-add", wantErr: "Export refused",
			want: []string{"getfd", "nbd-server-start", "query-named-block-nodes", "block-export-add", "nbd-server-stop"},
		},
		{
			name: "success",
			want: []string{"getfd", "nbd-server-start", "query-named-block-nodes", "block-export-add", "nbd-server-stop"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			d, model := newBug107Fixture(t)
			root := d.blockNodeName(linux.PathNameEncode("root"))
			existing := []qmp.BlockExport{}
			if tt.fail == "nbd-server-start" {
				// The fake records command names but only the QMP log retains the closefd argument.
				issue606Connect(t, d, model, func() {})
				existing = []qmp.BlockExport{{NodeName: root + "-snap-access", Type: "nbd"}}
			}

			model.mu.Lock()
			model.addDisk(root, "host_device")
			model.exports = slices.Clone(existing)
			if tt.fail != "" {
				model.fail = map[string]error{tt.fail: errors.New(tt.wantErr)}
			}

			model.mu.Unlock()

			cleanup, path, err := d.ExportQcow2Block("root", tt.index)
			if tt.wantErr == "" {
				require.NoError(t, err)
				require.NotNil(t, cleanup)
				issue831UseExport(t, model, path, cleanup)
			} else {
				require.ErrorContains(t, err, tt.wantErr)
				require.Nil(t, cleanup)
				require.Empty(t, path)
			}

			model.mu.Lock()
			exports := slices.Clone(model.exports)
			var got []string
			for _, command := range model.commands {
				switch command.Execute {
				case "getfd", "closefd", "nbd-server-start", "nbd-server-stop", "query-named-block-nodes", "block-export-add":
					got = append(got, command.Execute)
				}
			}

			model.mu.Unlock()
			require.Equal(t, tt.want, got)
			require.Equal(t, existing, exports)

			_, err = os.Lstat(d.migrateSockPath())
			require.ErrorIs(t, err, os.ErrNotExist)
			if tt.fail == "nbd-server-start" {
				log, err := os.ReadFile(d.QMPLogFilePath())
				require.NoError(t, err)
				args, err := json.Marshal(map[string]string{"fdname": d.migrateSockPath()})
				require.NoError(t, err)
				require.Contains(t, string(log), `"execute":"closefd","arguments":`+string(args))
			}
		})
	}
}
