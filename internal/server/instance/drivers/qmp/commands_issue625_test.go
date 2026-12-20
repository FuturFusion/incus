//go:build linux

package qmp

import (
	"encoding/json"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestIssue625BlockCommitSwitch checks against a real QEMU block layer that a merge waits for its switch with the disk on all its layers.
func TestIssue625BlockCommitSwitch(t *testing.T) {
	refused := errors.New("Switch refused")
	tests := []struct {
		name   string
		top    string
		base   string
		path   string // What the layer above the merged ones records for them.
		status string // What the job waits in.
	}{
		{name: "intermediate", top: "layer2", base: "layer1", path: "/dev/vg/merged", status: "pending"},
		{name: "active", base: "layer2", status: "ready"},
	}

	for _, tt := range tests {
		for _, refuse := range []bool{false, true} {
			name := tt.name
			if refuse {
				name += "-refused"
			}

			t.Run(name, func(t *testing.T) {
				monitor, images := issue578Daemon(t, 4)

				// recorded returns what the disk's own image records as the layer below it, which QEMU changes as it switches.
				recorded := func() string {
					var info struct {
						BackingFile string `json:"backing-filename"`
					}

					require.NoError(t, json.Unmarshal(issue578Run(t, "qemu-img", "info", "-U", "--output=json", images[3]), &info))
					return info.BackingFile
				}

				waiting := func() {
					jobs, err := monitor.QueryBlockJobs()
					require.NoError(t, err)
					require.Equal(t, []BlockJob{{ID: "layer3", Type: "commit", Status: tt.status}}, jobs)
					require.Equal(t, "/dev/vg/snap2", recorded())
				}

				calls := 0
				err := monitor.BlockCommitSwitch("layer3", tt.top, tt.base, tt.path, func() error {
					calls++
					waiting()
					if refuse {
						return refused
					}

					return nil
				})

				require.Equal(t, 1, calls)
				want := "/dev/vg/snap2"
				if refuse {
					// Ending it is up to the caller, who may first ask where the disk is.
					require.ErrorIs(t, err, refused)
					waiting()
					_ = monitor.BlockJobCancelWait("layer3")
				} else {
					require.NoError(t, err)
					if tt.path != "" {
						want = tt.path
					}
				}

				jobs, err := monitor.QueryBlockJobs()
				require.NoError(t, err)
				require.Empty(t, jobs)
				require.Equal(t, want, recorded())
				require.NoError(t, monitor.ping())
			})
		}
	}
}
