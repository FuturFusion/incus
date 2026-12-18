package drivers

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/linux"
)

// TestQcow2Issue495BlockCount checks filtering and query failures through the QMP monitor.
func TestQcow2Issue495BlockCount(t *testing.T) {
	for _, tt := range []struct {
		name   string
		device string
		fail   bool
	}{
		{name: "filtered_nodes", device: "root"},
		{name: "encoded_device", device: "my-disk"},
		{name: "query_error", device: "root", fail: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			d, model := newBug107Fixture(t)
			disk := d.blockNodeName(linux.PathNameEncode(tt.device))
			longer := d.blockNodeName(linux.PathNameEncode(tt.device) + "b")
			other := d.blockNodeName("data")

			// Helper nodes of the same disk and a disk whose node name extends it are not counted.
			names := []string{disk, qcow2BackingName(disk, 0), qcow2OverlayName(disk, 0), ephemeralSnapshotName(disk), migrationNBDTarget(disk), longer, qcow2OverlayName(longer, 0), other, qcow2OverlayName(other, 0), "#block123"}
			model.mu.Lock()
			for _, nodeName := range names {
				model.nodes[nodeName] = &bug107Node{name: nodeName}
			}

			if tt.fail {
				model.fail = map[string]error{"query-named-block-nodes": errors.New("count query refused")}
			}

			model.mu.Unlock()
			count, err := d.Qcow2BlockCount(tt.device)
			if tt.fail {
				require.ErrorContains(t, err, "count query refused")
				require.Zero(t, count)
				return
			}

			require.NoError(t, err)
			require.Equal(t, 3, count)
		})
	}
}
