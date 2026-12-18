package drivers

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/shared/logger"
	"github.com/lxc/incus/v7/shared/osarch"
	"github.com/lxc/incus/v7/shared/resources"
)

// TestQemuCPUTopologyEmptyPinSet checks that a stored CPU pinning without any CPU is refused instead of building an empty topology.
func TestQemuCPUTopologyEmptyPinSet(t *testing.T) {
	cpus, err := resources.GetCPU()
	require.NoError(t, err)
	require.NotEmpty(t, cpus.Sockets)
	require.NotEmpty(t, cpus.Sockets[0].Cores)
	require.NotEmpty(t, cpus.Sockets[0].Cores[0].Threads)

	hostThread := cpus.Sockets[0].Cores[0].Threads[0]

	tests := []struct {
		name    string
		limit   string
		want    *qemuCPUTopology
		wantErr string
	}{
		{
			name:    "descending",
			limit:   "3-1",
			wantErr: "Invalid CPU pinning configuration \"3-1\": no CPUs selected",
		},
		{
			name:    "descending_chunks",
			limit:   "3-1,7-5",
			wantErr: "Invalid CPU pinning configuration \"3-1,7-5\": no CPUs selected",
		},
		{
			name:  "default",
			limit: "",
			want: &qemuCPUTopology{
				Sockets: 1,
				Cores:   1,
				Threads: 1,
			},
		},
		{
			name:  "count",
			limit: "2",
			want: &qemuCPUTopology{
				Sockets: 1,
				Cores:   2,
				Threads: 1,
			},
		},
		{
			name:  "explicit",
			limit: "sockets=1,cores=2,threads=1",
			want: &qemuCPUTopology{
				Sockets:  1,
				Cores:    2,
				Threads:  1,
				Explicit: true,
			},
		},
		{
			name:  "mixed_stored_value",
			limit: fmt.Sprintf("%d,3-1", hostThread.ID),
			want: &qemuCPUTopology{
				Sockets: 1,
				Cores:   1,
				Threads: 1,
				VCPUs:   map[uint64]uint64{0: uint64(hostThread.ID)},
				Nodes:   map[uint64][]uint64{hostThread.NUMANode: {0}},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			d := &qemu{
				common: common{
					expandedConfig: map[string]string{"limits.cpu": tt.limit},
					architecture:   osarch.ARCH_64BIT_INTEL_X86,
					logger:         logger.Log,
				},
			}

			topology, err := d.cpuTopology()
			if tt.wantErr != "" {
				require.EqualError(t, err, tt.wantErr)
				require.Nil(t, topology)
				return
			}

			require.NoError(t, err)
			require.Equal(t, tt.want, topology)
		})
	}
}
