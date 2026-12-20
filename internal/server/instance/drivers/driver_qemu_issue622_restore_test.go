package drivers

import (
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
)

// issue622TwoNodes is the topology of a VM pinned to one CPU of each of two NUMA nodes.
func issue622TwoNodes() *qemuCPUTopology {
	return &qemuCPUTopology{Sockets: 2, Cores: 1, Threads: 1, VCPUs: map[uint64]uint64{0: 0, 1: 8}, Nodes: map[uint64][]uint64{0: {0}, 1: {1}}}
}

// issue622Base returns the memory of a VM as it was started.
func issue622Base(nodes int) []issue629Object {
	if nodes == 1 {
		return []issue629Object{{ID: "mem0", Size: issue629GiB}}
	}

	return []issue629Object{{ID: "mem0", Size: issue629GiB / 2}, {ID: "mem1", Size: issue629GiB / 2}}
}

// TestIssue622RestoreMemory checks that a guest continuing from saved state finds its added memory where it had it.
func TestIssue622RestoreMemory(t *testing.T) {
	newIssue581Env(t)

	for _, tc := range []struct {
		name     string
		nodes    int
		sizes    []int64 // Added one after the other in MiB.
		reversed bool    // The nodes got it in the other order, as older versions could do.
	}{
		{name: "one-node", nodes: 1, sizes: []int64{512}},
		{name: "one-node-repeated", nodes: 1, sizes: []int64{512, 128, 1024}},
		{name: "two-nodes", nodes: 2, sizes: []int64{512}},
		{name: "two-nodes-repeated", nodes: 2, sizes: []int64{512, 256, 1024}},
		{name: "two-nodes-reversed", nodes: 2, sizes: []int64{512, 512}, reversed: true},
		{name: "two-nodes-rounded", nodes: 2, sizes: []int64{300}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cpuInfo := &qemuCPUTopology{Sockets: 1, Cores: 2, Threads: 1}
			if tc.nodes == 2 {
				cpuInfo = issue622TwoNodes()
			}

			source, sourceMemory := newIssue629VM(t, tc.name+"-a", issue629GiB)
			sourceMemory.objects = issue622Base(tc.nodes)
			monitor, err := source.qmpConnect()
			require.NoError(t, err)
			for _, size := range tc.sizes {
				require.NoError(t, source.hotplugMemory(monitor, cpuInfo, size*issue629MiB))
			}

			// New memory always goes to the nodes in their order.
			for index, dimm := range sourceMemory.dimms {
				require.Equal(t, index%tc.nodes, dimm.Node)
				require.Equal(t, index, dimm.Slot)
			}

			if tc.reversed {
				dimms := sourceMemory.dimms
				for index := 0; index < len(dimms); index += 2 {
					dimms[index].Slot, dimms[index+1].Slot = dimms[index+1].Slot, dimms[index].Slot
					dimms[index].Addr, dimms[index+1].Addr = dimms[index+1].Addr, dimms[index].Addr
				}
			}

			bs := &qemuBootState{CPUTopology: cpuInfo, MemoryTopology: &qemuMemoryTopology{Base: issue629GiB}}
			require.NoError(t, bs.recordDIMMs(monitor))

			target, targetMemory := newIssue629VM(t, tc.name+"-b", issue629GiB)
			targetMemory.objects = issue622Base(tc.nodes)
			monitor, err = target.qmpConnect()
			require.NoError(t, err)
			require.NoError(t, target.restoreMemory(monitor, cpuInfo, bs.MemoryTopology))

			// The device IDs are the only thing that nothing refers to.
			places := func(dimms []issue629DIMM) []issue629DIMM {
				places := slices.Clone(dimms)
				for index := range places {
					places[index].ID = ""
				}

				slices.SortFunc(places, func(a issue629DIMM, b issue629DIMM) int { return a.Slot - b.Slot })

				return places
			}

			require.Equal(t, places(sourceMemory.dimms), places(targetMemory.dimms))

			// Each device is backed by the host node of its guest node.
			for _, dimm := range targetMemory.dimms {
				index := slices.IndexFunc(targetMemory.objects, func(object issue629Object) bool { return "/objects/"+object.ID == dimm.Memdev })
				if tc.nodes == 2 {
					require.Equal(t, []any{float64(dimm.Node)}, targetMemory.objects[index].args["host-nodes"])
					require.Equal(t, "bind", targetMemory.objects[index].args["policy"])
				}
			}

			// Memory added afterwards comes next to it, as on the source.
			require.NoError(t, target.hotplugMemory(monitor, cpuInfo, 256*issue629MiB))
			require.Len(t, targetMemory.dimms, len(sourceMemory.dimms)+tc.nodes)
		})
	}
}

// TestIssue622RestoreBadNode checks that a record can't name a NUMA node that the VM doesn't have.
func TestIssue622RestoreBadNode(t *testing.T) {
	newIssue581Env(t)

	d, memory := newIssue629VM(t, "bad-node", issue629GiB)
	monitor, err := d.qmpConnect()
	require.NoError(t, err)
	for _, node := range []int{-1, 1} {
		err = d.restoreMemory(monitor, &qemuCPUTopology{Sockets: 1, Cores: 1, Threads: 1}, &qemuMemoryTopology{Base: issue629GiB, DIMMs: []qemuDIMM{{Mem: 1, Size: issue629GiB, Node: node}}})
		require.ErrorContains(t, err, "No NUMA node")
		require.Empty(t, memory.dimms)
	}
}

// TestIssue622RestoreExactPlace checks that the recorded place counts and not the one QEMU would choose.
func TestIssue622RestoreExactPlace(t *testing.T) {
	newIssue581Env(t)

	d, memory := newIssue629VM(t, "exact", issue629GiB)
	memory.objects = issue622Base(2)
	monitor, err := d.qmpConnect()
	require.NoError(t, err)
	topology := &qemuMemoryTopology{Base: issue629GiB, DIMMs: []qemuDIMM{
		{Mem: 7, Size: issue629GiB, Node: 1, Slot: 2, Addr: 8 << 30},
		{Mem: 4, Size: 2 * issue629GiB, Node: 1, Slot: 5, Addr: 5 << 30},
	}}
	require.NoError(t, d.restoreMemory(monitor, issue622TwoNodes(), topology))
	require.Equal(t, []issue629DIMM{
		{ID: "dimm2", Memdev: "/objects/mem7", Size: issue629GiB, Node: 1, Slot: 2, Addr: 8 << 30, Hotplugged: true},
		{ID: "dimm5", Memdev: "/objects/mem4", Size: 2 * issue629GiB, Node: 1, Slot: 5, Addr: 5 << 30, Hotplugged: true},
	}, memory.dimms)
}
