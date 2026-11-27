package drivers

import (
	"encoding/json"
	"fmt"
	"os"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/revert"
)

// issue622Record is the part of the boot state that describes the memory.
type issue622Record struct {
	MemoryTopology struct {
		Base  int64            `json:"base"`
		Extra []int64          `json:"extra"`
		DIMMs []map[string]int `json:"dimms"`
	} `json:"memory_topology"`
}

// issue622ReadRecord returns the recorded memory of a VM.
func issue622ReadRecord(t *testing.T, d *qemu) issue622Record {
	t.Helper()

	record := issue622Record{}
	require.NoError(t, json.Unmarshal([]byte(d.localConfig["volatile.vm.boot_state"]), &record))

	return record
}

// issue622BootState returns the boot state of a VM with or without two NUMA nodes.
func issue622BootState(nodes bool, base int64, extra string) string {
	topology := `{"sockets":1,"cores":2,"threads":1,"explicit":false}`
	if nodes {
		topology = `{"sockets":2,"cores":1,"threads":1,"explicit":false,"vcpus":{"0":0,"1":8},"nodes":{"0":[0],"1":[1]}}`
	}

	return fmt.Sprintf(`{"version":1,"machine_type":"pc-q35-11.1","cpu_topology":%s,"memory_topology":{"base":%d,"max":%d,"extra":%s}}`, topology, base, 256*issue629GiB, extra)
}

// issue622SetMemory changes the memory of a running VM, including the hotplug that an update does last.
func issue622SetMemory(d *qemu, limit string) error {
	hotplug, err := d.updateMemoryLimit("", limit, revert.New())
	if err != nil || hotplug == nil {
		return err
	}

	return hotplug()
}

// TestIssue622MemoryRecord checks that the boot state lists the memory that was added to a running VM, and nothing else.
func TestIssue622MemoryRecord(t *testing.T) {
	newIssue581Env(t)

	t.Run("one-node", func(t *testing.T) {
		d, _ := newIssue629VM(t, "one-node", issue629GiB)
		d.localConfig["volatile.vm.boot_state"] = issue622BootState(false, issue629GiB, "null")
		require.NoError(t, issue622SetMemory(d, "2GiB"))
		require.NoError(t, issue622SetMemory(d, "2560MiB"))

		// The sizes are all that an older version needs here.
		record := issue622ReadRecord(t, d)
		require.Equal(t, []int64{issue629GiB, 512 * issue629MiB}, record.MemoryTopology.Extra)
		require.Equal(t, []map[string]int{
			{"mem": 1, "size": 1 << 30, "node": 0, "slot": 0, "addr": 4 << 30},
			{"mem": 2, "size": 1 << 29, "node": 0, "slot": 1, "addr": 5 << 30},
		}, record.MemoryTopology.DIMMs)
	})

	t.Run("after-a-partial-failure", func(t *testing.T) {
		d, memory := newIssue629VM(t, "partial", issue629GiB)
		d.localConfig["volatile.vm.boot_state"] = issue622BootState(false, issue629GiB, "null")
		memory.lateError = true
		require.ErrorContains(t, issue622SetMemory(d, "2GiB"), "late error")
		require.Equal(t, []map[string]int{{"mem": 1, "size": 1 << 30, "node": 0, "slot": 0, "addr": 4 << 30}}, issue622ReadRecord(t, d).MemoryTopology.DIMMs)
	})

	t.Run("memory-of-raw-qemu", func(t *testing.T) {
		d, memory := newIssue629VM(t, "raw-qemu", issue629GiB)
		d.localConfig["volatile.vm.boot_state"] = issue622BootState(false, issue629GiB, "null")
		memory.objects = append(memory.objects, issue629Object{ID: "mem5", Size: issue629GiB}, issue629Object{ID: "own", Size: issue629GiB})
		require.NoError(t, memory.plug(map[string]any{"id": "own0", "memdev": "mem5"}))
		require.NoError(t, memory.plug(map[string]any{"id": "own1", "memdev": "own"}))
		memory.dimms[0].Hotplugged = false
		memory.dimms[1].Hotplugged = false
		require.NoError(t, issue622SetMemory(d, "4GiB"))

		// The next QEMU gets that memory from raw.qemu again.
		require.Equal(t, []map[string]int{{"mem": 6, "size": 1 << 30, "node": 0, "slot": 2, "addr": 6 << 30}}, issue622ReadRecord(t, d).MemoryTopology.DIMMs)
	})

	t.Run("two-nodes", func(t *testing.T) {
		d, memory := newIssue629VM(t, "two-nodes", issue629GiB)
		memory.objects = []issue629Object{{ID: "mem0", Size: issue629GiB / 2}, {ID: "mem1", Size: issue629GiB / 2}}
		d.localConfig["volatile.vm.boot_state"] = issue622BootState(true, issue629GiB, "null")
		require.NoError(t, issue622SetMemory(d, "2GiB"))

		// An older version would add each size to both nodes, so it gets none and QEMU refuses the guest there.
		record := issue622ReadRecord(t, d)
		require.Empty(t, record.MemoryTopology.Extra)
		require.Equal(t, []map[string]int{{"mem": 2, "size": 1 << 30, "node": 0, "slot": 0, "addr": 4 << 30}}, record.MemoryTopology.DIMMs)
	})

	t.Run("unknown-topology", func(t *testing.T) {
		d, _ := newIssue629VM(t, "no-topology", issue629GiB)
		d.localConfig["volatile.vm.boot_state"] = `{"version":1,"machine_type":"pc-q35-11.1","memory_topology":{"base":1073741824,"max":274877906944,"extra":null}}`
		require.NoError(t, issue622SetMemory(d, "2GiB"))

		// Nobody knows the nodes, so an older version must not get a size to spread over them.
		record := issue622ReadRecord(t, d)
		require.Empty(t, record.MemoryTopology.Extra)
		require.Len(t, record.MemoryTopology.DIMMs, 1)
	})

	t.Run("after-a-refused-device", func(t *testing.T) {
		d, memory := newIssue629VM(t, "refused", issue629GiB)
		d.localConfig["volatile.vm.boot_state"] = issue622BootState(false, issue629GiB, "null")
		memory.max = 1200 * issue629MiB
		require.ErrorContains(t, issue622SetMemory(d, "1200MiB"), "not enough space")
		require.NoError(t, issue622SetMemory(d, "1152MiB"))

		// The object of the refused device is still there but isn't memory of the guest.
		require.Len(t, memory.objects, 3)
		require.Equal(t, []int64{128 * issue629MiB}, issue622ReadRecord(t, d).MemoryTopology.Extra)
	})
}

// TestIssue622RecordRepaired checks that a daemon which takes over a running VM completes the record of an older version, and only that.
func TestIssue622RecordRepaired(t *testing.T) {
	newIssue581Env(t)

	for _, tc := range []struct {
		name    string
		extra   string
		dimms   int
		queries int
	}{
		{name: "older-record", extra: "[536870912,268435456,268435456]", dimms: 2, queries: 1},
		{name: "nothing-added", extra: "null"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d, model := newIssue581VM(t, tc.name, nil)
			memory := &issue629Memory{base: issue629GiB, max: 256 * issue629GiB, objects: []issue629Object{{ID: "mem0", Size: issue629GiB / 2}, {ID: "mem1", Size: issue629GiB / 2}}}

			// The second node got its memory first.
			for _, index := range []int{3, 2} {
				if tc.dimms > 0 {
					memory.objects = append(memory.objects, issue629Object{ID: fmt.Sprintf("mem%d", index), Size: 256 * issue629MiB})
					require.NoError(t, memory.plug(map[string]any{"id": fmt.Sprintf("dimm%d", index-2), "memdev": fmt.Sprintf("mem%d", index), "node": index - 2}))
				}
			}

			model.mu.Lock()
			model.memory = memory.reply
			model.mu.Unlock()

			d.localConfig["volatile.vm.boot_state"] = issue622BootState(true, issue629GiB, tc.extra)
			d.RegisterDevices()

			queries := func() int {
				model.mu.Lock()
				defer model.mu.Unlock()

				count := 0
				for _, command := range model.commands {
					if command == "query-memory-devices" {
						count++
					}
				}

				return count
			}

			record := issue622ReadRecord(t, d)
			require.Len(t, record.MemoryTopology.DIMMs, tc.dimms)
			require.Empty(t, record.MemoryTopology.Extra)
			require.Equal(t, tc.queries, queries())
			if tc.dimms > 0 {
				require.Equal(t, map[string]int{"mem": 3, "size": 1 << 28, "node": 1, "slot": 0, "addr": 4 << 30}, record.MemoryTopology.DIMMs[0])
				require.Equal(t, map[string]int{"mem": 2, "size": 1 << 28, "node": 0, "slot": 1, "addr": 4<<30 + 1<<28}, record.MemoryTopology.DIMMs[1])
			}

			// Once is enough.
			d.RegisterDevices()
			require.Equal(t, tc.queries, queries())
		})
	}
}

// TestIssue622NodeOrder checks that the guest's NUMA nodes are always backed by the same host nodes.
func TestIssue622NodeOrder(t *testing.T) {
	d, _ := newIssue622Offline(t)
	cpuInfo := &qemuCPUTopology{Sockets: 2, Cores: 2, Threads: 1, VCPUs: map[uint64]uint64{0: 1, 1: 2, 2: 9, 3: 10}, Nodes: map[uint64][]uint64{0: {0, 1}, 3: {2, 3}}}
	for range 100 {
		opts, err := d.getCPUOpts(cpuInfo, issue629GiB)
		require.NoError(t, err)
		require.Equal(t, []uint64{0, 3}, opts.cpuNumaHostNodes)
		require.Equal(t, uint64(1), opts.cpuNumaMapping[3].node)
		require.Equal(t, uint64(1), opts.cpuNumaMapping[3].socket)
	}
}

// newIssue622Offline returns a VM that isn't running.
func newIssue622Offline(t *testing.T) (*qemu, string) {
	t.Helper()

	dir := t.TempDir()
	t.Setenv("INCUS_DIR", dir)
	d, _ := issue323QemuFixture(t, false)

	return d, dir
}

// TestIssue622RecordLimits checks that a project's limits hold for the memory that a received record adds.
func TestIssue622RecordLimits(t *testing.T) {
	d, _ := newIssue622Offline(t)
	d.project.Config = map[string]string{"restricted": "true", "limits.memory": "2GiB"}
	d.expandedConfig["limits.memory"] = "2GiB"

	for _, tc := range []struct {
		name    string
		base    int64
		dimms   string
		refused bool
	}{
		{name: "within", dimms: `[{"mem":2,"size":536870912,"node":0},{"mem":3,"size":536870912,"node":1}]`},
		{name: "over", dimms: `[{"mem":2,"size":536870912,"node":0},{"mem":3,"size":1073741824,"node":1}]`, refused: true},
		{name: "negative", dimms: `[{"mem":2,"size":2147483648,"node":0},{"mem":3,"size":-1073741824,"node":1}]`, refused: true},
		{name: "huge-base", base: 9223372036854775807, dimms: `[{"mem":2,"size":536870912,"node":0}]`, refused: true},
		{name: "overflow", dimms: `[{"mem":2,"size":4611686018427387904,"node":0},{"mem":3,"size":4611686018427387904,"node":1}]`, refused: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.base == 0 {
				tc.base = issue629GiB
			}

			d.localConfig["volatile.vm.boot_state"] = fmt.Sprintf(`{"version":1,"memory_topology":{"base":%d,"max":274877906944,"extra":[],"dimms":%s}}`, tc.base, tc.dimms)
			bs, err := d.getBootState()
			require.NoError(t, err)
			err = d.checkBootStateLimits(bs)
			if tc.refused {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

// TestIssue622OlderRecordRefused checks that memory of unknown places isn't given to a guest with NUMA nodes.
func TestIssue622OlderRecordRefused(t *testing.T) {
	issue622RequireStart(t)

	for _, tc := range []struct {
		name     string
		nodes    bool
		extra    string
		stateful bool
		refused  bool

		nothingSaved bool // A start from saved state that finds none.
	}{
		{name: "two-nodes", nodes: true, extra: "[536870912,268435456,268435456]", stateful: true, refused: true},
		{name: "two-nodes-nothing-added", nodes: true, extra: "null", stateful: true},
		{name: "one-node", extra: "[536870912]", stateful: true},
		{name: "full-start", nodes: true, extra: "[536870912,268435456,268435456]"},
		{name: "nothing-saved", nodes: true, extra: "[536870912,268435456,268435456]", nothingSaved: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d, _ := newIssue622Offline(t)
			require.Equal(t, api.ProjectDefaultName, d.project.Name)
			require.NoError(t, d.VolatileSet(map[string]string{"volatile.vm.boot_state": issue622BootState(tc.nodes, issue629GiB, tc.extra)}))
			d.expandedConfig["raw.qemu"] = "-bios none"
			d.expandedConfig["limits.memory"] = "3GiB"
			d.stateful = tc.stateful
			err := d.start(tc.stateful || tc.nothingSaved, nil, nil)
			require.Error(t, err)
			if tc.refused {
				require.ErrorContains(t, err, "An older version added memory to this VM")
				require.NoFileExists(t, d.RunPath()+"/qemu.conf")
			} else {
				// This is as far as it gets without a QEMU. Only a saved guest has the memory of its earlier run.
				conf, err := os.ReadFile(d.RunPath() + "/qemu.conf")
				require.NoError(t, err)
				if tc.stateful {
					require.Contains(t, string(conf), `size = "1024M"`)
				} else {
					require.Contains(t, string(conf), `size = "3072M"`)
				}
			}
		})
	}
}

// issue622RequireStart skips a test that can't start a VM up to its QEMU here.
func issue622RequireStart(t *testing.T) {
	t.Helper()

	if os.Geteuid() != 0 {
		t.Skip("Mounting requires root")
	}

	_, err := os.Stat("/dev/vhost-vsock")
	if err != nil {
		t.Skip("Starting a VM requires /dev/vhost-vsock")
	}
}
