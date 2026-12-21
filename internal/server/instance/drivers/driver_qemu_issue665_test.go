package drivers

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/db"
	dbCluster "github.com/lxc/incus/v7/internal/server/db/cluster"
	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/state"
	"github.com/lxc/incus/v7/shared/osarch"
)

// issue665Guest is a guest that follows the balloon in steps or not at all, and the balloon that QEMU asks it for.
type issue665Guest struct {
	*issue629Memory

	shared  bool  // The VM was started with shared memory.
	step    int64 // What the guest gives back or takes per query-balloon: negative at once, 0 never.
	idle    int   // Number of query-balloon answers before the guest does anything.
	balloon int64 // What QEMU wants in the balloon, which stays the same when memory is added.
	deaf    bool  // QEMU refuses the next balloon command.
	busy    bool  // QEMU answers the next balloon command too late.
}

// target returns the memory that QEMU wants the guest to have, in MiB.
func (g *issue665Guest) target() int64 {
	return (g.installed() - g.balloon) / issue629MiB
}

// reply answers the balloon and memory backend commands, and leaves the rest to the memory model.
func (g *issue665Guest) reply(command string, args map[string]any) (any, bool, error) {
	switch command {
	case "balloon":
		value, ok := args["value"].(float64)
		if !ok {
			return nil, true, errors.New("Invalid balloon size")
		}

		if g.deaf {
			g.deaf = false
			return nil, true, errors.New("balloon refused")
		}

		g.balloon = g.installed() - min(int64(value), g.installed())
		if g.busy {
			g.busy = false
			time.Sleep(2500 * time.Millisecond)
		}

		return map[string]any{}, true, nil
	case "query-balloon":
		step := g.step
		if step < 0 {
			step = g.installed()
		}

		if g.idle > 0 {
			g.idle--
			step = 0
		}

		g.ballooned = min(max(g.balloon, g.ballooned-step), g.ballooned+step)

		return map[string]int64{"actual": g.installed() - g.ballooned}, true, nil
	case "query-memdev":
		memDevs := []map[string]any{}
		for _, object := range g.objects {
			_, share := object.args["share"]
			share = share || (object.args == nil && g.shared)
			memDevs = append(memDevs, map[string]any{"id": object.ID, "size": object.Size, "share": share})
		}

		return memDevs, true, nil
	}

	return g.issue629Memory.reply(command, args)
}

// newIssue665Guest returns the guest of a VM with the given memory on one or two NUMA nodes.
func newIssue665Guest(base int64, nodes int, shared bool) *issue665Guest {
	memory := &issue629Memory{base: base, max: 256 * issue629GiB, objects: issue622Base(nodes)}

	return &issue665Guest{issue629Memory: memory, shared: shared, step: -1}
}

// newIssue665VM returns a running VM without a database.
func newIssue665VM(t *testing.T, name string, guest *issue665Guest) *qemu {
	t.Helper()

	d, model := newIssue581VM(t, name, nil)
	d.localConfig["volatile.vm.boot_state"] = issue581BootState
	model.mu.Lock()
	model.memory = guest.reply
	model.mu.Unlock()

	return d
}

// newIssue665Update returns a function that updates limits.memory of a running VM, and returns the limit that is stored then.
func newIssue665Update(t *testing.T, limit string, guest *issue665Guest) (func(limit string) (string, error), *state.State) {
	t.Helper()

	d, s := issue323QemuFixture(t, false)
	delete(d.expandedConfig, "snapshots.schedule")
	for _, config := range []map[string]string{d.localConfig, d.expandedConfig} {
		if limit != "" {
			config["limits.memory"] = limit
		}

		config["volatile.vm.boot_state"] = issue622BootState(false, 2*issue629GiB, "null")
	}

	require.NoError(t, s.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		return dbCluster.UpdateInstanceConfig(ctx, tx.Tx(), int64(d.id), d.localConfig)
	}))

	require.NoError(t, os.MkdirAll(d.RunPath(), 0o700))
	require.NoError(t, os.MkdirAll(d.LogPath(), 0o700))

	model := &issue581QEMU{devices: map[string]issue581Device{}, memory: guest.reply}
	listener, err := net.Listen("unix", d.monitorPath())
	require.NoError(t, err)
	go func() {
		conn, err := listener.Accept()
		if err == nil {
			model.serve(conn)
		}
	}()

	monitor, err := d.qmpConnect()
	require.NoError(t, err)
	t.Cleanup(func() {
		monitor.Disconnect()
		_ = listener.Close()
	})

	require.Eventually(t, func() bool {
		model.mu.Lock()
		defer model.mu.Unlock()
		return slices.Contains(model.commands, "ringbuf-read")
	}, 10*time.Second, time.Millisecond)
	require.True(t, d.IsRunning())

	return func(limit string) (string, error) {
		config := maps.Clone(d.localConfig)
		delete(config, "limits.memory")
		if limit != "" {
			config["limits.memory"] = limit
		}

		updateErr := d.Update(db.InstanceArgs{Architecture: d.architecture, Config: config, Devices: d.localDevices, Type: instancetype.VM}, true)

		stored := map[string]string{}
		require.NoError(t, s.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
			var err error
			stored, err = dbCluster.GetInstanceConfig(ctx, tx.Tx(), d.id)

			return err
		}))

		require.Equal(t, stored["limits.memory"], d.localConfig["limits.memory"])
		require.Equal(t, stored["limits.memory"], d.expandedConfig["limits.memory"])

		return stored["limits.memory"], updateErr
	}, s
}

// TestIssue665MemoryLimit checks that a running VM is asked for the memory of the limit it keeps, whatever its guest does.
func TestIssue665MemoryLimit(t *testing.T) {
	newIssue581Env(t)

	type step struct {
		limit   string
		step    int64
		idle    int
		refused string
		target  int64 // What QEMU asks the guest for afterwards in MiB.
	}

	for _, tc := range []struct {
		name  string
		limit string // The VM has 2GiB, whatever its limit says.
		setup func(guest *issue665Guest)
		lost  bool // The database refuses the change.
		steps []step
	}{
		{name: "reached", limit: "2GiB", steps: []step{{limit: "1GiB", step: -1, target: 1024}}},
		{name: "slow-guest", limit: "2GiB", steps: []step{
			{limit: "1GiB", step: 16 * issue629MiB, idle: 11, target: 1024}, // It starts at the last look.
			{limit: "512MiB", step: 4096, idle: 1, refused: "taking too long", target: 1024},
			{limit: "2GiB", step: -1, target: 2048},
		}},
		{name: "has-that-size", limit: "1GiB", setup: func(guest *issue665Guest) {
			guest.balloon = issue629GiB // The guest is on its way to 1GiB.
			guest.ballooned = issue629GiB / 2
		}, steps: []step{{limit: "1536MiB", target: 1536}}},
		{name: "added-in-part", limit: "2GiB", setup: func(guest *issue665Guest) { guest.lateError = true }, steps: []step{{limit: "4GiB", step: -1, refused: "late error", target: 2048}}},
		{name: "added-in-part-no-limit", setup: func(guest *issue665Guest) { guest.lateError = true }, steps: []step{{limit: "4GiB", step: -1, refused: "late error", target: 2048}}},
		{name: "late-answer", limit: "2GiB", setup: func(guest *issue665Guest) { guest.busy = true }, steps: []step{{limit: "1GiB", step: -1, refused: "timed out", target: 2048}}},
		{name: "not-saved", limit: "2GiB", lost: true, steps: []step{{limit: "1GiB", step: -1, refused: "not saved", target: 2048}}},
		{name: "unset", limit: "2GiB", steps: []step{{limit: "", step: -1, refused: "cannot be unset", target: 2048}}},
		{name: "too-much", limit: "1GiB", steps: []step{{limit: "1TiB", step: -1, refused: "restart required", target: 2048}}},
		{name: "refused-by-qemu", limit: "1GiB", setup: func(guest *issue665Guest) { guest.deaf = true }, steps: []step{{limit: "1536MiB", step: -1, refused: "balloon refused", target: 2048}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			guest := newIssue665Guest(2*issue629GiB, 1, false)
			if tc.setup != nil {
				tc.setup(guest)
			}

			update, s := newIssue665Update(t, tc.limit, guest)
			if tc.lost {
				require.NoError(t, s.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
					_, err := tx.Tx().ExecContext(ctx, "CREATE TRIGGER issue665 BEFORE UPDATE ON instances BEGIN SELECT RAISE(ABORT, 'not saved'); END")

					return err
				}))
			}

			kept := tc.limit
			for _, step := range tc.steps {
				guest.step = step.step
				guest.idle = step.idle
				limit, err := update(step.limit)
				if step.refused != "" {
					require.ErrorContains(t, err, step.refused)
				} else {
					require.NoError(t, err)
					kept = step.limit
				}

				require.Equal(t, kept, limit)
				require.Equal(t, step.target, guest.target())
			}
		})
	}
}

// TestIssue665MemoryRoom checks that memory for several NUMA nodes is added to all of them or not at all.
func TestIssue665MemoryRoom(t *testing.T) {
	newIssue581Env(t)

	oneNode := &qemuCPUTopology{Sockets: 1, Cores: 2, Threads: 1}

	for _, tc := range []struct {
		name  string
		max   int64
		dimms int
	}{
		{name: "size", max: 1200 * issue629MiB},
		{name: "size-with-added", max: 1400 * issue629MiB, dimms: 1},
		{name: "slots", max: 256 * issue629GiB, dimms: 7},
	} {
		t.Run(tc.name, func(t *testing.T) {
			guest := newIssue665Guest(issue629GiB, 2, false)
			guest.max = tc.max
			d := newIssue665VM(t, "room-"+tc.name, guest)
			monitor, err := d.qmpConnect()
			require.NoError(t, err)
			for range tc.dimms {
				require.NoError(t, d.hotplugMemory(monitor, oneNode, 128*issue629MiB))
			}

			objects := len(guest.objects)
			require.ErrorContains(t, d.hotplugMemory(monitor, issue622TwoNodes(), 76*issue629MiB), "restart required")
			require.Len(t, guest.objects, objects)
			require.Len(t, guest.dimms, tc.dimms)
		})
	}
}

// TestIssue665OtherArchitecture checks that a VM isn't given a limit that needs memory which can't be added to it.
func TestIssue665OtherArchitecture(t *testing.T) {
	newIssue581Env(t)

	guest := newIssue665Guest(issue629GiB, 1, false)
	guest.objects[0].ID = "mach-virt.ram"
	d := newIssue665VM(t, "arm", guest)
	d.architecture = osarch.ARCH_64BIT_ARMV8_LITTLE_ENDIAN
	monitor, err := d.qmpConnect()
	require.NoError(t, err)
	require.ErrorContains(t, d.hotplugMemory(monitor, &qemuCPUTopology{Sockets: 1, Cores: 2, Threads: 1}, issue629GiB), "on this architecture")
}

// TestIssue667SharedMemory checks that memory added to a VM is shared when the memory it was started with is.
func TestIssue667SharedMemory(t *testing.T) {
	newIssue581Env(t)

	for _, nodes := range []int{1, 2} {
		for _, shared := range []bool{true, false} {
			cpuInfo := &qemuCPUTopology{Sockets: 1, Cores: 2, Threads: 1}
			if nodes == 2 {
				cpuInfo = issue622TwoNodes()
			}

			dimms := []qemuDIMM{}
			for node := range nodes {
				dimms = append(dimms, qemuDIMM{Mem: nodes + node, Size: issue629GiB, Node: node, Slot: node, Addr: uint64(4+node) * uint64(issue629GiB)})
			}

			for name, topology := range map[string]*qemuMemoryTopology{
				"hotplug": nil,
				"places":  {Base: issue629GiB, DIMMs: dimms},
				"sizes":   {Base: issue629GiB, Extra: []int64{issue629GiB}},
			} {
				t.Run(fmt.Sprintf("%s-%d-%v", name, nodes, shared), func(t *testing.T) {
					guest := newIssue665Guest(issue629GiB, nodes, shared)
					d := newIssue665VM(t, fmt.Sprintf("%s-%d-%v", name, nodes, shared), guest)
					monitor, err := d.qmpConnect()
					require.NoError(t, err)
					if topology == nil {
						require.NoError(t, d.hotplugMemory(monitor, cpuInfo, 2*issue629GiB))
					} else {
						require.NoError(t, d.restoreMemory(monitor, cpuInfo, topology))
					}

					require.Len(t, guest.dimms, nodes)
					for _, object := range guest.objects[nodes:] {
						if shared {
							require.Equal(t, "memory-backend-memfd", object.args["qom-type"])
							require.Equal(t, true, object.args["share"])
						} else {
							require.Equal(t, "memory-backend-ram", object.args["qom-type"])
							require.NotContains(t, object.args, "share")
						}
					}
				})
			}
		}
	}
}

// TestIssue667UnknownMemory checks that no memory is added to a VM when nothing tells whether it has to be shared.
func TestIssue667UnknownMemory(t *testing.T) {
	newIssue581Env(t)

	guest := newIssue665Guest(issue629GiB, 1, true)
	guest.objects = nil
	d := newIssue665VM(t, "unknown", guest)
	monitor, err := d.qmpConnect()
	require.NoError(t, err)

	cpuInfo := &qemuCPUTopology{Sockets: 1, Cores: 2, Threads: 1}
	require.NoError(t, d.restoreMemory(monitor, cpuInfo, &qemuMemoryTopology{Base: issue629GiB, DIMMs: []qemuDIMM{}}))
	require.ErrorContains(t, d.hotplugMemory(monitor, cpuInfo, issue629GiB), "Failed to find the memory")
	require.ErrorContains(t, d.restoreMemory(monitor, cpuInfo, &qemuMemoryTopology{Base: issue629GiB, DIMMs: []qemuDIMM{{Mem: 1, Size: issue629GiB}}}), "Failed to find the memory")
	require.Empty(t, guest.objects)
}

// TestIssue667AttachShare checks that a virtiofs share is refused while the VM has added memory that isn't shared.
func TestIssue667AttachShare(t *testing.T) {
	newIssue581Env(t)

	for _, plugged := range []bool{true, false} {
		t.Run(fmt.Sprintf("plugged-%v", plugged), func(t *testing.T) {
			guest := newIssue665Guest(issue629GiB, 1, true)
			guest.objects = append(guest.objects, issue629Object{ID: "mem1", Size: issue629GiB, args: map[string]any{}})
			if plugged {
				guest.dimms = []issue629DIMM{{ID: "dimm0", Memdev: "/objects/mem1", Size: issue629GiB, Hotplugged: true}}
			}

			err := newIssue665VM(t, fmt.Sprintf("attach-%v", plugged), guest).deviceAttachPath("share", nil, deviceConfig.MountEntryItem{DevName: "share"})
			if plugged {
				require.ErrorContains(t, err, "without shared memory")
			} else {
				require.ErrorContains(t, err, "Failed to call monitor hook")
			}
		})
	}
}

// TestIssue666BootStateLimits checks that a VM of a restricted project can continue with all memory it was given, up to the project's limit.
func TestIssue666BootStateLimits(t *testing.T) {
	d, _ := newIssue622Offline(t)

	for _, tc := range []struct {
		name    string
		limit   string
		project string
		base    int64
		added   string
		refused bool
	}{
		{name: "lowered", limit: "1GiB", base: 2048, added: `"dimms":[]`},
		{name: "rounded", limit: "1100MiB", base: 1024, added: `"dimms":[{"mem":1,"size":134217728}]`},
		{name: "raised-and-lowered", limit: "1536MiB", base: 1024, added: `"dimms":[{"mem":1,"size":1073741824}]`},
		{name: "sizes-only", limit: "1100MiB", base: 1024, added: `"extra":[134217728]`},
		{name: "at-project-limit", limit: "1GiB", project: "3GiB", base: 2048, added: `"dimms":[{"mem":1,"size":1073741824}]`},
		{name: "over-project-limit", limit: "1GiB", project: "3GiB", base: 2049, added: `"dimms":[{"mem":1,"size":1073741824}]`, refused: true},
		{name: "over-once-rounded-up", limit: "1200MiB", project: "1200MiB", base: 1024, added: `"extra":[135266304]`, refused: true},
		{name: "whole-MiB-rounded-up", limit: "1152MiB", project: "1152MiB", base: 1024, added: `"extra":[134217729]`},
		{name: "negative", limit: "1GiB", base: 1024, added: `"dimms":[{"mem":1,"size":-134217728}]`, refused: true},
		{name: "negative-size-only", limit: "1GiB", base: 1024, added: `"extra":[-134217728]`, refused: true},
		{name: "no-base", limit: "1GiB", base: 0, added: `"dimms":[]`, refused: true},
		{name: "overflow", limit: "1GiB", base: 1024, added: `"dimms":[{"mem":1,"size":9223372036854775807}]`, refused: true},
		{name: "overflow-size-only", limit: "1GiB", base: 1024, added: `"extra":[9223372036854775807]`, refused: true},
		{name: "invalid-project-limit", limit: "1GiB", project: "much", base: 1024, added: `"dimms":[]`, refused: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d.project.Config = map[string]string{"restricted": "true"}
			if tc.project != "" {
				d.project.Config["limits.memory"] = tc.project
			}

			d.expandedConfig["limits.memory"] = tc.limit
			d.localConfig["volatile.vm.boot_state"] = fmt.Sprintf(`{"version":1,"memory_topology":{"base":%d,"max":274877906944,%s}}`, tc.base*issue629MiB, tc.added)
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
