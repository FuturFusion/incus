package drivers

import (
	"context"
	"maps"
	"net"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	internalInstance "github.com/lxc/incus/v7/internal/instance"
	"github.com/lxc/incus/v7/internal/server/db"
	dbCluster "github.com/lxc/incus/v7/internal/server/db/cluster"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/drivers/qmp"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
)

const issue802Key = "volatile.vm.boot_state"

// issue802VM returns a running VM with its record in a real database, its QEMU model and its monitor.
func issue802VM(t *testing.T, reply func(string, map[string]any) (any, bool, error)) (*qemu, *issue581QEMU, *qmp.Monitor) {
	t.Helper()
	newIssue581Env(t)
	d, s := issue323QemuFixture(t, false)
	delete(d.expandedConfig, "snapshots.schedule")
	for _, config := range []map[string]string{d.localConfig, d.expandedConfig} {
		config["limits.memory"] = "2GiB"
		config[issue802Key] = issue622BootState(false, 2*issue629GiB, "null")
	}

	require.NoError(t, s.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		return dbCluster.UpdateInstanceConfig(ctx, tx.Tx(), int64(d.id), d.localConfig)
	}))

	require.NoError(t, os.MkdirAll(d.RunPath(), 0o700))
	require.NoError(t, os.MkdirAll(d.LogPath(), 0o700))
	model := &issue581QEMU{devices: map[string]issue581Device{}, memory: reply}
	listener, err := net.Listen("unix", d.monitorPath())
	require.NoError(t, err)
	t.Cleanup(func() { _ = listener.Close() })
	go func() {
		conn, err := listener.Accept()
		if err == nil {
			model.serve(conn)
		}
	}()

	monitor, err := d.qmpConnect()
	require.NoError(t, err)
	t.Cleanup(monitor.Disconnect)
	require.Eventually(t, func() bool {
		model.mu.Lock()
		defer model.mu.Unlock()
		return slices.Contains(model.commands, "ringbuf-read")
	}, 10*time.Second, time.Millisecond)

	require.True(t, d.IsRunning())
	return d, model, monitor
}

// issue802Reload loads the VM again from the database.
func issue802Reload(t *testing.T, d *qemu) *qemu {
	t.Helper()
	inst, err := instance.LoadByProjectAndName(d.state, d.project.Name, d.name)
	require.NoError(t, err)
	vm, ok := inst.(*qemu)
	require.True(t, ok)
	return vm
}

// issue802State returns the boot state of an instance copy.
func issue802State(t *testing.T, d *qemu) *qemuBootState {
	t.Helper()
	bs, err := d.getBootState()
	require.NoError(t, err)
	return bs
}

// issue802During runs run until QEMU gets command, has write record another part meanwhile, and then lets run finish.
func issue802During(t *testing.T, model *issue581QEMU, command string, run func() error, write func()) {
	t.Helper()
	ready := make(chan struct{})
	resume := make(chan struct{})
	model.mu.Lock()
	reply := model.memory
	model.memory = func(cmd string, args map[string]any) (any, bool, error) {
		if cmd == command {
			model.memory = reply
			close(ready)
			<-resume
		}

		return reply(cmd, args)
	}

	model.mu.Unlock()
	done := make(chan error, 1)
	go func() { done <- run() }()

	select {
	case <-ready:
		defer func() {
			close(resume)
			require.NoError(t, <-done)
		}()

		write()
	case err := <-done:
		close(resume)
		require.NoError(t, err)
		t.Fatalf("Operation finished before %s", command)
	case <-time.After(10 * time.Second):
		close(resume)
		t.Fatalf("Timed out waiting for %s", command)
	}
}

// TestIssue802Memory checks that an update records added memory on the boot state as stored, keeping what others recorded meanwhile.
func TestIssue802Memory(t *testing.T) {
	for _, when := range []string{"before", "balloon"} {
		t.Run(when, func(t *testing.T) {
			guest := newIssue665Guest(2*issue629GiB, 1, false)
			d, model, _ := issue802VM(t, guest.reply)
			writer := issue802Reload(t, d)
			bs := issue802State(t, writer)
			bs.CPUCount = 3
			bs.Devices = &qemuDeviceLayout{RootPorts: 13, PCIe: map[string]int{"dev-incus_eth0": 5}}
			require.NoError(t, writer.saveBootState(*bs))

			config := maps.Clone(d.localConfig)
			config["limits.memory"] = "3GiB"
			update := func() error {
				return d.Update(db.InstanceArgs{Architecture: d.architecture, Config: config, Devices: d.localDevices, Type: instancetype.VM}, true)
			}

			port := 5
			if when == "balloon" {
				port = 6
				issue802During(t, model, "balloon", update, func() {
					latest := issue802Reload(t, writer)
					record := issue802State(t, latest)
					require.Len(t, record.MemoryTopology.DIMMs, 1)
					require.Equal(t, 3, record.CPUCount)
					require.NotNil(t, record.Devices)
					require.Equal(t, 5, record.Devices.PCIe["dev-incus_eth0"])
					record.Devices = &qemuDeviceLayout{RootPorts: 13, PCIe: map[string]int{"dev-incus_eth0": port}}
					require.NoError(t, latest.saveBootState(*record))
				})
			} else {
				require.NoError(t, update())
			}

			got := issue802State(t, issue802Reload(t, d))
			require.Equal(t, 3, got.CPUCount)
			require.NotNil(t, got.Devices)
			require.Equal(t, port, got.Devices.PCIe["dev-incus_eth0"])
			require.Equal(t, []qemuDIMM{{Mem: 1, Size: issue629GiB, Addr: 4 << 30}}, got.MemoryTopology.DIMMs)
		})
	}
}

// TestIssue802CPU checks that a vCPU count is recorded on the boot state as stored, and that an unchanged one gives the instance the stored record.
func TestIssue802CPU(t *testing.T) {
	reply := func(cmd string, _ map[string]any) (any, bool, error) {
		if cmd != "query-hotpluggable-cpus" {
			return nil, false, nil
		}

		return []qmp.HotpluggableCPU{{QOMPath: "/machine/peripheral/cpu1"}, {QOMPath: "/machine/cpu0"}, {}}, true, nil
	}

	d, model, monitor := issue802VM(t, reply)
	writer := issue802Reload(t, d)
	bs := issue802State(t, writer)
	bs.CPUCount = 3
	require.NoError(t, writer.saveBootState(*bs))

	driverStatusesMu.Lock()
	old := driverStatuses
	driverStatuses = map[instancetype.Type]*DriverStatus{
		instancetype.VM: {Info: instance.Info{Features: map[string]any{"cpu_hotplug": true}}},
	}

	driverStatusesMu.Unlock()
	t.Cleanup(func() {
		driverStatusesMu.Lock()
		driverStatuses = old
		driverStatusesMu.Unlock()
	})

	handler := d.getMonitorEventHandler()
	issue802During(t, model, "query-hotpluggable-cpus", func() error {
		handler(qmp.EventDeviceDeleted, map[string]any{"device": "cpu2"})
		return nil
	}, func() {
		bs.MemoryTopology.Extra = []int64{issue629GiB}
		bs.MemoryTopology.DIMMs = []qemuDIMM{{Mem: 1, Size: issue629GiB, Addr: 4 << 30}}
		require.NoError(t, writer.saveBootState(*bs))
	})

	stored := issue802Reload(t, d)
	got := issue802State(t, stored)
	require.Zero(t, got.CPUCount)
	require.Equal(t, bs.MemoryTopology, got.MemoryTopology)

	// The original receiver already counts two CPUs but has never seen the DIMM.
	require.NotEqual(t, stored.localConfig[issue802Key], d.localConfig[issue802Key])
	_, err := d.state.DB.Cluster.ExecContext(context.Background(), `CREATE TRIGGER issue802 BEFORE INSERT ON instances_config
		WHEN NEW.key = 'volatile.vm.boot_state' BEGIN SELECT RAISE(ABORT, 'unexpected boot state write'); END`)
	require.NoError(t, err)
	require.NoError(t, d.saveCPUCount(monitor))
	require.Equal(t, stored.localConfig[issue802Key], d.localConfig[issue802Key])
	require.Equal(t, stored.localConfig[issue802Key], d.expandedConfig[issue802Key])
}

// TestIssue802Cleared checks that the device addresses of an earlier copy don't bring back a boot state that was removed.
func TestIssue802Cleared(t *testing.T) {
	d, _, _ := issue802VM(t, nil)
	require.NoError(t, d.VolatileSet(map[string]string{"volatile.vm.definition": "old", "volatile.vm.hotplug.memory": "{}"}))
	clearKeys := map[string]string{}
	for _, key := range internalInstance.VMBootStateKeys() {
		clearKeys[key] = ""
	}

	require.NoError(t, issue802Reload(t, d).VolatileSet(clearKeys))
	require.NoError(t, d.saveDeviceLayout())
	for _, config := range []map[string]string{issue802Reload(t, d).localConfig, d.localConfig, d.expandedConfig} {
		for key := range clearKeys {
			require.NotContains(t, config, key)
		}
	}
}

// TestIssue802LegacyRepair checks that the record of an older version is completed when the device addresses didn't change.
func TestIssue802LegacyRepair(t *testing.T) {
	newIssue581Env(t)
	d, model := newIssue581VM(t, "vm", nil)
	d.localConfig[issue802Key] = issue622BootState(false, 2*issue629GiB, "[1073741824]")
	bs := issue802State(t, d)
	bs.Devices = &qemuDeviceLayout{}
	require.NoError(t, d.saveBootState(*bs))

	memory := &issue629Memory{dimms: []issue629DIMM{{Memdev: "/objects/mem1", Size: issue629GiB, Hotplugged: true, Addr: 4 << 30}}}
	model.mu.Lock()
	model.memory = memory.reply
	model.mu.Unlock()

	require.NoError(t, d.saveDeviceLayout())
	require.Equal(t, []qemuDIMM{{Mem: 1, Size: issue629GiB, Addr: 4 << 30}}, issue802State(t, d).MemoryTopology.DIMMs)
	require.NoError(t, d.saveDeviceLayout())

	model.mu.Lock()
	defer model.mu.Unlock()
	queries := 0
	for _, cmd := range model.commands {
		if cmd == "query-memory-devices" {
			queries++
		}
	}

	require.Equal(t, 1, queries)
}
