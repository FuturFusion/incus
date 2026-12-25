package main

import (
	"encoding/json"
	"fmt"
	"maps"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/suite"

	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/drivers/qmp"
)

// issue802BootStateSuite has the helpers of issue581BootStateSuite without running its tests.
type issue802BootStateSuite issue581BootStateSuite

// TestIssue802BootStateSuite runs the tests of boot state parts recorded by several writers at once.
func TestIssue802BootStateSuite(t *testing.T) {
	suite.Run(t, &issue802BootStateSuite{})
}

// base returns the suite with the helpers of issue581BootStateSuite.
func (s *issue802BootStateSuite) base() *issue581BootStateSuite {
	return (*issue581BootStateSuite)(s)
}

// issue802BootState returns a boot state with eth0 in the given root port and, if added, the vCPUs and memory of an update.
func issue802BootState(port int, added bool) string {
	cpuCount := ""
	memory := `{"base":1073741824,"max":4294967296,"extra":null}`
	if added {
		cpuCount = `"cpu_count":3,`
		memory = `{"base":1073741824,"max":4294967296,"extra":[1073741824],"dimms":[{"mem":1,"size":1073741824,"node":0,"slot":0,"addr":4294967296}]}`
	}

	return fmt.Sprintf(`{"version":1,"cpu_type":"host","cpu_topology":{"sockets":1,"cores":1,"threads":1,"explicit":false},"max_cpus":3,%s"machine_type":"pc-q35-11.1","memory_topology":%s,"devices":{"root_ports":13,"pcie":{"dev-incus_eth0":%d}}}`, cpuCount, memory, port)
}

// withCD creates the VM with the given boot state and the agent's disk "cd".
func (s *issue802BootStateSuite) withCD(bootState string) instance.Instance {
	inst := s.base().createVM("v1", bootState, false)
	devices := inst.LocalDevices().Clone()
	devices["cd"] = deviceConfig.Device{"type": "disk", "source": "agent:config"}
	s.Req.NoError(s.base().update(inst, maps.Clone(inst.LocalConfig()), devices, true))

	return s.base().load("v1")
}

// run gives the VM a QEMU monitor whose guest ejects "cd", and whose first query of eth0's port waits for release after closing reached.
func (s *issue802BootStateSuite) run(inst instance.Instance, reached chan<- struct{}, release <-chan struct{}) {
	monitorPath := filepath.Join(inst.RunPath(), "qemu.monitor")
	s.Req.NoError(os.MkdirAll(inst.RunPath(), 0o700))
	listener, err := net.Listen("unix", monitorPath)
	s.Req.NoError(err)

	go func() {
		conn, err := listener.Accept()
		if err != nil {
			return
		}

		defer func() { _ = conn.Close() }()

		enc := json.NewEncoder(conn)
		dec := json.NewDecoder(conn)
		eject := true
		held := false
		err = enc.Encode(map[string]any{"QMP": map[string]any{"version": map[string]any{}, "capabilities": []string{"oob"}}})
		for err == nil {
			var req struct {
				Execute   string         `json:"execute"`
				Arguments map[string]any `json:"arguments"`
				ID        any            `json:"id"`
			}

			err = dec.Decode(&req)
			if err != nil {
				return
			}

			var ret any = map[string]any{}
			switch req.Execute {
			case "query-status":
				ret = map[string]any{"status": "running", "running": true}
			case "query-fdsets", "query-named-block-nodes":
				ret = []any{}
			case "ringbuf-read":
				ret = ""
			case "qom-list":
				ret = []map[string]string{{"name": "dev-incus_eth0", "type": "child<virtio-net-pci>"}, {"name": "qemu_pcie12", "type": "child<pcie-root-port>"}}
			case "qom-get":
				ret = 0
				if req.Arguments["property"] == "parent_bus" {
					if !held {
						held = true
						close(reached)
						select {
						case <-release:
						case <-time.After(30 * time.Second):
						}
					}

					ret = "/machine/peripheral/qemu_pcie5/qemu_pcie5"
				}
			}

			err = enc.Encode(map[string]any{"return": ret, "id": req.ID})

			// The guest ejects the disk "cd" once, when the monitor asks for its first status.
			if err == nil && eject && req.Execute == "query-status" {
				eject = false
				err = enc.Encode(map[string]any{"event": qmp.EventDiskEjected, "data": map[string]any{"id": "dev-incus_cd", "tray-open": true}})
			}
		}
	}()

	s.T().Cleanup(func() {
		monitor, err := qmp.Connect(monitorPath, "", nil, "", nil)
		if err == nil {
			monitor.Disconnect()
		}

		_ = listener.Close()
	})

	s.Req.True(s.base().load(inst.Name()).IsRunning())
}

// TestEjectKeepsUpdate checks that an eject keeps the vCPUs and memory that an update recorded while the disk was being detached.
func (s *issue802BootStateSuite) TestEjectKeepsUpdate() {
	inst := s.withCD(issue802BootState(4, false))
	writer := s.base().load("v1")
	reached := make(chan struct{})
	release := make(chan struct{})
	s.run(inst, reached, release)

	// The eject has loaded the instance and asks QEMU for the device addresses.
	select {
	case <-reached:
	case <-time.After(10 * time.Second):
		close(release)
		s.Req.FailNow("The eject didn't ask for the device addresses")
	}

	err := writer.VolatileSet(map[string]string{issue581Key: issue802BootState(4, true), "volatile.vm.hotplug.memory": "{}"})
	close(release)
	s.Req.NoError(err)

	s.Req.Eventually(func() bool { return s.base().load("v1").LocalConfig()[issue581Key] != issue802BootState(4, true) }, 10*time.Second, 10*time.Millisecond)
	config := s.base().load("v1").LocalConfig()
	s.JSONEq(issue802BootState(5, true), config[issue581Key])
	s.NotContains(config, issue581LegacyKey)
	s.NotContains(config, "volatile.vm.hotplug.memory")
}

// TestUpdateKeepsEject checks that an update keeps the device addresses that an eject recorded after the update loaded the instance.
func (s *issue802BootStateSuite) TestUpdateKeepsEject() {
	// The instance is loaded before the guest ejects the disk.
	inst := s.base().run(s.withCD(issue581BootState(4)), true, 5)
	s.Req.Eventually(func() bool { return s.base().load("v1").LocalConfig()[issue581Key] != issue581BootState(4) }, 10*time.Second, 10*time.Millisecond)
	s.Req.Equal(issue581BootState(4), inst.LocalConfig()[issue581Key])

	config := maps.Clone(inst.LocalConfig())
	config["user.marker"] = "yes"
	s.Req.NoError(s.base().update(inst, config, inst.LocalDevices().Clone(), true))

	// The instance and the config it was given have the stored record too.
	stored := s.base().load("v1").LocalConfig()
	s.Equal("yes", stored["user.marker"])
	for _, values := range []map[string]string{stored, inst.LocalConfig(), inst.ExpandedConfig(), config} {
		s.JSONEq(issue581BootState(5), values[issue581Key])
		s.NotContains(values, issue581LegacyKey)
	}
}

// TestDeviceChangeKeepsCPUs checks that a device change records its addresses on the boot state as stored, not on the instance's earlier copy.
func (s *issue802BootStateSuite) TestDeviceChangeKeepsCPUs() {
	inst := s.base().run(s.base().createVM("v1", issue802BootState(4, false), false), false, 6)
	s.Req.NoError(s.base().load("v1").VolatileSet(map[string]string{issue581Key: issue802BootState(4, true)}))

	devices := inst.LocalDevices().Clone()
	devices["n"] = deviceConfig.Device{"type": "none"}
	s.Req.NoError(s.base().update(inst, maps.Clone(inst.LocalConfig()), devices, true))
	s.JSONEq(issue802BootState(6, true), s.base().load("v1").LocalConfig()[issue581Key])
}
