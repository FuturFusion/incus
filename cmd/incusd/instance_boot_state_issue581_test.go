package main

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/suite"

	"github.com/lxc/incus/v7/internal/server/db"
	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/drivers/qmp"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/shared/api"
)

type issue581BootStateSuite struct {
	daemonTestSuite
}

// TestIssue581BootStateSuite runs the tests of the device addresses recorded in the boot state of a VM.
func TestIssue581BootStateSuite(t *testing.T) {
	suite.Run(t, &issue581BootStateSuite{})
}

const issue581Key = "volatile.vm.boot_state"

// issue581LegacyKey is a boot state key of older versions, which goes wherever the current one goes.
const issue581LegacyKey = "volatile.vm.definition"

// issue581BootState returns a boot state with the NIC eth0 in the given root port.
func issue581BootState(port int) string {
	return fmt.Sprintf(`{"version":1,"cpu_type":"host","cpu_topology":null,"max_cpus":3,"machine_type":"pc-q35-11.1","memory_topology":null,"devices":{"root_ports":13,"pcie":{"dev-incus_eth0":%d}}}`, port)
}

// createVM creates a migratable VM with the given boot state and its volume record.
func (s *issue581BootStateSuite) createVM(name string, bootState string, stateful bool) instance.Instance {
	st := s.d.State()
	st.InstanceTypes = map[instancetype.Type]error{instancetype.Container: nil, instancetype.VM: nil}

	config := map[string]string{"migration.stateful": "true"}
	if bootState != "" {
		config[issue581Key] = bootState
		config[issue581LegacyKey] = "legacy-" + name
	}

	err := st.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		poolID, err := tx.GetStoragePoolID(ctx, daemonTestSuiteDefaultStoragePool)
		if err != nil {
			return err
		}

		_, err = tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, name, "", db.StoragePoolVolumeTypeVM, poolID, nil, db.StoragePoolVolumeContentTypeBlock, time.Now())

		return err
	})
	s.Req.NoError(err)

	root := deviceConfig.Device{"type": "disk", "path": "/", "pool": daemonTestSuiteDefaultStoragePool}
	inst, op, _, err := instance.CreateInternal(st, db.InstanceArgs{Type: instancetype.VM, Name: name, Config: config, Devices: deviceConfig.Devices{"root": root}, Stateful: stateful}, nil, true, true, false)
	s.Req.NoError(err)
	op.Done(nil)

	return s.load(inst.Name())
}

// load reloads an instance from the database.
func (s *issue581BootStateSuite) load(name string) instance.Instance {
	inst, err := instance.LoadByProjectAndName(s.d.State(), api.ProjectDefaultName, name)
	s.Req.NoError(err)

	return inst
}

// run gives the VM a QEMU monitor that reports eth0 in the next of the given root ports each time it is asked, the last one repeated.
func (s *issue581BootStateSuite) run(inst instance.Instance, eject bool, ports ...int) instance.Instance {
	monitorPath := filepath.Join(inst.RunPath(), "qemu.monitor")
	s.Req.NoError(os.MkdirAll(inst.RunPath(), 0o700))
	listener, err := net.Listen("unix", monitorPath)
	s.Req.NoError(err)

	var queries atomic.Int32
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			return
		}

		defer func() { _ = conn.Close() }()

		enc := json.NewEncoder(conn)
		dec := json.NewDecoder(conn)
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
				ids := []map[string]string{{"name": "dev-incus_eth0", "type": "child<virtio-net-pci>"}}
				for i := range 13 {
					ids = append(ids, map[string]string{"name": fmt.Sprintf("qemu_pcie%d", i), "type": "child<pcie-root-port>"})
				}

				ret = ids
			case "qom-get":
				ret = 0
				if req.Arguments["property"] == "parent_bus" {
					ret = fmt.Sprintf("/machine/peripheral/qemu_pcie%[1]d/qemu_pcie%[1]d", ports[min(int(queries.Add(1)), len(ports))-1])
				}
			}

			err = enc.Encode(map[string]any{"return": ret, "id": req.ID})

			// The guest ejects the disk "cd" once, when the monitor asks for its first status.
			if err == nil && eject && req.Execute == "query-status" {
				eject = false
				err = enc.Encode(map[string]any{"event": "DEVICE_TRAY_MOVED", "data": map[string]any{"id": "dev-incus_cd", "tray-open": true}})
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

	inst = s.load(inst.Name())
	s.Req.True(inst.IsRunning())

	return inst
}

// update applies new local devices and config to an instance.
func (s *issue581BootStateSuite) update(inst instance.Instance, config map[string]string, devices deviceConfig.Devices, userRequested bool) error {
	return inst.Update(db.InstanceArgs{
		Type:         inst.Type(),
		Architecture: inst.Architecture(),
		Profiles:     inst.Profiles(),
		Config:       config,
		Devices:      devices,
		Name:         inst.Name(),
		Project:      api.ProjectDefaultName,
	}, userRequested)
}

// TestRunningDeviceChange checks that a device change of a running VM records the addresses and keeps the rest of the boot state.
func (s *issue581BootStateSuite) TestRunningDeviceChange() {
	inst := s.run(s.createVM("v1", issue581BootState(4), false), false, 5, 6)

	devices := inst.LocalDevices().Clone()
	devices["n"] = deviceConfig.Device{"type": "none"}
	s.Req.NoError(s.update(inst, maps.Clone(inst.LocalConfig()), devices, true))
	s.JSONEq(issue581BootState(5), s.load("v1").LocalConfig()[issue581Key], "after adding a device")

	inst = s.load("v1")
	devices = inst.LocalDevices().Clone()
	delete(devices, "n")
	s.Req.NoError(s.update(inst, maps.Clone(inst.LocalConfig()), devices, true))
	s.JSONEq(issue581BootState(6), s.load("v1").LocalConfig()[issue581Key], "after removing a device")
}

// TestFailedDeviceRemoval checks that an update failing between its device changes records the addresses it left.
func (s *issue581BootStateSuite) TestFailedDeviceRemoval() {
	inst := s.createVM("v1", issue581BootState(4), false)
	devices := inst.LocalDevices().Clone()
	devices["n"] = deviceConfig.Device{"type": "none"}
	config := maps.Clone(inst.LocalConfig())
	config["volatile.n.hwaddr"] = "00:16:3e:00:00:01"
	s.Req.NoError(s.update(inst, config, devices, true))
	_, err := s.d.State().DB.Cluster.ExecContext(context.Background(), "CREATE TRIGGER fail_reset BEFORE DELETE ON instances_config WHEN OLD.key = 'volatile.n.hwaddr' BEGIN SELECT RAISE(ABORT, 'marker-reset'); END")
	s.Req.NoError(err)

	inst = s.run(inst, false, 5)
	devices = inst.LocalDevices().Clone()
	delete(devices, "n")
	s.Req.ErrorContains(s.update(inst, maps.Clone(inst.LocalConfig()), devices, true), "marker-reset")
	s.JSONEq(issue581BootState(5), s.load("v1").LocalConfig()[issue581Key])
}

// TestFailedDeviceChange checks that a failed update records the addresses its reverted device changes left.
func (s *issue581BootStateSuite) TestFailedDeviceChange() {
	inst := s.run(s.createVM("v1", issue581BootState(4), false), false, 5, 6)
	_, err := s.d.State().DB.Cluster.ExecContext(context.Background(), "CREATE TRIGGER fail_write BEFORE INSERT ON instances_config WHEN NEW.key = 'user.marker' BEGIN SELECT RAISE(ABORT, 'marker-write'); END")
	s.Req.NoError(err)

	config := maps.Clone(inst.LocalConfig())
	config["user.marker"] = "yes"
	devices := inst.LocalDevices().Clone()
	devices["n"] = deviceConfig.Device{"type": "none"}
	s.Req.ErrorContains(s.update(inst, config, devices, true), "marker-write")

	stored := s.load("v1")
	s.NotContains(stored.LocalDevices(), "n")
	s.JSONEq(issue581BootState(6), stored.LocalConfig()[issue581Key])
}

// TestEject checks that a disk ejected by the guest records the addresses of the others, and is recorded as detached.
func (s *issue581BootStateSuite) TestEject() {
	inst := s.createVM("v1", issue581BootState(4), false)
	devices := inst.LocalDevices().Clone()
	devices["cd"] = deviceConfig.Device{"type": "disk", "source": "agent:config"}
	s.Req.NoError(s.update(inst, maps.Clone(inst.LocalConfig()), devices, true))

	s.run(s.load("v1"), true, 5)
	s.Req.Eventually(func() bool { return s.load("v1").LocalConfig()[issue581Key] != issue581BootState(4) }, 10*time.Second, 10*time.Millisecond)
	config := s.load("v1").LocalConfig()
	s.JSONEq(issue581BootState(5), config[issue581Key])
	s.Equal("true", config["volatile.vm.needs_reset"])

	// Live migration refuses a disk of the host, so that one has no addresses to record.
	imagePath := filepath.Join(s.T().TempDir(), "cd.iso")
	s.Req.NoError(os.WriteFile(imagePath, make([]byte, 2048), 0o600))
	inst = s.createVM("v2", issue581BootState(4), false)
	config = maps.Clone(inst.LocalConfig())
	delete(config, "migration.stateful")
	devices = inst.LocalDevices().Clone()
	devices["cd"] = deviceConfig.Device{"type": "disk", "source": imagePath}
	s.Req.NoError(s.update(inst, config, devices, true))

	s.run(s.load("v2"), true, 5)
	s.Req.Eventually(func() bool { return s.load("v2").LocalDevices()["cd"]["attached"] == "false" }, 10*time.Second, 10*time.Millisecond)
}

// TestUpdateBootState checks which updates can change the boot state.
func (s *issue581BootStateSuite) TestUpdateBootState() {
	for _, tc := range []struct {
		name          string
		running       bool
		stateful      bool
		userRequested bool
		takes         bool
	}{
		{name: "running", running: true, userRequested: true},
		{name: "running-internal", running: true},
		{name: "saved-state", stateful: true, userRequested: true},
		{name: "snapshot-restore", stateful: true, takes: true},
		{name: "stopped", userRequested: true, takes: true},
	} {
		for _, stale := range []string{"", issue581BootState(9)} {
			name := fmt.Sprintf("%s-%t", tc.name, stale != "")
			s.Run(name, func() {
				current := issue581BootState(4)
				inst := s.createVM(name, current, tc.stateful)
				if tc.running {
					inst = s.run(inst, false, 4)
				}

				config := maps.Clone(inst.LocalConfig())
				delete(config, issue581Key)
				delete(config, issue581LegacyKey)
				if stale != "" {
					config[issue581Key] = stale
				}

				config["user.marker"] = "yes"
				s.Require().NoError(s.update(inst, config, inst.LocalDevices().Clone(), tc.userRequested))

				want, wantLegacy := current, "legacy-"+name
				if tc.takes {
					want, wantLegacy = stale, ""
				}

				stored := s.load(name).LocalConfig()
				s.Equal("yes", stored["user.marker"])
				s.Equal(want, stored[issue581Key])
				s.Equal(wantLegacy, stored[issue581LegacyKey])
			})
		}
	}
}

// TestUpdateReusedConfig checks that an update leaves the caller the live config, as a host shutdown uses it for a second one.
func (s *issue581BootStateSuite) TestUpdateReusedConfig() {
	inst := s.createVM("v1", issue581BootState(4), true)
	config := inst.LocalConfig()
	s.Req.NoError(s.update(inst, config, inst.LocalDevices().Clone(), true))
	s.Req.NoError(inst.VolatileSet(map[string]string{issue581Key: issue581BootState(5)}))
	s.Req.NoError(s.update(inst, config, inst.LocalDevices().Clone(), false))
	s.Equal(issue581BootState(5), s.load("v1").LocalConfig()[issue581Key])
}

// TestStatefulRefresh checks that a refresh with saved state brings the boot state the state was saved with.
func (s *issue581BootStateSuite) TestStatefulRefresh() {
	for _, tc := range []struct {
		name            string
		source          string
		sourceStateful  bool
		targetStateful  bool
		want            string
		refreshStateful bool
	}{
		{name: "source", source: issue581BootState(5), sourceStateful: true, refreshStateful: true, want: issue581BootState(5)},
		{name: "source-again", source: issue581BootState(5), sourceStateful: true, targetStateful: true, refreshStateful: true, want: issue581BootState(5)},
		{name: "source-without", sourceStateful: true, refreshStateful: true},
		{name: "stateless", source: issue581BootState(5), want: issue581BootState(4)},
		{name: "stateless-over-state", source: issue581BootState(5), targetStateful: true, want: issue581BootState(4)},
	} {
		s.Run(tc.name, func() {
			source := s.createVM("src-"+tc.name, tc.source, tc.sourceStateful)
			target := s.createVM("dst-"+tc.name, issue581BootState(4), tc.targetStateful)

			_, err := instanceCreateAsCopy(s.d.State(), instanceCreateAsCopyOpts{
				sourceInstance: source,
				targetInstance: db.InstanceArgs{
					Project:  api.ProjectDefaultName,
					Name:     target.Name(),
					Type:     instancetype.VM,
					Config:   maps.Clone(source.LocalConfig()),
					Devices:  target.LocalDevices().Clone(),
					Stateful: tc.refreshStateful,
				},
				instanceOnly: true,
				refresh:      true,
			}, &operations.Operation{})
			s.Require().NoError(err)

			stored := s.load(target.Name())
			s.Equal(tc.refreshStateful, stored.IsStateful())
			s.Equal(tc.want, stored.LocalConfig()[issue581Key])

			wantLegacy := "legacy-" + target.Name()
			if tc.refreshStateful {
				wantLegacy = source.LocalConfig()[issue581LegacyKey]
			}

			s.Equal(wantLegacy, stored.LocalConfig()[issue581LegacyKey])
		})
	}
}

// TestConsoleLogOfUnresponsiveVM checks that the saved console log of a VM whose QEMU doesn't answer can still be read.
func (s *issue581BootStateSuite) TestConsoleLogOfUnresponsiveVM() {
	inst := s.createVM("v1", "", false)
	uuid := "2d8d3b5e-7d5c-4a53-8f3a-4c1f4c4f0001"
	config := maps.Clone(inst.LocalConfig())
	config["volatile.uuid"] = uuid
	s.Req.NoError(s.update(inst, config, inst.LocalDevices(), false))
	inst = s.load("v1")

	cmd := exec.Command("sh", "-c", "read unused", "qemu-system-test", "-uuid", uuid)
	stdin, err := cmd.StdinPipe()
	s.Req.NoError(err)
	s.Req.NoError(cmd.Start())
	defer func() {
		_ = stdin.Close()
		_ = cmd.Wait()
	}()

	s.Req.NoError(os.MkdirAll(inst.RunPath(), 0o700))
	s.Req.NoError(os.MkdirAll(inst.LogPath(), 0o700))
	s.Req.NoError(os.WriteFile(filepath.Join(inst.RunPath(), "qemu.pid"), fmt.Append(nil, cmd.Process.Pid), 0o600))
	s.Req.NoError(os.WriteFile(inst.ConsoleBufferLogPath(), []byte("Kernel panic"), 0o600))
	s.Req.Eventually(func() bool { return inst.State() == "ERROR" }, 5*time.Second, 10*time.Millisecond)

	r := httptest.NewRequest(http.MethodGet, "/1.0/instances/v1/console", nil)
	r.SetPathValue("name", "v1")
	w := httptest.NewRecorder()
	s.Req.NoError(instanceConsoleLogGet(s.d, r).Render(w))
	s.Equal(http.StatusOK, w.Code)
	s.Equal("Kernel panic", w.Body.String())
}
