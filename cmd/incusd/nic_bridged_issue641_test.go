package main

import (
	"context"
	"crypto/tls"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/suite"

	incus "github.com/lxc/incus/v7/client"
	"github.com/lxc/incus/v7/internal/server/db"
	dbCluster "github.com/lxc/incus/v7/internal/server/db/cluster"
	"github.com/lxc/incus/v7/internal/server/device"
	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/internal/server/endpoints"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/network"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/shared/api"
	localtls "github.com/lxc/incus/v7/shared/tls"
	"github.com/lxc/incus/v7/shared/tls/tlstest"
)

const (
	issue641Network = "issue641br"
	issue641Host    = "issue641h"
)

// issue641CreateNetwork creates a managed bridge with the given config and the folder of its DHCP entries.
func issue641CreateNetwork(s *daemonTestSuite, name string, config map[string]string) {
	err := s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		id, err := tx.CreateNetwork(ctx, api.ProjectDefaultName, name, "", db.NetworkTypeBridge, config)
		if err != nil {
			return err
		}

		return tx.NetworkNodeCreated(id)
	})
	s.Require().NoError(err)
	s.Require().NoError(os.MkdirAll(filepath.Join(s.tmpdir, "networks", name, "dnsmasq.hosts"), 0o755))
}

// issue641NIC returns a NIC on the bridge with the given keys.
func issue641NIC(keys ...string) deviceConfig.Device {
	nic := deviceConfig.Device{"type": "nic", "network": issue641Network}
	for i := 0; i < len(keys); i += 2 {
		nic[keys[i]] = keys[i+1]
	}

	return nic
}

// issue641Create creates a stopped instance with the NIC as eth0.
func issue641Create(s *daemonTestSuite, instType instancetype.Type, name string, nic deviceConfig.Device) (instance.Instance, error) {
	st := s.d.State()
	st.InstanceTypes = map[instancetype.Type]error{instancetype.Container: nil, instancetype.VM: nil}

	devices := deviceConfig.Devices{"eth0": nic}
	if instType == instancetype.VM {
		devices["root"] = deviceConfig.Device{"type": "disk", "path": "/", "pool": daemonTestSuiteDefaultStoragePool}
	}

	inst, op, _, err := instance.CreateInternal(st, db.InstanceArgs{Type: instType, Name: name, Devices: devices}, nil, true, true, false)
	if err != nil {
		return nil, err
	}

	op.Done(nil)

	return inst, nil
}

// issue641EntryPath returns the path of the DHCP entry of the instance's eth0.
func issue641EntryPath(s *daemonTestSuite, name string) string {
	return filepath.Join(s.tmpdir, "networks", issue641Network, "dnsmasq.hosts", name+".eth0")
}

// issue641Entry returns the DHCP entry of the instance's eth0 without its MAC address, or "missing".
func issue641Entry(s *daemonTestSuite, name string) string {
	content, err := os.ReadFile(issue641EntryPath(s, name))
	if os.IsNotExist(err) {
		return "missing"
	}

	s.Require().NoError(err)
	_, fields, _ := strings.Cut(strings.TrimSpace(string(content)), ",")

	return fields
}

// issue641Allocate writes addresses into the instance's DHCP entry, as the IP filtering does when the NIC starts.
func issue641Allocate(s *daemonTestSuite, name string, addresses string) {
	content, err := os.ReadFile(issue641EntryPath(s, name))
	s.Require().NoError(err)

	mac, _, _ := strings.Cut(string(content), ",")
	s.Require().NoError(os.WriteFile(issue641EntryPath(s, name), []byte(fmt.Sprintf("%s,%s,%s\n", mac, addresses, name)), 0o644))
}

// issue641PreStart runs the check before a start of the instance's eth0 with the given config.
func issue641PreStart(s *daemonTestSuite, inst instance.Instance, nic deviceConfig.Device) error {
	volatile := map[string]string{"hwaddr": inst.LocalConfig()["volatile.eth0.hwaddr"]}
	dev, err := device.New(inst, s.d.State(), "eth0", nic.Clone(), false, func() map[string]string { return volatile }, func(map[string]string) error { return nil })
	s.Require().NoError(err)

	return dev.PreStartCheck()
}

// TestIssue641MoveRemovesDHCPEntry checks that a move to another member removes the instance's DHCP entry here.
func (s *instanceMoveTestSuite) TestIssue641MoveRemovesDHCPEntry() {
	ctx := context.Background()
	st := s.d.State()
	issue641CreateNetwork(&s.daemonTestSuite, issue641Network, map[string]string{"ipv4.address": "10.84.0.1/24", "ipv6.address": "none"})

	for _, name := range []string{"v1", "v2"} {
		_, err := issue641Create(&s.daemonTestSuite, instancetype.Container, name, issue641NIC("ipv4.address", map[string]string{"v1": "10.84.0.9", "v2": "10.84.0.10"}[name], "security.ipv4_filtering", "true"))
		s.Require().NoError(err)
		s.createVolumeRecord(name, daemonTestSuiteDefaultStoragePool)
	}

	s.Require().Equal("10.84.0.9,v1", issue641Entry(&s.daemonTestSuite, "v1"))

	client, err := incus.ConnectIncusUnix(st.OS.GetUnixSocket(), nil)
	s.Require().NoError(err)

	// A fake member that accepts the move, or refuses it.
	refuse := true
	stop := make(chan struct{})
	upgrader := websocket.Upgrader{}
	mux := http.NewServeMux()
	mux.HandleFunc("/1.0/events", func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}

		defer func() { _ = conn.Close() }()
		<-stop
	})

	opJSON := `{"id":"11111111-1111-4111-8111-111111111111","class":"task","status":"Success","status_code":200,"created_at":"2026-12-20T00:00:00Z","updated_at":"2026-12-20T00:00:00Z","resources":{}}`
	mux.HandleFunc("/1.0/operations/", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"type":"sync","status":"Success","status_code":200,"metadata":` + opJSON + `}`))
	})

	var capture *issue498Capture
	mux.HandleFunc("/1.0/instances", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if refuse {
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte(`{"type":"error","error":"Refused","error_code":500}`))
			return
		}

		s.NoError(capture.receive(client, r))
		w.Header().Set("Location", "/1.0/operations/11111111-1111-4111-8111-111111111111")
		w.WriteHeader(http.StatusAccepted)
		_, _ = w.Write([]byte(`{"type":"async","status":"Operation created","status_code":100,"operation":"/1.0/operations/11111111-1111-4111-8111-111111111111","metadata":` + opJSON + `}`))
	})

	cert := tlstest.TestingKeyPair(s.T())
	server := httptest.NewUnstartedServer(mux)
	server.TLS = &tls.Config{Certificates: []tls.Certificate{cert.KeyPair()}}
	server.StartTLS()
	defer server.Close()
	defer close(stop)

	st.Endpoints = &endpoints.Endpoints{}
	st.Endpoints.NetworkUpdateCert(cert)
	st.ServerCert = func() *localtls.CertInfo { return cert }
	err = st.DB.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
		_, err := tx.CreateNode("m2", server.Listener.Addr().String())
		return err
	})
	s.Require().NoError(err)

	move := func() error {
		capture = &issue498Capture{entered: make(chan struct{})}
		restore := liveMoveWrapLoad("v1", func(inst instance.Instance) instance.Instance {
			return &liveMoveSource{nearLiveTestSource: &nearLiveTestSource{Instance: inst, stopped: true}, transfer: capture.transfer}
		})
		defer restore()

		inst, err := instance.LoadByProjectAndName(st, api.ProjectDefaultName, "v1")
		s.Require().NoError(err)

		moveCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()

		return migrateInstance(moveCtx, st, inst, api.InstancePost{Migration: true}, nil, &db.NodeInfo{Name: "m2", Address: server.Listener.Addr().String()}, "", false, &operations.Operation{}, func(api.Operation) {})
	}

	// A move that the destination refuses keeps the entry.
	s.Require().Error(move())
	s.Equal("10.84.0.9,v1", issue641Entry(&s.daemonTestSuite, "v1"))

	// After a move, the entry is gone here; the other instance keeps its own.
	refuse = false
	s.Require().NoError(move())

	moved, err := instance.LoadByProjectAndName(st, api.ProjectDefaultName, "v1")
	s.Require().NoError(err)
	s.Equal("m2", moved.Location())
	s.Equal("missing", issue641Entry(&s.daemonTestSuite, "v1"))
	s.Equal("10.84.0.10,v2", issue641Entry(&s.daemonTestSuite, "v2"))
}

// TestIssue641MoveSameMemberKeepsDHCPEntry checks that a pool move on this member, with its temporary copy, keeps a static address.
func (s *instanceMoveTestSuite) TestIssue641MoveSameMemberKeepsDHCPEntry() {
	s.setupMoveSource()
	st := s.d.State()
	issue641CreateNetwork(&s.daemonTestSuite, issue641Network, map[string]string{"ipv4.address": "10.84.0.1/24", "ipv6.address": "none"})

	inst, err := instance.LoadByProjectAndName(st, api.ProjectDefaultName, "c1")
	s.Require().NoError(err)

	devices := inst.LocalDevices().Clone()
	devices["eth0"] = issue641NIC("ipv4.address", "10.84.0.9")
	err = inst.Update(db.InstanceArgs{Type: inst.Type(), Architecture: inst.Architecture(), Profiles: inst.Profiles(), Config: inst.LocalConfig(), Devices: devices, Name: inst.Name(), Project: api.ProjectDefaultName}, true)
	s.Require().NoError(err)
	s.Require().Equal("10.84.0.9,c1", issue641Entry(&s.daemonTestSuite, "c1"))

	tmpName, err := instance.MoveTemporaryName(inst)
	s.Require().NoError(err)
	s.createVolumeRecord(tmpName, "poolB")
	s.startDaemonProxy()

	inst, err = instance.LoadByProjectAndName(st, api.ProjectDefaultName, "c1")
	s.Require().NoError(err)

	err = migrateInstance(context.Background(), st, inst, api.InstancePost{Pool: "poolB", Migration: true}, nil, nil, "", false, &operations.Operation{}, func(api.Operation) {})
	s.Require().NoError(err)

	moved, err := instance.LoadByProjectAndName(st, api.ProjectDefaultName, "c1")
	s.Require().NoError(err)
	s.Equal("poolB", moved.ExpandedDevices()["root"]["pool"])
	s.Equal("10.84.0.9,c1", issue641Entry(&s.daemonTestSuite, "c1"))
}

// TestIssue641RestoreAllocatedAddress checks a snapshot restore to an address that IP filtering allocated to another NIC
// since: the restore goes ahead without the NIC's DHCP entry, and the start is refused.
func (s *instanceMoveTestSuite) TestIssue641RestoreAllocatedAddress() {
	st := s.d.State()
	issue641CreateNetwork(&s.daemonTestSuite, issue641Network, map[string]string{"ipv4.address": "10.84.0.1/24", "ipv6.address": "none"})

	_, err := issue641Create(&s.daemonTestSuite, instancetype.Container, "c1", issue641NIC("security.ipv4_filtering", "true"))
	s.Require().NoError(err)

	// The NIC has another address when the snapshot is restored, or was removed.
	for name, nic := range map[string]deviceConfig.Device{"changed": issue641NIC("ipv4.address", "10.84.0.60"), "removed": nil} {
		issue641Allocate(&s.daemonTestSuite, "c1", "10.84.0.51")

		inst, err := issue641Create(&s.daemonTestSuite, instancetype.Container, name, issue641NIC("ipv4.address", "10.84.0.50"))
		s.Require().NoError(err)
		s.createVolumeRecord(name, daemonTestSuiteDefaultStoragePool)
		s.Require().NoError(inst.Snapshot("s1", time.Time{}, false))

		devices := inst.LocalDevices().Clone()
		delete(devices, "eth0")
		if nic != nil {
			devices["eth0"] = nic
		}

		err = inst.Update(db.InstanceArgs{Type: inst.Type(), Architecture: inst.Architecture(), Profiles: inst.Profiles(), Config: inst.LocalConfig(), Devices: devices, Name: inst.Name(), Project: api.ProjectDefaultName}, true)
		s.Require().NoError(err)

		issue641Allocate(&s.daemonTestSuite, "c1", "10.84.0.50")

		snap, err := instance.LoadByProjectAndName(st, api.ProjectDefaultName, name+"/s1")
		s.Require().NoError(err)
		inst.SetOperation(&operations.Operation{})
		s.Require().NoError(inst.Restore(snap, false, false), name)

		s.Equal("missing", issue641Entry(&s.daemonTestSuite, name), name)
		s.Equal("10.84.0.50,c1", issue641Entry(&s.daemonTestSuite, "c1"), name)

		inst, err = instance.LoadByProjectAndName(st, api.ProjectDefaultName, name)
		s.Require().NoError(err)
		s.ErrorContains(issue641PreStart(&s.daemonTestSuite, inst, inst.ExpandedDevices()["eth0"]), `IP address "10.84.0.50" already allocated to another NIC`, name)
		s.Require().NoError(inst.Delete(true, true))
	}
}

// issue641Suite checks addresses that IP filtering allocated and in-instance addresses of bridged NICs.
type issue641Suite struct {
	daemonTestSuite
}

// TestIssue641DHCPEntries runs the issue 641, 642 and 643 tests of the DHCP entries.
func TestIssue641DHCPEntries(t *testing.T) {
	suite.Run(t, &issue641Suite{})
}

// network creates the bridge with stateful DHCPv6, changing the given keys.
func (s *issue641Suite) network(keys ...string) {
	config := map[string]string{"ipv4.address": "10.84.0.1/24", "ipv6.address": "fd42:84::1/64", "ipv6.dhcp.stateful": "true"}
	for i := 0; i < len(keys); i += 2 {
		config[keys[i]] = keys[i+1]
	}

	issue641CreateNetwork(&s.daemonTestSuite, issue641Network, config)
}

// setDNSMode changes the DNS mode of the bridge.
func (s *issue641Suite) setDNSMode(mode string) {
	err := s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		return tx.UpdateNetwork(ctx, api.ProjectDefaultName, issue641Network, "", map[string]string{"ipv4.address": "10.84.0.1/24", "ipv6.address": "fd42:84::1/64", "ipv6.dhcp.stateful": "true", "dns.mode": mode})
	})
	s.Require().NoError(err)
}

// update changes eth0 of the stopped instance.
func (s *issue641Suite) update(inst instance.Instance, nic deviceConfig.Device) error {
	devices := inst.LocalDevices().Clone()
	devices["eth0"] = nic

	return inst.Update(db.InstanceArgs{Type: inst.Type(), Architecture: inst.Architecture(), Profiles: inst.Profiles(), Config: inst.LocalConfig(), Devices: devices, Name: inst.Name(), Project: api.ProjectDefaultName}, true)
}

// TestClaimAllocatedAddress checks that a NIC can't claim an address that IP filtering allocated to another NIC.
func (s *issue641Suite) TestClaimAllocatedAddress() {
	s.network()
	vm1, err := issue641Create(&s.daemonTestSuite, instancetype.VM, "vm1", issue641NIC("security.ipv4_filtering", "true", "security.ipv6_filtering", "true"))
	s.Require().NoError(err)
	issue641Allocate(&s.daemonTestSuite, "vm1", "10.84.0.50,[fd42:84::50]")

	// A new instance with the allocated address gets no entry and can't start, like one with a configured duplicate.
	vm2, err := issue641Create(&s.daemonTestSuite, instancetype.VM, "vm2", issue641NIC("ipv4.address", "10.84.0.50"))
	s.Require().NoError(err)
	s.Equal("missing", issue641Entry(&s.daemonTestSuite, "vm2"))
	err = issue641PreStart(&s.daemonTestSuite, vm2, issue641NIC("ipv4.address", "10.84.0.50"))
	s.True(api.StatusErrorCheck(err, http.StatusConflict), err)
	s.ErrorContains(err, `IP address "10.84.0.50" already allocated to another NIC`)

	// A detached NIC doesn't block the start.
	s.NoError(issue641PreStart(&s.daemonTestSuite, vm2, issue641NIC("ipv4.address", "10.84.0.50", "attached", "false")))

	// Nor does the rebuild of the entries give it one.
	s.Require().NoError(network.UpdateDNSMasqStatic(s.d.State(), issue641Network))
	s.Equal("vm2", issue641Entry(&s.daemonTestSuite, "vm2"))
	s.Equal("10.84.0.50,[fd42:84::50],vm1", issue641Entry(&s.daemonTestSuite, "vm1"))

	// An edit to the allocated IPv6 address is refused and keeps the entry; an edit to a free address works.
	vm3, err := issue641Create(&s.daemonTestSuite, instancetype.VM, "vm3", issue641NIC())
	s.Require().NoError(err)
	s.Require().Equal("vm3", issue641Entry(&s.daemonTestSuite, "vm3"))

	err = s.update(vm3, issue641NIC("ipv6.address", "fd42:84::50"))
	s.Require().ErrorContains(err, `IP address "fd42:84::50" already allocated to another NIC`)
	s.Equal("vm3", issue641Entry(&s.daemonTestSuite, "vm3"))

	// Neither is a NIC replaced, which leaves it as it was.
	before, err := os.ReadFile(issue641EntryPath(&s.daemonTestSuite, "vm3"))
	s.Require().NoError(err)
	err = s.update(vm3, issue641NIC("ipv6.address", "fd42:84::50", "hwaddr", "10:66:6a:00:06:42"))
	s.Require().ErrorContains(err, `IP address "fd42:84::50" already allocated to another NIC`)
	after, err := os.ReadFile(issue641EntryPath(&s.daemonTestSuite, "vm3"))
	s.Require().NoError(err)
	s.Equal(string(before), string(after))

	s.Require().NoError(s.update(vm3, issue641NIC("ipv4.address", "10.84.0.60")))
	s.Equal("10.84.0.60,vm3", issue641Entry(&s.daemonTestSuite, "vm3"))

	// The holder itself can still be edited and keeps its addresses.
	s.Require().NoError(s.update(vm1, issue641NIC("security.ipv4_filtering", "true", "security.ipv6_filtering", "true", "limits.ingress", "10Mbit")))
	s.Equal("10.84.0.50,[fd42:84::50],vm1", issue641Entry(&s.daemonTestSuite, "vm1"))
}

// TestAddressMovesBetweenOwnNICs checks edits that move addresses between the NICs of one instance.
func (s *issue641Suite) TestAddressMovesBetweenOwnNICs() {
	s.network()
	vm1, err := issue641Create(&s.daemonTestSuite, instancetype.VM, "vm1", issue641NIC("ipv4.address", "10.84.0.9"))
	s.Require().NoError(err)

	entry := func(name string) string {
		content, err := os.ReadFile(filepath.Join(s.tmpdir, "networks", issue641Network, "dnsmasq.hosts", "vm1."+name))
		if err != nil {
			return "missing"
		}

		_, fields, _ := strings.Cut(strings.TrimSpace(string(content)), ",")

		return fields
	}

	// The network has DNS, which allows one NIC of an instance only.
	s.setDNSMode("none")

	edit := func(nics deviceConfig.Devices) error {
		devices := deviceConfig.Devices{"root": vm1.LocalDevices()["root"]}
		for name, nic := range nics {
			devices[name] = nic
		}

		return vm1.Update(db.InstanceArgs{Type: vm1.Type(), Architecture: vm1.Architecture(), Profiles: vm1.Profiles(), Config: vm1.LocalConfig(), Devices: devices, Name: vm1.Name(), Project: api.ProjectDefaultName}, true)
	}

	// Add a second NIC, then swap the addresses in one edit.
	s.Require().NoError(edit(deviceConfig.Devices{"eth0": issue641NIC("ipv4.address", "10.84.0.9"), "eth1": issue641NIC("ipv4.address", "10.84.0.10")}))
	s.Require().NoError(edit(deviceConfig.Devices{"eth0": issue641NIC("ipv4.address", "10.84.0.10"), "eth1": issue641NIC("ipv4.address", "10.84.0.9")}))
	s.Equal("10.84.0.10", entry("eth0"))
	s.Equal("10.84.0.9", entry("eth1"))

	// Rename a NIC, which keeps its address.
	s.Require().NoError(edit(deviceConfig.Devices{"eth0": issue641NIC("ipv4.address", "10.84.0.10"), "eth2": issue641NIC("ipv4.address", "10.84.0.9")}))
	s.Equal("missing", entry("eth1"))
	s.Equal("10.84.0.9", entry("eth2"))

	// An address that IP filtering allocated to one of them stays with it.
	filtered := issue641NIC("security.ipv4_filtering", "true")
	s.Require().NoError(edit(deviceConfig.Devices{"eth0": issue641NIC("ipv4.address", "10.84.0.10"), "eth2": filtered}))
	hosts := filepath.Join(s.tmpdir, "networks", issue641Network, "dnsmasq.hosts")
	s.Require().NoError(os.WriteFile(filepath.Join(hosts, "vm1.eth2"), []byte(vm1.LocalConfig()["volatile.eth2.hwaddr"]+",10.84.0.50\n"), 0o644))
	s.ErrorContains(edit(deviceConfig.Devices{"eth0": issue641NIC("ipv4.address", "10.84.0.50"), "eth2": filtered}), `IP address "10.84.0.50" already allocated to another NIC`)
	s.Equal("10.84.0.10", entry("eth0"))

	// Unless the same edit moves that NIC to another network.
	issue641CreateNetwork(&s.daemonTestSuite, "issue641br2", map[string]string{"ipv4.address": "10.85.0.1/24", "ipv6.address": "none", "dns.mode": "none"})
	filtered["network"] = "issue641br2"
	s.Require().NoError(edit(deviceConfig.Devices{"eth0": issue641NIC("ipv4.address", "10.84.0.50"), "eth2": filtered}))
	s.Equal("10.84.0.50", entry("eth0"))
	s.Equal("missing", entry("eth2"))
}

// TestMoveCopy checks that the copy of a pool or project move on this member may use its source's address.
func (s *issue641Suite) TestMoveCopy() {
	s.network("dns.mode", "none")

	err := s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		_, err := dbCluster.CreateProject(ctx, tx.Tx(), dbCluster.Project{Name: "p2"})
		return err
	})
	s.Require().NoError(err)

	configured := issue641NIC("ipv4.address", "10.84.0.9")
	allocated := issue641NIC("security.ipv4_filtering", "true")

	rows := []struct {
		name      string
		source    deviceConfig.Device
		pool      bool // A pool move makes a copy with a temporary name, a project move one with the same name.
		otherMAC  bool // The profiles of the other project can change the MAC address and configure the address.
		otherUUID bool // Not a copy, but another instance.
		want      bool
	}{
		{name: "pool", source: configured, pool: true, want: true},
		{name: "project", source: configured, want: true},
		{name: "project-mac", source: configured, otherMAC: true, want: true},
		{name: "project-allocated", source: allocated, want: true},
		{name: "project-allocated-mac", source: allocated, otherMAC: true, want: true},
		{name: "same-name", source: allocated, otherMAC: true, otherUUID: true, want: true},
	}

	for _, row := range rows {
		s.Run(row.name, func() {
			source, err := issue641Create(&s.daemonTestSuite, instancetype.Container, "c1", row.source)
			s.Require().NoError(err)
			defer func() { s.NoError(source.Delete(true, true)) }()

			if row.source["ipv4.address"] == "" {
				line := source.LocalConfig()["volatile.eth0.hwaddr"] + ",10.84.0.9\n"
				s.Require().NoError(os.WriteFile(issue641EntryPath(&s.daemonTestSuite, "c1"), []byte(line), 0o644))
			}

			args := db.InstanceArgs{Type: instancetype.Container, Name: "c1", Project: "p2", Config: map[string]string{}, Devices: deviceConfig.Devices{"eth0": configured.Clone()}}
			entry := "p2_c1"
			if row.pool {
				args.Project = api.ProjectDefaultName
				args.Name, err = instance.MoveTemporaryName(source)
				s.Require().NoError(err)
				entry = args.Name
			}

			if !row.otherUUID {
				args.Config["volatile.uuid"] = source.LocalConfig()["volatile.uuid"]
			}

			if !row.otherMAC {
				args.Config["volatile.eth0.hwaddr"] = source.LocalConfig()["volatile.eth0.hwaddr"]
			}

			copied, op, _, err := instance.CreateInternal(s.d.State(), args, nil, true, true, false)
			s.Require().NoError(err)
			op.Done(nil)
			defer func() { s.NoError(copied.Delete(true, true)) }()

			if row.want {
				s.Equal("10.84.0.9", issue641Entry(&s.daemonTestSuite, entry))
			} else {
				s.Equal("missing", issue641Entry(&s.daemonTestSuite, entry))
			}
		})
	}
}

// TestClaimAllocatedAddressAfterRebuild checks a NIC that holds an allocated address in its config without an entry, as after
// it came from another member: the network's rebuild leaves the address to its holder and the start is refused.
func (s *issue641Suite) TestClaimAllocatedAddressAfterRebuild() {
	s.network()
	vm2, err := issue641Create(&s.daemonTestSuite, instancetype.VM, "vm2", issue641NIC("ipv4.address", "10.84.0.50", "ipv6.address", "fd42:84::7"))
	s.Require().NoError(err)
	s.Require().NoError(os.Remove(issue641EntryPath(&s.daemonTestSuite, "vm2")))

	vm1, err := issue641Create(&s.daemonTestSuite, instancetype.VM, "vm1", issue641NIC("security.ipv4_filtering", "true"))
	s.Require().NoError(err)
	issue641Allocate(&s.daemonTestSuite, "vm1", "10.84.0.50")

	// An address left in the entry of a NIC that may have none isn't an allocation.
	_, err = issue641Create(&s.daemonTestSuite, instancetype.VM, "vm3", issue641NIC("security.ipv4_filtering", "true", "ipv4.address", "none", "security.ipv6_filtering", "true"))
	s.Require().NoError(err)
	issue641Allocate(&s.daemonTestSuite, "vm3", "10.84.0.60,[fd42:84::60]")

	s.Require().NoError(network.UpdateDNSMasqStatic(s.d.State(), issue641Network))
	s.Equal("10.84.0.50,vm1", issue641Entry(&s.daemonTestSuite, "vm1"))
	s.Equal("[fd42:84::7],vm2", issue641Entry(&s.daemonTestSuite, "vm2"))
	s.Equal("[fd42:84::60],vm3", issue641Entry(&s.daemonTestSuite, "vm3"))

	claim := vm2.ExpandedDevices()["eth0"]
	s.Require().ErrorContains(issue641PreStart(&s.daemonTestSuite, vm2, claim), `IP address "10.84.0.50" already allocated to another NIC`)

	// Once the holder is gone, the start can go ahead.
	s.Require().NoError(vm1.Delete(true, true))
	s.NoError(issue641PreStart(&s.daemonTestSuite, vm2, claim))
}

// TestInInstanceAddressReserved checks that the DHCP entry of an in-instance (CIDR) address reserves it.
func (s *issue641Suite) TestInInstanceAddressReserved() {
	s.network()
	_, err := issue641Create(&s.daemonTestSuite, instancetype.Container, "c1", issue641NIC("ipv4.address", "10.84.0.2/24", "ipv6.address", "fd42:84::2/64"))
	s.Require().NoError(err)
	s.Equal("10.84.0.2,[fd42:84::2],c1", issue641Entry(&s.daemonTestSuite, "c1"))

	// Starting the network rebuilds all entries from the existing ones.
	s.Require().NoError(network.UpdateDNSMasqStatic(s.d.State(), issue641Network))
	s.Equal("10.84.0.2,[fd42:84::2],c1", issue641Entry(&s.daemonTestSuite, "c1"))
}

// TestAddressSpellings checks IPv6 addresses in other notations than the DHCP entries use.
func (s *issue641Suite) TestAddressSpellings() {
	s.network()

	// The entry must stay readable, next to an address that IP filtering allocated.
	_, err := issue641Create(&s.daemonTestSuite, instancetype.Container, "c1", issue641NIC("ipv6.address", "fd42:84::192.0.2.1/64", "security.ipv4_filtering", "true"))
	s.Require().NoError(err)
	issue641Allocate(&s.daemonTestSuite, "c1", "10.84.0.50,"+strings.TrimSuffix(issue641Entry(&s.daemonTestSuite, "c1"), ",c1"))
	s.Require().NoError(network.UpdateDNSMasqStatic(s.d.State(), issue641Network))
	s.Equal("10.84.0.50,[fd42:84::c000:201],c1", issue641Entry(&s.daemonTestSuite, "c1"))

	// The same address is a conflict in any notation.
	_, err = issue641Create(&s.daemonTestSuite, instancetype.VM, "vm1", issue641NIC("ipv6.address", "FD42:84:0:0:0:0:0:7"))
	s.Require().NoError(err)
	vm2, err := issue641Create(&s.daemonTestSuite, instancetype.VM, "vm2", issue641NIC("ipv6.address", "fd42:84::7"))
	s.Require().NoError(err)
	s.Equal("[fd42:84::7],vm1", issue641Entry(&s.daemonTestSuite, "vm1"))
	s.Equal("missing", issue641Entry(&s.daemonTestSuite, "vm2"))
	s.ErrorContains(issue641PreStart(&s.daemonTestSuite, vm2, vm2.ExpandedDevices()["eth0"]), "already allocated to another NIC")
}

// netns runs the test again in a network namespace of its own, with the bridge and a host interface, and returns
// whether this is that run. It needs root and is skipped otherwise.
func (s *issue641Suite) netns(test string) bool {
	if os.Getenv("ISSUE641_NETNS") != "" {
		return true
	}

	for _, tool := range []string{"unshare", "ip", "nft", "tc"} {
		_, err := exec.LookPath(tool)
		if err != nil {
			s.T().Skipf("Missing tool %q", tool)
		}
	}

	setup := fmt.Sprintf("mount -t sysfs sysfs /sys && ip link add %s type bridge && ip link set %s up && ip link add %s type dummy && nft list tables", issue641Network, issue641Network, issue641Host)
	unshare := []string{"--net", "--mount", "sh", "-c"}
	output, err := exec.Command("unshare", append(unshare, setup)...).CombinedOutput()
	if err != nil {
		s.T().Skipf("Can't set up a network namespace: %v (%s)", err, output)
	}

	cmd := exec.Command("unshare", append(unshare, setup+` && exec "$0" "$@"`, os.Args[0], "-test.v", "-test.run=^TestIssue641DHCPEntries$/^"+test+"$")...)
	cmd.Env = append(os.Environ(), "ISSUE641_NETNS=1")
	output, err = cmd.CombinedOutput()
	s.Require().NoError(err, string(output))
	s.Require().Contains(string(output), "--- PASS: TestIssue641DHCPEntries/"+test, string(output))

	return false
}

// TestInInstanceAddressNotAllocated checks that IP filtering doesn't allocate another NIC's in-instance address.
func (s *issue641Suite) TestInInstanceAddressNotAllocated() {
	if !s.netns("TestInInstanceAddressNotAllocated") {
		return
	}

	// Custom DHCPv6 ranges make the allocator take the first free IPv6 address, as for IPv4.
	s.network("ipv6.dhcp.ranges", "fd42:84::2-fd42:84::20")
	s.Require().NoError(os.WriteFile(filepath.Join(s.tmpdir, "networks", issue641Network, "dnsmasq.leases"), nil, 0o644))

	_, err := issue641Create(&s.daemonTestSuite, instancetype.Container, "c1", issue641NIC("ipv4.address", "10.84.0.2/24", "ipv6.address", "fd42:84::2/64"))
	s.Require().NoError(err)

	filtered := issue641NIC("security.ipv4_filtering", "true", "security.ipv6_filtering", "true")
	vm2, err := issue641Create(&s.daemonTestSuite, instancetype.VM, "vm2", filtered)
	s.Require().NoError(err)

	// Set up the filter of the running NIC, which allocates its addresses.
	volatile := map[string]string{"host_name": issue641Host, "hwaddr": vm2.LocalConfig()["volatile.eth0.hwaddr"]}
	dev, err := device.New(vm2, s.d.State(), "eth0", filtered.Clone(), false, func() map[string]string { return volatile }, func(map[string]string) error { return nil })
	s.Require().NoError(err)
	s.Require().NoError(dev.Update(deviceConfig.Devices{"eth0": issue641NIC()}, true))

	s.Equal("10.84.0.3,[fd42:84::3],vm2", issue641Entry(&s.daemonTestSuite, "vm2"))
	s.Equal("10.84.0.2,[fd42:84::2],c1", issue641Entry(&s.daemonTestSuite, "c1"))
}

// TestStartCompletesEntry checks that a start puts a configured address that its entry lacks back in, once no other NIC
// holds it any more.
func (s *issue641Suite) TestStartCompletesEntry() {
	if !s.netns("TestStartCompletesEntry") {
		return
	}

	s.network()
	s.Require().NoError(os.WriteFile(filepath.Join(s.tmpdir, "networks", issue641Network, "dnsmasq.leases"), nil, 0o644))

	nic := issue641NIC("ipv4.address", "10.84.0.50", "ipv6.address", "fd42:84::7")
	vm3, err := issue641Create(&s.daemonTestSuite, instancetype.VM, "vm3", nic)
	s.Require().NoError(err)
	issue641Allocate(&s.daemonTestSuite, "vm3", "[fd42:84::7]")

	// The instance driver fills in the MAC address before a start.
	volatile := map[string]string{"hwaddr": vm3.LocalConfig()["volatile.eth0.hwaddr"]}
	nic["hwaddr"] = volatile["hwaddr"]
	dev, err := device.New(vm3, s.d.State(), "eth0", nic, false, func() map[string]string { return volatile }, func(m map[string]string) error {
		for k, v := range m {
			volatile[k] = v
		}

		return nil
	})
	s.Require().NoError(err)
	s.Require().NoError(dev.PreStartCheck())

	_, err = dev.Start()
	s.Require().NoError(err)
	s.Equal("10.84.0.50,[fd42:84::7],vm3", issue641Entry(&s.daemonTestSuite, "vm3"))
}

// TestStartFollowsMACChange checks that a start writes the NIC's new MAC address into its DHCP entry after a change of
// volatile.<nic>.hwaddr (issue 663), with a static address and with one that IP filtering allocated, and a missing entry.
func (s *issue641Suite) TestStartFollowsMACChange() {
	if !s.netns("TestStartFollowsMACChange") {
		return
	}

	s.network()
	s.Require().NoError(os.WriteFile(filepath.Join(s.tmpdir, "networks", issue641Network, "dnsmasq.leases"), nil, 0o644))

	rows := []struct {
		name     string
		nic      deviceConfig.Device
		allocate string
		missing  bool
		mac      string
		want     string
	}{
		{name: "vm1", nic: issue641NIC("ipv4.address", "10.84.0.9"), mac: "10:66:6a:00:06:63", want: "10:66:6a:00:06:63,10.84.0.9,vm1"},
		{name: "vm3", nic: issue641NIC(), missing: true, mac: "10:66:6a:00:06:65", want: "10:66:6a:00:06:65,vm3"},
		{name: "vm2", nic: issue641NIC("security.ipv4_filtering", "true"), allocate: "10.84.0.50", mac: "10:66:6a:00:06:64", want: "10:66:6a:00:06:64,10.84.0.50,vm2"},
	}

	for _, row := range rows {
		inst, err := issue641Create(&s.daemonTestSuite, instancetype.VM, row.name, row.nic)
		s.Require().NoError(err)
		if row.allocate != "" {
			issue641Allocate(&s.daemonTestSuite, row.name, row.allocate)
		}

		if row.missing {
			s.Require().NoError(os.Remove(issue641EntryPath(&s.daemonTestSuite, row.name)))
		}

		config := inst.LocalConfig()
		config["volatile.eth0.hwaddr"] = row.mac
		err = inst.Update(db.InstanceArgs{Type: inst.Type(), Architecture: inst.Architecture(), Profiles: inst.Profiles(), Config: config, Devices: inst.LocalDevices(), Name: inst.Name(), Project: api.ProjectDefaultName}, true)
		s.Require().NoError(err)

		// The instance driver fills in the MAC address before a start.
		volatile := map[string]string{"hwaddr": row.mac}
		nic := row.nic.Clone()
		nic["hwaddr"] = row.mac
		dev, err := device.New(inst, s.d.State(), "eth0", nic, false, func() map[string]string { return volatile }, func(m map[string]string) error {
			for k, v := range m {
				volatile[k] = v
			}

			return nil
		})
		s.Require().NoError(err)
		s.Require().NoError(dev.PreStartCheck())

		_, err = dev.Start()
		s.Require().NoError(err)

		content, err := os.ReadFile(issue641EntryPath(&s.daemonTestSuite, row.name))
		s.Require().NoError(err)
		s.Equal(row.want, strings.TrimSpace(string(content)), row.name)
	}
}
