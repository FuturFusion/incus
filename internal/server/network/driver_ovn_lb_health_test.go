//go:build linux && cgo && !agent

package network

import (
	"context"
	"encoding/json"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/go-logr/logr"
	ovsClient "github.com/ovn-kubernetes/libovsdb/client"
	"github.com/ovn-kubernetes/libovsdb/database/inmemory"
	ovsdbModel "github.com/ovn-kubernetes/libovsdb/model"
	"github.com/ovn-kubernetes/libovsdb/ovsdb"
	ovsdbServer "github.com/ovn-kubernetes/libovsdb/server"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/events"
	networkOVN "github.com/lxc/incus/v7/internal/server/network/ovn"
	ovnNB "github.com/lxc/incus/v7/internal/server/network/ovn/schema/ovn-nb"
	ovnSB "github.com/lxc/incus/v7/internal/server/network/ovn/schema/ovn-sb"
	"github.com/lxc/incus/v7/internal/server/state"
	"github.com/lxc/incus/v7/shared/api"
)

// ovnHealthTestWrite writes the given records through a fresh client of an OVSDB endpoint.
func ovnHealthTestWrite(t *testing.T, clientModel ovsdbModel.ClientDBModel, endpoint string, records ...ovsdbModel.Model) {
	t.Helper()

	writer, err := ovsClient.NewOVSDBClient(clientModel, ovsClient.WithEndpoint(endpoint))
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	require.NoError(t, writer.Connect(ctx))
	defer writer.Close()

	_, err = writer.MonitorAll(ctx)
	require.NoError(t, err)

	ops := []ovsdb.Operation{}
	for _, record := range records {
		createOps, err := writer.Create(record)
		require.NoError(t, err)
		ops = append(ops, createOps...)
	}

	results, err := writer.Transact(ctx, ops...)
	require.NoError(t, err)

	_, err = ovsdb.CheckOperationResults(results, ops)
	require.NoError(t, err)
}

// ovnHealthTestSB starts an in-memory OVN southbound database holding the service monitors used by the health tests.
func ovnHealthTestSB(t *testing.T) *networkOVN.SB {
	t.Helper()

	clientModel, err := ovnSB.FullDatabaseModel()
	require.NoError(t, err)

	schema := ovnSB.Schema()
	dbModel, errs := ovsdbModel.NewDatabaseModel(schema, clientModel)
	require.Empty(t, errs)

	discard := logr.Discard()
	database := inmemory.NewDatabase(map[string]ovsdbModel.ClientDBModel{schema.Name: clientModel}, &discard)
	server, err := ovsdbServer.NewOvsdbServer(database, &discard, dbModel)
	require.NoError(t, err)

	socketPath := filepath.Join(t.TempDir(), "ovnsb.sock")
	go func() { _ = server.Serve("unix", socketPath) }()

	t.Cleanup(server.Close)
	require.Eventually(t, server.Ready, 5*time.Second, 10*time.Millisecond)

	tcp := ovnSB.ServiceMonitorProtocolTCP
	udp := ovnSB.ServiceMonitorProtocolUDP
	online := ovnSB.ServiceMonitorStatusOnline
	offline := ovnSB.ServiceMonitorStatusOffline

	monitors := []*ovnSB.ServiceMonitor{
		// Backends of our network, the first at its target ports and at a listen port.
		{IP: "10.32.5.2", Protocol: &tcp, Port: 8080, Status: &online, LogicalPort: "incus-net1-instance-a-eth0"},
		{IP: "10.32.5.2", Protocol: &tcp, Port: 8081, Status: &offline, LogicalPort: "incus-net1-instance-a-eth0"},
		{IP: "10.32.5.2", Protocol: &tcp, Port: 9090, Status: &online, LogicalPort: "incus-net1-instance-a-eth0"},
		{IP: "10.32.5.2", Protocol: &tcp, Port: 80, Status: &offline, LogicalPort: "incus-net1-instance-a-eth0"},
		{IP: "10.32.5.2", Protocol: &udp, Port: 8080, Status: &offline, LogicalPort: "incus-net1-instance-a-eth0"},
		{IP: "10.32.5.3", Protocol: &tcp, Port: 8080, Status: &offline, LogicalPort: "incus-net1-instance-b-eth0"},
		{IP: "fd42::2", Protocol: &tcp, Port: 8080, Status: &offline, LogicalPort: "incus-net1-instance-e-eth0"},

		// Backends sharing an address and port with another network's backend.
		{IP: "10.32.5.4", Protocol: &tcp, Port: 7070, Status: &online, LogicalPort: "incus-net1-instance-c-eth0"},
		{IP: "10.32.5.4", Protocol: &tcp, Port: 7070, Status: &offline, LogicalPort: "incus-net2-instance-c-eth0"},
		{IP: "fd42::4", Protocol: &tcp, Port: 7070, Status: &online, LogicalPort: "incus-net1-instance-d-eth0"},
		{IP: "fd42::4", Protocol: &tcp, Port: 7070, Status: &offline, LogicalPort: "incus-net2-instance-d-eth0"},

		// Only another network's backend is monitored at these.
		{IP: "10.32.5.5", Protocol: &tcp, Port: 7070, Status: &online, LogicalPort: "incus-net2-instance-f-eth0"},
		{IP: "10.32.5.6", Protocol: &tcp, Port: 7070, Status: &online, LogicalPort: "incus-net2-instance-g-eth0"},

		// A backend whose mapping lacks the checker address.
		{IP: "10.32.5.7", Protocol: &tcp, Port: 7070, Status: &online, LogicalPort: "incus-net1-instance-h-eth0"},
	}

	records := make([]ovsdbModel.Model, 0, len(monitors))
	for _, monitor := range monitors {
		records = append(records, monitor)
	}

	ovnHealthTestWrite(t, clientModel, "unix:"+socketPath, records...)

	sb, err := networkOVN.NewSB("unix:"+socketPath, "", "", "")
	require.NoError(t, err)

	return sb
}

// ovnHealthTestMappings maps the backends of our network to their logical switch ports, as CreateLoadBalancer does.
func ovnHealthTestMappings() map[string]string {
	return map[string]string{
		"10.32.5.2": "incus-net1-instance-a-eth0:10.32.5.1",
		"10.32.5.3": "incus-net1-instance-b-eth0:10.32.5.1",
		"10.32.5.4": "incus-net1-instance-c-eth0:10.32.5.1",
		"10.32.5.5": "incus-net1-instance-f-eth0:10.32.5.1",
		"10.32.5.7": "incus-net1-instance-h-eth0",
		"[fd42::2]": "incus-net1-instance-e-eth0:[fd42::1]",
		"[fd42::4]": "incus-net1-instance-d-eth0:[fd42::1]",
	}
}

// TestOVNLoadBalancerStateTargetPort checks that the load balancer state reports each backend's health at its target port and logical switch port.
func TestOVNLoadBalancerStateTargetPort(t *testing.T) {
	nb, nbEndpoint := newOVNTestNB(t)

	nbModel, err := ovnNB.FullDatabaseModel()
	require.NoError(t, err)

	tcp := ovnNB.LoadBalancerProtocolTCP
	udp := ovnNB.LoadBalancerProtocolUDP
	ovnHealthTestWrite(t, nbModel, nbEndpoint,
		&ovnNB.LoadBalancer{UUID: "lbtcp", Name: "incus-net1-lb-192.0.2.10-tcp", Protocol: &tcp, IPPortMappings: ovnHealthTestMappings()},
		&ovnNB.LoadBalancer{UUID: "lbudp", Name: "incus-net1-lb-192.0.2.10-udp", Protocol: &udp, IPPortMappings: ovnHealthTestMappings()},
	)

	require.Eventually(t, func() bool {
		_, errTCP := nb.GetLoadBalancer(context.Background(), "incus-net1-lb-192.0.2.10-tcp")
		_, errUDP := nb.GetLoadBalancer(context.Background(), "incus-net1-lb-192.0.2.10-udp")

		return errTCP == nil && errUDP == nil
	}, 5*time.Second, 10*time.Millisecond)

	n := &ovn{ovnsb: ovnHealthTestSB(t), ovnnb: nb}
	n.id = 1

	backend := func(name string, address string, targetPort string) api.NetworkLoadBalancerBackend {
		return api.NetworkLoadBalancerBackend{Name: name, TargetAddress: address, TargetPort: targetPort}
	}

	port := func(protocol string, listenPort string, backends ...string) api.NetworkLoadBalancerPort {
		return api.NetworkLoadBalancerPort{Protocol: protocol, ListenPort: listenPort, TargetBackend: backends}
	}

	health := func(address string, ports ...api.NetworkLoadBalancerStateBackendHealthPort) api.NetworkLoadBalancerStateBackendHealth {
		if ports == nil {
			ports = []api.NetworkLoadBalancerStateBackendHealthPort{}
		}

		return api.NetworkLoadBalancerStateBackendHealth{Address: address, Ports: ports}
	}

	status := func(protocol string, port int, status string) api.NetworkLoadBalancerStateBackendHealthPort {
		return api.NetworkLoadBalancerStateBackendHealthPort{Protocol: protocol, Port: port, Status: status}
	}

	tests := []struct {
		name          string
		listenAddress string
		noHealthCheck bool
		backends      []api.NetworkLoadBalancerBackend
		ports         []api.NetworkLoadBalancerPort
		expected      map[string]api.NetworkLoadBalancerStateBackendHealth
		expectedErr   string
	}{
		{
			name:     "single",
			backends: []api.NetworkLoadBalancerBackend{backend("b1", "10.32.5.2", "8080"), backend("b2", "10.32.5.3", "8080")},
			ports:    []api.NetworkLoadBalancerPort{port("tcp", "80", "b1", "b2")},
			expected: map[string]api.NetworkLoadBalancerStateBackendHealth{
				"b1": health("10.32.5.2", status("tcp", 8080, "online")),
				"b2": health("10.32.5.3", status("tcp", 8080, "offline")),
			},
		},
		{
			name:     "many-to-one",
			backends: []api.NetworkLoadBalancerBackend{backend("b1", "10.32.5.2", "8080")},
			ports:    []api.NetworkLoadBalancerPort{port("tcp", "80-81,90", "b1")},
			expected: map[string]api.NetworkLoadBalancerStateBackendHealth{"b1": health("10.32.5.2", status("tcp", 8080, "online"))},
		},
		{
			name:     "two-specs",
			backends: []api.NetworkLoadBalancerBackend{backend("b1", "10.32.5.2", "8080")},
			ports:    []api.NetworkLoadBalancerPort{port("tcp", "80", "b1"), port("tcp", "443", "b1")},
			expected: map[string]api.NetworkLoadBalancerStateBackendHealth{"b1": health("10.32.5.2", status("tcp", 8080, "online"))},
		},
		{
			name:     "indexed",
			backends: []api.NetworkLoadBalancerBackend{backend("b1", "10.32.5.2", "8080-8081,9090")},
			ports:    []api.NetworkLoadBalancerPort{port("tcp", "80-81,90", "b1")},
			expected: map[string]api.NetworkLoadBalancerStateBackendHealth{
				"b1": health("10.32.5.2", status("tcp", 8080, "online"), status("tcp", 8081, "offline"), status("tcp", 9090, "online")),
			},
		},
		{
			name:     "indexed-repeat",
			backends: []api.NetworkLoadBalancerBackend{backend("b1", "10.32.5.2", "8080,8080,9090")},
			ports:    []api.NetworkLoadBalancerPort{port("tcp", "80-82", "b1")},
			expected: map[string]api.NetworkLoadBalancerStateBackendHealth{
				"b1": health("10.32.5.2", status("tcp", 8080, "online"), status("tcp", 9090, "online")),
			},
		},
		{
			name:     "protocols",
			backends: []api.NetworkLoadBalancerBackend{backend("b1", "10.32.5.2", "8080")},
			ports:    []api.NetworkLoadBalancerPort{port("tcp", "80", "b1"), port("udp", "80", "b1")},
			expected: map[string]api.NetworkLoadBalancerStateBackendHealth{
				"b1": health("10.32.5.2", status("tcp", 8080, "online"), status("udp", 8080, "offline")),
			},
		},
		{
			name:     "same-port",
			backends: []api.NetworkLoadBalancerBackend{backend("b1", "10.32.5.2", "")},
			ports:    []api.NetworkLoadBalancerPort{port("tcp", "9090", "b1")},
			expected: map[string]api.NetworkLoadBalancerStateBackendHealth{"b1": health("10.32.5.2", status("tcp", 9090, "online"))},
		},
		{
			name:          "health-check-off",
			noHealthCheck: true,
			backends:      []api.NetworkLoadBalancerBackend{backend("b1", "10.32.5.2", "8080")},
			ports:         []api.NetworkLoadBalancerPort{port("tcp", "80", "b1")},
		},
		{
			name:     "unreferenced",
			backends: []api.NetworkLoadBalancerBackend{backend("b1", "10.32.5.2", ""), backend("b2", "10.32.5.3", "8080")},
			ports:    []api.NetworkLoadBalancerPort{port("tcp", "9090", "b1")},
			expected: map[string]api.NetworkLoadBalancerStateBackendHealth{
				"b1": health("10.32.5.2", status("tcp", 9090, "online")),
				"b2": health("10.32.5.3"),
			},
		},
		{
			name:        "mismatch",
			backends:    []api.NetworkLoadBalancerBackend{backend("b1", "10.32.5.2", "8080,8081")},
			ports:       []api.NetworkLoadBalancerPort{port("tcp", "80-82", "b1")},
			expectedErr: "Mismatch of listen port(s) and target port(s) count",
		},
		{
			name:     "overlap-ipv4",
			backends: []api.NetworkLoadBalancerBackend{backend("b1", "10.32.5.4", "")},
			ports:    []api.NetworkLoadBalancerPort{port("tcp", "7070", "b1")},
			expected: map[string]api.NetworkLoadBalancerStateBackendHealth{"b1": health("10.32.5.4", status("tcp", 7070, "online"))},
		},
		{
			name:     "overlap-ipv6",
			backends: []api.NetworkLoadBalancerBackend{backend("b1", "fd42::4", "")},
			ports:    []api.NetworkLoadBalancerPort{port("tcp", "7070", "b1")},
			expected: map[string]api.NetworkLoadBalancerStateBackendHealth{"b1": health("fd42::4", status("tcp", 7070, "online"))},
		},
		{
			name:     "foreign-only",
			backends: []api.NetworkLoadBalancerBackend{backend("b1", "10.32.5.5", "")},
			ports:    []api.NetworkLoadBalancerPort{port("tcp", "7070", "b1")},
			expected: map[string]api.NetworkLoadBalancerStateBackendHealth{"b1": health("10.32.5.5", status("tcp", 7070, "unknown"))},
		},
		{
			name:     "no-mapping",
			backends: []api.NetworkLoadBalancerBackend{backend("b1", "10.32.5.6", "")},
			ports:    []api.NetworkLoadBalancerPort{port("tcp", "7070", "b1")},
			expected: map[string]api.NetworkLoadBalancerStateBackendHealth{"b1": health("10.32.5.6", status("tcp", 7070, "unknown"))},
		},
		{
			name:     "mapping-without-separator",
			backends: []api.NetworkLoadBalancerBackend{backend("b1", "10.32.5.7", "")},
			ports:    []api.NetworkLoadBalancerPort{port("tcp", "7070", "b1")},
			expected: map[string]api.NetworkLoadBalancerStateBackendHealth{"b1": health("10.32.5.7", status("tcp", 7070, "unknown"))},
		},
		{
			name:          "no-ovn-load-balancer",
			listenAddress: "192.0.2.99",
			backends:      []api.NetworkLoadBalancerBackend{backend("b1", "10.32.5.2", "")},
			ports:         []api.NetworkLoadBalancerPort{port("tcp", "9090", "b1")},
			expected:      map[string]api.NetworkLoadBalancerStateBackendHealth{"b1": health("10.32.5.2", status("tcp", 9090, "unknown"))},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			lb := api.NetworkLoadBalancer{
				ListenAddress: "192.0.2.10",
				NetworkLoadBalancerPut: api.NetworkLoadBalancerPut{
					Config:   map[string]string{"healthcheck": "true"},
					Backends: tt.backends,
					Ports:    tt.ports,
				},
			}

			if tt.listenAddress != "" {
				lb.ListenAddress = tt.listenAddress
			}

			if tt.noHealthCheck {
				lb.Config = map[string]string{}
			}

			lbState, err := n.LoadBalancerState(lb)
			if tt.expectedErr != "" {
				require.ErrorContains(t, err, tt.expectedErr)
				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.expected, lbState.BackendHealth)
		})
	}
}

// TestOVNLoadBalancerOnlineLogicalPort checks that the online check of a load balancer only counts its own backends' monitors.
func TestOVNLoadBalancerOnlineLogicalPort(t *testing.T) {
	sb := ovnHealthTestSB(t)
	tcp := ovnNB.LoadBalancerProtocolTCP

	tests := []struct {
		name     string
		lb       ovnNB.LoadBalancer
		expected bool
	}{
		{
			name:     "overlap-ipv4",
			lb:       ovnNB.LoadBalancer{Protocol: &tcp, HealthCheck: []string{"hc"}, Vips: map[string]string{"192.0.2.10:7070": "10.32.5.4:7070"}, IPPortMappings: ovnHealthTestMappings()},
			expected: true,
		},
		{
			name:     "overlap-ipv6",
			lb:       ovnNB.LoadBalancer{Protocol: &tcp, HealthCheck: []string{"hc"}, Vips: map[string]string{"[2001:db8::10]:7070": "[fd42::4]:7070"}, IPPortMappings: ovnHealthTestMappings()},
			expected: true,
		},
		{
			name:     "foreign-only",
			lb:       ovnNB.LoadBalancer{Protocol: &tcp, HealthCheck: []string{"hc"}, Vips: map[string]string{"192.0.2.10:7070": "10.32.5.5:7070"}, IPPortMappings: ovnHealthTestMappings()},
			expected: false,
		},
		{
			name:     "no-health-check",
			lb:       ovnNB.LoadBalancer{Protocol: &tcp, Vips: map[string]string{"192.0.2.10:7070": "10.32.5.5:7070"}, IPPortMappings: ovnHealthTestMappings()},
			expected: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			online, err := sb.CheckLoadBalancerOnline(context.Background(), tt.lb)
			require.NoError(t, err)
			assert.Equal(t, tt.expected, online)
		})
	}
}

// TestOVNLoadBalancerHealthEventTargetPort checks that the health event reports each backend's monitor at its target port once.
func TestOVNLoadBalancerHealthEventTargetPort(t *testing.T) {
	got := make(chan api.Event, 10)

	n := &ovn{ovnsb: ovnHealthTestSB(t)}
	n.id = 1
	n.name = "ovn1"
	n.project = api.ProjectDefaultName
	n.state = &state.State{Events: events.NewServer(false, false, func(event api.Event) { got <- event })}

	tcp := ovnNB.LoadBalancerProtocolTCP
	lb := ovnNB.LoadBalancer{
		Name:     "incus-net1-lb-192.0.2.10-tcp",
		Protocol: &tcp,
		Vips: map[string]string{
			"192.0.2.10:80":   "10.32.5.2:8080,[fd42::2]:8080",
			"192.0.2.10:443":  "10.32.5.2:8080",
			"192.0.2.10:7070": "10.32.5.4:7070",
		},
		IPPortMappings: ovnHealthTestMappings(),
	}

	// The first call only records the initial state.
	n.loadBalancerHealthEvent(lb, "192.0.2.10", false)
	require.Empty(t, got)

	n.loadBalancerHealthEvent(lb, "192.0.2.10", true)
	require.Len(t, got, 1)

	event := <-got
	lifecycleEvent := api.EventLifecycle{}
	require.NoError(t, json.Unmarshal(event.Metadata, &lifecycleEvent))
	assert.Equal(t, "healthy", lifecycleEvent.Context["status"])

	monitors, ok := lifecycleEvent.Context["service_monitors"].([]any)
	require.True(t, ok)

	reported := []string{}
	for _, monitor := range monitors {
		fields, ok := monitor.(map[string]any)
		require.True(t, ok)
		reported = append(reported, fmt.Sprintf("%v %v %v %v", fields["address"], fields["port"], fields["protocol"], fields["status"]))
	}

	assert.ElementsMatch(t, []string{"10.32.5.2 8080 tcp online", "fd42::2 8080 tcp offline", "10.32.5.4 7070 tcp online"}, reported)
}
