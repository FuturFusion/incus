//go:build linux && cgo && !agent

package network

import (
	"context"
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"

	networkOVN "github.com/lxc/incus/v7/internal/server/network/ovn"
	"github.com/lxc/incus/v7/shared/api"
)

// A static address may move between the NICs of an instance, but not be taken from another instance.
func TestOVNInstanceDevicePortValidateAddresses(t *testing.T) {
	nb, _ := newOVNTestNB(t)
	n := &ovn{ovnnb: nb}
	n.id = 5
	n.config = map[string]string{"ipv4.address": "10.120.0.1/24", "ipv6.address": "none"}

	const own = "11111111-1111-4111-8111-111111111111"
	const other = "22222222-2222-4222-8222-222222222222"

	ctx := context.Background()
	require.NoError(t, nb.CreateLogicalSwitch(ctx, n.getIntSwitchName(), false))
	for name, address := range map[networkOVN.OVNSwitchPort]string{
		n.getInstanceDevicePortName(own, "eth0"):   "10.120.0.10",
		n.getInstanceDevicePortName(own, "eth1"):   "10.120.0.11",
		n.getInstanceDevicePortName(other, "eth0"): "10.120.0.12",
	} {
		require.NoError(t, nb.CreateLogicalSwitchPort(ctx, n.getIntSwitchName(), name, &networkOVN.OVNSwitchPortOpts{IPV4: address, IPV6: ""}, false))
	}

	ips, err := nb.GetLogicalSwitchIPs(ctx, n.getIntSwitchName())
	require.NoError(t, err)
	require.Len(t, ips, 3)

	for _, address := range []string{"10.120.0.10", "10.120.0.11", "10.120.0.13"} {
		require.NoError(t, n.InstanceDevicePortValidateAddresses(own, map[string]string{"ipv4.address": address}), address)
	}

	err = n.InstanceDevicePortValidateAddresses(own, map[string]string{"ipv4.address": "10.120.0.12"})
	require.True(t, api.StatusErrorCheck(err, http.StatusConflict), "%v", err)

	// An instance without a UUID has no ports yet.
	err = n.InstanceDevicePortValidateAddresses("", map[string]string{"ipv4.address": "10.120.0.10"})
	require.True(t, api.StatusErrorCheck(err, http.StatusConflict), "%v", err)
}
