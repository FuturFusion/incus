//go:build linux && cgo && !agent

package network

import (
	"testing"

	"github.com/stretchr/testify/require"

	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
)

// A NIC can tighten the default actions of a network with ACLs, but not loosen them.
func TestOVNInstanceDeviceACLDefaults(t *testing.T) {
	for _, tt := range []struct {
		name    string
		acls    string
		network string
		nic     string
		want    string
	}{
		{name: "defaults", acls: "a", want: "reject"},
		{name: "network", acls: "a", network: "drop", want: "drop"},
		{name: "no-network-acls", network: "reject", nic: "allow", want: "allow"},
		{name: "looser", acls: "a", network: "reject", nic: "allow", want: "reject"},
		{name: "looser-than-default", acls: "a", nic: "allow", want: "reject"},
		{name: "looser-stateless", acls: "a", network: "drop", nic: "allow-stateless", want: "drop"},
		{name: "looser-order", acls: "a", network: "allow-stateless", nic: "allow", want: "allow-stateless"},
		{name: "stricter", acls: "a", network: "allow", nic: "reject", want: "reject"},
		{name: "stricter-drop", acls: "a", network: "allow-stateless", nic: "drop", want: "drop"},
		{name: "stricter-order", acls: "a", network: "allow", nic: "allow-stateless", want: "allow-stateless"},
		{name: "same-strictness", acls: "a", network: "reject", nic: "drop", want: "drop"},
	} {
		for _, direction := range []string{"ingress", "egress"} {
			t.Run(tt.name+"/"+direction, func(t *testing.T) {
				key := "security.acls.default." + direction + ".action"
				n := &ovn{common: common{name: "ovn1", config: map[string]string{"security.acls": tt.acls, key: tt.network}}}

				action, _ := n.instanceDeviceACLDefaults(deviceConfig.Device{key: tt.nic}, direction)
				require.Equal(t, tt.want, action)
			})
		}
	}
}
