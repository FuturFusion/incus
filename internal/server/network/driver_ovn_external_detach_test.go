//go:build linux && cgo && !agent

package network

import (
	"context"
	"maps"
	"os"
	"os/exec"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/cluster/request"
	"github.com/lxc/incus/v7/internal/server/db"
	networkOVN "github.com/lxc/incus/v7/internal/server/network/ovn"
	"github.com/lxc/incus/v7/shared/api"
)

// TestOVNExternalInterfaceDetach checks that an update detaches the interfaces removed from bridge.external_interfaces.
func TestOVNExternalInterfaceDetach(t *testing.T) {
	if os.Geteuid() != 0 {
		t.Skip("Attaching host interfaces needs root")
	}

	portName := func(ifName string) networkOVN.OVNSwitchPort {
		return networkOVN.OVNSwitchPort("incus-net1-external-n1-" + ifName)
	}

	tests := []struct {
		name        string
		links       []string
		before      string
		after       string
		extraConfig map[string]string
		prepare     func(t *testing.T, f *ovnCleanupFixture)
		expectedErr string
		check       func(t *testing.T, f *ovnCleanupFixture, before map[string]ovnCleanupAttachment)
	}{
		{
			name:   "removed",
			before: "lo",
			check: func(t *testing.T, f *ovnCleanupFixture, before map[string]ovnCleanupAttachment) {
				assert.Empty(t, f.load("ext").Config()["bridge.external_interfaces"])
				assert.Equal(t, ovnCleanupAttachment{}, f.attachment(portName("lo"), "lo"))
				assert.True(t, InterfaceExists("lo"))
			},
		},
		{
			name:   "taken-over",
			before: "lo",
			prepare: func(t *testing.T, f *ovnCleanupFixture) {
				f.setIfaceID("lo", "incus-net9-external-n1-lo")
			},
			check: func(t *testing.T, f *ovnCleanupFixture, before map[string]ovnCleanupAttachment) {
				after := f.attachment(portName("lo"), "lo")
				assert.Empty(t, after.switchPort)
				assert.Equal(t, before["lo"].port, after.port)
				assert.Equal(t, before["lo"].iface, after.iface)
				assert.Equal(t, "incus-net9-external-n1-lo", after.ifaceID)
			},
		},
		{
			name:   "ovs-missing",
			before: "lo",
			prepare: func(t *testing.T, f *ovnCleanupFixture) {
				vswitch, err := f.s.OVS()
				require.NoError(t, err)
				require.NoError(t, vswitch.DeleteBridgePort(context.Background(), "br-int", "lo"))
			},
			check: func(t *testing.T, f *ovnCleanupFixture, before map[string]ovnCleanupAttachment) {
				assert.Equal(t, ovnCleanupAttachment{}, f.attachment(portName("lo"), "lo"))
			},
		},
		{
			name:   "extended-and-plain",
			links:  []string{"i343p0", "i343d0"},
			before: "lo,i343p0,i343v5/i343d0/5",
			after:  "lo",
			check: func(t *testing.T, f *ovnCleanupFixture, before map[string]ovnCleanupAttachment) {
				assert.Equal(t, before["lo"], f.attachment(portName("lo"), "lo"))
				assert.Equal(t, ovnCleanupAttachment{}, f.attachment(portName("i343p0"), "i343p0"))
				assert.True(t, InterfaceExists("i343p0"))
				assert.Equal(t, ovnCleanupAttachment{}, f.attachment(portName("i343v5"), "i343v5"))
				assert.False(t, InterfaceExists("i343v5"))
				assert.True(t, InterfaceExists("i343d0"))
			},
		},
		{
			name:   "respaced",
			before: "lo",
			after:  " lo ",
			check: func(t *testing.T, f *ovnCleanupFixture, before map[string]ovnCleanupAttachment) {
				assert.Equal(t, before["lo"], f.attachment(portName("lo"), "lo"))
			},
		},
		{
			name:        "failed-update",
			before:      "lo",
			extraConfig: map[string]string{"security.acls": "missing"},
			expectedErr: `Cannot find security ACL ID for "missing"`,
			check: func(t *testing.T, f *ovnCleanupFixture, before map[string]ovnCleanupAttachment) {
				assert.Equal(t, "lo", f.load("ext").Config()["bridge.external_interfaces"])

				after := f.attachment(portName("lo"), "lo")
				assert.NotEmpty(t, after.switchPort)
				assert.NotEmpty(t, after.port)
				assert.Equal(t, string(portName("lo")), after.ifaceID)
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for _, link := range tt.links {
				out, err := exec.Command("ip", "link", "add", link, "type", "dummy").CombinedOutput()
				require.NoError(t, err, string(out))
				t.Cleanup(func() { _ = exec.Command("ip", "link", "del", link).Run() })
			}

			f := ovnCleanupNewFixture(t)

			config := map[string]string{"network": "none", "ipv4.address": "10.32.5.1/24", "ipv6.address": "none", "bridge.mtu": "1442", "bridge.hwaddr": "00:16:3e:32:50:01", "bridge.external_interfaces": tt.before}
			id := f.create("ext", db.NetworkTypeOVN, config)
			require.Equal(t, int64(1), id)
			f.created(id)
			require.NoError(t, f.load("ext").setup(false))

			before := map[string]ovnCleanupAttachment{}
			for entry := range strings.SplitSeq(tt.before, ",") {
				ifName := strings.Split(entry, "/")[0]
				before[ifName] = f.attachment(portName(ifName), ifName)
				require.Equal(t, string(portName(ifName)), before[ifName].ifaceID)
			}

			if tt.prepare != nil {
				tt.prepare(t, f)
			}

			newConfig := maps.Clone(f.load("ext").Config())
			if tt.after == "" {
				delete(newConfig, "bridge.external_interfaces")
			} else {
				newConfig["bridge.external_interfaces"] = tt.after
			}

			maps.Copy(newConfig, tt.extraConfig)

			err := f.load("ext").Update(api.NetworkPut{Config: newConfig}, "", request.ClientTypeNormal)
			if tt.expectedErr != "" {
				require.ErrorContains(t, err, tt.expectedErr)
			} else {
				require.NoError(t, err)
			}

			tt.check(t, f, before)
		})
	}
}
