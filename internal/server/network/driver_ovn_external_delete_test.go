//go:build linux && cgo && !agent

package network

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/cluster/request"
	"github.com/lxc/incus/v7/internal/server/db"
	networkOVN "github.com/lxc/incus/v7/internal/server/network/ovn"
)

// TestOVNExternalInterfaceDelete checks that deleting a network leaves alone the external interfaces another network has taken over.
func TestOVNExternalInterfaceDelete(t *testing.T) {
	if os.Geteuid() != 0 {
		t.Skip("Attaching host interfaces needs root")
	}

	portName := func(networkID int64, ifName string) networkOVN.OVNSwitchPort {
		return networkOVN.OVNSwitchPort(fmt.Sprintf("incus-net%d-external-n1-%s", networkID, ifName))
	}

	tests := []struct {
		name    string
		a       string
		b       string
		ifName  string
		prepare func(t *testing.T, f *ovnCleanupFixture)
		check   func(t *testing.T, f *ovnCleanupFixture, before ovnCleanupAttachment)
	}{
		{
			name:   "taken-over",
			a:      "lo",
			b:      "lo",
			ifName: "lo",
			check: func(t *testing.T, f *ovnCleanupFixture, before ovnCleanupAttachment) {
				assert.Equal(t, before, f.attachment(portName(2, "lo"), "lo"))
				assert.True(t, InterfaceExists("lo"))
			},
		},
		{
			name:   "extended-taken-over",
			a:      " i366v5/i366p0/5 , i366v6/i366p0/6 ",
			b:      "i366v5",
			ifName: "i366v5",
			check: func(t *testing.T, f *ovnCleanupFixture, before ovnCleanupAttachment) {
				assert.Equal(t, before, f.attachment(portName(2, "i366v5"), "i366v5"))
				assert.True(t, InterfaceExists("i366v5"))
				assert.Equal(t, ovnCleanupAttachment{}, f.attachment(portName(1, "i366v6"), "i366v6"))
				assert.False(t, InterfaceExists("i366v6"))
			},
		},
		{
			name:   "own",
			a:      "lo",
			ifName: "lo",
			check: func(t *testing.T, f *ovnCleanupFixture, before ovnCleanupAttachment) {
				assert.Equal(t, ovnCleanupAttachment{}, f.attachment(portName(1, "lo"), "lo"))
				assert.True(t, InterfaceExists("lo"))
			},
		},
		{
			name:   "foreign-prefix",
			a:      "lo",
			ifName: "lo",
			prepare: func(t *testing.T, f *ovnCleanupFixture) {
				f.setIfaceID("lo", "incus-net10-external-n1-lo")
				require.Equal(t, "incus-net10-external-n1-lo", f.attachment(portName(1, "lo"), "lo").ifaceID)
			},
			check: func(t *testing.T, f *ovnCleanupFixture, before ovnCleanupAttachment) {
				before.switchPort = ""
				assert.Equal(t, before, f.attachment(portName(1, "lo"), "lo"))
				assert.True(t, InterfaceExists("lo"))
			},
		},
		{
			name:   "extended-association-cleared",
			a:      "i366v5/i366p0/5",
			ifName: "i366v5",
			prepare: func(t *testing.T, f *ovnCleanupFixture) {
				f.setIfaceID("i366v5", "")

				cleared := f.attachment(portName(1, "i366v5"), "i366v5")
				require.NotEmpty(t, cleared.port)
				require.NotEmpty(t, cleared.iface)
				require.Empty(t, cleared.ifaceID)
			},
			check: func(t *testing.T, f *ovnCleanupFixture, before ovnCleanupAttachment) {
				assert.Equal(t, ovnCleanupAttachment{}, f.attachment(portName(1, "i366v5"), "i366v5"))
				assert.False(t, InterfaceExists("i366v5"))
			},
		},
		{
			name:   "extended-ovs-missing",
			a:      "i366v5/i366p0/5",
			ifName: "i366v5",
			prepare: func(t *testing.T, f *ovnCleanupFixture) {
				vswitch, err := f.s.OVS()
				require.NoError(t, err)
				require.NoError(t, vswitch.DeleteBridgePort(context.Background(), "br-int", "i366v5"))
				require.True(t, InterfaceExists("i366v5"))
			},
			check: func(t *testing.T, f *ovnCleanupFixture, before ovnCleanupAttachment) {
				assert.Equal(t, ovnCleanupAttachment{}, f.attachment(portName(1, "i366v5"), "i366v5"))
				assert.False(t, InterfaceExists("i366v5"))
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			out, err := exec.Command("ip", "link", "add", "i366p0", "type", "dummy").CombinedOutput()
			require.NoError(t, err, string(out))
			t.Cleanup(func() { _ = exec.Command("ip", "link", "del", "i366p0").Run() })

			f := ovnCleanupNewFixture(t)

			idA := f.create("a", db.NetworkTypeOVN, map[string]string{"network": "none", "ipv4.address": "10.32.5.1/24", "ipv6.address": "none", "bridge.mtu": "1442", "bridge.hwaddr": "00:16:3e:32:50:01", "bridge.external_interfaces": tt.a})
			require.Equal(t, int64(1), idA)
			f.created(idA)
			require.NoError(t, f.load("a").setup(false))

			// Every interface listed by A is attached to A's port.
			ifNames := []string{}
			attached := map[string]ovnCleanupAttachment{}
			for entry := range strings.SplitSeq(tt.a, ",") {
				ifName := strings.TrimSpace(strings.Split(entry, "/")[0])
				ifNames = append(ifNames, ifName)
				attached[ifName] = f.attachment(portName(1, ifName), ifName)
				require.NotEmpty(t, attached[ifName].switchPort)
				require.NotEmpty(t, attached[ifName].port)
				require.Equal(t, string(portName(1, ifName)), attached[ifName].ifaceID)
			}

			// B takes over the same OVS port and interface.
			owner := int64(1)
			if tt.b != "" {
				idB := f.create("b", db.NetworkTypeOVN, map[string]string{"network": "none", "ipv4.address": "10.32.6.1/24", "ipv6.address": "none", "bridge.mtu": "1442", "bridge.hwaddr": "00:16:3e:32:60:01", "bridge.external_interfaces": tt.b})
				require.Equal(t, int64(2), idB)
				f.created(idB)
				require.NoError(t, f.load("b").setup(false))

				takenOver := f.attachment(portName(2, tt.b), tt.b)
				require.NotEmpty(t, takenOver.switchPort)
				require.Equal(t, attached[tt.b].port, takenOver.port)
				require.Equal(t, attached[tt.b].iface, takenOver.iface)
				require.Equal(t, string(portName(2, tt.b)), takenOver.ifaceID)
				owner = 2
			}

			if tt.prepare != nil {
				tt.prepare(t, f)
			}

			before := f.attachment(portName(owner, tt.ifName), tt.ifName)
			require.NoError(t, f.load("a").Delete(request.ClientTypeNormal))

			for _, ifName := range ifNames {
				assert.Empty(t, f.attachment(portName(1, ifName), ifName).switchPort)
			}

			assert.True(t, InterfaceExists("i366p0"))
			tt.check(t, f, before)
		})
	}
}
