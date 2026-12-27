package drivers

import (
	"maps"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/instance/drivers/edk2"
	"github.com/lxc/incus/v7/internal/server/state"
)

const (
	issue816Default = "initial.nvram-binary.8be4df61-93ca-11d2-aa0d-00e098032b8c.Issue816"
	issue816NoStore = "include an NVRAM but NVRAM modifications are required"
)

// issue816Guest is the guest's own variables file, which no template holds.
var issue816Guest = map[string]string{issue813Generic: "guest boot entries"}

// issue816VM returns a stopped VM that uses its own UEFI variables and has a leftover local copy of them, on a host whose firmware differs from the fixture's as named.
func issue816VM(t *testing.T, config map[string]string, firmware string) (*qemu, *state.State) {
	t.Helper()

	d, s := issue813VM(t, config, issue816Guest, issue813Generic)
	require.NoError(t, os.MkdirAll(d.RunPath(), 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(d.RunPath(), issue813Generic), []byte("local copy"), 0o600))

	edk2Path := os.Getenv("INCUS_EDK2_PATH")
	switch firmware {
	case "sev":
		require.NoError(t, os.WriteFile(filepath.Join(edk2Path, "OVMF.amdsev.fd"), []byte("new OVMF.amdsev.fd"), 0o600))
	case "unavailable", "unresolvable":
		require.NoError(t, os.Remove(filepath.Join(edk2Path, issue813Secure)))
		want := 0
		if firmware == "unresolvable" {
			require.NoError(t, os.Symlink("missing", filepath.Join(edk2Path, issue813Secure)))
			want = 1
		}

		// The host's own firmware directories are searched too.
		pairs, err := edk2.GetArchitectureFirmwarePairsForUsage(d.architecture, edk2.SECUREBOOT)
		require.NoError(t, err)
		if len(pairs) != want {
			t.Skip("The host has Secure Boot firmware of its own")
		}
	}

	return d, s
}

// issue816RequireKept checks that the VM still has its own UEFI variables and their local copy.
func issue816RequireKept(t *testing.T, d *qemu) {
	t.Helper()

	files, link := issue813Files(t, d)
	require.Equal(t, issue816Guest, files)
	require.Equal(t, issue813Generic, link)
	content, err := os.ReadFile(filepath.Join(d.RunPath(), issue813Generic))
	require.NoError(t, err)
	require.Equal(t, "local copy", string(content))
}

// issue816Stored returns the stored settings that a refusal leaves alone.
func issue816Stored(t *testing.T, s *state.State, d *qemu) map[string]string {
	t.Helper()

	stored := map[string]string{}
	for _, key := range []string{"security.csm", "security.secureboot", "security.sev", issue816Default, "volatile.apply_nvram"} {
		stored[key] = issue813Stored(t, s, d, key)
	}

	return stored
}

// TestIssue816RefusedStoppedChange checks that a refused firmware change of a stopped VM leaves its UEFI variables, their local copy and its settings alone, and that its next start uses them.
func TestIssue816RefusedStoppedChange(t *testing.T) {
	withDefault := map[string]string{"security.secureboot": "false", "security.csm": "", issue816Default: "AQ=="}
	for _, tc := range []struct {
		name     string
		config   map[string]string
		firmware string // How the host's firmware differs from the fixture's.
		change   map[string]string
		refusal  string
	}{
		{name: "csm-with-binary-default", config: withDefault, change: map[string]string{"security.csm": "true"}, refusal: issue816NoStore},
		{name: "unified-sev-with-binary-default", config: withDefault, firmware: "sev", change: map[string]string{"security.sev": "true", "security.secureboot": "true"}, refusal: issue816NoStore},
		{name: "unavailable-secure-boot-with-binary-default", config: withDefault, firmware: "unavailable", change: map[string]string{"security.secureboot": "true"}, refusal: issue816NoStore},
		{name: "unresolvable-secure-boot-template", config: map[string]string{"security.secureboot": "false", "security.csm": ""}, firmware: "unresolvable", change: map[string]string{"security.secureboot": "true"}, refusal: "Couldn't find one of the required UEFI firmware files"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d, s := issue816VM(t, tc.config, tc.firmware)
			localConfig := maps.Clone(d.localConfig)
			expandedConfig := maps.Clone(d.expandedConfig)
			stored := issue816Stored(t, s, d)

			require.ErrorContains(t, issue813Update(d, tc.change, true), tc.refusal)
			issue816RequireKept(t, d)
			require.Equal(t, localConfig, d.localConfig)
			require.Equal(t, expandedConfig, d.expandedConfig)
			require.Equal(t, stored, issue816Stored(t, s, d))

			// The next start uses the guest's own variables.
			configured, err := issue813Start(t, d, false)
			require.Truef(t, configured, "Start failed before writing qemu.conf: %v", err)
			files, link := issue813Files(t, d)
			require.Equal(t, issue816Guest, files)
			require.Equal(t, issue813Generic, link)
		})
	}
}

// TestIssue816RefusedRegeneration checks that a reset or a start that can't make the UEFI variables of the configured firmware keeps the current ones, also when tried again.
func TestIssue816RefusedRegeneration(t *testing.T) {
	config := map[string]string{"security.secureboot": "false", "security.csm": "true", issue816Default: "AQ=="}
	for _, tc := range []struct {
		name  string
		start bool
	}{
		{name: "reset-csm-with-default"},
		{name: "start-csm-with-default", start: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d, s := issue816VM(t, config, "")
			if tc.start {
				require.NoError(t, d.VolatileSet(map[string]string{"volatile.apply_nvram": "true"}))
			}

			stored := issue816Stored(t, s, d)
			for attempt := range 2 {
				var err error
				if attempt == 0 && !tc.start {
					err = d.ResetNVRAM()
				} else {
					// The configured firmware still can't be used, so a start refuses as well.
					_, err = issue813Start(t, d, false)
				}

				require.ErrorContains(t, err, issue816NoStore)
				issue816RequireKept(t, d)
				require.Equal(t, stored, issue816Stored(t, s, d))
				require.Equal(t, stored["volatile.apply_nvram"], d.localConfig["volatile.apply_nvram"])
				for key, value := range config {
					require.Equalf(t, value, d.localConfig[key], "Local %q", key)
					require.Equalf(t, value, d.expandedConfig[key], "Expanded %q", key)
				}
			}
		})
	}
}
