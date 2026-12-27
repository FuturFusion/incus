package drivers

import (
	"context"
	"encoding/json"
	"maps"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/db"
	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/state"
	"github.com/lxc/incus/v7/shared/osinfo"
)

// issue623Saved is the configuration of a VM and the one its saved guest was started with.
type issue623Saved struct {
	current map[string]string
	started map[string]string // No record when nil, as an older version leaves it.
}

// issue623VM returns a VM with the given configuration, and the firmware files of a server.
func issue623VM(t *testing.T, vm issue623Saved, firmware bool) (*qemu, *state.State) {
	t.Helper()

	issue622RequireStart(t)
	d, s := issue323QemuFixture(t, false)
	edk2Path := os.Getenv("INCUS_EDK2_PATH") // The fixture's own directory.
	for _, name := range []string{"OVMF_CODE.4MB.fd", "OVMF_VARS.4MB.fd", "OVMF_VARS.4MB.ms.fd", "seabios.bin"} {
		require.NoError(t, os.WriteFile(filepath.Join(edk2Path, name), []byte("new "+name), 0o600))
	}

	delete(d.expandedConfig, "snapshots.schedule")
	for _, config := range []map[string]string{d.localConfig, d.expandedConfig} {
		delete(config, "security.secureboot")
		maps.Copy(config, vm.current)
	}

	if !firmware {
		d.expandedConfig["raw.qemu"] = "-bios none"
	}

	bootState := map[string]any{}
	require.NoError(t, json.Unmarshal([]byte(issue581BootState), &bootState))
	bootState["io_threads"] = qemuIOThreadCount
	if vm.started != nil {
		bootState["config"] = vm.started
	}

	encoded, err := json.Marshal(bootState)
	require.NoError(t, err)
	require.NoError(t, d.VolatileSet(map[string]string{"volatile.vm.boot_state": string(encoded)}))

	return d, s
}

// issue623Start starts a VM up to its QEMU, which the fixture can't launch, and returns its machine.
func issue623Start(t *testing.T, d *qemu, stateful bool) map[string]map[string]string {
	t.Helper()

	expandedConfig := maps.Clone(d.expandedConfig)
	d.stateful = stateful
	require.Error(t, d.start(stateful, nil, nil))
	require.FileExists(t, filepath.Join(d.RunPath(), "qemu.conf"))

	// What the guest was started with is no setting of the VM.
	for key := range expandedConfig {
		if !strings.HasPrefix(key, "volatile.") {
			require.Equal(t, expandedConfig[key], d.expandedConfig[key])
		}
	}

	machine := map[string]map[string]string{}
	for _, section := range d.conf {
		if strings.HasPrefix(section.Name, "device ") || section.Name == "global" {
			// The host gives out the vsock ID, another one can be free each time.
			delete(section.Entries, "guest-cid")
			machine[section.Name+" "+section.Entries["driver"]] = section.Entries
		}
	}

	return machine
}

// TestIssue623SavedStateKeepsMachine checks that a guest continuing from saved state finds the machine it was started with after a change of settings.
func TestIssue623SavedStateKeepsMachine(t *testing.T) {
	plain := map[string]string{"image.os": "", "image.release": "", "security.csm": "", "security.secureboot": "false"}
	with := func(changes map[string]string) map[string]string {
		config := maps.Clone(plain)
		maps.Copy(config, changes)

		return config
	}

	for _, tc := range []struct {
		name    string
		current map[string]string
		started map[string]string
	}{
		{name: "csm-on", current: with(map[string]string{"security.csm": "true"}), started: plain},
		{name: "csm-off", current: plain, started: with(map[string]string{"security.csm": "true"})},
		{name: "windows", current: with(map[string]string{"image.os": "Windows", "security.iommu": "true"}), started: with(map[string]string{"security.iommu": "true"})},
		{name: "not-windows", current: with(map[string]string{"security.iommu": "true"}), started: with(map[string]string{"image.os": "Windows", "security.iommu": "true"})},
		{name: "netbsd", current: with(map[string]string{"image.os": "NetBSD"}), started: plain},
		{name: "old-centos", current: with(map[string]string{"image.os": "centos", "image.release": "6"}), started: plain},
		{name: "new-centos", current: with(map[string]string{"image.os": "centos", "image.release": "9"}), started: with(map[string]string{"image.os": "centos", "image.release": "6"})},
		{name: "unchanged", current: plain, started: plain},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d, _ := issue623VM(t, issue623Saved{current: tc.started}, false)
			started := issue623Start(t, d, false)

			d, _ = issue623VM(t, issue623Saved{current: tc.current}, false)
			changed := issue623Start(t, d, false)
			if tc.name != "unchanged" {
				require.NotEqual(t, started, changed)
			}

			d, _ = issue623VM(t, issue623Saved{current: tc.current, started: tc.started}, false)
			require.Equal(t, started, issue623Start(t, d, true))
			guestOS, _ := osinfo.DetermineOS(tc.current["image.os"])
			require.Equal(t, guestOS, d.GuestOS())

			// Without a record of the settings, and at a full start, the present ones count.
			d, _ = issue623VM(t, issue623Saved{current: tc.current}, false)
			require.Equal(t, changed, issue623Start(t, d, true))
			d, _ = issue623VM(t, issue623Saved{current: tc.current, started: tc.started}, false)
			require.Equal(t, changed, issue623Start(t, d, false))
		})
	}
}

// TestIssue623RecordedSettings checks that a received record only has a say in the settings it is meant for.
func TestIssue623RecordedSettings(t *testing.T) {
	d, _ := issue623VM(t, issue623Saved{
		current: map[string]string{"security.secureboot": "false"},
		started: map[string]string{"security.secureboot": "false", "raw.qemu": "-evil", "raw.qemu.conf": "[evil]", "security.iommu": "true", "limits.memory": "8GiB"},
	}, false)
	machine := issue623Start(t, d, true)
	require.NotContains(t, strings.Join(d.cmdArgs, " "), "evil")
	require.NotContains(t, machine, `device "qemu_iommu" virtio-iommu-pci`)
}

// TestIssue623FirmwareRequest checks that changed firmware settings always reach the first full start, whatever the guest did with its UEFI variables before.
func TestIssue623FirmwareRequest(t *testing.T) {
	const generic, secure, csm = "OVMF_VARS.4MB.fd", "OVMF_VARS.4MB.ms.fd", "seabios.bin"

	for _, tc := range []struct {
		name      string
		secure    string
		csm       string
		started   map[string]string
		file      string // Variables file before the start.
		request   string // volatile.apply_nvram before the start.
		continued string // Variables file that the continuing guest gets.
		kept      string // volatile.apply_nvram afterwards.
		full      string // Variables file at the next full start.
		generated bool   // The full start makes a new file.
	}{
		// Changed while running: the update has only made the request, the guest keeps its file.
		{name: "secure-boot-on-while-running", secure: "true", started: map[string]string{"security.secureboot": "false", "security.csm": ""}, file: generic, request: "true", continued: generic, kept: "true", full: secure, generated: true},
		{name: "secure-boot-off-while-running", secure: "false", started: map[string]string{"security.secureboot": "", "security.csm": ""}, file: secure, request: "true", continued: secure, kept: "true", full: generic, generated: true},
		{name: "csm-on-while-running", secure: "false", csm: "true", started: map[string]string{"security.secureboot": "false", "security.csm": ""}, file: generic, request: "true", continued: generic, kept: "true", full: csm, generated: true},

		// Changed while statefully stopped: the update has only made the new file.
		{name: "secure-boot-on-while-stopped", secure: "true", started: map[string]string{"security.secureboot": "false", "security.csm": ""}, file: secure, continued: generic, kept: "true", full: secure, generated: true},
		{name: "csm-on-while-stopped", secure: "false", csm: "true", started: map[string]string{"security.secureboot": "false", "security.csm": ""}, file: csm, continued: generic, kept: "true", full: csm, generated: true},

		// A stateful snapshot brings the old file back after a profile changed.
		{name: "secure-boot-on-since-snapshot", secure: "true", started: map[string]string{"security.secureboot": "false", "security.csm": ""}, file: generic, continued: generic, kept: "true", full: secure, generated: true},

		// An older version started the VM, so only the request tells.
		{name: "secure-boot-on-without-record", secure: "true", file: secure, request: "true", continued: secure, kept: "true", full: secure, generated: true},

		// Nothing changed: the guest's variables stay.
		{name: "unchanged", secure: "false", started: map[string]string{"security.secureboot": "false", "security.csm": ""}, file: generic, continued: generic, full: generic},
	} {
		t.Run(tc.name, func(t *testing.T) {
			current := map[string]string{"security.secureboot": tc.secure}
			if tc.csm != "" {
				current["security.csm"] = tc.csm
			}

			d, s := issue623VM(t, issue623Saved{current: current, started: tc.started}, true)
			if tc.request != "" {
				require.NoError(t, d.VolatileSet(map[string]string{"volatile.apply_nvram": tc.request}))
			}

			require.NoError(t, os.WriteFile(filepath.Join(d.Path(), tc.file), []byte("guest"), 0o600))
			require.NoError(t, os.Remove(d.nvramPath()))
			require.NoError(t, os.Symlink(tc.file, d.nvramPath()))
			_ = issue623Start(t, d, true)

			name, err := d.nvramFileName()
			require.NoError(t, err)
			require.Equal(t, tc.continued, name)

			stored := map[string]string{}
			err = s.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
				var value string
				row := tx.Tx().QueryRowContext(ctx, "SELECT value FROM instances_config WHERE key = 'volatile.apply_nvram'")
				if row.Scan(&value) == nil {
					stored["volatile.apply_nvram"] = value
				}

				return nil
			})
			require.NoError(t, err)
			require.Equal(t, tc.kept, stored["volatile.apply_nvram"])
			require.Equal(t, tc.kept, d.localConfig["volatile.apply_nvram"])

			// QEMU writes the variables of the guest into the file it got.
			require.NoError(t, os.WriteFile(filepath.Join(d.Path(), name), []byte("guest"), 0o600))
			_ = issue623Start(t, d, false)
			name, err = d.nvramFileName()
			require.NoError(t, err)
			require.Equal(t, tc.full, name)
			require.Empty(t, d.localConfig["volatile.apply_nvram"])

			content, err := os.ReadFile(d.nvramPath())
			require.NoError(t, err)
			if tc.generated {
				require.Equal(t, "new "+tc.full, string(content))
			} else {
				require.Equal(t, "guest", string(content))
			}
		})
	}
}

// TestIssue623FullStartOfSavedGuest checks that the request for new UEFI variables lasts as long as there is a saved guest that could overwrite them.
func TestIssue623FullStartOfSavedGuest(t *testing.T) {
	d, _ := issue623VM(t, issue623Saved{current: map[string]string{"security.secureboot": "true"}}, true)
	require.NoError(t, d.VolatileSet(map[string]string{"volatile.apply_nvram": "true"}))

	// A full start that fails before the saved state is dropped.
	d.stateful = true
	d.expandedDevices["missing"] = deviceConfig.Device{"type": "disk", "source": filepath.Join(t.TempDir(), "missing"), "path": "/mnt"}
	require.ErrorContains(t, d.start(false, nil, nil), "missing")
	require.True(t, d.stateful)
	require.Equal(t, "true", d.localConfig["volatile.apply_nvram"])

	delete(d.expandedDevices, "missing")
	require.Error(t, d.start(false, nil, nil))
	require.False(t, d.stateful)
	require.Empty(t, d.localConfig["volatile.apply_nvram"])
	name, err := d.nvramFileName()
	require.NoError(t, err)
	require.Equal(t, "OVMF_VARS.4MB.ms.fd", name)
}

// TestIssue623UpdateOfSavedGuest checks that changed firmware settings of a VM with saved state are requested for its next full start, also when an older version left no record.
func TestIssue623UpdateOfSavedGuest(t *testing.T) {
	for _, tc := range []struct {
		name     string
		stateful bool
		change   map[string]string
		request  string
	}{
		{name: "secure-boot", stateful: true, change: map[string]string{"security.secureboot": "true"}, request: "true"},
		{name: "csm", stateful: true, change: map[string]string{"security.csm": "true"}, request: "true"},
		{name: "other-key", stateful: true, change: map[string]string{"user.key": "1"}},
		{name: "nothing-saved", change: map[string]string{"security.secureboot": "true"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d, _ := issue623VM(t, issue623Saved{current: map[string]string{"security.secureboot": "false"}}, true)
			d.stateful = tc.stateful
			config := maps.Clone(d.localConfig)
			maps.Copy(config, tc.change)
			require.NoError(t, d.Update(db.InstanceArgs{Architecture: d.architecture, Config: config, Devices: d.localDevices, Type: instancetype.VM}, true))
			require.Equal(t, tc.request, d.localConfig["volatile.apply_nvram"])
		})
	}
}
