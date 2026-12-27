package drivers

import (
	"bytes"
	"context"
	"encoding/binary"
	"maps"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/db"
	dbCluster "github.com/lxc/incus/v7/internal/server/db/cluster"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/state"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/uefi"
	"github.com/lxc/incus/v7/shared/util"
)

const (
	issue813Generic = "OVMF_VARS.4MB.fd"
	issue813Secure  = "OVMF_VARS.4MB.ms.fd"
	issue813CSM     = "seabios.bin"
)

// issue813VM returns a stopped VM with the given settings, recorded as those its machine was built with, and the guest's own variables files.
func issue813VM(t *testing.T, config map[string]string, files map[string]string, link string) (*qemu, *state.State) {
	t.Helper()

	d, s := issue623VM(t, issue623Saved{current: config, started: config}, true)
	require.NoError(t, os.Remove(filepath.Join(d.Path(), "OVMF_VARS_4M.fd")))
	for name, content := range files {
		require.NoError(t, os.WriteFile(filepath.Join(d.Path(), name), []byte(content), 0o600))
	}

	require.NoError(t, os.Remove(d.nvramPath()))
	require.NoError(t, os.Symlink(link, d.nvramPath()))

	return d, s
}

// issue813Running makes the VM look running through a QEMU model on its monitor socket, and returns how to stop it.
func issue813Running(t *testing.T, d *qemu) func() {
	t.Helper()

	require.NoError(t, os.MkdirAll(d.RunPath(), 0o700))
	require.NoError(t, os.MkdirAll(d.LogPath(), 0o700))
	model := &issue581QEMU{devices: map[string]issue581Device{}}
	listener, err := net.Listen("unix", d.monitorPath())
	require.NoError(t, err)
	go func() {
		conn, err := listener.Accept()
		if err == nil {
			model.serve(conn)
		}
	}()

	monitor, err := d.qmpConnect()
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		model.mu.Lock()
		defer model.mu.Unlock()
		return slices.Contains(model.commands, "ringbuf-read")
	}, 10*time.Second, time.Millisecond)
	require.True(t, d.IsRunning())

	stopped := false
	stop := func() {
		if !stopped {
			stopped = true
			monitor.Disconnect()
			_ = listener.Close()
		}
	}

	t.Cleanup(stop)

	return stop
}

// issue813Files returns the variables files in the instance directory and the one the NVRAM link names.
func issue813Files(t *testing.T, d *qemu) (map[string]string, string) {
	t.Helper()

	entries, err := os.ReadDir(d.Path())
	require.NoError(t, err)
	files := map[string]string{}
	for _, entry := range entries {
		if strings.HasSuffix(entry.Name(), ".fd") || entry.Name() == issue813CSM {
			content, err := os.ReadFile(filepath.Join(d.Path(), entry.Name()))
			require.NoError(t, err)
			files[entry.Name()] = string(content)
		}
	}

	link, err := os.Readlink(d.nvramPath())
	require.NoError(t, err)

	return files, link
}

// issue813Stored returns a key of the VM's stored configuration.
func issue813Stored(t *testing.T, s *state.State, d *qemu, key string) string {
	t.Helper()

	var config map[string]string
	require.NoError(t, s.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		var err error
		config, err = dbCluster.GetInstanceConfig(ctx, tx.Tx(), d.id)

		return err
	}))

	return config[key]
}

// issue813Start starts a VM up to its QEMU, which the fixture can't launch, and returns whether the start got to the QEMU configuration and its error.
func issue813Start(t *testing.T, d *qemu, stateful bool) (bool, error) {
	t.Helper()

	confPath := filepath.Join(d.RunPath(), "qemu.conf")
	_ = os.Remove(confPath)
	d.stateful = stateful
	err := d.start(stateful, nil, nil)
	require.Error(t, err)

	return util.PathExists(confPath), err
}

// issue813Update changes settings of the VM.
func issue813Update(d *qemu, change map[string]string, userRequested bool) error {
	config := maps.Clone(d.localConfig)
	maps.Copy(config, change)

	return d.Update(db.InstanceArgs{Architecture: d.architecture, Config: config, Devices: d.localDevices, Type: instancetype.VM}, userRequested)
}

// TestIssue813RunningChange checks that a running guest keeps its UEFI variables file for live moves when its firmware settings change, and that its next full start makes the new one.
func TestIssue813RunningChange(t *testing.T) {
	plain := map[string]string{"security.secureboot": "false", "security.csm": ""}
	for _, tc := range []struct {
		name          string
		started       map[string]string
		change        map[string]string
		file          string // The variables file of the running guest.
		next          string // The variables file of the new settings.
		userRequested bool
	}{
		{name: "secure-boot-off", started: map[string]string{"security.secureboot": "", "security.csm": ""}, change: map[string]string{"security.secureboot": "false"}, file: issue813Secure, next: issue813Generic, userRequested: true},
		{name: "secure-boot-on", started: plain, change: map[string]string{"security.secureboot": "true"}, file: issue813Generic, next: issue813Secure, userRequested: true},
		{name: "csm-on", started: plain, change: map[string]string{"security.csm": "true"}, file: issue813Generic, next: issue813CSM, userRequested: true},
		{name: "csm-off", started: map[string]string{"security.secureboot": "false", "security.csm": "true"}, change: map[string]string{"security.csm": "false"}, file: issue813CSM, next: issue813Generic, userRequested: true},
		{name: "secure-boot-on-not-user-requested", started: plain, change: map[string]string{"security.secureboot": "true"}, file: issue813Generic, next: issue813Secure},
	} {
		t.Run(tc.name, func(t *testing.T) {
			guest := map[string]string{tc.file: "guest " + tc.file}
			d, s := issue813VM(t, tc.started, guest, tc.file)
			stop := issue813Running(t, d)
			runCopy := filepath.Join(d.RunPath(), tc.file)
			require.NoError(t, os.WriteFile(runCopy, []byte("running "+tc.file), 0o600))

			require.NoError(t, issue813Update(d, tc.change, tc.userRequested))
			files, link := issue813Files(t, d)
			require.Equal(t, guest, files)
			require.Equal(t, tc.file, link)
			content, err := os.ReadFile(runCopy)
			require.NoError(t, err)
			require.Equal(t, "running "+tc.file, string(content))
			require.Equal(t, "true", issue813Stored(t, s, d, "volatile.apply_nvram"))
			require.Equal(t, "true", d.localConfig["volatile.apply_nvram"])
			stop()

			// Targets of live moves on the shared pool continue the guest on its machine and its variables file.
			for range 2 {
				d.migrationSharedConfig = true
				configured, _ := issue813Start(t, d, true)
				require.True(t, configured)
				files, link = issue813Files(t, d)
				require.Equal(t, guest, files)
				require.Equal(t, tc.file, link)
				require.Equal(t, "true", issue813Stored(t, s, d, "volatile.apply_nvram"))
			}

			// The next full start makes the variables of the new settings.
			d.migrationSharedConfig = false
			configured, _ := issue813Start(t, d, false)
			require.True(t, configured)
			files, link = issue813Files(t, d)
			require.Equal(t, map[string]string{tc.next: "new " + tc.next}, files)
			require.Equal(t, tc.next, link)
			require.Empty(t, issue813Stored(t, s, d, "volatile.apply_nvram"))
		})
	}
}

// TestIssue813RefusedRunningChange checks that a refused firmware change of a running VM leaves its UEFI variables and settings alone.
func TestIssue813RefusedRunningChange(t *testing.T) {
	plain := map[string]string{"security.secureboot": "false", "security.csm": ""}
	withBinary := maps.Clone(plain)
	withBinary["initial.nvram-binary.8be4df61-93ca-11d2-aa0d-00e098032b8c.Issue813"] = "AQ=="
	for _, tc := range []struct {
		name    string
		config  map[string]string
		change  map[string]string
		trigger bool // The database refuses the update.
		refusal string
	}{
		{name: "csm-on-with-existing-binary-default", config: withBinary, change: map[string]string{"security.csm": "true"}, refusal: "include an NVRAM but NVRAM modifications are required"},
		{name: "database-write-fails", config: plain, change: map[string]string{"security.secureboot": "true"}, trigger: true, refusal: "not saved"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			guest := map[string]string{issue813Generic: "guest"}
			d, s := issue813VM(t, tc.config, guest, issue813Generic)
			_ = issue813Running(t, d)
			runCopy := filepath.Join(d.RunPath(), issue813Generic)
			require.NoError(t, os.WriteFile(runCopy, []byte("running"), 0o600))
			if tc.trigger {
				require.NoError(t, s.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
					_, err := tx.Tx().ExecContext(ctx, "CREATE TRIGGER issue813 BEFORE UPDATE ON instances BEGIN SELECT RAISE(ABORT, 'not saved'); END")
					return err
				}))
			}

			stored := map[string]string{}
			for key := range tc.change {
				stored[key] = issue813Stored(t, s, d, key)
			}

			require.ErrorContains(t, issue813Update(d, tc.change, true), tc.refusal)
			files, link := issue813Files(t, d)
			require.Equal(t, guest, files)
			require.Equal(t, issue813Generic, link)
			content, err := os.ReadFile(runCopy)
			require.NoError(t, err)
			require.Equal(t, "running", string(content))
			for key := range tc.change {
				require.Equal(t, tc.config[key], d.localConfig[key])
				require.Equal(t, stored[key], issue813Stored(t, s, d, key))
			}

			require.Empty(t, d.localConfig["volatile.apply_nvram"])
			require.Empty(t, issue813Stored(t, s, d, "volatile.apply_nvram"))
		})
	}
}

// TestIssue813StoppedChange checks that a stopped VM still gets the UEFI variables of changed firmware settings at once.
func TestIssue813StoppedChange(t *testing.T) {
	d, s := issue813VM(t, map[string]string{"security.secureboot": "false", "security.csm": ""}, map[string]string{issue813Generic: "guest"}, issue813Generic)
	require.NoError(t, issue813Update(d, map[string]string{"security.secureboot": "true"}, true))
	files, link := issue813Files(t, d)
	require.Equal(t, map[string]string{issue813Secure: "new " + issue813Secure}, files)
	require.Equal(t, issue813Secure, link)
	require.Empty(t, issue813Stored(t, s, d, "volatile.apply_nvram"))
}

// TestIssue813FullStartOtherFirmware checks that a full start without a request makes new UEFI variables only when the linked file belongs to other firmware settings.
func TestIssue813FullStartOtherFirmware(t *testing.T) {
	generic := map[string]string{"security.secureboot": "false", "security.csm": ""}
	secure := map[string]string{"security.secureboot": "true", "security.csm": ""}
	csm := map[string]string{"security.secureboot": "false", "security.csm": "true"}
	for _, tc := range []struct {
		name       string
		config     map[string]string
		files      map[string]string
		link       string
		uninstall  string // A firmware variables template that isn't installed on the host.
		noFirmware bool   // The firmware path doesn't exist.
		stateful   bool
		regenerate string // The variables file the start makes, none when the files must stay.
		configured bool   // The start gets to the QEMU configuration.
		failure    string // Otherwise it fails as before.
	}{
		{name: "generic-with-secure-boot-file", config: generic, files: map[string]string{issue813Secure: "guest"}, link: issue813Secure, regenerate: issue813Generic, configured: true},
		{name: "secure-boot-with-generic-file", config: secure, files: map[string]string{issue813Generic: "guest"}, link: issue813Generic, regenerate: issue813Secure, configured: true},
		{name: "csm-with-generic-file", config: csm, files: map[string]string{issue813Generic: "guest"}, link: issue813Generic, regenerate: issue813CSM, configured: true},
		{name: "generic-with-csm-file", config: generic, files: map[string]string{issue813CSM: "guest"}, link: issue813CSM, regenerate: issue813Generic, configured: true},
		{name: "spare-file", config: generic, files: map[string]string{issue813Secure: "guest", issue813Generic: "spare"}, link: issue813Secure, regenerate: issue813Generic, configured: true},
		{name: "matching-secure-boot", config: secure, files: map[string]string{issue813Secure: "guest"}, link: issue813Secure, configured: true},
		{name: "matching-generic", config: generic, files: map[string]string{issue813Generic: "guest"}, link: issue813Generic, configured: true},
		{name: "matching-csm", config: csm, files: map[string]string{issue813CSM: "guest"}, link: issue813CSM, configured: true},
		{name: "firmware-of-file-not-installed", config: generic, files: map[string]string{issue813Secure: "guest"}, link: issue813Secure, uninstall: issue813Secure, failure: "Unexpected UEFI variables file name"},
		{name: "firmware-path-missing", config: generic, files: map[string]string{issue813Secure: "guest"}, link: issue813Secure, noFirmware: true, failure: "INCUS_EDK2_PATH set to"},
		{name: "continuing-guest", config: generic, files: map[string]string{issue813Secure: "guest"}, link: issue813Secure, stateful: true, failure: "Unable to locate matching firmware"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d, _ := issue813VM(t, tc.config, tc.files, tc.link)
			if tc.uninstall != "" {
				require.NoError(t, os.Remove(filepath.Join(os.Getenv("INCUS_EDK2_PATH"), tc.uninstall)))
			}

			if tc.noFirmware {
				t.Setenv("INCUS_EDK2_PATH", filepath.Join(t.TempDir(), "missing"))
			}

			configured, err := issue813Start(t, d, tc.stateful)
			require.Equal(t, tc.configured, configured)
			if tc.failure != "" {
				require.ErrorContains(t, err, tc.failure)
			}

			files, link := issue813Files(t, d)
			if tc.regenerate != "" {
				require.Equal(t, map[string]string{tc.regenerate: "new " + tc.regenerate}, files)
				require.Equal(t, tc.regenerate, link)
			} else {
				require.Equal(t, tc.files, files)
				require.Equal(t, tc.link, link)
			}
		})
	}
}

// issue813Store returns a UEFI variable store that uefi.ParseNVRAM accepts, holding one variable of the guest.
func issue813Store(t *testing.T) []byte {
	t.Helper()

	guid := func(s string) []byte {
		b, err := uuid.MustParse(s).MarshalBinary()
		require.NoError(t, err)

		return append([]byte{b[3], b[2], b[1], b[0], b[5], b[4], b[7], b[6]}, b[8:]...)
	}

	// Firmware volume header with one block map entry, then an empty authenticated variable store.
	const fvLength, headerLength, varSize = 0x2000, 72, 0x1000
	data := append(make([]byte, 16), guid(uefi.EfiSystemNvDataFvGuid)...)
	data = binary.LittleEndian.AppendUint64(data, fvLength)
	data = append(data, "_FVH"...)
	data = binary.LittleEndian.AppendUint32(data, 0x4feff)
	data = binary.LittleEndian.AppendUint16(data, headerLength)
	data = append(data, 0, 0, 0, 0, 0, 2)
	data = binary.LittleEndian.AppendUint32(data, 2)
	data = binary.LittleEndian.AppendUint32(data, fvLength/2)
	data = append(data, make([]byte, 8)...)
	var sum uint16
	for i := 0; i < headerLength; i += 2 {
		sum += binary.LittleEndian.Uint16(data[i:])
	}

	binary.LittleEndian.PutUint16(data[50:], -sum)
	data = append(data, guid(uefi.EfiAuthenticatedVariableGuid)...)
	data = binary.LittleEndian.AppendUint32(data, varSize)
	data = append(data, 0x5a, 0xfe, 0, 0, 0, 0, 0, 0)
	data = append(data, bytes.Repeat([]byte{0xff}, fvLength-len(data))...)

	store, err := uefi.ParseNVRAM(data)
	require.NoError(t, err)
	attributes := api.InstanceNVRAMVariablePut{Attributes: []string{"NON_VOLATILE", "BOOTSERVICE_ACCESS", "RUNTIME_ACCESS"}}
	require.NoError(t, store.Set(uefi.EfiGlobalVariableGuid, "Issue813", api.InstanceNVRAMVariable{InstanceNVRAMVariablePut: attributes, Binary: []byte{8, 1, 3}}))
	content, err := store.Bytes()
	require.NoError(t, err)

	return content
}

// TestIssue813NVRAMOfRunningChange checks that the UEFI variables of a running VM with changed firmware settings are the guest's own.
func TestIssue813NVRAMOfRunningChange(t *testing.T) {
	d, _ := issue813VM(t, map[string]string{"security.secureboot": "false", "security.csm": ""}, map[string]string{issue813Generic: string(issue813Store(t))}, issue813Generic)
	_ = issue813Running(t, d)
	store, err := d.GetNVRAM()
	require.NoError(t, err)
	require.True(t, store.Has(uefi.EfiGlobalVariableGuid, "Issue813"))

	require.NoError(t, issue813Update(d, map[string]string{"security.secureboot": "true"}, true))
	store, err = d.GetNVRAM()
	require.NoError(t, err)
	value, ok := store.Get(uefi.EfiGlobalVariableGuid, "Issue813")
	require.True(t, ok)
	require.Equal(t, []byte{8, 1, 3}, value.Binary)
}

// TestIssue813NVRAMOfStoppedChange checks that a stopped VM with a pending firmware change shows the guest's own UEFI variables, unless they are in its saved state.
func TestIssue813NVRAMOfStoppedChange(t *testing.T) {
	for _, tc := range []struct {
		name     string
		stateful bool
	}{
		{name: "stopped"},
		{name: "saved-state", stateful: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d, _ := issue813VM(t, map[string]string{"security.secureboot": "false", "security.csm": ""}, map[string]string{issue813Secure: string(issue813Store(t))}, issue813Secure)
			require.NoError(t, d.VolatileSet(map[string]string{"volatile.apply_nvram": "true"}))
			d.stateful = tc.stateful
			store, err := d.GetNVRAM()
			if tc.stateful {
				require.ErrorContains(t, err, "Unable to locate matching firmware")
				require.Nil(t, store)
				return
			}

			require.NoError(t, err)
			value, ok := store.Get(uefi.EfiGlobalVariableGuid, "Issue813")
			require.True(t, ok)
			require.Equal(t, []byte{8, 1, 3}, value.Binary)
		})
	}
}
