package drivers

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/instance/operationlock"
	"github.com/lxc/incus/v7/internal/server/state"
	"github.com/lxc/incus/v7/internal/server/sys"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/logger"
	"github.com/lxc/incus/v7/shared/osarch"
)

// newIssue108Qemu returns a stopped VM without devices, with its own runtime directory.
func newIssue108Qemu(t *testing.T, expandedConfig map[string]string, localConfig map[string]string) *qemu {
	t.Helper()
	t.Setenv("INCUS_DIR", t.TempDir())

	return &qemu{common: common{
		name:            "issue108",
		project:         api.Project{Name: "default"},
		logger:          logger.AddContext(logger.Ctx{}),
		architecture:    osarch.ARCH_64BIT_INTEL_X86,
		dbType:          instancetype.VM,
		expandedConfig:  expandedConfig,
		localConfig:     localConfig,
		expandedDevices: deviceConfig.Devices{},
		state:           &state.State{OS: &sys.OS{Architectures: []int{osarch.ARCH_64BIT_INTEL_X86}}},
	}}
}

// TestIssue206FailedStartCompletesLock checks that a failed start completes its operation lock with its error.
func TestIssue206FailedStartCompletesLock(t *testing.T) {
	for _, tc := range []struct {
		name       string
		restricted bool
		bootState  string
		check      func(t *testing.T, err error)
	}{
		{
			name:      "boot_state",
			bootState: "{",
			check: func(t *testing.T, err error) {
				var syntaxErr *json.SyntaxError
				require.ErrorAs(t, err, &syntaxErr)
			},
		},
		{
			name:       "boot_state_limits",
			restricted: true,
			bootState:  `{"machine_type": "bad type"}`,
			check: func(t *testing.T, err error) {
				require.ErrorContains(t, err, "Invalid machine type")
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := newIssue108Qemu(t, map[string]string{"migration.stateful": "true"}, map[string]string{"volatile.vm.boot_state": tc.bootState})
			d.expandedDevices = deviceConfig.Devices{"root": {"type": "disk", "path": "/", "pool": "test"}}
			d.stateful = true
			if tc.restricted {
				d.project.Config = map[string]string{"restricted": "true"}
			}

			lock, err := operationlock.Create(d.Project().Name, d.Name(), nil, operationlock.ActionStart, false, false)
			require.NoError(t, err)

			t.Cleanup(func() {
				lock.Done(nil)
			})

			startErr := d.start(true, lock, nil)
			require.Error(t, startErr)
			tc.check(t, startErr)

			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()

			require.ErrorIs(t, lock.Wait(ctx), startErr)
		})
	}
}

// TestIssue48RenderStateAllocatedTime checks the CPU time a running VM reports for each limits.cpu form.
func TestIssue48RenderStateAllocatedTime(t *testing.T) {
	for _, tc := range []struct {
		name  string
		set   bool
		limit string
		want  int64
	}{
		{name: "absent", want: 1_000_000_000},
		{name: "empty", set: true, want: 1_000_000_000},
		{name: "count", set: true, limit: "2", want: 2_000_000_000},
		{name: "set_single", set: true, limit: "0-0", want: 1_000_000_000},
		{name: "set_range", set: true, limit: "0-3", want: 4_000_000_000},
		{name: "set_list", set: true, limit: "1,3", want: 2_000_000_000},
		{name: "set_mixed", set: true, limit: "0-1,4", want: 3_000_000_000},
		{name: "topology", set: true, limit: "sockets=2,cores=2,threads=2", want: 8_000_000_000},
		{name: "topology_partial", set: true, limit: "cores=3", want: 3_000_000_000},
		{name: "invalid", set: true, limit: "invalid", want: 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			config := map[string]string{"security.agent.metrics": "false"}
			if tc.set {
				config["limits.cpu"] = tc.limit
			}

			d := newIssue108Qemu(t, config, map[string]string{})

			// The fixture has no QEMU process, so the state ends with this error.
			status, err := d.renderState(api.Running)
			require.EqualError(t, err, "Invalid PID 0")
			require.NotNil(t, status)
			require.Equal(t, tc.want, status.CPU.AllocatedTime)
		})
	}

	t.Run("stopped", func(t *testing.T) {
		d := newIssue108Qemu(t, map[string]string{"limits.cpu": "2"}, map[string]string{})

		status, err := d.renderState(api.Stopped)
		require.NoError(t, err)
		require.Zero(t, status.CPU.AllocatedTime)
	})
}

// TestIssue108StartupRTCAdjustment checks that a Windows guest keeps the UTC offset its RTC was first started in.
func TestIssue108StartupRTCAdjustment(t *testing.T) {
	// A recorded offset other than this host's, so the record must make a difference.
	_, hostOffset := time.Now().Zone()
	recorded := -18000
	if hostOffset == recorded {
		recorded = 7200
	}

	recordedContent := strconv.Itoa(recorded) + "\n"

	newVM := func(t *testing.T, imageOS string, adjustment string, offset string, instanceDir bool) (*qemu, string) {
		t.Helper()

		d := newIssue108Qemu(t, map[string]string{"image.os": imageOS}, map[string]string{"volatile.vm.rtc_adjustment": adjustment, "volatile.vm.rtc_offset": offset})
		d.volatileSetPersistDisable = true

		if instanceDir {
			require.NoError(t, os.MkdirAll(d.Path(), 0o700))
		}

		return d, filepath.Join(d.Path(), "qemu.rtc")
	}

	// localOffset returns the host's UTC offset at the start instant shifted by the adjustment.
	localOffset := func(adjustment int) int {
		_, offset := time.Now().Add(time.Duration(adjustment) * time.Second).Zone()
		return offset
	}

	readRecord := func(t *testing.T, path string) string {
		t.Helper()

		content, err := os.ReadFile(path)
		require.NoError(t, err)

		return string(content)
	}

	t.Run("windows_recorded", func(t *testing.T) {
		d, path := newVM(t, "Windows", "300", "0", true)
		require.NoError(t, os.WriteFile(path, []byte(recordedContent), 0o600))

		require.Equal(t, time.Duration(300+recorded)*time.Second, d.getStartupRTCAdjustment())
		require.Equal(t, "300", d.localConfig["volatile.vm.rtc_adjustment"])
		require.Equal(t, "0", d.localConfig["volatile.vm.rtc_offset"])
		require.Equal(t, recordedContent, readRecord(t, path))
	})

	t.Run("windows_pending_offset", func(t *testing.T) {
		d, path := newVM(t, "Windows", "300", "-60", true)
		require.NoError(t, os.WriteFile(path, []byte(recordedContent), 0o600))

		require.Equal(t, time.Duration(240+recorded)*time.Second, d.getStartupRTCAdjustment())
		require.Equal(t, "240", d.localConfig["volatile.vm.rtc_adjustment"])
		require.Equal(t, "0", d.localConfig["volatile.vm.rtc_offset"])
		require.Equal(t, time.Duration(240+recorded)*time.Second, d.getStartupRTCAdjustment())
	})

	t.Run("windows_bootstrap", func(t *testing.T) {
		d, path := newVM(t, "Windows", "300", "0", true)

		want := localOffset(300)
		require.Equal(t, time.Duration(300+want)*time.Second, d.getStartupRTCAdjustment())
		require.Equal(t, strconv.Itoa(want)+"\n", readRecord(t, path))
	})

	t.Run("windows_malformed", func(t *testing.T) {
		d, path := newVM(t, "Windows", "300", "0", true)
		require.NoError(t, os.WriteFile(path, []byte("x\n"), 0o600))

		want := localOffset(300)
		require.Equal(t, time.Duration(300+want)*time.Second, d.getStartupRTCAdjustment())
		require.Equal(t, strconv.Itoa(want)+"\n", readRecord(t, path))
	})

	t.Run("windows_oversized_record", func(t *testing.T) {
		d, path := newVM(t, "Windows", "300", "0", true)
		require.NoError(t, os.WriteFile(path, []byte(recordedContent+"            "), 0o600))

		want := localOffset(300)
		adjustment := d.getStartupRTCAdjustment()
		require.Equal(t, strconv.Itoa(want)+"\n", readRecord(t, path))
		require.Equal(t, time.Duration(300+want)*time.Second, adjustment)
	})

	t.Run("windows_malformed_hard_link", func(t *testing.T) {
		d, path := newVM(t, "Windows", "300", "0", true)
		victimPath := filepath.Join(d.Path(), "qemu.nvram")
		victimContent := "original NVRAM contents\n"
		require.NoError(t, os.WriteFile(victimPath, []byte(victimContent), 0o600))
		require.NoError(t, os.Link(victimPath, path))

		want := localOffset(300)
		adjustment := d.getStartupRTCAdjustment()
		require.Equal(t, victimContent, readRecord(t, victimPath))
		require.Equal(t, time.Duration(300+want)*time.Second, adjustment)
		require.Equal(t, strconv.Itoa(want)+"\n", readRecord(t, path))
	})

	t.Run("windows_unreadable", func(t *testing.T) {
		d, path := newVM(t, "Windows", "300", "0", true)
		require.NoError(t, os.Mkdir(path, 0o700))

		want := localOffset(300)
		require.Equal(t, time.Duration(300+want)*time.Second, d.getStartupRTCAdjustment())

		info, err := os.Stat(path)
		require.NoError(t, err)
		require.True(t, info.IsDir())
	})

	t.Run("windows_unwritable", func(t *testing.T) {
		d, path := newVM(t, "Windows", "300", "0", false)

		want := localOffset(300)
		require.Equal(t, time.Duration(300+want)*time.Second, d.getStartupRTCAdjustment())
		require.NoFileExists(t, path)
	})

	t.Run("linux_record_ignored", func(t *testing.T) {
		d, path := newVM(t, "Ubuntu", "300", "0", true)
		require.NoError(t, os.WriteFile(path, []byte(recordedContent), 0o600))

		require.Equal(t, 300*time.Second, d.getStartupRTCAdjustment())
		require.Equal(t, recordedContent, readRecord(t, path))
	})

	t.Run("linux_no_record", func(t *testing.T) {
		d, path := newVM(t, "Ubuntu", "300", "0", true)

		require.Equal(t, 300*time.Second, d.getStartupRTCAdjustment())
		require.NoFileExists(t, path)
	})
}
