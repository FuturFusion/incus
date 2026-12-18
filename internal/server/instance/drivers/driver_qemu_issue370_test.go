package drivers

import (
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// TestIssue370WindowsRTCProvisioning checks the documented RTC adjustment contract.
func TestIssue370WindowsRTCProvisioning(t *testing.T) {
	for _, tc := range []struct {
		name           string
		adjustment     int
		rtcChange      int
		wantAdjustment int
	}{
		{"west", -18000, 0, -18000},
		{"east", 3600, 0, 3600},
		{"guest_rtc_change", -18000, 3600, -14400},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := newIssue108Qemu(t,
				map[string]string{"image.os": "Windows"},
				map[string]string{
					"volatile.vm.rtc_adjustment": strconv.Itoa(tc.adjustment),
				},
			)
			d.volatileSetPersistDisable = true
			require.NoError(t, os.MkdirAll(d.Path(), 0o700))

			_, baseOffset := time.Now().Add(time.Duration(tc.adjustment) * time.Second).Zone()
			require.Equal(t, time.Duration(tc.adjustment+baseOffset)*time.Second, d.getStartupRTCAdjustment())

			path := filepath.Join(d.Path(), "qemu.rtc")
			record, err := os.ReadFile(path)
			require.NoError(t, err)
			require.Equal(t, strconv.Itoa(baseOffset)+"\n", string(record))

			require.NoError(t, d.onRTCChange(tc.rtcChange))
			require.Equal(t, strconv.Itoa(tc.rtcChange), d.localConfig["volatile.vm.rtc_offset"])

			require.Equal(t, time.Duration(tc.wantAdjustment+baseOffset)*time.Second, d.getStartupRTCAdjustment())
			require.Equal(t, strconv.Itoa(tc.wantAdjustment), d.localConfig["volatile.vm.rtc_adjustment"])
			require.Equal(t, "0", d.localConfig["volatile.vm.rtc_offset"])

			after, err := os.ReadFile(path)
			require.NoError(t, err)
			require.Equal(t, record, after)
		})
	}
}
