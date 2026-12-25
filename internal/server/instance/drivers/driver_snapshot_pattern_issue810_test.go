package drivers

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestIssue810StartupSnapshotPattern checks that a startup snapshot is skipped when its name from snapshots.pattern
// begins with a hyphen, and that every other pattern still gives its name (issue 810).
func TestIssue810StartupSnapshotPattern(t *testing.T) {
	inst, _ := issue114Instance(t, "qemu", "vm810", false, nil)
	d, ok := inst.(*qemu)
	require.True(t, ok)
	d.expandedConfig["snapshots.schedule"] = "@startup"

	// An empty want is a refused pattern; otherwise the anchored expression the name must match.
	tests := []struct {
		pattern string
		want    string
	}{
		{"", "snap0"},
		{"snap%d", "snap0"},
		{"%d", "0"},
		{"%d-start", "0-start"},
		{"a%db", "a0b"},
		{"fixed", "fixed"},
		{"a_b.c%d", `a_b\.c0`},
		{"snap%d_", "snap0_"},
		{"snap%d.", `snap0\.`},
		{"snap+%d", `snap\+0`},
		{"daily-%d", "daily-0"},
		{"snap%d-", "snap0-"},
		{"{{ creation_date|date:'2006-01-02_15-04-05' }}", `\d{4}-\d{2}-\d{2}_\d{2}-\d{2}-\d{2}`},
		{"{{ creation_date|date:'2006' }}-%d", `\d{4}-0`},
		{"{{ creation_date }}", `\d{4}-\d{2}-\d{2} .+`},
		{"-snap%d", ""},
		{"-%d", ""},
		{"-backup", ""},
		{"{{ creation_date|date:'-2006-01-02' }}", ""},
	}

	for _, tc := range tests {
		t.Run(tc.pattern, func(t *testing.T) {
			d.expandedConfig["snapshots.pattern"] = tc.pattern

			name, expiry, err := d.getStartupSnapNameAndExpiry(d)
			require.NoError(t, err)

			if tc.want == "" {
				assert.Empty(t, name)
				assert.Nil(t, expiry)
				return
			}

			assert.NotNil(t, expiry)
			assert.Regexp(t, "^"+tc.want+"$", name)
		})
	}
}
