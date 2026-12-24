package drivers

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A live migration target finds the config volume read-only, so requested new UEFI variables wait for the next full start.
func TestNeedsNvramSetup(t *testing.T) {
	dir := t.TempDir()
	vars := filepath.Join(dir, "OVMF_VARS.fd")
	require.NoError(t, os.WriteFile(vars, nil, 0o600))

	link := filepath.Join(dir, "qemu.nvram")
	require.NoError(t, os.Symlink("OVMF_VARS.fd", link))

	symlink, err := os.Lstat(link)
	require.NoError(t, err)
	regular, err := os.Lstat(vars)
	require.NoError(t, err)

	for _, tt := range []struct {
		name     string
		apply    string
		shared   bool
		fi       os.FileInfo
		dangling bool
		want     bool
	}{
		{name: "unchanged", fi: symlink},
		{name: "requested", apply: "true", fi: symlink, want: true},
		{name: "requested-shared-migration", apply: "true", shared: true, fi: symlink},
		{name: "missing", want: true},
		{name: "not-a-symlink", fi: regular, want: true},
		{name: "dangling", fi: symlink, dangling: true, want: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			d := &qemu{migrationSharedConfig: tt.shared}
			d.localConfig = map[string]string{"volatile.apply_nvram": tt.apply}

			assert.Equal(t, tt.want, d.needsNvramSetup(tt.fi, tt.dangling))
		})
	}
}
