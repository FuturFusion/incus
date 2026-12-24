package storage

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestValidateSnapshotPathName(t *testing.T) {
	// Names that a snapshot pattern can produce.
	for _, name := range []string{"snap0", "daily 2026-12-24", "2026-12-24 01:00:00 +0000 UTC", "..snap", "a&b"} {
		require.NoError(t, validateSnapshotPathName(name), name)
	}

	for _, name := range []string{"", ".", "..", "../other", "a/b", "/etc", "a\x00b"} {
		require.Error(t, validateSnapshotPathName(name), name)
	}
}
