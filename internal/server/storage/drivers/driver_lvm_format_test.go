package drivers

import (
	"bytes"
	"encoding/binary"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

// qemuImg runs qemu-img with the given arguments, skipping the test when it isn't installed.
func qemuImg(t *testing.T, args ...string) {
	t.Helper()

	_, err := exec.LookPath("qemu-img")
	if err != nil {
		t.Skip("qemu-img not available")
	}

	out, err := exec.Command("qemu-img", args...).CombinedOutput()
	require.NoError(t, err, string(out))
}

// TestQcow2StandaloneVirtualSize checks that only qcow2 images naming no other file are accepted for a rewrite.
func TestQcow2StandaloneVirtualSize(t *testing.T) {
	dir := t.TempDir()
	path := func(name string) string { return filepath.Join(dir, name) }

	qemuImg(t, "create", "-f", "qcow2", path("v3.qcow2"), "64M")
	qemuImg(t, "create", "-f", "qcow2", "-o", "compat=0.10", path("v2.qcow2"), "32M")
	qemuImg(t, "create", "-f", "qcow2", "-o", "extended_l2=on,cluster_size=128k", path("l2.qcow2"), "16M")
	qemuImg(t, "create", "-f", "qcow2", "-b", path("v3.qcow2"), "-F", "qcow2", path("backing.qcow2"))
	qemuImg(t, "create", "-f", "qcow2", "-o", "data_file="+path("data.raw"), path("datafile.qcow2"), "16M")
	qemuImg(t, "create", "-f", "raw", path("disk.raw"), "16M")

	// Set the corrupt bit of a copy of a valid image.
	content, err := os.ReadFile(path("v3.qcow2"))
	require.NoError(t, err)
	binary.BigEndian.PutUint64(content[72:80], binary.BigEndian.Uint64(content[72:80])|1<<1)
	require.NoError(t, os.WriteFile(path("corrupt.qcow2"), content, 0o600))

	tests := []struct {
		name     string
		wantSize int64
	}{
		{name: "v3.qcow2", wantSize: 64 * 1024 * 1024},
		{name: "v2.qcow2", wantSize: 32 * 1024 * 1024},
		{name: "l2.qcow2", wantSize: 16 * 1024 * 1024},
		{name: "backing.qcow2"},
		{name: "datafile.qcow2"},
		{name: "corrupt.qcow2"},
		{name: "disk.raw"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			size, err := qcow2StandaloneVirtualSize(path(tc.name))
			if tc.wantSize == 0 {
				require.Error(t, err)
				return
			}

			require.NoError(t, err)
			require.Equal(t, tc.wantSize, size)

			isQcow2, err := blockContentIsQcow2(path(tc.name))
			require.NoError(t, err)
			require.True(t, isQcow2)
		})
	}

	isQcow2, err := blockContentIsQcow2(path("disk.raw"))
	require.NoError(t, err)
	require.False(t, isQcow2)
}

// TestQcow2StandaloneVirtualSizeHeaders checks the header fields that make a qcow2 image unsafe or unsupported for
// a rewrite, on crafted headers.
func TestQcow2StandaloneVirtualSizeHeaders(t *testing.T) {
	valid := make([]byte, 104)
	binary.BigEndian.PutUint32(valid[0:4], 0x514649fb)
	binary.BigEndian.PutUint32(valid[4:8], 3)
	binary.BigEndian.PutUint32(valid[20:24], 16)
	binary.BigEndian.PutUint64(valid[24:32], 1024*1024)
	binary.BigEndian.PutUint32(valid[100:104], 104)

	check := func(header []byte) (int64, error) {
		path := filepath.Join(t.TempDir(), "header")
		require.NoError(t, os.WriteFile(path, header, 0o600))

		return qcow2StandaloneVirtualSize(path)
	}

	size, err := check(valid)
	require.NoError(t, err)
	require.Equal(t, int64(1024*1024), size)

	tests := []struct {
		name   string
		change func([]byte)
	}{
		{name: "backing_offset", change: func(h []byte) { binary.BigEndian.PutUint64(h[8:16], 104) }},
		{name: "backing_length", change: func(h []byte) { binary.BigEndian.PutUint32(h[16:20], 8) }},
		{name: "cluster_bits", change: func(h []byte) { binary.BigEndian.PutUint32(h[20:24], 30) }},
		{name: "encrypted", change: func(h []byte) { binary.BigEndian.PutUint32(h[32:36], 2) }},
		{name: "corrupt", change: func(h []byte) { binary.BigEndian.PutUint64(h[72:80], 1<<1) }},
		{name: "external_data_file", change: func(h []byte) { binary.BigEndian.PutUint64(h[72:80], 1<<2) }},
		{name: "unknown_feature", change: func(h []byte) { binary.BigEndian.PutUint64(h[72:80], 1<<63) }},
		{name: "short_header", change: func(h []byte) { binary.BigEndian.PutUint32(h[100:104], 72) }},
		{name: "large_header", change: func(h []byte) { binary.BigEndian.PutUint32(h[100:104], 65537) }},
		{name: "version", change: func(h []byte) { binary.BigEndian.PutUint32(h[4:8], 4) }},
		{name: "magic", change: func(h []byte) { h[0] = 'X' }},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			header := bytes.Clone(valid)
			tc.change(header)

			_, err := check(header)
			require.Error(t, err)
		})
	}

	// A version 2 header ends before the version 3 fields.
	v2 := bytes.Clone(valid[:72])
	binary.BigEndian.PutUint32(v2[4:8], 2)

	size, err = check(v2)
	require.NoError(t, err)
	require.Equal(t, int64(1024*1024), size)
}

// TestLvmFormatRecovery checks the actions taken after a rewrite was interrupted at each step.
func TestLvmFormatRecovery(t *testing.T) {
	tests := []struct {
		name       string
		hasCurrent bool
		hasNew     bool
		hasOld     bool
		want       []lvmFormatAction
		wantErr    bool
	}{
		{name: "nothing_interrupted", hasCurrent: true},
		{name: "during_conversion", hasCurrent: true, hasNew: true, want: []lvmFormatAction{{from: "vg/new"}}},
		{name: "between_renames", hasNew: true, hasOld: true, want: []lvmFormatAction{{from: "vg/new", to: "vg/lv"}, {from: "vg/old"}}},
		{name: "before_cleanup", hasCurrent: true, hasOld: true, want: []lvmFormatAction{{from: "vg/old"}}},
		{name: "original_moved_away", hasOld: true, want: []lvmFormatAction{{from: "vg/old", to: "vg/lv"}}},
		{name: "only_new", hasNew: true, wantErr: true},
		{name: "all_three", hasCurrent: true, hasNew: true, hasOld: true, wantErr: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			actions, err := lvmFormatRecovery("vg/lv", "vg/new", "vg/old", tc.hasCurrent, tc.hasNew, tc.hasOld)
			if tc.wantErr {
				require.Error(t, err)
				require.Empty(t, actions)
				return
			}

			require.NoError(t, err)
			require.Equal(t, tc.want, actions)
		})
	}
}
