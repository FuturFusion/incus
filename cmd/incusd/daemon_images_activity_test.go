package main

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestActivityFileCharge checks that a download is charged for how much its file grows, not for what it writes again.
func TestActivityFileCharge(t *testing.T) {
	f, err := os.Create(filepath.Join(t.TempDir(), "image"))
	require.NoError(t, err)
	defer func() { _ = f.Close() }()

	budget := int64(10)
	touched := 0
	file := &activityFile{ReadWriteSeeker: f, touch: func() { touched++ }, charge: func(n int64) error {
		budget -= n
		if budget < 0 {
			return errors.New("Over budget")
		}

		return nil
	}}

	_, err = file.Write(make([]byte, 6))
	require.NoError(t, err)
	require.Equal(t, int64(4), budget)

	// A second attempt overwrites the first one.
	_, err = file.Seek(0, io.SeekStart)
	require.NoError(t, err)
	_, err = file.Write(make([]byte, 6))
	require.NoError(t, err)
	require.Equal(t, int64(4), budget)

	// Reading the file isn't charged.
	_, err = file.Seek(0, io.SeekStart)
	require.NoError(t, err)
	_, err = io.Copy(io.Discard, file)
	require.NoError(t, err)
	require.Equal(t, int64(4), budget)

	_, err = file.Write(make([]byte, 5))
	require.ErrorContains(t, err, "Over budget")
	require.Equal(t, 3, touched)

	info, err := f.Stat()
	require.NoError(t, err)
	require.Equal(t, int64(6), info.Size())
}
