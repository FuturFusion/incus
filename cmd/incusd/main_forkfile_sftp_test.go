package main

import (
	"net"
	"os"
	"path/filepath"
	"testing"

	"github.com/pkg/sftp"
	"github.com/stretchr/testify/require"
)

// TestForkfileSetstat checks that attribute changes reach the file that the client means.
func TestForkfileSetstat(t *testing.T) {
	setup := func(t *testing.T) (*sftp.Client, string) {
		t.Helper()

		serverConn, clientConn := net.Pipe()
		server := sftp.NewRequestServer(serverConn, forkfileSFTPHandlers())
		go func() { _ = server.Serve() }()

		client, err := sftp.NewClientPipe(clientConn, clientConn)
		require.NoError(t, err)

		t.Cleanup(func() {
			_ = clientConn.Close()
			_ = server.Close()
		})

		path := filepath.Join(t.TempDir(), "file")
		require.NoError(t, os.WriteFile(path, []byte("content"), 0o644))

		return client, path
	}

	requireFile := func(t *testing.T, path string, content string, mode os.FileMode) {
		t.Helper()

		data, err := os.ReadFile(path)
		require.NoError(t, err)
		require.Equal(t, content, string(data))

		info, err := os.Stat(path)
		require.NoError(t, err)
		require.Equal(t, mode, info.Mode().Perm())
	}

	t.Run("path-with-open-reader", func(t *testing.T) {
		client, path := setup(t)
		_, err := client.Open(path)
		require.NoError(t, err)

		require.NoError(t, client.Truncate(path, 3))
		requireFile(t, path, "con", 0o644)
	})

	t.Run("handle-with-newer-reader", func(t *testing.T) {
		client, path := setup(t)
		writer, err := client.OpenFile(path, os.O_RDWR)
		require.NoError(t, err)

		_, err = client.Open(path)
		require.NoError(t, err)

		require.NoError(t, writer.Truncate(3))
		requireFile(t, path, "con", 0o644)
	})

	t.Run("replaced-file", func(t *testing.T) {
		client, path := setup(t)
		oldFile, err := client.OpenFile(path, os.O_RDWR)
		require.NoError(t, err)

		require.NoError(t, os.WriteFile(path+".new", []byte("replaced"), 0o644))
		require.NoError(t, os.Rename(path+".new", path))

		// A change through the handle doesn't touch the new file, one through the path does.
		require.NoError(t, oldFile.Truncate(1))
		requireFile(t, path, "replaced", 0o644)

		require.NoError(t, client.Chmod(path, 0o600))
		requireFile(t, path, "replaced", 0o600)
	})
}
