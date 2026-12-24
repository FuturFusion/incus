package archive

import (
	"io"
	"os"
	"os/exec"
	"testing"

	"github.com/stretchr/testify/require"
)

// The confinement of an extractor that writes into a pipe needs the path of the file behind it.
func TestExtractWithFdsToPath(t *testing.T) {
	previous := RunWrapper
	defer func() { RunWrapper = previous }()

	output := ""
	RunWrapper = func(_ *exec.Cmd, path string, _ []string) (func(), error) {
		output = path
		return func() {}, nil
	}

	reader, writer, err := os.Pipe()
	require.NoError(t, err)

	require.NoError(t, ExtractWithFdsToPath("echo", []string{"data"}, nil, nil, writer, "/backups/c1"))
	require.NoError(t, writer.Close())
	require.Equal(t, "/backups/c1", output)

	data, err := io.ReadAll(reader)
	require.NoError(t, err)
	require.Equal(t, "data\n", string(data))
}
