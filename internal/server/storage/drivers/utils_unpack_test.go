package drivers

import (
	"archive/tar"
	"bytes"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/shared/logger"
)

// unpackTestDriver leaves the size of the volume to the image that is written.
type unpackTestDriver struct {
	*dir
}

// SetVolumeQuota does nothing.
func (d *unpackTestDriver) SetVolumeQuota(_ Volume, _ string, _ bool, _ *operations.Operation) error {
	return nil
}

// TestUnpackVolumeBlockSize checks which size bounds the block image of a backup.
func TestUnpackVolumeBlockSize(t *testing.T) {
	const imageSize = 16 * 1024 * 1024

	var archive bytes.Buffer
	tw := tar.NewWriter(&archive)
	require.NoError(t, tw.WriteHeader(&tar.Header{Name: "backup/volume.img", Mode: 0o600, Size: imageSize}))
	_, err := tw.Write(bytes.Repeat([]byte{1}, imageSize))
	require.NoError(t, err)
	require.NoError(t, tw.Close())

	for _, tc := range []struct {
		name    string
		size    string
		target  string
		wantErr string
	}{
		{name: "pool default only"}, // The volume takes the size of the image.
		{name: "declared", size: "16MiB"},
		{name: "declared smaller", size: "8MiB", wantErr: "exceeds the volume size"},
		{name: "sync error", target: os.DevNull, wantErr: "sync " + os.DevNull},
	} {
		t.Run(tc.name, func(t *testing.T) {
			poolConfig := map[string]string{"volume.size": "8MiB"}
			d := &dir{}
			d.init(nil, "pool", poolConfig, logger.Log, nil, nil)

			volConfig := map[string]string{}
			if tc.size != "" {
				volConfig["size"] = tc.size
			}

			mountPath := t.TempDir()
			target := tc.target
			if target == "" {
				target = filepath.Join(mountPath, "root.img")
			}

			vol := NewVolume(d, "pool", VolumeTypeCustom, ContentTypeBlock, "vol", volConfig, poolConfig)

			err := UnpackVolume(&unpackTestDriver{dir: d}, vol, bytes.NewReader(archive.Bytes()), nil, nil, "backup/volume", mountPath, target, true)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}

			require.NoError(t, err)

			fi, err := os.Stat(target)
			require.NoError(t, err)
			require.Equal(t, int64(imageSize), fi.Size())
		})
	}
}
