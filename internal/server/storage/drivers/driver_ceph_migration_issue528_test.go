//go:build linux && cgo && !agent

package drivers

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/migration"
	localMigration "github.com/lxc/incus/v7/internal/server/migration"
	"github.com/lxc/incus/v7/shared/logger"
)

// issue528FakeRbd keeps RBD images as files in $ISSUE528_DIR/images and logs every call to $ISSUE528_DIR/log.
const issue528FakeRbd = `#!/bin/sh
dir="$ISSUE528_DIR"
echo "rbd $*" >> "$dir/log"
verb=""
name=""
while [ $# -gt 0 ]; do
	case "$1" in
		--id|--cluster|--pool|--format|--image-feature|--size|--data-pool) shift 2 ;;
		*) [ -z "$verb" ] && verb="$1"; name="$1"; shift ;;
	esac
done
name="${name#*/}"
case "$verb" in
	info)
		[ -e "$dir/images/$name" ] || exit 2
		echo "rbd image '$name':"
		echo "	size 0 B in 0 objects"
		;;
	create)
		touch "$dir/images/$name"
		;;
	import-diff)
		cat > /dev/null
		if [ -e "$dir/fail-import" ]; then
			echo "issue528 import failure" >&2
			exit 1
		fi
		;;
	map)
		echo "/dev/rbd0"
		;;
	rm)
		rm -f "$dir/images/$name"
		;;
	snap)
		echo "[]"
		;;
	*)
		echo "issue528 unexpected rbd call: $verb" >&2
		exit 1
		;;
esac
exit 0
`

// issue528FakeXfsAdmin logs the call and fails.
const issue528FakeXfsAdmin = `#!/bin/sh
echo "xfs_admin $*" >> "$ISSUE528_DIR/log"
echo "issue528 xfs_admin failure" >&2
exit 1
`

// issue528Conn is a migration connection holding the stream the fake import consumes.
type issue528Conn struct {
	*bytes.Reader
}

// Write discards the data.
func (c *issue528Conn) Write(p []byte) (int, error) {
	return len(p), nil
}

// Close does nothing.
func (c *issue528Conn) Close() error {
	return nil
}

// TestCephMigrationReceiveCleanup checks that a failed optimized Ceph receive removes the image it created, and only that.
func TestCephMigrationReceiveCleanup(t *testing.T) {
	rows := []struct {
		name         string
		content      ContentType
		config       map[string]string
		snapshots    []string
		noCustomDir  bool   // The pool's custom directory is missing, so the mount path can't be created.
		existing     bool   // The image exists before the receive.
		failImport   bool   // The fake import fails.
		failXfsAdmin bool   // The fake xfs_admin is installed.
		wantErr      string // Expected error text, none for success.
		wantImage    bool   // Whether the image exists afterwards.
	}{
		{name: "fs-import-fails", content: ContentTypeFS, failImport: true, wantErr: "issue528 import failure"},
		{name: "block-import-fails", content: ContentTypeBlock, failImport: true, wantErr: "issue528 import failure"},
		{name: "snapshot-import-fails", content: ContentTypeFS, snapshots: []string{"snap0"}, failImport: true, wantErr: "issue528 import failure"},
		{name: "mount-path-fails", content: ContentTypeFS, noCustomDir: true, wantErr: "Failed to create mount directory"},
		{name: "uuid-fails", content: ContentTypeFS, config: map[string]string{"block.filesystem": "xfs"}, failXfsAdmin: true, wantErr: "issue528 xfs_admin failure"},
		{name: "existing-image", content: ContentTypeFS, existing: true, failImport: true, wantErr: "issue528 import failure", wantImage: true},
		{name: "success", content: ContentTypeFS, wantImage: true},
	}

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			t.Setenv("INCUS_DIR", t.TempDir())

			state := t.TempDir()
			t.Setenv("ISSUE528_DIR", state)
			require.NoError(t, os.Mkdir(filepath.Join(state, "images"), 0o700))

			bin := t.TempDir()
			require.NoError(t, os.WriteFile(filepath.Join(bin, "rbd"), []byte(issue528FakeRbd), 0o700))
			if row.failXfsAdmin {
				require.NoError(t, os.WriteFile(filepath.Join(bin, "xfs_admin"), []byte(issue528FakeXfsAdmin), 0o700))
			}

			t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))

			if row.failImport {
				require.NoError(t, os.WriteFile(filepath.Join(state, "fail-import"), nil, 0o600))
			}

			for _, dir := range []string{"custom", "custom-snapshots"} {
				if dir == "custom" && row.noCustomDir {
					continue
				}

				require.NoError(t, os.MkdirAll(filepath.Join(GetPoolMountPath("cephpool"), dir), 0o711))
			}

			d := &ceph{}
			d.name = "cephpool"
			d.config = map[string]string{"ceph.user.name": "admin", "ceph.cluster_name": "ceph", "ceph.osd.pool_name": "osdpool"}
			d.logger = logger.Log

			config := row.config
			if config == nil {
				config = map[string]string{}
			}

			vol := NewVolume(d, "cephpool", VolumeTypeCustom, row.content, "default_vol", config, nil)
			image := filepath.Join(state, "images", d.getRBDVolumeName(vol, "", false))
			if row.existing {
				require.NoError(t, os.WriteFile(image, nil, 0o600))
			}

			snapshots := []*migration.Snapshot{}
			for _, name := range row.snapshots {
				snapshots = append(snapshots, &migration.Snapshot{Name: &name})
			}

			args := localMigration.VolumeTargetArgs{Name: "vol", MigrationType: localMigration.Type{FSType: migration.MigrationFSType_RBD}, Snapshots: snapshots}
			err := d.CreateVolumeFromMigration(vol, &issue528Conn{Reader: bytes.NewReader([]byte("stream"))}, args, nil, nil)
			if row.wantErr == "" {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, row.wantErr)
			}

			logged, err := os.ReadFile(filepath.Join(state, "log"))
			require.NoError(t, err)
			calls := string(logged)

			removals := strings.Count(calls, " rm ")
			if row.wantImage {
				require.FileExists(t, image)
				require.Zero(t, removals, "Image removed, calls:\n%s", calls)
			} else {
				_, err = os.Stat(image)
				require.ErrorIs(t, err, os.ErrNotExist)
				require.Equal(t, 1, removals, "Image not removed once, calls:\n%s", calls)
				require.Contains(t, calls, " rm "+d.getRBDVolumeName(vol, "", false)+"\n", "Wrong image removed, calls:\n%s", calls)
			}

			if row.noCustomDir {
				require.NotContains(t, calls, "import-diff", "Import ran without a mount path")
			} else {
				require.Equal(t, 1, strings.Count(calls, "import-diff "), "Import did not run once, calls:\n%s", calls)
			}

			if row.failXfsAdmin {
				require.Contains(t, calls, "xfs_admin -U generate /dev/rbd0", "The UUID step was not reached")
			}
		})
	}
}
