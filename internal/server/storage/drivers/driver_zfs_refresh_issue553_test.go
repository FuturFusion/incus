//go:build linux && cgo && !agent

package drivers

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/migration"
	localMigration "github.com/lxc/incus/v7/internal/server/migration"
	"github.com/lxc/incus/v7/internal/server/storage/memorypipe"
)

// TestIssue553ZFSVolumeOnlyRefresh checks that a volume-only ZFS refresh transfers only the head.
func TestIssue553ZFSVolumeOnlyRefresh(t *testing.T) {
	f := issue533Setup(t, "block")
	src := NewVolume(f.d, "zpool", VolumeTypeCustom, ContentTypeBlock, "default_src", map[string]string{}, nil)
	srcFile := f.file(f.d.dataset(src, false))
	dstFile := f.file(f.d.dataset(f.vol, false))

	// The source's snapshots and head differ from each other and from the target's head.
	sourceFiles := map[string]string{
		srcFile:                  "SRC-HEAD\n",
		srcFile + "@snapshot-s1": "gs1\nSRC-S1\n",
		srcFile + "@snapshot-s2": "gs2\nSRC-S2\n",
	}

	for path, content := range sourceFiles {
		require.NoError(t, os.WriteFile(path, []byte(content), 0o600))
	}

	require.NoError(t, os.WriteFile(dstFile, []byte("DST-OLD\n"), 0o600))

	migrationType := localMigration.Type{FSType: migration.MigrationFSType_ZFS, Features: []string{migration.ZFSFeatureMigrationHeader, "compress"}}

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	// Pair the two ends as a refresh between two pools of one member does.
	aEnd, bEnd := memorypipe.NewPipePair(ctx)
	sendErr := make(chan error, 1)
	receiveErr := make(chan error, 1)

	go func() {
		err := f.d.MigrateVolume(src, aEnd, &localMigration.VolumeSourceArgs{Name: src.Name(), MigrationType: migrationType, Refresh: true, VolumeOnly: true}, nil)
		if err != nil {
			cancel()
		}

		sendErr <- err
	}()

	go func() {
		err := f.d.CreateVolumeFromMigration(f.vol, bEnd, localMigration.VolumeTargetArgs{Name: f.vol.Name(), MigrationType: migrationType, Refresh: true, VolumeOnly: true}, nil, nil)
		if err != nil {
			cancel()
		}

		receiveErr <- err
	}()

	// Both ends must finish; one that doesn't is cancelled and the test fails.
	results := map[string]error{}
	timedOut := false
	timer := time.NewTimer(10 * time.Second)
	defer timer.Stop()

	for len(results) < 2 {
		select {
		case err := <-sendErr:
			results["send"] = err
		case err := <-receiveErr:
			results["receive"] = err
		case <-timer.C:
			require.False(t, timedOut, "The transfer ends did not stop after cancellation: %v", results)
			timedOut = true
			cancel()
			timer.Reset(10 * time.Second)
		}
	}

	calls := f.read(filepath.Join(f.state, "log"))
	require.False(t, timedOut, "The transfer did not finish in time: %v\ncalls:\n%s", results, calls)
	require.NoError(t, results["send"], "calls:\n%s", calls)
	require.NoError(t, results["receive"], "calls:\n%s", calls)

	// The target's head is the source's head, and no snapshot reached the target.
	require.Equal(t, "SRC-HEAD\n", f.read(dstFile), "calls:\n%s", calls)
	require.Empty(t, issue533Snapshots(t, f, f.d.dataset(f.vol, false)))

	// Only the head was sent, as one full stream of the source's temporary snapshot, and received once.
	var sends []string
	var receives []string
	for _, call := range strings.Split(calls, "\n") {
		switch {
		case strings.HasPrefix(call, "zfs send "):
			sends = append(sends, call)
		case strings.HasPrefix(call, "zfs receive "):
			receives = append(receives, call)
		}
	}

	require.Len(t, sends, 1, "calls:\n%s", calls)
	require.Regexp(t, `^zfs send -c -L tank/custom/default_src@migration-[0-9a-f-]+$`, sends[0])
	require.Equal(t, []string{"zfs receive -F -u tank/custom/default_vol"}, receives)

	// The source is unchanged and keeps no temporary snapshot, and nothing is left aside or unexpected.
	for path, content := range sourceFiles {
		require.Equal(t, content, f.read(path))
	}

	require.Equal(t, []string{srcFile + "@snapshot-s1", srcFile + "@snapshot-s2"}, issue533Snapshots(t, f, f.d.dataset(src, false)))
	require.Empty(t, f.asides())
	require.NoFileExists(t, filepath.Join(f.state, "unexpected"))
}
