//go:build linux && cgo && !agent

package storage

import (
	"errors"
	"io"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/db"
	localMigration "github.com/lxc/incus/v7/internal/server/migration"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/storage/drivers"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/logger"
)

// issue553VolumeOnly matches the VolumeOnly field of formatted transfer arguments.
var issue553VolumeOnly = regexp.MustCompile(`\bVolumeOnly:(true|false)\b`)

// issue553Starts records, per source pool, the formatted arguments each custom volume transfer starts with.
type issue553Starts struct {
	mu   sync.Mutex
	args map[string][]string
}

// issue553Log passes every message on and records the arguments of each custom volume transfer start.
type issue553Log struct {
	logger.Logger

	ctx    logger.Ctx
	starts *issue553Starts
}

// Debug records the inherited arguments of a custom volume transfer start, then logs.
func (l *issue553Log) Debug(msg string, args ...logger.Ctx) {
	if msg == "MigrateCustomVolume started" {
		pool, poolOK := l.ctx["pool"].(string)
		sourceArgs, argsOK := l.ctx["args"].(string)
		if !poolOK || !argsOK {
			sourceArgs = ""
		}

		l.starts.mu.Lock()
		l.starts.args[pool] = append(l.starts.args[pool], sourceArgs)
		l.starts.mu.Unlock()
	}

	l.Logger.Debug(msg, args...)
}

// AddContext keeps the inherited context and the recorder on the derived logger.
func (l *issue553Log) AddContext(ctx logger.Ctx) logger.Logger {
	merged := logger.Ctx{}
	maps.Copy(merged, l.ctx)
	maps.Copy(merged, ctx)

	return &issue553Log{Logger: l.Logger.AddContext(ctx), ctx: merged, starts: l.starts}
}

// issue553Receive is what a target driver was asked to receive.
type issue553Receive struct {
	volumeOnly bool
	refresh    bool
	snapshots  []string
}

// issue553Driver records the arguments of each receive and runs the real receive.
type issue553Driver struct {
	drivers.Driver

	mu       sync.Mutex
	receives []issue553Receive
}

// CreateVolumeFromMigration records the arguments, then receives the volume.
func (d *issue553Driver) CreateVolumeFromMigration(vol drivers.Volume, conn io.ReadWriteCloser, volTargetArgs localMigration.VolumeTargetArgs, preFiller *drivers.VolumeFiller, op *operations.Operation) error {
	receive := issue553Receive{volumeOnly: volTargetArgs.VolumeOnly, refresh: volTargetArgs.Refresh, snapshots: []string{}}
	for _, snapshot := range volTargetArgs.Snapshots {
		receive.snapshots = append(receive.snapshots, snapshot.GetName())
	}

	d.mu.Lock()
	d.receives = append(d.receives, receive)
	d.mu.Unlock()

	return d.Driver.CreateVolumeFromMigration(vol, conn, volTargetArgs, preFiller, op)
}

// issue553RequireNoSnapshot checks that the custom volume snapshot has neither a record nor a directory.
func issue553RequireNoSnapshot(t *testing.T, f *importTestFixture, poolName string, name string) {
	t.Helper()

	require.Falsef(t, f.volumeExists(t, poolName, name), "Snapshot %q has a record in pool %q", name, poolName)

	_, err := os.Stat(filepath.Dir(importTestDiskPath(poolName, name)))
	require.Truef(t, errors.Is(err, fs.ErrNotExist), "Snapshot %q has a directory in pool %q", name, poolName)
}

// issue553SnapshotNames returns the names of the snapshot records of a custom volume.
func issue553SnapshotNames(t *testing.T, pool Pool, volName string) []string {
	t.Helper()

	snapshots, err := VolumeDBSnapshotsGet(pool, api.ProjectDefaultName, volName, drivers.VolumeTypeCustom)
	require.NoError(t, err)

	names := []string{}
	for _, snapshot := range snapshots {
		names = append(names, snapshot.Name)
	}

	return names
}

// TestIssue553CrossPoolRefreshVolumeOnly checks the mode and data of cross-pool transfers.
func TestIssue553CrossPoolRefreshVolumeOnly(t *testing.T) {
	p := api.ProjectDefaultName

	rows := []struct {
		name       string
		copy       bool     // Copy into a new volume instead of refreshing the existing one.
		snapshots  bool     // Whether the refresh transfers snapshots.
		volumeOnly bool     // The mode both ends must get.
		refresh    bool     // The receiver's refresh mode.
		received   []string // The snapshots the receiver is asked for.
		targetSnap []string // The target's snapshot records afterwards.
	}{
		{name: "volume-only-refresh", volumeOnly: true, refresh: true, received: []string{}, targetSnap: []string{"vol/own"}},
		{name: "snapshot-refresh", snapshots: true, refresh: true, received: []string{"snap0"}, targetSnap: []string{"vol/snap0"}},
		{name: "volume-only-copy", copy: true, volumeOnly: true, received: []string{}, targetSnap: []string{}},
	}

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			// The pool loggers derive from the global logger, so record the transfer starts before any pool loads.
			starts := &issue553Starts{args: map[string][]string{}}
			previous := logger.Log
			logger.Log = &issue553Log{Logger: previous, starts: starts}
			t.Cleanup(func() { logger.Log = previous })

			f := newImportTestFixture(t)

			loaded, err := LoadByName(f.s, "datapool")
			require.NoError(t, err)

			src, ok := loaded.(*backend)
			require.True(t, ok)

			loaded, err = LoadByName(f.s, "otherpool")
			require.NoError(t, err)

			dst, ok := loaded.(*backend)
			require.True(t, ok)

			// The source's snapshot holds A and its head B.
			require.NoError(t, src.CreateCustomVolume(p, "vol", "", map[string]string{"size": "1MiB"}, drivers.ContentTypeBlock, nil))
			require.NoError(t, os.WriteFile(importTestDiskPath("datapool", "vol"), importTestData('A'), 0o600))
			require.NoError(t, src.CreateCustomVolumeSnapshot(p, "vol", "snap0", time.Time{}, false, nil))
			require.NoError(t, os.WriteFile(importTestDiskPath("datapool", "vol"), importTestData('B'), 0o600))

			srcSnapshots, err := VolumeDBSnapshotsGet(src, p, "vol", drivers.VolumeTypeCustom)
			require.NoError(t, err)

			// A refreshed target has its own snapshot holding C and its head D.
			target := "copy"
			var ownSnapshots []db.StorageVolumeArgs
			if !row.copy {
				target = "vol"
				require.NoError(t, dst.CreateCustomVolume(p, "vol", "", map[string]string{"size": "1MiB"}, drivers.ContentTypeBlock, nil))
				require.NoError(t, os.WriteFile(importTestDiskPath("otherpool", "vol"), importTestData('C'), 0o600))
				require.NoError(t, dst.CreateCustomVolumeSnapshot(p, "vol", "own", time.Time{}, false, nil))
				require.NoError(t, os.WriteFile(importTestDiskPath("otherpool", "vol"), importTestData('D'), 0o600))

				ownSnapshots, err = VolumeDBSnapshotsGet(dst, p, "vol", drivers.VolumeTypeCustom)
				require.NoError(t, err)
			}

			receiver := &issue553Driver{Driver: dst.driver}
			dst.driver = receiver

			if row.copy {
				err = dst.CreateCustomVolumeFromCopy(p, p, "copy", "", nil, "datapool", "vol", false, nil)
			} else {
				err = dst.RefreshCustomVolume(p, p, "vol", "", nil, "datapool", "vol", row.snapshots, false, nil)
			}

			require.NoError(t, err)

			// The target's head holds the source's head, and the target has the expected snapshots. A refreshed target
			// keeps its recorded size of 1MiB (issue 647).
			head := importTestData('B')
			if !row.copy {
				head = append(head, make([]byte, 1<<20-len(head))...)
			}

			f.requireVolumeData(t, "otherpool", target, head)
			require.Equal(t, row.targetSnap, issue553SnapshotNames(t, dst, target))

			switch row.name {
			case "volume-only-refresh":
				// The target keeps its own snapshot, record and data, and gets none of the source's.
				f.requireVolumeData(t, "otherpool", "vol/own", importTestData('C'))
				ownAfter, err := VolumeDBSnapshotsGet(dst, p, "vol", drivers.VolumeTypeCustom)
				require.NoError(t, err)
				require.Equal(t, ownSnapshots, ownAfter)
				issue553RequireNoSnapshot(t, f, "otherpool", "vol/snap0")
			case "snapshot-refresh":
				// The refresh mirrors the source's snapshots.
				f.requireVolumeData(t, "otherpool", "vol/snap0", importTestData('A'))
				issue553RequireNoSnapshot(t, f, "otherpool", "vol/own")
			case "volume-only-copy":
				// The copy gets no snapshot, and not even a snapshot directory.
				issue553RequireNoSnapshot(t, f, "otherpool", "copy/snap0")
				_, err := os.Stat(filepath.Dir(filepath.Dir(importTestDiskPath("otherpool", "copy/snap0"))))
				require.Truef(t, errors.Is(err, fs.ErrNotExist), "The copy has a snapshot directory in pool %q", "otherpool")
			}

			// The source is unchanged.
			f.requireVolumeData(t, "datapool", "vol", importTestData('B'))
			f.requireVolumeData(t, "datapool", "vol/snap0", importTestData('A'))
			srcSnapshotsAfter, err := VolumeDBSnapshotsGet(src, p, "vol", drivers.VolumeTypeCustom)
			require.NoError(t, err)
			require.Equal(t, srcSnapshots, srcSnapshotsAfter)
			require.Equal(t, []string{"vol/snap0"}, issue553SnapshotNames(t, src, "vol"))

			// One transfer ran, from the source pool.
			starts.mu.Lock()
			sent := maps.Clone(starts.args)
			starts.mu.Unlock()
			require.Len(t, sent, 1, "transfer starts: %v", sent)
			require.Len(t, sent["datapool"], 1, "transfer starts: %v", sent)
			fields := issue553VolumeOnly.FindAllStringSubmatch(sent["datapool"][0], -1)
			require.Len(t, fields, 1, "VolumeOnly field in %q", sent["datapool"][0])

			receiver.mu.Lock()
			receives := slices.Clone(receiver.receives)
			receiver.mu.Unlock()
			require.Len(t, receives, 1)

			// Both ends of the transfer get the mode; checked last and without stopping, so a failure names both ends.
			assert.Equal(t, strconv.FormatBool(row.volumeOnly), fields[0][1], "sender VolumeOnly")
			assert.Equal(t, row.volumeOnly, receives[0].volumeOnly, "receiver VolumeOnly")
			assert.Equal(t, row.refresh, receives[0].refresh, "receiver Refresh")
			assert.Equal(t, row.received, receives[0].snapshots, "receiver snapshots")
		})
	}
}
