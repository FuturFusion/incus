//go:build linux && cgo && !agent

package storage

import (
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/storage/drivers"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/logger"
)

// issue529Gate delays sender cancellation until receiver completion is observed.
type issue529Gate struct {
	armed     atomic.Bool
	reached   atomic.Bool
	committed atomic.Bool
	timedOut  atomic.Bool
	received  chan struct{}
	witness   func() bool
	start     func() // Runs as the sender starts.
}

// issue529Log passes every message on and runs the gate on the transfer's last log lines.
type issue529Log struct {
	logger.Logger

	gate *issue529Gate
}

// Debug runs the gate before logging.
func (l *issue529Log) Debug(msg string, args ...logger.Ctx) {
	if l.gate.armed.Load() {
		switch msg {
		case "CreateCustomVolumeFromMigration finished":
			l.gate.committed.Store(l.gate.witness())
			select {
			case l.gate.received <- struct{}{}:
			default:
			}

		case "MigrateCustomVolume started":
			l.gate.start()
		case "MigrateCustomVolume finished":
			l.gate.reached.Store(true)
			select {
			case <-l.gate.received:
			case <-time.After(10 * time.Second):
				l.gate.timedOut.Store(true)
			}
		}
	}

	l.Logger.Debug(msg, args...)
}

// AddContext keeps the gate on the derived logger.
func (l *issue529Log) AddContext(ctx logger.Ctx) logger.Logger {
	return &issue529Log{Logger: l.Logger.AddContext(ctx), gate: l.gate}
}

// issue529Data returns 1 MiB of patterned data.
func issue529Data(seed byte) []byte {
	data := make([]byte, 1<<20)
	for i := range data {
		data[i] = byte(i%251) ^ seed
	}

	return data
}

// issue529Setup creates the pools, shared logging gate, and populated source volume.
func issue529Setup(t *testing.T) (*importTestFixture, *backend, *issue529Gate, []byte) {
	t.Helper()

	gate := &issue529Gate{received: make(chan struct{}, 1)}
	previous := logger.Log
	logger.Log = &issue529Log{Logger: previous, gate: gate}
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

	data := issue529Data(0)
	err = src.CreateCustomVolume(api.ProjectDefaultName, "src", "", map[string]string{"size": "1MiB"}, drivers.ContentTypeBlock, nil)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(importTestDiskPath("datapool", "src"), data, 0o600))

	return f, dst, gate, data
}

// issue529BreakSource replaces the source's block file by a directory, so the sender fails at its first read.
func issue529BreakSource(t *testing.T) {
	t.Helper()

	path := importTestDiskPath("datapool", "src")
	assert.NoError(t, os.Remove(path))
	assert.NoError(t, os.Mkdir(path, 0o700))
}

// issue529Arm makes the gate break the source under the sender and hold the sender until the receiver finished, and records whether name was committed.
func issue529Arm(t *testing.T, gate *issue529Gate, dst *backend, name string) {
	t.Helper()

	gate.witness = func() bool {
		_, err := VolumeDBGet(dst, api.ProjectDefaultName, name, drivers.VolumeTypeCustom)
		return err == nil
	}

	// The copy checks the source before it starts the sender.
	gate.start = func() { issue529BreakSource(t) }

	gate.armed.Store(true)
}

// issue529AddTarget creates the target volume name on otherpool holding data.
func issue529AddTarget(t *testing.T, dst *backend, name string, data []byte) {
	t.Helper()

	err := dst.CreateCustomVolume(api.ProjectDefaultName, name, "", map[string]string{"size": "1MiB"}, drivers.ContentTypeBlock, nil)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(importTestDiskPath("otherpool", name), data, 0o600))
}

// TestCustomVolumeCrossPoolTransferCleanup checks transfer cleanup and preservation of existing targets.
func TestCustomVolumeCrossPoolTransferCleanup(t *testing.T) {
	t.Run("copy-source-fails", func(t *testing.T) {
		f, dst, gate, data := issue529Setup(t)
		issue529Arm(t, gate, dst, "copy")

		err := dst.CreateCustomVolumeFromCopy(api.ProjectDefaultName, "", "copy", "", nil, "datapool", "src", false, &operations.Operation{})
		require.ErrorContains(t, err, "isn't a regular file")
		require.True(t, gate.reached.Load(), "The sender didn't reach the gate")
		require.False(t, gate.timedOut.Load(), "The receiver didn't finish")
		require.True(t, gate.committed.Load(), "The receiver didn't commit the target")
		f.requireNoVolume(t, "otherpool", "copy")

		// The same copy works once the source is readable again.
		gate.armed.Store(false)
		require.NoError(t, os.Remove(importTestDiskPath("datapool", "src")))
		require.NoError(t, os.WriteFile(importTestDiskPath("datapool", "src"), data, 0o600))

		err = dst.CreateCustomVolumeFromCopy(api.ProjectDefaultName, "", "copy", "", nil, "datapool", "src", false, &operations.Operation{})
		require.NoError(t, err)
		f.requireVolumeData(t, "otherpool", "copy", data)
	})

	t.Run("refresh-missing-target", func(t *testing.T) {
		f, dst, gate, _ := issue529Setup(t)
		issue529Arm(t, gate, dst, "copy")

		err := dst.RefreshCustomVolume(api.ProjectDefaultName, "", "copy", "", nil, "datapool", "src", false, false, &operations.Operation{})
		require.ErrorContains(t, err, "isn't a regular file")
		require.True(t, gate.reached.Load(), "The sender didn't reach the gate")
		require.False(t, gate.timedOut.Load(), "The receiver didn't finish")
		require.True(t, gate.committed.Load(), "The receiver didn't commit the target")
		f.requireNoVolume(t, "otherpool", "copy")
	})

	t.Run("refresh-existing-target", func(t *testing.T) {
		f, dst, gate, _ := issue529Setup(t)
		issue529AddTarget(t, dst, "copy", issue529Data(1))
		issue529Arm(t, gate, dst, "copy")

		err := dst.RefreshCustomVolume(api.ProjectDefaultName, "", "copy", "", nil, "datapool", "src", false, false, &operations.Operation{})
		require.ErrorContains(t, err, "isn't a regular file")
		require.True(t, gate.reached.Load(), "The sender didn't reach the gate")
		require.False(t, gate.timedOut.Load(), "The receiver didn't finish")
		require.True(t, f.volumeExists(t, "otherpool", "copy"), "The existing target's record was removed")

		require.FileExists(t, importTestDiskPath("otherpool", "copy"), "The existing target's storage was removed")
	})

	t.Run("copy-existing-target", func(t *testing.T) {
		f, dst, _, _ := issue529Setup(t)
		existing := issue529Data(1)
		issue529AddTarget(t, dst, "copy", existing)

		err := dst.CreateCustomVolumeFromCopy(api.ProjectDefaultName, "", "copy", "", nil, "datapool", "src", false, &operations.Operation{})
		require.ErrorContains(t, err, "already exists")
		f.requireVolumeData(t, "otherpool", "copy", existing)
	})

	t.Run("copy-success", func(t *testing.T) {
		f, dst, _, data := issue529Setup(t)

		err := dst.CreateCustomVolumeFromCopy(api.ProjectDefaultName, "", "copy", "", nil, "datapool", "src", false, &operations.Operation{})
		require.NoError(t, err)
		f.requireVolumeData(t, "otherpool", "copy", data)
	})
}
