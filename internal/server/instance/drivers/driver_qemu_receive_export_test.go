package drivers

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	backupConfig "github.com/lxc/incus/v7/internal/server/backup/config"
	"github.com/lxc/incus/v7/internal/server/instance"
	localMigration "github.com/lxc/incus/v7/internal/server/migration"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/shared/api"
)

// receiveExportTimeout bounds every wait of the receive export test.
const receiveExportTimeout = 10 * time.Second

var errReceiveExportStop = errors.New("Receive export test: disk receive stopped after the root disk")

// receiveExportPool ends the disk receive after the root disk, before any dependent volume.
type receiveExportPool struct {
	*bug107Pool
	done chan struct{}
	once sync.Once
}

// GenerateInstanceBackupConfig marks the end of the root disk receive.
func (p *receiveExportPool) GenerateInstanceBackupConfig(instance.Instance, bool, bool, *operations.Operation) (*backupConfig.Config, error) {
	p.once.Do(func() { close(p.done) })
	return nil, errReceiveExportStop
}

// receiveExportWait waits for done, failing the test after receiveExportTimeout.
func receiveExportWait(t *testing.T, done <-chan struct{}, what string) {
	t.Helper()

	select {
	case <-done:
	case <-time.After(receiveExportTimeout):
		t.Errorf("Timed out waiting for %s", what)
	}
}

// TestMigrationReceiveExportsRootDiskFirst checks root export ordering, failure propagation and cleanup.
func TestMigrationReceiveExportsRootDiskFirst(t *testing.T) {
	const marker = "Receive export test: root disk export refused"

	for _, mode := range []string{"slow-export", "failed-export"} {
		t.Run(mode, func(t *testing.T) {
			d, model := newBug107Fixture(t, fmt.Sprintf("r%d", issue63Sequence.Add(1)))
			pool := &receiveExportPool{bug107Pool: &bug107Pool{}, done: make(chan struct{})}
			d.storagePool = pool

			ctx, cancel := context.WithTimeout(context.Background(), 3*receiveExportTimeout)
			t.Cleanup(cancel)

			// The source's disk stream ends straight away, its state stream once the target is ready for it.
			stateConn, stateSource := net.Pipe()
			filesystemConn, filesystemSource := net.Pipe()
			_ = filesystemSource.Close()
			t.Cleanup(func() {
				_ = stateSource.Close()
				_ = stateConn.Close()
				_ = filesystemConn.Close()
			})

			d.migrationReceiveStateful = map[string]io.ReadWriteCloser{
				api.SecretNameState:      stateConn,
				api.SecretNameFilesystem: filesystemConn,
			}

			d.migrationRootDisk = true
			d.migrationReceiveCtx = ctx

			// A dependent volume makes the disk receive look up its device once the root disk is done.
			d.disksToMigrate = []localMigration.DependentVolumeArgs{{Name: "data", Pool: "test"}}

			stopped := make(chan struct{})
			var stoppedOnce sync.Once

			// Let the disk receive finish with the monitor before the fixture disconnects it.
			t.Cleanup(func() {
				receiveExportWait(t, stopped, "the NBD server stop")
				if mode == "slow-export" {
					receiveExportWait(t, pool.done, "the root disk receive")
				}
			})

			model.mu.Lock()
			model.fail = map[string]error{}
			model.migration = "completed"
			if mode == "failed-export" {
				model.fail["block-export-add"] = errors.New(marker)
			}

			model.beforeReply = func(command bug107Command) bool {
				switch command.Execute {
				case "block-export-add":
					// Longer than the 2s that getfd and add-fd wait for the monitor.
					if mode == "slow-export" {
						select {
						case <-time.After(2500 * time.Millisecond):
						case <-ctx.Done():
						}
					}

				case "migrate-incoming":
					// The state file descriptor has been handed over by now.
					_ = stateSource.Close()

				case "nbd-server-stop":
					stoppedOnce.Do(func() { close(stopped) })
				}

				return true
			}

			model.mu.Unlock()

			monitor, err := d.qmpConnect()
			require.NoError(t, err)

			result := make(chan error, 1)
			go func() { result <- d.restoreState(monitor) }()

			select {
			case err = <-result:
			case <-ctx.Done():
				cancel()
				_ = stateSource.Close()
				_ = stateConn.Close()
				_ = filesystemConn.Close()

				model.mu.Lock()
				conn := model.conn
				model.mu.Unlock()

				if conn != nil {
					_ = conn.Close()
				}

				select {
				case abortedErr := <-result:
					t.Logf("Restore returned after abort: %v", abortedErr)
				case <-time.After(receiveExportTimeout):
					t.Error("Restore worker did not stop after abort")
				}

				t.Fatal("Timed out waiting for the restore")
			}

			commands := issue63Commands(model)
			index := func(name string) int {
				return slices.IndexFunc(commands, func(command bug107Command) bool { return command.Execute == name })
			}

			if mode == "failed-export" {
				require.ErrorContains(t, err, marker)
				require.Equal(t, -1, index("migrate-set-capabilities"), "State transfer set up after the root disk export failed")
				require.Equal(t, -1, index("migrate-incoming"), "State transfer started after the root disk export failed")

				// The server is stopped before the restore returns.
				require.Len(t, bug107Commands(commands, "nbd-server-stop"), 1, "NBD server left running after the failed export")
				return
			}

			require.NoError(t, err)

			export := index("block-export-add")
			require.NotEqual(t, -1, export, "The root disk wasn't exported")
			for _, name := range []string{"migrate-set-capabilities", "migrate-incoming"} {
				require.Greater(t, index(name), export, "%s sent before the root disk was exported", name)
			}

			// The disk receive goes on with the root disk once its export is in place, and stops its server after it.
			receiveExportWait(t, pool.done, "the root disk receive")
			receiveExportWait(t, stopped, "the NBD server stop")

			commands = issue63Commands(model)
			require.Len(t, bug107Commands(commands, "block-export-add"), 1)
			require.Len(t, bug107Commands(commands, "nbd-server-stop"), 1)
		})
	}
}
