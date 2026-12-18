package drivers

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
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

// receiveDisksPool maps the dependent volumes to their devices.
type receiveDisksPool struct {
	*bug107Pool
}

// GenerateInstanceBackupConfig returns the devices of the dependent volumes.
func (*receiveDisksPool) GenerateInstanceBackupConfig(instance.Instance, bool, bool, *operations.Operation) (*backupConfig.Config, error) {
	return &backupConfig.Config{Container: &api.Instance{ExpandedDevices: map[string]map[string]string{
		"data":  {"type": "disk", "pool": "test", "source": "data", "path": "/data"},
		"other": {"type": "disk", "pool": "test", "source": "other", "path": "/other"},
	}}}, nil
}

// receiveDisksStream records when the source ended its disk stream.
type receiveDisksStream struct {
	net.Conn
	ended chan struct{}
	once  sync.Once
}

func (s *receiveDisksStream) Read(p []byte) (int, error) {
	n, err := s.Conn.Read(p)
	if errors.Is(err, io.EOF) {
		s.once.Do(func() { close(s.ended) })
	}

	return n, err
}

// TestMigrationReceiveDiskChannels checks that a target with a connection per dependent volume exports every disk
// it receives before the state transfer, relays each disk stream to an NBD connection of its own and stops its NBD
// server only once every disk stream ended.
func TestMigrationReceiveDiskChannels(t *testing.T) {
	for _, mode := range []string{"all-disks", "dependents-only", "count-mismatch"} {
		t.Run(mode, func(t *testing.T) {
			// Stands in for QEMU's NBD server, which holds the listener passed to it. Closed after the fixture's monitor.
			var listener *net.UnixListener
			t.Cleanup(func() {
				if listener != nil {
					_ = listener.Close()
				}
			})

			d, model := newBug107Fixture(t, fmt.Sprintf("rd%d", issue63Sequence.Add(1)))
			d.storagePool = &receiveDisksPool{bug107Pool: &bug107Pool{}}

			ctx, cancel := context.WithTimeout(context.Background(), 3*receiveExportTimeout)
			t.Cleanup(cancel)

			pipe := func() (net.Conn, net.Conn) {
				conn, source := net.Pipe()
				t.Cleanup(func() {
					_ = source.Close()
					_ = conn.Close()
				})

				return conn, source
			}

			// The source's streams: the state, then the root disk on the main connection and one per dependent.
			stateConn, stateSource := pipe()
			allSources := []net.Conn{}
			streams := []*receiveDisksStream{}
			for range 3 {
				conn, source := pipe()
				allSources = append(allSources, source)
				streams = append(streams, &receiveDisksStream{Conn: conn, ended: make(chan struct{})})
			}

			d.migrationReceiveStateful = map[string]io.ReadWriteCloser{
				api.SecretNameState:      stateConn,
				api.SecretNameFilesystem: streams[0],
			}

			// With a shared root only the dependents are received, the main connection carries no disk.
			d.migrationRootDisk = mode != "dependents-only"
			relayed := streams
			sources := allSources
			if !d.migrationRootDisk {
				relayed = streams[1:]
				sources = sources[1:]
			}

			d.migrationReceiveCtx = ctx
			d.disksToMigrate = []localMigration.DependentVolumeArgs{{Name: "data", Pool: "test"}, {Name: "other", Pool: "test"}}
			d.migrationReceiveDiskConns = []io.ReadWriteCloser{streams[1], streams[2]}
			if mode == "count-mismatch" {
				d.migrationReceiveDiskConns = d.migrationReceiveDiskConns[:1]
			}

			stopped := make(chan struct{})

			model.mu.Lock()
			model.fail = map[string]error{}
			model.migration = "completed"
			model.beforeReply = func(command bug107Command) bool {
				switch command.Execute {
				case "nbd-server-start":
					// Stand in for QEMU's listener before the driver connects to it.
					model.mu.Lock()
					defer model.mu.Unlock()

					if listener != nil {
						t.Error("NBD server started more than once")
						break
					}

					path := d.nbdPath()
					_ = os.Remove(path)
					var err error
					listener, err = net.ListenUnix("unix", &net.UnixAddr{Name: path, Net: "unix"})
					if err != nil {
						t.Errorf("Failed standing in for the NBD server: %v", err)
					}

				case "migrate-incoming":
					// The state file descriptor has been handed over by now.
					_ = stateSource.Close()

				case "nbd-server-stop":
					for i, stream := range relayed {
						select {
						case <-stream.ended:
						default:
							t.Errorf("NBD server stopped before disk stream %d ended", i)
						}
					}

					select {
					case <-stopped:
						t.Error("NBD server stopped more than once")
					default:
						close(stopped)
					}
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
				_ = stateSource.Close()
				_ = stateConn.Close()
				for _, source := range allSources {
					_ = source.Close()
				}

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

			if mode == "count-mismatch" {
				require.ErrorContains(t, err, "Expected 2 disk transfer connections, got 1")
				require.Equal(t, -1, index("nbd-server-start"), "NBD server started despite the missing connection")
				require.Equal(t, -1, index("migrate-set-capabilities"), "State transfer set up despite the missing connection")
				require.Equal(t, -1, index("migrate-incoming"), "State transfer started despite the missing connection")
				return
			}

			require.NoError(t, err)

			// One server for all disks, every disk exported before the state transfer is set up.
			require.Len(t, bug107Commands(commands, "nbd-server-start"), 1)
			exports := []int{}
			for i, command := range commands {
				if command.Execute == "block-export-add" {
					exports = append(exports, i)
				}
			}

			expected := []string{d.blockNodeName("data"), d.blockNodeName("other")}
			if d.migrationRootDisk {
				expected = append([]string{d.blockNodeName("root")}, expected...)
			}

			require.Len(t, exports, len(expected))
			require.Greater(t, exports[0], index("nbd-server-start"))
			names := []string{}
			for _, i := range exports {
				names = append(names, commands[i].Arguments.NodeName)
			}

			require.Equal(t, expected, names)
			lastExport := exports[len(exports)-1]
			for _, name := range []string{"migrate-set-capabilities", "migrate-incoming"} {
				require.Greater(t, index(name), lastExport, "%s sent before every disk was exported", name)
			}

			// Each disk stream is relayed both ways to an NBD connection of its own, paired by what it carries.
			model.mu.Lock()
			l := listener
			model.mu.Unlock()
			require.NotNil(t, l)

			deadline := time.Now().Add(receiveExportTimeout)
			require.NoError(t, l.SetDeadline(deadline))
			for i, source := range sources {
				require.NoError(t, source.SetDeadline(deadline))
				_, err := source.Write([]byte{byte(i)})
				require.NoError(t, err)
			}

			peers := make([]net.Conn, len(sources))
			for range sources {
				peer, err := l.Accept()
				require.NoError(t, err)
				t.Cleanup(func() { _ = peer.Close() })
				require.NoError(t, peer.SetDeadline(deadline))

				id := make([]byte, 1)
				_, err = io.ReadFull(peer, id)
				require.NoError(t, err)
				require.Less(t, int(id[0]), len(sources))
				require.Nil(t, peers[id[0]], "Duplicate disk stream identifier")
				peers[id[0]] = peer
			}

			for i, peer := range peers {
				_, err := peer.Write([]byte{byte(i + 10)})
				require.NoError(t, err)

				reply := make([]byte, 1)
				_, err = io.ReadFull(sources[i], reply)
				require.NoError(t, err)
				require.Equal(t, byte(i+10), reply[0])
			}

			// Finish every relay but one; across the two modes each dependent is the last one once.
			last := len(sources) - 1
			if !d.migrationRootDisk {
				last = 0
			}

			for i := len(sources) - 1; i >= 0; i-- {
				if i == last {
					continue
				}

				require.NoError(t, sources[i].Close())
				_, err = peers[i].Read(make([]byte, 1))
				require.ErrorIs(t, err, io.EOF)
			}

			// Complete a monitor round trip after those relays ended.
			_, err = monitor.Status()
			require.NoError(t, err)
			select {
			case <-stopped:
				t.Fatal("NBD server stopped while a disk stream was still open")
			default:
			}

			require.NoError(t, sources[last].Close())
			_, err = peers[last].Read(make([]byte, 1))
			require.ErrorIs(t, err, io.EOF)
			receiveExportWait(t, stopped, "the NBD server stop")

			// Let the stop reply complete before inspecting the command log.
			_, err = monitor.Status()
			require.NoError(t, err)
			commands = issue63Commands(model)
			require.Len(t, bug107Commands(commands, "nbd-server-stop"), 1)
			require.Greater(t, index("nbd-server-stop"), lastExport)
		})
	}
}
