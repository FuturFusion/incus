//go:build linux

package drivers

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/lxc/incus/v7/internal/migration"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/operationlock"
	"github.com/lxc/incus/v7/internal/server/locking"
	"github.com/lxc/incus/v7/internal/server/project"
	storagePools "github.com/lxc/incus/v7/internal/server/storage"
	storageDrivers "github.com/lxc/incus/v7/internal/server/storage/drivers"
	internalUtil "github.com/lxc/incus/v7/internal/util"
	"github.com/lxc/incus/v7/shared/api"
)

// errIssue799Offer ends a send at its migration offer.
var errIssue799Offer = errors.New("stop at migration offer")

// issue799Send records the offer and lock state before MigrateSend returns.
type issue799Send struct {
	done        chan struct{}
	offer       *migration.MigrationHeader
	heldAtOffer bool
	err         error
}

// issue799Start starts a stateless send and releases any blocker before joining the sender in cleanup.
func issue799Start(t *testing.T, d *qemu, unblock func()) *issue799Send {
	t.Helper()

	local, peer := net.Pipe()
	send := &issue799Send{done: make(chan struct{})}
	t.Cleanup(func() {
		if unblock != nil {
			unblock()
		}

		_ = local.Close()
		_ = peer.Close()
		issue568Wait(t, send.done, "MigrateSend during cleanup")

		op := operationlock.Get(d.Project().Name, d.Name())
		if op != nil && op.ActionMatch(operationlock.ActionMigrate) {
			op.Done(send.err)
		}
	})

	go func() {
		defer close(send.done)

		send.err = d.MigrateSend(instance.MigrateSendArgs{
			MigrateArgs: instance.MigrateArgs{
				FilesystemConn: func(context.Context) (io.ReadWriteCloser, error) {
					return local, nil
				},
				ControlSend: func(m proto.Message) error {
					header, ok := m.(*migration.MigrationHeader)
					if ok {
						send.offer = header
					}

					send.heldAtOffer = locking.Locked(issue568LockName(d))
					return errIssue799Offer
				},
				ControlReceive: func(proto.Message, bool) error {
					return errIssue799Offer
				},
			},
		})
	}()

	return send
}

// checkRefusal checks that the sender left the NBD owner alone and released the migration operation.
func (s *issue799Send) checkRefusal(t *testing.T, d *qemu) {
	t.Helper()

	issue568Wait(t, s.done, "MigrateSend with a busy NBD lock")
	require.EqualError(t, s.err, "NBD operation for instance vm1 already in progress")
	require.Nil(t, s.offer)
	require.Nil(t, operationlock.Get(d.Project().Name, d.Name()))
	require.True(t, locking.Locked(issue568LockName(d)))
}

// checkOffer checks the disk size and the NBD lock both at the offer and after the send.
func (s *issue799Send) checkOffer(t *testing.T, d *qemu, held bool) {
	t.Helper()

	issue568Wait(t, s.done, "migration offer")
	require.ErrorIs(t, s.err, errIssue799Offer)
	require.NotNil(t, s.offer)
	require.Equal(t, int64(8192), s.offer.GetVolumeSize())
	require.Equal(t, held, s.heldAtOffer)
	require.Equal(t, held, locking.Locked(issue568LockName(d)))
}

// issue799Lock holds a named lock until the caller releases it.
func issue799Lock(t *testing.T, name string) locking.UnlockFunc {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), issue568Watchdog)
	defer cancel()

	unlock, err := locking.Lock(ctx, name)
	require.NoError(t, err)
	return unlock
}

// issue799Handshake negotiates the default NBD export and returns its size.
func issue799Handshake(t *testing.T, conn net.Conn) uint64 {
	t.Helper()

	require.NoError(t, conn.SetDeadline(time.Now().Add(5*time.Second)))
	greeting := make([]byte, 18)
	_, err := io.ReadFull(conn, greeting)
	require.NoError(t, err)
	require.Equal(t, "NBDMAGICIHAVEOPT", string(greeting[:16]))
	require.Equal(t, uint16(3), binary.BigEndian.Uint16(greeting[16:]))

	// Request the default export with fixed newstyle and no trailing zeroes.
	request := make([]byte, 20)
	binary.BigEndian.PutUint32(request[:4], 3)
	copy(request[4:12], "IHAVEOPT")
	binary.BigEndian.PutUint32(request[12:16], 1)
	_, err = conn.Write(request)
	require.NoError(t, err)

	reply := make([]byte, 10)
	_, err = io.ReadFull(conn, reply)
	require.NoError(t, err)
	require.NoError(t, conn.SetDeadline(time.Time{}))
	return binary.BigEndian.Uint64(reply[:8])
}

// issue799Running connects the fixture to a monitor reporting a running guest.
func issue799Running(t *testing.T, d *qemu) {
	t.Helper()

	require.NoError(t, os.MkdirAll(d.RunPath(), 0o700))
	require.NoError(t, os.MkdirAll(d.LogPath(), 0o700))

	model := &issue581QEMU{devices: map[string]issue581Device{}}
	listener, err := net.Listen("unix", d.monitorPath())
	require.NoError(t, err)
	done := make(chan struct{})
	t.Cleanup(func() {
		_ = listener.Close()
		issue568Wait(t, done, "QMP server")
	})

	go func() {
		defer close(done)

		conn, err := listener.Accept()
		if err == nil {
			model.serve(conn)
		}
	}()

	monitor, err := d.qmpConnect()
	require.NoError(t, err)
	t.Cleanup(monitor.Disconnect)

	require.Eventually(t, func() bool {
		model.mu.Lock()
		defer model.mu.Unlock()
		return slices.Contains(model.commands, "ringbuf-read")
	}, issue568Watchdog, time.Millisecond)
	require.True(t, d.IsRunning())
}

// TestIssue799 checks NBD exclusion while preparing a VM migration offer.
func TestIssue799(t *testing.T) {
	if os.Geteuid() != 0 {
		t.Skip("Mounting requires root")
	}

	mount := storageDrivers.OperationLockName("Mount", "pool1", storageDrivers.VolumeTypeVM, storageDrivers.ContentTypeBlock, project.Instance(api.ProjectDefaultName, "vm1"))

	t.Run("export", func(t *testing.T) {
		for _, tool := range []string{"qemu-img", "qemu-nbd"} {
			_, err := exec.LookPath(tool)
			if err != nil {
				t.Skip(err)
			}
		}

		// The export's socket lives under the fixture's INCUS_DIR: keep it short, as issue 491's test does.
		t.Setenv("TMPDIR", "/tmp")

		d, s := issue323QemuFixture(t, false)
		require.NoError(t, os.MkdirAll(internalUtil.RunPath(), 0o700))
		pool, err := storagePools.LoadByInstance(s, d)
		require.NoError(t, err)
		t.Cleanup(func() {
			require.Eventually(t, func() bool {
				return !locking.Locked(mount)
			}, issue568Watchdog, time.Millisecond)
		})

		conn, disconnect, err := pool.GetInstanceNBD(d, false)
		require.NoError(t, err)
		send := issue799Start(t, d, disconnect)
		send.checkRefusal(t, d)
		require.True(t, locking.Locked(mount))
		require.Equal(t, uint64(8192), issue799Handshake(t, conn))
	})

	t.Run("key", func(t *testing.T) {
		d, _ := issue323QemuFixture(t, false)
		require.False(t, locking.Locked(mount))
		unlock := issue799Lock(t, issue568LockName(d))
		issue799Start(t, d, unlock).checkRefusal(t, d)
	})

	t.Run("idle", func(t *testing.T) {
		d, _ := issue323QemuFixture(t, false)
		issue799Start(t, d, nil).checkOffer(t, d, false)
	})

	t.Run("mount", func(t *testing.T) {
		d, _ := issue323QemuFixture(t, false)
		name := issue568LockName(d)
		require.False(t, locking.Locked(name))
		unlock := issue799Lock(t, mount)
		send := issue799Start(t, d, unlock)

		require.Eventually(t, func() bool {
			return locking.Locked(name)
		}, issue568Watchdog, time.Millisecond)

		for range 5 {
			select {
			case <-send.done:
				t.Fatalf("MigrateSend returned %v while the mount was locked", send.err)
			case <-time.After(20 * time.Millisecond):
				require.True(t, locking.Locked(name))
			}
		}

		unlock()
		send.checkOffer(t, d, false)
	})

	t.Run("running", func(t *testing.T) {
		d, _ := issue323QemuFixture(t, false)
		issue799Running(t, d)
		unlock := issue799Lock(t, issue568LockName(d))
		issue799Start(t, d, unlock).checkOffer(t, d, true)
	})

	t.Run("missing", func(t *testing.T) {
		d, _ := issue323QemuFixture(t, false)
		path := filepath.Join(d.Path(), "root.img")
		require.NoError(t, os.Rename(path, path+".saved"))

		send := issue799Start(t, d, nil)
		issue568Wait(t, send.done, "disk size error")
		require.ErrorContains(t, send.err, "Failed getting source disk size")
		require.Nil(t, send.offer)
		require.Nil(t, operationlock.Get(d.Project().Name, d.Name()))
		require.False(t, locking.Locked(issue568LockName(d)))

		require.NoError(t, os.Rename(path+".saved", path))
		issue799Start(t, d, nil).checkOffer(t, d, false)
	})
}
