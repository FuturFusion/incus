//go:build linux && cgo && !agent

package storage

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/response"
	"github.com/lxc/incus/v7/internal/server/storage/drivers"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/logger"
)

var (
	errIssue486Activation      = errors.New("activation failed")
	errIssue486ForeignAccepted = errors.New("Foreign socket accepted a connection")
)

// issue486Driver is a driver whose volume activation can be blocked, delayed or failed.
type issue486Driver struct {
	drivers.Driver

	path       string
	gate       chan struct{}
	delay      time.Duration
	hook       func() error
	afterDelay time.Duration
	result     chan error
}

// ActivateTask runs the task on the test image and reports the result.
func (d *issue486Driver) ActivateTask(vol drivers.Volume, task func(devPath string, op *operations.Operation) error, op *operations.Operation) error {
	err := d.activate(task, op)
	d.result <- err

	return err
}

// activate waits for the gate and the delay, runs the hook, then the task, then waits as a slow cleanup would.
func (d *issue486Driver) activate(task func(devPath string, op *operations.Operation) error, op *operations.Operation) error {
	if d.gate != nil {
		<-d.gate
	}

	time.Sleep(d.delay)

	if d.hook != nil {
		err := d.hook()
		if err != nil {
			return err
		}
	}

	err := task(d.path, op)
	time.Sleep(d.afterDelay)

	return err
}

// GetVolumeDiskPath returns the test image.
func (d *issue486Driver) GetVolumeDiskPath(vol drivers.Volume) (string, error) {
	return d.path, nil
}

// issue486Fixture is an offline NBD setup on a 1 MiB raw image.
type issue486Fixture struct {
	b      *backend
	d      *issue486Driver
	vol    drivers.Volume
	runDir string
}

// newIssue486Fixture creates the image, the run directory and a backend using an issue486Driver.
func newIssue486Fixture(t *testing.T) *issue486Fixture {
	t.Helper()

	for _, tool := range []string{"qemu-img", "qemu-nbd"} {
		_, err := exec.LookPath(tool)
		if err != nil {
			t.Skipf("%s is not available", tool)
		}
	}

	dir, err := os.MkdirTemp("/tmp", "i486-")
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, os.RemoveAll(dir))
	})
	require.LessOrEqual(t, len(dir), 40)

	t.Setenv("INCUS_DIR", dir)
	require.NoError(t, os.MkdirAll(filepath.Join(dir, "run"), 0o700))

	img := filepath.Join(dir, "disk.img")
	require.NoError(t, os.WriteFile(img, make([]byte, 1<<20), 0o600))

	d := &issue486Driver{path: img, result: make(chan error, 1)}

	return &issue486Fixture{
		b:      &backend{name: "p486", driver: d, logger: logger.Log},
		d:      d,
		vol:    drivers.NewVolume(d, "p486", drivers.VolumeTypeCustom, drivers.ContentTypeBlock, "default_v1", nil, nil),
		runDir: filepath.Join(dir, "run"),
	}
}

// taskResult waits for the volume task to return and gives its error.
func (f *issue486Fixture) taskResult(t *testing.T) error {
	t.Helper()

	select {
	case err := <-f.d.result:
		return err
	case <-time.After(15 * time.Second):
		require.FailNow(t, "The volume task did not return")
	}

	return nil
}

// connect requires a writable connection serving the real qemu-nbd greeting, then disconnects and checks the cleanup.
func (f *issue486Fixture) connect(t *testing.T) {
	t.Helper()

	conn, disconnect, err := f.b.connectOfflineNBD(f.vol, true)
	require.NoError(t, err)
	t.Cleanup(disconnect)

	greeting := make([]byte, 8)
	require.NoError(t, conn.SetReadDeadline(time.Now().Add(5*time.Second)))
	_, err = io.ReadFull(conn, greeting)
	require.NoError(t, err)
	require.Equal(t, "NBDMAGIC", string(greeting))

	disconnect()
	require.NoError(t, f.taskResult(t))
	entries, err := os.ReadDir(f.runDir)
	require.NoError(t, err)
	require.Empty(t, entries)
}

// issue486FakeQemuNBD puts a qemu-nbd shell script with the given body first on PATH.
func issue486FakeQemuNBD(t *testing.T, body string) {
	t.Helper()

	bin := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(bin, "qemu-nbd"), []byte("#!/bin/sh\n"+body+"\n"), 0o755))
	t.Setenv("PATH", bin+":"+os.Getenv("PATH"))
}

// issue486RequireStatus requires err to render as an API error with the given status and text.
func issue486RequireStatus(t *testing.T, err error, status int, text string) {
	t.Helper()

	require.Error(t, err)

	rec := httptest.NewRecorder()
	require.NoError(t, response.SmartError(err).Render(rec))
	require.Equal(t, status, rec.Code)

	var body api.ResponseRaw
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &body))
	require.Equal(t, text, body.Error)
	require.Equal(t, status, body.Code)
}

// TestIssue486OfflineNBDFastSuccess checks the normal offline NBD connection.
func TestIssue486OfflineNBDFastSuccess(t *testing.T) {
	f := newIssue486Fixture(t)
	f.connect(t)
}

// TestIssue486OfflineNBDSlowActivation checks that a volume activation slower than two seconds still connects.
func TestIssue486OfflineNBDSlowActivation(t *testing.T) {
	f := newIssue486Fixture(t)
	f.d.delay = 2500 * time.Millisecond
	f.connect(t)
}

// TestIssue486OfflineNBDForeignSocketDuringActivation checks that a socket present before qemu-nbd starts is never dialed.
func TestIssue486OfflineNBDForeignSocketDuringActivation(t *testing.T) {
	f := newIssue486Fixture(t)
	socketPath := filepath.Join(f.runDir, "default_v1-nbd.sock")

	var accepted atomic.Bool
	f.d.hook = func() error {
		listener, err := net.ListenUnix("unix", &net.UnixAddr{Name: socketPath, Net: "unix"})
		if err != nil {
			return err
		}

		done := make(chan struct{})
		go func() {
			defer close(done)

			for {
				conn, acceptErr := listener.Accept()
				if acceptErr != nil {
					return
				}

				accepted.Store(true)
				_ = conn.Close()
			}
		}()

		time.Sleep(time.Second)
		_ = listener.Close()
		<-done

		_, err = os.Stat(socketPath)
		if !errors.Is(err, fs.ErrNotExist) {
			return fmt.Errorf("Foreign socket still present: %v", err)
		}

		if accepted.Load() {
			return errIssue486ForeignAccepted
		}

		return nil
	}

	f.connect(t)
	require.False(t, accepted.Load())
}

// TestIssue486OfflineNBDWorkerFailure checks that a failed activation stays an internal error.
func TestIssue486OfflineNBDWorkerFailure(t *testing.T) {
	f := newIssue486Fixture(t)
	f.d.hook = func() error { return errIssue486Activation }

	conn, disconnect, err := f.b.connectOfflineNBD(f.vol, true)
	require.Nil(t, conn)
	require.Nil(t, disconnect)
	issue486RequireStatus(t, err, http.StatusInternalServerError, "qemu-nbd failed: Failed when running qemu-nbd: activation failed")
	require.ErrorIs(t, f.taskResult(t), errIssue486Activation)
	entries, err := os.ReadDir(f.runDir)
	require.NoError(t, err)
	require.Empty(t, entries)
}

// TestIssue486OfflineNBDWorkerFailureAfterCleanup checks that a qemu-nbd failure reported after a slow cleanup is not a timeout.
func TestIssue486OfflineNBDWorkerFailureAfterCleanup(t *testing.T) {
	f := newIssue486Fixture(t)
	f.d.afterDelay = 2500 * time.Millisecond
	issue486FakeQemuNBD(t, "exit 1")

	conn, disconnect, err := f.b.connectOfflineNBD(f.vol, true)
	require.Nil(t, conn)
	require.Nil(t, disconnect)
	issue486RequireStatus(t, err, http.StatusInternalServerError, "qemu-nbd failed: Failed when running qemu-nbd: Failed when running qemu-nbd: exit status 1")
	require.ErrorContains(t, f.taskResult(t), "exit status 1")
}
