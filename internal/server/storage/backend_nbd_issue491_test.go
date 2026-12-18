//go:build linux && cgo && !agent

package storage

import (
	"encoding/binary"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/project"
	"github.com/lxc/incus/v7/internal/server/storage/drivers"
	"github.com/lxc/incus/v7/shared/logger"
)

// issue491Result is the result of one connectOfflineNBD call.
type issue491Result struct {
	conn       net.Conn
	disconnect func()
	err        error
}

// issue491Export is one offline export of its own image and what its teardown still has to collect.
type issue491Export struct {
	d            *issue486Driver
	control      string
	result       chan issue491Result
	call         issue491Result
	callDone     bool
	taskDone     bool
	released     bool
	disconnected bool
}

// issue491Fixture is a short INCUS_DIR with a recording qemu-nbd wrapper first on PATH.
type issue491Fixture struct {
	runDir  string
	ctlDir  string
	exports []*issue491Export
}

// issue491NewFixture creates the directories, installs the wrapper and registers the teardown.
func issue491NewFixture(t *testing.T) *issue491Fixture {
	t.Helper()

	realNBD, err := exec.LookPath("qemu-nbd")
	if err != nil {
		t.Skip("qemu-nbd is not available")
	}

	_, err = exec.LookPath("qemu-img")
	if err != nil {
		t.Skip("qemu-img is not available")
	}

	realNBD, err = filepath.Abs(realNBD)
	require.NoError(t, err)

	root, err := os.MkdirTemp("/tmp", "i491-")
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, os.RemoveAll(root))
	})
	require.LessOrEqual(t, len(root), 40)

	f := &issue491Fixture{runDir: filepath.Join(root, "run"), ctlDir: filepath.Join(root, "ctl")}
	require.NoError(t, os.Mkdir(f.runDir, 0o700))
	require.NoError(t, os.Mkdir(f.ctlDir, 0o700))
	t.Setenv("INCUS_DIR", root)
	t.Setenv("ISSUE491_CTL", f.ctlDir)
	t.Setenv("ISSUE491_NBD", realNBD)

	wrapper := `#!/bin/sh
set -eu
socket=
image=
for arg in "$@"; do
	case "$arg" in
		--socket=*) socket=${arg#--socket=} ;;
	esac
	image=$arg
done
record="$ISSUE491_CTL/${image##*/}"
printf '%s\n%s\n' "$image" "$socket" > "$record.args.tmp"
mv "$record.args.tmp" "$record.args"
while :; do
	if [ -e "$record.abort" ]; then
		exit 1
	fi
	if [ -e "$record.run" ]; then
		exec "$ISSUE491_NBD" "$@"
	fi
	sleep 0.02
done
`
	require.NoError(t, os.WriteFile(filepath.Join(f.ctlDir, "qemu-nbd"), []byte(wrapper), 0o755))
	t.Setenv("PATH", f.ctlDir+":"+os.Getenv("PATH"))
	t.Cleanup(func() { f.cleanup(t) })

	return f
}

// start creates the image and calls connectOfflineNBD in the background; released lets qemu-nbd start at once.
func (f *issue491Fixture) start(t *testing.T, pool string, volType drivers.VolumeType, name, image string, size int, released bool) *issue491Export {
	t.Helper()

	d := &issue486Driver{path: filepath.Join(f.ctlDir, image), result: make(chan error, 1)}
	require.NoError(t, os.WriteFile(d.path, make([]byte, size), 0o600))
	e := &issue491Export{d: d, control: d.path, result: make(chan issue491Result, 1)}
	if released {
		e.release(t)
	}

	f.exports = append(f.exports, e)
	b := &backend{name: pool, driver: d, logger: logger.Log}
	vol := drivers.NewVolume(d, pool, volType, drivers.ContentTypeBlock, name, nil, nil)
	go func() {
		conn, disconnect, err := b.connectOfflineNBD(vol, true)
		e.result <- issue491Result{conn: conn, disconnect: disconnect, err: err}
	}()

	return e
}

// release lets the wrapper start the real qemu-nbd.
func (e *issue491Export) release(t *testing.T) {
	t.Helper()

	require.NoError(t, os.WriteFile(e.control+".run", nil, 0o600))
	e.released = true
}

// socket waits for the wrapper's record and returns the socket path given to qemu-nbd.
func (e *issue491Export) socket(t *testing.T) string {
	t.Helper()

	require.Eventually(t, func() bool {
		_, err := os.Stat(e.control + ".args")
		return err == nil
	}, 15*time.Second, 10*time.Millisecond)

	data, err := os.ReadFile(e.control + ".args")
	require.NoError(t, err)
	fields := strings.Split(strings.TrimSuffix(string(data), "\n"), "\n")
	require.Len(t, fields, 2)
	require.Equal(t, e.d.path, fields[0])

	return fields[1]
}

// connect waits for connectOfflineNBD and requires a connection.
func (e *issue491Export) connect(t *testing.T) net.Conn {
	t.Helper()

	select {
	case e.call = <-e.result:
		e.callDone = true
	case <-time.After(15 * time.Second):
		require.FailNow(t, "Offline NBD call did not return", e.d.path)
	}

	require.NoError(t, e.call.err)
	return e.call.conn
}

// disconnect closes a returned connection once.
func (e *issue491Export) disconnect() {
	if e.callDone && !e.disconnected && e.call.disconnect != nil {
		e.call.disconnect()
		e.disconnected = true
	}
}

// taskResult waits for the volume task and returns its error.
func (e *issue491Export) taskResult(t *testing.T) error {
	t.Helper()

	select {
	case err := <-e.d.result:
		e.taskDone = true
		return err
	case <-time.After(15 * time.Second):
		require.FailNow(t, "Volume task did not return", e.d.path)
	}

	return nil
}

// cleanup aborts unreleased wrappers, disconnects, then collects every call and task result.
func (f *issue491Fixture) cleanup(t *testing.T) {
	t.Helper()

	for _, e := range f.exports {
		if !e.released {
			err := os.WriteFile(e.control+".abort", nil, 0o600)
			if err != nil {
				t.Errorf("Failed to abort %s: %v", e.d.path, err)
			}
		}

		e.disconnect()
	}

	for _, e := range f.exports {
		if !e.callDone {
			select {
			case e.call = <-e.result:
				e.callDone = true
			case <-time.After(15 * time.Second):
				t.Errorf("Offline NBD call did not return for %s", e.d.path)
			}
		}

		e.disconnect()
	}

	for _, e := range f.exports {
		if !e.taskDone {
			select {
			case err := <-e.d.result:
				e.taskDone = true
				if e.released && err != nil {
					t.Errorf("Volume task failed for %s: %v", e.d.path, err)
				}

			case <-time.After(15 * time.Second):
				t.Errorf("Volume task did not return for %s", e.d.path)
			}
		}
	}
}

// issue491Handshake negotiates the default export over conn and returns its size.
func issue491Handshake(t *testing.T, conn net.Conn) uint64 {
	t.Helper()

	require.NoError(t, conn.SetDeadline(time.Now().Add(5*time.Second)))
	greeting := make([]byte, 18)
	_, err := io.ReadFull(conn, greeting)
	require.NoError(t, err)
	require.Equal(t, "NBDMAGICIHAVEOPT", string(greeting[:16]))
	require.Equal(t, uint16(3), binary.BigEndian.Uint16(greeting[16:]))

	// Fixed newstyle without zeroes, then NBD_OPT_EXPORT_NAME for the default export.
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

// TestIssue491OfflineNBDSocketIsolation checks that exports with the same storage name remain independent.
func TestIssue491OfflineNBDSocketIsolation(t *testing.T) {
	for _, tt := range []struct {
		name    string
		poolB   string
		typeA   drivers.VolumeType
		volName string
	}{
		{name: "DifferentPools", poolB: "poolb", typeA: drivers.VolumeTypeCustom, volName: "default_data"},
		{name: "DifferentVolumeTypes", poolB: "poola", typeA: drivers.VolumeTypeVM, volName: "p1_web"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := issue491NewFixture(t)
			a := f.start(t, "poola", tt.typeA, tt.volName, "a.img", 1<<20, true)
			require.Equal(t, uint64(1<<20), issue491Handshake(t, a.connect(t)))
			socketA := a.socket(t)

			b := f.start(t, tt.poolB, drivers.VolumeTypeCustom, tt.volName, "b.img", 2<<20, false)
			socketB := b.socket(t)
			require.NotEqual(t, socketA, socketB)
			for _, socketPath := range []string{socketA, socketB} {
				require.Equal(t, f.runDir, filepath.Dir(socketPath))
				require.LessOrEqual(t, len(socketPath), 107)
				require.LessOrEqual(t, len(filepath.Base(socketPath)), 45)
			}

			b.release(t)
			require.Equal(t, uint64(2<<20), issue491Handshake(t, b.connect(t)))

			a.disconnect()
			require.NoError(t, a.taskResult(t))
			require.NoFileExists(t, socketA)
			require.FileExists(t, socketB)

			b.disconnect()
			require.NoError(t, b.taskResult(t))
			entries, err := os.ReadDir(f.runDir)
			require.NoError(t, err)
			require.Empty(t, entries)
		})
	}
}

// TestIssue491OfflineNBDLongNames checks that long pool and volume names still allow an offline export.
func TestIssue491OfflineNBDLongNames(t *testing.T) {
	f := issue491NewFixture(t)
	name := project.StorageVolume(strings.Repeat("p", 64), strings.Repeat("v", 64))
	e := f.start(t, strings.Repeat("s", 64), drivers.VolumeTypeCustom, name, "long.img", 1<<20, false)
	socketPath := e.socket(t)
	require.Equal(t, f.runDir, filepath.Dir(socketPath))
	require.LessOrEqual(t, len(filepath.Base(socketPath)), 45)
	require.LessOrEqual(t, len(socketPath), 107)

	e.release(t)
	require.Equal(t, uint64(1<<20), issue491Handshake(t, e.connect(t)))
	e.disconnect()
	require.NoError(t, e.taskResult(t))
	entries, err := os.ReadDir(f.runDir)
	require.NoError(t, err)
	require.Empty(t, entries)
}
