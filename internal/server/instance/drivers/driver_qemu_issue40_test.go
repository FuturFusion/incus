package drivers

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	localMigration "github.com/lxc/incus/v7/internal/server/migration"
)

const issue40Timeout = 10 * time.Second

// issue40Session holds the greeting and end barrier of one NBD export.
type issue40Session struct {
	greeted bool
	reading chan struct{}
	done    chan struct{}
}

// issue40Filesystem keeps the migration connection open across NBD export sessions.
type issue40Filesystem struct {
	mu      sync.Mutex
	session *issue40Session
	stopped chan struct{}
}

func issue40NewFilesystem(t *testing.T) *issue40Filesystem {
	t.Helper()

	conn := &issue40Filesystem{stopped: make(chan struct{})}
	t.Cleanup(func() {
		close(conn.stopped)
		_ = conn.Close()
	})

	return conn
}

func (c *issue40Filesystem) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}

	c.mu.Lock()
	select {
	case <-c.stopped:
		c.mu.Unlock()
		return 0, net.ErrClosed
	default:
	}

	if c.session == nil {
		c.session = &issue40Session{reading: make(chan struct{}), done: make(chan struct{})}
	}

	session := c.session
	if !session.greeted {
		session.greeted = true
		c.mu.Unlock()
		return copy(p, "NBDMAGIC"), nil
	}

	select {
	case <-session.reading:
	default:
		close(session.reading)
	}

	c.mu.Unlock()

	select {
	case <-session.done:
		return 0, io.EOF
	case <-c.stopped:
		return 0, net.ErrClosed
	case <-time.After(issue40Timeout):
		return 0, errors.New("Timed out waiting for the NBD session to end")
	}
}

func (*issue40Filesystem) Write(p []byte) (int, error) {
	return len(p), nil
}

func (c *issue40Filesystem) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.session != nil {
		close(c.session.done)
		c.session = nil
	}

	return nil
}

// waitReader makes the pending session read precede even an immediate finalize.
func (c *issue40Filesystem) waitReader() error {
	c.mu.Lock()
	session := c.session
	c.mu.Unlock()
	if session == nil {
		return errors.New("No NBD session has started")
	}

	select {
	case <-session.reading:
		return nil
	case <-c.stopped:
		return net.ErrClosed
	case <-time.After(issue40Timeout):
		return errors.New("Timed out waiting for the NBD session reader")
	}
}

// TestIssue40NBDPeerHelper runs only in the child whose PID stands in for QEMU.
func TestIssue40NBDPeerHelper(t *testing.T) {
	if os.Getenv("INCUS_TEST_ISSUE40_NBD_PEER") != "1" {
		t.Skip("NBD peer subprocess only")
	}

	scanner := bufio.NewScanner(os.Stdin)
	for scanner.Scan() {
		conn, err := net.DialTimeout("unix", scanner.Text(), issue40Timeout)
		require.NoError(t, err)

		err = conn.SetDeadline(time.Now().Add(issue40Timeout))
		require.NoError(t, err)

		greeting := make([]byte, len("NBDMAGIC"))
		_, err = io.ReadFull(conn, greeting)
		require.NoError(t, err)
		require.Equal(t, "NBDMAGIC", string(greeting))

		_, err = fmt.Fprintln(os.Stdout, "connected")
		require.NoError(t, err)

		_, err = io.Copy(io.Discard, conn)
		_ = conn.Close()
		require.NoError(t, err)
	}

	require.NoError(t, scanner.Err())
}

// issue40Peer starts a bounded child and returns a bounded request for its next NBD connection.
func issue40Peer(t *testing.T, d *qemu) func() error {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), 3*issue40Timeout)
	t.Cleanup(cancel)
	d.localConfig["volatile.uuid"] = d.Name()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestIssue40NBDPeerHelper$", "-test.timeout=30s", "--", "qemu-system-issue40", d.Name())
	cmd.Env = append(os.Environ(), "INCUS_TEST_ISSUE40_NBD_PEER=1")

	input, err := cmd.StdinPipe()
	require.NoError(t, err)
	t.Cleanup(func() { _ = input.Close() })
	output, err := cmd.StdoutPipe()
	require.NoError(t, err)
	t.Cleanup(func() { _ = output.Close() })

	inputFile, ok := input.(*os.File)
	require.True(t, ok)
	outputFile, ok := output.(*os.File)
	require.True(t, ok)

	err = cmd.Start()
	require.NoError(t, err)
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	t.Cleanup(func() {
		_ = input.Close()
		select {
		case waitErr := <-done:
			if waitErr != nil {
				t.Errorf("NBD peer failed: %v", waitErr)
			}

		case <-time.After(issue40Timeout):
			_ = cmd.Process.Kill()
			select {
			case waitErr := <-done:
				t.Logf("NBD peer killed: %v", waitErr)
			case <-time.After(issue40Timeout):
				t.Error("NBD peer did not exit after being killed")
			}

			t.Error("NBD peer did not exit after its input closed")
		}
	})

	err = os.WriteFile(d.pidFilePath(), []byte(fmt.Sprint(cmd.Process.Pid)), 0o600)
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		pid, pidErr := d.pid()
		return pidErr == nil && pid == cmd.Process.Pid
	}, issue40Timeout, time.Millisecond)

	reader := bufio.NewReader(output)
	return func() error {
		err := inputFile.SetWriteDeadline(time.Now().Add(issue40Timeout))
		if err != nil {
			return err
		}

		err = outputFile.SetReadDeadline(time.Now().Add(issue40Timeout))
		if err != nil {
			return err
		}

		_, err = fmt.Fprintln(input, filepath.Join(d.socketsPath(), "nbd-migration.sock"))
		if err != nil {
			return err
		}

		reply, err := reader.ReadString('\n')
		if err != nil {
			return err
		}

		if reply != "connected\n" {
			return fmt.Errorf("Unexpected NBD peer reply %q", reply)
		}

		return nil
	}
}

// issue40Index finds a command for a particular job or node, or any node when empty.
func issue40Index(commands []bug107Command, name string, node string, start int) int {
	for i := max(start, 0); i < len(commands); i++ {
		command := commands[i]
		if command.Execute != name {
			continue
		}

		args := command.Arguments
		if node == "" || args.Device == node || args.NodeName == node || args.ID == node {
			return i
		}
	}

	return -1
}

// TestIssue40EarlyDependent checks transfer ordering and recovery with real accepted NBD peer connections.
func TestIssue40EarlyDependent(t *testing.T) {
	for _, name := range []string{"one", "two", "transferred_root", "readiness_failure_settles", "abort_during_early_mirror", "failure_after_ready", "later_failure"} {
		t.Run(name, func(t *testing.T) {
			bug107FakeQemuImg(t)
			d, model := newBug109Fixture(t)
			connectPeer := issue40Peer(t, d)
			filesystem := issue40NewFilesystem(t)

			devices := []string{"data"}
			if name == "two" || name == "later_failure" {
				devices = append(devices, "other")
			}

			root := d.blockNodeName("root")
			data := d.blockNodeName("data")
			overlay := ephemeralSnapshotName(data)
			targets := map[string]bool{migrationNBDTarget(root): true}
			overlays := map[string]bool{}
			volumes := &localMigration.VolumeSourceArgs{}
			volumes.DependentVolumes = slices.Grow(volumes.DependentVolumes, len(devices))[:len(devices)]

			model.mu.Lock()
			for i, device := range devices {
				d.expandedDevices[device] = map[string]string{"type": "disk", "pool": "test", "source": device, "path": "/" + device}
				disk := d.blockNodeName(device)
				model.addDisk(disk, "file").written = map[int]bool{}
				model.devices[device] = disk
				targets[migrationNBDTarget(disk)] = true
				overlays[ephemeralSnapshotName(disk)] = true
				volumes.DependentVolumes[i].DeviceName = device
				volumes.DependentVolumes[i].Name = device
				volumes.DependentVolumes[i].VolumeSize = 64 * 1024 * 1024
			}

			if name == "abort_during_early_mirror" {
				model.ioStatus = map[string]string{"data": "failed"}
			}

			if name == "failure_after_ready" {
				model.fail["migrate"] = errors.New("Injected state start failure")
			}

			// The overlay whose mirror fails to report it is in sync, none when empty.
			failing := ""
			switch name {
			case "readiness_failure_settles":
				failing = overlay
			case "later_failure":
				failing = ephemeralSnapshotName(d.blockNodeName("other"))
			}

			readinessPending := false
			readinessFailed := false
			model.beforeReply = func(command bug107Command) bool {
				var replyErr error
				switch command.Execute {
				case "blockdev-add":
					if targets[command.Arguments.NodeName] {
						replyErr = connectPeer()
						if replyErr == nil {
							replyErr = filesystem.waitReader()
						}

						if replyErr != nil {
							t.Errorf("NBD fixture failed: %v", replyErr)
						}
					}

				case "blockdev-snapshot":
					if overlays[command.Arguments.Overlay] {
						model.mu.Lock()
						model.nodes[command.Arguments.Overlay].written = map[int]bool{42: true}
						model.mu.Unlock()
					}

				case "blockdev-mirror":
					if failing != "" && command.Arguments.Device == failing {
						readinessPending = true
					}

				case "query-block-jobs":
					if readinessPending {
						readinessPending = false
						readinessFailed = true
						replyErr = errors.New("Injected readiness query failure")
					}

				case "block-job-cancel":
					if readinessFailed && command.Arguments.Device == failing {
						model.mu.Lock()
						model.jobs[failing] = &bug107Job{status: "concluded"}
						model.mu.Unlock()
					}

				case "stop":
					model.mu.Lock()
					model.status = "paused"
					model.mu.Unlock()

				case "cont":
					model.mu.Lock()
					model.status = "running"
					model.mu.Unlock()
				}

				if replyErr != nil {
					err := json.NewEncoder(model.conn).Encode(map[string]any{
						"id":    command.ID,
						"error": map[string]string{"class": "GenericError", "desc": replyErr.Error()},
					})
					if err != nil {
						t.Errorf("Failed writing injected QMP reply: %v", err)
					}

					return false
				}

				return true
			}

			model.mu.Unlock()

			clusterMove := "source"
			if name == "transferred_root" {
				clusterMove = ""
			}

			ctx, cancel := context.WithTimeout(context.Background(), 3*issue40Timeout)
			defer cancel()
			pool := &bug107Pool{check: func() error { return nil }}
			committed := false
			err := bug109Run(t, d, model, func() error {
				return d.migrateSendLive(ctx, pool, clusterMove, "", 64*1024*1024, filesystem, bug109Discard{}, nil, volumes, false, &committed)
			})

			commands := issue63Commands(model)
			migrate := issue40Index(commands, "migrate", "", 0)
			mirror := issue40Index(commands, "blockdev-mirror", overlay, 0)
			cancelJob := issue40Index(commands, "block-job-cancel", overlay, 0)
			commit := issue40Index(commands, "block-commit", overlay, 0)

			switch name {
			case "one", "two", "transferred_root":
				require.NoError(t, err)
				require.Equal(t, clusterMove != "", committed)
				require.GreaterOrEqual(t, migrate, 0)
				require.GreaterOrEqual(t, mirror, 0)
				require.Greater(t, cancelJob, migrate)
				require.Greater(t, commit, cancelJob)

				if name == "transferred_root" {
					rootMirror := issue40Index(commands, "blockdev-mirror", ephemeralSnapshotName(root), 0)
					require.GreaterOrEqual(t, rootMirror, 0)
					require.Less(t, rootMirror, migrate)
					require.Greater(t, mirror, migrate)
					require.Len(t, bug107Commands(commands, "blockdev-mirror"), 2)
				} else {
					require.Less(t, mirror, migrate)
					require.Len(t, bug107Commands(commands, "blockdev-mirror"), len(devices))
				}

				if name == "two" {
					second := issue40Index(commands, "blockdev-mirror", ephemeralSnapshotName(d.blockNodeName("other")), 0)
					require.Greater(t, second, cancelJob)
					require.Greater(t, second, migrate)
				}

			case "readiness_failure_settles":
				require.ErrorContains(t, err, "Failed transferring migration storage snapshot")
				require.ErrorContains(t, err, "Injected readiness query failure")
				require.False(t, committed)
				require.GreaterOrEqual(t, mirror, 0)
				require.Greater(t, cancelJob, mirror)
				dismiss := issue40Index(commands, "job-dismiss", overlay, cancelJob)
				remove := issue40Index(commands, "blockdev-del", migrationNBDTarget(data), 0)
				require.Greater(t, dismiss, cancelJob)
				require.Greater(t, remove, dismiss)
				require.Greater(t, commit, remove)

			case "abort_during_early_mirror":
				require.ErrorContains(t, err, "recorded a failed request")
				require.False(t, committed)
				stop := issue40Index(commands, "stop", "", 0)
				require.GreaterOrEqual(t, mirror, 0)
				require.Less(t, mirror, migrate)
				require.Greater(t, stop, migrate)
				require.Greater(t, cancelJob, stop)
				require.Greater(t, commit, cancelJob)
				require.Greater(t, issue40Index(commands, "cont", "", 0), commit)
				require.Equal(t, -1, issue40Index(commands, "migrate-continue", "", 0))

			case "failure_after_ready":
				require.ErrorContains(t, err, "Injected state start failure")
				require.False(t, committed)
				require.GreaterOrEqual(t, mirror, 0)
				require.Less(t, mirror, migrate)
				require.Greater(t, cancelJob, migrate)
				require.Greater(t, commit, cancelJob)
				require.Equal(t, -1, issue40Index(commands, "stop", "", 0))
				require.Equal(t, -1, issue40Index(commands, "migrate-continue", "", 0))

			case "later_failure":
				require.ErrorContains(t, err, "Injected readiness query failure")
				require.False(t, committed)
				require.Less(t, mirror, migrate)
				require.Greater(t, issue40Index(commands, "block-commit", failing, 0), issue40Index(commands, "blockdev-mirror", failing, 0))

				// The first dependent was finalized and merged back before the failure, the rollback leaves it alone.
				commits := 0
				for i := issue40Index(commands, "block-commit", overlay, 0); i >= 0; i = issue40Index(commands, "block-commit", overlay, i+1) {
					commits++
				}

				require.Equal(t, 1, commits)
			}

			model.mu.Lock()
			written := model.nodes[data].written[42]
			_, retained := model.nodes[overlay]
			model.mu.Unlock()
			require.True(t, written, "The source base must contain the guest write")
			require.False(t, retained, "C2-lite must still merge and remove the overlay")
		})
	}
}
