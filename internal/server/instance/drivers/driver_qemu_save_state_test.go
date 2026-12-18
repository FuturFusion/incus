package drivers

import (
	"bytes"
	"compress/gzip"
	"errors"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/sys"
	"github.com/lxc/incus/v7/shared/util"
)

// issue177Wait bounds every wait of the test, so a hanging save fails the test instead of the binary.
const issue177Wait = 20 * time.Second

// issue177FDs lists the open descriptors of the test process with their link targets.
func issue177FDs() (map[int]string, error) {
	entries, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		return nil, err
	}

	fds := map[int]string{}
	for _, entry := range entries {
		fd, err := strconv.Atoi(entry.Name())
		if err != nil {
			continue
		}

		target, err := os.Readlink("/proc/self/fd/" + entry.Name())
		if err != nil {
			continue
		}

		fds[fd] = target
	}

	return fds, nil
}

// issue177WriteOnly tells whether a descriptor is open write-only.
func issue177WriteOnly(fd int) bool {
	data, err := os.ReadFile("/proc/self/fdinfo/" + strconv.Itoa(fd))
	if err != nil {
		return false
	}

	for _, line := range strings.Split(string(data), "\n") {
		value, found := strings.CutPrefix(line, "flags:")
		if !found {
			continue
		}

		flags, err := strconv.ParseInt(strings.TrimSpace(value), 8, 64)
		return err == nil && flags&unix.O_ACCMODE == unix.O_WRONLY
	}

	return false
}

// issue177FullDisk makes every later write through a descriptor fail with ENOSPC, as on a full volume.
func issue177FullDisk(fd int) error {
	full, err := os.OpenFile("/dev/full", os.O_WRONLY, 0)
	if err != nil {
		return err
	}

	defer func() { _ = full.Close() }()

	return unix.Dup3(int(full.Fd()), fd, unix.O_CLOEXEC)
}

// issue177WaitSize waits until the file at path holds more than size bytes.
func issue177WaitSize(path string, size int64) error {
	deadline := time.Now().Add(issue177Wait)
	for {
		info, err := os.Stat(path)
		if err == nil && info.Size() > size {
			return nil
		}

		if time.Now().After(deadline) {
			return fmt.Errorf("%q never grew past %d bytes", path, size)
		}

		time.Sleep(time.Millisecond)
	}
}

// issue177Payload returns deterministic data that gzip can't shrink to nothing.
func issue177Payload(size int) []byte {
	data := make([]byte, size)
	x := uint32(177)
	for i := range data {
		x = x*1664525 + 1013904223
		data[i] = byte(x >> 24)
	}

	return data
}

// issue177Gunzip reads back a state file.
func issue177Gunzip(path string) ([]byte, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}

	defer func() { _ = file.Close() }()

	reader, err := gzip.NewReader(file)
	if err != nil {
		return nil, err
	}

	return io.ReadAll(reader)
}

// TestIssue177SaveState checks that a write error on the state file fails the state save promptly with QEMU back in its earlier run state, and that a completed save keeps its meaning.
func TestIssue177SaveState(t *testing.T) {
	cases := []struct {
		name   string
		entry  string // saveState, stop or snapshot.
		status string // Run state before the save.
		fault  string // first: header; midstream: blocks; copy: one-byte completed stream; close: finalization; none.
	}{
		{name: "write_first_running", entry: "saveState", status: "running", fault: "first"},
		{name: "write_midstream_paused", entry: "saveState", status: "paused", fault: "midstream"},
		{name: "completed_copy_error", entry: "saveState", status: "running", fault: "copy"},
		{name: "completed_close_error", entry: "saveState", status: "running", fault: "close"},
		{name: "completed_ok", entry: "saveState", status: "running", fault: "none"},
		{name: "stop_write_fails", entry: "stop", status: "running", fault: "first"},
		{name: "snapshot_write_fails", entry: "snapshot", status: "running", fault: "first"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			d, model := newIssue63Fixture(t, false)
			d.dbType = instancetype.VM
			err := os.MkdirAll(d.Path(), 0o700)
			if err != nil {
				t.Fatal(err)
			}

			d.expandedConfig["migration.stateful"] = "true"
			d.localConfig["volatile.vm.definition"] = "pc"
			d.state.OS = &sys.OS{}

			monitor, err := d.qmpConnect()
			if err != nil {
				t.Fatal(err)
			}

			statePath := d.StatePath()
			failing := tc.fault == "first" || tc.fault == "midstream"
			payload := issue177Payload(3<<20 + 4321)
			switch tc.fault {
			case "copy":
				// One byte completes the pipe write even when pgzip's synchronous header write fails.
				payload = payload[:1]
			case "close":
				// Less than one compression block, so only the final flush writes after the header.
				payload = payload[:100<<10]
			}

			before, err := issue177FDs()
			if err != nil {
				t.Fatal(err)
			}

			produced := make(chan error, 1)
			ends := make(chan *os.File, 1)

			model.mu.Lock()
			model.status = tc.status
			model.beforeReply = func(command bug107Command) bool {
				if command.Execute != "migrate" {
					return true
				}

				// Find the state file and saveState's own pipe write end.
				fds, err := issue177FDs()
				if err != nil {
					t.Error(err)
					produced <- err
					return true
				}

				stateFD := -1
				writeFDs := []int{}
				for fd, target := range fds {
					if target == statePath {
						stateFD = fd
					}

					_, existed := before[fd]
					if !existed && strings.HasPrefix(target, "pipe:") && issue177WriteOnly(fd) {
						writeFDs = append(writeFDs, fd)
					}
				}

				if stateFD < 0 || len(writeFDs) != 1 {
					err := fmt.Errorf("Ambiguous descriptors: state file %d, pipe write ends %v", stateFD, writeFDs)
					t.Error(err)
					produced <- err
					return true
				}

				if tc.fault == "first" || tc.fault == "copy" {
					err = issue177FullDisk(stateFD)
					if err != nil {
						t.Error(err)
					}
				}

				// QEMU holds its own copy of the write end.
				qemuFD, err := unix.Dup(writeFDs[0])
				if err != nil {
					t.Error(err)
					produced <- err
					return true
				}

				qemuEnd := os.NewFile(uintptr(qemuFD), "qemu-migration")
				ends <- qemuEnd

				model.mu.Lock()
				model.migration = "active"
				model.mu.Unlock()

				go func() {
					errWrite := func() error {
						switch tc.fault {
						case "first", "midstream":
							if tc.fault == "midstream" {
								// Several compression blocks reach the file before it fills up.
								_, err := qemuEnd.Write(payload)
								if err != nil {
									return err
								}

								err = issue177WaitSize(statePath, 10)
								if err != nil {
									return err
								}

								err = issue177FullDisk(stateFD)
								if err != nil {
									return err
								}
							}

							// QEMU keeps writing until the stream breaks.
							for {
								_, err := qemuEnd.Write(payload[:1<<20])
								if err != nil {
									return err
								}
							}

						case "close":
							_, err := qemuEnd.Write(payload)
							if err != nil {
								return err
							}

							// The gzip header is out, the rest of the data only reaches the file when the writer is closed.
							err = issue177WaitSize(statePath, 9)
							if err != nil {
								return err
							}

							return issue177FullDisk(stateFD)

						default:
							_, err := qemuEnd.Write(payload)
							return err
						}
					}()

					model.mu.Lock()
					if errWrite != nil {
						// QEMU fails the migration when its write fails and goes back to the earlier run state.
						model.migration = "failed"
						model.status = tc.status
					} else {
						model.migration = "completed"
						model.stateSaved()
					}

					model.mu.Unlock()

					// QEMU releases its write end once the migration ends.
					_ = qemuEnd.Close()
					produced <- errWrite
				}()

				return true
			}

			model.mu.Unlock()

			saved := make(chan error, 1)
			go func() {
				switch tc.entry {
				case "stop":
					saved <- d.Stop(true)
				case "snapshot":
					saved <- d.Snapshot("s1", time.Time{}, true)
				default:
					saved <- d.saveState(monitor)
				}
			}()

			select {
			case err = <-saved:
			case <-time.After(issue177Wait):
				model.mu.Lock()
				migration := model.migration
				model.mu.Unlock()
				t.Errorf("The state save didn't return within %s (migration %q)", issue177Wait, migration)

				// The monitor disconnect ends the wait, the end of the save then ends QEMU's stream.
				monitor.Disconnect()
				select {
				case err = <-saved:
					t.Logf("Returned after the monitor disconnect: %v", err)
				case <-time.After(issue177Wait):
					t.Fatal("The state save didn't return after the monitor disconnect")
				}
			}

			if issue63Count(model, "migrate") != 1 {
				t.Fatalf("Expected exactly one state save, got %d", issue63Count(model, "migrate"))
			}

			var errWrite error
			select {
			case errWrite = <-produced:
			case <-time.After(issue177Wait):
				// Unblock QEMU's writer before giving up.
				select {
				case qemuEnd := <-ends:
					_ = qemuEnd.Close()
				default:
				}

				t.Fatal("QEMU's stream didn't end")
			}

			model.mu.Lock()
			migration := model.migration
			status := model.status
			model.mu.Unlock()

			if failing {
				if !errors.Is(err, syscall.ENOSPC) || !strings.Contains(err.Error(), "Failed saving state") {
					t.Errorf("Expected a failed save carrying the write error, got %v", err)
				}

				if !errors.Is(errWrite, syscall.EPIPE) {
					t.Errorf("Expected QEMU's write to fail on the ended stream, got %v", errWrite)
				}

				if migration != "failed" || status != tc.status {
					t.Errorf("Expected a failed migration and the run state %q, got %q and %q", tc.status, migration, status)
				}

				if util.PathExists(statePath) {
					t.Error("The partial state file was left behind")
				}

				// QEMU already put the guest back, nothing may resume or stop it.
				for _, name := range []string{"cont", "quit", "system_powerdown"} {
					if issue63Count(model, name) != 0 {
						t.Errorf("Unexpected %q after a failed state save", name)
					}
				}

				return
			}

			if err != nil {
				t.Errorf("Expected the completed save to succeed, got %v", err)
			}

			if errWrite != nil || migration != "completed" || status != "postmigrate" {
				t.Errorf("Expected a completed migration in postmigrate, got %q, %q (stream %v)", migration, status, errWrite)
			}

			if tc.fault == "copy" || tc.fault == "close" {
				// A completed save keeps its file even when copying or finalization fails.
				expectedSize := int64(10)
				if tc.fault == "copy" {
					expectedSize = 0
				}

				info, err := os.Stat(statePath)
				if err != nil || info.Size() != expectedSize {
					t.Errorf("Expected the incomplete state file to be kept with %d bytes, got %v, %v", expectedSize, info, err)
				}

				return
			}

			data, errRead := issue177Gunzip(statePath)

			if errRead != nil || !bytes.Equal(data, payload) {
				t.Errorf("The state file doesn't hold the saved state: %d of %d bytes, read error %v", len(data), len(payload), errRead)
			}
		})
	}
}
