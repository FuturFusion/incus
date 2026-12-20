//go:build linux

package drivers

import (
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/drivers/qmp"
	"github.com/lxc/incus/v7/internal/server/instance/operationlock"
)

// issue606Connect connects the fixture's instance to its fake QEMU again, once prepare set up its log folder.
func issue606Connect(t *testing.T, d *qemu, model *bug107Monitor, prepare func()) *qmp.Monitor {
	t.Helper()

	monitor, err := d.qmpConnect()
	require.NoError(t, err)
	monitor.Disconnect()

	require.NoError(t, os.MkdirAll(d.LogPath(), 0o700))
	prepare()

	_ = os.Remove(d.monitorPath())
	listener, err := net.Listen("unix", d.monitorPath())
	require.NoError(t, err)

	model.mu.Lock()
	model.commands = nil
	model.mu.Unlock()

	done := make(chan struct{})
	go func() {
		defer close(done)

		conn, err := listener.Accept()
		if err != nil {
			return
		}

		_ = model.serve(conn)
		_ = conn.Close()
	}()

	monitor, err = d.qmpConnect()
	if err != nil {
		_ = listener.Close()
		t.Fatal(err)
	}

	t.Cleanup(func() {
		monitor.Disconnect()
		_ = listener.Close()
		<-done
	})

	// The monitor's own first read must not race what the test does.
	require.Eventually(t, func() bool {
		model.mu.Lock()
		defer model.mu.Unlock()

		return len(bug107Commands(model.commands, "ringbuf-read")) > 0
	}, 10*time.Second, time.Millisecond)

	return monitor
}

// TestIssue606UnusableLog checks that a running VM stays manageable when its QMP log can't be written or opened.
func TestIssue606UnusableLog(t *testing.T) {
	for _, kind := range []string{"full", "unopenable"} {
		t.Run(kind, func(t *testing.T) {
			d, model, _ := issue596Disk(t)
			monitor := issue606Connect(t, d, model, func() {
				if kind == "full" {
					// Nothing reads this log, which would never end.
					require.NoError(t, os.Symlink("/dev/full", d.QMPLogFilePath()))
				} else {
					require.NoError(t, os.Mkdir(d.QMPLogFilePath(), 0o700))
				}
			})

			model.mu.Lock()
			model.status = "running"
			model.mu.Unlock()

			require.Equal(t, "RUNNING", d.State())
			require.NoError(t, monitor.Pause())
			require.NoError(t, d.mergeRetainedBeforeStop(monitor), "A forced stop must not be refused")

			model.mu.Lock()
			defer model.mu.Unlock()
			require.Len(t, bug107Commands(model.commands, "stop"), 1)
		})
	}
}

// TestIssue606ConsoleLog checks that console output that can't be saved neither blocks a graceful stop nor gets lost for who asks for it.
func TestIssue606ConsoleLog(t *testing.T) {
	// This file can be read but never written, not even by root.
	const unwritable = "/proc/version"
	saved, err := os.ReadFile(unwritable)
	require.NoError(t, err)

	d, model, _ := issue596Disk(t)
	issue606Connect(t, d, model, func() { require.NoError(t, os.WriteFile(d.ConsoleBufferLogPath(), []byte("boot\n"), 0o600)) })

	model.mu.Lock()
	model.console = "ready\n"
	model.mu.Unlock()

	for range 2 {
		text, err := d.ConsoleLog()
		require.NoError(t, err)
		require.Equal(t, "boot\nready\n", text, "Saved output must come back once")
	}

	require.NoError(t, os.Remove(d.ConsoleBufferLogPath()))
	text, err := d.ConsoleLog()
	require.NoError(t, err)
	require.Empty(t, text, "There's no file yet")
	require.NoError(t, os.Symlink(unwritable, d.ConsoleBufferLogPath()))

	model.mu.Lock()
	model.status = "running"
	model.console = "login: "
	model.mu.Unlock()

	text, err = d.ConsoleLog()
	require.NoError(t, err)
	require.Equal(t, string(saved)+"login: ", text)

	text, err = d.ConsoleLog()
	require.NoError(t, err)
	require.Equal(t, string(saved), text)

	model.mu.Lock()
	model.console = "login: "
	model.mu.Unlock()

	// The fake QEMU doesn't react to the power button.
	err = d.Shutdown(time.Millisecond)
	operationlock.Get(d.Project().Name, d.Name()).Done(nil)
	require.ErrorContains(t, err, "deadline exceeded")

	model.mu.Lock()
	defer model.mu.Unlock()
	require.NotEmpty(t, bug107Commands(model.commands, "system_powerdown"), "The guest must be asked to shut down")
}

// TestIssue606ConsoleLogUnreadable checks that a graceful stop doesn't depend on the saved console output either.
func TestIssue606ConsoleLogUnreadable(t *testing.T) {
	d, model, _ := issue596Disk(t)
	issue606Connect(t, d, model, func() { require.NoError(t, os.Mkdir(d.ConsoleBufferLogPath(), 0o700)) })

	model.mu.Lock()
	model.status = "running"
	model.mu.Unlock()

	_, err := d.ConsoleLog()
	require.Error(t, err)

	err = d.Shutdown(time.Millisecond)
	operationlock.Get(d.Project().Name, d.Name()).Done(nil)
	require.ErrorContains(t, err, "deadline exceeded")

	model.mu.Lock()
	defer model.mu.Unlock()
	require.NotEmpty(t, bug107Commands(model.commands, "system_powerdown"))
}

// TestIssue606LogBreaksDuringDeletion checks that a log that can't be written from some command of a live snapshot deletion on changes nothing about it.
func TestIssue606LogBreaksDuringDeletion(t *testing.T) {
	tests := []struct {
		command string
		newest  bool
	}{
		{command: "block-commit", newest: true},
		{command: "query-block-jobs", newest: true},
		{command: "job-complete", newest: true},
		{command: "block-commit"},
		{command: "blockdev-reopen"},
	}

	for _, tt := range tests {
		t.Run(fmt.Sprintf("%s/newest-%t", tt.command, tt.newest), func(t *testing.T) {
			d, model, nodes := issue596Disk(t)
			var reader *os.File

			// Writing to a FIFO fails once its reader is gone.
			issue606Connect(t, d, model, func() {
				require.NoError(t, unix.Mkfifo(d.QMPLogFilePath(), 0o600))

				var err error
				reader, err = os.OpenFile(d.QMPLogFilePath(), os.O_RDWR, 0)
				require.NoError(t, err)
				go func() { _, _ = io.Copy(io.Discard, reader) }()
			})

			t.Cleanup(func() { _ = reader.Close() })

			model.mu.Lock()
			model.beforeReply = func(command bug107Command) bool {
				if command.Execute == tt.command {
					_ = reader.Close()
				}

				return true
			}

			model.mu.Unlock()

			index, backingFile, disk := 0, "/dev/vg/snap1", nodes[3]
			if tt.newest {
				index, backingFile, disk = 2, "", nodes[2]
			}

			err := d.DeleteQcow2Snapshot("root", index, backingFile, nil)
			require.NoError(t, err, "The replaced layer would get its name back")

			model.mu.Lock()
			defer model.mu.Unlock()
			require.Equal(t, disk, model.devices["dev-root"])
			require.Len(t, bug107Commands(model.commands, "block-commit"), 1)
			require.NotContains(t, model.nodes, nodes[index+1])
		})
	}
}

// issue608Holds returns whether the layers below the guest's device hold the block, while holding the model lock.
func issue608Holds(model *bug107Monitor, block int) bool {
	for node := model.nodes[model.devices["dev-root"]]; node != nil; node = model.nodes[node.backing] {
		if node.written[block] {
			return true
		}
	}

	return false
}

// issue608Create takes a live snapshot of the disk, alone or as part of a batch.
func issue608Create(t *testing.T, d *qemu, batch bool) error {
	t.Helper()

	if !batch {
		return d.CreateQcow2Snapshot(issue61Image(t), "root", "new", "/dev/vg/new", false)
	}

	sw, _, err := d.PrepareQcow2Snapshot(issue61Image(t), "root")
	if err != nil {
		return err
	}

	return d.SwitchQcow2Snapshots([]instance.Qcow2SnapshotSwitch{sw})
}

// TestIssue608LeftMerge checks what a merge that an earlier snapshot deletion gave up on does to the next deletion and the next snapshot.
func TestIssue608LeftMerge(t *testing.T) {
	const newestRefusal = "as the deletion of the newest snapshot is unfinished, retry that one first"

	lefts := []struct {
		name      string
		index     int  // The snapshot whose deletion failed.
		completed bool // The guest is on that snapshot's layer.
		merged    bool // Nothing is left to merge.
		leave     func(model *bug107Monitor, nodes []string)
	}{
		{name: "newest-ready", index: 2, leave: func(model *bug107Monitor, nodes []string) {
			model.jobs[nodes[3]] = &bug107Job{top: nodes[3], base: nodes[2], status: "ready", ready: true}
		}},
		{name: "newest-running", index: 2, leave: func(model *bug107Monitor, nodes []string) {
			model.jobs[nodes[3]] = &bug107Job{top: nodes[3], base: nodes[2], status: "running"}
		}},
		{name: "newest-cancelled", index: 2, leave: func(model *bug107Monitor, nodes []string) {
			model.jobs[nodes[3]] = &bug107Job{top: nodes[3], base: nodes[2], status: "concluded", err: "Operation canceled"}
		}},
		{name: "older-done", index: 0, merged: true, leave: func(model *bug107Monitor, nodes []string) {
			job := &bug107Job{top: nodes[1], base: nodes[0], status: "concluded"}
			model.finish(job)
			model.jobs[nodes[3]] = job
		}},
		{name: "newest-completed", index: 2, completed: true, merged: true, leave: func(model *bug107Monitor, nodes []string) {
			job := &bug107Job{top: nodes[3], base: nodes[2], status: "concluded"}
			model.commitWrites(nodes[3], nodes[2])
			model.finish(job)
			model.jobs[nodes[3]] = job
		}},
		{name: "newest-completing", index: 2, completed: true, merged: true, leave: func(model *bug107Monitor, nodes []string) {
			model.commitWrites(nodes[3], nodes[2])
			model.jobs[nodes[3]] = &bug107Job{top: nodes[3], base: nodes[2], status: "ready", ready: true, completing: true}
		}},
		{name: "newest-completed-no-job", index: 2, completed: true, merged: true, leave: func(model *bug107Monitor, nodes []string) {
			model.commitWrites(nodes[3], nodes[2])
			model.finish(&bug107Job{top: nodes[3], base: nodes[2]})
		}},
	}

	for _, left := range lefts {
		for _, next := range []string{"retry", "other", "create", "batch"} {
			t.Run(left.name+"/"+next, func(t *testing.T) {
				bug107FakeQemuImg(t)
				d, model, nodes := issue596Disk(t)
				model.mu.Lock()
				model.normalize()
				model.write("dev-root", 1)

				// The failed deletion copied the backup's bitmap, and only the guest's layer goes on recording.
				issue61Bitmap(model.nodes[nodes[2]], "backup", 65536, true, true, 1)
				issue61Bitmap(model.nodes[nodes[3]], "backup", 65536, true, true, 1)
				left.leave(model, nodes)
				if left.completed {
					issue61Bitmap(model.nodes[nodes[2]], "backup", 65536, true, true, 1, 9)
				}

				model.mu.Unlock()

				index := left.index
				if next == "other" {
					index = 2 - left.index
				}

				backingFile := fmt.Sprintf("/dev/vg/snap%d", index+1)
				if index == 2 {
					backingFile = ""
				}

				var err error
				switch next {
				case "create", "batch":
					err = issue608Create(t, d, next == "batch")
				default:
					err = d.DeleteQcow2Snapshot("root", index, backingFile, nil)
				}

				model.mu.Lock()
				defer model.mu.Unlock()

				// The outdated top must neither get merged again nor get a layer on top of it.
				if left.completed && next != "retry" {
					require.ErrorContains(t, err, newestRefusal)
					require.Equal(t, nodes[2], model.devices["dev-root"])
					require.Empty(t, slices.DeleteFunc(issue596Changes(model), func(command string) bool { return command == "block-job-cancel" || command == "job-dismiss" }))
					return
				}

				require.NoError(t, err)
				require.NotContains(t, model.jobs, nodes[3])
				model.write("dev-root", 2)
				require.True(t, issue608Holds(model, 2))

				commits := bug107Commands(model.commands, "block-commit")
				switch next {
				case "retry", "other":
					require.NotContains(t, model.nodes, nodes[index+1], "The replaced layer must not stay open")
					if next == "retry" && left.merged {
						require.Empty(t, commits, "The layer was merged already")
					} else {
						require.Len(t, commits, 1)
					}

				default:
					require.Empty(t, commits)
					require.Equal(t, qcow2OverlayName(d.blockNodeName("root"), 2), model.devices["dev-root"])
					require.Equal(t, nodes[3], model.nodes[model.devices["dev-root"]].backing)
				}

				require.True(t, issue608Holds(model, 1), "The guest's write is lost")
				if left.completed {
					require.Contains(t, issue61Blocks(model.nodes[nodes[2]].bitmaps["backup"]), 9, "The outdated top's bitmap must not replace the one that kept recording")
				}
			})
		}
	}
}

// TestIssue608UnexpectedLayer checks that a deletion is refused when the guest is on a layer no merge of the top can have moved it to.
func TestIssue608UnexpectedLayer(t *testing.T) {
	for _, index := range []int{0, 2} {
		d, model, nodes := issue596Disk(t)
		model.mu.Lock()
		model.devices["dev-root"] = nodes[0]
		model.mu.Unlock()

		err := d.DeleteQcow2Snapshot("root", index, "/dev/vg/snap1", nil)
		require.ErrorContains(t, err, "as the deletion of the newest snapshot is unfinished")

		model.mu.Lock()
		require.Empty(t, issue596Changes(model))
		model.mu.Unlock()
	}
}

// TestIssue608QueryFailure checks that nothing changes while QEMU doesn't tell about its block jobs or the guest's disk.
func TestIssue608QueryFailure(t *testing.T) {
	for _, command := range []string{"query-block-jobs", "query-block"} {
		t.Run(command, func(t *testing.T) {
			bug107FakeQemuImg(t)
			d, model, _ := issue596Disk(t)
			monitor, err := d.qmpConnect()
			require.NoError(t, err)

			model.mu.Lock()
			model.fail[command] = errors.New("Injected query failure")
			model.mu.Unlock()

			require.ErrorContains(t, d.DeleteQcow2Snapshot("root", 2, "", nil), "Injected query failure")
			require.ErrorContains(t, d.DeleteQcow2Snapshot("root", 0, "/dev/vg/snap1", nil), "Injected query failure")
			require.ErrorContains(t, issue608Create(t, d, false), "Injected query failure")
			require.ErrorContains(t, issue608Create(t, d, true), "Injected query failure")

			if command == "query-block-jobs" {
				err = d.startStateTransfer(monitor, 0, 0, func() error { return errors.New("Must not start") })
				require.ErrorContains(t, err, "Injected query failure")
			}

			model.mu.Lock()
			defer model.mu.Unlock()
			require.Empty(t, issue596Changes(model))
		})
	}
}

// TestIssue608OwnMerge checks that a deletion whose merge fails for Incus doesn't leave it to QEMU, and finishes when it completed.
func TestIssue608OwnMerge(t *testing.T) {
	failure := errors.New("Injected timeout")
	tests := []struct {
		name      string
		command   string // QEMU runs it, but Incus gets an error.
		newest    bool
		busyGuest bool // The merge completes after the command returned.
		completes bool
	}{
		{name: "newest-started", command: "block-commit", newest: true},
		{name: "newest-completed", command: "job-complete", newest: true, completes: true},
		{name: "newest-completing", command: "job-complete", newest: true, busyGuest: true, completes: true},
		{name: "older-started", command: "block-commit"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			d, model, nodes := issue596Disk(t)
			index, backingFile := 0, "/dev/vg/snap1"
			if tt.newest {
				index, backingFile = 2, ""
			}

			model.mu.Lock()
			model.normalize()
			issue61Bitmap(model.nodes[nodes[3]], "backup", 65536, true, true, 5)
			model.write("dev-root", 1)
			model.lost = map[string]error{tt.command: failure}
			model.busyGuest = tt.busyGuest
			model.mu.Unlock()

			err := d.DeleteQcow2Snapshot("root", index, backingFile, nil)

			model.mu.Lock()
			require.Empty(t, model.jobs, "QEMU must not go on with the merge")
			if tt.completes {
				require.NoError(t, err, "The outdated top would get its name back")
				require.Equal(t, nodes[2], model.devices["dev-root"])
				require.NotContains(t, model.nodes, nodes[3])
				require.Contains(t, issue61Blocks(model.nodes[nodes[2]].bitmaps["backup"]), 5, "The bitmap moved with the guest")
				require.True(t, issue608Holds(model, 1))
				model.mu.Unlock()
				return
			}

			require.ErrorContains(t, err, failure.Error())
			require.Equal(t, nodes[3], model.devices["dev-root"])
			require.Contains(t, model.nodes, nodes[index+1], "The replaced layer goes back under its name")
			require.Contains(t, model.nodes[nodes[3]].bitmaps, "backup")
			require.NotContains(t, model.nodes[nodes[2]].bitmaps, "backup", "Only the guest's layer keeps the bitmap")
			model.lost = nil
			model.mu.Unlock()

			require.NoError(t, d.DeleteQcow2Snapshot("root", index, backingFile, nil))

			model.mu.Lock()
			defer model.mu.Unlock()
			require.True(t, issue608Holds(model, 1))
			require.NotContains(t, model.nodes, nodes[index+1])
		})
	}
}

// TestIssue608StateTransfer checks that the instance's state only goes out when no layer of a disk is being merged, as QEMU may crash then.
func TestIssue608StateTransfer(t *testing.T) {
	tests := []struct {
		name    string
		job     *bug107Job
		refused bool
	}{
		{name: "none"},
		{name: "mirror", job: &bug107Job{status: "ready", ready: true}},
		{name: "backup", job: &bug107Job{top: "overlay", status: "running", backup: true}},
		{name: "merge-done", job: &bug107Job{top: "overlay", base: "base", status: "concluded"}},
		{name: "merge-running", job: &bug107Job{top: "overlay", base: "base", status: "running"}, refused: true},
		{name: "merge-ready", job: &bug107Job{top: "overlay", base: "base", status: "ready", ready: true}, refused: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			d, model, _ := issue596Disk(t)
			monitor, err := d.qmpConnect()
			require.NoError(t, err)
			if tt.job != nil {
				model.mu.Lock()
				model.jobs["overlay"] = tt.job
				model.mu.Unlock()
			}

			started := false
			err = d.startStateTransfer(monitor, 0, 0, func() error {
				started = true
				return nil
			})

			require.Equal(t, !tt.refused, started)
			if tt.refused {
				require.EqualError(t, err, "The instance's state can't be transferred while a deleted snapshot is being merged, retry once its deletion is done")
			} else {
				require.NoError(t, err)
			}

			model.mu.Lock()
			defer model.mu.Unlock()
			require.Empty(t, issue596Changes(model), "The merge isn't ours to end")
		})
	}
}

// TestIssue608NothingLeft checks that without a left merge nothing gets refused or cancelled, whatever else is on the disk.
func TestIssue608NothingLeft(t *testing.T) {
	tests := []struct {
		name    string
		prepare func(d *qemu, model *bug107Monitor, nodes []string)
	}{
		{name: "plain", prepare: func(*qemu, *bug107Monitor, []string) {}},
		{name: "detached", prepare: func(_ *qemu, model *bug107Monitor, _ []string) { model.devices = map[string]string{} }},
		{name: "other-disk-busy", prepare: func(d *qemu, model *bug107Monitor, _ []string) {
			other := d.blockNodeName("data")
			d.expandedDevices["data"] = deviceConfig.Device{"type": "disk", "path": "/data", "pool": "test"}
			model.addDisk(other, "host_device")
			model.devices["dev-data"] = other
			model.jobs[other] = &bug107Job{top: other, base: "data-base", status: "running"}
		}},
		{name: "export-filter", prepare: func(d *qemu, model *bug107Monitor, nodes []string) {
			overlay := ephemeralSnapshotName(d.blockNodeName("root"))
			filter := ephemeralSnapshotFilterName(overlay)
			model.addDisk(overlay, "file")
			model.jobs[overlay] = &bug107Job{top: overlay, base: nodes[3], status: "running", backup: true, filter: filter}
			model.devices["dev-root"] = filter
		}},
		{name: "migration-snapshot", prepare: func(d *qemu, model *bug107Monitor, nodes []string) {
			overlay := ephemeralSnapshotName(d.blockNodeName("root"))
			model.addDisk(overlay, "file").backing = nodes[3]
			model.jobs[overlay] = &bug107Job{status: "ready", ready: true}
			model.devices["dev-root"] = overlay
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			bug107FakeQemuImg(t)
			d, model, nodes := issue596Disk(t)
			model.mu.Lock()
			tt.prepare(d, model, nodes)
			jobs := len(model.jobs)
			model.mu.Unlock()

			// Deleting snapshots first checks the disk as an ordinary deletion leaves it.
			require.NoError(t, d.DeleteQcow2Snapshot("root", 0, "/dev/vg/snap1", nil))
			require.NoError(t, d.DeleteQcow2Snapshot("root", 1, "", nil))
			require.NoError(t, issue608Create(t, d, false))
			require.NoError(t, issue608Create(t, d, true))

			model.mu.Lock()
			defer model.mu.Unlock()
			require.Len(t, model.jobs, jobs)
			require.Empty(t, bug107Commands(model.commands, "block-job-cancel"))
		})
	}
}

// TestIssue608OtherDisk checks that the merge of another disk, whose name looks like a layer of this one, is left alone.
func TestIssue608OtherDisk(t *testing.T) {
	d, model := newBug107Fixture(t)
	d.expandedDevices["root_overlay0"] = deviceConfig.Device{"type": "disk", "path": "/other", "pool": "test"}
	root, other := d.blockNodeName("root"), d.blockNodeName("root_overlay0")

	model.mu.Lock()
	model.addDisk(root, "host_device")
	model.addDisk(other, "host_device")
	model.devices = map[string]string{"dev-root": root, "dev-other": other}
	model.jobs[other] = &bug107Job{top: other, base: "other-base", status: "running"}
	model.mu.Unlock()

	path := filepath.Join(t.TempDir(), "overlay.qcow2")
	require.NoError(t, os.WriteFile(path, nil, 0o600))
	bug107FakeQemuImg(t)
	_ = d.CreateQcow2Snapshot(path, "root", "new", "/dev/vg/new", false)

	model.mu.Lock()
	defer model.mu.Unlock()
	require.Empty(t, bug107Commands(model.commands, "block-job-cancel"))
	require.Equal(t, "running", model.jobs[other].status)
}
