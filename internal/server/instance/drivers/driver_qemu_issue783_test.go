package drivers

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/instance/operationlock"
	"github.com/lxc/incus/v7/shared/logger"
	"github.com/lxc/incus/v7/shared/util"
)

const (
	// issue783Resumed is the warning of a guest that the takeover resumed.
	issue783Resumed = "Resuming instance left paused by an interrupted snapshot with memory"

	// issue783Unowned is the warning of a guest left in postmigrate because no snapshot of this QEMU owns it.
	issue783Unowned = "Leaving instance paused because snapshot ownership could not be established: stop and start the instance unless a migration target runs it"

	// issue783Refused is the refusal of a snapshot without memory of a guest whose memory went out.
	issue783Refused = "The instance's memory was handed over or saved by an interrupted operation: stop and start it first"
)

// issue783Log records warnings and holds the clock resync until the test lets it end without a database.
type issue783Log struct {
	logger.Logger

	mu       sync.Mutex
	warnings []string
	stop     func()
	release  chan struct{}
	released sync.Once
	resynced chan struct{}
	once     sync.Once
}

// Warn records every warning.
func (l *issue783Log) Warn(message string, _ ...logger.Ctx) {
	l.mu.Lock()
	defer l.mu.Unlock()

	l.warnings = append(l.warnings, message)
}

// Debug ends the monitor once the test released the resync, so its retry can't reconnect and load the instance.
func (l *issue783Log) Debug(message string, _ ...logger.Ctx) {
	if message != issue163ResyncMessage {
		return
	}

	l.once.Do(func() {
		select {
		case <-l.release:
		case <-time.After(5 * time.Second):
		}

		l.stop()
		close(l.resynced)
	})
}

// end lets a held resync finish.
func (l *issue783Log) end() {
	l.released.Do(func() { close(l.release) })
}

// logged returns the warnings recorded so far.
func (l *issue783Log) logged() []string {
	l.mu.Lock()
	defer l.mu.Unlock()

	return slices.Clone(l.warnings)
}

// issue783VM returns a VM on the fake monitor whose QEMU process has a real pid, and its pid.
func issue783VM(t *testing.T, retained bool) (*qemu, *bug107Monitor, *issue783Log, int) {
	t.Helper()

	d, model := newIssue63Fixture(t, retained)
	pid := issue783PID(t, d)
	monitor, err := d.qmpConnect()
	require.NoError(t, err)
	logs := &issue783Log{Logger: d.logger, release: make(chan struct{}), resynced: make(chan struct{})}
	logs.stop = func() {
		// With the socket gone, the resync's reconnect fails once the cached monitor is dropped.
		_ = os.Remove(d.monitorPath())
		monitor.Disconnect()
	}

	d.logger = logs
	t.Cleanup(logs.end)
	return d, model, logs, pid
}

// issue783PID gives the VM a child process that passes for its QEMU and returns its pid.
func issue783PID(t *testing.T, d *qemu) int {
	t.Helper()

	// The pid check wants "qemu-system" and the instance's UUID argument on the process's command line.
	if d.localConfig["volatile.uuid"] == "" {
		// A snapshot record validates the copied config, so this must be a real UUID.
		d.localConfig["volatile.uuid"] = "00000000-0000-4000-8000-000000000783"
	}

	cmd := exec.Command("sh", "-c", "read unused", "qemu-system-x86_64", "-uuid", d.localConfig["volatile.uuid"])
	input, err := cmd.StdinPipe()
	require.NoError(t, err)
	require.NoError(t, cmd.Start())
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		_ = input.Close()
		_ = cmd.Wait()
	})

	require.NoError(t, os.WriteFile(d.pidFilePath(), []byte(strconv.Itoa(cmd.Process.Pid)), 0o600))
	require.Eventually(t, func() bool {
		pid, _ := d.pid()
		return pid == cmd.Process.Pid
	}, 5*time.Second, time.Millisecond)

	return cmd.Process.Pid
}

// issue783Marker is the marker file of the VM's snapshot state save.
func issue783Marker(d *qemu) string {
	return filepath.Join(d.RunPath(), "snapshot-state-save")
}

// issue783Commands returns the names of the commands of interest, in order.
func issue783Commands(model *bug107Monitor, names ...string) []string {
	found := []string{}
	for _, command := range issue63Commands(model) {
		if slices.Contains(names, command.Execute) {
			found = append(found, command.Execute)
		}
	}

	return found
}

// TestIssue783Takeover checks that a daemon taking over a VM resumes only a guest that its own QEMU's snapshot with memory left paused.
func TestIssue783Takeover(t *testing.T) {
	for _, tc := range []struct {
		name     string
		retained bool
		status   string // postmigrate is a completed state save.
		marker   string // %d is the QEMU pid, "" none.
		stateful bool
		commands []string // The resume commands QEMU must get.
		warning  string   // The takeover's warning, "" none.
	}{
		{name: "running-guest", status: "postmigrate", marker: "running %d", commands: []string{"cont"}, warning: issue783Resumed},
		{name: "paused-guest", status: "postmigrate", marker: "paused %d", commands: []string{"cont", "stop"}, warning: issue783Resumed},
		{name: "live-migration-source", status: "postmigrate", warning: issue783Unowned},
		{name: "foreign-pid", status: "postmigrate", marker: "running 1%d", warning: issue783Unowned},
		{name: "malformed", status: "postmigrate", marker: "running %d x", warning: issue783Unowned},
		{name: "unknown-run-state", status: "postmigrate", marker: "suspended %d", warning: issue783Unowned},
		{name: "stateful-stop", status: "postmigrate", marker: "running %d", stateful: true, warning: issue783Unowned},
		{name: "save-failed", status: "running", marker: "running %d"},
		{name: "admin-paused", status: "paused", marker: "paused %d"},
		{name: "retained-overlays", retained: true, status: "postmigrate", marker: "running %d"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d, model, logs, pid := issue783VM(t, tc.retained)
			d.expandedDevices["root"] = deviceConfig.Device{"type": "disk", "path": "/data"}
			d.stateful = tc.stateful
			var recovery *issue503Recovery
			if tc.retained {
				// The retained branch recovers the overlays in the background, this observes its end.
				recovery = issue503Observe(t, d, model)
			}

			require.NoError(t, os.WriteFile(d.StatePath(), []byte("state"), 0o600))
			if tc.marker != "" {
				require.NoError(t, os.WriteFile(issue783Marker(d), fmt.Appendf(nil, tc.marker, pid), 0o600))
			}

			model.mu.Lock()
			if tc.status == "postmigrate" {
				model.migration = "completed"
				model.stateSaved()
			} else {
				model.status = tc.status
			}

			model.mu.Unlock()
			d.RegisterDevices()
			logs.end()
			if slices.Equal(tc.commands, []string{"cont"}) {
				select {
				case <-logs.resynced:
				case <-time.After(5 * time.Second):
					t.Error("The guest clock wasn't resynced after the resume")
				}
			}

			if tc.retained {
				// The overlay recovery refuses a guest in postmigrate, and nothing of ours runs there.
				require.Error(t, recovery.wait(t))
				require.Empty(t, issue783Commands(model, "cont", "stop"))
				require.True(t, util.PathExists(issue783Marker(d)), "The retained branch must not run the takeover")
				return
			}

			commands := issue783Commands(model, "cont", "stop")

			require.Equal(t, append([]string{}, tc.commands...), commands)
			require.False(t, util.PathExists(issue783Marker(d)), "The marker must be used once")
			require.Equal(t, len(tc.commands) > 0, !util.PathExists(d.StatePath()), "Only a resume removes the state file")
			warnings := slices.DeleteFunc(logs.logged(), func(w string) bool { return w != issue783Resumed && w != issue783Unowned })
			if tc.warning == "" {
				require.Empty(t, warnings)
			} else {
				require.Equal(t, []string{tc.warning}, warnings)
			}
		})
	}
}

// TestIssue783SnapshotMarker checks that a snapshot with memory marks its accepted save with the guest's run state and QEMU pid, and removes the mark.
func TestIssue783SnapshotMarker(t *testing.T) {
	for _, tc := range []struct {
		name       string
		status     string
		refused    bool
		obstructed bool // The mark can't be moved aside.
	}{
		{name: "running", status: "running"},
		{name: "paused", status: "paused"},
		{name: "refused", status: "running", refused: true},
		{name: "obstructed", status: "running", obstructed: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d, model, logs, pid := issue783VM(t, false)
			d.dbType = instancetype.VM
			require.NoError(t, os.MkdirAll(d.Path(), 0o700))
			d.expandedConfig["migration.stateful"] = "true"
			d.localConfig["volatile.vm.definition"] = "pc"
			marker := issue783Marker(d)
			atMigrate := "unread"
			atWait := "unread"
			atCont := "unread"
			read := func() string {
				content, err := os.ReadFile(marker)
				if err != nil {
					return "none"
				}

				return string(content)
			}

			model.mu.Lock()
			model.status = tc.status
			if tc.refused {
				model.fail["migrate"] = errors.New("There's a migration process in progress")
			}

			model.beforeReply = func(command bug107Command) bool {
				model.mu.Lock()
				defer model.mu.Unlock()

				switch command.Execute {
				case "migrate":
					atMigrate = read()
					if !tc.refused {
						model.migration = "completed"
						model.stateSaved()
					}

				case "query-migrate":
					if atMigrate != "unread" && atWait == "unread" {
						atWait = read()
					}

				case "cont":
					// snapshotCommon failed, so the mark stays aside, where no takeover resumes the guest.
					content, _ := os.ReadFile(marker + ".storage")
					atCont = read() + "|" + string(content)
				}

				return true
			}

			model.mu.Unlock()
			if tc.obstructed {
				require.NoError(t, os.Mkdir(marker+".storage", 0o700))
			}

			// The move refuses snapshot changes, so snapshotCommon fails right after the state save.
			_, err := operationlock.CreateMove(d.Project().Name, d.Name(), nil)
			require.NoError(t, err)
			err = d.Snapshot("s1", time.Time{}, true)
			logs.end()
			if tc.status == "running" && !tc.refused {
				select {
				case <-logs.resynced:
				case <-time.After(5 * time.Second):
					t.Error("The guest clock wasn't resynced after the resume")
				}
			}

			model.mu.Lock()
			seenAtMigrate, seenAtWait, seenAtCont := atMigrate, atWait, atCont
			model.mu.Unlock()
			require.Equal(t, "none", seenAtMigrate, "The marker must wait until QEMU accepted the save")
			if tc.refused {
				require.ErrorContains(t, err, "Failed initializing state save")
				require.Equal(t, "unread", seenAtWait)
				require.Equal(t, "unread", seenAtCont)
			} else if tc.obstructed {
				// The disks must not switch while the mark could authorize a resume, but the guest is resumed.
				require.ErrorContains(t, err, "rename")
				require.NotErrorIs(t, err, operationlock.ErrSnapshotsLocked)
				require.Equal(t, fmt.Sprintf("%s %d|", tc.status, pid), seenAtCont)
			} else {
				require.ErrorIs(t, err, operationlock.ErrSnapshotsLocked)
				require.Equal(t, fmt.Sprintf("%s %d", tc.status, pid), seenAtWait)
				require.Equal(t, fmt.Sprintf("none|%s %d", tc.status, pid), seenAtCont)
			}

			require.False(t, util.PathExists(marker), "The snapshot must remove its marker")
			require.False(t, util.PathExists(marker+".storage"), "The snapshot must remove its marker")
		})
	}
}

// TestIssue783SnapshotRefused checks that a snapshot without memory is refused for a guest whose memory went out, before any block command.
func TestIssue783SnapshotRefused(t *testing.T) {
	for _, tc := range []struct {
		name   string
		failed bool // The second status query fails.
		want   string
	}{
		{name: "postmigrate", want: issue783Refused},
		{name: "status-unknown", failed: true, want: "Failed getting instance status before snapshot"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d, model, logs, _ := issue783VM(t, false)
			d.dbType = instancetype.VM
			model.mu.Lock()
			model.migration = "completed"
			model.stateSaved()
			if tc.failed {
				// The first query is the running check, its reply is computed before this hook arms the failure.
				model.beforeReply = func(command bug107Command) bool {
					if command.Execute == "query-status" {
						model.mu.Lock()
						model.fail["query-status"] = errors.New("Issue 783 injected status failure")
						model.mu.Unlock()
					}

					return true
				}
			}

			model.mu.Unlock()
			_, err := operationlock.CreateMove(d.Project().Name, d.Name(), nil)
			require.NoError(t, err)
			err = d.Snapshot("s1", time.Time{}, false)
			logs.end()
			require.Error(t, err)
			require.True(t, strings.Contains(err.Error(), tc.want), "got %v", err)
			require.Empty(t, issue783Commands(model, "blockdev-add", "blockdev-snapshot", "transaction", "change-backing-file"))
			model.mu.Lock()
			aborted := model.aborted
			model.mu.Unlock()
			require.False(t, aborted)
		})
	}
}

// TestIssue783MarkerAsideWhileDisksSwitch checks that a completed snapshot with memory keeps its mark aside while its disks switch, and puts it back before the resume.
func TestIssue783MarkerAsideWhileDisksSwitch(t *testing.T) {
	config := map[string]string{"limits.memory": "64MiB", "migration.stateful": "true", "volatile.vm.definition": "pc"}
	inst, c, model := issue585Instance(t, "qemu", "issue783-aside", true, config)
	require.NoError(t, os.MkdirAll(inst.Path(), 0o700))
	d, ok := inst.(*qemu)
	require.True(t, ok)
	pid := issue783PID(t, d)
	marker := issue783Marker(d)
	want := fmt.Sprintf("running %d", pid)
	read := func(path string) string {
		content, err := os.ReadFile(path)
		if err != nil {
			return "none"
		}

		return string(content)
	}

	// A mark left aside by an earlier interruption must never come back through another snapshot.
	require.NoError(t, os.WriteFile(marker+".storage", []byte(want), 0o600))
	require.NoError(t, inst.Snapshot("plain", time.Time{}, false))
	require.False(t, util.PathExists(marker), "A snapshot without memory brought a mark back")

	// The backup file is written last inside snapshotCommon, after the disks switched.
	atSwitch := "unread"
	base, err := d.getStoragePool()
	require.NoError(t, err)
	c.storagePool = &issue585Pool{Pool: base, onDelete: func(string) {}, onBackupFile: func() error {
		if atSwitch == "unread" {
			atSwitch = read(marker) + "|" + read(marker+".storage")
		}

		return nil
	}}

	logs := issue585StateSave(t, inst, model)
	atCont := "unread"
	model.mu.Lock()
	model.status = "running"
	model.beforeReply = func(command bug107Command) bool {
		model.mu.Lock()
		defer model.mu.Unlock()

		switch command.Execute {
		case "migrate":
			model.migration = "completed"
			model.stateSaved()
		case "cont":
			atCont = read(marker) + "|" + read(marker+".storage")
		}

		return true
	}

	model.mu.Unlock()
	require.NoError(t, inst.Snapshot("snap0", time.Time{}, true))
	select {
	case <-logs.resynced:
	case <-time.After(time.Minute):
		require.Fail(t, "The guest clock wasn't resynced")
	}

	model.mu.Lock()
	seenAtCont := atCont
	model.mu.Unlock()
	require.Equal(t, "none|"+want, atSwitch, "A takeover must not resume the guest while its disks switch")
	require.Equal(t, want+"|none", seenAtCont, "The mark must be back once the snapshot is complete")
	require.False(t, util.PathExists(marker))
	require.False(t, util.PathExists(marker+".storage"))
	_, err = instance.LoadByProjectAndName(c.state, c.project.Name, c.name+"/snap0")
	require.NoError(t, err)
}
