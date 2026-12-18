package drivers

import (
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/lxc/incus/v7/internal/server/instance/drivers/qmp"
)

// issue566Wait bounds every wait of the tests, generously as the build host may be loaded.
const issue566Wait = time.Minute

// QEMU's refusals while the guest has a 9p share mounted.
const (
	issue566AgentRefusal  = "Migration is disabled when VirtFS export path '/opt/incus/agent/' is mounted in the guest using mount_tag 'agent'"
	issue566ConfigRefusal = "Migration is disabled when VirtFS export path '/run/incus/v/config.mount' is mounted in the guest using mount_tag 'config'"
	issue566UserRefusal   = "Migration is disabled when VirtFS export path '/srv/data' is mounted in the guest using mount_tag 'incus_data'"
)

// issue566Refuse forgets the recorded commands, refuses refusals migrates (-1: all), pauses after pauseAfter status queries.
func issue566Refuse(model *bug107Monitor, refusal string, refusals int, pauseAfter int) {
	model.mu.Lock()
	defer model.mu.Unlock()

	model.commands = nil
	model.status = "running"
	if refusals != 0 {
		model.fail["migrate"] = errors.New(refusal)
	}

	migrates := 0
	statuses := 0
	model.beforeReply = func(command bug107Command) bool {
		model.mu.Lock()
		defer model.mu.Unlock()

		switch command.Execute {
		case "migrate":
			migrates++
			if migrates == refusals {
				delete(model.fail, "migrate")
			}

		case "query-status":
			statuses++
			if statuses == pauseAfter {
				model.status = "paused"
			}
		}

		return true
	}
}

// issue566Run runs fn, failing the test if it doesn't return in time.
func issue566Run(t *testing.T, monitor *qmp.Monitor, fn func() error) error {
	t.Helper()

	done := make(chan error, 1)
	go func() { done <- fn() }()

	select {
	case err := <-done:
		return err
	case <-time.After(issue566Wait):
		// The monitor disconnect fails every later command, ending any wait.
		monitor.Disconnect()
		t.Fatalf("Didn't return within %s", issue566Wait)
		return nil
	}
}

// TestIssue566StateTransferStart checks the wait for a briefly mounted agent share, and that other refusals fail at once.
func TestIssue566StateTransferStart(t *testing.T) {
	cases := []struct {
		name       string
		refusal    string
		refusals   int    // Refused migrate commands before one is accepted, -1 for all of them.
		status     string // Run state of the guest.
		pauseAfter int    // Pause the guest once it answered this many run state queries.
		wantErr    string // Expected refusal, empty for success.
		migrates   int
		statuses   int
	}{
		{name: "agent_then_free", refusal: issue566AgentRefusal, refusals: 2, status: "running", migrates: 3, statuses: 3},
		{name: "config_then_free", refusal: issue566ConfigRefusal, refusals: 1, status: "running", migrates: 2, statuses: 2},
		{name: "normal_success", status: "running", migrates: 1},
		{name: "other_error", refusal: "Some other failure", refusals: -1, status: "running", wantErr: "Some other failure", migrates: 1},
		{name: "user_tag", refusal: issue566UserRefusal, refusals: -1, status: "running", wantErr: issue566UserRefusal, migrates: 1},
		{name: "paused_guest", refusal: issue566AgentRefusal, refusals: -1, status: "paused", wantErr: issue566AgentRefusal, migrates: 1, statuses: 1},
		{name: "pauses_during_wait", refusal: issue566AgentRefusal, refusals: -1, status: "running", pauseAfter: 1, wantErr: issue566AgentRefusal, migrates: 1, statuses: 2},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			d, model := newIssue63Fixture(t, false)

			monitor, err := d.qmpConnect()
			if err != nil {
				t.Fatal(err)
			}

			issue566Refuse(model, tc.refusal, tc.refusals, tc.pauseAfter)
			model.mu.Lock()
			model.status = tc.status
			model.mu.Unlock()

			pipeRead, pipeWrite, err := os.Pipe()
			if err != nil {
				t.Fatal(err)
			}

			defer func() {
				_ = pipeRead.Close()
				_ = pipeWrite.Close()
			}()

			err = issue566Run(t, monitor, func() error { return d.saveStateHandle(monitor, pipeWrite, false) })
			if tc.wantErr == "" && err != nil {
				t.Errorf("Expected the state transfer to start, got %v", err)
			}

			if tc.wantErr != "" && (err == nil || err.Error() != "GenericError: "+tc.wantErr) {
				t.Errorf("Expected QEMU's refusal %q unchanged, got %v", tc.wantErr, err)
			}

			if issue63Count(model, "migrate") != tc.migrates {
				t.Errorf("Expected %d migrate commands, got %d", tc.migrates, issue63Count(model, "migrate"))
			}

			// The migration file is handed over once, every attempt uses it.
			if issue63Count(model, "getfd") != 1 {
				t.Errorf("Expected one getfd, got %d", issue63Count(model, "getfd"))
			}

			if issue63Count(model, "query-status") != tc.statuses {
				t.Errorf("Expected %d run state queries, got %d", tc.statuses, issue63Count(model, "query-status"))
			}

			// Nothing may query the migration on its own.
			if issue63Count(model, "query-migrate") != 0 {
				t.Error("Unexpected query-migrate")
			}
		})
	}
}

// TestIssue566MultifdStart checks that a state transfer over parallel channels waits for the agent share too.
func TestIssue566MultifdStart(t *testing.T) {
	if os.Geteuid() != 0 {
		t.Skip("The sockets directory needs root")
	}

	t.Run("agent_then_free", func(t *testing.T) {
		d, model := newIssue63Fixture(t, false)
		_ = issue40Peer(t, d)

		monitor, err := d.qmpConnect()
		if err != nil {
			t.Fatal(err)
		}

		issue566Refuse(model, issue566AgentRefusal, 1, 0)

		conns := []io.ReadWriteCloser{}
		ends := []net.Conn{}
		for range 2 {
			local, remote := net.Pipe()
			conns = append(conns, local)
			ends = append(ends, local, remote)
		}

		defer func() {
			for _, end := range ends {
				_ = end.Close()
			}
		}()

		var cleanup func()
		err = issue566Run(t, monitor, func() error {
			var err error
			cleanup, err = d.saveStateMultifd(monitor, conns)
			return err
		})
		if err != nil {
			t.Fatalf("Expected the state transfer to start, got %v", err)
		}

		if issue63Count(model, "migrate") != 2 || issue63Count(model, "query-status") != 2 || issue63Count(model, "query-migrate") != 0 {
			t.Errorf("Expected 2 migrate commands, 2 run state queries and no query-migrate, got %d, %d and %d", issue63Count(model, "migrate"), issue63Count(model, "query-status"), issue63Count(model, "query-migrate"))
		}

		// The socket QEMU connects to stays across the attempts, until the cleanup.
		sockPath := filepath.Join(d.socketsPath(), "migration.sock")
		_, err = os.Stat(sockPath)
		if err != nil {
			t.Errorf("Expected the migration socket to be there, got %v", err)
		}

		cleanup()
		_, err = os.Stat(sockPath)
		if !errors.Is(err, os.ErrNotExist) {
			t.Errorf("Expected the cleanup to remove the migration socket, got %v", err)
		}
	})
}
