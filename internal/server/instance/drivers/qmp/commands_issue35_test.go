//go:build linux

package qmp

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"path/filepath"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// issue35Timeout bounds every wait of the fake QMP server and of the monitor calls.
const issue35Timeout = 10 * time.Second

// issue35Command is a QMP command as the fake server reads it.
type issue35Command struct {
	Execute   string          `json:"execute"`
	Arguments json.RawMessage `json:"arguments"`
	ID        json.RawMessage `json:"id"`
}

// issue35Job is a block job with the lifecycle QEMU 11.1.3 showed.
type issue35Job struct {
	status      string
	err         string
	autoDismiss bool
}

// issue35Server is a fake QMP server for mirror and commit jobs that keeps or drops concluded jobs as QEMU does.
type issue35Server struct {
	mu         sync.Mutex
	jobs       map[string]*issue35Job
	finalError string         // The error a cancelled mirror's final step ends with.
	mirror     map[string]any // The arguments of the last blockdev-mirror.
	ringbuf    bool
}

// conclude ends a job, dropping it unless it was started with auto-dismiss false; called with the lock held.
func (s *issue35Server) conclude(id string, err string) {
	job := s.jobs[id]
	job.status = "concluded"
	job.err = err
	if job.autoDismiss {
		delete(s.jobs, id)
	}
}

// reply answers one command; called with the lock held.
func (s *issue35Server) reply(command issue35Command) (any, map[string]string) {
	var args struct {
		Device      string `json:"device"`
		ID          string `json:"id"`
		JobID       string `json:"job-id"`
		AutoDismiss *bool  `json:"auto-dismiss"`
	}

	if len(command.Arguments) > 0 {
		err := json.Unmarshal(command.Arguments, &args)
		if err != nil {
			return nil, map[string]string{"class": "GenericError", "desc": err.Error()}
		}
	}

	switch command.Execute {
	case "qmp_capabilities":
		return map[string]any{}, nil
	case "ringbuf-read":
		s.ringbuf = true
		return "", nil
	case "blockdev-mirror", "block-commit":
		_, exists := s.jobs[args.JobID]
		if exists {
			return nil, map[string]string{"class": "GenericError", "desc": fmt.Sprintf("Job ID '%s' already in use", args.JobID)}
		}

		if command.Execute == "blockdev-mirror" {
			s.mirror = map[string]any{}
			err := json.Unmarshal(command.Arguments, &s.mirror)
			if err != nil {
				return nil, map[string]string{"class": "GenericError", "desc": err.Error()}
			}
		}

		autoDismiss := args.AutoDismiss == nil || *args.AutoDismiss
		s.jobs[args.JobID] = &issue35Job{status: "ready", autoDismiss: autoDismiss}
		return map[string]any{}, nil
	case "query-block-jobs":
		jobs := []map[string]any{}
		for id, job := range s.jobs {
			entry := map[string]any{"device": id, "status": job.status, "ready": job.status == "ready"}
			if job.err != "" {
				entry["error"] = job.err
			}

			jobs = append(jobs, entry)
		}

		return jobs, nil
	case "block-job-cancel", "job-complete":
		id := args.Device
		if command.Execute == "job-complete" {
			id = args.ID
		}

		job, exists := s.jobs[id]
		if !exists {
			return nil, map[string]string{"class": "DeviceNotActive", "desc": fmt.Sprintf("Block job '%s' not found", id)}
		}

		if job.status == "concluded" {
			return nil, map[string]string{"class": "GenericError", "desc": fmt.Sprintf("Job '%s' in state 'concluded' cannot accept command verb 'cancel'", id)}
		}

		finalError := ""
		if command.Execute == "block-job-cancel" {
			finalError = s.finalError
		}

		s.conclude(id, finalError)
		return map[string]any{}, nil
	case "job-dismiss":
		job, exists := s.jobs[args.ID]
		if !exists || job.status != "concluded" {
			return nil, map[string]string{"class": "GenericError", "desc": fmt.Sprintf("Job '%s' can't be dismissed", args.ID)}
		}

		delete(s.jobs, args.ID)
		return map[string]any{}, nil
	default:
		return nil, map[string]string{"class": "GenericError", "desc": fmt.Sprintf("Unexpected QMP command %q", command.Execute)}
	}
}

// serve answers the commands of one monitor connection until it closes.
func (s *issue35Server) serve(conn net.Conn) error {
	defer func() { _ = conn.Close() }()

	err := conn.SetDeadline(time.Now().Add(issue35Timeout))
	if err != nil {
		return err
	}

	encoder := json.NewEncoder(conn)
	err = encoder.Encode(json.RawMessage(`{"QMP":{"version":{"qemu":{"major":11,"minor":1,"micro":3},"package":""},"capabilities":["oob"]}}`))
	if err != nil {
		return err
	}

	decoder := json.NewDecoder(conn)
	for {
		var command issue35Command
		err = decoder.Decode(&command)
		if err != nil {
			return err
		}

		s.mu.Lock()
		result, qmpErr := s.reply(command)
		s.mu.Unlock()

		response := map[string]any{"id": command.ID}
		if qmpErr != nil {
			response["error"] = qmpErr
		} else {
			response["return"] = result
		}

		err = encoder.Encode(response)
		if err != nil {
			return err
		}
	}
}

// issue35Connect starts the fake server and returns a monitor connected to it.
func issue35Connect(t *testing.T, server *issue35Server) *Monitor {
	t.Helper()

	socketPath := filepath.Join(t.TempDir(), "qmp.sock")
	listener, err := net.ListenUnix("unix", &net.UnixAddr{Name: socketPath, Net: "unix"})
	require.NoError(t, err)

	err = listener.SetDeadline(time.Now().Add(issue35Timeout))
	require.NoError(t, err)

	serverDone := make(chan error, 1)
	go func() {
		conn, acceptErr := listener.Accept()
		if acceptErr != nil {
			serverDone <- acceptErr
			return
		}

		serverDone <- server.serve(conn)
	}()

	t.Cleanup(func() {
		_ = listener.Close()
		select {
		case serveErr := <-serverDone:
			if serveErr != nil && !errors.Is(serveErr, io.EOF) && !errors.Is(serveErr, io.ErrUnexpectedEOF) && !errors.Is(serveErr, net.ErrClosed) && !errors.Is(serveErr, syscall.EPIPE) && !errors.Is(serveErr, syscall.ECONNRESET) {
				t.Errorf("QMP server failed: %v", serveErr)
			}

		case <-time.After(2 * issue35Timeout):
			t.Error("QMP server did not stop")
		}
	})

	monitor, err := Connect(socketPath, "", nil, "", nil)
	require.NoError(t, err)
	t.Cleanup(monitor.Disconnect)

	// Let the monitor's own initial ring buffer read go first, a disconnect racing it trips the race detector.
	deadline := time.Now().Add(issue35Timeout)
	for {
		server.mu.Lock()
		read := server.ringbuf
		server.mu.Unlock()

		if read || time.Now().After(deadline) {
			break
		}

		time.Sleep(time.Millisecond)
	}

	return monitor
}

// TestIssue35BlockJobCancelWait checks that a cancelled migration mirror reports the error it ended with and is dismissed.
func TestIssue35BlockJobCancelWait(t *testing.T) {
	t.Run("mirror_retains_result", func(t *testing.T) {
		server := &issue35Server{jobs: map[string]*issue35Job{}}
		monitor := issue35Connect(t, server)

		err := monitor.BlockDevMirror("root-snap", "root-nbd")
		require.NoError(t, err)

		server.mu.Lock()
		value, set := server.mirror["auto-dismiss"]
		server.mu.Unlock()

		autoDismiss, isBool := value.(bool)
		require.True(t, set && isBool, "The mirror must ask QEMU to keep its terminal result")
		require.False(t, autoDismiss)
	})

	cases := []struct {
		name       string
		failBefore bool   // The mirror fails on its own before the cancel.
		vanished   bool   // No job is left at the cancel.
		finalError string // The error the cancel's final step ends with.
		wantErr    string
	}{
		{name: "clean"},
		{name: "final_error", finalError: "Input/output error", wantErr: "Failed block job: Input/output error"},
		{name: "failed_before_cancel", failBefore: true, wantErr: "Failed block job: Input/output error"},
		{name: "vanished", vanished: true, wantErr: "Block job 'root-snap' not found"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			server := &issue35Server{jobs: map[string]*issue35Job{}, finalError: tc.finalError}
			monitor := issue35Connect(t, server)

			err := monitor.BlockDevMirror("root-snap", "root-nbd")
			require.NoError(t, err)

			server.mu.Lock()
			if tc.failBefore {
				server.conclude("root-snap", "Input/output error")
			}

			if tc.vanished {
				delete(server.jobs, "root-snap")
			}

			server.mu.Unlock()

			err = monitor.BlockJobCancelWait("root-snap")
			if tc.wantErr == "" {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, tc.wantErr)
			}

			server.mu.Lock()
			left := len(server.jobs)
			server.mu.Unlock()
			require.Equal(t, 0, left, "The mirror job must be dismissed")

			// The merge after a migration reuses the mirror's job id.
			err = monitor.BlockCommit("root-snap", "", "root", "")
			require.NoError(t, err)
		})
	}
}
