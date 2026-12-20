//go:build linux

package qmp

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"path/filepath"
	"slices"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// issue40Timeout bounds every wait of the fake QMP server and of the code under test.
const issue40Timeout = 10 * time.Second

// issue40Step is how long a job keeps its state after a query first saw it, before it moves on.
const issue40Step = 150 * time.Millisecond

// issue40Command is a QMP command as the fake server reads it.
type issue40Command struct {
	Execute   string          `json:"execute"`
	Arguments json.RawMessage `json:"arguments"`
	ID        json.RawMessage `json:"id"`
}

// issue40Job is a block job that moves to its next state a set time after a query first saw its current one.
type issue40Job struct {
	status   string
	next     string // The state it moves to, "" to keep its state.
	err      string // The error it concludes with.
	after    time.Duration
	switchAt time.Time // Set by the first query that sees the current state.
}

// issue40Server is a fake QMP server whose block jobs change state over time, and which can leave job queries unanswered.
type issue40Server struct {
	mu       sync.Mutex
	jobs     map[string]*issue40Job
	after    time.Duration // How long a job started or acted on keeps its state once seen.
	cancel   string        // The error a cancelled job concludes with.
	queries  []time.Time   // When each query-block-jobs came in.
	withhold int           // How many job queries are left unanswered.
	ringbuf  bool
}

// reply answers one command, false when it must stay unanswered; called with the lock held.
func (s *issue40Server) reply(command issue40Command) (any, map[string]string, bool) {
	var args struct {
		Device string `json:"device"`
		ID     string `json:"id"`
		JobID  string `json:"job-id"`
	}

	if len(command.Arguments) > 0 {
		err := json.Unmarshal(command.Arguments, &args)
		if err != nil {
			return nil, map[string]string{"class": "GenericError", "desc": err.Error()}, true
		}
	}

	switch command.Execute {
	case "qmp_capabilities":
		return map[string]any{}, nil, true
	case "ringbuf-read":
		s.ringbuf = true
		return "", nil, true
	case "blockdev-mirror", "block-commit":
		s.jobs[args.JobID] = &issue40Job{status: "running", next: "ready", after: s.after}
		return map[string]any{}, nil, true
	case "block-job-cancel", "job-complete":
		id := args.Device
		next := "concluded"
		errText := ""
		if command.Execute == "job-complete" {
			id = args.ID
		} else {
			errText = s.cancel
		}

		job, exists := s.jobs[id]
		if !exists {
			return nil, map[string]string{"class": "DeviceNotActive", "desc": fmt.Sprintf("Block job '%s' not found", id)}, true
		}

		if command.Execute == "job-complete" && job.status != "ready" {
			return nil, map[string]string{"class": "GenericError", "desc": fmt.Sprintf("Job '%s' in state '%s' cannot accept command verb 'complete'", id, job.status)}, true
		}

		job.next = next
		job.err = errText
		job.after = s.after
		job.switchAt = time.Time{}
		return map[string]any{}, nil, true
	case "job-dismiss":
		job, exists := s.jobs[args.ID]
		if !exists || job.status != "concluded" {
			return nil, map[string]string{"class": "GenericError", "desc": fmt.Sprintf("Job '%s' can't be dismissed", args.ID)}, true
		}

		delete(s.jobs, args.ID)
		return map[string]any{}, nil, true
	case "query-block-jobs":
		now := time.Now()
		s.queries = append(s.queries, now)
		if s.withhold > 0 {
			s.withhold--
			return nil, nil, false
		}

		jobs := []map[string]any{}
		for id, job := range s.jobs {
			if job.next != "" && job.switchAt.IsZero() {
				job.switchAt = now.Add(job.after)
			} else if job.next != "" && !now.Before(job.switchAt) {
				job.status = job.next
				job.next = ""
			}

			entry := map[string]any{"device": id, "status": job.status, "ready": job.status == "ready"}
			if job.status == "concluded" && job.err != "" {
				entry["error"] = job.err
			}

			jobs = append(jobs, entry)
		}

		return jobs, nil, true
	default:
		return nil, map[string]string{"class": "GenericError", "desc": fmt.Sprintf("Unexpected QMP command %q", command.Execute)}, true
	}
}

// serve answers the commands of one monitor connection until it closes.
func (s *issue40Server) serve(conn net.Conn) error {
	defer func() { _ = conn.Close() }()

	err := conn.SetDeadline(time.Now().Add(issue40Timeout))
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
		var command issue40Command
		err = decoder.Decode(&command)
		if err != nil {
			return err
		}

		s.mu.Lock()
		result, qmpErr, answer := s.reply(command)
		s.mu.Unlock()

		if !answer {
			continue
		}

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

// issue40Connect starts the fake server and returns a monitor connected to it.
func issue40Connect(t *testing.T, server *issue40Server) *Monitor {
	t.Helper()

	socketPath := filepath.Join(t.TempDir(), "qmp.sock")
	listener, err := net.ListenUnix("unix", &net.UnixAddr{Name: socketPath, Net: "unix"})
	require.NoError(t, err)

	err = listener.SetDeadline(time.Now().Add(issue40Timeout))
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

		case <-time.After(2 * issue40Timeout):
			t.Error("QMP server did not stop")
		}
	})

	monitor, err := Connect(socketPath, "", nil, "", nil)
	require.NoError(t, err)
	t.Cleanup(monitor.Disconnect)

	// Let the monitor's own initial ring buffer read go first, a disconnect racing it trips the race detector.
	deadline := time.Now().Add(issue40Timeout)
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

// issue40Run runs fn, failing the test instead of hanging, and returns its duration and error.
func issue40Run(t *testing.T, fn func() error) (time.Duration, error) {
	t.Helper()

	start := time.Now()
	done := make(chan error, 1)
	go func() { done <- fn() }()

	select {
	case err := <-done:
		return time.Since(start), err
	case <-time.After(issue40Timeout):
		t.Fatal("Timed out waiting for the block job wait")
		return 0, nil
	}
}

// TestIssue40BlockJobWait checks that block job waits notice short job steps within their first second and slow down after.
func TestIssue40BlockJobWait(t *testing.T) {
	t.Run("ready", func(t *testing.T) {
		server := &issue40Server{jobs: map[string]*issue40Job{}, after: issue40Step}
		monitor := issue40Connect(t, server)

		took, err := issue40Run(t, func() error { return monitor.BlockDevMirror("root-snap", "root-nbd") })
		require.NoError(t, err)
		require.Less(t, took, 700*time.Millisecond, "A mirror in sync soon after its start must be noticed within its first second")
	})

	t.Run("concluded_error", func(t *testing.T) {
		server := &issue40Server{jobs: map[string]*issue40Job{"root-snap": {status: "ready"}}, after: issue40Step, cancel: "Input/output error"}
		monitor := issue40Connect(t, server)

		took, err := issue40Run(t, func() error { return monitor.BlockJobCancelWait("root-snap") })
		require.ErrorContains(t, err, "Failed block job: Input/output error")
		require.Less(t, took, 700*time.Millisecond, "A cancel that concludes soon must be noticed within its first second")

		server.mu.Lock()
		left := len(server.jobs)
		server.mu.Unlock()
		require.Equal(t, 0, left, "The concluded job must be dismissed")
	})

	t.Run("commit_two_windows", func(t *testing.T) {
		server := &issue40Server{jobs: map[string]*issue40Job{}, after: issue40Step}
		monitor := issue40Connect(t, server)

		took, err := issue40Run(t, func() error { return monitor.BlockCommit("root-snap", "", "root", "") })
		require.NoError(t, err)
		require.Less(t, took, time.Second, "Both waits of an active commit must notice short steps promptly")

		server.mu.Lock()
		left := len(server.jobs)
		queries := len(server.queries)
		server.mu.Unlock()
		require.Equal(t, 0, left, "The completed commit must be dismissed")
		require.GreaterOrEqual(t, queries, 4, "Both waits must have seen the job pending")
	})

	t.Run("long_wait", func(t *testing.T) {
		server := &issue40Server{jobs: map[string]*issue40Job{}, after: 2600 * time.Millisecond}
		monitor := issue40Connect(t, server)

		took, err := issue40Run(t, func() error { return monitor.BlockDevMirror("root-snap", "root-nbd") })
		require.NoError(t, err)
		require.Less(t, took, 4500*time.Millisecond)

		server.mu.Lock()
		queries := slices.Clone(server.queries)
		server.mu.Unlock()

		require.NotEmpty(t, queries)
		first := queries[0]
		early := 0
		slow := 0
		for i, query := range queries {
			if query.Sub(first) < 900*time.Millisecond {
				early++
				continue
			}

			// Check intervals whose preceding query was already beyond the fast window.
			if i > 0 && queries[i-1].Sub(first) > 1200*time.Millisecond {
				gap := query.Sub(queries[i-1])
				require.Greater(t, gap, 800*time.Millisecond, "Queries %d and %d came too close after the first second", i-1, i)
				require.Less(t, gap, 1800*time.Millisecond, "Queries %d and %d came too far apart", i-1, i)
				slow++
			}
		}

		require.GreaterOrEqual(t, early, 5, "The first second must poll frequently")
		require.GreaterOrEqual(t, slow, 1, "The job must be checked again after the first second")
		require.LessOrEqual(t, len(queries), 16, "Polling must slow down after the first second")
	})

	t.Run("timeout_backoff", func(t *testing.T) {
		original, ok := commandTimeouts["query-block-jobs"]
		require.True(t, ok)
		commandTimeouts["query-block-jobs"] = commandTimeout{limit: 200 * time.Millisecond}
		t.Cleanup(func() { commandTimeouts["query-block-jobs"] = original })

		server := &issue40Server{jobs: map[string]*issue40Job{"root-snap": {status: "ready"}}, withhold: 1}
		monitor := issue40Connect(t, server)

		took, err := issue40Run(t, func() error {
			_, err := monitor.blockJobWait("root-snap", true, false)
			return err
		})
		require.NoError(t, err)
		require.Less(t, took, 3*time.Second)

		server.mu.Lock()
		queries := slices.Clone(server.queries)
		server.mu.Unlock()
		require.Len(t, queries, 2)
		require.GreaterOrEqual(t, queries[1].Sub(queries[0]), time.Second, "A query timeout must still back off a second")
	})
}
