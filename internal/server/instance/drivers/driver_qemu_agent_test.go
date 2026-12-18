package drivers

import (
	"encoding/json"
	"errors"
	"io"
	"maps"
	"net"
	"os"
	"path/filepath"
	"sync"
	"syscall"
	"testing"
	"time"

	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/internal/server/endpoints"
	"github.com/lxc/incus/v7/internal/server/events"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/drivers/qmp"
	"github.com/lxc/incus/v7/internal/server/instance/operationlock"
	"github.com/lxc/incus/v7/internal/server/state"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/logger"
)

const (
	bug128InitialFailure = "Failed to advertise vsock address to instance agent"
	bug128RetryFailure   = "Failed to advertise vsock address to instance agent, retrying"
	bug128RetrySuccess   = "Advertised vsock address to instance agent after retrying"
	bug128WaitTimeout    = 5 * time.Second
)

type bug128AgentLog struct {
	logger.Logger

	messages chan string
}

// Warn records a warning from the instance.
func (l *bug128AgentLog) Warn(message string, _ ...logger.Ctx) {
	l.messages <- "warn: " + message
}

// Info records an informational message from the instance.
func (l *bug128AgentLog) Info(message string, _ ...logger.Ctx) {
	l.messages <- "info: " + message
}

// Debug records a debug message from the instance.
func (l *bug128AgentLog) Debug(message string, _ ...logger.Ctx) {
	l.messages <- "debug: " + message
}

type bug128AgentFixture struct {
	first     *qemu
	second    *qemu
	firstLog  *bug128AgentLog
	secondLog *bug128AgentLog
	model     *bug107Monitor
	monitor   *qmp.Monitor
	listener  net.Listener
	served    chan error
	stopOnce  sync.Once
	workers   []<-chan struct{}
	clearRef  bool
}

func newBug128AgentFixture(t *testing.T) *bug128AgentFixture {
	t.Helper()

	dir, err := os.MkdirTemp("", "b128")
	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	t.Setenv("INCUS_DIR", dir)

	s := &state.State{
		Events:    events.NewServer(false, false, nil),
		Endpoints: &endpoints.Endpoints{},
	}

	newVM := func(cid string) (*qemu, *bug128AgentLog) {
		config := map[string]string{
			"limits.memory":                  "1GiB",
			"volatile.last_state.agent":      instance.AgentStateStarted,
			"volatile.last_state.agent.once": "true",
		}

		if cid != "" {
			config["volatile.vsock_id"] = cid
		}

		log := &bug128AgentLog{
			Logger:   logger.AddContext(logger.Ctx{}),
			messages: make(chan string, 32),
		}

		vm := &qemu{common: common{
			name:                      filepath.Base(dir),
			project:                   api.Project{Name: "default"},
			logger:                    log,
			localConfig:               config,
			expandedConfig:            maps.Clone(config),
			expandedDevices:           deviceConfig.Devices{"root": {"type": "disk", "path": "/", "pool": "test"}},
			state:                     s,
			volatileSetPersistDisable: true,
		}}

		return vm, log
	}

	f := &bug128AgentFixture{
		model: &bug107Monitor{
			nodes:  map[string]*bug107Node{},
			jobs:   map[string]*bug107Job{},
			status: "running",
		},
		served:   make(chan error, 1),
		clearRef: true,
	}

	f.first, f.firstLog = newVM("")
	f.second, f.secondLog = newVM("42")

	_, _, _, _, err = f.first.generateAgentCert()
	if err != nil {
		t.Fatal(err)
	}

	err = os.MkdirAll(filepath.Dir(f.first.monitorPath()), 0o700)
	if err != nil {
		t.Fatal(err)
	}

	f.listener, err = net.Listen("unix", f.first.monitorPath())
	if err != nil {
		t.Fatal(err)
	}

	instanceRefSet(f.first)
	t.Cleanup(func() {
		f.stop()
		for _, done := range f.workers {
			select {
			case <-done:
			case <-time.After(bug128WaitTimeout):
				t.Error("Agent-start handler did not stop after disconnect")
				f.clearRef = false
			}
		}

		if f.clearRef {
			instanceRefClear(f.first)
		}

		err := <-f.served
		if err != nil && !errors.Is(err, io.EOF) && !errors.Is(err, net.ErrClosed) && !errors.Is(err, syscall.EPIPE) && !errors.Is(err, syscall.ECONNRESET) {
			t.Error(err)
		}
	})

	go func() {
		conn, err := f.listener.Accept()
		if err != nil {
			f.served <- err
			return
		}

		defer func() { _ = conn.Close() }()
		f.model.beforeReply = func(command bug107Command) bool {
			if command.Execute != "ringbuf-read" {
				return true
			}

			err := json.NewEncoder(conn).Encode(map[string]any{"id": command.ID, "return": "STARTED\n"})
			if err != nil {
				_ = conn.Close()
			}

			return false
		}

		f.served <- f.model.serve(conn)
	}()

	f.monitor, err = qmp.Connect(f.first.monitorPath(), qemuSerialChardevName, nil, "", nil)
	if err != nil {
		t.Fatal(err)
	}

	deadline := time.Now().Add(bug128WaitTimeout)
	for !f.monitor.AgenStarted() {
		if time.Now().After(deadline) {
			t.Fatal("Timed out waiting for STARTED")
		}

		time.Sleep(time.Millisecond)
	}

	_, err = f.monitor.Status()
	if err != nil {
		t.Fatal(err)
	}

	f.model.mu.Lock()
	f.model.commands = nil
	f.model.mu.Unlock()
	return f
}

func (f *bug128AgentFixture) stop() {
	f.stopOnce.Do(func() {
		if f.monitor != nil {
			f.monitor.Disconnect()
		}

		_ = f.listener.Close()
		_ = os.Remove(f.first.monitorPath())
	})
}

func (f *bug128AgentFixture) agentStarted() <-chan struct{} {
	done := make(chan struct{})
	f.workers = append(f.workers, done)
	handler := f.first.getMonitorEventHandler()
	go func() {
		defer close(done)
		handler(qmp.EventAgentStarted, nil)
	}()

	return done
}

func (f *bug128AgentFixture) attempts() int {
	f.model.mu.Lock()
	defer f.model.mu.Unlock()

	return len(bug107Commands(f.model.commands, "query-status"))
}

func bug128WaitLog(t *testing.T, log *bug128AgentLog, want string) {
	t.Helper()
	timer := time.NewTimer(bug128WaitTimeout)
	defer timer.Stop()

	for {
		select {
		case message := <-log.messages:
			if message == want {
				return
			}

		case <-timer.C:
			t.Fatalf("Timed out waiting for log %q", want)
		}
	}
}

func bug128WaitDone(t *testing.T, done <-chan struct{}) {
	t.Helper()

	select {
	case <-done:
	case <-time.After(bug128WaitTimeout):
		t.Fatal("Timed out waiting for the agent-start handler")
	}
}

func TestBug128AgentStartedRetriesAdvertise(t *testing.T) {
	f := newBug128AgentFixture(t)
	done := f.agentStarted()
	bug128WaitLog(t, f.firstLog, "warn: "+bug128InitialFailure)
	if f.attempts() < 1 {
		t.Fatalf("Expected at least one initial attempt, got %d", f.attempts())
	}

	instanceRefSet(f.second)
	bug128WaitLog(t, f.secondLog, "info: "+bug128RetrySuccess)
	bug128WaitDone(t, done)
	if f.attempts() < 2 {
		t.Fatalf("Expected at least two attempts after reloading the instance, got %d", f.attempts())
	}

	// A subsequent failing retry must exit when its QEMU monitor is disconnected.
	instanceRefSet(f.first)
	done = f.agentStarted()
	bug128WaitLog(t, f.firstLog, "warn: "+bug128InitialFailure)
	bug128WaitLog(t, f.firstLog, "debug: "+bug128RetryFailure)
	f.stop()
	bug128WaitDone(t, done)
	if f.attempts() < 4 {
		t.Fatalf("Expected at least four attempts across both phases, got %d", f.attempts())
	}
}

func TestBug128ResyncAgentClockRetries(t *testing.T) {
	f := newBug128AgentFixture(t)
	// Keep the unique reference unless the asynchronous worker reports completion.
	f.clearRef = false
	f.first.resyncAgentClock()
	bug128WaitLog(t, f.firstLog, "debug: "+bug128InitialFailure)
	if f.attempts() < 1 {
		t.Fatalf("Expected at least one initial resync attempt, got %d", f.attempts())
	}

	instanceRefSet(f.second)
	bug128WaitLog(t, f.secondLog, "info: "+bug128RetrySuccess)
	f.clearRef = true
	if f.attempts() < 2 {
		t.Fatalf("Expected at least two resync attempts after reloading the instance, got %d", f.attempts())
	}
}

func TestBug128AgentStartedRetryWaitsOutStart(t *testing.T) {
	f := newBug128AgentFixture(t)
	instanceRefSet(f.second)
	op, err := operationlock.Create(f.first.Project().Name, f.first.Name(), nil, operationlock.ActionStart, false, false)
	if err != nil {
		t.Fatal(err)
	}

	defer op.Done(nil)
	done := f.agentStarted()
	bug128WaitLog(t, f.secondLog, "warn: "+bug128InitialFailure)
	bug128WaitLog(t, f.secondLog, "debug: "+bug128RetryFailure)
	if f.attempts() != 0 {
		t.Fatalf("Start lock allowed %d query-status calls", f.attempts())
	}

	op.Done(nil)
	bug128WaitLog(t, f.secondLog, "info: "+bug128RetrySuccess)
	bug128WaitDone(t, done)
	if f.attempts() != 1 {
		t.Fatalf("Expected one attempt after releasing the start lock, got %d", f.attempts())
	}
}
