//go:build !windows

package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/cliconfig"
)

// issue570Remote tracks one all-disks session behind the CLI's TCP listener.
type issue570Remote struct {
	address string
	done    chan error

	mu       sync.Mutex
	requests []string
	active   int
	gate     <-chan struct{}
	refuse   bool
}

// issue570Start runs the low-level command against a Unix socket API.
func issue570Start(t *testing.T) *issue570Remote {
	t.Helper()
	r := &issue570Remote{done: make(chan error, 1)}
	path := filepath.Join(t.TempDir(), "r.socket")
	listener, err := net.Listen("unix", path)
	require.NoError(t, err)

	reply := func(w http.ResponseWriter, metadata any) {
		data, _ := json.Marshal(metadata)
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(api.Response{Type: api.SyncResponse, Status: api.Success.String(), StatusCode: int(api.Success), Metadata: data})
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /1.0", func(w http.ResponseWriter, _ *http.Request) {
		reply(w, api.Server{ServerUntrusted: api.ServerUntrusted{APIExtensions: []string{"instance_nbd"}, Auth: "trusted", APIVersion: "1.0"}})
	})

	mux.HandleFunc("GET /1.0/instances/{name}", func(w http.ResponseWriter, req *http.Request) {
		reply(w, api.Instance{Name: req.PathValue("name"), Type: "virtual-machine"})
	})

	mux.HandleFunc("GET /1.0/instances/{name}/nbd", r.nbd)
	srv := httptest.NewUnstartedServer(mux)
	_ = srv.Listener.Close()
	srv.Listener = listener
	srv.Config.ReadTimeout = 15 * time.Second
	srv.Config.WriteTimeout = 15 * time.Second
	srv.Start()
	t.Cleanup(srv.Close)

	remotes := map[string]cliconfig.Remote{"r": {Addrs: []string{"unix://" + path}, Protocol: "incus"}}
	global := &cmdGlobal{conf: &cliconfig.Config{DefaultRemote: "r", ConfigDir: t.TempDir(), Remotes: remotes}, flagQuiet: true}
	nbd := &cmdLowLevelNBD{global: global, lowLevel: &cmdLowLevel{global: global}}
	cmd := nbd.command()

	tcpListener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	r.address = tcpListener.Addr().String()
	require.NoError(t, tcpListener.Close())
	require.NoError(t, cmd.Flags().Set("address", r.address))

	// RunE only returns on an Accept error, so the listener lives until the test binary exits.
	go func() {
		r.done <- cmd.RunE(cmd, []string{"r:v"})
	}()

	return r
}

// holdNext pauses the next request before the session check and optionally refuses it on release.
func (r *issue570Remote) holdNext(t *testing.T, refuse bool) func() {
	t.Helper()
	gate := make(chan struct{})
	release := sync.OnceFunc(func() { close(gate) })
	t.Cleanup(release)

	r.mu.Lock()
	r.gate = gate
	r.refuse = refuse
	r.mu.Unlock()

	return release
}

// admit records arrivals before waiting so other requests can reach the session check independently.
func (r *issue570Remote) admit(reuse bool) string {
	kind := "new"
	if reuse {
		kind = "reuse"
	}

	r.mu.Lock()
	idx := len(r.requests)
	r.requests = append(r.requests, kind)
	gate, refuse := r.gate, r.refuse
	r.gate, r.refuse = nil, false
	r.mu.Unlock()

	if gate != nil {
		<-gate
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	var reason string
	switch {
	case reuse && r.active == 0:
		reason = "No NBD session is currently active"
	case !reuse && r.active > 0:
		reason = "An NBD session is already active"
	case refuse:
		reason = "NBD request refused by fixture"
	}

	if reason != "" {
		r.requests[idx] += " refused"
		return reason
	}

	r.active++
	return ""
}

// nbd upgrades an admitted request and echoes client data until the proxy disconnects.
func (r *issue570Remote) nbd(w http.ResponseWriter, req *http.Request) {
	reason := r.admit(req.URL.Query().Get("reuse") == "1")
	if reason != "" {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Connection", "close")
		w.WriteHeader(http.StatusBadRequest)
		_ = json.NewEncoder(w).Encode(api.Response{Type: api.ErrorResponse, Code: http.StatusBadRequest, Error: reason})
		return
	}

	defer func() {
		r.mu.Lock()
		r.active--
		r.mu.Unlock()
	}()

	hijacker, ok := w.(http.Hijacker)
	if !ok {
		http.Error(w, "Hijacking unavailable", http.StatusInternalServerError)
		return
	}

	conn, rw, err := hijacker.Hijack()
	if err != nil {
		return
	}

	defer func() { _ = conn.Close() }()
	_ = conn.SetDeadline(time.Now().Add(30 * time.Second))
	_, err = io.WriteString(conn, "HTTP/1.1 101 Switching Protocols\r\nUpgrade: nbd\r\nConnection: Upgrade\r\n\r\n")
	if err != nil {
		return
	}

	// Let rawConn discard its HTTP reader before sending any payload.
	_, _ = io.Copy(conn, rw)
}

// recorded returns the requests in arrival order.
func (r *issue570Remote) recorded() []string {
	r.mu.Lock()
	defer r.mu.Unlock()

	return slices.Clone(r.requests)
}

// dial waits for the command's listener without opening an extra probe connection.
func (r *issue570Remote) dial(t *testing.T) net.Conn {
	t.Helper()
	dialer := net.Dialer{Deadline: time.Now().Add(10 * time.Second)}
	for {
		conn, err := dialer.Dial("tcp", r.address)
		if err == nil {
			t.Cleanup(func() { _ = conn.Close() })
			require.NoError(t, conn.SetDeadline(time.Now().Add(30*time.Second)))
			return conn
		}

		if time.Now().After(dialer.Deadline) {
			t.Fatalf("Dialing NBD listener: %v", err)
		}

		select {
		case err = <-r.done:
			t.Fatalf("NBD command exited: %v", err)
		case <-time.After(10 * time.Millisecond):
		}
	}
}

// issue570Echo checks that a line makes a round trip through this particular client.
func issue570Echo(conn net.Conn) error {
	want := conn.LocalAddr().String() + "\n"
	_, err := io.WriteString(conn, want)
	if err != nil {
		return err
	}

	got, err := bufio.NewReader(conn).ReadString('\n')
	if err != nil {
		return err
	}

	if got != want {
		return fmt.Errorf("Expected echo %q, got %q", want, got)
	}

	return nil
}

// issue570FirstPair connects a waiter while the first session is still being set up.
func issue570FirstPair(t *testing.T, refuse bool) (*issue570Remote, net.Conn, net.Conn) {
	t.Helper()
	r := issue570Start(t)
	release := r.holdNext(t, refuse)
	first := r.dial(t)
	require.Eventually(t, func() bool { return len(r.recorded()) == 1 }, 10*time.Second, 10*time.Millisecond)

	second := r.dial(t)
	require.NoError(t, second.SetReadDeadline(time.Now().Add(500*time.Millisecond)))
	_, err := second.Read(make([]byte, 1))
	require.ErrorIs(t, err, os.ErrDeadlineExceeded)
	require.Equal(t, []string{"new"}, r.recorded())
	require.NoError(t, second.SetReadDeadline(time.Now().Add(15*time.Second)))
	release()

	return r, first, second
}

// TestIssue570ParallelFirstConnections checks that the waiter attaches after the first start succeeds.
func TestIssue570ParallelFirstConnections(t *testing.T) {
	r, first, second := issue570FirstPair(t, false)
	require.NoError(t, issue570Echo(first))
	require.NoError(t, issue570Echo(second))
	require.Equal(t, []string{"new", "reuse"}, r.recorded())
}

// TestIssue570WaiterStartsSessionAfterFailedFirst checks that a failed start leaves no reservation.
func TestIssue570WaiterStartsSessionAfterFailedFirst(t *testing.T) {
	r, first, second := issue570FirstPair(t, true)
	_, err := first.Read(make([]byte, 1))
	require.ErrorIs(t, err, io.EOF)
	require.NoError(t, issue570Echo(second))
	require.Equal(t, []string{"new refused", "new"}, r.recorded())
}

// TestIssue570EstablishedConnectionsReuse checks that attachments can proceed concurrently.
func TestIssue570EstablishedConnectionsReuse(t *testing.T) {
	r := issue570Start(t)
	first := r.dial(t)
	require.NoError(t, issue570Echo(first))

	release := r.holdNext(t, false)
	second := r.dial(t)
	require.Eventually(t, func() bool { return len(r.recorded()) == 2 }, 10*time.Second, 10*time.Millisecond)
	third := r.dial(t)
	require.Eventually(t, func() bool { return len(r.recorded()) == 3 }, 10*time.Second, 10*time.Millisecond)
	require.Equal(t, []string{"new", "reuse", "reuse"}, r.recorded())
	release()

	require.NoError(t, issue570Echo(first))
	require.NoError(t, issue570Echo(second))
	require.NoError(t, issue570Echo(third))
}

// TestIssue570FailedAttachmentReleasesReservation checks that a failed attachment cannot pin the session.
func TestIssue570FailedAttachmentReleasesReservation(t *testing.T) {
	r := issue570Start(t)
	first := r.dial(t)
	require.NoError(t, issue570Echo(first))

	release := r.holdNext(t, true)
	second := r.dial(t)
	release()
	_, err := second.Read(make([]byte, 1))
	require.ErrorIs(t, err, io.EOF)
	third := r.dial(t)
	require.NoError(t, issue570Echo(third))
	require.Equal(t, []string{"new", "reuse refused", "reuse"}, r.recorded())

	require.NoError(t, first.Close())
	require.NoError(t, second.Close())
	require.NoError(t, third.Close())
	require.Eventually(t, func() bool {
		r.mu.Lock()
		defer r.mu.Unlock()

		return r.active == 0
	}, 10*time.Second, 10*time.Millisecond)

	// The last proxy can still be dropping its reservation when the remote session ends.
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		dialer := net.Dialer{Deadline: deadline}
		conn, err := dialer.Dial("tcp", r.address)
		require.NoError(t, err)
		err = conn.SetDeadline(deadline)
		if err == nil {
			err = issue570Echo(conn)
		}

		_ = conn.Close()
		requests := r.recorded()
		last := requests[len(requests)-1]
		if err == nil {
			require.Equal(t, "new", last)
			return
		}

		require.Equal(t, "reuse refused", last, "Unexpected failure: %v", err)
		time.Sleep(20 * time.Millisecond)
	}

	t.Fatal("No fresh session started within 10 seconds")
}
