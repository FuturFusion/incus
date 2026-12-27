//go:build linux

package ovn

import (
	"context"
	"io"
	"net"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/go-logr/logr"
	ovsdbClient "github.com/ovn-kubernetes/libovsdb/client"
	"github.com/ovn-kubernetes/libovsdb/database/inmemory"
	ovsdbModel "github.com/ovn-kubernetes/libovsdb/model"
	"github.com/ovn-kubernetes/libovsdb/ovsdb"
	ovsdbServer "github.com/ovn-kubernetes/libovsdb/server"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	ovnICNB "github.com/lxc/incus/v7/internal/server/network/ovn/schema/ovn-ic-nb"
	ovnICSB "github.com/lxc/incus/v7/internal/server/network/ovn/schema/ovn-ic-sb"
	ovnNB "github.com/lxc/incus/v7/internal/server/network/ovn/schema/ovn-nb"
	ovnSB "github.com/lxc/incus/v7/internal/server/network/ovn/schema/ovn-sb"
)

// TestOVNFailoverReconnect checks recovery when the original server accepts connections but stops answering.
func TestOVNFailoverReconnect(t *testing.T) {
	t.Parallel()

	runFailoverTests(t, func(t *testing.T, socket string, table string, open failoverOpen) {
		a := newFailoverRelay(t, socket, failoverForward)
		b := newFailoverRelay(t, socket, failoverForward)

		client, err := open.connect(t, a.endpoint+","+b.endpoint, a, b)
		require.NoError(t, err)
		require.Equal(t, a.endpoint, client.CurrentEndpoint())
		require.Zero(t, b.count.Load())

		// Cut the existing session and hold all subsequent connections open without replying.
		a.setMode(failoverSilent)

		select {
		case <-b.accepted:
		case <-time.After(20 * time.Second):
			t.Fatal("Timed out waiting for a connection to the healthy endpoint")
		}

		require.True(t, a.holding(), "The original endpoint did not receive a silent reconnect attempt")
		require.Equal(t, b.endpoint, client.CurrentEndpoint())
		checkFailoverSelect(t, client, table)
		require.True(t, a.holding(), "The original endpoint recovered before the transaction completed")
	})
}

// TestOVNFailoverInitial checks prompt failures and startup with a first endpoint that drops connection attempts.
func TestOVNFailoverInitial(t *testing.T) {
	t.Parallel()

	runFailoverTests(t, func(t *testing.T, socket string, table string, open failoverOpen) {
		a := newFailoverRelay(t, socket, failoverReject)
		x := newFailoverRelay(t, socket, failoverReject)
		b := newFailoverRelay(t, socket, failoverReject)

		// A complete sweep of prompt failures must return without another sweep.
		_, err := open.connect(t, a.endpoint+","+x.endpoint+","+b.endpoint, a, x, b)
		require.Error(t, err)
		require.Equal(t, int32(1), a.count.Load())
		require.Equal(t, int32(1), x.count.Load())
		require.Equal(t, int32(1), b.count.Load())

		// The next sweep must retain B even though its new first endpoint X rejects the connection.
		silent := newFailoverSilentEndpoint(t)
		b.setMode(failoverForward)
		x.count.Store(0)

		client, err := open.connect(t, silent+","+x.endpoint+","+b.endpoint, x, b)
		require.NoError(t, err)
		require.Positive(t, x.count.Load())
		require.Equal(t, b.endpoint, client.CurrentEndpoint())
		checkFailoverSelect(t, client, table)
	})
}

// failoverOpen returns the wrapper that owns the finalizer and its database client.
type failoverOpen func(string) (any, ovsdbClient.Client, error)

// runFailoverTests gives each constructor its own database and independent endpoints.
func runFailoverTests(t *testing.T, test func(*testing.T, string, string, failoverOpen)) {
	t.Helper()

	t.Run("NB", func(t *testing.T) {
		t.Parallel()

		model, err := ovnNB.FullDatabaseModel()
		require.NoError(t, err)

		socket := newFailoverServer(t, ovnNB.Schema(), model)
		test(t, socket, "Port_Group", func(addr string) (any, ovsdbClient.Client, error) {
			nb, err := NewNB(addr, "", "", "")
			if err != nil {
				return nil, nil, err
			}

			return nb, nb.client, nil
		})
	})

	t.Run("SB", func(t *testing.T) {
		t.Parallel()

		model, err := ovnSB.FullDatabaseModel()
		require.NoError(t, err)

		socket := newFailoverServer(t, ovnSB.Schema(), model)
		test(t, socket, "Chassis", func(addr string) (any, ovsdbClient.Client, error) {
			sb, err := NewSB(addr, "", "", "")
			if err != nil {
				return nil, nil, err
			}

			return sb, sb.client, nil
		})
	})

	t.Run("ICNB", func(t *testing.T) {
		t.Parallel()

		model, err := ovnICNB.FullDatabaseModel()
		require.NoError(t, err)

		socket := newFailoverServer(t, ovnICNB.Schema(), model)
		test(t, socket, "Transit_Switch", func(addr string) (any, ovsdbClient.Client, error) {
			icnb, err := NewICNB(addr, "", "", "")
			if err != nil {
				return nil, nil, err
			}

			return icnb, icnb.client, nil
		})
	})

	t.Run("ICSB", func(t *testing.T) {
		t.Parallel()

		model, err := ovnICSB.FullDatabaseModel()
		require.NoError(t, err)

		socket := newFailoverServer(t, ovnICSB.Schema(), model)
		test(t, socket, "Availability_Zone", func(addr string) (any, ovsdbClient.Client, error) {
			icsb, err := NewICSB(addr, "", "", "")
			if err != nil {
				return nil, nil, err
			}

			return icsb, icsb.client, nil
		})
	})
}

// connect registers cleanup before the caller can interrupt the client's connection.
func (open failoverOpen) connect(t *testing.T, addr string, relays ...*failoverRelay) (ovsdbClient.Client, error) {
	t.Helper()

	owner, client, err := open(addr)
	if err != nil {
		return nil, err
	}

	t.Cleanup(func() {
		defer runtime.KeepAlive(owner)
		defer client.Close()

		// Restore forwarding and release silent connections before closing the connected client.
		for _, relay := range relays {
			relay.setMode(failoverForward)
		}

		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		assert.Eventually(t, func() bool {
			return client.Echo(ctx) == nil
		}, 10*time.Second, 20*time.Millisecond, "Failed to reconnect before cleanup")
	})

	return client, nil
}

// checkFailoverSelect verifies that the new endpoint can execute a transaction against the expected database.
func checkFailoverSelect(t *testing.T, client ovsdbClient.Client, table string) {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	ops := []ovsdb.Operation{{Op: ovsdb.OperationSelect, Table: table}}
	results, err := client.Transact(ctx, ops...)
	require.NoError(t, err)
	require.Len(t, results, 1)

	_, err = ovsdb.CheckOperationResults(results, ops)
	require.NoError(t, err)
}

// newFailoverServer serves an in-memory database on a private Unix socket.
func newFailoverServer(t *testing.T, schema ovsdb.DatabaseSchema, clientModel ovsdbModel.ClientDBModel) string {
	t.Helper()

	discard := logr.Discard()
	dbModel, errs := ovsdbModel.NewDatabaseModel(schema, clientModel)
	require.Empty(t, errs)

	db := inmemory.NewDatabase(map[string]ovsdbModel.ClientDBModel{schema.Name: clientModel}, &discard)
	server, err := ovsdbServer.NewOvsdbServer(db, &discard, dbModel)
	require.NoError(t, err)

	socket := filepath.Join(t.TempDir(), "db.sock")
	go func() { _ = server.Serve("unix", socket) }()
	t.Cleanup(server.Close)
	require.Eventually(t, server.Ready, 5*time.Second, 10*time.Millisecond)

	return socket
}

// failoverMode controls how a relay handles incoming connections.
type failoverMode uint8

const (
	failoverForward failoverMode = iota
	failoverSilent
	failoverReject
)

// failoverRelay forwards, holds or immediately closes accepted TCP connections.
type failoverRelay struct {
	endpoint string
	accepted chan struct{}
	count    atomic.Int32

	mu     sync.Mutex
	mode   failoverMode
	conns  []net.Conn
	copies sync.WaitGroup
}

// newFailoverRelay starts a local TCP endpoint in front of the test database.
func newFailoverRelay(t *testing.T, socket string, mode failoverMode) *failoverRelay {
	t.Helper()

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)

	r := &failoverRelay{
		endpoint: "tcp:" + listener.Addr().String(),
		accepted: make(chan struct{}, 1),
		mode:     mode,
	}

	done := make(chan struct{})
	go func() {
		defer close(done)

		for {
			front, err := listener.Accept()
			if err != nil {
				return
			}

			r.handle(front, socket)
		}
	}()

	t.Cleanup(func() {
		_ = listener.Close()
		<-done
		r.setMode(failoverReject)
		r.copies.Wait()
	})

	return r
}

// handle records each acceptance and applies the current mode to the connection.
func (r *failoverRelay) handle(front net.Conn, socket string) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.count.Add(1)
	select {
	case r.accepted <- struct{}{}:
	default:
	}

	switch r.mode {
	case failoverReject:
		_ = front.Close()

	case failoverSilent:
		r.conns = append(r.conns, front)

	case failoverForward:
		back, err := net.DialTimeout("unix", socket, 5*time.Second)
		if err != nil {
			_ = front.Close()
			return
		}

		r.conns = append(r.conns, front, back)
		r.copies.Go(func() { _, _ = io.Copy(front, back) })
		r.copies.Go(func() { _, _ = io.Copy(back, front) })
	}
}

// setMode cuts existing sessions when switching modes and releases any held connections.
func (r *failoverRelay) setMode(mode failoverMode) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if r.mode == mode {
		return
	}

	r.mode = mode
	for _, conn := range r.conns {
		_ = conn.Close()
	}

	r.conns = nil
}

// holding reports whether the relay still holds a connection without replying.
func (r *failoverRelay) holding() bool {
	r.mu.Lock()
	defer r.mu.Unlock()

	return r.mode == failoverSilent && len(r.conns) > 0
}

// newFailoverSilentEndpoint fills a zero-backlog TCP listener and verifies that further dials time out.
func newFailoverSilentEndpoint(t *testing.T) string {
	t.Helper()

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = listener.Close() })

	tcp, ok := listener.(*net.TCPListener)
	require.True(t, ok)

	raw, err := tcp.SyscallConn()
	require.NoError(t, err)

	var listenErr error
	err = raw.Control(func(fd uintptr) {
		listenErr = syscall.Listen(int(fd), 0)
	})
	require.NoError(t, err)
	require.NoError(t, listenErr)

	// Leave one completed connection in the accept queue for the lifetime of the test.
	addr := listener.Addr().String()
	queued, err := net.DialTimeout("tcp", addr, 5*time.Second)
	require.NoError(t, err)
	t.Cleanup(func() { _ = queued.Close() })

	probe, err := net.DialTimeout("tcp", addr, 500*time.Millisecond)
	if probe != nil {
		_ = probe.Close()
	}

	var netErr net.Error
	require.ErrorAs(t, err, &netErr)
	require.True(t, netErr.Timeout(), "Expected the full accept queue to cause a dial timeout")

	return "tcp:" + addr
}
