package ovn

import (
	"context"
	"io"
	"net"
	"path/filepath"
	"runtime"
	"sync/atomic"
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

// TestReconnectPause checks retry pacing and recovery after a server-side disconnect.
func TestReconnectPause(t *testing.T) {
	t.Run("NB", func(t *testing.T) {
		model, err := ovnNB.FullDatabaseModel()
		require.NoError(t, err)

		relay := newReconnectRelay(t, ovnNB.Schema(), model)
		nb, err := NewNB(relay.endpoint, "", "", "")
		require.NoError(t, err)
		relay.check(t, nb, nb.client, "Port_Group")
	})

	t.Run("SB", func(t *testing.T) {
		model, err := ovnSB.FullDatabaseModel()
		require.NoError(t, err)

		relay := newReconnectRelay(t, ovnSB.Schema(), model)
		sb, err := NewSB(relay.endpoint, "", "", "")
		require.NoError(t, err)
		relay.check(t, sb, sb.client, "Chassis")
	})

	t.Run("ICNB", func(t *testing.T) {
		model, err := ovnICNB.FullDatabaseModel()
		require.NoError(t, err)

		relay := newReconnectRelay(t, ovnICNB.Schema(), model)
		icnb, err := NewICNB(relay.endpoint, "", "", "")
		require.NoError(t, err)
		relay.check(t, icnb, icnb.client, "Transit_Switch")
	})

	t.Run("ICSB", func(t *testing.T) {
		model, err := ovnICSB.FullDatabaseModel()
		require.NoError(t, err)

		relay := newReconnectRelay(t, ovnICSB.Schema(), model)
		icsb, err := NewICSB(relay.endpoint, "", "", "")
		require.NoError(t, err)
		relay.check(t, icsb, icsb.client, "Availability_Zone")
	})
}

// reconnectRelay relays TCP connections to a database's unix socket and, while down, closes each new one at once.
type reconnectRelay struct {
	endpoint string
	session  chan [2]net.Conn
	down     atomic.Bool
	rejected [4]time.Time
	first    chan struct{}
	restored chan time.Time
}

// newReconnectRelay serves an in-memory database on a unix socket and relays a local TCP port to it.
func newReconnectRelay(t *testing.T, schema ovsdb.DatabaseSchema, clientModel ovsdbModel.ClientDBModel) *reconnectRelay {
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

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)

	r := &reconnectRelay{
		endpoint: "tcp:" + listener.Addr().String(),
		session:  make(chan [2]net.Conn, 1),
		first:    make(chan struct{}),
		restored: make(chan time.Time, 1),
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		r.serve(listener, socket)
	}()

	t.Cleanup(func() {
		_ = listener.Close()
		<-done
	})

	return r
}

// serve timestamps and closes the next four connections individually after a cut, then resumes forwarding.
func (r *reconnectRelay) serve(listener net.Listener, socket string) {
	var conns []net.Conn
	defer func() {
		for _, conn := range conns {
			_ = conn.Close()
		}
	}()

	n := 0
	for {
		front, err := listener.Accept()
		if err != nil {
			return
		}

		if r.down.Load() {
			r.rejected[n] = time.Now()
			_ = front.Close()
			n++
			if n == 1 {
				close(r.first)
			}

			// Restore the path here so the test goroutine cannot prolong the outage.
			if n == len(r.rejected) {
				r.down.Store(false)
				r.restored <- time.Now()
			}

			continue
		}

		back, err := net.DialTimeout("unix", socket, 5*time.Second)
		if err != nil {
			_ = front.Close()
			continue
		}

		if len(conns) == 0 {
			r.session <- [2]net.Conn{front, back}
		}

		conns = append(conns, front, back)
		go func() { _, _ = io.Copy(front, back) }()
		go func() { _, _ = io.Copy(back, front) }()
	}
}

// check cuts the client's session, times its next reconnection attempts and checks that it works again soon after.
func (r *reconnectRelay) check(t *testing.T, owner any, client ovsdbClient.Client, table string) {
	t.Helper()

	// Close the client while connected so its retry loop cannot outlive the test.
	recovered := false
	t.Cleanup(func() {
		r.down.Store(false)
		defer runtime.KeepAlive(owner)
		defer client.Close()

		if !recovered {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()

			assert.Eventually(t, func() bool {
				return client.Echo(ctx) == nil
			}, 5*time.Second, 10*time.Millisecond, "Failed to reconnect before cleanup")
		}
	})

	r.down.Store(true)
	for _, conn := range <-r.session {
		_ = conn.Close()
	}

	select {
	case <-time.After(5 * time.Second):
		t.Fatal("Timed out waiting for the first reconnect attempt")

	case <-r.first:
	}

	var restored time.Time
	select {
	case <-time.After(5 * time.Second):
		t.Fatal("Timed out waiting for repeated reconnect attempts")

	case restored = <-r.restored:
	}

	// The three gaps must average at least 100 ms between attempts.
	assert.GreaterOrEqual(t, r.rejected[3].Sub(r.rejected[0]), 300*time.Millisecond, "Reconnect attempts were too frequent")

	ctx, cancel := context.WithDeadline(context.Background(), restored.Add(3*time.Second))
	defer cancel()

	ops := []ovsdb.Operation{{Op: ovsdb.OperationSelect, Table: table}}
	results, err := client.Transact(ctx, ops...)
	require.NoError(t, err)
	require.Len(t, results, 1)

	_, err = ovsdb.CheckOperationResults(results, ops)
	require.NoError(t, err)
	recovered = true
}
