package operations

import (
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// forwardedWebSocketTestTimeout bounds every wait of the forwarded websocket tests.
const forwardedWebSocketTestTimeout = 2 * time.Second

// dialTestWebSocket dials the websocket of a loopback test server.
func dialTestWebSocket(t *testing.T, srv *httptest.Server) *websocket.Conn {
	t.Helper()

	dialer := websocket.Dialer{HandshakeTimeout: forwardedWebSocketTestTimeout}
	conn, _, err := dialer.Dial("ws"+strings.TrimPrefix(srv.URL, "http"), nil)
	require.NoError(t, err)

	return conn
}

// newForwardedTestUpstream returns a websocket to a loopback upstream server (source) and the server's end of it (peer).
func newForwardedTestUpstream(t *testing.T) (*websocket.Conn, *websocket.Conn) {
	t.Helper()

	peers := make(chan *websocket.Conn, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upgrader := websocket.Upgrader{HandshakeTimeout: forwardedWebSocketTestTimeout}

		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}

		peers <- conn
	}))
	t.Cleanup(srv.Close)

	// Close a peer that was accepted but never handed over (setup failure).
	t.Cleanup(func() {
		select {
		case conn := <-peers:
			_ = conn.Close()
		default:
		}
	})

	source := dialTestWebSocket(t, srv)
	t.Cleanup(func() { _ = source.Close() })

	var peer *websocket.Conn
	select {
	case peer = <-peers:
	case <-time.After(forwardedWebSocketTestTimeout):
		require.FailNow(t, "Upstream server did not hand over the accepted connection")
	}

	t.Cleanup(func() { _ = peer.Close() })

	return source, peer
}

// assertSourceClosed checks that the upstream peer sees the source connection closed (not a message, not a timeout).
func assertSourceClosed(t *testing.T, peer *websocket.Conn) {
	t.Helper()

	err := peer.SetReadDeadline(time.Now().Add(forwardedWebSocketTestTimeout))
	if !assert.NoError(t, err) {
		return
	}

	_, data, err := peer.ReadMessage()
	if !assert.Error(t, err, "Upstream received a message instead of a close: %q", data) {
		return
	}

	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		assert.Fail(t, "Upstream connection is still open", "No close within %s: %v", forwardedWebSocketTestTimeout, err)
	}
}

func TestForwardedOperationWebSocketFailedUpgradeClosesSource(t *testing.T) {
	tests := []struct {
		name       string
		headers    map[string]string
		wantStatus int
	}{
		{
			name:       "missing_upgrade_headers",
			headers:    map[string]string{},
			wantStatus: http.StatusBadRequest,
		},
		{
			name: "refused_origin",
			headers: map[string]string{
				"Connection":            "Upgrade",
				"Upgrade":               "websocket",
				"Sec-WebSocket-Version": "13",
				"Sec-WebSocket-Key":     "dGhlIHNhbXBsZSBub25jZQ==",
				"Origin":                "https://elsewhere.example",
			},
			wantStatus: http.StatusForbidden,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			source, peer := newForwardedTestUpstream(t)

			req := httptest.NewRequest(http.MethodGet, "/1.0/operations/test-operation/websocket?secret=test", nil)
			req.Host = "forwarder.example"
			for key, value := range tt.headers {
				req.Header.Set(key, value)
			}

			rec := httptest.NewRecorder()

			err := ForwardedOperationWebSocket(req, "test-operation", source).Render(rec)

			var handshakeErr websocket.HandshakeError
			assert.ErrorAs(t, err, &handshakeErr)
			assert.Equal(t, tt.wantStatus, rec.Code)
			assertSourceClosed(t, peer)

			// Keep the source reachable until here, so that no finalizer can close it before the check.
			runtime.KeepAlive(source)
		})
	}
}

func TestForwardedOperationWebSocketProxiesAndCloses(t *testing.T) {
	source, peer := newForwardedTestUpstream(t)

	renderErrs := make(chan error, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		renderErrs <- ForwardedOperationWebSocket(r, "test-operation", source).Render(w)
	}))
	t.Cleanup(func() {
		_ = source.Close()
		_ = peer.Close()
		srv.Close()
	})

	client := dialTestWebSocket(t, srv)
	t.Cleanup(func() { _ = client.Close() })

	// Client to upstream.
	require.NoError(t, client.SetWriteDeadline(time.Now().Add(forwardedWebSocketTestTimeout)))
	require.NoError(t, client.WriteMessage(websocket.TextMessage, []byte("from client")))
	require.NoError(t, peer.SetReadDeadline(time.Now().Add(forwardedWebSocketTestTimeout)))

	msgType, data, err := peer.ReadMessage()
	require.NoError(t, err)
	assert.Equal(t, websocket.TextMessage, msgType)
	assert.Equal(t, "from client", string(data))

	// Upstream to client.
	require.NoError(t, peer.SetWriteDeadline(time.Now().Add(forwardedWebSocketTestTimeout)))
	require.NoError(t, peer.WriteMessage(websocket.TextMessage, []byte("from upstream")))
	require.NoError(t, client.SetReadDeadline(time.Now().Add(forwardedWebSocketTestTimeout)))

	msgType, data, err = client.ReadMessage()
	require.NoError(t, err)
	assert.Equal(t, websocket.TextMessage, msgType)
	assert.Equal(t, "from upstream", string(data))

	// Closing the client ends the proxy, which closes the source.
	require.NoError(t, client.Close())
	assertSourceClosed(t, peer)

	select {
	case err := <-renderErrs:
		assert.NoError(t, err)
	case <-time.After(forwardedWebSocketTestTimeout):
		assert.Fail(t, "Render did not return after the client closed")
	}
}
