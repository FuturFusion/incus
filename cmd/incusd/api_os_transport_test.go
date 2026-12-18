package main

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/incusos"
	"github.com/lxc/incus/v7/internal/server/sys"
)

// osProxyTestFixture is a fake IncusOS API that the OS proxy sends its requests to during a test.
type osProxyTestFixture struct {
	daemon      *Daemon
	mu          sync.Mutex
	connections int
}

// newOSProxyTestFixture redirects osProxyTransport to a fake IncusOS API and must not be used by parallel tests.
func newOSProxyTestFixture(t *testing.T, contentType, body string) *osProxyTestFixture {
	t.Helper()

	fixture := &osProxyTestFixture{
		daemon: &Daemon{os: &sys.OS{IncusOS: &incusos.Client{}}},
	}

	socketPath := filepath.Join(t.TempDir(), "os.sock")
	proxyTransport := &http.Transport{
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			var dialer net.Dialer

			return dialer.DialContext(ctx, "unix", socketPath)
		},
	}

	backend := &http.Server{
		Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", contentType)

			_, err := io.WriteString(w, body)
			if err != nil {
				t.Errorf("Failed to write fake IncusOS response: %v", err)
			}
		}),
		ConnState: func(_ net.Conn, state http.ConnState) {
			if state != http.StateNew {
				return
			}

			fixture.mu.Lock()
			fixture.connections++
			fixture.mu.Unlock()
		},
	}

	listener, err := net.Listen("unix", socketPath)
	require.NoError(t, err)

	originalTransport := osProxyTransport
	serveResult := make(chan error, 1)
	t.Cleanup(func() {
		osProxyTransport = originalTransport
		proxyTransport.CloseIdleConnections()

		closeErr := backend.Close()
		serveErr := <-serveResult
		require.NoError(t, closeErr)
		require.ErrorIs(t, serveErr, http.ErrServerClosed)
	})

	osProxyTransport = proxyTransport
	go func() {
		serveResult <- backend.Serve(listener)
	}()

	return fixture
}

// render sends a request through apiOSProxy the way the API handler does and returns the response.
func (f *osProxyTestFixture) render(t *testing.T) *http.Response {
	t.Helper()

	req := httptest.NewRequest(http.MethodGet, "/os/1.0", nil)

	// The API handler sets a JSON content type before calling apiOSProxy.
	rec := httptest.NewRecorder()
	rec.Header().Set("Content-Type", "application/json")

	err := apiOSProxy(f.daemon, req).Render(rec)
	require.NoError(t, err)

	resp := rec.Result()
	t.Cleanup(func() {
		require.NoError(t, resp.Body.Close())
	})

	return resp
}

// connectionCount returns the number of connections the fake IncusOS API accepted.
func (f *osProxyTestFixture) connectionCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()

	return f.connections
}

// TestOSProxyConnectionReuse checks that consecutive requests to IncusOS share one connection.
func TestOSProxyConnectionReuse(t *testing.T) {
	const expectedBody = "IncusOS response\n"
	fixture := newOSProxyTestFixture(t, "application/json", expectedBody)

	for range 2 {
		resp := fixture.render(t)
		body, err := io.ReadAll(resp.Body)
		require.NoError(t, err)
		require.Equal(t, http.StatusOK, resp.StatusCode)
		require.Equal(t, expectedBody, string(body))
	}

	require.Equal(t, 1, fixture.connectionCount())
}
