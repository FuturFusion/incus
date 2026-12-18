package incus

import (
	"context"
	"crypto/tls"
	"encoding/pem"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"runtime/debug"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/shared/tls/tlstest"
)

const tlsHandshakeTestTimeout = 3 * time.Second

func TestTLSHTTPClientHandshakeTimeout(t *testing.T) {
	type handshakeResult struct {
		conn     net.Conn
		response *http.Response
		err      error
	}

	tests := []struct {
		name          string
		timeout       time.Duration
		cancelContext bool
		wantErr       error
	}{
		{
			name:    "transport_timeout",
			timeout: 200 * time.Millisecond,
			wantErr: context.DeadlineExceeded,
		},
		{
			name:          "context_cancel",
			timeout:       0,
			cancelContext: true,
			wantErr:       context.Canceled,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			httpClient, err := tlsHTTPClient(nil, "", "", "", "", true, false, nil, nil)
			require.NoError(t, err)

			transport, ok := httpClient.Transport.(*http.Transport)
			require.True(t, ok)
			transport.Proxy = nil
			transport.TLSHandshakeTimeout = tt.timeout

			listener, err := net.ListenTCP("tcp", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
			require.NoError(t, err)

			ctx, cancel := context.WithCancel(context.Background())
			var peerConn net.Conn
			var done chan struct{}
			t.Cleanup(func() {
				cancel()
				_ = listener.Close()
				if peerConn != nil {
					_ = peerConn.Close()
				}

				transport.CloseIdleConnections()
				waitTLSHandshakeTestDone(t, done, "client worker")
			})

			request, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://"+listener.Addr().String()+"/", nil)
			require.NoError(t, err)

			results := make(chan handshakeResult, 1)
			deadline := time.Now().Add(tlsHandshakeTestTimeout)
			err = listener.SetDeadline(deadline)
			require.NoError(t, err)

			done = make(chan struct{})
			go func() {
				defer close(done)

				var result handshakeResult
				if tt.cancelContext {
					result.conn, result.err = transport.DialTLSContext(ctx, "tcp", listener.Addr().String())
				} else {
					result.response, result.err = httpClient.Do(request)
				}

				if result.conn != nil {
					_ = result.conn.Close()
				}

				if result.response != nil {
					_ = result.response.Body.Close()
				}

				results <- result
			}()

			peerConn, err = listener.Accept()
			require.NoError(t, err)
			err = peerConn.SetReadDeadline(deadline)
			require.NoError(t, err)

			var hello [1]byte
			n, err := peerConn.Read(hello[:])
			require.NoError(t, err)
			require.Positive(t, n)

			if tt.cancelContext {
				cancel()
				deadline = time.Now().Add(tlsHandshakeTestTimeout)
			}

			var result handshakeResult
			select {
			case result = <-results:
			case <-time.After(time.Until(deadline)):
				t.Fatal("TLS handshake did not return before the watchdog")
			}

			require.True(t, time.Now().Before(deadline), "TLS handshake exceeded the watchdog")
			require.ErrorIs(t, result.err, tt.wantErr)
			require.Nil(t, result.conn)
			require.Nil(t, result.response)

			// Drain the ClientHello and require the peer to observe closure.
			err = peerConn.SetReadDeadline(time.Now().Add(tlsHandshakeTestTimeout))
			require.NoError(t, err)
			_, err = io.Copy(io.Discard, peerConn)
			if err != nil {
				var netErr net.Error
				require.True(t, errors.As(err, &netErr), "Unexpected peer read error: %v", err)
				require.False(t, netErr.Timeout(), "Peer did not observe the connection closing")
			}
		})
	}
}

func TestTLSHTTPClientHandshakeTimeoutDoesNotLimitResponse(t *testing.T) {
	handlerStarted := make(chan struct{})
	stop := make(chan struct{})
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		close(handlerStarted)
		timer := time.NewTimer(1500 * time.Millisecond)
		defer timer.Stop()

		select {
		case <-timer.C:
			_, _ = io.WriteString(w, "ok\n")
		case <-stop:
			return
		}
	}))

	ctx, cancel := context.WithCancel(context.Background())
	var transport *http.Transport
	var done chan struct{}
	t.Cleanup(func() {
		cancel()
		close(stop)
		server.CloseClientConnections()
		if transport != nil {
			transport.CloseIdleConnections()
		}

		serverDone := make(chan struct{})
		go func() {
			server.Close()
			close(serverDone)
		}()

		waitTLSHandshakeTestDone(t, done, "client worker")
		waitTLSHandshakeTestDone(t, serverDone, "TLS server")
	})

	cert := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw})
	httpClient, err := tlsHTTPClient(nil, "", "", "", string(cert), false, true, nil, nil)
	require.NoError(t, err)

	transport, ok := httpClient.Transport.(*http.Transport)
	require.True(t, ok)
	transport.Proxy = nil
	transport.TLSHandshakeTimeout = time.Second

	request, err := http.NewRequestWithContext(ctx, http.MethodGet, server.URL, nil)
	require.NoError(t, err)

	type responseResult struct {
		status int
		body   string
		err    error
	}

	results := make(chan responseResult, 1)
	deadline := time.Now().Add(tlsHandshakeTestTimeout)
	done = make(chan struct{})
	go func() {
		defer close(done)

		response, requestErr := httpClient.Do(request)
		result := responseResult{err: requestErr}
		if response != nil {
			result.status = response.StatusCode
			if requestErr == nil {
				body, readErr := io.ReadAll(response.Body)
				result.body = string(body)
				result.err = readErr
			}

			_ = response.Body.Close()
		}

		results <- result
	}()

	select {
	case <-handlerStarted:
	case <-time.After(time.Until(deadline)):
		t.Fatal("TLS server did not receive the request before the watchdog")
	}

	var result responseResult
	select {
	case result = <-results:
	case <-time.After(time.Until(deadline)):
		t.Fatal("HTTP response did not finish before the watchdog")
	}

	require.True(t, time.Now().Before(deadline), "HTTP response exceeded the watchdog")
	require.NoError(t, result.err)
	require.Equal(t, http.StatusOK, result.status)
	require.Equal(t, "ok\n", result.body)
}

func TestTLSHTTPClientIdenticalCertificateRefusal(t *testing.T) {
	serverCert := tlstest.TestingKeyPair(t)
	otherCert := tlstest.TestingAltKeyPair(t)
	tests := []struct {
		name     string
		expected string
		wantErr  string
	}{
		{
			name:     "mismatch",
			expected: string(otherCert.PublicKey()),
			wantErr:  "Remote certificate differs from expected",
		},
		{
			name:    "missing",
			wantErr: "Peer certificate wasn't provided",
		},
		{
			name:     "match",
			expected: string(serverCert.PublicKey()),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Keep finalization from hiding an unclosed refused connection.
			gcPercent := debug.SetGCPercent(-1)
			defer debug.SetGCPercent(gcPercent)

			httpClient, err := tlsHTTPClient(nil, "", "", "", tt.expected, false, true, nil, nil)
			require.NoError(t, err)

			transport, ok := httpClient.Transport.(*http.Transport)
			require.True(t, ok)

			listener, err := net.ListenTCP("tcp", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
			require.NoError(t, err)

			ctx, cancel := context.WithTimeout(context.Background(), tlsHandshakeTestTimeout)
			release := make(chan struct{})
			var peerConn net.Conn
			var done chan struct{}
			t.Cleanup(func() {
				cancel()
				close(release)
				_ = listener.Close()
				if peerConn != nil {
					_ = peerConn.Close()
				}

				waitTLSHandshakeTestDone(t, done, "client worker")
			})

			err = listener.SetDeadline(time.Now().Add(tlsHandshakeTestTimeout))
			require.NoError(t, err)

			type dialResult struct {
				conn net.Conn
				err  error
			}

			results := make(chan dialResult, 1)
			done = make(chan struct{})
			go func() {
				defer close(done)

				conn, err := transport.DialTLSContext(ctx, "tcp", listener.Addr().String())
				results <- dialResult{conn: conn, err: err}
				<-release
				if conn != nil {
					_ = conn.Close()
				}
			}()

			peerConn, err = listener.Accept()
			require.NoError(t, err)

			err = peerConn.SetDeadline(time.Now().Add(tlsHandshakeTestTimeout))
			require.NoError(t, err)

			peerTLS := tls.Server(peerConn, &tls.Config{Certificates: []tls.Certificate{serverCert.KeyPair()}})
			err = peerTLS.HandshakeContext(ctx)
			require.NoError(t, err)

			var result dialResult
			select {
			case result = <-results:
			case <-ctx.Done():
				t.Fatal("TLS dial did not return before the watchdog")
			}

			if tt.wantErr == "" {
				require.NoError(t, result.err)
				require.NotNil(t, result.conn)

				err = result.conn.SetWriteDeadline(time.Now().Add(tlsHandshakeTestTimeout))
				require.NoError(t, err)

				_, err = result.conn.Write([]byte{42})
				require.NoError(t, err)

				err = peerConn.SetReadDeadline(time.Now().Add(tlsHandshakeTestTimeout))
				require.NoError(t, err)

				var received [1]byte
				_, err = io.ReadFull(peerTLS, received[:])
				require.NoError(t, err)
				require.Equal(t, byte(42), received[0])
				return
			}

			require.EqualError(t, result.err, tt.wantErr)
			require.Nil(t, result.conn)

			err = peerConn.SetReadDeadline(time.Now().Add(time.Second))
			require.NoError(t, err)

			_, err = io.Copy(io.Discard, peerConn)
			if err != nil {
				var netErr net.Error
				require.True(t, errors.As(err, &netErr), "Unexpected peer read error: %v", err)
				require.False(t, netErr.Timeout(), "Peer did not observe the connection closing")
			}
		})
	}
}

func waitTLSHandshakeTestDone(t *testing.T, done <-chan struct{}, name string) {
	t.Helper()

	if done == nil {
		return
	}

	select {
	case <-done:
	case <-time.After(tlsHandshakeTestTimeout):
		t.Errorf("Timed out waiting for %s during cleanup", name)
	}
}
