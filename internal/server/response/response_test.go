package response

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	incus "github.com/lxc/incus/v7/client"
)

// forwardedTestTimeout bounds every wait of the forwarded response tests.
const forwardedTestTimeout = 10 * time.Second

// errForwardedWrite is what a write to a client that went away returns.
var errForwardedWrite = errors.New("client went away")

// forwardedTestClient provides the two client calls that forwardedResponse.Render makes.
type forwardedTestClient struct {
	incus.InstanceServer

	address    string
	httpClient *http.Client
}

// GetConnectionInfo returns the address of the test target.
func (c *forwardedTestClient) GetConnectionInfo() (*incus.ConnectionInfo, error) {
	return &incus.ConnectionInfo{Addresses: []string{c.address}}, nil
}

// GetHTTPClient returns the HTTP client of the test.
func (c *forwardedTestClient) GetHTTPClient() (*http.Client, error) {
	return c.httpClient, nil
}

// trackingBody records whether a forwarded response body was closed.
type trackingBody struct {
	io.ReadCloser

	closed atomic.Bool
}

// Close records the close and closes the underlying body.
func (b *trackingBody) Close() error {
	b.closed.Store(true)

	return b.ReadCloser.Close()
}

// trackingRoundTripper wraps every response body in a trackingBody.
type trackingRoundTripper struct {
	base *http.Transport

	mu     sync.Mutex
	bodies []*trackingBody
}

// RoundTrip performs the request and tracks its response body.
func (rt *trackingRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := rt.base.RoundTrip(req)
	if err != nil {
		return nil, err
	}

	body := &trackingBody{ReadCloser: resp.Body}
	resp.Body = body

	rt.mu.Lock()
	rt.bodies = append(rt.bodies, body)
	rt.mu.Unlock()

	return resp, nil
}

func (rt *trackingRoundTripper) tracked() []*trackingBody {
	rt.mu.Lock()
	defer rt.mu.Unlock()

	return append([]*trackingBody(nil), rt.bodies...)
}

// forwardedFailingWriter is a ResponseWriter whose client went away.
type forwardedFailingWriter struct {
	header http.Header
}

// Header returns the response headers.
func (w *forwardedFailingWriter) Header() http.Header {
	return w.header
}

// Write fails like a write to a client that went away.
func (w *forwardedFailingWriter) Write([]byte) (int, error) {
	return 0, errForwardedWrite
}

// WriteHeader does nothing.
func (w *forwardedFailingWriter) WriteHeader(int) {}

// forwardedSignalWriter records the response and signals its first write.
type forwardedSignalWriter struct {
	*httptest.ResponseRecorder

	once    sync.Once
	written chan struct{}
}

// Write records the data and signals the first write.
func (w *forwardedSignalWriter) Write(p []byte) (int, error) {
	n, err := w.ResponseRecorder.Write(p)
	w.once.Do(func() { close(w.written) })

	return n, err
}

// forwardedTest is a target member behind a forwarded request, and the rendering of that request.
type forwardedTest struct {
	t *testing.T

	srv     *httptest.Server
	tracker *trackingRoundTripper

	// Closed by the cleanup to release a waiting target handler.
	stop chan struct{}

	// Closed by the target handler once it is running, and once its request context is done.
	entered   chan struct{}
	cancelled chan struct{}

	// Errors of the target handler itself.
	targetErrs chan error

	cancel context.CancelFunc
	result chan error
	done   chan struct{}
}

func newForwardedTest(t *testing.T) *forwardedTest {
	return &forwardedTest{
		t:          t,
		stop:       make(chan struct{}),
		entered:    make(chan struct{}),
		cancelled:  make(chan struct{}),
		targetErrs: make(chan error, 4),
	}
}

// holdingHandler sends headers and a prefix if asked, then waits for its request context or the cleanup.
func (ft *forwardedTest) holdingHandler(sendPrefix bool) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if sendPrefix {
			w.WriteHeader(http.StatusOK)

			_, err := w.Write([]byte("first bytes"))
			if err != nil {
				ft.targetErrs <- err
			}

			err = http.NewResponseController(w).Flush()
			if err != nil {
				ft.targetErrs <- err
			}
		}

		close(ft.entered)

		select {
		case <-r.Context().Done():
			close(ft.cancelled)
		case <-ft.stop:
		}
	}
}

// serve starts the target and registers the cleanup, which runs after the test's assertions.
func (ft *forwardedTest) serve(handler http.HandlerFunc) {
	ft.srv = httptest.NewServer(handler)
	ft.tracker = &trackingRoundTripper{base: &http.Transport{DisableKeepAlives: true}}

	ft.t.Cleanup(func() {
		close(ft.stop)

		if ft.cancel != nil {
			ft.cancel()
		}

		ft.srv.CloseClientConnections()

		if ft.done != nil {
			select {
			case <-ft.done:
			case <-time.After(forwardedTestTimeout):
				ft.t.Error("Render did not return during cleanup")
			}
		}

		for _, body := range ft.tracker.tracked() {
			_ = body.Close()
		}

		ft.tracker.base.CloseIdleConnections()
		ft.srv.Close()
	})
}

// incoming builds an incoming request whose context the test can cancel.
func (ft *forwardedTest) incoming(method string, target string, body io.Reader) *http.Request {
	ctx, cancel := context.WithCancel(context.Background())
	ft.cancel = cancel

	return httptest.NewRequestWithContext(ctx, method, target, body)
}

// render forwards the incoming request to the target in a goroutine.
func (ft *forwardedTest) render(incoming *http.Request, w http.ResponseWriter) {
	client := &forwardedTestClient{address: ft.srv.URL, httpClient: &http.Client{Transport: ft.tracker}}
	resp := ForwardedResponse(client, incoming)

	ft.result = make(chan error, 1)
	ft.done = make(chan struct{})

	go func() {
		defer close(ft.done)

		ft.result <- resp.Render(w)
	}()
}

func (ft *forwardedTest) requireClosed(ch <-chan struct{}, msg string) {
	ft.t.Helper()

	select {
	case <-ch:
	case <-time.After(forwardedTestTimeout):
		ft.t.Fatal(msg)
	}
}

func (ft *forwardedTest) requireResult() error {
	ft.t.Helper()

	select {
	case err := <-ft.result:
		return err
	case <-time.After(forwardedTestTimeout):
		ft.t.Fatal("Render did not return")
	}

	return nil
}

func (ft *forwardedTest) assertBodiesClosed() {
	ft.t.Helper()

	bodies := ft.tracker.tracked()
	require.Len(ft.t, bodies, 1)
	assert.True(ft.t, bodies[0].closed.Load(), "forwarded response body was not closed")
}

func (ft *forwardedTest) assertNoTargetErrors() {
	ft.t.Helper()

	select {
	case err := <-ft.targetErrs:
		ft.t.Errorf("Target handler failed: %v", err)
	default:
	}
}

// A failed client write must close the target body despite a live incoming context.
func TestForwardedResponseClosesBodyOnWriteError(t *testing.T) {
	ft := newForwardedTest(t)
	ft.serve(ft.holdingHandler(true))
	ft.render(ft.incoming(http.MethodGet, "/1.0/stream", nil), &forwardedFailingWriter{header: http.Header{}})

	err := ft.requireResult()
	require.ErrorIs(t, err, errForwardedWrite)

	ft.requireClosed(ft.entered, "target was not reached")
	ft.assertNoTargetErrors()
	ft.assertBodiesClosed()
	ft.requireClosed(ft.cancelled, "target request was not cancelled after the write to the client failed")
}

// A client that goes away before the target sent its headers must cancel the target's request.
func TestForwardedResponseCancelsBeforeHeaders(t *testing.T) {
	ft := newForwardedTest(t)
	ft.serve(ft.holdingHandler(false))
	ft.render(ft.incoming(http.MethodGet, "/1.0/stream", nil), httptest.NewRecorder())

	ft.requireClosed(ft.entered, "target was not reached")
	ft.cancel()

	ft.requireClosed(ft.cancelled, "target request was not cancelled with the incoming request")

	err := ft.requireResult()
	require.ErrorIs(t, err, context.Canceled)
	assert.Empty(t, ft.tracker.tracked())
}

// A client that goes away while the target is silent mid-stream must cancel the target's request.
func TestForwardedResponseCancelsSilentStream(t *testing.T) {
	ft := newForwardedTest(t)
	ft.serve(ft.holdingHandler(true))

	w := &forwardedSignalWriter{ResponseRecorder: httptest.NewRecorder(), written: make(chan struct{})}
	ft.render(ft.incoming(http.MethodGet, "/1.0/stream", nil), w)

	ft.requireClosed(w.written, "first bytes were not forwarded")
	ft.cancel()

	ft.requireClosed(ft.cancelled, "target request was not cancelled with the incoming request")

	err := ft.requireResult()
	require.ErrorIs(t, err, context.Canceled)

	ft.assertNoTargetErrors()
	ft.assertBodiesClosed()
	assert.Equal(t, "first bytes", w.Body.String())
}

// A successful forward passes the request and the response through unchanged and closes the forwarded body.
func TestForwardedResponseSuccessClosesBody(t *testing.T) {
	requestBody := []byte{0x00, 0x01, 0xfe, 0xff, 'i', 'n'}
	responseBody := []byte{0xff, 0x00, 0x10, 'o', 'u', 't'}

	type seenRequest struct {
		method        string
		uri           string
		header        string
		forwardedHost string
		body          []byte
	}

	seen := make(chan seenRequest, 1)

	ft := newForwardedTest(t)
	ft.serve(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			ft.targetErrs <- err
		}

		seen <- seenRequest{
			method:        r.Method,
			uri:           r.RequestURI,
			header:        r.Header.Get("X-Test-Request"),
			forwardedHost: r.Header.Get("X-Incus-forwarded-host"),
			body:          body,
		}

		w.Header().Set("X-Test-Reply", "yes")
		w.WriteHeader(http.StatusAccepted)

		_, err = w.Write(responseBody)
		if err != nil {
			ft.targetErrs <- err
		}
	})

	incoming := ft.incoming(http.MethodPost, "/1.0/instances/c1?project=p1&target=node2&value=a%2Fb", bytes.NewReader(requestBody))
	incoming.Header.Set("X-Test-Request", "value")

	rec := httptest.NewRecorder()
	ft.render(incoming, rec)

	err := ft.requireResult()
	require.NoError(t, err)

	var got seenRequest
	select {
	case got = <-seen:
	case <-time.After(forwardedTestTimeout):
		t.Fatal("target was not reached")
	}

	ft.assertNoTargetErrors()

	assert.Equal(t, http.MethodPost, got.method)
	assert.Equal(t, "/1.0/instances/c1?project=p1&target=node2&value=a%2Fb", got.uri)
	assert.Equal(t, "value", got.header)
	assert.Equal(t, incoming.Host, got.forwardedHost)
	assert.Equal(t, requestBody, got.body)

	assert.Equal(t, http.StatusAccepted, rec.Code)
	assert.Equal(t, "yes", rec.Header().Get("X-Test-Reply"))
	assert.Equal(t, responseBody, rec.Body.Bytes())

	ft.assertBodiesClosed()
}
