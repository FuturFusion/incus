package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	incus "github.com/lxc/incus/v7/client"
	"github.com/lxc/incus/v7/internal/server/auth"
	"github.com/lxc/incus/v7/internal/server/cluster"
	clusterRequest "github.com/lxc/incus/v7/internal/server/cluster/request"
	"github.com/lxc/incus/v7/internal/server/request"
	"github.com/lxc/incus/v7/internal/server/response"
	"github.com/lxc/incus/v7/shared/api"
	localtls "github.com/lxc/incus/v7/shared/tls"
	"github.com/lxc/incus/v7/shared/tls/tlstest"
)

// issue415RequestorHeaders are the headers in which a member states the requestor of a request it sends on.
var issue415RequestorHeaders = []string{request.HeaderForwardedUsername, request.HeaderForwardedProtocol, request.HeaderForwardedClaims, request.HeaderForwardedAddress}

// issue415Member serves guarded, forwarding and redirect endpoints through a mock daemon.
type issue415Member struct {
	d       *Daemon
	cert    *localtls.CertInfo
	address string

	member  string // Fingerprint of the member certificate.
	mallory string // Fingerprint of a client certificate restricted to project p1.
	admin   string // Fingerprint of an unrestricted client certificate.

	malloryCert *localtls.CertInfo

	mu         sync.Mutex
	header     http.Header // Headers of the last request to the guarded endpoint.
	calls      int         // Number of times the guarded endpoint ran.
	claims     any         // Forwarded claims in the context of the last guarded endpoint run.
	hopAddress string      // Peer address of the last request to the hop endpoint.
}

// issue415Certificate is a trust store entry for the given PEM certificate.
func issue415Certificate(t *testing.T, name string, certType string, restricted bool, certPEM []byte) *api.Certificate {
	t.Helper()

	block, _ := pem.Decode(certPEM)
	require.NotNil(t, block)

	cert, err := x509.ParseCertificate(block.Bytes)
	require.NoError(t, err)

	return &api.Certificate{
		Fingerprint: localtls.CertFingerprint(cert),
		CertificatePut: api.CertificatePut{
			Name:        name,
			Type:        certType,
			Restricted:  restricted,
			Projects:    []string{"p1"},
			Certificate: string(certPEM),
		},
	}
}

func issue415NewMember(t *testing.T) *issue415Member {
	t.Setenv("INCUS_DIR", t.TempDir())

	d, err := mockStartDaemon()
	require.NoError(t, err)
	t.Cleanup(func() { _ = d.Stop(context.Background(), unix.SIGQUIT) })

	m := &issue415Member{d: d, cert: tlstest.TestingKeyPair(t), malloryCert: tlstest.TestingAltKeyPair(t)}

	adminPEM, _, err := localtls.GenerateMemCert(true, false)
	require.NoError(t, err)

	member := issue415Certificate(t, "member", "server", false, m.cert.PublicKey())
	mallory := issue415Certificate(t, "mallory", "client", true, m.malloryCert.PublicKey())
	admin := issue415Certificate(t, "admin", "client", false, adminPEM)
	d.clientCerts.SetCertificates([]*api.Certificate{member, mallory, admin})
	m.member = member.Fingerprint
	m.mallory = mallory.Fingerprint
	m.admin = admin.Fingerprint

	mux := http.NewServeMux()
	d.createCmd(mux, "1.0", APIEndpoint{
		Path: "issue415",
		Get: APIEndpointAction{
			Handler: func(d *Daemon, r *http.Request) response.Response {
				m.mu.Lock()
				m.calls++
				m.claims = r.Context().Value(request.CtxForwardedClaims)
				m.mu.Unlock()

				return response.EmptySyncResponse
			},
			AccessHandler: allowPermission(auth.ObjectTypeServer, auth.EntitlementCanEdit),
		},
	})

	d.createCmd(mux, "1.0", APIEndpoint{
		Path: "issue415-hop",
		Get: APIEndpointAction{
			Handler: func(d *Daemon, r *http.Request) response.Response {
				m.mu.Lock()
				m.hopAddress = r.RemoteAddr
				m.mu.Unlock()

				client, err := cluster.Connect(m.address, m.cert, m.cert, r, true)
				if err != nil {
					return response.SmartError(err)
				}

				switch r.URL.Query().Get("via") {
				case "render":
					onward := r.Clone(r.Context())
					onward.URL.Path = "/1.0/issue415"
					onward.URL.RawQuery = ""

					return response.ForwardedResponse(client, onward)
				case "query":
					_, _, err = client.RawQuery(http.MethodGet, "/1.0/issue415", nil, "")
				case "websocket":
					var conn interface{ Close() error }
					conn, err = client.RawWebsocket("/issue415")
					if err == nil {
						_ = conn.Close()
					}
				}

				if err != nil {
					return response.SmartError(err)
				}

				return response.EmptySyncResponse
			},
			AccessHandler: allowAuthenticated,
		},
	})

	d.createCmd(mux, "1.0", APIEndpoint{
		Path: "issue415-redirect",
		Get: APIEndpointAction{
			Handler: func(d *Daemon, r *http.Request) response.Response {
				return response.SyncResponseRedirect("/1.0/issue415")
			},
			AccessHandler: allowAuthenticated,
		},
	})

	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/1.0/issue415" {
			m.mu.Lock()
			m.header = r.Header.Clone()
			m.mu.Unlock()
		}

		mux.ServeHTTP(w, r)
	}))

	server.TLS = &tls.Config{Certificates: []tls.Certificate{m.cert.KeyPair()}, ClientAuth: tls.RequestClientCert}
	server.StartTLS()
	t.Cleanup(server.Close)
	m.address = server.Listener.Addr().String()

	return m
}

// reset forgets what the guarded endpoint saw.
func (m *issue415Member) reset() {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.header = nil
	m.calls = 0
	m.claims = nil
	m.hopAddress = ""
}

// requestor returns the requestor header values of the last request to the guarded endpoint, by header name.
func (m *issue415Member) requestor() map[string][]string {
	m.mu.Lock()
	defer m.mu.Unlock()

	seen := map[string][]string{}
	for _, header := range issue415RequestorHeaders {
		values := m.header.Values(header)
		if values != nil {
			seen[header] = values
		}
	}

	return seen
}

// issue415ForwardedClaims returns the forwarded claims the guarded endpoint last saw in its context.
func (m *issue415Member) issue415ForwardedClaims() any {
	m.mu.Lock()
	defer m.mu.Unlock()

	return m.claims
}

// issue415HopAddress returns the peer address of the last request to the hop endpoint.
func (m *issue415Member) issue415HopAddress() string {
	m.mu.Lock()
	defer m.mu.Unlock()

	return m.hopAddress
}

// guardedCalls returns how often the guarded endpoint ran since the last reset.
func (m *issue415Member) guardedCalls() int {
	m.mu.Lock()
	defer m.mu.Unlock()

	return m.calls
}

// forward hands r on to the member the way a member forwards a client request, and returns the status code.
func (m *issue415Member) forward(t *testing.T, r *http.Request) int {
	t.Helper()

	m.reset()

	client, err := cluster.Connect(m.address, m.cert, m.cert, r, true)
	require.NoError(t, err)

	rec := httptest.NewRecorder()
	err = response.ForwardedResponse(client, r).Render(rec)
	require.NoError(t, err)

	return rec.Code
}

// query sends a request of the member's own to path through a cluster client made for r, and returns the status code.
func (m *issue415Member) query(t *testing.T, r *http.Request, path string, headers http.Header) int {
	t.Helper()

	m.reset()

	client, err := cluster.Connect(m.address, m.cert, m.cert, r, true)
	require.NoError(t, err)

	_, _, err = client.RawQueryWithHeaders(http.MethodGet, path, nil, "", headers)
	if err == nil {
		return http.StatusOK
	}

	code, ok := api.StatusErrorMatch(err)
	require.True(t, ok, "Unexpected error: %v", err)

	return code
}

// issue415Request builds a request with the given headers and, when present, authenticated identity.
func issue415Request(protocol string, username string, headers map[string]string) *http.Request {
	r := httptest.NewRequest(http.MethodGet, "/1.0/issue415", nil)
	r.RemoteAddr = "203.0.113.5:40000"
	for key, value := range headers {
		r.Header.Set(key, value)
	}

	if protocol == "" {
		return r
	}

	ctx := context.WithValue(r.Context(), request.CtxUsername, username)
	ctx = context.WithValue(ctx, request.CtxProtocol, protocol)

	return r.WithContext(ctx)
}

// TestClusterForwardedRequestorIssue415 checks authorization using the original requestor across cluster hops.
func TestClusterForwardedRequestorIssue415(t *testing.T) {
	m := issue415NewMember(t)

	mallory := map[string][]string{
		request.HeaderForwardedUsername: {m.mallory},
		request.HeaderForwardedProtocol: {api.AuthenticationMethodTLS},
		request.HeaderForwardedAddress:  {"203.0.113.5:40000"},
	}

	tests := []struct {
		name        string
		username    string
		headers     map[string]string
		wantCode    int
		wantHeaders map[string][]string
	}{
		{name: "restricted requestor", username: m.mallory, wantCode: http.StatusForbidden, wantHeaders: mallory},
		{name: "unrestricted requestor", username: m.admin, wantCode: http.StatusOK},
		{name: "client-set protocol unix", username: m.mallory, headers: map[string]string{request.HeaderForwardedProtocol: "unix"}, wantCode: http.StatusForbidden, wantHeaders: mallory},
		{name: "client-set protocol cluster", username: m.mallory, headers: map[string]string{request.HeaderForwardedProtocol: "cluster"}, wantCode: http.StatusForbidden, wantHeaders: mallory},
		{name: "client-set protocol oidc", username: m.mallory, headers: map[string]string{request.HeaderForwardedProtocol: api.AuthenticationMethodOIDC}, wantCode: http.StatusForbidden, wantHeaders: mallory},
		{name: "client-set empty protocol", username: m.mallory, headers: map[string]string{request.HeaderForwardedProtocol: ""}, wantCode: http.StatusForbidden, wantHeaders: mallory},
		{name: "client-set username of an unrestricted certificate", username: m.mallory, headers: map[string]string{request.HeaderForwardedUsername: m.admin, request.HeaderForwardedProtocol: api.AuthenticationMethodTLS}, wantCode: http.StatusForbidden, wantHeaders: mallory},
	}

	routes := []struct {
		name   string
		routes map[string]string
	}{
		{name: "default routes", routes: map[string]string{}},
		{name: "all routes to the tls driver", routes: map[string]string{"default": auth.DriverTLS}},
	}

	for _, route := range routes {
		require.NoError(t, m.d.authorizer.Configure(route.routes, nil, false))

		for _, tt := range tests {
			t.Run(route.name+"/"+tt.name, func(t *testing.T) {
				code := m.forward(t, issue415Request(api.AuthenticationMethodTLS, tt.username, tt.headers))
				assert.Equal(t, tt.wantCode, code)

				if tt.wantHeaders != nil {
					assert.Equal(t, tt.wantHeaders, m.requestor())
				}
			})
		}

		// A member that sends on a request another member forwarded to it states the original requestor, whichever way.
		for _, via := range []string{"render", "query", "websocket"} {
			t.Run(route.name+"/second hop by "+via, func(t *testing.T) {
				r := issue415Request(api.AuthenticationMethodTLS, m.mallory, map[string]string{request.HeaderForwardedProtocol: "unix"})
				r.URL.Path = "/1.0/issue415-hop"
				r.URL.RawQuery = "via=" + via

				assert.Equal(t, http.StatusForbidden, m.forward(t, r))
				assert.Equal(t, mallory, m.requestor())
				assert.Equal(t, 0, m.guardedCalls())
			})
		}
	}

	require.NoError(t, m.d.authorizer.Configure(map[string]string{}, nil, false))
}

// TestClusterForwardedHeadersIssue415 checks exactly which requestor headers a member sends for each kind of request.
func TestClusterForwardedHeadersIssue415(t *testing.T) {
	m := issue415NewMember(t)

	clientAddress := "203.0.113.5:40000"
	claimsJSON := `{"groups":["admins"],"sub":"jane"}`
	claims := map[string]any{"groups": []any{"admins"}, "sub": "jane"}

	t.Run("client-set address and claims on a TLS requestor", func(t *testing.T) {
		r := issue415Request(api.AuthenticationMethodTLS, m.mallory, map[string]string{
			request.HeaderForwardedAddress: "198.51.100.1:1",
			request.HeaderForwardedClaims:  `{"groups":["admins"]}`,
			"X-Issue415-Other":             "kept",
		})

		r.Host = "member-a.example:8443"

		assert.Equal(t, http.StatusForbidden, m.forward(t, r))
		assert.Equal(t, map[string][]string{
			request.HeaderForwardedUsername: {m.mallory},
			request.HeaderForwardedProtocol: {api.AuthenticationMethodTLS},
			request.HeaderForwardedAddress:  {clientAddress},
		}, m.requestor())

		// Other headers still reach the member, and the forwarded host is the one the forwarding member saw.
		m.mu.Lock()
		assert.Equal(t, []string{"kept"}, m.header.Values("X-Issue415-Other"))
		assert.Equal(t, []string{"member-a.example:8443"}, m.header.Values("X-Incus-forwarded-host"))
		m.mu.Unlock()
	})

	t.Run("unix requestor", func(t *testing.T) {
		r := issue415Request("unix", "root", nil)
		r.RemoteAddr = "@"

		assert.Equal(t, http.StatusOK, m.forward(t, r))
		assert.Equal(t, map[string][]string{
			request.HeaderForwardedUsername: {"root"},
			request.HeaderForwardedProtocol: {"unix"},
			request.HeaderForwardedAddress:  {"@"},
		}, m.requestor())
	})

	oidcRequest := func() *http.Request {
		r := issue415Request(api.AuthenticationMethodOIDC, "jane", map[string]string{request.HeaderForwardedClaims: `{"groups":["other"]}`})
		return r.WithContext(context.WithValue(r.Context(), request.CtxClaims, claims))
	}

	oidc := map[string][]string{
		request.HeaderForwardedUsername: {"jane"},
		request.HeaderForwardedProtocol: {api.AuthenticationMethodOIDC},
		request.HeaderForwardedClaims:   {claimsJSON},
		request.HeaderForwardedAddress:  {clientAddress},
	}

	t.Run("OIDC requestor", func(t *testing.T) {
		assert.Equal(t, http.StatusOK, m.forward(t, oidcRequest()))
		assert.Equal(t, oidc, m.requestor())
		assert.Equal(t, claims, m.issue415ForwardedClaims())
	})

	t.Run("OIDC requestor on the second hop", func(t *testing.T) {
		r := oidcRequest()
		r.URL.Path = "/1.0/issue415-hop"
		r.URL.RawQuery = "via=query"

		assert.Equal(t, http.StatusOK, m.forward(t, r))
		assert.Equal(t, oidc, m.requestor())
		assert.Equal(t, claims, m.issue415ForwardedClaims())
	})

	t.Run("unauthenticated request", func(t *testing.T) {
		r := issue415Request("", "", map[string]string{
			request.HeaderForwardedUsername: m.admin,
			request.HeaderForwardedProtocol: api.AuthenticationMethodTLS,
			request.HeaderForwardedClaims:   `{"groups":["admins"]}`,
		})

		m.forward(t, r)
		assert.Equal(t, map[string][]string{request.HeaderForwardedAddress: {clientAddress}}, m.requestor())
	})

	t.Run("client without a request", func(t *testing.T) {
		headers := http.Header{}
		for _, header := range issue415RequestorHeaders {
			headers.Set(header, "pre-seeded")
		}

		assert.Equal(t, http.StatusOK, m.query(t, nil, "/1.0/issue415", headers))
		assert.Empty(t, m.requestor())
	})

	t.Run("member request without a requestor sent on", func(t *testing.T) {
		assert.Equal(t, http.StatusOK, m.query(t, nil, "/1.0/issue415-hop?via=query", nil))

		seen := m.requestor()
		hopAddress := m.issue415HopAddress()
		require.NotEmpty(t, hopAddress)
		assert.Equal(t, []string{m.member}, seen[request.HeaderForwardedUsername])
		assert.Equal(t, []string{"cluster"}, seen[request.HeaderForwardedProtocol])
		assert.Equal(t, []string{hopAddress}, seen[request.HeaderForwardedAddress])
		assert.Empty(t, seen[request.HeaderForwardedClaims])
	})

	t.Run("user request handed over as a notification", func(t *testing.T) {
		r := issue415Request(api.AuthenticationMethodTLS, m.mallory, map[string]string{request.HeaderForwardedProtocol: "unix"})
		r.Header.Set("User-Agent", clusterRequest.UserAgentNotifier)

		assert.Equal(t, http.StatusForbidden, m.forward(t, r))
		assert.Equal(t, []string{m.mallory}, m.requestor()[request.HeaderForwardedUsername])
	})

	t.Run("redirected request", func(t *testing.T) {
		r := issue415Request(api.AuthenticationMethodTLS, m.mallory, nil)

		assert.Equal(t, http.StatusForbidden, m.query(t, r, "/1.0/issue415-redirect", nil))
		assert.Equal(t, map[string][]string{
			request.HeaderForwardedUsername: {m.mallory},
			request.HeaderForwardedProtocol: {api.AuthenticationMethodTLS},
			request.HeaderForwardedAddress:  {clientAddress},
		}, m.requestor())
	})
}

// TestClusterForwardedReceiverIssue415 checks requestor headers sent without the cluster proxy.
func TestClusterForwardedReceiverIssue415(t *testing.T) {
	m := issue415NewMember(t)

	connect := func(cert *localtls.CertInfo) *http.Client {
		client, err := incus.ConnectIncus("https://"+m.address, &incus.ConnectionArgs{
			TLSServerCert:        string(m.cert.PublicKey()),
			TLSClientCert:        string(cert.PublicKey()),
			TLSClientKey:         string(cert.PrivateKey()),
			IdenticalCertificate: true,
			SkipGetServer:        true,
		})
		require.NoError(t, err)

		httpClient, err := client.GetHTTPClient()
		require.NoError(t, err)

		return httpClient
	}

	memberClient := connect(m.cert)
	malloryClient := connect(m.malloryCert)

	send := func(t *testing.T, client *http.Client, headers http.Header) (int, string) {
		t.Helper()

		m.reset()

		req, err := http.NewRequest(http.MethodGet, "https://"+m.address+"/1.0/issue415", nil)
		require.NoError(t, err)

		for key, values := range headers {
			req.Header[key] = values
		}

		resp, err := client.Do(req)
		require.NoError(t, err)

		defer func() { _ = resp.Body.Close() }()

		body, err := io.ReadAll(resp.Body)
		require.NoError(t, err)

		return resp.StatusCode, string(body)
	}

	single := func() http.Header {
		return http.Header{
			request.HeaderForwardedUsername: {m.mallory},
			request.HeaderForwardedProtocol: {api.AuthenticationMethodTLS},
			request.HeaderForwardedAddress:  {"203.0.113.5:40000"},
		}
	}

	claims := `{"groups":["admins"]}`

	tests := []struct {
		name       string
		headers    func() http.Header
		wantHeader string // The header a 400 names; empty for the ordinary decision.
		wantCode   int
	}{
		{name: "two usernames", headers: func() http.Header {
			h := single()
			h[request.HeaderForwardedUsername] = []string{m.admin, m.mallory}
			return h
		}, wantHeader: request.HeaderForwardedUsername},
		{name: "two protocols", headers: func() http.Header {
			h := single()
			h[request.HeaderForwardedProtocol] = []string{"unix", api.AuthenticationMethodTLS}
			return h
		}, wantHeader: request.HeaderForwardedProtocol},
		{name: "two claims", headers: func() http.Header {
			h := single()
			h[request.HeaderForwardedProtocol] = []string{api.AuthenticationMethodOIDC}
			h[request.HeaderForwardedClaims] = []string{claims, claims}
			return h
		}, wantHeader: request.HeaderForwardedClaims},
		{name: "two addresses", headers: func() http.Header {
			h := single()
			h[request.HeaderForwardedAddress] = []string{"198.51.100.1:1", "203.0.113.5:40000"}
			return h
		}, wantHeader: request.HeaderForwardedAddress},
		{name: "empty first protocol", headers: func() http.Header {
			h := single()
			h[request.HeaderForwardedProtocol] = []string{"", api.AuthenticationMethodTLS}
			return h
		}, wantHeader: request.HeaderForwardedProtocol},
		{name: "identical usernames", headers: func() http.Header {
			h := single()
			h[request.HeaderForwardedUsername] = []string{m.mallory, m.mallory}
			return h
		}, wantHeader: request.HeaderForwardedUsername},
		{name: "second hop of a member without the fix", headers: func() http.Header {
			return http.Header{
				request.HeaderForwardedUsername: {m.mallory, m.member},
				request.HeaderForwardedProtocol: {api.AuthenticationMethodTLS, "cluster"},
				request.HeaderForwardedAddress:  {"203.0.113.5:40000", "192.0.2.10:8443"},
			}
		}, wantHeader: request.HeaderForwardedUsername},
		{name: "one requestor", headers: single, wantCode: http.StatusForbidden},
		{name: "no requestor", headers: func() http.Header { return http.Header{} }, wantCode: http.StatusOK},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			code, body := send(t, memberClient, tt.headers())

			if tt.wantHeader != "" {
				assert.Equal(t, http.StatusBadRequest, code)
				assert.Contains(t, body, tt.wantHeader)
				assert.Equal(t, 0, m.guardedCalls())
				return
			}

			assert.Equal(t, tt.wantCode, code)
		})
	}

	t.Run("claims of a TLS requestor", func(t *testing.T) {
		code, _ := send(t, memberClient, http.Header{
			request.HeaderForwardedUsername: {m.admin},
			request.HeaderForwardedProtocol: {api.AuthenticationMethodTLS},
			request.HeaderForwardedClaims:   {claims},
		})

		assert.Equal(t, http.StatusOK, code)
		assert.Equal(t, 1, m.guardedCalls())
		assert.Nil(t, m.issue415ForwardedClaims())
	})

	t.Run("claims of an OIDC requestor", func(t *testing.T) {
		code, _ := send(t, memberClient, http.Header{
			request.HeaderForwardedUsername: {"jane"},
			request.HeaderForwardedProtocol: {api.AuthenticationMethodOIDC},
			request.HeaderForwardedClaims:   {claims},
		})

		assert.Equal(t, http.StatusOK, code)
		assert.Equal(t, map[string]any{"groups": []any{"admins"}}, m.issue415ForwardedClaims())
	})

	t.Run("client with duplicated requestor headers", func(t *testing.T) {
		code, _ := send(t, malloryClient, http.Header{
			request.HeaderForwardedUsername: {m.admin, m.admin},
			request.HeaderForwardedProtocol: {"unix", "unix"},
		})

		assert.Equal(t, http.StatusForbidden, code)
	})
}
