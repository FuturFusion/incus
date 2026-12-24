package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/auth"
	"github.com/lxc/incus/v7/internal/server/project"
	"github.com/lxc/incus/v7/internal/server/request"
	"github.com/lxc/incus/v7/internal/server/response"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/logger"
	"github.com/lxc/incus/v7/shared/tls/tlstest"
)

func TestAuthorizationContext(t *testing.T) {
	for _, tc := range []struct {
		protocol  string
		forwarded string
		memo      bool
	}{
		{"tls", "", true},
		{"cluster", "tls", true},
		{"unix", "", false},
		{"oidc", "", false},
		{"cluster", "", false},
		{"cluster", "unix", false},
		{"cluster", "oidc", false},
		{"cluster", "cluster", false},
		{"unix", "tls", false},
	} {
		t.Run(tc.protocol+"/"+tc.forwarded, func(t *testing.T) {
			ctx := context.Background()
			got := authorizationContext(ctx, tc.protocol, tc.forwarded)
			require.Equal(t, tc.memo, got != ctx)
		})
	}
}

func (s *issue473AuthorizationSuite) TestInheritanceLoader() {
	issue473Projects(s.T(), s.d)
	object := auth.ObjectProfile("default", "default")
	empty := &Daemon{}
	check, err := empty.inheritanceChecker(context.Background(), nil)
	s.Require().NoError(err)
	s.False(check(object))
	for _, tc := range []struct {
		name     string
		projects []string
		want     bool
	}{
		{"missing", []string{"missing473"}, false},
		{"own-and-missing", []string{"own", "missing473"}, false},
		{"own-and-inherited", []string{"own", "inherit"}, true},
	} {
		s.Run(tc.name, func() {
			check, err := s.d.inheritanceChecker(context.Background(), tc.projects)
			s.Require().NoError(err)
			s.Equal(tc.want, check(object))
		})
	}
}

func (s *issue473AuthorizationSuite) TestInheritanceMemoConsumers() {
	issue473Projects(s.T(), s.d)
	r := issue473TLSRequest(s.T(), s.d, http.MethodGet, "/1.0/networks?project=own", nil, []string{"own", "inherit"}, true)
	r = r.WithContext(auth.WithInheritanceMemo(r.Context()))
	loads := 0
	router, err := auth.NewRouter(context.Background(), logger.Log, s.d.clientCerts, auth.WithInheritanceFunc(func(ctx context.Context, names []string) (func(auth.Object) bool, error) {
		loads++
		return s.d.inheritanceChecker(ctx, names)
	}))
	s.Require().NoError(err)
	st := s.d.State()
	st.Authorizer = router
	reqProjects, err := networkRequestProjects(st, r, nil, true)
	s.Require().NoError(err)
	for i := 0; i < 4; i++ {
		entries := []string{"/1.0/profiles/default?project=default", "/1.0/networks/br-shared?project=default"}
		s.ElementsMatch(entries, project.FilterUsedBy(router, r, entries))
		visible, err := canAccessNetwork(st, r, "default", reqProjects, fmt.Sprintf("br-%d", i), true)
		s.Require().NoError(err)
		s.True(visible)
	}

	s.Equal(1, loads)
}

func (s *issue473AuthorizationSuite) TestInheritanceMemoRequestEntry() {
	issue473Projects(s.T(), s.d)
	clientKey := tlstest.TestingAltKeyPair(s.T())
	serverKey := tlstest.TestingKeyPair(s.T())
	clientCert, err := clientKey.PublicKeyX509()
	s.Require().NoError(err)
	serverCert, err := serverKey.PublicKeyX509()
	s.Require().NoError(err)
	s.d.clientCerts.SetCertificates([]*api.Certificate{
		{
			Fingerprint: clientKey.Fingerprint(),
			CertificatePut: api.CertificatePut{
				Name:        "issue473-client",
				Type:        api.CertificateTypeClient,
				Restricted:  true,
				Projects:    []string{"own", "inherit"},
				Certificate: string(clientKey.PublicKey()),
			},
		},
		{
			Fingerprint: serverKey.Fingerprint(),
			CertificatePut: api.CertificatePut{
				Name:        "issue473-member",
				Type:        api.CertificateTypeServer,
				Certificate: string(serverKey.PublicKey()),
			},
		},
	})
	loads := 0
	router, err := auth.NewRouter(context.Background(), logger.Log, s.d.clientCerts, auth.WithInheritanceFunc(func(ctx context.Context, names []string) (func(auth.Object) bool, error) {
		loads++
		return s.d.inheritanceChecker(ctx, names)
	}))
	s.Require().NoError(err)
	previous := s.d.authorizer
	s.d.authorizer = router
	defer func() { s.d.authorizer = previous }()

	mux := http.NewServeMux()
	s.d.createCmd(mux, "1.0", APIEndpoint{
		Path: "issue473-memo",
		Get: APIEndpointAction{
			AccessHandler: allowAuthenticated,
			Handler: func(d *Daemon, r *http.Request) response.Response {
				object := auth.ObjectProfile("default", "default")
				for i := 0; i < 3; i++ {
					err := d.authorizer.CheckPermission(r.Context(), r, object, auth.EntitlementCanView)
					if err != nil {
						return response.SmartError(err)
					}

					check, err := d.authorizer.GetPermissionChecker(r.Context(), r, auth.EntitlementCanView, auth.ObjectTypeProfile)
					if err != nil {
						return response.SmartError(err)
					}

					if !check(object) {
						return response.Forbidden(errors.New("Inherited profile denied"))
					}
				}

				return response.EmptySyncResponse
			},
		},
	})
	for _, tc := range []struct {
		name      string
		peer      *x509.Certificate
		forwarded bool
	}{
		{"direct-tls", clientCert, false},
		{"forwarded-tls", serverCert, true},
	} {
		s.Run(tc.name, func() {
			r := httptest.NewRequest(http.MethodGet, "/1.0/issue473-memo?project=own", nil)
			r.TLS = &tls.ConnectionState{PeerCertificates: []*x509.Certificate{tc.peer}}
			if tc.forwarded {
				r.Header.Set(request.HeaderForwardedUsername, clientKey.Fingerprint())
				r.Header.Set(request.HeaderForwardedProtocol, api.AuthenticationMethodTLS)
				r.Header.Set(request.HeaderForwardedAddress, "192.0.2.10:1234")
			}

			before := loads
			w := httptest.NewRecorder()
			mux.ServeHTTP(w, r)
			s.Equal(http.StatusOK, w.Code, w.Body.String())
			s.Equal(1, loads-before)
		})
	}
}
