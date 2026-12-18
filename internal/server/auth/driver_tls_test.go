package auth

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/certificate"
	"github.com/lxc/incus/v7/internal/server/request"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/logger"
	"github.com/lxc/incus/v7/shared/tls/tlstest"
)

func tlsInheritanceRequest(t *testing.T, projects []string, restricted bool, certType string) (*certificate.Cache, *http.Request) {
	t.Helper()
	key := tlstest.TestingAltKeyPair(t)
	cache := &certificate.Cache{}
	cache.SetCertificates([]*api.Certificate{{
		Fingerprint: key.Fingerprint(),
		CertificatePut: api.CertificatePut{
			Name:        "inheritance",
			Type:        certType,
			Restricted:  restricted,
			Projects:    projects,
			Certificate: string(key.PublicKey()),
		},
	}})
	r := httptest.NewRequest(http.MethodGet, "/1.0/images?project=r", nil)
	ctx := context.WithValue(r.Context(), request.CtxUsername, key.Fingerprint())
	ctx = context.WithValue(ctx, request.CtxProtocol, api.AuthenticationMethodTLS)
	return cache, r.WithContext(ctx)
}

func TestTLSInheritanceMemo(t *testing.T) {
	for _, memo := range []bool{false, true} {
		name := "without-memo"
		if memo {
			name = "with-memo"
		}

		t.Run(name, func(t *testing.T) {
			cache, r := tlsInheritanceRequest(t, []string{"r"}, true, api.CertificateTypeClient)
			if memo {
				r = r.WithContext(WithInheritanceMemo(r.Context()))
			}

			type loadContextKey struct{}
			loadCtx := context.WithValue(context.Background(), loadContextKey{}, "operation")
			loads := 0
			var firstNames []string
			a, err := LoadAuthorizer(context.Background(), DriverTLS, logger.Log, cache, WithInheritanceFunc(func(ctx context.Context, names []string) (func(Object) bool, error) {
				require.Equal(t, "operation", ctx.Value(loadContextKey{}))
				loads++
				if firstNames == nil {
					firstNames = names
				}

				return func(Object) bool { return true }, nil
			}))
			require.NoError(t, err)
			object := ObjectImage("default", "image")
			for i := 0; i < 3; i++ {
				err = a.CheckPermission(loadCtx, r, object, EntitlementCanView)
				require.NoError(t, err)
				check, err := a.GetPermissionChecker(loadCtx, r, EntitlementCanView, ObjectTypeImage)
				require.NoError(t, err)
				before := loads
				require.True(t, check(object))
				require.Equal(t, before, loads)
			}

			want := 6
			if memo {
				want = 1
			}

			require.Equal(t, want, loads)
			firstNames[0] = "changed"
			err = a.CheckPermission(loadCtx, r, object, EntitlementCanView)
			require.NoError(t, err)
			if !memo {
				want++
			}

			require.Equal(t, want, loads)
			key := tlstest.TestingAltKeyPair(t)
			cert := cache.GetAPICertificate(key.Fingerprint())
			require.NotNil(t, cert)
			cert.Projects = []string{"r", "s"}
			cache.SetCertificates([]*api.Certificate{{CertificatePut: *cert, Fingerprint: key.Fingerprint()}})
			err = a.CheckPermission(loadCtx, r, object, EntitlementCanView)
			require.NoError(t, err)
			require.Equal(t, want+1, loads)
		})
	}
}

func TestTLSInheritanceCheckerEager(t *testing.T) {
	cache, r := tlsInheritanceRequest(t, []string{"r"}, true, api.CertificateTypeClient)
	loads := 0
	a, err := LoadAuthorizer(context.Background(), DriverTLS, logger.Log, cache, WithInheritanceFunc(func(context.Context, []string) (func(Object) bool, error) {
		loads++
		return func(Object) bool { return true }, nil
	}))
	require.NoError(t, err)
	err = a.CheckPermission(r.Context(), r, ObjectProfile("r", "own"), EntitlementCanView)
	require.NoError(t, err)
	require.Zero(t, loads)
	check, err := a.GetPermissionChecker(r.Context(), r, EntitlementCanView, ObjectTypeProfile)
	require.NoError(t, err)
	require.Equal(t, 1, loads)
	for i := 0; i < 3; i++ {
		require.True(t, check(ObjectProfile("default", "default")))
	}

	require.Equal(t, 1, loads)
}

func TestTLSInheritanceBypasses(t *testing.T) {
	for _, tc := range []struct {
		name        string
		projects    []string
		restricted  bool
		protocol    string
		certType    string
		object      Object
		entitlement Entitlement
	}{
		{"unrestricted", nil, false, "tls", api.CertificateTypeClient, ObjectImage("default", "image"), EntitlementCanView},
		{"unix", []string{"r"}, true, "unix", api.CertificateTypeClient, ObjectImage("default", "image"), EntitlementCanView},
		{"oidc", []string{"r"}, true, "oidc", api.CertificateTypeClient, ObjectImage("default", "image"), EntitlementCanView},
		{"default", []string{"r", "default"}, true, "tls", api.CertificateTypeClient, ObjectImage("default", "image"), EntitlementCanView},
		{"mutation", []string{"r"}, true, "tls", api.CertificateTypeClient, ObjectImage("default", "image"), EntitlementCanEdit},
		{"instance", []string{"r"}, true, "tls", api.CertificateTypeClient, ObjectInstance("default", "instance"), EntitlementCanView},
		{"empty", []string{}, true, "tls", api.CertificateTypeClient, ObjectImage("default", "image"), EntitlementCanView},
		{"metrics", []string{"r"}, true, "tls", api.CertificateTypeMetrics, ObjectServer(), EntitlementCanViewMetrics},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cache, r := tlsInheritanceRequest(t, tc.projects, tc.restricted, tc.certType)
			r = r.WithContext(context.WithValue(WithInheritanceMemo(r.Context()), request.CtxProtocol, tc.protocol))
			if tc.name == "empty" {
				r.URL.RawQuery = "all-projects=true"
			}

			loads := 0
			a, err := LoadAuthorizer(context.Background(), DriverTLS, logger.Log, cache, WithInheritanceFunc(func(context.Context, []string) (func(Object) bool, error) {
				loads++
				return nil, errors.New("Unexpected inheritance load")
			}))
			require.NoError(t, err)
			_ = a.CheckPermission(r.Context(), r, tc.object, tc.entitlement)
			check, err := a.GetPermissionChecker(r.Context(), r, tc.entitlement, tc.object.Type())
			require.NoError(t, err)
			_ = check(tc.object)
			require.Zero(t, loads)
		})
	}
}

func TestTLSInheritanceFailure(t *testing.T) {
	for _, mode := range []string{"nil-callback", "nil-checker", "error"} {
		t.Run(mode, func(t *testing.T) {
			cache, r := tlsInheritanceRequest(t, []string{"r"}, true, api.CertificateTypeClient)
			r = r.WithContext(WithInheritanceMemo(r.Context()))
			loads := 0
			var loader InheritanceFunc
			if mode != "nil-callback" {
				loader = func(context.Context, []string) (func(Object) bool, error) {
					loads++
					if mode == "error" {
						return nil, errors.New("Project lookup failed")
					}

					return nil, nil
				}
			}

			a, err := LoadAuthorizer(context.Background(), DriverTLS, logger.Log, cache, WithInheritanceFunc(loader))
			require.NoError(t, err)
			for i := 0; i < 3; i++ {
				err = a.CheckPermission(r.Context(), r, ObjectProfile("default", "default"), EntitlementCanView)
				require.True(t, api.StatusErrorCheck(err, http.StatusForbidden))
				require.Equal(t, mode != "error", IsDenied(err))
				check, err := a.GetPermissionChecker(r.Context(), r, EntitlementCanView, ObjectTypeProfile)
				if mode == "error" {
					require.True(t, api.StatusErrorCheck(err, http.StatusForbidden))
					require.False(t, IsDenied(err))
					require.Nil(t, check)
				} else {
					require.NoError(t, err)
					require.False(t, check(ObjectProfile("default", "default")))
				}
			}

			err = a.CheckPermission(r.Context(), r, ObjectProfile("r", "own"), EntitlementCanView)
			require.NoError(t, err)
			want := 1
			if mode == "nil-callback" {
				want = 0
			}

			require.Equal(t, want, loads)
		})
	}
}
