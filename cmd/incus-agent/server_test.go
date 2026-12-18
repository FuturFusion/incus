package main

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"math/big"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestBug128AuthenticatePinnedFutureCertificate(t *testing.T) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}

	newCertificate := func(serial int64, notBefore, notAfter time.Time) *x509.Certificate {
		t.Helper()

		template := &x509.Certificate{
			SerialNumber: big.NewInt(serial),
			NotBefore:    notBefore,
			NotAfter:     notAfter,
		}

		der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
		if err != nil {
			t.Fatal(err)
		}

		cert, err := x509.ParseCertificate(der)
		if err != nil {
			t.Fatal(err)
		}

		return cert
	}

	now := time.Now()
	future := newCertificate(1, now.Add(time.Hour), now.Add(2*time.Hour))
	other := newCertificate(2, now.Add(time.Hour), now.Add(2*time.Hour))
	expired := newCertificate(3, now.Add(-2*time.Hour), now.Add(-time.Hour))
	valid := newCertificate(4, now.Add(-time.Hour), now.Add(time.Hour))

	tests := []struct {
		name  string
		pin   *x509.Certificate
		peer  *x509.Certificate
		noTLS bool
		want  bool
	}{
		{name: "future", pin: future, peer: future, want: true},
		{name: "other", pin: future, peer: other},
		{name: "expired", pin: expired, peer: expired},
		{name: "no peer", pin: future},
		{name: "nil TLS", pin: future, noTLS: true},
		{name: "valid", pin: valid, peer: valid, want: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			defer func() {
				recovered := recover()
				if recovered != nil {
					t.Errorf("authenticate panicked: %v", recovered)
				}
			}()

			req := httptest.NewRequest(http.MethodGet, "/1.0", nil)
			if !tt.noTLS {
				req.TLS = &tls.ConnectionState{}
				if tt.peer != nil {
					req.TLS.PeerCertificates = []*x509.Certificate{tt.peer}
				}
			}

			got := authenticate(req, tt.pin)
			if got != tt.want {
				t.Errorf("authenticate returned %t, want %t", got, tt.want)
			}
		})
	}

	t.Run("router", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/1.0", nil)
		req.TLS = &tls.ConnectionState{PeerCertificates: []*x509.Certificate{future}}
		rec := httptest.NewRecorder()
		srv := restServer(nil, future, false, newDaemon(false, false, ""))
		srv.Handler.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("GET /1.0 returned %d: %s", rec.Code, rec.Body.String())
		}
	})
}
