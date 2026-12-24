package tls

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// A replaced revocation list is used without loading the certificate again.
func TestCRLReload(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "ca.crl")

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)

	ca := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "ca"}, SubjectKeyId: []byte{1}, IsCA: true, KeyUsage: x509.KeyUsageCRLSign, BasicConstraintsValid: true}
	start := time.Now().Add(-time.Hour)

	write := func(number int64) {
		der, err := x509.CreateRevocationList(rand.Reader, &x509.RevocationList{Number: big.NewInt(number), ThisUpdate: start, NextUpdate: start.Add(24 * time.Hour)}, ca, key)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: "X509 CRL", Bytes: der}), 0o600))
		modTime := start.Add(time.Duration(number) * time.Minute)
		require.NoError(t, os.Chtimes(path, modTime, modTime))
	}

	info, err := KeyPairAndCA(dir, "test", CertServer, true)
	require.NoError(t, err)
	require.Nil(t, info.CRL())

	write(1)
	require.Equal(t, int64(1), info.CRL().Number.Int64())

	write(2)
	require.Equal(t, int64(2), info.CRL().Number.Int64())

	// Neither a broken nor a missing file drops the list.
	require.NoError(t, os.WriteFile(path, []byte("broken"), 0o600))
	require.Equal(t, int64(2), info.CRL().Number.Int64())
	require.NoError(t, os.Remove(path))
	require.Equal(t, int64(2), info.CRL().Number.Int64())

	write(3)
	require.Equal(t, int64(3), info.CRL().Number.Int64())

	// A broken file still fails the first load.
	require.NoError(t, os.WriteFile(path, []byte("broken"), 0o600))
	_, err = KeyPairAndCA(dir, "test", CertServer, true)
	require.Error(t, err)
}
