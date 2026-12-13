package server

import (
	"crypto/mldsa"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// mldsaCA is a throwaway ML-DSA-65 certificate authority.
type mldsaCA struct {
	cert *x509.Certificate
	key  *mldsa.PrivateKey
	pem  []byte
}

func newMLDSACA(t *testing.T, commonName string) *mldsaCA {
	t.Helper()
	key, err := mldsa.GenerateKey(mldsa.MLDSA65())
	require.NoError(t, err)
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(3),
		Subject:               pkix.Name{CommonName: commonName},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, key.PublicKey(), key)
	require.NoError(t, err)
	cert, err := x509.ParseCertificate(der)
	require.NoError(t, err)
	return &mldsaCA{cert: cert, key: key, pem: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})}
}

// issueClient creates an ML-DSA-65 client leaf signed by the CA.
func (ca *mldsaCA) issueClient(t *testing.T, commonName string) tls.Certificate {
	t.Helper()
	key, err := mldsa.GenerateKey(mldsa.MLDSA65())
	require.NoError(t, err)
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(time.Now().UnixNano()),
		Subject:      pkix.Name{CommonName: commonName},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, ca.cert, key.PublicKey(), ca.key)
	require.NoError(t, err)
	leaf, err := x509.ParseCertificate(der)
	require.NoError(t, err)
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key, Leaf: leaf}
}

func TestClientCAsBundleAcceptsBothRoots(t *testing.T) {
	dir := t.TempDir()
	rootA := newTestCA(t, "root A (P-256)")
	mldsaRoot := newMLDSACA(t, "root C (ML-DSA-65)")

	bundle := append(append([]byte{}, rootA.pem...), mldsaRoot.pem...)
	bundleFile := filepath.Join(dir, "bundle.crt")
	require.NoError(t, os.WriteFile(bundleFile, bundle, 0o600))

	serverCert := rootA.issue(t, "localhost", true)
	certFile, keyFile := writeCertFiles(t, dir, serverCert)
	cfg := ConnectionConfig{TLSCertFile: certFile, TLSKeyFile: keyFile, ClientCAFiles: []string{bundleFile}}
	baseURL := startConnectionServer(t, cfg, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))

	post := func(leaf *tls.Certificate) error {
		client := newMTLSClient(rootA, leaf)
		resp, err := client.Post(baseURL+"/", "application/json", strings.NewReader(`{}`))
		if err == nil {
			_ = resp.Body.Close()
		}
		return err
	}

	t.Run("leaf from the first root connects", func(t *testing.T) {
		leaf := rootA.issue(t, testConnectionLicense, false)
		require.NoError(t, post(&leaf))
	})

	t.Run("leaf from an unrelated root is refused", func(t *testing.T) {
		rogue := newTestCA(t, "rogue CA")
		leaf := rogue.issue(t, testConnectionLicense, false)
		require.Error(t, post(&leaf))
	})

	t.Run("ML-DSA-65 leaf from the ML-DSA root connects", func(t *testing.T) {
		leaf := mldsaRoot.issueClient(t, testConnectionLicense)
		require.NoError(t, post(&leaf))
	})
}

func TestNewConnectionServer_BadClientCAFile(t *testing.T) {
	t.Parallel()
	_, cfg := connectionTestSetup(t)
	dir := t.TempDir()

	for name, content := range map[string]string{
		"empty":    "",
		"garbage":  "not a certificate\n",
		"key only": "-----BEGIN PRIVATE KEY-----\nAAAA\n-----END PRIVATE KEY-----\n",
	} {
		t.Run(name, func(t *testing.T) {
			f := filepath.Join(dir, name+".crt")
			require.NoError(t, os.WriteFile(f, []byte(content), 0o600))
			bad := cfg
			bad.ClientCAFiles = []string{f}
			_, err := NewConnectionServer(bad, http.NotFoundHandler())
			require.ErrorContains(t, err, "no client CA certificates found")
		})
	}
}
