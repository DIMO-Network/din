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

	for name, c := range map[string]struct{ content, wantErr string }{
		"empty":    {"", "no client CA certificates found"},
		"garbage":  {"not a certificate\n", "no client CA certificates found"},
		"key only": {"-----BEGIN PRIVATE KEY-----\nAAAA\n-----END PRIVATE KEY-----\n", "not a CERTIFICATE"},
	} {
		t.Run(name, func(t *testing.T) {
			f := filepath.Join(dir, name+".crt")
			require.NoError(t, os.WriteFile(f, []byte(c.content), 0o600))
			bad := cfg
			bad.ClientCAFiles = []string{f}
			_, err := NewConnectionServer(bad, http.NotFoundHandler())
			require.ErrorContains(t, err, c.wantErr)
			require.ErrorContains(t, err, f)
		})
	}
}

// A bundle with one good root and one corrupt block must fail at startup. AppendCertsFromPEM (and
// pem.Decode itself) silently skip a corrupt block, so a typo in the ML-DSA root appended next to
// the P-256 root would otherwise start fine and refuse every ML-DSA device.
func TestNewConnectionServer_CorruptCertInBundle(t *testing.T) {
	t.Parallel()
	ca, cfg := connectionTestSetup(t)
	second := newMLDSACA(t, "root C (ML-DSA-65)")
	body := strings.TrimSuffix(strings.TrimPrefix(string(second.pem), "-----BEGIN CERTIFICATE-----\n"), "-----END CERTIFICATE-----\n")
	dir := t.TempDir()

	for name, corrupt := range map[string]string{
		"DER is not a certificate": "-----BEGIN CERTIFICATE-----\nbm90IGEgY2VydGlmaWNhdGU=\n-----END CERTIFICATE-----\n",
		"bad base64":               "-----BEGIN CERTIFICATE-----\n!!!" + body[3:] + "-----END CERTIFICATE-----\n",
		"typo in BEGIN line":       "-----BEGIN CERTIFICATE----\n" + body + "-----END CERTIFICATE-----\n",
		"4-dash BEGIN marker":      "----BEGIN CERTIFICATE-----\n" + body + "-----END CERTIFICATE-----\n",
		"deleted BEGIN line":       body + "-----END CERTIFICATE-----\n",
		"lowercase BEGIN marker":   "-----Begin CERTIFICATE-----\n" + body + "-----END CERTIFICATE-----\n",
		"missing END line":         "-----BEGIN CERTIFICATE-----\n" + body,
		"truncated body":           "-----BEGIN CERTIFICATE-----\n" + body[:len(body)/2] + "\n-----END CERTIFICATE-----\n",
	} {
		t.Run(name, func(t *testing.T) {
			f := filepath.Join(dir, strings.ReplaceAll(name, " ", "-")+".crt")
			bundle := append(append([]byte{}, ca.pem...), corrupt...)
			require.NoError(t, os.WriteFile(f, bundle, 0o600))
			bad := cfg
			bad.ClientCAFiles = []string{f}
			_, err := NewConnectionServer(bad, http.NotFoundHandler())
			require.Error(t, err)
			require.ErrorContains(t, err, f)
		})
	}

	t.Run("both roots intact still loads", func(t *testing.T) {
		f := filepath.Join(dir, "good.crt")
		require.NoError(t, os.WriteFile(f, append(append([]byte{}, ca.pem...), second.pem...), 0o600))
		good := cfg
		good.ClientCAFiles = []string{f}
		_, err := NewConnectionServer(good, http.NotFoundHandler())
		require.NoError(t, err)
	})
}
