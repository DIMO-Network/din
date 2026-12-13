package server

import (
	"crypto"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/mldsa"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/asn1"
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

// newTestCAWithCurve is newTestCA on a chosen curve, standing in for a second
// classical root.
func newTestCAWithCurve(t *testing.T, commonName string, curve elliptic.Curve) *testCA {
	t.Helper()
	key, err := ecdsa.GenerateKey(curve, rand.Reader)
	require.NoError(t, err)
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(2),
		Subject:               pkix.Name{CommonName: commonName},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	require.NoError(t, err)
	cert, err := x509.ParseCertificate(der)
	require.NoError(t, err)
	return &testCA{cert: cert, key: key, pem: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})}
}

// mldsa65RootPEM hand-assembles a self-signed ML-DSA-65 root (RFC 9881),
// because Go 1.27's crypto/x509 cannot create or verify ML-DSA certificates.
func mldsa65RootPEM(t *testing.T) []byte {
	t.Helper()
	key, err := mldsa.GenerateKey(mldsa.MLDSA65())
	require.NoError(t, err)

	oid := asn1.ObjectIdentifier{2, 16, 840, 1, 101, 3, 4, 3, 18} // id-ml-dsa-65
	algID := pkix.AlgorithmIdentifier{Algorithm: oid}
	name := pkix.Name{CommonName: "din test ML-DSA-65 root"}.ToRDNSequence()

	basicConstraints, err := asn1.Marshal(struct{ CA bool }{true})
	require.NoError(t, err)

	type spki struct {
		Algorithm pkix.AlgorithmIdentifier
		PublicKey asn1.BitString
	}
	type tbs struct {
		Version      int `asn1:"explicit,tag:0"`
		SerialNumber *big.Int
		SigAlg       pkix.AlgorithmIdentifier
		Issuer       pkix.RDNSequence
		Validity     struct{ NotBefore, NotAfter time.Time }
		Subject      pkix.RDNSequence
		PublicKey    spki
		Extensions   []pkix.Extension `asn1:"explicit,tag:3"`
	}
	body := tbs{
		Version:      2,
		SerialNumber: big.NewInt(3),
		SigAlg:       algID,
		Issuer:       name,
		Subject:      name,
		PublicKey: spki{
			Algorithm: algID,
			PublicKey: asn1.BitString{Bytes: key.PublicKey().Bytes(), BitLength: 8 * len(key.PublicKey().Bytes())},
		},
		Extensions: []pkix.Extension{{Id: asn1.ObjectIdentifier{2, 5, 29, 19}, Critical: true, Value: basicConstraints}},
	}
	body.Validity.NotBefore = time.Now().Add(-time.Hour).UTC().Truncate(time.Second)
	body.Validity.NotAfter = time.Now().Add(time.Hour).UTC().Truncate(time.Second)
	tbsDER, err := asn1.Marshal(body)
	require.NoError(t, err)

	sig, err := key.Sign(rand.Reader, tbsDER, crypto.Hash(0))
	require.NoError(t, err)
	certDER, err := asn1.Marshal(struct {
		TBS       asn1.RawValue
		SigAlg    pkix.AlgorithmIdentifier
		Signature asn1.BitString
	}{asn1.RawValue{FullBytes: tbsDER}, algID, asn1.BitString{Bytes: sig, BitLength: 8 * len(sig)}})
	require.NoError(t, err)
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: certDER})
}

func TestClientCAsBundleAcceptsBothRoots(t *testing.T) {
	dir := t.TempDir()
	rootA := newTestCA(t, "root A (P-256)")
	rootB := newTestCAWithCurve(t, "root B (P-384)", elliptic.P384())
	mldsaRoot := mldsa65RootPEM(t)

	// The mandatory second root is ML-DSA-65; the P-384 root additionally
	// proves a second root that Go can verify end to end.
	bundle := append(append(append([]byte{}, rootA.pem...), mldsaRoot...), rootB.pem...)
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

	t.Run("leaf from the second classical root connects", func(t *testing.T) {
		leaf := rootB.issue(t, testConnectionLicense, false)
		require.NoError(t, post(&leaf))
	})

	t.Run("leaf from an unrelated root is refused", func(t *testing.T) {
		rogue := newTestCA(t, "rogue CA")
		leaf := rogue.issue(t, testConnectionLicense, false)
		require.Error(t, post(&leaf))
	})

	t.Run("ML-DSA-65 leaf from the ML-DSA root connects", func(t *testing.T) {
		t.Skip("go.dev/issue/82536: Go 1.27 crypto/x509 and crypto/tls have no ML-DSA support " +
			"(x509.CreateCertificate rejects the key, ParseCertificate reports UnknownSignatureAlgorithm, " +
			"tls.Certificate cannot sign with it), so an ML-DSA leaf cannot be built or verified")
	})
}

func TestClientCAsBundleParsesMLDSARoot(t *testing.T) {
	t.Parallel()
	pool := x509.NewCertPool()
	require.True(t, pool.AppendCertsFromPEM(mldsa65RootPEM(t)), "a bundle holding an ML-DSA root must load")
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
