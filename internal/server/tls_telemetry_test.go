package server

import (
	"crypto/tls"
	"net/http"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

func tlsRequestCount(version, group string) float64 {
	return testutil.ToFloat64(tlsRequests.WithLabelValues(version, group))
}

func TestConnectionServer_TLSTelemetry(t *testing.T) {
	ca, cfg := connectionTestSetup(t)
	baseURL := startConnectionServer(t, cfg, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	clientCert := ca.issue(t, testConnectionLicense, false)

	do := func(t *testing.T, maxVersion uint16) {
		t.Helper()
		client := newMTLSClient(ca, &clientCert)
		client.Transport.(*http.Transport).TLSClientConfig.MaxVersion = maxVersion
		resp, err := client.Post(baseURL+"/", "application/json", strings.NewReader(`{}`))
		require.NoError(t, err)
		_ = resp.Body.Close()
		require.Equal(t, http.StatusOK, resp.StatusCode)
	}

	t.Run("TLS 1.3 default groups negotiate the hybrid", func(t *testing.T) {
		before := tlsRequestCount("1.3", "X25519MLKEM768")
		do(t, 0)
		require.InDelta(t, before+1, tlsRequestCount("1.3", "X25519MLKEM768"), 0)
	})

	t.Run("TLS 1.2 client is labelled 1.2 with a classical curve", func(t *testing.T) {
		var before float64
		for _, g := range []string{"X25519", "CurveP256", "CurveP384", "CurveP521"} {
			before += tlsRequestCount("1.2", g)
		}
		do(t, tls.VersionTLS12)
		var after float64
		for _, g := range []string{"X25519", "CurveP256", "CurveP384", "CurveP521"} {
			after += tlsRequestCount("1.2", g)
		}
		require.InDelta(t, before+1, after, 0)
	})
}

func TestTLSLabels(t *testing.T) {
	t.Parallel()
	require.Equal(t, "1.2", tlsVersionLabel(tls.VersionTLS12))
	require.Equal(t, "1.3", tlsVersionLabel(tls.VersionTLS13))
	require.Equal(t, "other", tlsVersionLabel(tls.VersionTLS10))
	require.Equal(t, "X25519MLKEM768", tlsGroupLabel(&tls.ConnectionState{CurveID: tls.X25519MLKEM768}))
	require.Equal(t, "other", tlsGroupLabel(&tls.ConnectionState{CurveID: tls.CurveID(0xfeed)}))
	require.Equal(t, "none", tlsGroupLabel(nil))
}
