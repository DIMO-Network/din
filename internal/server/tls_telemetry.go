package server

import (
	"crypto/tls"
	"net/http"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// tlsRequests counts requests on the mTLS connection port by negotiated TLS
// version and key-exchange group. It measures what devices and oracles really
// negotiate, so the post-quantum program can decide about TLS 1.2 with data.
// Cardinality is bounded: version is one of 1.2, 1.3, other; group is one of
// the key-exchange groups in knownGroups, "other", or "none".
var tlsRequests = promauto.NewCounterVec(prometheus.CounterOpts{
	Name: "din_tls_requests_total",
	Help: "Requests on the connection port by negotiated TLS version and key-exchange group.",
}, []string{"version", "group"})

// knownGroups are the groups Go can negotiate; anything else is labelled "other".
var knownGroups = map[tls.CurveID]struct{}{
	tls.CurveP256:          {},
	tls.CurveP384:          {},
	tls.CurveP521:          {},
	tls.X25519:             {},
	tls.X25519MLKEM768:     {},
	tls.SecP256r1MLKEM768:  {},
	tls.SecP384r1MLKEM1024: {},
}

func tlsVersionLabel(v uint16) string {
	switch v {
	case tls.VersionTLS12:
		return "1.2"
	case tls.VersionTLS13:
		return "1.3"
	default:
		return "other"
	}
}

func tlsGroupLabel(cs *tls.ConnectionState) string {
	if cs == nil {
		return "none"
	}
	if cs.CurveID == 0 {
		return "none"
	}
	if _, ok := knownGroups[cs.CurveID]; !ok {
		return "other"
	}
	return cs.CurveID.String()
}

// tlsTelemetryHandler counts every request by TLS version and group.
func tlsTelemetryHandler(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		version := "other"
		if r.TLS != nil {
			version = tlsVersionLabel(r.TLS.Version)
		}
		tlsRequests.WithLabelValues(version, tlsGroupLabel(r.TLS)).Inc()
		next.ServeHTTP(w, r)
	})
}
