package server

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/ethereum/go-ethereum/common"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// newDocsAttestationServer builds the attestation listener with a v1 handler
// and a /v2/documents handler that record whether they were reached.
func newDocsAttestationServer(t *testing.T, cfg AttestationConfig, docs http.Handler) (*http.Server, *mockAuthServer, *bool) {
	t.Helper()
	authServer := setupMockAuthServer(t)
	t.Cleanup(authServer.Close)
	v1Reached := false
	cfg.TokenExchangeIssuer = authServer.issuerURL
	cfg.TokenExchangeKeySetURL = authServer.issuerURL + "/keys"
	cfg.Documents = docs
	srv, err := NewAttestationServer(cfg, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		v1Reached = true
		w.WriteHeader(http.StatusOK)
	}))
	require.NoError(t, err)
	return srv, authServer, &v1Reached
}

func serve(srv *http.Server, method, target, bearer string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, target, strings.NewReader(`{}`))
	req.RemoteAddr = "10.0.0.1:4444"
	if bearer != "" {
		req.Header.Set("Authorization", "Bearer "+bearer)
	}
	rec := httptest.NewRecorder()
	srv.Handler.ServeHTTP(rec, req)
	return rec
}

// /v2/documents goes to its own handler, which does its own authorization;
// the v1 Bearer check never sees it.
func TestAttestationServer_DocumentsRoute(t *testing.T) {
	docsReached := 0
	docs := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		docsReached++
		w.WriteHeader(http.StatusAccepted)
	})
	srv, _, v1Reached := newDocsAttestationServer(t, AttestationConfig{}, docs)

	for _, method := range []string{http.MethodPost, http.MethodOptions} {
		rec := serve(srv, method, "/v2/documents", "")
		assert.Equal(t, http.StatusAccepted, rec.Code, method)
	}
	assert.Equal(t, 2, docsReached)
	assert.False(t, *v1Reached)
}

// Every other path is the v1 attestation path, unchanged: a Bearer JWT is
// required.
func TestAttestationServer_OtherPathsStayV1(t *testing.T) {
	docs := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		t.Error("only /v2/documents reaches the documents handler")
	})
	srv, authServer, v1Reached := newDocsAttestationServer(t, AttestationConfig{}, docs)

	for _, path := range []string{"/", "/v2/documents/", "/v2/documents/x", "/v2/document", "/V2/documents"} {
		rec := serve(srv, http.MethodPost, path, "")
		assert.Equal(t, http.StatusUnauthorized, rec.Code, path)
	}
	assert.False(t, *v1Reached)

	token := authServer.createToken(t, common.HexToAddress("0xabcdefabcdefabcdefabcdefabcdefabcdefabcd"), nil)
	rec := serve(srv, http.MethodPost, "/", token)
	assert.Equal(t, http.StatusOK, rec.Code)
	assert.True(t, *v1Reached)
}

// Without a documents handler, /v2/documents is just another v1 path.
func TestAttestationServer_NoDocumentsHandler(t *testing.T) {
	srv, _, v1Reached := newDocsAttestationServer(t, AttestationConfig{}, nil)
	rec := serve(srv, http.MethodPost, "/v2/documents", "")
	assert.Equal(t, http.StatusUnauthorized, rec.Code)
	assert.False(t, *v1Reached)
}

// Documents have their own rate-limit buckets, so they never spend the v1
// attestation budget.
func TestAttestationServer_DocumentsRateLimitIsSeparate(t *testing.T) {
	docs := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusAccepted) })
	srv, authServer, _ := newDocsAttestationServer(t, AttestationConfig{RateLimitRPS: 1, RateLimitBurst: 1}, docs)
	token := authServer.createToken(t, common.HexToAddress("0xabcdefabcdefabcdefabcdefabcdefabcdefabcd"), nil)

	assert.Equal(t, http.StatusAccepted, serve(srv, http.MethodPost, "/v2/documents", "").Code)
	assert.Equal(t, http.StatusOK, serve(srv, http.MethodPost, "/", token).Code)
	assert.Equal(t, http.StatusTooManyRequests, serve(srv, http.MethodPost, "/v2/documents", "").Code)
	assert.Equal(t, http.StatusTooManyRequests, serve(srv, http.MethodPost, "/", token).Code)
}

// A panic in the documents handler is a logged 500, like any other.
func TestAttestationServer_DocumentsPanicRecovered(t *testing.T) {
	docs := http.HandlerFunc(func(http.ResponseWriter, *http.Request) { panic("boom") })
	srv, _, _ := newDocsAttestationServer(t, AttestationConfig{}, docs)
	assert.Equal(t, http.StatusInternalServerError, serve(srv, http.MethodPost, "/v2/documents", "").Code)
}
