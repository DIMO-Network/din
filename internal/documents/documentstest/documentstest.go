// Package documentstest mints what a caller of /v2/documents presents: an
// access token shaped like the ones dauth's /exchange issues, signed by a key
// served from a test JWKS, and DPoP proofs for it.
package documentstest

import (
	"crypto/rand"
	"crypto/rsa"
	"encoding/base64"
	"encoding/json"
	"math/big"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/DIMO-Network/did-directory/pkg/dpop"
	"github.com/DIMO-Network/din/internal/documents"
	"github.com/golang-jwt/jwt/v5"
)

// Two did:dimo DIDs: a person, and the car the person controls.
const (
	Person = "did:dimo:personaaaaaaaaaaaaaaaaaa"
	Car    = "did:dimo:carbbbbbbbbbbbbbbbbbbbbb"
	// OtherCar is a car the token is not for.
	OtherCar = "did:dimo:otherccccccccccccccccccc"
)

// Dauth stands in for dauth's /exchange surface: it serves a JWKS and signs
// access tokens with the key in it.
type Dauth struct {
	// Issuer is the iss of the tokens it signs.
	Issuer string
	// JWKSURL serves the public half of Key.
	JWKSURL string
	// Key signs tokens; KID names it in the JWKS.
	Key *rsa.PrivateKey
	KID string
}

// NewDauth starts a JWKS server for a fresh key; it stops with the test.
func NewDauth(t testing.TB) *Dauth {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	d := &Dauth{Key: key, KID: "exchange-1"}
	jwks, err := json.Marshal(map[string]any{"keys": []map[string]string{{
		"kty": "RSA", "use": "sig", "alg": "RS256", "kid": d.KID,
		"n": base64.RawURLEncoding.EncodeToString(key.N.Bytes()),
		"e": base64.RawURLEncoding.EncodeToString(big.NewInt(int64(key.E)).Bytes()),
	}}})
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/exchange/keys" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(jwks)
	}))
	t.Cleanup(srv.Close)
	d.Issuer = srv.URL + "/exchange"
	d.JWKSURL = srv.URL + "/exchange/keys"
	return d
}

// Claims is a token for Person as Car's controller, holding documents:write
// on Car, bound to the DPoP key with thumbprint jkt, for audience din.
func (d *Dauth) Claims(jkt string) documents.Token {
	now := time.Now()
	return documents.Token{
		RegisteredClaims: jwt.RegisteredClaims{
			Issuer:    d.Issuer,
			Subject:   Person,
			Audience:  jwt.ClaimStrings{"din"},
			IssuedAt:  jwt.NewNumericDate(now),
			NotBefore: jwt.NewNumericDate(now),
			ExpiresAt: jwt.NewNumericDate(now.Add(15 * time.Minute)),
			ID:        "token-1",
		},
		Confirmation: &documents.Confirmation{JKT: jkt},
		Grants:       []documents.Grant{{Subject: Car, Abilities: []string{documents.AbilityWrite}}},
	}
}

// Sign signs claims with the JWKS key.
func (d *Dauth) Sign(t testing.TB, claims documents.Token) string {
	t.Helper()
	return SignWith(t, d.Key, d.KID, claims)
}

// SignWith signs claims with any RSA key under kid, for tokens the JWKS
// should not verify.
func SignWith(t testing.TB, key *rsa.PrivateKey, kid string, claims documents.Token) string {
	t.Helper()
	tok := jwt.NewWithClaims(jwt.SigningMethodRS256, claims)
	tok.Header["kid"] = kid
	signed, err := tok.SignedString(key)
	if err != nil {
		t.Fatal(err)
	}
	return signed
}

// NewKey makes a DPoP key.
func NewKey(t testing.TB) *dpop.Key {
	t.Helper()
	k, err := dpop.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	return k
}

// Proof signs a DPoP proof for method and url, presenting token.
func Proof(t testing.TB, key *dpop.Key, method, url, token string) string {
	t.Helper()
	p, err := key.Proof(method, url, token, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	return p
}
