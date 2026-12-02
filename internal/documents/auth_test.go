package documents_test

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/DIMO-Network/did-directory/pkg/dpop"
	"github.com/DIMO-Network/din/internal/documents"
	dt "github.com/DIMO-Network/din/internal/documents/documentstest"
	"github.com/golang-jwt/jwt/v5"
	"github.com/rs/zerolog"
)

const docsURL = "https://din.example/v2/documents"

func newChecker(t *testing.T, d *dt.Dauth, publicURL string) *documents.Checker {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	c, err := documents.New(ctx, documents.Config{
		IssuerURL: d.Issuer,
		JWKSURL:   d.JWKSURL,
		Audience:  "din",
		PublicURL: publicURL,
		Logger:    zerolog.Nop(),
	})
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// signed builds a POST to url carrying token and a proof for it.
func signed(t *testing.T, key *dpop.Key, url, token string) *http.Request {
	t.Helper()
	r := httptest.NewRequest(http.MethodPost, url, strings.NewReader("{}"))
	r.Header.Set("Authorization", "DPoP "+token)
	r.Header.Set("DPoP", dt.Proof(t, key, http.MethodPost, url, token))
	return r
}

func TestAuthenticate_Valid(t *testing.T) {
	d := dt.NewDauth(t)
	c := newChecker(t, d, "")
	key := dt.NewKey(t)
	token := d.Sign(t, d.Claims(key.Thumbprint()))

	tok, err := c.Authenticate(signed(t, key, docsURL, token))
	if err != nil {
		t.Fatalf("Authenticate: %v", err)
	}
	if tok.Subject != dt.Person {
		t.Fatalf("sub = %q, want %q", tok.Subject, dt.Person)
	}
	if !tok.Holds(dt.Car, documents.AbilityWrite) {
		t.Fatal("token should hold documents:write on the car")
	}
}

// Every way a token or proof can be wrong is a 401-class ErrUnauthorized.
func TestAuthenticate_Refusals(t *testing.T) {
	d := dt.NewDauth(t)
	key := dt.NewKey(t)
	otherKey := dt.NewKey(t)
	rogue, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	good := d.Sign(t, d.Claims(key.Thumbprint()))

	claims := func(edit func(*documents.Token)) string {
		c := d.Claims(key.Thumbprint())
		edit(&c)
		return d.Sign(t, c)
	}

	cases := []struct {
		name string
		req  func() *http.Request
	}{
		{"no authorization header", func() *http.Request {
			return httptest.NewRequest(http.MethodPost, docsURL, nil)
		}},
		{"bearer scheme", func() *http.Request {
			r := signed(t, key, docsURL, good)
			r.Header.Set("Authorization", "Bearer "+good)
			return r
		}},
		{"empty token", func() *http.Request {
			r := signed(t, key, docsURL, good)
			r.Header.Set("Authorization", "DPoP ")
			return r
		}},
		{"bad signature", func() *http.Request {
			tok := dt.SignWith(t, rogue, d.KID, d.Claims(key.Thumbprint()))
			return signed(t, key, docsURL, tok)
		}},
		{"unknown key id", func() *http.Request {
			tok := dt.SignWith(t, rogue, "not-in-jwks", d.Claims(key.Thumbprint()))
			return signed(t, key, docsURL, tok)
		}},
		{"wrong audience", func() *http.Request {
			return signed(t, key, docsURL, claims(func(c *documents.Token) { c.Audience = jwt.ClaimStrings{"dq"} }))
		}},
		{"no audience", func() *http.Request {
			return signed(t, key, docsURL, claims(func(c *documents.Token) { c.Audience = nil }))
		}},
		{"wrong issuer", func() *http.Request {
			return signed(t, key, docsURL, claims(func(c *documents.Token) { c.Issuer = "https://elsewhere/exchange" }))
		}},
		{"expired", func() *http.Request {
			return signed(t, key, docsURL, claims(func(c *documents.Token) {
				c.IssuedAt = jwt.NewNumericDate(time.Now().Add(-time.Hour))
				c.NotBefore = c.IssuedAt
				c.ExpiresAt = jwt.NewNumericDate(time.Now().Add(-time.Minute))
			}))
		}},
		{"no expiry", func() *http.Request {
			return signed(t, key, docsURL, claims(func(c *documents.Token) { c.ExpiresAt = nil }))
		}},
		{"no subject", func() *http.Request {
			return signed(t, key, docsURL, claims(func(c *documents.Token) { c.Subject = "" }))
		}},
		{"subject is not a DID", func() *http.Request {
			return signed(t, key, docsURL, claims(func(c *documents.Token) { c.Subject = "0xabc" }))
		}},
		{"not DPoP-bound", func() *http.Request {
			return signed(t, key, docsURL, claims(func(c *documents.Token) { c.Confirmation = nil }))
		}},
		{"missing proof", func() *http.Request {
			r := signed(t, key, docsURL, good)
			r.Header.Del("DPoP")
			return r
		}},
		{"two proofs", func() *http.Request {
			r := signed(t, key, docsURL, good)
			r.Header.Add("DPoP", dt.Proof(t, key, http.MethodPost, docsURL, good))
			return r
		}},
		{"garbage proof", func() *http.Request {
			r := signed(t, key, docsURL, good)
			r.Header.Set("DPoP", "not-a-jwt")
			return r
		}},
		{"proof for another method", func() *http.Request {
			r := signed(t, key, docsURL, good)
			r.Header.Set("DPoP", dt.Proof(t, key, http.MethodGet, docsURL, good))
			return r
		}},
		{"proof for another URL", func() *http.Request {
			r := signed(t, key, docsURL, good)
			r.Header.Set("DPoP", dt.Proof(t, key, http.MethodPost, "https://din.example/v2/other", good))
			return r
		}},
		{"proof for another token", func() *http.Request {
			r := signed(t, key, docsURL, good)
			r.Header.Set("DPoP", dt.Proof(t, key, http.MethodPost, docsURL, "another-token"))
			return r
		}},
		{"proof without ath", func() *http.Request {
			r := signed(t, key, docsURL, good)
			r.Header.Set("DPoP", dt.Proof(t, key, http.MethodPost, docsURL, ""))
			return r
		}},
		{"proof key is not the token's", func() *http.Request {
			return signed(t, otherKey, docsURL, good)
		}},
	}
	c := newChecker(t, d, "")
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := c.Authenticate(tc.req())
			t.Log(err)
			if !errors.Is(err, documents.ErrUnauthorized) {
				t.Fatalf("err = %v, want ErrUnauthorized", err)
			}
		})
	}
}

// A proof is accepted once.
func TestAuthenticate_ReplayedProof(t *testing.T) {
	d := dt.NewDauth(t)
	c := newChecker(t, d, "")
	key := dt.NewKey(t)
	token := d.Sign(t, d.Claims(key.Thumbprint()))
	first := signed(t, key, docsURL, token)
	if _, err := c.Authenticate(first); err != nil {
		t.Fatalf("first use: %v", err)
	}
	again := httptest.NewRequest(http.MethodPost, docsURL, nil)
	again.Header = first.Header.Clone()
	if _, err := c.Authenticate(again); !errors.Is(err, documents.ErrUnauthorized) {
		t.Fatalf("replay: err = %v, want ErrUnauthorized", err)
	}
}

// Behind a proxy, htu is the URL the client addressed: PublicURL when set,
// else the request's host with the forwarded scheme.
func TestAuthenticate_RequestURL(t *testing.T) {
	d := dt.NewDauth(t)
	key := dt.NewKey(t)
	token := d.Sign(t, d.Claims(key.Thumbprint()))

	t.Run("public URL", func(t *testing.T) {
		c := newChecker(t, d, "https://din-attest.example/")
		r := httptest.NewRequest(http.MethodPost, "http://10.0.0.7:9442/v2/documents", nil)
		r.Header.Set("Authorization", "DPoP "+token)
		r.Header.Set("DPoP", dt.Proof(t, key, http.MethodPost, "https://din-attest.example/v2/documents", token))
		if _, err := c.Authenticate(r); err != nil {
			t.Fatalf("Authenticate: %v", err)
		}
	})
	t.Run("forwarded https", func(t *testing.T) {
		c := newChecker(t, d, "")
		r := httptest.NewRequest(http.MethodPost, "http://din-attest.example/v2/documents", nil)
		r.Header.Set("X-Forwarded-Proto", "https")
		r.Header.Set("Authorization", "DPoP "+token)
		r.Header.Set("DPoP", dt.Proof(t, key, http.MethodPost, "https://din-attest.example/v2/documents", token))
		if _, err := c.Authenticate(r); err != nil {
			t.Fatalf("Authenticate: %v", err)
		}
	})
}

func TestNew_RequiresConfig(t *testing.T) {
	d := dt.NewDauth(t)
	for name, cfg := range map[string]documents.Config{
		"no issuer":   {JWKSURL: d.JWKSURL, Audience: "din"},
		"no JWKS":     {IssuerURL: d.Issuer, Audience: "din"},
		"no audience": {IssuerURL: d.Issuer, JWKSURL: d.JWKSURL},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := documents.New(context.Background(), cfg); err == nil {
				t.Fatal("New should refuse an incomplete config")
			}
		})
	}
}
