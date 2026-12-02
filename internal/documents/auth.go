// Package documents takes v2 documents: a CloudEvent a person writes about a
// did:dimo car they control, such as the car's details
// (dimo.document.thing.definition). The write is authorized by an access
// token that dauth's /exchange minted for the car's controller, holding the
// documents:write ability, and bound to the caller's DPoP key (RFC 9449).
//
// The contract is accounts docs/superpowers/specs/2026-12-01-v2-car-details-
// contract.md, "din: the write". din checks, in order: the token's signature
// against dauth's JWKS, aud, expiry, the DPoP proof against cnf.jkt, that the
// token is for the event's subject, that it holds documents:write, and that
// the type is dimo.document.*. din sets source and producer to the token's
// subject; the caller does not choose them.
package documents

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/DIMO-Network/did-directory/pkg/dpop"
	"github.com/MicahParks/keyfunc/v3"
	"github.com/golang-jwt/jwt/v5"
	"github.com/rs/zerolog"
)

var (
	// ErrUnauthorized is a missing or invalid token or DPoP proof (401).
	ErrUnauthorized = errors.New("unauthorized")
	// ErrForbidden is a valid token that does not cover documents:write on
	// the event's subject (403).
	ErrForbidden = errors.New("forbidden")
	// ErrUnavailable is a check din could not finish; the caller may retry
	// with a fresh proof (503).
	ErrUnavailable = errors.New("documents temporarily unavailable")
)

// leeway absorbs clock skew between dauth and din: dauth sets nbf and iat to
// the second it signs, and the login presents the token right away.
const leeway = 30 * time.Second

// jwksTimeout bounds one JWKS fetch, so a dauth that does not answer cannot
// hold din's startup for the library's default minute.
const jwksTimeout = 10 * time.Second

// Config is what din needs to check /v2/documents writes.
type Config struct {
	// IssuerURL is the iss of dauth's /exchange tokens (dauth's
	// EXCHANGE_ISSUER, e.g. https://dauth.dimo.zone/exchange).
	IssuerURL string
	// JWKSURL serves the /exchange signing keys (dauth's
	// <public URL>/exchange/keys).
	JWKSURL string
	// Audience is the aud a token must carry: "din".
	Audience string
	// PublicURL is the origin clients address din at, for the DPoP proof's
	// htu when din sits behind a proxy. Empty means the request's own host,
	// with the scheme from TLS or X-Forwarded-Proto.
	PublicURL string
	// Logger reports JWKS refresh failures.
	Logger zerolog.Logger
}

// Checker checks /v2/documents requests.
type Checker struct {
	issuer    string
	audience  string
	publicURL string
	keys      jwt.Keyfunc
	proofs    *dpop.Verifier
	now       func() time.Time
}

// New builds a Checker. It fetches dauth's JWKS once now, without failing
// when dauth does not answer, then refreshes it hourly and on an unknown key
// id until ctx ends.
func New(ctx context.Context, cfg Config) (*Checker, error) {
	if cfg.IssuerURL == "" || cfg.JWKSURL == "" || cfg.Audience == "" {
		return nil, errors.New("documents need dauth's issuer URL, its JWKS URL and an audience")
	}
	log := cfg.Logger
	keys, err := keyfunc.NewDefaultOverrideCtx(ctx, []string{cfg.JWKSURL}, keyfunc.Override{
		HTTPTimeout: jwksTimeout,
		RefreshErrorHandlerFunc: func(u string) func(context.Context, error) {
			return func(_ context.Context, err error) {
				log.Warn().Err(err).Str("url", u).Msg("refreshing dauth's JWKS for documents failed")
			}
		},
	})
	if err != nil {
		return nil, fmt.Errorf("dauth JWKS: %w", err)
	}
	return &Checker{
		issuer:    strings.TrimRight(cfg.IssuerURL, "/"),
		audience:  cfg.Audience,
		publicURL: strings.TrimRight(cfg.PublicURL, "/"),
		keys:      keys.Keyfunc,
		proofs:    dpop.NewVerifier(),
		now:       time.Now,
	}, nil
}

// Authenticate checks the request's access token and DPoP proof and returns
// the token. Errors wrap ErrUnauthorized, or ErrUnavailable when the proof
// was sound but could not be recorded.
func (c *Checker) Authenticate(r *http.Request) (*Token, error) {
	scheme, raw, _ := strings.Cut(r.Header.Get("Authorization"), " ")
	raw = strings.TrimSpace(raw)
	if !strings.EqualFold(scheme, dpop.TokenType) || raw == "" {
		return nil, fmt.Errorf("%w: an access token under the DPoP scheme is required", ErrUnauthorized)
	}

	// The signature against dauth's JWKS, then the issuer, aud and expiry.
	var tok Token
	parser := jwt.NewParser(
		jwt.WithValidMethods([]string{"RS256"}),
		jwt.WithIssuer(c.issuer),
		jwt.WithAudience(c.audience),
		jwt.WithExpirationRequired(),
		jwt.WithLeeway(leeway),
		jwt.WithTimeFunc(c.now),
	)
	if _, err := parser.ParseWithClaims(raw, &tok, c.keys); err != nil {
		return nil, fmt.Errorf("%w: access token: %w", ErrUnauthorized, err)
	}
	if err := tok.check(); err != nil {
		return nil, fmt.Errorf("%w: access token: %w", ErrUnauthorized, err)
	}

	// The proof: for this request, over this token, by the key it is bound to.
	proofs := r.Header.Values(dpop.HeaderName)
	if len(proofs) != 1 {
		return nil, fmt.Errorf("%w: exactly one DPoP proof header is required", ErrUnauthorized)
	}
	jkt, err := c.proofs.Verify(proofs[0], r.Method, c.requestURL(r), raw)
	if err != nil {
		if errors.Is(err, dpop.ErrInvalid) {
			return nil, fmt.Errorf("%w: %w", ErrUnauthorized, err)
		}
		return nil, fmt.Errorf("%w: %w", ErrUnavailable, err)
	}
	if jkt != tok.Confirmation.JKT {
		return nil, fmt.Errorf("%w: the DPoP proof is not signed by the key the token is bound to", ErrUnauthorized)
	}
	return &tok, nil
}

// requestURL is the URL the client addressed, which its proof's htu names.
func (c *Checker) requestURL(r *http.Request) string {
	if c.publicURL != "" {
		return c.publicURL + r.URL.EscapedPath()
	}
	scheme := "http"
	if r.TLS != nil || strings.EqualFold(r.Header.Get("X-Forwarded-Proto"), "https") {
		scheme = "https"
	}
	return (&url.URL{Scheme: scheme, Host: r.Host, Path: r.URL.Path, RawPath: r.URL.RawPath}).String()
}
