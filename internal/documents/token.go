package documents

import (
	"errors"
	"slices"
	"strings"

	"github.com/DIMO-Network/din/internal/convert"
	"github.com/golang-jwt/jwt/v5"
)

// AbilityWrite is the live ability that lets a car's controller write the
// car's documents. dauth puts it in a token only for the controller, through
// /exchange with no grant; it is not grantable to apps.
const AbilityWrite = "documents:write"

// Token is the claim set of an access token from dauth's /exchange, the part
// din reads (dauth pkg/tokenclaims): the caller (sub), the DPoP key the token
// is bound to (cnf.jkt), and grants naming what the caller may do about which
// vehicle.
type Token struct {
	jwt.RegisteredClaims
	// Confirmation binds the token to a DPoP key (RFC 9449 §6.1).
	Confirmation *Confirmation `json:"cnf,omitempty"`
	// Grants is what the token allows, per vehicle.
	Grants []Grant `json:"grants"`
}

// Confirmation is the cnf claim.
type Confirmation struct {
	// JKT is the RFC 7638 thumbprint of the DPoP public key.
	JKT string `json:"jkt"`
}

// Grant is one vehicle's abilities. dauth also writes windows (for
// historical abilities) and the delegation chain; writing needs neither.
type Grant struct {
	// Subject is the vehicle DID.
	Subject string `json:"subject"`
	// Abilities are the ability names.
	Abilities []string `json:"abilities"`
}

// Covers reports whether any grant names subject.
func (t *Token) Covers(subject string) bool {
	return slices.ContainsFunc(t.Grants, func(g Grant) bool { return g.Subject == subject })
}

// Holds reports whether a grant gives ability over subject.
func (t *Token) Holds(subject, ability string) bool {
	return slices.ContainsFunc(t.Grants, func(g Grant) bool {
		return g.Subject == subject && slices.Contains(g.Abilities, ability)
	})
}

// check is the structure din relies on once the signature, issuer, audience
// and expiry have passed: a caller DID that can be stored as the event's
// source, and a DPoP binding.
func (t *Token) check() error {
	if !strings.HasPrefix(t.Subject, "did:") || !convert.ValidIdentifier(t.Subject) {
		return errors.New("sub must be the caller's DID")
	}
	if t.Confirmation == nil || t.Confirmation.JKT == "" {
		return errors.New("the token is not bound to a DPoP key (cnf.jkt)")
	}
	return nil
}
