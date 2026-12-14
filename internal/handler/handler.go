// Package handler implements the ingest business logic behind the HTTP
// servers: convert → validate → split → publish, with dis-compatible
// response semantics (200 only after JetStream ack).
package handler

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/DIMO-Network/cloudevent"
	"github.com/DIMO-Network/din/internal/admit"
	"github.com/DIMO-Network/din/internal/attest"
	"github.com/DIMO-Network/din/internal/convert"
	"github.com/DIMO-Network/din/internal/documents"
	"github.com/DIMO-Network/din/internal/fpvalidate"
	"github.com/DIMO-Network/din/internal/server"
	"github.com/DIMO-Network/din/internal/stream"
	"github.com/ethereum/go-ethereum/common"
	"github.com/rs/zerolog"
)

// Publisher is the durability point; implemented by stream.Publisher.
// PublishBatch pipelines a request's events (one async round-trip window for
// all of them) while preserving Publish's per-event error semantics (load
// review #2).
type Publisher interface {
	Publish(ctx context.Context, event *cloudevent.StoredEvent) error
	PublishBatch(ctx context.Context, events []*cloudevent.StoredEvent) error
}

// Converter turns raw connection payloads into validated events.
type Converter interface {
	Convert(ctx context.Context, sourceAddr string, body []byte) ([]cloudevent.RawEvent, error)
}

// AttestationParser verifies and parses attestation payloads.
type AttestationParser interface {
	Parse(ctx context.Context, jwtAddress common.Address, body []byte) (*attest.Attestation, error)
}

// Admitter checks events sent by a source (a relay whose certificate names
// its DID) and stamps them; implemented by admit.Admitter.
// AdmitTimeout bounds a source's admission (signature checks against the
// directory, the org host's grant check) on the connection path. The
// connection server's WriteTimeout budgets it on top of the publish-ack wait,
// so a slow directory or org host still gets its 503 + Retry-After written
// instead of a reset socket.
const AdmitTimeout = 10 * time.Second

// admit runs the Admitter under AdmitTimeout. A deadline the admitter did not
// already classify is reported as admit.ErrUnavailable: a retryable 503.
func (h *Handlers) admit(ctx context.Context, source string, body []byte) ([]cloudevent.RawEvent, error) {
	ctx, cancel := context.WithTimeout(ctx, AdmitTimeout)
	defer cancel()
	events, err := h.Admitter.Admit(ctx, source, body)
	if err != nil && !errors.Is(err, admit.ErrUnavailable) && (ctx.Err() != nil || errors.Is(err, context.DeadlineExceeded)) {
		err = fmt.Errorf("%w: %w", admit.ErrUnavailable, err)
	}
	return events, err
}

type Admitter interface {
	Admit(ctx context.Context, source string, body []byte) ([]cloudevent.RawEvent, error)
}

// Splitter externalizes oversized payloads.
type Splitter interface {
	MaybeSplit(ctx context.Context, event cloudevent.RawEvent) (cloudevent.StoredEvent, error)
}

// Handlers builds the connection and attestation http.Handlers.
type Handlers struct {
	Converter Converter
	// Admitter takes events from DID sources; nil refuses them.
	Admitter            Admitter
	Attest              AttestationParser
	Splitter            Splitter
	Publisher           Publisher
	ValidateFingerprint bool
	Log                 zerolog.Logger
}

// Connection handles mTLS ingest. Source identity comes from the client
// certificate, injected by the server middleware. A source that is a DID is a
// relay sending signed CloudEvents, which go to the Admitter unchanged; any
// other source is a connection license whose payloads the Converter rewrites.
func (h *Handlers) Connection() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		source, ok := server.SourceFromContext(r.Context())
		if !ok {
			http.Error(w, "missing client identity", http.StatusUnauthorized)
			return
		}
		body, err := io.ReadAll(r.Body)
		if err != nil {
			h.writeError(w, err)
			return
		}

		var events []cloudevent.RawEvent
		if strings.HasPrefix(source, "did:") {
			if h.Admitter == nil {
				http.Error(w, "this node takes no events from sources", http.StatusForbidden)
				return
			}
			events, err = h.admit(r.Context(), source, body)
		} else {
			events, err = h.Converter.Convert(r.Context(), source, body)
		}
		if err != nil {
			h.writeError(w, err)
			return
		}

		// dis semantics: a fingerprint that fails validation is dropped (bad
		// VIN) or 400s the request (conversion failure), but valid sibling
		// events from the same payload are still persisted first. Split every
		// surviving event up front, then PublishBatch pipelines all their acks
		// in one round-trip window instead of blocking per event (load review #2).
		var validationErr, splitErr error
		toPublish := make([]*cloudevent.StoredEvent, 0, len(events))
		for i := range events {
			if h.ValidateFingerprint {
				if err := fpvalidate.Validate(r.Context(), events[i]); err != nil {
					if errors.Is(err, fpvalidate.ErrInvalidVIN) {
						h.Log.Warn().Str("source", source).Str("id", events[i].ID).Msg("dropping fingerprint with invalid VIN")
					} else {
						validationErr = errors.Join(validationErr, fmt.Errorf("%w: validating fingerprint %s: %w", convert.ErrValidation, events[i].ID, err))
					}
					continue
				}
			}
			stored, err := h.split(r.Context(), events[i], "")
			if err != nil {
				// Don't abort the whole request on one event's split failure — the old
				// serial loop published every sibling BEFORE the failing one, so aborting
				// here would silently drop those already-good events. Record the fault and
				// keep collecting; the siblings that split are published below, then the
				// split error is surfaced.
				splitErr = errors.Join(splitErr, err)
				continue
			}
			toPublish = append(toPublish, &stored)
		}
		// Publish errors take precedence over split/validation faults, matching the old
		// serial loop (which returned a publish error before checking anything else).
		if err := h.Publisher.PublishBatch(r.Context(), toPublish); err != nil {
			h.writeError(w, err)
			return
		}
		if splitErr != nil {
			h.writeError(w, splitErr)
			return
		}
		if validationErr != nil {
			h.writeError(w, validationErr)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
}

// Attestation handles JWT-authenticated attestation ingest. Source identity
// is the verified Ethereum address from the token.
func (h *Handlers) Attestation() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		source, ok := server.SourceFromContext(r.Context())
		if !ok {
			http.Error(w, "missing client identity", http.StatusUnauthorized)
			return
		}
		body, err := io.ReadAll(r.Body)
		if err != nil {
			h.writeError(w, err)
			return
		}

		attestation, err := h.Attest.Parse(r.Context(), common.HexToAddress(source), body)
		if err != nil {
			h.writeError(w, err)
			return
		}

		if err := h.publishOne(r.Context(), attestation.RawEvent, attestation.VoidsID); err != nil {
			h.writeError(w, err)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
}

// DocumentAuthenticator checks a /v2/documents request's access token and
// DPoP proof; implemented by *documents.Checker.
type DocumentAuthenticator interface {
	Authenticate(r *http.Request) (*documents.Token, error)
}

// documentAccepted is the answer to a stored document.
type documentAccepted struct {
	ID string `json:"id"`
}

// Documents handles POST /v2/documents: a document a person writes about a
// did:dimo car they control, under an access token from dauth's /exchange
// (internal/documents). The event is stored like an attestation, in the
// lake table dq reads documents from, and answered 202 with its id.
func (h *Handlers) Documents(auth DocumentAuthenticator) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", "OPTIONS, POST")
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		tok, err := auth.Authenticate(r)
		if err != nil {
			h.writeError(w, err)
			return
		}
		body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, documents.MaxBodyBytes))
		if err != nil {
			h.writeError(w, err)
			return
		}
		event, err := documents.Check(tok, body)
		if err != nil {
			h.writeError(w, err)
			return
		}
		if err := h.publishOne(r.Context(), event, ""); err != nil {
			h.writeError(w, err)
			return
		}
		h.Log.Info().Str("subject", event.Subject).Str("type", event.Type).Str("id", event.ID).
			Str("source", event.Source).Msg("document stored")
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusAccepted)
		_ = json.NewEncoder(w).Encode(documentAccepted{ID: event.ID})
	})
}

// split externalizes an oversized payload and stamps the VoidsID, producing the
// StoredEvent that will be published.
func (h *Handlers) split(ctx context.Context, event cloudevent.RawEvent, voidsID string) (cloudevent.StoredEvent, error) {
	stored, err := h.Splitter.MaybeSplit(ctx, event)
	if err != nil {
		return cloudevent.StoredEvent{}, fmt.Errorf("splitting event %s: %w", event.ID, err)
	}
	stored.VoidsID = voidsID
	return stored, nil
}

// publishOne splits and durably publishes a single event — the attestation path,
// which never fans out.
func (h *Handlers) publishOne(ctx context.Context, event cloudevent.RawEvent, voidsID string) error {
	stored, err := h.split(ctx, event, voidsID)
	if err != nil {
		return err
	}
	return h.Publisher.Publish(ctx, &stored)
}

// writeError maps error classes to HTTP statuses: validation faults are the
// caller's (400), an unacknowledged publish is retryable (503), everything
// else is ours (500).
func (h *Handlers) writeError(w http.ResponseWriter, err error) {
	var maxBytes *http.MaxBytesError
	switch {
	case errors.As(err, &maxBytes):
		http.Error(w, "payload too large", http.StatusRequestEntityTooLarge)
	case errors.Is(err, stream.ErrPayloadTooLarge):
		// Deterministic — the event exceeds NATS max_payload. Map to 413, not the
		// retryable 503, so the device doesn't re-send the identical oversized
		// payload forever.
		http.Error(w, "event exceeds maximum payload size", http.StatusRequestEntityTooLarge)
	case errors.Is(err, documents.ErrUnauthorized):
		w.Header().Set("WWW-Authenticate", `DPoP algs="ES256 RS256"`)
		http.Error(w, err.Error(), http.StatusUnauthorized)
	case errors.Is(err, documents.ErrForbidden):
		http.Error(w, err.Error(), http.StatusForbidden)
	case errors.Is(err, documents.ErrUnavailable):
		w.Header().Set("Retry-After", "1")
		http.Error(w, "documents temporarily unavailable", http.StatusServiceUnavailable)
	case errors.Is(err, admit.ErrForbidden):
		http.Error(w, err.Error(), http.StatusForbidden)
	case errors.Is(err, admit.ErrUnavailable):
		h.Log.Warn().Err(err).Msg("source admission unavailable")
		w.Header().Set("Retry-After", "5")
		http.Error(w, "authorization temporarily unavailable", http.StatusServiceUnavailable)
	case errors.Is(err, convert.ErrValidation):
		http.Error(w, err.Error(), http.StatusBadRequest)
	// attest.ErrUnavailable is the same retryable class from the other side of
	// the handler: the ERC-1271 eth_call concurrency cap was still full at the
	// deadline (scale review #3), so shed with the identical 503+Retry-After
	// contract rather than a hard 500.
	case errors.Is(err, stream.ErrUnavailable), errors.Is(err, attest.ErrUnavailable):
		w.Header().Set("Retry-After", "5")
		http.Error(w, "ingest temporarily unavailable", http.StatusServiceUnavailable)
	default:
		h.Log.Error().Err(err).Msg("ingest request failed")
		http.Error(w, "internal error", http.StatusInternalServerError)
	}
}
