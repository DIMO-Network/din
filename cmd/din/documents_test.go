package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/DIMO-Network/cloudevent"
	"github.com/DIMO-Network/din/internal/config"
	"github.com/DIMO-Network/din/internal/documents"
	dt "github.com/DIMO-Network/din/internal/documents/documentstest"
	"github.com/DIMO-Network/din/internal/handler"
	"github.com/rs/zerolog"
)

type storePublisher struct{ stored []*cloudevent.StoredEvent }

func (p *storePublisher) Publish(_ context.Context, ev *cloudevent.StoredEvent) error {
	p.stored = append(p.stored, ev)
	return nil
}

func (p *storePublisher) PublishBatch(context.Context, []*cloudevent.StoredEvent) error { return nil }

type identitySplitter struct{}

func (identitySplitter) MaybeSplit(_ context.Context, e cloudevent.RawEvent) (cloudevent.StoredEvent, error) {
	return cloudevent.StoredEvent{RawEvent: e}, nil
}

func TestDocumentsRoute_OffWithoutJWKS(t *testing.T) {
	h, err := documentsRoute(context.Background(), config.Settings{}, &handler.Handlers{}, zerolog.Nop())
	if err != nil || h != nil {
		t.Fatalf("documentsRoute = %v, %v; want no route", h, err)
	}
}

// With dauth's JWKS configured, the route checks the token and proof, stores
// the document, and answers the configured browser origins.
func TestDocumentsRoute_On(t *testing.T) {
	d := dt.NewDauth(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	pub := &storePublisher{}
	h, err := documentsRoute(ctx, config.Settings{
		DocumentsIssuerURL:   d.Issuer,
		DocumentsJWKSURL:     d.JWKSURL,
		DocumentsAudience:    "din",
		DocumentsPublicURL:   "https://din-attest.example",
		DocumentsCORSOrigins: []string{"https://login.dev.dimo.org"},
	}, &handler.Handlers{Splitter: identitySplitter{}, Publisher: pub, Log: zerolog.Nop()}, zerolog.Nop())
	if err != nil || h == nil {
		t.Fatalf("documentsRoute = %v, %v", h, err)
	}

	pre := httptest.NewRequest(http.MethodOptions, "http://10.0.0.7:9442/v2/documents", nil)
	pre.Header.Set("Origin", "https://login.dev.dimo.org")
	pre.Header.Set("Access-Control-Request-Method", "POST")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, pre)
	if rec.Code != http.StatusNoContent || rec.Header().Get("Access-Control-Allow-Origin") != "https://login.dev.dimo.org" {
		t.Fatalf("preflight: %d, Allow-Origin %q", rec.Code, rec.Header().Get("Access-Control-Allow-Origin"))
	}

	key := dt.NewKey(t)
	token := d.Sign(t, d.Claims(key.Thumbprint()))
	body, _ := json.Marshal(map[string]any{
		"specversion": "1.0", "id": "2c7d5d4e-0a3b-4f6e-9a1d-3b5c7e9f1a2b", "subject": dt.Car,
		"type": documents.TypeThingDefinition, "time": time.Now().Add(-time.Second).UTC().Format(time.RFC3339),
		"datacontenttype": "application/json", "data": map[string]any{"name": "Car"},
	})
	r := httptest.NewRequest(http.MethodPost, "http://10.0.0.7:9442/v2/documents", bytes.NewReader(body))
	r.Header.Set("Authorization", "DPoP "+token)
	r.Header.Set("DPoP", dt.Proof(t, key, http.MethodPost, "https://din-attest.example/v2/documents", token))
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, r)
	if rec.Code != http.StatusAccepted || len(pub.stored) != 1 {
		t.Fatalf("write: %d (%s), stored %d", rec.Code, rec.Body, len(pub.stored))
	}
}
