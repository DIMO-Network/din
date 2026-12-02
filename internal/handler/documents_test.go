package handler

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/DIMO-Network/cloudevent"
	"github.com/DIMO-Network/did-directory/pkg/dpop"
	"github.com/DIMO-Network/din/internal/documents"
	dt "github.com/DIMO-Network/din/internal/documents/documentstest"
	"github.com/DIMO-Network/din/internal/stream"
	"github.com/golang-jwt/jwt/v5"
	"github.com/rs/zerolog"
)

const docsURL = "https://din.example/v2/documents"

// recordingPublisher keeps what Publish stored.
type recordingPublisher struct {
	stored []*cloudevent.StoredEvent
	err    error
}

func (p *recordingPublisher) Publish(_ context.Context, ev *cloudevent.StoredEvent) error {
	if p.err != nil {
		return p.err
	}
	p.stored = append(p.stored, ev)
	return nil
}

func (p *recordingPublisher) PublishBatch(context.Context, []*cloudevent.StoredEvent) error {
	panic("documents publish one event at a time")
}

type docsFixture struct {
	dauth   *dt.Dauth
	key     *dpop.Key
	pub     *recordingPublisher
	handler http.Handler
}

func newDocsFixture(t *testing.T) *docsFixture {
	t.Helper()
	d := dt.NewDauth(t)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	checker, err := documents.New(ctx, documents.Config{
		IssuerURL: d.Issuer, JWKSURL: d.JWKSURL, Audience: "din", Logger: zerolog.Nop(),
	})
	if err != nil {
		t.Fatal(err)
	}
	pub := &recordingPublisher{}
	h := &Handlers{Splitter: passSplitter{}, Publisher: pub, Log: zerolog.Nop()}
	return &docsFixture{
		dauth:   d,
		key:     dt.NewKey(t),
		pub:     pub,
		handler: documents.CORS([]string{"https://login.dev.dimo.org", "http://localhost:3000"})(h.Documents(checker)),
	}
}

// claims is the controller's token for the car, with edit applied.
func (f *docsFixture) token(t *testing.T, edit func(*documents.Token)) string {
	t.Helper()
	c := f.dauth.Claims(f.key.Thumbprint())
	if edit != nil {
		edit(&c)
	}
	return f.dauth.Sign(t, c)
}

// thingDefinition is the car's details document, with edit applied.
func thingDefinition(t *testing.T, edit func(map[string]any)) []byte {
	t.Helper()
	ev := map[string]any{
		"specversion":     "1.0",
		"id":              "0b6f4f39-5a0e-4d4b-8f53-6c8f0f7e3a21",
		"subject":         dt.Car,
		"type":            documents.TypeThingDefinition,
		"time":            time.Now().Add(-time.Second).UTC().Format(time.RFC3339Nano),
		"datacontenttype": "application/json",
		"data":            map[string]any{"name": "My F-150", "make": "Ford", "model": "F-150", "year": 2021},
	}
	if edit != nil {
		edit(ev)
	}
	b, err := json.Marshal(ev)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// post sends body with token and a proof by key (nil for none).
func (f *docsFixture) post(t *testing.T, token string, key *dpop.Key, body []byte) *httptest.ResponseRecorder {
	t.Helper()
	r := httptest.NewRequest(http.MethodPost, docsURL, bytes.NewReader(body))
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("Origin", "https://login.dev.dimo.org")
	if token != "" {
		r.Header.Set("Authorization", "DPoP "+token)
	}
	if key != nil {
		r.Header.Set("DPoP", dt.Proof(t, key, http.MethodPost, docsURL, token))
	}
	rec := httptest.NewRecorder()
	f.handler.ServeHTTP(rec, r)
	return rec
}

// A valid write is stored as the person's document about the car and
// answered 202 with the event id.
func TestDocuments_Valid(t *testing.T) {
	f := newDocsFixture(t)
	rec := f.post(t, f.token(t, nil), f.key, thingDefinition(t, nil))
	if rec.Code != http.StatusAccepted {
		t.Fatalf("status = %d (%s), want 202", rec.Code, rec.Body)
	}
	if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
		t.Fatalf("Content-Type = %q", ct)
	}
	if got := rec.Header().Get("Access-Control-Allow-Origin"); got != "https://login.dev.dimo.org" {
		t.Fatalf("Allow-Origin = %q", got)
	}
	var resp struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil || resp.ID != "0b6f4f39-5a0e-4d4b-8f53-6c8f0f7e3a21" {
		t.Fatalf("body = %s", rec.Body)
	}
	if len(f.pub.stored) != 1 {
		t.Fatalf("stored %d events, want 1", len(f.pub.stored))
	}
	ev := f.pub.stored[0]
	if ev.Subject != dt.Car || ev.Type != documents.TypeThingDefinition || ev.ID != resp.ID {
		t.Fatalf("stored header %+v", ev.CloudEventHeader)
	}
	if ev.Source != dt.Person || ev.Producer != dt.Person {
		t.Fatalf("source, producer = %q, %q; want %q", ev.Source, ev.Producer, dt.Person)
	}
	if ev.VoidsID != "" {
		t.Fatalf("VoidsID = %q", ev.VoidsID)
	}
	var data map[string]any
	if err := json.Unmarshal(ev.Data, &data); err != nil || data["name"] != "My F-150" {
		t.Fatalf("stored data = %s", ev.Data)
	}
}

// Each refusal has its status, and nothing is stored.
func TestDocuments_Refusals(t *testing.T) {
	f := newDocsFixture(t)
	other := dt.NewKey(t)
	cases := []struct {
		name string
		do   func() *httptest.ResponseRecorder
		want int
	}{
		{"no token", func() *httptest.ResponseRecorder {
			return f.post(t, "", nil, thingDefinition(t, nil))
		}, http.StatusUnauthorized},
		{"bad signature", func() *httptest.ResponseRecorder {
			tok := dt.SignWith(t, dt.NewDauth(t).Key, f.dauth.KID, f.dauth.Claims(f.key.Thumbprint()))
			return f.post(t, tok, f.key, thingDefinition(t, nil))
		}, http.StatusUnauthorized},
		{"wrong audience", func() *httptest.ResponseRecorder {
			tok := f.token(t, func(c *documents.Token) { c.Audience = jwt.ClaimStrings{"dq"} })
			return f.post(t, tok, f.key, thingDefinition(t, nil))
		}, http.StatusUnauthorized},
		{"expired", func() *httptest.ResponseRecorder {
			tok := f.token(t, func(c *documents.Token) {
				c.IssuedAt = jwt.NewNumericDate(time.Now().Add(-time.Hour))
				c.NotBefore = c.IssuedAt
				c.ExpiresAt = jwt.NewNumericDate(time.Now().Add(-5 * time.Minute))
			})
			return f.post(t, tok, f.key, thingDefinition(t, nil))
		}, http.StatusUnauthorized},
		{"missing proof", func() *httptest.ResponseRecorder {
			return f.post(t, f.token(t, nil), nil, thingDefinition(t, nil))
		}, http.StatusUnauthorized},
		{"bad proof", func() *httptest.ResponseRecorder {
			tok := f.token(t, nil)
			r := httptest.NewRequest(http.MethodPost, docsURL, bytes.NewReader(thingDefinition(t, nil)))
			r.Header.Set("Authorization", "DPoP "+tok)
			r.Header.Set("DPoP", dt.Proof(t, f.key, http.MethodPost, "https://din.example/elsewhere", tok))
			rec := httptest.NewRecorder()
			f.handler.ServeHTTP(rec, r)
			return rec
		}, http.StatusUnauthorized},
		{"proof key is not the token's", func() *httptest.ResponseRecorder {
			return f.post(t, f.token(t, nil), other, thingDefinition(t, nil))
		}, http.StatusUnauthorized},
		{"subject is not the token's vehicle", func() *httptest.ResponseRecorder {
			return f.post(t, f.token(t, nil), f.key, thingDefinition(t, func(ev map[string]any) { ev["subject"] = dt.OtherCar }))
		}, http.StatusForbidden},
		{"no documents:write", func() *httptest.ResponseRecorder {
			tok := f.token(t, func(c *documents.Token) {
				c.Grants = []documents.Grant{{Subject: dt.Car, Abilities: []string{"documents:read"}}}
			})
			return f.post(t, tok, f.key, thingDefinition(t, nil))
		}, http.StatusForbidden},
		{"wrong type", func() *httptest.ResponseRecorder {
			return f.post(t, f.token(t, nil), f.key, thingDefinition(t, func(ev map[string]any) { ev["type"] = "dimo.status" }))
		}, http.StatusBadRequest},
		{"subject not did:dimo", func() *httptest.ResponseRecorder {
			erc721 := "did:erc721:137:0xbA5738a18d83D41847dfFbDC6101d37C69c9B0cF:42"
			tok := f.token(t, func(c *documents.Token) {
				c.Grants = []documents.Grant{{Subject: erc721, Abilities: []string{documents.AbilityWrite}}}
			})
			return f.post(t, tok, f.key, thingDefinition(t, func(ev map[string]any) { ev["subject"] = erc721 }))
		}, http.StatusBadRequest},
		{"invalid data", func() *httptest.ResponseRecorder {
			return f.post(t, f.token(t, nil), f.key, thingDefinition(t, func(ev map[string]any) {
				ev["data"] = map[string]any{"name": "Car", "year": 1850}
			}))
		}, http.StatusBadRequest},
		{"oversized", func() *httptest.ResponseRecorder {
			big := thingDefinition(t, func(ev map[string]any) {
				ev["data"] = map[string]any{"name": "Car", "make": strings.Repeat("a", documents.MaxBodyBytes)}
			})
			return f.post(t, f.token(t, nil), f.key, big)
		}, http.StatusRequestEntityTooLarge},
		{"GET", func() *httptest.ResponseRecorder {
			rec := httptest.NewRecorder()
			f.handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, docsURL, nil))
			return rec
		}, http.StatusMethodNotAllowed},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := tc.do()
			t.Logf("%d %s", rec.Code, strings.TrimSpace(rec.Body.String()))
			if rec.Code != tc.want {
				t.Fatalf("status = %d (%s), want %d", rec.Code, rec.Body, tc.want)
			}
			if tc.want == http.StatusUnauthorized && !strings.HasPrefix(rec.Header().Get("WWW-Authenticate"), "DPoP") {
				t.Fatalf("WWW-Authenticate = %q, want the DPoP scheme", rec.Header().Get("WWW-Authenticate"))
			}
			if len(f.pub.stored) != 0 {
				t.Fatalf("stored %d events on a refusal", len(f.pub.stored))
			}
		})
	}
}

// A WAL that does not acknowledge is retryable.
func TestDocuments_PublishUnavailable(t *testing.T) {
	f := newDocsFixture(t)
	f.pub.err = stream.ErrUnavailable
	rec := f.post(t, f.token(t, nil), f.key, thingDefinition(t, nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503", rec.Code)
	}
}

// The browser's preflight is answered without a token.
func TestDocuments_Preflight(t *testing.T) {
	f := newDocsFixture(t)
	r := httptest.NewRequest(http.MethodOptions, docsURL, nil)
	r.Header.Set("Origin", "http://localhost:3000")
	r.Header.Set("Access-Control-Request-Method", "POST")
	r.Header.Set("Access-Control-Request-Headers", "authorization,dpop,content-type")
	rec := httptest.NewRecorder()
	f.handler.ServeHTTP(rec, r)
	if rec.Code != http.StatusNoContent || rec.Header().Get("Access-Control-Allow-Origin") != "http://localhost:3000" {
		t.Fatalf("status = %d, Allow-Origin = %q", rec.Code, rec.Header().Get("Access-Control-Allow-Origin"))
	}
}
