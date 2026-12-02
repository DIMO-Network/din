package documents_test

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/DIMO-Network/din/internal/documents"
)

var origins = []string{"https://login.dev.dimo.org", "http://localhost:3000"}

func corsDo(t *testing.T, method, origin string, headers map[string]string) (*httptest.ResponseRecorder, bool) {
	t.Helper()
	reached := false
	next := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		reached = true
		w.WriteHeader(http.StatusAccepted)
	})
	r := httptest.NewRequest(method, docsURL, nil)
	if origin != "" {
		r.Header.Set("Origin", origin)
	}
	for k, v := range headers {
		r.Header.Set(k, v)
	}
	rec := httptest.NewRecorder()
	documents.CORS(origins)(next).ServeHTTP(rec, r)
	return rec, reached
}

func TestCORS_Preflight(t *testing.T) {
	preflight := map[string]string{
		"Access-Control-Request-Method":  "POST",
		"Access-Control-Request-Headers": "authorization,dpop,content-type",
	}
	for _, origin := range origins {
		t.Run(origin, func(t *testing.T) {
			rec, reached := corsDo(t, http.MethodOptions, origin, preflight)
			if reached {
				t.Fatal("a preflight must not reach the handler")
			}
			if rec.Code != http.StatusNoContent {
				t.Fatalf("status = %d, want 204", rec.Code)
			}
			h := rec.Header()
			if got := h.Get("Access-Control-Allow-Origin"); got != origin {
				t.Fatalf("Allow-Origin = %q, want %q", got, origin)
			}
			if got := h.Get("Access-Control-Allow-Methods"); !strings.Contains(got, "POST") {
				t.Fatalf("Allow-Methods = %q, want POST", got)
			}
			allowed := strings.ToLower(h.Get("Access-Control-Allow-Headers"))
			for _, want := range []string{"authorization", "dpop", "content-type"} {
				if !strings.Contains(allowed, want) {
					t.Fatalf("Allow-Headers = %q, missing %s", allowed, want)
				}
			}
			if h.Get("Access-Control-Allow-Credentials") != "" {
				t.Fatal("no credentials: the token travels in a header, not a cookie")
			}
			if !strings.Contains(strings.Join(h.Values("Vary"), ","), "Origin") {
				t.Fatalf("Vary = %v, want Origin", h.Values("Vary"))
			}
		})
	}
}

func TestCORS_PreflightFromAnotherOrigin(t *testing.T) {
	rec, reached := corsDo(t, http.MethodOptions, "https://evil.example", map[string]string{
		"Access-Control-Request-Method": "POST",
	})
	if reached || rec.Code != http.StatusForbidden {
		t.Fatalf("status = %d reached = %v, want 403 without reaching the handler", rec.Code, reached)
	}
	if rec.Header().Get("Access-Control-Allow-Origin") != "" {
		t.Fatal("no Allow-Origin for an origin not on the list")
	}
}

func TestCORS_Request(t *testing.T) {
	t.Run("allowed origin", func(t *testing.T) {
		rec, reached := corsDo(t, http.MethodPost, "https://login.dev.dimo.org", nil)
		if !reached || rec.Code != http.StatusAccepted {
			t.Fatalf("status = %d reached = %v", rec.Code, reached)
		}
		if got := rec.Header().Get("Access-Control-Allow-Origin"); got != "https://login.dev.dimo.org" {
			t.Fatalf("Allow-Origin = %q", got)
		}
	})
	t.Run("other origin", func(t *testing.T) {
		rec, reached := corsDo(t, http.MethodPost, "https://evil.example", nil)
		if !reached {
			t.Fatal("the token, not the origin, authorizes; the browser enforces CORS")
		}
		if rec.Header().Get("Access-Control-Allow-Origin") != "" {
			t.Fatal("no Allow-Origin for an origin not on the list")
		}
	})
	t.Run("no origin", func(t *testing.T) {
		rec, reached := corsDo(t, http.MethodPost, "", nil)
		if !reached || rec.Header().Get("Access-Control-Allow-Origin") != "" {
			t.Fatalf("reached = %v, Allow-Origin = %q", reached, rec.Header().Get("Access-Control-Allow-Origin"))
		}
	})
}
