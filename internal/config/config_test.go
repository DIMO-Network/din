package config

import (
	"strings"
	"testing"
	"time"
)

// S3_KMS_KEY_ID must be a KMS ARN: DuckLake's S3 secret KMS_KEY_ID wants the full
// ARN form, so a bare key-id or typo is rejected at config load rather than 400ing
// at runtime (or CrashLooping the write tier).
func TestIsKMSKeyARN(t *testing.T) {
	for in, want := range map[string]bool{
		"arn:aws:kms:us-east-2:123456789012:key/abc-123":  true,
		"arn:aws:kms:us-east-2:123456789012:alias/my-key": true,
		"arn:aws-us-gov:kms:us-gov-west-1:1:key/x":        true,
		"arn:aws-cn:kms:cn-north-1:1:key/x":               true,
		"abc-123-bare-key-id":                             false,
		"alias/my-key":                                    false,
		"arn:aws:s3:::bucket":                             false, // ARN but not KMS
		"":                                                false,
	} {
		if got := isKMSKeyARN(in); got != want {
			t.Errorf("isKMSKeyARN(%q) = %v, want %v", in, got, want)
		}
	}
}

// ConsumerStaleness must stay below SnapshotKeep. Otherwise a consumer can be
// un-reported for longer than snapshots are retained, so the expiry floor can
// never protect its cursor and ranges it hasn't read are reclaimed (SR-15).
func TestValidateMaintenance_StalenessBelowSnapshotKeep(t *testing.T) {
	cases := []struct {
		name      string
		staleness time.Duration
		keep      time.Duration
		wantErr   bool
	}{
		{"below is valid", time.Hour, 72 * time.Hour, false},
		{"equal is invalid", 72 * time.Hour, 72 * time.Hour, true},
		{"above is invalid", 96 * time.Hour, 72 * time.Hour, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := Settings{LakeConsumerStaleness: tc.staleness, LakeSnapshotKeep: tc.keep}
			err := s.validateMaintenance()
			if (err != nil) != tc.wantErr {
				t.Fatalf("validateMaintenance() err = %v, wantErr %v", err, tc.wantErr)
			}
		})
	}
}

// The /v2/documents settings: off without a JWKS URL; with one, dauth's
// issuer is required, the audience defaults to din and the CORS origins to
// the dev login and localhost:3000.
func TestLoadDocuments(t *testing.T) {
	const (
		issuer = "https://dauth.dev.dimo.org/exchange"
		jwks   = "https://dauth.dev.dimo.org/exchange/keys"
	)
	cases := []struct {
		name    string
		env     map[string]string
		wantErr bool
		check   func(t *testing.T, s Settings)
	}{
		{name: "off by default", check: func(t *testing.T, s Settings) {
			if s.DocumentsJWKSURL != "" {
				t.Fatalf("DocumentsJWKSURL = %q, want empty", s.DocumentsJWKSURL)
			}
		}},
		{name: "defaults", env: map[string]string{
			"DOCUMENTS_TOKEN_ISSUER_URL": issuer, "DOCUMENTS_TOKEN_JWK_KEY_SET_URL": jwks,
		}, check: func(t *testing.T, s Settings) {
			if s.DocumentsIssuerURL != issuer || s.DocumentsJWKSURL != jwks {
				t.Fatalf("issuer, JWKS = %q, %q", s.DocumentsIssuerURL, s.DocumentsJWKSURL)
			}
			if s.DocumentsAudience != "din" {
				t.Fatalf("audience = %q, want din", s.DocumentsAudience)
			}
			want := []string{"https://login.dev.dimo.org", "http://localhost:3000"}
			if strings.Join(s.DocumentsCORSOrigins, ",") != strings.Join(want, ",") {
				t.Fatalf("CORS origins = %v, want %v", s.DocumentsCORSOrigins, want)
			}
		}},
		{name: "set", env: map[string]string{
			"DOCUMENTS_TOKEN_ISSUER_URL": issuer, "DOCUMENTS_TOKEN_JWK_KEY_SET_URL": jwks,
			"DOCUMENTS_TOKEN_AUDIENCE": "din-const1", "DOCUMENTS_PUBLIC_URL": "https://din-attest.example",
			"DOCUMENTS_CORS_ORIGINS": " https://login.dimo.org , ,https://login.dev.dimo.org",
		}, check: func(t *testing.T, s Settings) {
			if s.DocumentsAudience != "din-const1" || s.DocumentsPublicURL != "https://din-attest.example" {
				t.Fatalf("audience, public URL = %q, %q", s.DocumentsAudience, s.DocumentsPublicURL)
			}
			if strings.Join(s.DocumentsCORSOrigins, ",") != "https://login.dimo.org,https://login.dev.dimo.org" {
				t.Fatalf("CORS origins = %v", s.DocumentsCORSOrigins)
			}
		}},
		{name: "JWKS without issuer", env: map[string]string{"DOCUMENTS_TOKEN_JWK_KEY_SET_URL": jwks}, wantErr: true},
		{name: "issuer without JWKS", env: map[string]string{"DOCUMENTS_TOKEN_ISSUER_URL": issuer}, wantErr: true},
		{name: "relative JWKS URL", env: map[string]string{
			"DOCUMENTS_TOKEN_ISSUER_URL": issuer, "DOCUMENTS_TOKEN_JWK_KEY_SET_URL": "/exchange/keys",
		}, wantErr: true},
		{name: "relative public URL", env: map[string]string{
			"DOCUMENTS_TOKEN_ISSUER_URL": issuer, "DOCUMENTS_TOKEN_JWK_KEY_SET_URL": jwks,
			"DOCUMENTS_PUBLIC_URL": "din-attest.example",
		}, wantErr: true},
		{name: "public URL with a path", env: map[string]string{
			"DOCUMENTS_TOKEN_ISSUER_URL": issuer, "DOCUMENTS_TOKEN_JWK_KEY_SET_URL": jwks,
			"DOCUMENTS_PUBLIC_URL": "https://din-attest.example/v2/documents",
		}, wantErr: true},
		{name: "wildcard origin", env: map[string]string{
			"DOCUMENTS_TOKEN_ISSUER_URL": issuer, "DOCUMENTS_TOKEN_JWK_KEY_SET_URL": jwks,
			"DOCUMENTS_CORS_ORIGINS": "*",
		}, wantErr: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			for _, k := range []string{"DOCUMENTS_TOKEN_ISSUER_URL", "DOCUMENTS_TOKEN_JWK_KEY_SET_URL",
				"DOCUMENTS_TOKEN_AUDIENCE", "DOCUMENTS_PUBLIC_URL", "DOCUMENTS_CORS_ORIGINS"} {
				t.Setenv(k, tc.env[k])
			}
			var s Settings
			err := s.loadDocuments()
			if (err != nil) != tc.wantErr {
				t.Fatalf("loadDocuments() err = %v, wantErr %v", err, tc.wantErr)
			}
			if tc.check != nil {
				tc.check(t, s)
			}
		})
	}
}

func TestLoadErase(t *testing.T) {
	cases := []struct {
		name    string
		env     map[string]string
		hard    time.Duration
		wantErr bool
		check   func(*testing.T, Settings)
	}{
		{name: "off by default", check: func(t *testing.T, s Settings) {
			if s.EraseDirectoryURL != "" {
				t.Errorf("EraseDirectoryURL = %q, want empty", s.EraseDirectoryURL)
			}
		}},
		{name: "defaults", env: map[string]string{"ERASE_DIRECTORY_URL": "https://did.example"}, check: func(t *testing.T, s Settings) {
			if s.EraseInterval != 30*time.Second || s.EraseSettle != 10*time.Minute {
				t.Errorf("interval/settle = %v/%v, want 30s/10m", s.EraseInterval, s.EraseSettle)
			}
		}},
		{name: "relative url", env: map[string]string{"ERASE_DIRECTORY_URL": "did.example"}, wantErr: true},
		{name: "settle below floor", env: map[string]string{"ERASE_DIRECTORY_URL": "https://did.example", "ERASE_SETTLE": "1m"}, wantErr: true},
		// Default hard cap 5m: 5m + the 5m flush timeout.
		{name: "old 8m floor refused", env: map[string]string{"ERASE_DIRECTORY_URL": "https://did.example", "ERASE_SETTLE": "8m"}, wantErr: true},
		{name: "just under floor", env: map[string]string{"ERASE_DIRECTORY_URL": "https://did.example", "ERASE_SETTLE": "9m59s"}, wantErr: true},
		{name: "settle at floor", env: map[string]string{"ERASE_DIRECTORY_URL": "https://did.example", "ERASE_SETTLE": "10m"}},
		// Hard cap 10m: the flush timeout caps at 5m, floor 15m.
		{name: "floor follows hard cap", hard: 10 * time.Minute,
			env: map[string]string{"ERASE_DIRECTORY_URL": "https://did.example", "ERASE_SETTLE": "14m"}, wantErr: true},
		{name: "at floor for a 10m hard cap", hard: 10 * time.Minute,
			env: map[string]string{"ERASE_DIRECTORY_URL": "https://did.example", "ERASE_SETTLE": "15m"}},
		// Hard cap 2m: 2m + the 4m flush timeout (hard+2m), floor 6m.
		{name: "flush timeout follows a small hard cap", hard: 2 * time.Minute,
			env: map[string]string{"ERASE_DIRECTORY_URL": "https://did.example", "ERASE_SETTLE": "5m59s"}, wantErr: true},
		{name: "at floor for a 2m hard cap", hard: 2 * time.Minute,
			env: map[string]string{"ERASE_DIRECTORY_URL": "https://did.example", "ERASE_SETTLE": "6m"}},
		// Hard cap 10s: hard+flush would be 2m20s; the floor never drops below hard + 3m.
		{name: "never below hard + 3m", hard: 10 * time.Second,
			env: map[string]string{"ERASE_DIRECTORY_URL": "https://did.example", "ERASE_SETTLE": "3m9s"}, wantErr: true},
		{name: "at hard + 3m for a 10s hard cap", hard: 10 * time.Second,
			env: map[string]string{"ERASE_DIRECTORY_URL": "https://did.example", "ERASE_SETTLE": "3m10s"}},
		{name: "trailing slash trimmed", env: map[string]string{"ERASE_DIRECTORY_URL": "http://did.svc:8080//"}, check: func(t *testing.T, s Settings) {
			if s.EraseDirectoryURL != "http://did.svc:8080" {
				t.Errorf("EraseDirectoryURL = %q, want no trailing slash", s.EraseDirectoryURL)
			}
		}},
		{name: "path kept, trailing slash trimmed", env: map[string]string{"ERASE_DIRECTORY_URL": "https://d.example/dir/"}, check: func(t *testing.T, s Settings) {
			if s.EraseDirectoryURL != "https://d.example/dir" {
				t.Errorf("EraseDirectoryURL = %q, want https://d.example/dir", s.EraseDirectoryURL)
			}
		}},
		{name: "bad interval", env: map[string]string{"ERASE_DIRECTORY_URL": "https://did.example", "ERASE_POLL_INTERVAL": "0s"}, wantErr: true},
		{name: "settle unchecked when off", env: map[string]string{"ERASE_SETTLE": "1m"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			for _, k := range []string{"ERASE_DIRECTORY_URL", "ERASE_POLL_INTERVAL", "ERASE_SETTLE"} {
				t.Setenv(k, tc.env[k])
			}
			s := Settings{SinkMaxAgeHard: tc.hard}
			err := s.loadErase()
			if (err != nil) != tc.wantErr {
				t.Fatalf("loadErase() err = %v, wantErr %v", err, tc.wantErr)
			}
			if tc.check != nil {
				tc.check(t, s)
			}
		})
	}
}
