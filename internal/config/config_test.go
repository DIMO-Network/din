package config

import (
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// loadWithRequiredEnvErr runs Load with the minimum required environment plus
// any extra overrides, returning Load's error for validation tests.
func loadWithRequiredEnvErr(t *testing.T, extra map[string]string) (Settings, error) {
	t.Helper()
	dir := t.TempDir()
	base := map[string]string{
		"DUCKLAKE_CATALOG_DSN":    filepath.Join(dir, "meta.ducklake"),
		"DUCKLAKE_DATA_PATH":      filepath.Join(dir, "data"),
		"VEHICLE_NFT_ADDRESS":     "0x45fbCD3ef7361d156e8b16F5538AE36DEdf61Da8",
		"AFTERMARKET_NFT_ADDRESS": "0x325b45949C833986bC98e98a49F3CA5C5c4643B5",
		"SYNTHETIC_NFT_ADDRESS":   "0x78513c8CB4D6B6079f813850376bc9c7fc8aE67f",
	}
	for k, v := range base {
		t.Setenv(k, v)
	}
	for k, v := range extra {
		t.Setenv(k, v)
	}
	return Load()
}

// loadWithRequiredEnv is loadWithRequiredEnvErr for the happy path — the
// wiring-level counterpart to the pure-function tests below, so a new
// setting's default and env override are both pinned.
func loadWithRequiredEnv(t *testing.T, extra map[string]string) Settings {
	t.Helper()
	s, err := loadWithRequiredEnvErr(t, extra)
	if err != nil {
		t.Fatalf("Load() failed: %v", err)
	}
	return s
}

// NATS_DUPLICATE_WINDOW tunes the INGEST_RAW dedup horizon: it must exceed the
// slowest device's retry backoff after an unobserved publish success, or the
// retry lands outside the window and dedups nowhere (scale review #16).
func TestLoad_NATSDuplicateWindow(t *testing.T) {
	if got := loadWithRequiredEnv(t, nil).NATSDuplicateWindow; got != 2*time.Minute {
		t.Fatalf("default NATSDuplicateWindow = %v, want 2m", got)
	}
	if got := loadWithRequiredEnv(t, map[string]string{"NATS_DUPLICATE_WINDOW": "10m"}).NATSDuplicateWindow; got != 10*time.Minute {
		t.Fatalf("NATSDuplicateWindow override = %v, want 10m", got)
	}
}

// NATS_DUPLICATE_WINDOW must fit the stream it configures: nats-server
// hard-rejects a stream whose Duplicates exceeds MaxAge (48h for INGEST_RAW)
// at provisioning — a boot-time CrashLoop instead of a config error — and a
// zero or negative window would ask for no dedup at all. Reject both at load.
func TestLoad_NATSDuplicateWindowValidation(t *testing.T) {
	cases := []struct {
		name    string
		val     string
		wantErr bool
	}{
		{"upper bound (the raw MaxAge) is valid", "48h", false},
		{"above the raw MaxAge", "48h1s", true},
		{"zero", "0s", true},
		{"negative", "-1m", true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := loadWithRequiredEnvErr(t, map[string]string{"NATS_DUPLICATE_WINDOW": tc.val})
			if (err != nil) != tc.wantErr {
				t.Fatalf("Load() with NATS_DUPLICATE_WINDOW=%s err = %v, wantErr %v", tc.val, err, tc.wantErr)
			}
		})
	}
}

// ATTEST_RPC_MAX_CONCURRENT caps concurrent ERC-1271 eth_calls — event.Source
// (the call target) is caller-controlled, so the cap must exist out of the box
// (scale review #3).
func TestLoad_AttestRPCMaxConcurrent(t *testing.T) {
	if got := loadWithRequiredEnv(t, nil).AttestRPCMaxConcurrent; got != 16 {
		t.Fatalf("default AttestRPCMaxConcurrent = %d, want 16", got)
	}
	if got := loadWithRequiredEnv(t, map[string]string{"ATTEST_RPC_MAX_CONCURRENT": "4"}).AttestRPCMaxConcurrent; got != 4 {
		t.Fatalf("AttestRPCMaxConcurrent override = %d, want 4", got)
	}
}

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
