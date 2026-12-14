// Package config loads din's runtime configuration from the environment.
// Variable names stay dis-compatible wherever the semantics carried over.
package config

import (
	"encoding/base64"
	"errors"
	"fmt"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/ethereum/go-ethereum/common"
)

// Settings is the full runtime configuration.
type Settings struct {
	LogLevel string

	// HTTP servers.
	ConnectionAddr  string // DIS_CONNECTION_ADDRESS
	AttestationAddr string // DIS_ATTESTATION_ADDRESS
	OpsAddr         string
	TLSCertFile     string
	TLSKeyFile      string
	TLSClientCAFile string
	MaxBodyBytes    int64
	RateLimitRPS    float64
	RateLimitBurst  int

	// Auth.
	TokenExchangeIssuer    string
	TokenExchangeKeySetURL string

	// Sources: relays whose certificate names their DID (did-directory
	// docs/2026-10-24-sources.md). Empty SourcesOrgHostURL turns them away.
	SourcesOrgHostURL   string // SOURCES_ORG_HOST_URL: asked whether a source may write
	SourcesDirectoryURL string // SOURCES_DIRECTORY_URL: resolves signing keys
	SourcesDauthURL     string // SOURCES_DAUTH_URL: where din signs in
	SourcesDID          string // SOURCES_DID: din's own DID, an issuer on the host
	SourcesKeyFile      string // SOURCES_KEY_FILE: PEM P-256 key for SourcesDID#signing
	// SourcesGrantTTL is how long a grant answer is reused per (source,
	// vehicle); it bounds how late a revocation takes effect.
	SourcesGrantTTL time.Duration // SOURCES_GRANT_TTL, default 1m

	// Documents: POST /v2/documents on the attestation listener, where a
	// person writes documents about a did:dimo car they control, under an
	// access token from dauth's /exchange (DPoP-bound, aud din, holding
	// documents:write). Empty DocumentsJWKSURL leaves the route off.
	DocumentsIssuerURL string // DOCUMENTS_TOKEN_ISSUER_URL: dauth's EXCHANGE_ISSUER, e.g. https://dauth.dimo.zone/exchange
	DocumentsJWKSURL   string // DOCUMENTS_TOKEN_JWK_KEY_SET_URL: dauth's <public URL>/exchange/keys
	DocumentsAudience  string // DOCUMENTS_TOKEN_AUDIENCE: the aud tokens must carry, default din
	// DocumentsPublicURL is the origin clients address din's attestation
	// listener at, for the DPoP proof's htu behind a proxy. Empty uses the
	// request's Host and X-Forwarded-Proto.
	DocumentsPublicURL string // DOCUMENTS_PUBLIC_URL
	// DocumentsCORSOrigins are the browser origins that may call the route.
	DocumentsCORSOrigins []string // DOCUMENTS_CORS_ORIGINS, comma-separated

	// Chain / module registry.
	ChainID               uint64 // DIMO_REGISTRY_CHAIN_ID
	VehicleNFTAddress     common.Address
	AftermarketNFTAddress common.Address
	SyntheticNFTAddress   common.Address
	RPCURL                string // for ERC-1271 attestation checks

	// NATS.
	NATSMode     string // embedded | external
	NATSURL      string
	NATSStoreDir string
	NATSReplicas int
	// NATSStreamPartitions splits INGEST_RAW into N streams by subject
	// hash. Changing it re-routes subjects; drain the old streams first.
	NATSStreamPartitions int
	// NATSStreamMaxBytes caps each partition stream's on-disk size (bytes), a
	// hard backstop so a prolonged sink stall can't grow the WAL without bound
	// before MaxAge (48h) reclaims it. 0 (default) = unlimited.
	NATSStreamMaxBytes int64
	// SignalsMaxBytes / EventsMaxBytes are the on-disk backstops for the decoded
	// DIMO_SIGNALS / DIMO_EVENTS streams. 0 (default) keeps the prod-sized caps
	// that match vehicle-triggers-api; lower them on small nodes whose JetStream
	// file store can't fit them (a MaxBytes above the store fails creation 10047).
	SignalsMaxBytes int64
	EventsMaxBytes  int64

	// Storage.
	BlobBucket string
	BlobPrefix string
	// BlobEncryptionKey is a base64-encoded 32-byte key. When set, externalized
	// blob payloads are AES-256-GCM sealed before upload so a leaked blob-bucket
	// credential yields ciphertext — the at-rest parity for blobs that DuckLake
	// ENCRYPTED gives the lake. Must match dq's key. Empty leaves blobs as-is
	// (only whatever bucket-default SSE applies).
	BlobEncryptionKey string // BLOB_ENCRYPTION_KEY
	DocumentSizeLimit int    // DOCUMENT_SIZE_THRESHOLD
	S3Region          string
	S3AccessKeyID     string
	S3SecretAccessKey string
	S3Endpoint        string
	// S3KMSKeyID is the customer-managed KMS key ARN for S3 SSE-KMS, applied to
	// both the blob-store PutObject and DuckLake's httpfs Parquet writes. Empty
	// leaves the bucket default (SSE-S3) in place — no per-object KMS key.
	S3KMSKeyID string // S3_KMS_KEY_ID

	// DuckLake. The catalog database is PostgreSQL in production
	// (multi-process writes) or a local file for dev/test; DataPath is
	// where Parquet lands and is immutable once the catalog exists.
	LakeCatalogDSN     string // DUCKLAKE_CATALOG_DSN
	LakeDataPath       string // DUCKLAKE_DATA_PATH: s3://bucket/prefix/ or absolute path
	LakeTempDirectory  string // DUCKDB_TEMP_DIRECTORY: DuckDB spill volume (e.g. /tmp/duckdb)
	LakeMemoryLimit    string // DUCKDB_MEMORY_LIMIT, e.g. "1GB"
	LakeThreads        int    // DUCKDB_THREADS
	LakeTargetFileSize string // LAKE_TARGET_FILE_SIZE, e.g. "512MB"
	LakeRowGroupSize   int    // LAKE_ROW_GROUP_SIZE: parquet rows per row group, raw_events only (default 16384)
	LakeParquetVersion string // LAKE_PARQUET_VERSION: "1" or "2" (default 2)
	LakeCompression    string // LAKE_COMPRESSION: snappy (default) | zstd | lz4 | uncompressed
	LakeExtensionDir   string // DUCKDB_EXTENSION_DIR: pre-baked DuckDB extensions
	// LakeEncryptionEnabled turns on DuckLake's ENCRYPTED mode: every data file
	// is written with Parquet AES-GCM encryption and its per-file key is kept in
	// the catalog, so a leaked DataPath bucket is useless ciphertext without
	// catalog access. The catalog is the trust root once this is on. Decided at
	// creation; treat as immutable for a given catalog.
	//
	// With it on, din also pins the catalog-global DuckLake option
	// hive_file_pattern=true at every boot. DuckDB 1.5.x needs it: otherwise it
	// writes encrypted inserts to flat paths but flushes inlined rows to hive
	// paths, and its compactor fails every maintenance cycle on the mixed
	// partitions ("Files have different hive partition path"). The cost: object
	// keys carry the partition values (raw_events' type and date, dq's
	// subject_bucket and date), as 1.5.x's flush and 2.0's merge already did.
	// File contents stay encrypted. See lake.Config.Encrypted.
	LakeEncryptionEnabled bool // LAKE_ENCRYPTION_ENABLED

	// Erasure on hard delete (internal/erase). Off unless EraseDirectoryURL is
	// set; there is no other switch. Runs in the maintenance process.
	EraseDirectoryURL string        // ERASE_DIRECTORY_URL: did-directory base URL (export feed + /control)
	EraseInterval     time.Duration // ERASE_POLL_INTERVAL, default 30s
	// EraseSettle is how long after the first lake pass the second runs. It
	// must outlast the sink's fetch-to-commit window: SINK_MAX_AGE_HARD plus
	// the flush timeout min(5m, SINK_MAX_AGE_HARD+2m), and at least
	// SINK_MAX_AGE_HARD + 3m. Default 10m (the floor at the 5m hard cap).
	EraseSettle time.Duration // ERASE_SETTLE

	// Lake maintenance (compaction, snapshot expiry, file cleanup).
	// Run exactly one maintenance process per catalog. SnapshotKeep
	// must exceed the slowest downstream consumer's lag: expiring a
	// snapshot a consumer has not read truncates its change feed.
	LakeMaintenanceEnabled bool          // LAKE_MAINTENANCE_ENABLED
	LakeMaintInterval      time.Duration // LAKE_MAINTENANCE_INTERVAL
	LakeSnapshotKeep       time.Duration // LAKE_SNAPSHOT_RETENTION
	// LakeConsumerStaleness is how long a downstream consumer may go
	// without reporting progress before expiry stops protecting its
	// cursor. Must exceed a healthy consumer's reporting gap, stay well
	// below LakeSnapshotKeep.
	LakeConsumerStaleness time.Duration // LAKE_CONSUMER_STALENESS
	// LakeOrphanRetention is the orphan-file deletion window — the
	// disaster-recovery budget after a catalog restore (B6): orphans younger
	// than this survive the sweep. Negative disables the sweep (post-restore
	// guard). Default 7 days (lake.MaintConfig).
	LakeOrphanRetention time.Duration // LAKE_ORPHAN_RETENTION
	// LakeCleanupGrace is how long a superseded data file (merged away,
	// rewritten, or released by expiry) survives before its bytes are
	// deleted. Must exceed the slowest reader transaction against the lake —
	// readers plan file lists against a pinned snapshot and then read object
	// storage for minutes; immediate deletion 404s them mid-transaction.
	// Negative restores immediate cleanup. Default 30m (lake.MaintConfig).
	LakeCleanupGrace time.Duration // LAKE_CLEANUP_GRACE
	// LakeWriterConnections is how many pinned DuckDB connections each sink's
	// writer round-robins bundles across, so several bundles' S3 uploads overlap.
	// >1 raises per-partition write throughput; the DuckDB pool is sized for it.
	LakeWriterConnections int // LAKE_WRITER_CONNECTIONS
	// LakeMergeMaxFilesPerCall is an explicit ceiling on how many files one
	// compaction sub-call rewrites (ducklake_merge_adjacent_files'
	// max_compacted_files) — the memory-batching lever. Zero (the default) lets
	// the maintainer derive a memory-safe ceiling from DUCKDB_MEMORY_LIMIT and
	// the observed average file size, and ramp up to it from a small first
	// sub-call. Set a positive value only to pin the ceiling by hand. See
	// lake.MaintConfig.MergeMaxFilesPerCall and issue #11.
	LakeMergeMaxFilesPerCall int // LAKE_MERGE_MAX_FILES_PER_CALL
	// LakeRewriteDeleteThreshold is the deleted-row fraction at which
	// maintenance rewrites a data file live-rows-only
	// (ducklake_rewrite_data_files' delete_threshold), un-blocking
	// merge_adjacent_files on delete-churned tables. Zero takes the default
	// (0.5); negative disables the rewrite step. See
	// lake.MaintConfig.RewriteDeleteThreshold.
	LakeRewriteDeleteThreshold float64 // LAKE_REWRITE_DELETE_THRESHOLD

	// Sink (ingest batching). Zero takes the sink package default. Exposed to
	// tune flush size vs latency — e.g. raise SinkMaxAgeHard to cut tiny Parquet
	// files on low-traffic partitions, at the cost of higher latency-to-durable.
	SinkMaxRowsPerFlush  uint64        // SINK_MAX_ROWS_PER_FLUSH
	SinkMaxBytesPerFlush uint64        // SINK_MAX_BYTES_PER_FLUSH
	SinkMinFlushBytes    uint64        // SINK_MIN_FLUSH_BYTES
	SinkMaxAge           time.Duration // SINK_MAX_AGE
	SinkMaxAgeHard       time.Duration // SINK_MAX_AGE_HARD
	SinkWorkers          uint64        // SINK_WORKERS
	SinkDrainTimeout     time.Duration // SINK_DRAIN_TIMEOUT

	// Modules.
	DecodeStreamEnabled bool

	// Validation.
	FingerprintValidation bool
	AllowableTimeSkew     time.Duration
}

// Load reads Settings from the environment, applying defaults.
func Load() (Settings, error) {
	s := Settings{
		LogLevel:               env("LOG_LEVEL", "info"),
		ConnectionAddr:         env("DIS_CONNECTION_ADDRESS", "0.0.0.0:9443"),
		AttestationAddr:        env("DIS_ATTESTATION_ADDRESS", "0.0.0.0:9442"),
		OpsAddr:                env("OPS_ADDRESS", "0.0.0.0:8080"),
		TLSCertFile:            os.Getenv("TLS_CERT_FILE"),
		TLSKeyFile:             os.Getenv("TLS_KEY_FILE"),
		TLSClientCAFile:        os.Getenv("TLS_CA_CERT_FILE"),
		TokenExchangeIssuer:    os.Getenv("TOKEN_EXCHANGE_ISSUER_URL"),
		TokenExchangeKeySetURL: os.Getenv("TOKEN_EXCHANGE_JWK_KEY_SET_URL"),
		RPCURL:                 os.Getenv("RPC_URL"),
		SourcesOrgHostURL:      os.Getenv("SOURCES_ORG_HOST_URL"),
		SourcesDirectoryURL:    os.Getenv("SOURCES_DIRECTORY_URL"),
		SourcesDauthURL:        os.Getenv("SOURCES_DAUTH_URL"),
		SourcesDID:             os.Getenv("SOURCES_DID"),
		SourcesKeyFile:         os.Getenv("SOURCES_KEY_FILE"),
		NATSMode:               env("NATS_MODE", "external"),
		NATSURL:                env("NATS_URL", "nats://localhost:4222"),
		NATSStoreDir:           env("NATS_STORE_DIR", "/data/nats"),
		BlobBucket:             os.Getenv("BLOB_BUCKET"),
		BlobPrefix:             env("BLOB_PREFIX", "cloudevent/blobs/"),
		BlobEncryptionKey:      os.Getenv("BLOB_ENCRYPTION_KEY"),
		LakeCatalogDSN:         os.Getenv("DUCKLAKE_CATALOG_DSN"),
		LakeDataPath:           os.Getenv("DUCKLAKE_DATA_PATH"),
		LakeTempDirectory:      os.Getenv("DUCKDB_TEMP_DIRECTORY"),
		LakeMemoryLimit:        os.Getenv("DUCKDB_MEMORY_LIMIT"),
		LakeTargetFileSize:     env("LAKE_TARGET_FILE_SIZE", "512MB"),
		LakeParquetVersion:     env("LAKE_PARQUET_VERSION", "2"),
		LakeCompression:        env("LAKE_COMPRESSION", "snappy"),
		LakeExtensionDir:       os.Getenv("DUCKDB_EXTENSION_DIR"),
		S3Region:               os.Getenv("S3_AWS_REGION"),
		S3AccessKeyID:          os.Getenv("S3_AWS_ACCESS_KEY_ID"),
		S3SecretAccessKey:      os.Getenv("S3_AWS_SECRET_ACCESS_KEY"),
		S3Endpoint:             os.Getenv("S3_ENDPOINT"),
		S3KMSKeyID:             os.Getenv("S3_KMS_KEY_ID"),
	}

	var err error
	if s.ChainID, err = envUint("DIMO_REGISTRY_CHAIN_ID", 137); err != nil {
		return s, err
	}
	if s.VehicleNFTAddress, err = envAddress("VEHICLE_NFT_ADDRESS"); err != nil {
		return s, err
	}
	if s.AftermarketNFTAddress, err = envAddress("AFTERMARKET_NFT_ADDRESS"); err != nil {
		return s, err
	}
	if s.SyntheticNFTAddress, err = envAddress("SYNTHETIC_NFT_ADDRESS"); err != nil {
		return s, err
	}

	docLimit, err := envUint("DOCUMENT_SIZE_THRESHOLD", 1<<20)
	if err != nil {
		return s, err
	}
	s.DocumentSizeLimit = int(docLimit)

	maxBody, err := envUint("MAX_BODY_BYTES", 32<<20)
	if err != nil {
		return s, err
	}
	s.MaxBodyBytes = int64(maxBody)

	rps, err := envUint("RATE_LIMIT_RPS", 0)
	if err != nil {
		return s, err
	}
	s.RateLimitRPS = float64(rps)
	burst, err := envUint("RATE_LIMIT_BURST", 100)
	if err != nil {
		return s, err
	}
	s.RateLimitBurst = int(burst)

	replicas, err := envUint("NATS_REPLICAS", 1)
	if err != nil {
		return s, err
	}
	s.NATSReplicas = int(replicas)

	parts, err := envUint("NATS_STREAM_PARTITIONS", 1)
	if err != nil {
		return s, err
	}
	if parts < 1 || parts > 256 {
		return s, fmt.Errorf("NATS_STREAM_PARTITIONS must be 1..256, got %d", parts)
	}
	s.NATSStreamPartitions = int(parts)

	maxBytes, err := envUint("NATS_STREAM_MAX_BYTES", 0)
	if err != nil {
		return s, err
	}
	s.NATSStreamMaxBytes = int64(maxBytes)

	signalsMax, err := envUint("SIGNALS_MAX_BYTES", 0)
	if err != nil {
		return s, err
	}
	s.SignalsMaxBytes = int64(signalsMax)

	eventsMax, err := envUint("EVENTS_MAX_BYTES", 0)
	if err != nil {
		return s, err
	}
	s.EventsMaxBytes = int64(eventsMax)

	s.DecodeStreamEnabled = envBool("DECODESTREAM_ENABLED", true)
	s.LakeMaintenanceEnabled = envBool("LAKE_MAINTENANCE_ENABLED", false)
	s.LakeEncryptionEnabled = envBool("LAKE_ENCRYPTION_ENABLED", false)
	s.FingerprintValidation = envBool("FINGERPRINT_VALIDATION", true)

	threads, err := envUint("DUCKDB_THREADS", 0)
	if err != nil {
		return s, err
	}
	s.LakeThreads = int(threads)
	if s.LakeMaintInterval, err = envDuration("LAKE_MAINTENANCE_INTERVAL", 15*time.Minute); err != nil {
		return s, err
	}
	if s.LakeSnapshotKeep, err = envDuration("LAKE_SNAPSHOT_RETENTION", 72*time.Hour); err != nil {
		return s, err
	}
	if s.LakeConsumerStaleness, err = envDuration("LAKE_CONSUMER_STALENESS", time.Hour); err != nil {
		return s, err
	}
	if s.LakeOrphanRetention, err = envDuration("LAKE_ORPHAN_RETENTION", 7*24*time.Hour); err != nil {
		return s, err
	}
	if s.LakeCleanupGrace, err = envDuration("LAKE_CLEANUP_GRACE", 30*time.Minute); err != nil {
		return s, err
	}
	writerConns, err := envUint("LAKE_WRITER_CONNECTIONS", 2)
	if err != nil {
		return s, err
	}
	// 16384 rows per row group for raw_events instead of DuckDB's 122,880:
	// parquet is read at column-chunk granularity, so the default makes a
	// 50-row point read pull tens of MB of the `data` column. Scoped to
	// raw_events only — applied globally it slowed scan-heavy tables like dq's
	// signals ~4x (#17). Set to 0 to keep DuckDB's default.
	rowGroupSize, err := envUint("LAKE_ROW_GROUP_SIZE", 16384)
	if err != nil {
		return s, err
	}
	s.LakeRowGroupSize = int(rowGroupSize)
	mergeMaxFiles, err := envUint("LAKE_MERGE_MAX_FILES_PER_CALL", 0)
	if err != nil {
		return s, err
	}
	s.LakeMergeMaxFilesPerCall = int(mergeMaxFiles)
	if s.LakeRewriteDeleteThreshold, err = envFloat("LAKE_REWRITE_DELETE_THRESHOLD", 0); err != nil {
		return s, err
	}
	s.LakeWriterConnections = max(int(writerConns), 1) // keep the pool-size math consistent with the writer

	// Sink knobs default to 0 → the sink package applies its own defaults.
	if s.SinkMaxRowsPerFlush, err = envUint("SINK_MAX_ROWS_PER_FLUSH", 0); err != nil {
		return s, err
	}
	if s.SinkMaxBytesPerFlush, err = envUint("SINK_MAX_BYTES_PER_FLUSH", 0); err != nil {
		return s, err
	}
	if s.SinkMinFlushBytes, err = envUint("SINK_MIN_FLUSH_BYTES", 0); err != nil {
		return s, err
	}
	if s.SinkMaxAge, err = envDuration("SINK_MAX_AGE", 0); err != nil {
		return s, err
	}
	if s.SinkMaxAgeHard, err = envDuration("SINK_MAX_AGE_HARD", 0); err != nil {
		return s, err
	}
	if s.SinkWorkers, err = envUint("SINK_WORKERS", 0); err != nil {
		return s, err
	}
	if s.SinkDrainTimeout, err = envDuration("SINK_DRAIN_TIMEOUT", 0); err != nil {
		return s, err
	}

	if s.SourcesGrantTTL, err = time.ParseDuration(env("SOURCES_GRANT_TTL", "1m")); err != nil || s.SourcesGrantTTL <= 0 {
		return s, fmt.Errorf("SOURCES_GRANT_TTL must be a positive duration: %q", os.Getenv("SOURCES_GRANT_TTL"))
	}
	if err := s.loadDocuments(); err != nil {
		return s, err
	}
	if err := s.loadErase(); err != nil {
		return s, err
	}
	skew := env("ALLOWABLE_TIME_SKEW", "5m")
	if s.AllowableTimeSkew, err = time.ParseDuration(skew); err != nil {
		return s, fmt.Errorf("parsing ALLOWABLE_TIME_SKEW: %w", err)
	}

	if s.LakeCatalogDSN == "" {
		return s, errors.New("DUCKLAKE_CATALOG_DSN is required (PostgreSQL DSN, or a local catalog file path for single-node)")
	}
	if s.LakeDataPath == "" {
		return s, errors.New("DUCKLAKE_DATA_PATH is required (s3://bucket/prefix/ or absolute local path)")
	}
	// Paths must be unambiguous: relative values would silently resolve
	// against the working directory.
	for name, v := range map[string]string{"DUCKLAKE_DATA_PATH": s.LakeDataPath, "BLOB_BUCKET": s.BlobBucket} {
		if strings.HasPrefix(v, ".") {
			return s, fmt.Errorf("%s must not be a relative path, got %q", name, v)
		}
	}
	if s.S3KMSKeyID != "" && !isKMSKeyARN(s.S3KMSKeyID) {
		// DuckLake's S3 secret KMS_KEY_ID wants a full ARN (the stricter of the two
		// consumers), so require that form. Catches a pasted bare key-id or a typo
		// here instead of as a runtime PutObject 400 / a CrashLooping write tier.
		return s, fmt.Errorf("S3_KMS_KEY_ID must be a KMS key ARN (arn:aws:kms:...), got %q", s.S3KMSKeyID)
	}
	if s.BlobEncryptionKey != "" {
		// Fail fast: a malformed key means blobs would silently fall back to
		// plaintext or crash on first write. Must be base64 of exactly 32 bytes
		// (AES-256), and must match dq's BLOB_ENCRYPTION_KEY.
		if key, err := base64.StdEncoding.DecodeString(s.BlobEncryptionKey); err != nil || len(key) != 32 {
			return s, fmt.Errorf("BLOB_ENCRYPTION_KEY must be base64 of exactly 32 bytes (AES-256)")
		}
	}
	if err := s.validateMaintenance(); err != nil {
		return s, err
	}
	return s, nil
}

// defaultDocumentsCORSOrigins are the dev login and a local login.
const defaultDocumentsCORSOrigins = "https://login.dev.dimo.org,http://localhost:3000"

// loadDocuments reads the /v2/documents settings. The route is off without a
// JWKS URL; with one, dauth's issuer is required too, and both must be
// absolute URLs.
func (s *Settings) loadDocuments() error {
	s.DocumentsIssuerURL = os.Getenv("DOCUMENTS_TOKEN_ISSUER_URL")
	s.DocumentsJWKSURL = os.Getenv("DOCUMENTS_TOKEN_JWK_KEY_SET_URL")
	s.DocumentsAudience = env("DOCUMENTS_TOKEN_AUDIENCE", "din")
	s.DocumentsPublicURL = os.Getenv("DOCUMENTS_PUBLIC_URL")
	s.DocumentsCORSOrigins = nil
	for _, o := range strings.Split(env("DOCUMENTS_CORS_ORIGINS", defaultDocumentsCORSOrigins), ",") {
		if o = strings.TrimSpace(o); o != "" {
			s.DocumentsCORSOrigins = append(s.DocumentsCORSOrigins, o)
		}
	}
	if s.DocumentsJWKSURL == "" && s.DocumentsIssuerURL == "" {
		return nil
	}
	if s.DocumentsJWKSURL == "" || s.DocumentsIssuerURL == "" {
		return errors.New("DOCUMENTS_TOKEN_ISSUER_URL and DOCUMENTS_TOKEN_JWK_KEY_SET_URL go together: dauth's /exchange issuer and its JWKS")
	}
	for name, v := range map[string]string{
		"DOCUMENTS_TOKEN_ISSUER_URL":      s.DocumentsIssuerURL,
		"DOCUMENTS_TOKEN_JWK_KEY_SET_URL": s.DocumentsJWKSURL,
	} {
		if !isAbsoluteURL(v) {
			return fmt.Errorf("%s must be an absolute URL, got %q", name, v)
		}
	}
	if v := s.DocumentsPublicURL; v != "" {
		u, err := url.Parse(v)
		if err != nil || !isAbsoluteURL(v) || strings.Trim(u.Path, "/") != "" || u.RawQuery != "" {
			return fmt.Errorf("DOCUMENTS_PUBLIC_URL must be an origin such as https://din-attest.example, got %q", v)
		}
	}
	for _, o := range s.DocumentsCORSOrigins {
		if !isAbsoluteURL(o) {
			return fmt.Errorf("DOCUMENTS_CORS_ORIGINS must list origins such as https://login.dev.dimo.org, got %q", o)
		}
	}
	return nil
}

// defaultSinkMaxAgeHard mirrors sink.DefaultMaxAgeHard, used when
// SINK_MAX_AGE_HARD is unset.
const defaultSinkMaxAgeHard = 5 * time.Minute

// eraseSettleAckMargin is the AckWait margin above SINK_MAX_AGE_HARD (the
// floor before the flush timeout was counted); the floor never drops below it.
const eraseSettleAckMargin = 3 * time.Minute

// eraseSettleFloor is the shortest ERASE_SETTLE din accepts: the sink's worst
// case from fetch to commit, SINK_MAX_AGE_HARD plus its flush timeout
// (min(5m, SINK_MAX_AGE_HARD+2m), as cmd/din derives it), and never less than
// SINK_MAX_AGE_HARD + 3m. 10m at the 5m default. No settle is provably enough
// (a bundle can wait behind slow commits), so the eraser also rechecks the raw
// rows after the settle pass.
func eraseSettleFloor(hard time.Duration) time.Duration {
	if hard <= 0 {
		hard = defaultSinkMaxAgeHard
	}
	flush := min(5*time.Minute, hard+2*time.Minute)
	return hard + max(flush, eraseSettleAckMargin)
}

// loadErase reads the erasure settings. ERASE_DIRECTORY_URL empty leaves the
// eraser off and the other two unchecked. Needs SinkMaxAgeHard loaded first.
func (s *Settings) loadErase() error {
	dirURL := os.Getenv("ERASE_DIRECTORY_URL")
	var err error
	if s.EraseInterval, err = envDuration("ERASE_POLL_INTERVAL", 30*time.Second); err != nil {
		return err
	}
	if s.EraseSettle, err = envDuration("ERASE_SETTLE", 10*time.Minute); err != nil {
		return err
	}
	if dirURL == "" {
		return nil
	}
	if !isAbsoluteURL(dirURL) {
		return fmt.Errorf("ERASE_DIRECTORY_URL must be an absolute http(s) URL: %q", dirURL)
	}
	// The directory client appends "/<did>/control": a trailing slash would
	// give "//<did>/control", a 404 on every tombstone.
	s.EraseDirectoryURL = strings.TrimRight(dirURL, "/")
	if s.EraseInterval <= 0 {
		return fmt.Errorf("ERASE_POLL_INTERVAL must be positive: %s", s.EraseInterval)
	}
	if floor := eraseSettleFloor(s.SinkMaxAgeHard); s.EraseSettle < floor {
		return fmt.Errorf("ERASE_SETTLE (%s) must be at least SINK_MAX_AGE_HARD + the sink flush timeout min(5m, SINK_MAX_AGE_HARD+2m), and at least SINK_MAX_AGE_HARD + 3m (%s): rows the sink still holds would land after the second pass", s.EraseSettle, floor)
	}
	return nil
}

// isAbsoluteURL reports whether v is an http or https URL with a host.
func isAbsoluteURL(v string) bool {
	u, err := url.Parse(v)
	return err == nil && (u.Scheme == "https" || u.Scheme == "http") && u.Host != ""
}

// isKMSKeyARN reports whether v looks like a KMS key or alias ARN
// (arn:<partition>:kms:...). Deliberately loose on the tail so key and alias
// ARNs across aws / aws-us-gov / aws-cn partitions all pass.
func isKMSKeyARN(v string) bool {
	return strings.HasPrefix(v, "arn:") && strings.Contains(v, ":kms:")
}

// validateMaintenance checks maintenance-tuning invariants. ConsumerStaleness
// must stay below SnapshotKeep: if a consumer may go un-reported for longer than
// snapshots are kept, the expiry floor can never protect its cursor and ranges
// it has not read are reclaimed — silent data loss for that consumer (SR-15).
func (s Settings) validateMaintenance() error {
	if s.LakeConsumerStaleness >= s.LakeSnapshotKeep {
		return fmt.Errorf("LAKE_CONSUMER_STALENESS (%s) must be less than LAKE_SNAPSHOT_RETENTION (%s)",
			s.LakeConsumerStaleness, s.LakeSnapshotKeep)
	}
	return nil
}

func envDuration(key string, def time.Duration) (time.Duration, error) {
	v := os.Getenv(key)
	if v == "" {
		return def, nil
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		return 0, fmt.Errorf("parsing %s: %w", key, err)
	}
	return d, nil
}

// envAddress parses a required, non-zero Ethereum address. A zero address
// would silently mint DIDs against 0x000...0 and corrupt every subject.
func envAddress(key string) (common.Address, error) {
	v := os.Getenv(key)
	if v == "" {
		return common.Address{}, fmt.Errorf("%s is required", key)
	}
	if !common.IsHexAddress(v) {
		return common.Address{}, fmt.Errorf("%s is not a valid address: %q", key, v)
	}
	addr := common.HexToAddress(v)
	if addr == (common.Address{}) {
		return common.Address{}, fmt.Errorf("%s must not be the zero address", key)
	}
	return addr, nil
}

func env(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func envUint(key string, def uint64) (uint64, error) {
	v := os.Getenv(key)
	if v == "" {
		return def, nil
	}
	n, err := strconv.ParseUint(v, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("parsing %s: %w", key, err)
	}
	return n, nil
}

func envFloat(key string, def float64) (float64, error) {
	v := os.Getenv(key)
	if v == "" {
		return def, nil
	}
	f, err := strconv.ParseFloat(v, 64)
	if err != nil {
		return 0, fmt.Errorf("parsing %s: %w", key, err)
	}
	return f, nil
}

func envBool(key string, def bool) bool {
	v := os.Getenv(key)
	if v == "" {
		return def
	}
	b, err := strconv.ParseBool(v)
	if err != nil {
		return def
	}
	return b
}
