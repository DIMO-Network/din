# din — DIMO Ingest Node

Single Go binary replacing dis + dps + parquet-processor: HTTP ingest (mTLS + JWT) → NATS JetStream WAL → [DuckLake](https://ducklake.select) `raw_events` table (partitioned parquet on object storage, tracked by a SQL catalog), with built-in lake maintenance and an optional decoded-stream bridge for vehicle-triggers-api.

## Build

```bash
git clone git@github.com:DIMO-Network/din.git
cd din && go build ./... && go test ./...
```

Building needs CGO (the embedded DuckDB): a C/C++ toolchain must be present (`xcode-select --install` on macOS, `build-essential` on Debian). `duckdb-go` ships prebuilt static DuckDB bindings, so nothing else to install.

## Storage layout

Raw events live in a DuckLake: parquet files under `DUCKLAKE_DATA_PATH`, tracked by the catalog database at `DUCKLAKE_CATALOG_DSN`. The catalog is the source of truth — which files exist, which snapshot they belong to, partition/sort metadata. Readers (dq) attach the same catalog read-only; never enumerate the data path directly.

| Setting | Value | Meaning |
|---|---|---|
| `DUCKLAKE_CATALOG_DSN` | `postgres://…` | production: multi-process catalog |
| | `/data/lake/meta.ducklake` | single-node/dev: local file catalog |
| `DUCKLAKE_DATA_PATH` | `s3://bucket/lake/` or `/data/lake/data` | where parquet lands; **immutable once the catalog exists** |

The table is partitioned by `(type, year(time), month(time), day(time))` and sorted by `(subject, time)`. The year/month/day triple is required for a date partition — DuckLake's `day(x)` alone extracts day-of-month (1–31), not a date. Bundles smaller than DuckLake's inlining threshold are stored as catalog rows and materialized to parquet by maintenance.

Blobs (>1MB payloads) keep their own bucket: `BLOB_BUCKET` is an S3 bucket name or absolute local path (filesystem writes are crash-safe: temp file + fsync + atomic rename).

### Maintenance

`ducklake_merge_adjacent_files` + snapshot expiry + file cleanup replace the old compactor, manifests, and watermark protocol. Merging preserves the snapshot change feed, so it needs no coordination with readers; the one contract left is `LAKE_SNAPSHOT_RETENTION` (default 72h), which must exceed the slowest consumer's lag.

Run **exactly one** maintenance process per catalog:

- single-node: `LAKE_MAINTENANCE_ENABLED=true` in the service (runs every `LAKE_MAINTENANCE_INTERVAL`, default 15m), or
- multi-replica: the chart's `maintenance.enabled` runs a dedicated single-replica Deployment (`din maintain`) — long-lived, so its health gauge `din_lake_oldest_unexpired_snapshot_age_seconds` stays scrapable. Alert when it approaches `LAKE_SNAPSHOT_RETENTION`.

### Erasure on hard delete

With `ERASE_DIRECTORY_URL` set, the maintenance process tails did-directory's `/export` feed. A tombstone counts only when `/control` confirms `hardDeleted`; a soft delete or an unconfirmed line erases nothing. Progress lives in `meta.din_erasures`, so a restart resumes.

- **What is erased:** the car's final era, meaning raw rows whose envelope `time` is at or after `HardDeletedFrom`. When `HardDeletedFrom` is absent, the car was hard-deleted from genesis and everything under its DID goes. The car's WAL messages go first, then its blobs by the exact keys read from the rows (`data_index_key`), then the rows. A row DELETE only removes rows whose blob key was just deleted (or that have none), so a row that commits mid-pass keeps its blob reachable for the next pass.
- **Time bounds:** serving stops at once (org host, dq). Tables, blobs and WAL clear within about 15 minutes: a second pass runs `ERASE_SETTLE` after the first to catch rows the sink still held in memory, and `lake_done_at` waits for a recount of zero. After that, every tick recounts the car's raw rows until it is physically done: rows that land late (a slow sink commit, events admitted after the WAL purge) are deleted again, and if they land after the rewrite, the rewrite runs again. The Parquet bytes go once the rewrite finishes (after dq is done too) and the replaced files age out past snapshot expiry (`LAKE_SNAPSHOT_RETENTION` + `LAKE_CLEANUP_GRACE` after the last rewrite; the release checks don't run before that).
- **What stays:** data under legacy `did:erc721:` subjects (not linked to the car's `did:dimo` DID), catalog PITR backups and noncurrent bucket versions until their retention ends, and any copy a grantee already downloaded.
- **Permissions:** the blob bucket role needs `s3:DeleteObject` (GCS: object delete).
- **Alerts:** `DinErasureStalled` fires when a car's raw rows are not verified gone 2h after confirmation (`din_erase_oldest_unsettled_seconds`). `DinErasurePhysicalOverdue` fires when an erasure is not physically done past `LAKE_SNAPSHOT_RETENTION` + `LAKE_CLEANUP_GRACE` + 8h (80.5h by default). `DinErasureFeedFailing` fires when the export feed has kept failing for 1h: a failing line holds the cursor, so every later hard delete waits behind it.

`din maintain` refuses `NATS_MODE=embedded` while the eraser is on, because the embedded WAL is reachable only in-process. In single-node mode the in-process maintainer runs the eraser too.

### Consumer progress floor

Retention alone is a soft contract — expire a snapshot a consumer hasn't read and its change feed truncates. To make that safe, a downstream consumer (the dq materializer) reports how far it has consumed, and expiry never drops a snapshot at or past the slowest **live** consumer's cursor. A consumer that stops reporting for longer than `LAKE_CONSUMER_STALENESS` (default 1h) is presumed dead and dropped from the floor, so a crashed consumer can't wedge the lake — the tradeoff is it must rescan if it returns after its snapshots have expired. `din_lake_expiry_floor_binding` goes to 1 when a live consumer is holding expiry back below retention; alert on it.

Progress lives in `meta.din_consumer_progress` — a plain table in the catalog database (the catalog Postgres in prod, a sibling DuckDB file for a local catalog), **not** a DuckLake table. The consumer upserts its cursor after committing each materialization batch:

```sql
-- the consumer holds a write grant on this one table
DELETE FROM meta.din_consumer_progress WHERE consumer = 'dq-materializer';
INSERT INTO meta.din_consumer_progress VALUES ('dq-materializer', :last_snapshot_id, now());
```

With no consumer reporting, expiry falls back to pure time-based retention (current behavior), so this is inert until dq adopts it.

## Run it locally (verified single-node quickstart)

No S3, no Postgres, no NATS cluster, no Kubernetes. You need a TLS keypair for the mTLS port (self-signed is fine locally — the cert CN plays the connection-license role):

```bash
D=$(mktemp -d)
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 \
  -keyout $D/key.pem -out $D/cert.pem -days 365 -nodes -subj "/CN=0xYourConnLicense"

NATS_MODE=embedded NATS_STORE_DIR=$D/nats \
DUCKLAKE_CATALOG_DSN=$D/lake/meta.ducklake DUCKLAKE_DATA_PATH=$D/lake/data \
LAKE_MAINTENANCE_ENABLED=true \
BLOB_BUCKET=$D/pipeline-blobs \
TLS_CERT_FILE=$D/cert.pem TLS_KEY_FILE=$D/key.pem TLS_CA_CERT_FILE=$D/cert.pem \
RPC_URL=https://polygon-rpc.com \
TOKEN_EXCHANGE_ISSUER_URL=https://auth.dev.dimo.zone \
TOKEN_EXCHANGE_JWK_KEY_SET_URL=https://auth.dev.dimo.zone/keys \
VEHICLE_NFT_ADDRESS=0xbA5738a18d83D41847dfFbDC6101d37C69c9B0cF \
AFTERMARKET_NFT_ADDRESS=0x9c94C395cBcBDe662235E0A9d3bB87Ad708561BA \
SYNTHETIC_NFT_ADDRESS=0x4804e8D1661cd1a1e5dDdE1ff458A7f878c0aC6D \
go run ./cmd/din
```

You should see `din started` with `connection: 0.0.0.0:9443`, `attestation: 0.0.0.0:9442`. Send a device payload over the mTLS port (the same cert doubles as the client cert):

```bash
SUBJECT="did:erc721:137:0xbA5738a18d83D41847dfFbDC6101d37C69c9B0cF:42"
NOW=$(date -u +%Y-%m-%dT%H:%M:%SZ)
curl -sk --cert $D/cert.pem --key $D/key.pem https://localhost:9443 \
  -H 'Content-Type: application/json' -d '{
    "specversion":"1.0","type":"dimo.status","id":"local-1",
    "source":"0xYourConnLicense","subject":"'$SUBJECT'","producer":"'$SUBJECT'",
    "time":"'$NOW'","dataversion":"default/v1.0",
    "data":{"signals":[{"name":"speed","timestamp":"'$NOW'","value":42.5}]}}'
```

A 200 means the event is JetStream-acked; within ~1 minute (sink `MaxAge`) the row is committed to the lake. Query it with the DuckDB CLI:

```bash
duckdb -c "INSTALL ducklake; ATTACH 'ducklake:$D/lake/meta.ducklake' AS lake (READ_ONLY); SELECT * FROM lake.raw_events;"
```

Scaling out is the same binary with a PostgreSQL `DUCKLAKE_CATALOG_DSN`, an S3 `DUCKLAKE_DATA_PATH`, and an external NATS cluster (`NATS_MODE=external NATS_URL=...`) — the catalog and object storage are the only shared state.

### Environment reference

| Env | Required | Notes |
|---|---|---|
| `DUCKLAKE_CATALOG_DSN` | yes | PostgreSQL DSN, or local catalog file path (single-node) |
| `DUCKLAKE_DATA_PATH` | yes | `s3://bucket/prefix/` or absolute local path |
| `BLOB_BUCKET` | yes | bucket/path for >1MB payloads |
| `TLS_CERT_FILE` / `TLS_KEY_FILE` / `TLS_CA_CERT_FILE` | yes | mTLS device port :9443 |
| `VEHICLE_NFT_ADDRESS` / `AFTERMARKET_NFT_ADDRESS` / `SYNTHETIC_NFT_ADDRESS` | yes | DID validation (values above = Polygon mainnet) |
| `RPC_URL` | yes | attestation ERC-1271 checks |
| `TOKEN_EXCHANGE_ISSUER_URL` / `TOKEN_EXCHANGE_JWK_KEY_SET_URL` | yes | JWT auth on :9442 (dev dex shown above; prod: `https://auth.dimo.zone`) |
| `NATS_MODE` | no | `embedded` (single-node) or `external` (default) + `NATS_URL` |
| `LAKE_MAINTENANCE_ENABLED` | no | default false; one maintenance process per catalog |
| `LAKE_MAINTENANCE_INTERVAL` / `LAKE_SNAPSHOT_RETENTION` | no | defaults 15m / 72h; retention must exceed consumer lag |
| `LAKE_CONSUMER_STALENESS` | no | default 1h; a consumer quiet this long is dropped from the expiry floor |
| `ERASE_DIRECTORY_URL` | no | did-directory base URL (a trailing `/` is trimmed); setting it turns on [erasure on hard delete](#erasure-on-hard-delete). Unset (default) = off. Needs `NATS_MODE=external` for `din maintain` |
| `ERASE_POLL_INTERVAL` / `ERASE_SETTLE` | no | defaults 30s / 10m; settle must be at least `SINK_MAX_AGE_HARD` + the sink flush timeout `min(5m, SINK_MAX_AGE_HARD+2m)`, and at least `SINK_MAX_AGE_HARD` + 3m: 10m at the default 5m hard cap |
| `LAKE_ENCRYPTION_ENABLED` | no | default false; DuckLake `ENCRYPTED` (per-file keys in the catalog, so read [docs/catalog-backup-restore.md](docs/catalog-backup-restore.md) first). Fixed at catalog creation. din also pins `hive_file_pattern=true` so DuckDB 1.5.x can compact the catalog; object keys then show partition values (event type and date for din's tables, `subject_bucket` and date for dq's). A catalog that already mixes path styles still fails merge on 1.5.x: din logs one explanation and the maintainer restarts after 4 failed cycles |
| `DUCKDB_MEMORY_LIMIT` / `DUCKDB_THREADS` / `LAKE_TARGET_FILE_SIZE` | no | DuckDB/DuckLake tuning (e.g. `1GB`, `4`, `512MB`) |
| `LAKE_COMPRESSION` | no | parquet codec: `snappy` (default — fastest write) \| `zstd` (~1.6× smaller, ~30% slower) \| `lz4` \| `uncompressed` |
| `LAKE_ROW_GROUP_SIZE` | no | rows per parquet row group, default `16384`; bounds what a by-id read fetches (parquet reads whole row groups). `0` keeps DuckDB's 122,880 |
| `DUCKDB_EXTENSION_DIR` | no | pre-baked DuckDB extensions (set in the container image) |
| `DECODESTREAM_ENABLED` | no | default true |
| `DIMO_REGISTRY_CHAIN_ID` | no | default 137 |
| `DOCUMENTS_TOKEN_ISSUER_URL` / `DOCUMENTS_TOKEN_JWK_KEY_SET_URL` | no | turn on `POST /v2/documents` (below): dauth's `/exchange` issuer (its `EXCHANGE_ISSUER`, e.g. `https://dauth.dimo.zone/exchange`) and JWKS (`<dauth>/exchange/keys`). Set both or neither |
| `DOCUMENTS_TOKEN_AUDIENCE` | no | the `aud` a documents token must carry, default `din` |
| `DOCUMENTS_PUBLIC_URL` | no | the origin clients address the attestation listener at (e.g. `https://din-attest.dev.dimo.zone`), for the DPoP proof's `htu` behind a proxy; default: the request's `Host` and `X-Forwarded-Proto` |
| `DOCUMENTS_CORS_ORIGINS` | no | comma-separated browser origins allowed on `/v2/documents`, default `https://login.dev.dimo.org,http://localhost:3000` |

### v2 documents (`POST /v2/documents`)

With `DOCUMENTS_TOKEN_JWK_KEY_SET_URL` set, the attestation listener also takes `POST /v2/documents`: a document a person writes about a `did:dimo` car they control, such as its details (`dimo.document.thing.definition`). The contract is accounts `docs/superpowers/specs/2026-12-01-v2-car-details-contract.md`, "din: the write".

- **Auth:** `Authorization: DPoP <token>` and one `DPoP: <proof>` header. The token comes from dauth's `POST /exchange {"vehicle": <car>, "abilities": ["documents:write"], "audience": ["din"]}` as the car's controller. din checks its RS256 signature against dauth's JWKS, `iss`, `aud` (`DOCUMENTS_TOKEN_AUDIENCE`), `exp` (30 s leeway), and the proof (did-directory `pkg/dpop`: `htm` POST, `htu` this URL, `ath` over the token, signed by the key in `cnf.jkt`, accepted once per replica). The v1 Bearer JWT is not used on this path, and every other path on the listener is unchanged.
- **Body:** one CloudEvent, at most 16 KiB: `specversion` `1.0`, a UUID v4 `id`, a `did:dimo` `subject` the token holds `documents:write` on, the `type` `dimo.document.thing.definition` (the only document type this path takes for now), a `time` not in the future, and `data`, which is `{"name": 1-100 characters, "make"?, "model"?, "year"?: 1900-2100, "vin"?: 17 characters with a valid check digit when North American, "definitionId"?}` and nothing else.
- **Stored:** like an attestation, in `raw_events`. din sets `source` and `producer` to the token's `sub` (the person's DID) and drops any `signature` or extension attribute the caller sent. The answer is `202 {"id": "<event id>"}`.
- **Errors:** `400` invalid event, `401` missing or invalid token or proof (with a `WWW-Authenticate: DPoP` challenge), `403` the token does not cover `documents:write` on the subject, `413` body over 16 KiB, `503` the WAL or the proof replay cache could not take it.
- **CORS:** preflights from `DOCUMENTS_CORS_ORIGINS` are answered with `POST` and the `Authorization`, `DPoP` and `Content-Type` headers. A route that answers CORS itself (an HTTPRoute CORS filter, such as the chart's `attestRoute.cors`) must allow the `DPoP` header, which its default header list leaves out, or be dropped so din answers the preflight.

### Subcommands

```bash
din maintain                          # run the lake maintenance service (ops server + loop)
din lake-backfill <source>            # register existing objects from a source into the lake
din install-duckdb-extensions <dir>   # bake extensions into the image at build time
```

## Tests

```bash
go test ./...                                            # unit + e2e (no Docker needed)
go test ./tests/ -run TestIngestPerformance -v -perf     # throughput gates
```
