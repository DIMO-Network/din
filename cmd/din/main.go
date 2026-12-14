// din — DIMO Ingest Node. Single binary replacing dis + dps +
// parquet-processor: HTTP ingest (mTLS + JWT) → NATS JetStream WAL →
// DuckLake raw_events table (partitioned parquet on S3 tracked by a SQL
// catalog), with built-in lake maintenance and an optional decoded-stream
// bridge for vehicle-triggers-api.
package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"runtime/debug"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	dirclient "github.com/DIMO-Network/did-directory/pkg/client"
	"github.com/DIMO-Network/din/internal/admit"
	"github.com/DIMO-Network/din/internal/attest"
	"github.com/DIMO-Network/din/internal/blobcrypt"
	"github.com/DIMO-Network/din/internal/config"
	"github.com/DIMO-Network/din/internal/convert"
	"github.com/DIMO-Network/din/internal/decodestream"
	"github.com/DIMO-Network/din/internal/documents"
	"github.com/DIMO-Network/din/internal/erase"
	"github.com/DIMO-Network/din/internal/fsstore"
	"github.com/DIMO-Network/din/internal/handler"
	"github.com/DIMO-Network/din/internal/lake"
	"github.com/DIMO-Network/din/internal/natsembed"
	"github.com/DIMO-Network/din/internal/objstore"
	"github.com/DIMO-Network/din/internal/s3client"
	"github.com/DIMO-Network/din/internal/server"
	"github.com/DIMO-Network/din/internal/sink"
	"github.com/DIMO-Network/din/internal/split"
	"github.com/DIMO-Network/din/internal/stream"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/rs/zerolog"
	"golang.org/x/sync/errgroup"
)

// publishAckTimeout bounds the wait for each JetStream publish ack (see jetstream.New).
const publishAckTimeout = 10 * time.Second

func main() {
	log := zerolog.New(os.Stdout).With().Timestamp().Str("app", "din").Logger()
	// Stamp the build commit on every log line so a running pod reports its version
	// (mirrors dq). Populated by the Go toolchain's vcs.revision (the image build copies
	// .git in), no -ldflags needed.
	if info, ok := debug.ReadBuildInfo(); ok {
		for _, s := range info.Settings {
			if s.Key == "vcs.revision" && len(s.Value) == 40 {
				log = log.With().Str("commit", s.Value[:7]).Logger()
				break
			}
		}
	}

	// Build-time/ops subcommands; the bare binary runs the service.
	if len(os.Args) > 1 {
		if err := runSubcommand(os.Args[1:], log); err != nil {
			log.Fatal().Err(err).Str("subcommand", os.Args[1]).Msg("din exited with error")
		}
		return
	}

	if err := run(log); err != nil {
		log.Fatal().Err(err).Msg("din exited with error")
	}
}

func runSubcommand(args []string, log zerolog.Logger) error {
	switch args[0] {
	case "install-duckdb-extensions":
		if len(args) != 2 {
			return errors.New("usage: din install-duckdb-extensions <dir>")
		}
		return lake.InstallExtensions(context.Background(), args[1])
	case "maintain":
		// The dedicated lake-maintenance service (long-lived loop + ops
		// server) for the maintenance Deployment when ingest runs more than
		// one replica — exactly one maintenance process per catalog.
		return runMaintenance(log)
	case "lake-backfill":
		// One-time registration of legacy DIS bundles into the lake.
		if len(args) != 2 {
			return errors.New("usage: din lake-backfill <s3://bucket/prefix/ | /abs/dir>")
		}
		return lakeBackfill(args[1], log)
	default:
		return fmt.Errorf("unknown subcommand %q", args[0])
	}
}

// lakeBackfill lists parquet bundles under source and registers them into
// raw_events. Idempotent — rerun after any failure; already-registered
// files are skipped.
func lakeBackfill(source string, log zerolog.Logger) error {
	settings, err := config.Load()
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	var bucket, prefix, uriBase string
	if after, ok := strings.CutPrefix(source, "s3://"); ok {
		bucket, prefix, _ = strings.Cut(after, "/")
		uriBase = "s3://" + bucket + "/"
	} else if objstore.IsLocalPath(source) {
		bucket = source
		uriBase = strings.TrimSuffix(objstore.LocalRoot(source), "/") + "/"
	} else {
		return fmt.Errorf("source must be s3://bucket/prefix/ or an absolute path, got %q", source)
	}
	store, err := newObjectStore(ctx, settings, bucket)
	if err != nil {
		return err
	}
	objects, err := store.ListObjectsV2(ctx, prefix)
	if err != nil {
		return fmt.Errorf("listing %s: %w", source, err)
	}
	files := make([]string, 0, len(objects))
	for _, obj := range objects {
		files = append(files, uriBase+obj.Key)
	}
	log.Info().Int("objects", len(files)).Str("source", source).Msg("backfill source listed")

	lk, err := lake.Open(ctx, lakeConfig(settings))
	if err != nil {
		return err
	}
	defer lk.Close() //nolint:errcheck
	res, err := lk.Backfill(ctx, files, log)
	if err != nil {
		return err
	}
	log.Info().Int("registered", res.Registered).Int("skipped", res.Skipped).Msg("backfill complete")
	return nil
}

// runMaintenance is the dedicated lake-maintenance service: the long-lived
// maintainer loop plus the ops server (health + metrics). It backs the
// maintenance Deployment used when ingest runs more than one replica (exactly
// one maintenance process per catalog). It mirrors run()'s maintenance + ops
// wiring so the health gauge stays scrapable and the Deployment's liveness
// probe has an endpoint to hit — a one-shot here would exit immediately and
// CrashLoop under those probes.
func runMaintenance(log zerolog.Logger) error {
	settings, err := config.Load()
	if err != nil {
		return err
	}
	if level, err := zerolog.ParseLevel(settings.LogLevel); err == nil {
		zerolog.SetGlobalLevel(level)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if err := checkEraseNATS(settings); err != nil {
		return err
	}

	lk, err := lake.Open(ctx, lakeConfig(settings))
	if err != nil {
		return err
	}
	defer lk.Close() //nolint:errcheck

	opsSrv := server.NewOpsServer(server.OpsConfig{Addr: settings.OpsAddr})
	maintainer := lake.NewMaintainer(lk, maintConfig(settings), log)

	group, gctx := errgroup.WithContext(ctx)
	group.Go(func() error { return serveHTTP(gctx, opsSrv, false, log) })
	group.Go(func() error { return maintainer.Run(gctx) })
	if settings.EraseDirectoryURL != "" {
		// The eraser purges the real WAL, so it needs its own NATS connection.
		conn, err := nats.Connect(settings.NATSURL, natsOptions(log)...)
		if err != nil {
			return err
		}
		defer conn.Close()
		js, err := jetstream.New(conn)
		if err != nil {
			return err
		}
		blobs, err := newObjectStore(ctx, settings, settings.BlobBucket)
		if err != nil {
			return err
		}
		eraser, err := newEraser(ctx, settings, lk, js, blobs, log)
		if err != nil {
			return err
		}
		group.Go(func() error { return eraser.Run(gctx) })
	}
	return group.Wait()
}

// natsOptions are the external-NATS connect options: reconnect forever so a
// NATS outage self-heals instead of leaving the process dead after nats.go's
// default 60 attempts.
func natsOptions(log zerolog.Logger) []nats.Option {
	return []nats.Option{
		nats.MaxReconnects(-1),
		nats.DisconnectErrHandler(func(_ *nats.Conn, err error) {
			log.Warn().Err(err).Msg("NATS disconnected; reconnecting")
		}),
		nats.ReconnectHandler(func(c *nats.Conn) {
			// Redacted: NATS_URL may carry userinfo (user:pass@host) and this logs
			// the live server URL on every reconnect.
			log.Info().Str("url", c.ConnectedUrlRedacted()).Msg("NATS reconnected")
		}),
	}
}

// checkEraseNATS refuses the eraser on embedded NATS: the embedded WAL is
// reachable only inside the ingest process, so a separate maintenance process
// could not purge it.
func checkEraseNATS(settings config.Settings) error {
	if settings.EraseDirectoryURL != "" && settings.NATSMode == "embedded" {
		return errors.New("ERASE_DIRECTORY_URL is set with NATS_MODE=embedded: the eraser must purge the real WAL; use NATS_MODE=external")
	}
	return nil
}

// eraseConfig builds the eraser config from settings.
func eraseConfig(settings config.Settings) erase.Config {
	return erase.Config{Interval: settings.EraseInterval, Settle: settings.EraseSettle, SnapshotRetention: settings.LakeSnapshotKeep}
}

// eraseHTTPTimeout bounds every call to did-directory (export pages, /control).
const eraseHTTPTimeout = 30 * time.Second

// newEraser creates the erasure tables and wires the eraser over the lake, the
// blob store, the directory and the NATS WAL.
func newEraser(ctx context.Context, settings config.Settings, lk *lake.Lake, js jetstream.JetStream, blobs objstore.Store, log zerolog.Logger) (*erase.Eraser, error) {
	if err := erase.EnsureTables(ctx, lk.DB()); err != nil {
		return nil, err
	}
	feed := &erase.Feed{
		BaseURL: settings.EraseDirectoryURL,
		HTTP:    &http.Client{Timeout: eraseHTTPTimeout},
		Control: dirclient.New(settings.EraseDirectoryURL),
		DB:      lk.DB(),
	}
	partitions := settings.NATSStreamPartitions
	wal := func(ctx context.Context, subject string) (bool, error) {
		return stream.PurgeSubject(ctx, js, subject, partitions)
	}
	return erase.New(eraseConfig(settings), feed, lk, blobs, wal, log), nil
}

func lakeConfig(settings config.Settings) lake.Config {
	return lake.Config{
		CatalogDSN:        settings.LakeCatalogDSN,
		DataPath:          settings.LakeDataPath,
		S3Region:          settings.S3Region,
		S3AccessKeyID:     settings.S3AccessKeyID,
		S3SecretAccessKey: settings.S3SecretAccessKey,
		S3Endpoint:        settings.S3Endpoint,
		S3KMSKeyID:        settings.S3KMSKeyID,
		Encrypted:         settings.LakeEncryptionEnabled,
		MemoryLimit:       settings.LakeMemoryLimit,
		Threads:           settings.LakeThreads,
		TargetFileSize:    settings.LakeTargetFileSize,
		RowGroupSize:      settings.LakeRowGroupSize,
		ParquetVersion:    settings.LakeParquetVersion,
		Compression:       settings.LakeCompression,
		ExtensionDir:      settings.LakeExtensionDir,
		TempDirectory:     settings.LakeTempDirectory,
		MaxConns:          settings.NATSStreamPartitions*settings.LakeWriterConnections + 2,
	}
}

// maintConfig builds the maintainer config from settings. Single source of
// truth so every caller plumbs the same fields — notably ConsumerStaleness,
// which gates how long a lagging consumer (dq) is protected from snapshot
// expiry before its cursor range is reclaimed (SR-2).
func maintConfig(settings config.Settings) lake.MaintConfig {
	return lake.MaintConfig{
		Interval:               settings.LakeMaintInterval,
		SnapshotKeep:           settings.LakeSnapshotKeep,
		ConsumerStaleness:      settings.LakeConsumerStaleness,
		OrphanRetention:        settings.LakeOrphanRetention,
		FileCleanupGrace:       settings.LakeCleanupGrace,
		MergeMaxFilesPerCall:   settings.LakeMergeMaxFilesPerCall,
		RewriteDeleteThreshold: settings.LakeRewriteDeleteThreshold,
		// The maintainer derives its memory-safe merge ceiling from the same
		// DUCKDB_MEMORY_LIMIT the DuckDB pool runs under (issue #11).
		MemoryLimit: settings.LakeMemoryLimit,
	}
}

// sinkConfig maps the env-tuned sink settings onto sink.Config. Zero values pass
// through to the sink package's own defaults. podSinks is the number of sinks
// this process runs (one per WAL partition): the default buffered-memory
// ceiling is a pod budget divided across them, so raising the partition count
// cannot multiply pod memory past the container limit (B4).
func sinkConfig(settings config.Settings, podSinks int) sink.Config {
	return sink.Config{
		MaxRowsPerFlush:  int(settings.SinkMaxRowsPerFlush),
		MaxBytesPerFlush: int(settings.SinkMaxBytesPerFlush),
		MinFlushBytes:    int(settings.SinkMinFlushBytes),
		MaxAge:           settings.SinkMaxAge,
		MaxAgeHard:       settings.SinkMaxAgeHard,
		Workers:          int(settings.SinkWorkers),
		DrainTimeout:     settings.SinkDrainTimeout,
		PodSinks:         podSinks,
	}
}

func run(log zerolog.Logger) error {
	settings, err := config.Load()
	if err != nil {
		return err
	}
	if level, err := zerolog.ParseLevel(settings.LogLevel); err == nil {
		zerolog.SetGlobalLevel(level)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	// NATS: embedded for single-node, external cluster otherwise.
	var conn *nats.Conn
	switch settings.NATSMode {
	case "embedded":
		srv, err := natsembed.Run(natsembed.Config{StoreDir: settings.NATSStoreDir, Port: 0})
		if err != nil {
			return err
		}
		defer srv.Shutdown()
		if conn, err = natsembed.Connect(srv); err != nil {
			return err
		}
	default:
		// Reconnect forever: nats.go defaults to 60 attempts then closes the
		// connection permanently, which would leave ingest dead — while /ready stays
		// latched 200 — until a manual pod restart. Keep retrying so a NATS outage
		// self-heals; failed publishes meanwhile return 503 so devices retry.
		if conn, err = nats.Connect(settings.NATSURL, natsOptions(log)...); err != nil {
			return err
		}
	}
	defer conn.Close()

	// Bound in-flight async publishes: when JetStream stalls, publishers
	// queue here instead of growing the client buffer without limit; the
	// HTTP write timeout is the backstop that turns the stall into 503s.
	// Bound the wait for each publish ack: without WithPublishAsyncTimeout a lost ack
	// (leaderless R3, half-open socket where NATS is connected but JetStream isn't
	// acking) leaves the async future pending forever, pinning the ingest handler
	// goroutine — the HTTP WriteTimeout sets a socket-write deadline but does NOT
	// cancel the request context, so the handler never observes the stall.
	js, err := jetstream.New(conn,
		jetstream.WithPublishAsyncMaxPending(4096),
		jetstream.WithPublishAsyncTimeout(publishAckTimeout),
	)
	if err != nil {
		return err
	}
	streamCfg := stream.DefaultConfig()
	streamCfg.Replicas = settings.NATSReplicas
	streamCfg.Partitions = settings.NATSStreamPartitions
	streamCfg.MaxBytes = settings.NATSStreamMaxBytes
	rawStreams, err := stream.EnsureStreams(ctx, js, streamCfg)
	if err != nil {
		return err
	}

	// Storage. Raw events live in the DuckLake; blobs (externalized >1MB
	// payloads) keep their own bucket like dis's BLOB_BUCKET — durable
	// documents must not split across two locations.
	lk, err := lake.Open(ctx, lakeConfig(settings))
	if err != nil {
		return err
	}
	defer lk.Close() //nolint:errcheck

	if settings.BlobBucket == "" {
		return errors.New("BLOB_BUCKET is required")
	}
	blobStore, err := newObjectStore(ctx, settings, settings.BlobBucket)
	if err != nil {
		return err
	}

	// Conversion + attestation. Wire the validated time-skew tolerance so the
	// converter uses the config-validated value rather than re-reading the env.
	convert.SetAllowableTimeSkew(settings.AllowableTimeSkew)
	convertCfg := convert.Config{
		ChainID:               settings.ChainID,
		VehicleNFTAddress:     settings.VehicleNFTAddress,
		AftermarketNFTAddress: settings.AftermarketNFTAddress,
		SyntheticNFTAddress:   settings.SyntheticNFTAddress,
	}
	converter := convert.NewConverter(log, convertCfg)
	verifier, err := attest.NewVerifier(settings.RPCURL, log)
	if err != nil {
		return err
	}

	var admitter handler.Admitter
	if settings.SourcesOrgHostURL != "" {
		a, err := admit.New(admit.Config{
			OrgHostURL:   settings.SourcesOrgHostURL,
			DirectoryURL: settings.SourcesDirectoryURL,
			DauthURL:     settings.SourcesDauthURL,
			DID:          settings.SourcesDID,
			KeyFile:      settings.SourcesKeyFile,
			GrantTTL:     settings.SourcesGrantTTL,
		})
		if err != nil {
			return err
		}
		admitter = a
	}

	handlers := &handler.Handlers{
		Converter:           converter,
		Admitter:            admitter,
		Attest:              verifier,
		Splitter:            split.New(blobStore, settings.BlobPrefix, settings.DocumentSizeLimit),
		Publisher:           stream.NewPublisher(js, settings.NATSStreamPartitions),
		ValidateFingerprint: settings.FingerprintValidation,
		Log:                 log,
	}

	documentsHandler, err := documentsRoute(ctx, settings, handlers, log)
	if err != nil {
		return err
	}

	connectionSrv, err := server.NewConnectionServer(server.ConnectionConfig{
		Addr:           settings.ConnectionAddr,
		TLSCertFile:    settings.TLSCertFile,
		TLSKeyFile:     settings.TLSKeyFile,
		ClientCAFiles:  []string{settings.TLSClientCAFile},
		MaxBodyBytes:   settings.MaxBodyBytes,
		RateLimitRPS:   settings.RateLimitRPS,
		RateLimitBurst: settings.RateLimitBurst,
		Logger:         log,
	}, postOnly(handlers.Connection()))
	if err != nil {
		return err
	}
	attestationSrv, err := server.NewAttestationServer(server.AttestationConfig{
		Addr:                   settings.AttestationAddr,
		TokenExchangeIssuer:    settings.TokenExchangeIssuer,
		TokenExchangeKeySetURL: settings.TokenExchangeKeySetURL,
		MaxBodyBytes:           settings.MaxBodyBytes,
		RateLimitRPS:           settings.RateLimitRPS,
		RateLimitBurst:         settings.RateLimitBurst,
		Logger:                 log,
		Documents:              documentsHandler,
	}, postOnly(handlers.Attestation()))
	if err != nil {
		return err
	}
	// readyGate flips true once all wiring below is complete; /ready stays 503
	// until then so Kubernetes withholds ingest traffic from a half-started pod.
	var readyGate atomic.Bool
	opsSrv := server.NewOpsServer(server.OpsConfig{Addr: settings.OpsAddr, Ready: readyGate.Load})

	group, gctx := errgroup.WithContext(ctx)

	group.Go(func() error { return serveHTTP(gctx, connectionSrv, true, log) })
	group.Go(func() error { return serveHTTP(gctx, attestationSrv, false, log) })
	group.Go(func() error { return serveHTTP(gctx, opsSrv, false, log) })

	// AckWait must clear the sink's worst-case time-to-ack: a low-traffic buffer
	// isn't flushed until the hard age cap, and is acked only after that flush
	// commits. If AckWait (or BackOff[0]) were <= the hard cap, every quiet-
	// partition message would redeliver before its ack — a guaranteed duplicate
	// row and a false DinSinkRedeliveriesHigh page. Derive it from the configured
	// hard cap (+ margin for the commit) so the two can't drift apart.
	hardCap := settings.SinkMaxAgeHard
	if hardCap <= 0 {
		hardCap = sink.DefaultMaxAgeHard
	}
	ackWait := hardCap + 3*time.Minute

	// One sink per WAL partition: disjoint subjects, independent flush
	// pipelines — throughput scales with the partition count. Each sink gets its
	// own writer connections; concurrent raw appends commit independently (a
	// catalog snapshot collision is resolved by DuckLake's commit retry).
	for i, rawStream := range rawStreams {
		durable := "parquet-sink"
		if len(rawStreams) > 1 {
			durable = fmt.Sprintf("parquet-sink-p%03d", i)
		}
		sinkConsumer, err := rawStream.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{
			Durable:       durable,
			AckPolicy:     jetstream.AckExplicitPolicy,
			AckWait:       ackWait,
			MaxAckPending: 250_000,
			// Backstop a sustained writer/catalog outage. Without these the same
			// message redelivers forever at the fixed AckWait cadence — a
			// redelivery storm at full MaxAckPending width with no escalation. The
			// escalating BackOff spaces retries out as an outage drags on; the
			// (high) MaxDeliver caps total attempts well above the in-sink poison
			// threshold (10), so genuine poison is Term'd by the sink long before
			// this fires and only a truly-stuck message is ever shed. BackOff[0]
			// equals AckWait so the first redelivery also clears the hard flush cap.
			MaxDeliver: 1000,
			BackOff:    []time.Duration{ackWait, ackWait + 10*time.Minute, 30 * time.Minute},
		})
		if err != nil {
			return err
		}
		writer, err := lk.NewWriterN(ctx, lake.RawTable, settings.LakeWriterConnections)
		if err != nil {
			return err
		}
		defer writer.Close() //nolint:errcheck
		group.Go(func() error {
			cfg := sinkConfig(settings, len(rawStreams))
			cfg.Name = durable // labels the sink's buffer/WAL-lag metrics (H3)
			// FlushTimeout must stay under AckWait (both derived here, not in
			// the sink package): a flush still legitimately committing past
			// AckWait has its messages redelivered while the original also
			// commits — guaranteed duplicate rows + false redelivery alerts.
			// AckWait tracks SINK_MAX_AGE_HARD, so a small operator-set hard
			// cap would silently invert the invariant with the sink's fixed
			// 5m default.
			if ft := ackWait - time.Minute; ft < 5*time.Minute {
				cfg.FlushTimeout = ft
			}
			return sink.New(cfg, sinkConsumer, writer, log).Run(gctx)
		})
	}

	if settings.LakeMaintenanceEnabled {
		maintainer := lake.NewMaintainer(lk, maintConfig(settings), log)
		group.Go(func() error { return maintainer.Run(gctx) })
		if settings.EraseDirectoryURL != "" {
			eraser, err := newEraser(ctx, settings, lk, js, blobStore, log)
			if err != nil {
				return err
			}
			group.Go(func() error { return eraser.Run(gctx) })
		}
	}
	if settings.DecodeStreamEnabled {
		// The bridge gets its own JetStream context so its per-signal-name async
		// publishes draw from a separate WithPublishAsyncMaxPending budget. Sharing
		// the ingest js coupled a decoded-stream backup to ingest availability: a
		// stall on the bridge's publishes could exhaust the shared pending budget and
		// block/err the ingest hot path. Same nats.Conn, independent publish budget.
		bridgeJS, err := jetstream.New(conn,
			jetstream.WithPublishAsyncMaxPending(4096),
			jetstream.WithPublishAsyncTimeout(publishAckTimeout),
		)
		if err != nil {
			return err
		}
		bridge := decodestream.New(decodestream.Config{
			ChainID:           settings.ChainID,
			VehicleNFTAddress: settings.VehicleNFTAddress,
			Replicas:          settings.NATSReplicas,
			StreamPartitions:  settings.NATSStreamPartitions,
			SignalsMaxBytes:   settings.SignalsMaxBytes,
			EventsMaxBytes:    settings.EventsMaxBytes,
		}, bridgeJS, log)
		if err := bridge.EnsureStreams(ctx); err != nil {
			return err
		}
		group.Go(func() error { return bridge.Run(gctx) })
	}

	// Listeners, per-partition sinks, streams, and the maintainer are all wired;
	// open the readiness gate so traffic can be routed to this pod.
	readyGate.Store(true)
	log.Info().Str("connection", settings.ConnectionAddr).Str("attestation", settings.AttestationAddr).
		Str("nats", settings.NATSMode).Bool("documents", documentsHandler != nil).Msg("din started")
	return group.Wait()
}

// documentsRoute builds POST /v2/documents for the attestation listener:
// v2 documents about did:dimo cars, written under a dauth /exchange token.
// It is nil, leaving the route off, when DOCUMENTS_TOKEN_JWK_KEY_SET_URL is
// unset.
func documentsRoute(ctx context.Context, settings config.Settings, handlers *handler.Handlers, log zerolog.Logger) (http.Handler, error) {
	if settings.DocumentsJWKSURL == "" {
		return nil, nil
	}
	checker, err := documents.New(ctx, documents.Config{
		IssuerURL: settings.DocumentsIssuerURL,
		JWKSURL:   settings.DocumentsJWKSURL,
		Audience:  settings.DocumentsAudience,
		PublicURL: settings.DocumentsPublicURL,
		Logger:    log,
	})
	if err != nil {
		return nil, err
	}
	return documents.CORS(settings.DocumentsCORSOrigins)(handlers.Documents(checker)), nil
}

// postOnly rejects non-POST requests, mirroring dis's allowed_verbs: [POST].
func postOnly(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		next.ServeHTTP(w, r)
	})
}

// newObjectStore builds the storage backend and, when BLOB_ENCRYPTION_KEY is set,
// wraps it so externalized blob payloads are sealed before upload.
func newObjectStore(ctx context.Context, settings config.Settings, bucket string) (objstore.Store, error) {
	store, err := newBaseObjectStore(ctx, settings, bucket)
	if err != nil {
		return nil, err
	}
	// Client-side seal so a leaked blob-bucket credential yields ciphertext, the
	// at-rest parity for blobs that DuckLake ENCRYPTED gives the lake. No-op when
	// BLOB_ENCRYPTION_KEY is unset.
	cipher, err := blobcrypt.NewCipher(settings.BlobEncryptionKey)
	if err != nil {
		return nil, err
	}
	return blobcrypt.WrapStore(store, cipher), nil
}

// newBaseObjectStore picks the storage backend: local filesystem for path-like
// bucket values, S3 otherwise.
func newBaseObjectStore(ctx context.Context, settings config.Settings, bucket string) (objstore.Store, error) {
	if objstore.IsLocalPath(bucket) {
		return fsstore.New(objstore.LocalRoot(bucket))
	}
	return s3client.New(ctx, s3client.Config{
		Bucket:          bucket,
		Region:          settings.S3Region,
		AccessKeyID:     settings.S3AccessKeyID,
		SecretAccessKey: settings.S3SecretAccessKey,
		Endpoint:        settings.S3Endpoint,
		KMSKeyID:        settings.S3KMSKeyID,
	})
}

// serveHTTP runs srv until ctx cancels, then shuts it down gracefully.
func serveHTTP(ctx context.Context, srv *http.Server, useTLS bool, log zerolog.Logger) error {
	errCh := make(chan error, 1)
	go func() {
		var err error
		if useTLS {
			err = srv.ListenAndServeTLS("", "")
		} else {
			err = srv.ListenAndServe()
		}
		if !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
		close(errCh)
	}()

	select {
	case err := <-errCh:
		return err
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := srv.Shutdown(shutdownCtx); err != nil {
			log.Warn().Err(err).Str("addr", srv.Addr).Msg("graceful shutdown failed")
		}
		return nil
	}
}
