// Package decodestream bridges the raw INGEST_RAW stream to the decoded
// per-signal-name subjects vehicle-triggers-api consumes today
// (dimo.signals.<name> / dimo.events.<name> with packed SignalCloudEvent /
// EventCloudEvent payloads). It exists so triggers stay untouched at
// cutover; once triggers consume raw directly this module is deleted.
// Decoding here is off the HTTP hot path — it is just another consumer.
package decodestream

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/DIMO-Network/cloudevent"
	"github.com/DIMO-Network/din/internal/convert"
	"github.com/DIMO-Network/din/internal/stream"
	mgconvert "github.com/DIMO-Network/model-garage/pkg/convert"
	"github.com/DIMO-Network/model-garage/pkg/modules"
	"github.com/DIMO-Network/model-garage/pkg/vss"
	"github.com/ethereum/go-ethereum/common"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/rs/zerolog"
	"golang.org/x/sync/errgroup"
)

// decodestreamFetchErrors counts JetStream Fetch errors in the bridge. They're retried
// with backoff, so without this counter a NATS-disconnect storm is invisible (the only
// other signal is a silent ~60s pod restart when the backstop trips) — and this bridge
// feeds vehicle-triggers-api, so a flapping bridge silently stalls triggers.
var decodestreamFetchErrors = promauto.NewCounter(prometheus.CounterOpts{
	Name: "din_decodestream_fetch_errors_total",
	Help: "JetStream Fetch errors in the decodestream bridge (retried with backoff before the restart backstop).",
})

const (
	// SignalsStreamName / EventsStreamName match vehicle-triggers-api's
	// stream provisioning (settings SignalsStream / EventsStream).
	SignalsStreamName = "DIMO_SIGNALS"
	EventsStreamName  = "DIMO_EVENTS"

	signalSubjectPrefix = "dimo.signals"
	eventSubjectPrefix  = "dimo.events"

	consumerName = "decodestream"

	pruneSignalName = "___prune"
)

var (
	errFutureTimestamp = errors.New("future timestamp")
	errLatLongMismatch = errors.New("latitude and longitude mismatch")
	pruneSignal        = vss.Signal{Data: vss.SignalData{Name: pruneSignalName}}
)

// Config wires the bridge.
type Config struct {
	// ChainID and VehicleNFTAddress gate which raw events are vehicle
	// signal messages, mirroring dis signalconvert.
	ChainID           uint64
	VehicleNFTAddress common.Address
	// Replicas for the decoded streams.
	Replicas int
	// StreamPartitions is the WAL partition count to consume (must match
	// the publisher's NATS_STREAM_PARTITIONS).
	StreamPartitions int
	// SignalsMaxBytes / EventsMaxBytes are the hard on-disk backstops for the
	// DIMO_SIGNALS / DIMO_EVENTS streams. 0 uses the package defaults, which
	// stay BYTE-COMPATIBLE with vehicle-triggers-api's provisioning. Lower them
	// on small/test nodes whose JetStream file store can't fit the prod caps —
	// a stream's MaxBytes must not exceed the store or creation fails (10047).
	SignalsMaxBytes int64
	EventsMaxBytes  int64
}

// Default on-disk backstops for the decoded streams, matching
// vehicle-triggers-api's CreateOrUpdateStream values. Used when the
// corresponding Config field is 0.
const (
	defaultSignalsMaxBytes = 100 << 30
	defaultEventsMaxBytes  = 10 << 30
)

// Bridge consumes raw status/event messages and republishes decoded
// signals/events on triggers-compatible subjects.
type Bridge struct {
	cfg Config
	js  jetstream.JetStream
	log zerolog.Logger
}

// New constructs a Bridge.
func New(cfg Config, js jetstream.JetStream, log zerolog.Logger) *Bridge {
	if cfg.Replicas == 0 {
		cfg.Replicas = 1
	}
	if cfg.SignalsMaxBytes == 0 {
		cfg.SignalsMaxBytes = defaultSignalsMaxBytes
	}
	if cfg.EventsMaxBytes == 0 {
		cfg.EventsMaxBytes = defaultEventsMaxBytes
	}
	return &Bridge{cfg: cfg, js: js, log: log.With().Str("component", "decodestream").Logger()}
}

// decodedDuplicateWindow pins the decoded streams' Nats-Msg-Id dedup horizon
// EXPLICITLY. TRAP: a stream config with no Duplicates silently inherits the
// server default min(2m, MaxAge) — the same 2m today, but any future MaxAge
// drop below 2m would silently shrink the horizon the bridge's replay collapse
// (publishJSONAsync's deterministic Nats-Msg-Id) depends on (scale review #16).
// 2m equals the implicit value vehicle-triggers-api's own provisioning resolves
// to, so pinning it stays byte-compatible (no config flap).
const decodedDuplicateWindow = 2 * time.Minute

// streamConfigs are the decoded-stream definitions EnsureStreams provisions.
// Built by a pure method so tests can assert config invariants without a
// server.
func (b *Bridge) streamConfigs() []jetstream.StreamConfig {
	return []jetstream.StreamConfig{
		{
			Name:        SignalsStreamName,
			Subjects:    []string{signalSubjectPrefix + ".>"},
			Storage:     jetstream.FileStorage,
			Retention:   jetstream.LimitsPolicy,
			Discard:     jetstream.DiscardOld,
			MaxAge:      24 * time.Hour,
			MaxBytes:    b.cfg.SignalsMaxBytes,
			Duplicates:  decodedDuplicateWindow,
			Replicas:    b.cfg.Replicas,
			Description: "DIMO vehicle signal telemetry",
		},
		{
			Name:        EventsStreamName,
			Subjects:    []string{eventSubjectPrefix + ".>"},
			Storage:     jetstream.FileStorage,
			Retention:   jetstream.LimitsPolicy,
			Discard:     jetstream.DiscardOld,
			MaxAge:      24 * time.Hour,
			MaxBytes:    b.cfg.EventsMaxBytes,
			Duplicates:  decodedDuplicateWindow,
			Replicas:    b.cfg.Replicas,
			Description: "DIMO vehicle events",
		},
	}
}

// EnsureStreams provisions the decoded streams BYTE-COMPATIBLE with
// vehicle-triggers-api's own provisioning (internal/nats/provision.go):
// both sides CreateOrUpdateStream the same names, so any config drift
// makes the stream definition flap on every alternating restart.
func (b *Bridge) EnsureStreams(ctx context.Context) error {
	for _, sc := range b.streamConfigs() {
		if _, err := b.js.CreateOrUpdateStream(ctx, sc); err != nil {
			return fmt.Errorf("creating %s stream: %w", sc.Name, err)
		}
	}
	return nil
}

// Run consumes status/event messages from every WAL partition until ctx is
// canceled.
func (b *Bridge) Run(ctx context.Context) error {
	partitions := b.cfg.StreamPartitions
	if partitions <= 0 {
		partitions = 1
	}
	g, gctx := errgroup.WithContext(ctx)
	for i := range partitions {
		g.Go(func() error { return b.runPartition(gctx, i, partitions) })
	}
	return g.Wait()
}

// maxDecodeFetchRetries / decodeFetchRetryBackoff bound how a JetStream Fetch error is
// handled: a transient NATS disconnect is retried with backoff rather than crashing
// the binary; a persistent failure trips the backstop and exits so the pod restarts.
const (
	maxDecodeFetchRetries   = 30
	decodeFetchRetryBackoff = 2 * time.Second
	// nakRedeliveryDelay spaces out the first redelivery after a publish failure so
	// a persistent DIMO_SIGNALS/DIMO_EVENTS publish outage doesn't hot-loop (D4).
	// Deliberately SHORTER than the consumer's BackOff ladder: NakWithDelay
	// overrides the ladder for that delivery, so a transient publish blip retries
	// quickly, while ack-timeout redeliveries follow the (BackOff[0]==AckWait)
	// escalation.
	nakRedeliveryDelay = 15 * time.Second
)

// consumerConfig is the durable pull-consumer config for one WAL partition.
// Built by a pure function so the AckWait/BackOff invariant below is
// unit-testable without a server.
func consumerConfig(durable string) jetstream.ConsumerConfig {
	return jetstream.ConsumerConfig{
		Durable:   durable,
		AckPolicy: jetstream.AckExplicitPolicy,
		AckWait:   time.Minute,
		// Escalate redelivery and cap total attempts. Without a BackOff a persistent
		// publish failure to DIMO_SIGNALS/DIMO_EVENTS (or NakWithDelay below) would
		// redeliver near-immediately at the fixed AckWait cadence forever — a hot
		// loop that hammers the failing publish and floods the logs (D4). MaxDeliver
		// eventually sheds a truly-stuck message: acceptable here because this bridge
		// is a transitional feed for vehicle-triggers, not the durable lake — the raw
		// bytes are already in raw_events for parse-on-read recovery, so shedding a
		// decoded republish loses only a trigger notification, not data.
		MaxDeliver: 100,
		// TRAP: nats-server silently overwrites AckWait with BackOff[0] whenever
		// BackOff is non-empty (server/consumer.go, non-pedantic and unlogged), so
		// the first rung IS the effective ack deadline. It must equal AckWait —
		// the same deliberate BackOff[0]==ackWait pairing the sink consumer uses
		// (cmd/din/main.go) — with the rest of the ladder rising from there. The
		// old first rung of 15s silently cut the ack budget to a quarter of the
		// AckWait the Fetch(500) batch loop reasons about, redelivering mid-batch
		// under load and burning MaxDeliver attempts early (scale review #1).
		BackOff: []time.Duration{time.Minute, 5 * time.Minute, 10 * time.Minute},
		// Filters match any partition suffix: type/subject tokens come first.
		FilterSubjects: []string{
			stream.SubjectFilterForType(cloudevent.TypeStatus),
			stream.SubjectFilterForType(cloudevent.TypeEvents),
		},
	}
}

func (b *Bridge) runPartition(ctx context.Context, partition, partitions int) error {
	streamName := stream.StreamNameFor(partition, partitions)
	raw, err := b.js.Stream(ctx, streamName)
	if err != nil {
		return fmt.Errorf("opening %s: %w", streamName, err)
	}
	durable := consumerName
	if partitions > 1 {
		durable = fmt.Sprintf("%s-p%03d", consumerName, partition)
	}
	cons, err := raw.CreateOrUpdateConsumer(ctx, consumerConfig(durable))
	if err != nil {
		return fmt.Errorf("creating %s consumer: %w", durable, err)
	}

	consecutiveErrs := 0
	for {
		if ctx.Err() != nil {
			return nil //nolint:nilerr // ctx cancellation is a clean shutdown, not an error
		}
		batch, err := cons.Fetch(500, jetstream.FetchMaxWait(5*time.Second))
		if err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				continue
			}
			// Retry a transient NATS disconnect with backoff rather than crash the whole
			// binary — this bridge is non-essential, but a fatal here takes ingest down
			// with it. Backstop on persistent failure so a deleted consumer still
			// restarts (and re-asserts) the pod.
			decodestreamFetchErrors.Inc()
			consecutiveErrs++
			if consecutiveErrs >= maxDecodeFetchRetries {
				return fmt.Errorf("fetching raw messages failed %dx consecutively: %w", consecutiveErrs, err)
			}
			b.log.Warn().Err(err).Int("consecutive", consecutiveErrs).Msg("decodestream fetch failed; retrying")
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(decodeFetchRetryBackoff):
			}
			continue
		}
		consecutiveErrs = 0
		b.handleBatch(ctx, batch)
	}
}

// handleBatch decodes every message in a fetched batch and submits all of their
// decoded publishes async BEFORE awaiting any ack, so CPU decode and network ack
// pipeline instead of alternating idle — serial per-message awaiting made
// per-name JetStream round-trips the bridge's throughput ceiling and, at
// Fetch(500)/AckWait=1min, could approach AckWait and trigger mid-batch
// redelivery (load review #2). Per-message ack/nak semantics are unchanged: an
// undecodable, non-vehicle, or empty message acks; a message whose publishes
// fail naks for redelivery. Messages are decoded and finished in fetch order, so
// per-subject publish ordering is preserved (submits go out in the same order).
func (b *Bridge) handleBatch(ctx context.Context, batch jetstream.MessageBatch) {
	var outcomes []msgOutcome
	for msg := range batch.Messages() {
		outcomes = append(outcomes, b.decodeAndSubmit(ctx, msg))
	}
	for _, o := range outcomes {
		b.finish(ctx, o)
	}
}

// msgOutcome carries one message from the decode/submit pass to the await/ack
// pass of handleBatch. futures holds its pending async publishes; submitErr
// holds any decode-time submit failure (marshal / PublishMsgAsync). An
// undecodable, non-vehicle, or empty message has neither and is simply acked.
type msgOutcome struct {
	msg       jetstream.Msg
	futures   []jetstream.PubAckFuture
	submitErr error
}

// decodeAndSubmit decodes one raw message and issues its signal/event publishes
// async WITHOUT awaiting the acks. Conversion failures are terminal for the
// payload (raw bytes remain in parquet for parse-on-read recovery) and the
// message will ack in finish. The returned outcome carries the pending futures
// so handleBatch can await the whole batch together.
func (b *Bridge) decodeAndSubmit(ctx context.Context, msg jetstream.Msg) msgOutcome {
	event, err := stream.ParseMsg(msg.Headers(), msg.Data())
	if err != nil {
		b.log.Error().Err(err).Str("subject", msg.Subject()).Msg("undecodable raw message")
		return msgOutcome{msg: msg} // ack: redelivery cannot fix an undecodable payload
	}

	switch event.Type {
	case cloudevent.TypeStatus:
		if b.isVehicleSignalMessage(&event.RawEvent) {
			futures, submitErr := b.submitSignals(ctx, &event.RawEvent)
			return msgOutcome{msg: msg, futures: futures, submitErr: submitErr}
		}
	case cloudevent.TypeEvents:
		futures, submitErr := b.submitEvents(ctx, &event.RawEvent)
		return msgOutcome{msg: msg, futures: futures, submitErr: submitErr}
	}
	return msgOutcome{msg: msg} // ack: nothing to decode for this type/subject
}

// finish awaits a message's pending publishes and acks or naks it. Publish
// failures are transient — the message is Nak'd so JetStream redelivers instead
// of silently dropping decoded signals on the floor.
func (b *Bridge) finish(ctx context.Context, o msgOutcome) {
	pubErr := errors.Join(o.submitErr, b.awaitFutures(ctx, o.futures))
	if pubErr != nil {
		b.log.Error().Err(pubErr).Str("subject", o.msg.Subject()).Msg("publishing decoded message failed; nak for redelivery")
		// NakWithDelay, not a bare Nak: a bare Nak redelivers near-immediately, so a
		// persistent publish failure spins a hot loop. The delay spaces the first
		// retry out; the consumer's BackOff/MaxDeliver bound the rest (D4).
		if err := o.msg.NakWithDelay(nakRedeliveryDelay); err != nil {
			b.log.Warn().Err(err).Msg("nak failed")
		}
		return
	}
	b.ack(o.msg)
}

func (b *Bridge) ack(msg jetstream.Msg) {
	if err := msg.Ack(); err != nil {
		b.log.Warn().Err(err).Msg("acking raw message failed")
	}
}

func (b *Bridge) isVehicleSignalMessage(rawEvent *cloudevent.RawEvent) bool {
	// A did:dimo subject comes from a source, and admit only lets a source
	// write about a vehicle it holds a grant for.
	if strings.HasPrefix(rawEvent.Subject, "did:dimo:") {
		return true
	}
	did, err := cloudevent.DecodeERC721DID(rawEvent.Subject)
	if err != nil {
		return false
	}
	return did.ChainID == b.cfg.ChainID && did.ContractAddress.Cmp(b.cfg.VehicleNFTAddress) == 0
}

// submitSignals mirrors dis signalconvert: convert, salvage partial decodes,
// prune future/duplicate signals, merge coordinate pairs into location signals,
// then submit one packed SignalCloudEvent per signal name (async, no await) so
// per-name subject filters stay exact. It returns the pending futures plus any
// submit-side error — conversion problems are logged and final; the acks are
// awaited later, batched across the whole fetch (load review #2).
func (b *Bridge) submitSignals(ctx context.Context, rawEvent *cloudevent.RawEvent) ([]jetstream.PubAckFuture, error) {
	signals, err := modules.ConvertToSignals(ctx, rawEvent.Source, *rawEvent)
	if err != nil {
		var convertErr *mgconvert.ConversionError
		if errors.As(err, &convertErr) {
			signals = convertErr.DecodedSignals
		}
		b.log.Warn().Err(err).Str("source", rawEvent.Source).Msg("signal conversion errors")
	}
	if len(signals) == 0 {
		return nil, nil
	}

	signals, pruneErr := pruneFutureAndDuplicateSignals(signals)
	signals, locErr := handleCoordinates(signals)
	if err := errors.Join(pruneErr, locErr); err != nil {
		b.log.Warn().Err(err).Str("source", rawEvent.Source).Msg("signal pruning errors")
	}
	if len(signals) == 0 {
		return nil, nil
	}

	header := decodedHeader(rawEvent, cloudevent.TypeSignals)
	// Key() is identical for every decoded name of one raw event — compute once.
	baseKey := rawEvent.Key()
	var futures []jetstream.PubAckFuture
	var pubErrs error
	for name, group := range groupSignalsByName(signals) {
		signalCE := vss.PackSignals(header, group)
		fut, err := b.publishJSONAsync(signalSubjectPrefix+"."+sanitize(name), signalCE, dedupID(baseKey, name))
		if err != nil {
			pubErrs = errors.Join(pubErrs, err)
			continue
		}
		futures = append(futures, fut)
	}
	return futures, pubErrs
}

func (b *Bridge) submitEvents(ctx context.Context, rawEvent *cloudevent.RawEvent) ([]jetstream.PubAckFuture, error) {
	events, err := modules.ConvertToEvents(ctx, rawEvent.Source, *rawEvent)
	if err != nil {
		// Salvage partial decodes exactly like dis eventconvert did.
		var convertErr *mgconvert.ConversionError
		if errors.As(err, &convertErr) {
			events = convertErr.DecodedEvents
		}
		b.log.Warn().Err(err).Str("source", rawEvent.Source).Msg("event conversion errors")
	}
	if len(events) == 0 {
		return nil, nil
	}

	header := decodedHeader(rawEvent, cloudevent.TypeEvents)
	// Key() is identical for every decoded name of one raw event — compute once.
	baseKey := rawEvent.Key()
	byName := map[string][]vss.Event{}
	for _, ev := range events {
		byName[ev.Data.Name] = append(byName[ev.Data.Name], ev)
	}
	var futures []jetstream.PubAckFuture
	var pubErrs error
	for name, group := range byName {
		eventCE := vss.PackEvents(header, group)
		fut, err := b.publishJSONAsync(eventSubjectPrefix+"."+sanitize(name), eventCE, dedupID(baseKey, name))
		if err != nil {
			pubErrs = errors.Join(pubErrs, err)
			continue
		}
		futures = append(futures, fut)
	}
	return futures, pubErrs
}

// publishJSONAsync submits one publish without waiting for the ack; a raw
// status event fans out to one publish per signal name, so awaiting each
// ack serially would make per-name JetStream round-trips the bridge's
// throughput ceiling. The Nats-Msg-Id header makes redelivery replays
// (Nak after a partial publish failure) collapse inside the stream's
// duplicate window instead of double-delivering to vehicle-triggers.
func (b *Bridge) publishJSONAsync(subject string, payload any, dedup string) (jetstream.PubAckFuture, error) {
	data, err := json.Marshal(payload)
	if err != nil {
		return nil, fmt.Errorf("marshaling decoded payload for %s: %w", subject, err)
	}
	msg := &nats.Msg{
		Subject: subject,
		Data:    data,
		Header:  nats.Header{nats.MsgIdHdr: []string{dedup}},
	}
	fut, err := b.js.PublishMsgAsync(msg)
	if err != nil {
		return nil, fmt.Errorf("publishing to %s: %w", subject, err)
	}
	return fut, nil
}

// dedupID is deterministic per (raw event key, decoded name): replays of the
// same raw message produce the same id. baseKey is the raw event's Key().
func dedupID(baseKey, name string) string {
	sum := sha256.Sum256([]byte(baseKey + "|" + name))
	return hex.EncodeToString(sum[:16])
}

// awaitFutures waits for every pending ack; any failure fails the message
// so JetStream redelivers it (publishes are idempotent per subject+body).
func (b *Bridge) awaitFutures(ctx context.Context, futures []jetstream.PubAckFuture) error {
	var errs error
	for _, fut := range futures {
		select {
		case <-fut.Ok():
		case err := <-fut.Err():
			errs = errors.Join(errs, fmt.Errorf("async publish: %w", err))
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return errs
}

func decodedHeader(rawEvent *cloudevent.RawEvent, ceType string) cloudevent.CloudEventHeader {
	return cloudevent.CloudEventHeader{
		SpecVersion: rawEvent.SpecVersion,
		Subject:     rawEvent.Subject,
		Source:      rawEvent.Source,
		Producer:    rawEvent.Producer,
		ID:          rawEvent.ID,
		Time:        rawEvent.Time,
		Type:        ceType,
		DataVersion: rawEvent.DataVersion,
	}
}

func groupSignalsByName(signals []vss.Signal) map[string][]vss.Signal {
	byName := make(map[string][]vss.Signal)
	for _, sig := range signals {
		byName[sig.Data.Name] = append(byName[sig.Data.Name], sig)
	}
	return byName
}

// dropPruned returns signals with every entry marked pruneSignalName removed.
// Pruning marks an entry by renaming it rather than deleting in place, so the
// final pass filters them out.
func dropPruned(signals []vss.Signal) []vss.Signal {
	// Filter in place: reuse the input's backing array instead of allocating a second
	// []vss.Signal (360B/elem) per decoded batch.
	out := signals[:0]
	for _, sig := range signals {
		if sig.Data.Name != pruneSignalName {
			out = append(out, sig)
		}
	}
	return out
}

// pruneFutureAndDuplicateSignals is ported from dis signalconvert.
func pruneFutureAndDuplicateSignals(signals []vss.Signal) ([]vss.Signal, error) {
	var errs error
	slices.SortFunc(signals, func(a, b vss.Signal) int {
		return cmp.Or(a.Data.Timestamp.Compare(b.Data.Timestamp), cmp.Compare(a.Data.Name, b.Data.Name))
	})
	for i := range signals {
		signal := &signals[i]
		if convert.IsFutureTimestamp(signal.Data.Timestamp) {
			errs = errors.Join(errs, fmt.Errorf("%w, signal '%s' has timestamp: %v",
				errFutureTimestamp, signal.Data.Name, signal.Data.Timestamp))
			signals[i] = pruneSignal
			continue
		}
		if i < len(signals)-1 && signalEqual(signals[i], signals[i+1]) {
			signals[i] = pruneSignal
		}
	}

	return dropPruned(signals), errs
}

func signalEqual(a, b vss.Signal) bool {
	return a.Data.Name == b.Data.Name && a.Data.Timestamp.Equal(b.Data.Timestamp)
}

// subjectSanitizer matches vehicle-triggers-api's subject sanitizer. Hoisted to
// a package var: building the replacer's trie on every signal name was wasted
// work in the per-event fan-out (SR-20).
var subjectSanitizer = strings.NewReplacer(" ", "_", ".", "_", "*", "_", ">", "_", "\t", "_", "\n", "_", "\r", "_")

// sanitize matches vehicle-triggers-api's subject sanitizer.
func sanitize(s string) string {
	if s == "" {
		return "_"
	}
	return subjectSanitizer.Replace(s)
}
