package sink

import (
	"strings"
	"time"

	"github.com/DIMO-Network/cloudevent"
)

// Broken-clock partition clamp (scale review #1). raw_events is partitioned by
// the date of "time", so a device whose clock is garbage (unset RTC → 1970,
// GPS-week rollover → 1980/2019, factory default → 2000, runaway → 2099) would
// mint a one-off day partition that maintenance never merges. A telemetry
// event whose time falls outside [arrived-maxPastWindow, arrived+maxFutureWindow]
// is stored with its WAL arrival time instead.
//
// The windows are deliberately wide: offline buffers are days to weeks old and
// clock skew is minutes to hours, so only clearly garbage clocks are touched.
const (
	maxPastWindow   = 365 * 24 * time.Hour
	maxFutureWindow = 24 * time.Hour
)

// partitionSafeTime returns t when it lies within the window around arrived,
// and arrived otherwise.
//
// arrived is the WAL message's stream timestamp, which JetStream fixes at
// publish and repeats on every redelivery. Clamping against it (not the wall
// clock) means a redelivered or retried bundle stores the same "time" as the
// first attempt, so readers' (subject, time, ...) dedup still collapses the
// duplicate. Only the stored copy changes: the MsgID and decodestream dedup
// id were derived from the header time at publish.
func partitionSafeTime(t, arrived time.Time) time.Time {
	if t.Before(arrived.Add(-maxPastWindow)) || t.After(arrived.Add(maxFutureWindow)) {
		return arrived
	}
	return t
}

// clampable reports whether ev's time is device-clock telemetry that may be
// clamped. Attestations, tombstones and documents carry a time their author
// chose and may legitimately be old; events relayed by a DID source carry a
// signed header that the stored row must keep matching.
func clampable(ev *cloudevent.StoredEvent) bool {
	switch {
	case ev.Type == cloudevent.TypeAttestation,
		ev.Type == cloudevent.TypeAttestationTombstone,
		strings.HasPrefix(ev.Type, "dimo.document."):
		return false
	}
	// A relayed event's source is the relay's DID (admit requires it to be
	// the client certificate's). Every other ingest path stores a hex address
	// as the source (the converter rejects anything else), so a device cannot
	// opt out of the clamp, as it could by sending an arrivedat extension.
	return !strings.HasPrefix(ev.Source, "did:")
}

// clampBrokenClock applies partitionSafeTime to a clampable event in place.
func clampBrokenClock(ev *cloudevent.StoredEvent, arrived time.Time) {
	if arrived.IsZero() || !clampable(ev) {
		return
	}
	ev.Time = partitionSafeTime(ev.Time, arrived)
}
