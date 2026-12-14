package sink

import (
	"testing"
	"time"

	"github.com/DIMO-Network/cloudevent"
	"github.com/DIMO-Network/din/internal/admit"
	"github.com/DIMO-Network/din/internal/stream"
	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestPartitionSafeTime(t *testing.T) {
	t.Parallel()
	arrived := time.Date(2026, 7, 9, 12, 0, 0, 0, time.UTC)
	cases := []struct {
		name    string
		in      time.Time
		clamped bool
	}{
		{"epoch-0 (unset RTC)", time.Unix(0, 0).UTC(), true},
		{"1980 gps-week rollover", time.Date(1980, 1, 6, 0, 0, 0, 0, time.UTC), true},
		{"2000 factory default", time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC), true},
		{"2099 runaway", time.Date(2099, 1, 1, 0, 0, 0, 0, time.UTC), true},
		{"20d offline buffer", arrived.AddDate(0, 0, -20), false},
		{"2m clock skew", arrived.Add(2 * time.Minute), false},
		{"12h near-future", arrived.Add(12 * time.Hour), false},
		{"exactly arrived", arrived, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := partitionSafeTime(tc.in, arrived)
			if tc.clamped {
				assert.True(t, got.Equal(arrived), "garbage time must become the arrival time, got %s", got)
			} else {
				assert.True(t, got.Equal(tc.in), "in-window time must be untouched, got %s", got)
			}
		})
	}
}

// The replacement is the WAL arrival time, not the wall clock, so a redelivery
// of the same message (same stream timestamp) stores the same "time" and
// readers' (subject, time, ...) dedup collapses it.
func TestClampBrokenClock_DeterministicAcrossRedelivery(t *testing.T) {
	t.Parallel()
	arrived := time.Date(2026, 7, 9, 12, 0, 0, 0, time.UTC)
	garbage := time.Date(2099, 1, 1, 0, 0, 0, 0, time.UTC)
	first := cloudevent.StoredEvent{RawEvent: cloudevent.RawEvent{CloudEventHeader: cloudevent.CloudEventHeader{Type: cloudevent.TypeStatus, Time: garbage}}}
	retry := first
	clampBrokenClock(&first, arrived)
	time.Sleep(2 * time.Millisecond)
	clampBrokenClock(&retry, arrived)
	assert.True(t, first.Time.Equal(arrived))
	assert.True(t, retry.Time.Equal(first.Time), "a redelivery must store the same time")
}

// Attestations, tombstones, documents and relayed events keep their time
// even when it is far outside the window.
func TestClampBrokenClock_SkipsAuthoredAndSignedEvents(t *testing.T) {
	t.Parallel()
	arrived := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	old := time.Date(2019, 3, 1, 0, 0, 0, 0, time.UTC)
	for _, typ := range []string{cloudevent.TypeAttestation, cloudevent.TypeAttestationTombstone, "dimo.document.thing.definition"} {
		ev := cloudevent.StoredEvent{RawEvent: cloudevent.RawEvent{CloudEventHeader: cloudevent.CloudEventHeader{Type: typ, Time: old}}}
		clampBrokenClock(&ev, arrived)
		assert.True(t, ev.Time.Equal(old), "%s must keep its time", typ)
	}

	// A relayed event, round-tripped through the WAL encoding the sink reads.
	relayed := cloudevent.RawEvent{CloudEventHeader: cloudevent.CloudEventHeader{
		ID: "r1", Source: "did:dimo:relay", Subject: "did:dimo:car", Type: cloudevent.TypeStatus, Time: old,
		Extras: map[string]any{admit.ArrivedAtAttr: arrived.Format(time.RFC3339Nano), admit.GrantAttr: "g"},
	}}
	body, err := relayed.MarshalJSON()
	require.NoError(t, err)
	ev, err := stream.ParseMsg(nats.Header{}, body)
	require.NoError(t, err)
	clampBrokenClock(&ev, arrived)
	assert.True(t, ev.Time.Equal(old), "a relayed event's signed time must be stored as sent")

	// Device telemetry (a hex-address source) is clamped, even when it carries
	// the relay's arrivedat extension itself.
	device := cloudevent.StoredEvent{RawEvent: cloudevent.RawEvent{CloudEventHeader: cloudevent.CloudEventHeader{
		Source: "0x45fbCD3ef7361d156e8b16F5538AE36DEdf61Da8", Type: cloudevent.TypeStatus, Time: old,
		Extras: map[string]any{admit.ArrivedAtAttr: arrived.Format(time.RFC3339Nano)},
	}}}
	clampBrokenClock(&device, arrived)
	assert.True(t, device.Time.Equal(arrived), "a device must not opt out of the clamp with a forged extension")

	// No arrival time (metadata unavailable): leave it alone.
	noMeta := cloudevent.StoredEvent{RawEvent: cloudevent.RawEvent{CloudEventHeader: cloudevent.CloudEventHeader{Type: cloudevent.TypeStatus, Time: old}}}
	clampBrokenClock(&noMeta, time.Time{})
	assert.True(t, noMeta.Time.Equal(old))
}
