package stream_test

import (
	"context"
	"fmt"
	"testing"

	"github.com/DIMO-Network/din/internal/stream"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func streamMsgs(t *testing.T, js jetstream.JetStream, name string) uint64 {
	t.Helper()
	s, err := js.Stream(context.Background(), name)
	require.NoError(t, err)
	info, err := s.Info(context.Background())
	require.NoError(t, err)
	return info.State.Msgs
}

func publishFor(t *testing.T, js jetstream.JetStream, partitions int, subject string) {
	t.Helper()
	pub := stream.NewPublisher(js, partitions)
	for i, typ := range []string{"dimo.status", "dimo.fingerprint"} {
		require.NoError(t, pub.Publish(context.Background(), storedEvent(fmt.Sprintf("%s-%d", subject, i), typ, subject)))
	}
}

func TestPurgeSubject_OnePartition(t *testing.T) {
	t.Parallel()
	js := newJetStream(t)
	ctx := context.Background()
	_, err := stream.EnsureStreams(ctx, js, stream.DefaultConfig())
	require.NoError(t, err)

	publishFor(t, js, 1, "did:dimo:aaaa")
	pub := stream.NewPublisher(js, 1)
	require.NoError(t, pub.Publish(ctx, storedEvent("b-0", "dimo.status", "did:dimo:bbbb")))
	require.EqualValues(t, 3, streamMsgs(t, js, stream.StreamName))

	purged, err := stream.PurgeSubject(ctx, js, "did:dimo:aaaa", 1)
	require.NoError(t, err)
	assert.True(t, purged)
	assert.EqualValues(t, 1, streamMsgs(t, js, stream.StreamName))
}

func TestPurgeSubject_TwoPartitions(t *testing.T) {
	t.Parallel()
	js := newJetStream(t)
	ctx := context.Background()
	cfg := stream.DefaultConfig()
	cfg.Partitions = 2
	_, err := stream.EnsureStreams(ctx, js, cfg)
	require.NoError(t, err)

	target := "did:dimo:aaaa"
	tp := stream.Partition(target, 2)
	other := ""
	for i := 0; i < 1000; i++ {
		c := fmt.Sprintf("did:dimo:other%d", i)
		if stream.Partition(c, 2) != tp {
			other = c
			break
		}
	}
	require.NotEmpty(t, other)
	// A different subject in the SAME partition must survive too.
	same := ""
	for i := 0; i < 1000; i++ {
		c := fmt.Sprintf("did:dimo:same%d", i)
		if stream.Partition(c, 2) == tp {
			same = c
			break
		}
	}
	require.NotEmpty(t, same)

	publishFor(t, js, 2, target)
	pub := stream.NewPublisher(js, 2)
	require.NoError(t, pub.Publish(ctx, storedEvent("o-0", "dimo.status", other)))
	require.NoError(t, pub.Publish(ctx, storedEvent("s-0", "dimo.status", same)))

	tName := stream.StreamNameFor(tp, 2)
	oName := stream.StreamNameFor(1-tp, 2)
	require.EqualValues(t, 3, streamMsgs(t, js, tName))
	require.EqualValues(t, 1, streamMsgs(t, js, oName))

	purged, err := stream.PurgeSubject(ctx, js, target, 2)
	require.NoError(t, err)
	assert.True(t, purged)
	assert.EqualValues(t, 1, streamMsgs(t, js, tName), "only the same-partition bystander remains")
	assert.EqualValues(t, 1, streamMsgs(t, js, oName), "other partition untouched")
}

func TestPurgeSubject_SanitizedSkips(t *testing.T) {
	t.Parallel()
	js := newJetStream(t)
	ctx := context.Background()
	_, err := stream.EnsureStreams(ctx, js, stream.DefaultConfig())
	require.NoError(t, err)

	publishFor(t, js, 1, "did:web:a.b")
	purged, err := stream.PurgeSubject(ctx, js, "did:web:a.b", 1)
	require.NoError(t, err)
	assert.False(t, purged)
	assert.EqualValues(t, 2, streamMsgs(t, js, stream.StreamName))
}
