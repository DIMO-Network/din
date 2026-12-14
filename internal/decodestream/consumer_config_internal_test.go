package decodestream

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// nats-server silently overwrites a consumer's AckWait with BackOff[0] whenever
// BackOff is non-empty (server/consumer.go, non-pedantic and unlogged), so
// BackOff[0] IS the effective ack deadline. The old config paired
// AckWait=1m with BackOff[0]=15s — an effective deadline 4x tighter than the
// budget the Fetch(500) batch loop reasons about, redelivering mid-batch under
// load and burning MaxDeliver attempts early (scale review #1). This pins the
// invariant the sink consumer already holds deliberately (cmd/din/main.go:
// BackOff[0]==ackWait): the first rung must never undercut AckWait.
func TestConsumerConfig_BackOffFirstRungMustNotUndercutAckWait(t *testing.T) {
	t.Parallel()
	cfg := consumerConfig("decodestream")

	require.NotEmpty(t, cfg.BackOff, "a BackOff ladder is required so a persistent publish failure escalates instead of hot-looping (D4)")
	assert.Equal(t, cfg.AckWait, cfg.BackOff[0],
		"BackOff[0] must equal AckWait: the server replaces AckWait with BackOff[0], so a shorter first rung silently shrinks the ack budget")

	// The ladder must rise: redeliveries space OUT as an outage drags on, never
	// tighten back below the ack budget.
	for i := 1; i < len(cfg.BackOff); i++ {
		assert.GreaterOrEqual(t, cfg.BackOff[i], cfg.BackOff[i-1],
			"BackOff rung %d must not tighten below rung %d", i, i-1)
	}
}
