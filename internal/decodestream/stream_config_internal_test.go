package decodestream

import (
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The decoded streams must pin their Nats-Msg-Id dedup window EXPLICITLY.
// Unset, a stream silently inherits the server default min(2m, MaxAge) — the
// same 2m today, but any future MaxAge drop below 2m would silently shrink the
// horizon the bridge's replay collapse (publishJSONAsync's deterministic
// Nats-Msg-Id) depends on (scale review #16).
func TestStreamConfigs_ExplicitDuplicateWindow(t *testing.T) {
	t.Parallel()
	b := New(Config{ChainID: 137, VehicleNFTAddress: common.HexToAddress("0xbA5738a18d83D41847dfFbDC6101d37C69c9B0cF")}, nil, zerolog.Nop())

	configs := b.streamConfigs()
	require.Len(t, configs, 2, "signals + events")
	for _, sc := range configs {
		assert.Equal(t, 2*time.Minute, sc.Duplicates,
			"%s must set Duplicates explicitly, not inherit the implicit server default", sc.Name)
	}
}
