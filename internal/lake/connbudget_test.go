package lake

import (
	"context"
	"os"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// CatalogConnBudget is the pure budget math behind the boot-time check (scale
// review #11): MaxConns = partitions*writerConns+2 scales linearly with the
// partition count, each DuckDB conn ATTACHes lake+meta to the SAME Postgres
// (~2 libpq conns worst case), and nothing validated the product against the
// server's max_connections. The warn threshold is the quarter-share heuristic
// documented on the function.
func TestCatalogConnBudget(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name                              string
		partitions, writerConns, maxConns int
		wantPodConns                      int
		wantWarn                          bool
	}{
		// Defaults (P=1, W=2) against a stock max_connections=100: (1*2+2)*2=8,
		// well under the 25-conn quarter share.
		{"defaults fit", 1, 2, 100, 8, false},
		// A modest P=16 already blows the quarter share of a stock server:
		// (16*2+2)*2 = 68 > 25.
		{"P=16 crowds a stock server", 16, 2, 100, 68, true},
		// The allowed maximum P=256 dwarfs even a large server: (256*2+2)*2 = 1028.
		{"P=256 exceeds even 500", 256, 2, 500, 1028, true},
		// Exactly the quarter share does not warn — the heuristic is "more than".
		{"exact quarter share is fine", 3, 1, 40, 10, false},
		// Unknown max_connections (0) must not warn — no data, no noise.
		{"unknown max does not warn", 64, 2, 0, 260, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			podConns, warn := CatalogConnBudget(tc.partitions, tc.writerConns, tc.maxConns)
			assert.Equal(t, tc.wantPodConns, podConns, "worst-case pod libpq conns")
			assert.Equal(t, tc.wantWarn, warn)
		})
	}
}

// A file catalog has no Postgres to budget against: the probe must report 0
// (check skipped), never an error that could scare a single-node boot.
func TestCatalogMaxConnections_FileCatalogIsZero(t *testing.T) {
	t.Parallel()
	l, _ := openTestLake(t)
	got, err := l.CatalogMaxConnections(context.Background())
	require.NoError(t, err)
	assert.Zero(t, got)
}

// Against a real Postgres catalog the probe must read the server's actual
// max_connections through the attached meta database. Skips unless
// LAKE_TEST_PG_DSN points at a throwaway Postgres.
func TestCatalogMaxConnections_Postgres(t *testing.T) {
	dsn := os.Getenv("LAKE_TEST_PG_DSN")
	if dsn == "" {
		t.Skip("set LAKE_TEST_PG_DSN to a throwaway Postgres to run the max_connections probe test")
	}
	ctx := context.Background()
	l, err := Open(ctx, Config{CatalogDSN: dsn, DataPath: pgCatalogDataPath(t)})
	require.NoError(t, err)
	t.Cleanup(func() { _ = l.Close() })

	got, err := l.CatalogMaxConnections(ctx)
	require.NoError(t, err)
	assert.Positive(t, got, "a real Postgres always has max_connections >= 1")
}
