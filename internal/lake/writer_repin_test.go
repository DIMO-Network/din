package lake

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"testing"
	"time"

	"github.com/DIMO-Network/cloudevent"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// isConnLoss must classify ONLY connection-death failures — the class where the
// pinned conn's ducklake→Postgres libpq socket died (catalog failover) and the
// same dead conn would otherwise be reused forever (scale review #10). The
// commit-conflict class and deterministic ErrPoisonRow must never classify:
// conflicts already have their own retry, and re-pinning on a poison row would
// just re-fail on a fresh conn.
func TestIsConnLoss(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		err  error
		want bool
	}{
		{"driver bad conn", driver.ErrBadConn, true},
		{"conn already closed (a failed re-pin's leftover)", sql.ErrConnDone, true},
		{"io.EOF mid-protocol", fmt.Errorf("lake write commit: %w", io.EOF), true},
		{"unexpected eof in message", errors.New("Invalid Error: unexpected EOF"), true},
		{"tcp reset", errors.New("lake write commit: Connection Error: connection reset by peer"), true},
		{"broken pipe", errors.New("write failed: broken pipe"), true},
		{"libpq server closed", errors.New("FATAL: server closed the connection unexpectedly"), true},
		{"libpq ssl closed", errors.New("SSL connection has been closed unexpectedly"), true},
		{"libpq receive failed", errors.New("could not receive data from server: Connection timed out"), true},
		{"libpq no connection", errors.New("no connection to the server"), true},
		{"commit conflict is NOT conn loss", errors.New("TransactionContext Error: Failed to commit: conflict on raw_events"), false},
		{"poison row is NOT conn loss", fmt.Errorf("lake row 3: %w: connection reset by peer in payload", ErrPoisonRow), false},
		{"generic transient error", errors.New("HTTP 503 from s3"), false},
		{"nil", nil, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, isConnLoss(tc.err))
		})
	}
}

// A writer whose pinned connection dies must re-pin from the pool and recover
// on the next WriteBundle instead of failing forever on the dead conn (until
// the sink's 10-minute CommitFailureWindow restart) — scale review #10. The
// conn is force-closed here to surface the same conn-loss class a PG catalog
// failover produces on COMMIT.
func TestWriteBundle_RepinsAfterConnLoss(t *testing.T) {
	t.Parallel()
	l, _ := openTestLake(t)
	ctx := context.Background()

	w, err := l.NewWriter(ctx, RawTable)
	require.NoError(t, err)
	defer w.Close() //nolint:errcheck

	ts := time.Date(2026, 6, 8, 10, 0, 0, 0, time.UTC)
	require.NoError(t, w.WriteBundle(ctx, []cloudevent.StoredEvent{
		testEvent("before-loss", "dimo.status", "did:erc721:137:0xA:1", ts),
	}))

	// Kill the pinned conn out from under the writer.
	require.NoError(t, w.conns[0].conn.Close())

	require.NoError(t, w.WriteBundle(ctx, []cloudevent.StoredEvent{
		testEvent("after-loss", "dimo.status", "did:erc721:137:0xA:1", ts),
	}), "WriteBundle must re-pin a fresh conn and recover, not reuse the dead one")

	var n int
	require.NoError(t, l.DB().QueryRowContext(ctx,
		"SELECT count(*) FROM lake.raw_events").Scan(&n))
	assert.Equal(t, 2, n, "both bundles must be durable")

	// The recovery must be a re-PIN, not a one-off: subsequent bundles keep
	// using the fresh conn.
	require.NoError(t, w.WriteBundle(ctx, []cloudevent.StoredEvent{
		testEvent("after-repin", "dimo.status", "did:erc721:137:0xA:1", ts),
	}))
}
