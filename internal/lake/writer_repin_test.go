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
		{"duckdb driver conn closed underneath the handle", errors.New("lake write begin: closed connection"), true},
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

// destroyPinnedConn must DESTROY the driver connection, not return it to the
// pool: duckdb-go implements neither driver.Validator nor
// driver.SessionResetter, so a re-pooled dead conn looks healthy to
// database/sql, and the pool's LIFO free list would reissue it to the very
// next Conn() — usually the writer's own re-pin. The proof of destruction is
// in the pool stats: OpenConnections must drop by exactly one BEFORE any
// replacement is acquired, with no growth in the idle set and no
// MaxIdleClosed bump (a plain Close either parks the conn idle or, if the
// idle set is full, closes it via the idle-overflow path — both visible here).
func TestDestroyPinnedConn(t *testing.T) {
	t.Parallel()
	l, _ := openTestLake(t)
	ctx := context.Background()
	db := l.DB()
	// Idle headroom: if destroyPinnedConn merely Close()d the conn (the bug),
	// it would be parked idle rather than dropped by idle-overflow, keeping
	// every assertion below unambiguous.
	db.SetMaxIdleConns(4)

	conn, err := db.Conn(ctx)
	require.NoError(t, err)
	// Hold the driver conn's identity so its address can't be recycled into a
	// fresh conn, keeping the reissue check below sound.
	var dead any
	require.NoError(t, conn.Raw(func(dc any) error { dead = dc; return nil }))

	before := db.Stats()
	destroyPinnedConn(conn)
	after := db.Stats()

	assert.Equal(t, before.OpenConnections-1, after.OpenConnections,
		"the driver conn must be closed outright — a re-pool would keep it open")
	assert.Equal(t, before.Idle, after.Idle,
		"the dead conn must not be parked in the idle set")
	assert.Equal(t, before.MaxIdleClosed, after.MaxIdleClosed,
		"the close must be the bad-conn destroy, not an idle-overflow eviction")
	// The handle is dead for its owner too.
	require.ErrorIs(t, conn.PingContext(ctx), sql.ErrConnDone)

	// And the pool can never hand the destroyed conn to anyone else: drain a
	// pool's worth of connections and verify none of them is the dead one.
	conns := make([]*sql.Conn, 0, 4)
	for range 4 {
		c, err := db.Conn(ctx)
		require.NoError(t, err)
		conns = append(conns, c)
		var dc any
		require.NoError(t, c.Raw(func(d any) error { dc = d; return nil }))
		require.NotSame(t, dead, dc, "the destroyed conn must never be reissued by the pool")
	}
	for _, c := range conns {
		require.NoError(t, c.Close())
	}
}

// A writer whose pinned connection dies must classify the failure, DESTROY the
// dead driver conn, and re-pin a fresh one — recovering on the same
// WriteBundle instead of failing forever on the dead conn (scale review #10)
// or, subtler, Close()-ing it back into the pool where the LIFO free list
// hands the SAME dead conn straight back to the re-pin (and any other pool
// user meanwhile).
//
// What this test can and cannot simulate: the production failure is the
// ducklake→Postgres libpq socket dying INSIDE a healthy pinned conn (catalog
// failover), which cannot be created in-process — the test catalog is a local
// file. Closing the raw duckdb driver conn underneath the still-open handle is
// the closest analog: the handle stays pinned while the driver conn is dead,
// and the next statement fails with duckdb-go's "closed connection", which
// isConnLoss classifies. That drives the real destroy-then-repin path in
// WriteBundle; the destroy mechanics themselves are pinned by
// TestDestroyPinnedConn.
func TestWriteBundle_RepinsAfterConnLoss(t *testing.T) {
	t.Parallel()
	l, _ := openTestLake(t)
	ctx := context.Background()
	db := l.DB()
	// Idle headroom so a merely re-pooled dead conn would survive in the pool
	// (the bug's signature) instead of being dropped by idle-overflow.
	db.SetMaxIdleConns(4)

	w, err := l.NewWriter(ctx, RawTable)
	require.NoError(t, err)
	defer w.Close() //nolint:errcheck

	ts := time.Date(2026, 6, 8, 10, 0, 0, 0, time.UTC)
	require.NoError(t, w.WriteBundle(ctx, []cloudevent.StoredEvent{
		testEvent("before-loss", "dimo.status", "did:erc721:137:0xA:1", ts),
	}))

	// Capture the pinned driver conn's identity (holding the reference so its
	// address can't be recycled into a fresh conn), then kill it out from
	// under the still-open handle.
	var dead any
	require.NoError(t, w.conns[0].conn.Raw(func(dc any) error { dead = dc; return nil }))
	require.NoError(t, w.conns[0].conn.Raw(func(dc any) error { return dc.(io.Closer).Close() }))
	statsBefore := db.Stats()

	require.NoError(t, w.WriteBundle(ctx, []cloudevent.StoredEvent{
		testEvent("after-loss", "dimo.status", "did:erc721:137:0xA:1", ts),
	}), "WriteBundle must destroy the dead conn, re-pin a fresh one, and recover")

	// Pool accounting must show destroy-plus-replace, not growth: the dead
	// conn's close and the replacement's open cancel out. Snapshot before any
	// other pool use — a stray query would open its own conn and muddy the
	// count. (End-state counters alone cannot distinguish destroy-then-open
	// from repool-then-reissue — that is exactly the LIFO trap — which is why
	// the destruction itself is asserted via conn identity below and via the
	// mid-flight OpenConnections drop in TestDestroyPinnedConn.)
	statsAfter := db.Stats()
	assert.Equal(t, statsBefore.OpenConnections, statsAfter.OpenConnections,
		"re-pin must replace the destroyed conn, not leak extras")
	assert.Equal(t, statsBefore.MaxIdleClosed, statsAfter.MaxIdleClosed,
		"the dead conn must never transit the idle set")

	// The re-pinned conn must be a NEW driver conn. With duckdb-go lacking
	// driver.Validator/SessionResetter and the free list being LIFO, a bare
	// Close would have handed the SAME dead conn straight back here.
	var repinned any
	require.NoError(t, w.conns[0].conn.Raw(func(dc any) error { repinned = dc; return nil }))
	require.NotSame(t, dead, repinned, "the re-pin must not be handed the dead conn back")

	var n int
	require.NoError(t, db.QueryRowContext(ctx,
		"SELECT count(*) FROM lake.raw_events").Scan(&n))
	assert.Equal(t, 2, n, "both bundles must be durable")

	// ...and the dead conn must be gone from the pool, not parked idle where
	// another pool user (maintenance, backfill) could check the poison out.
	conns := make([]*sql.Conn, 0, 4)
	for range 4 {
		c, err := db.Conn(ctx)
		require.NoError(t, err)
		conns = append(conns, c)
		var dc any
		require.NoError(t, c.Raw(func(d any) error { dc = d; return nil }))
		require.NotSame(t, dead, dc, "the dead conn must never be reissued by the pool")
	}
	for _, c := range conns {
		require.NoError(t, c.Close())
	}

	// The recovery must be a re-PIN, not a one-off: subsequent bundles keep
	// using the fresh conn.
	require.NoError(t, w.WriteBundle(ctx, []cloudevent.StoredEvent{
		testEvent("after-repin", "dimo.status", "did:erc721:137:0xA:1", ts),
	}))
}
