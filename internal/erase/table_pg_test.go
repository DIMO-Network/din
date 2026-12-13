package erase

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/DIMO-Network/din/internal/lake"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestTable_Postgres runs the erasure table through the prod transport: meta
// attached to the catalog Postgres via DuckDB's postgres extension. Skips
// unless LAKE_TEST_PG_DSN points at a throwaway Postgres.
func TestTable_Postgres(t *testing.T) {
	dsn := os.Getenv("LAKE_TEST_PG_DSN")
	if dsn == "" {
		t.Skip("set LAKE_TEST_PG_DSN to a throwaway Postgres to run the catalog-transport test")
	}
	ctx := context.Background()
	l, err := lake.Open(ctx, lake.Config{CatalogDSN: dsn, DataPath: t.TempDir()})
	require.NoError(t, err)
	t.Cleanup(func() { _ = l.Close() })
	db := l.DB()
	require.NoError(t, EnsureTables(ctx, db))
	subj := "did:dimo:pgtest-" + t.Name()
	t.Cleanup(func() { _, _ = db.ExecContext(ctx, "DELETE FROM meta.din_erasures WHERE subject = ?", subj) })

	from := time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC)
	conf := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	require.NoError(t, Save(ctx, db, Erasure{Subject: subj, From: &from, ConfirmedAt: conf}))
	done := conf.Add(time.Hour)
	require.NoError(t, Save(ctx, db, Erasure{Subject: subj, From: &from, ConfirmedAt: conf, WALDoneAt: &done}))

	got, err := Pending(ctx, db)
	require.NoError(t, err)
	var found *Erasure
	for i := range got {
		if got[i].Subject == subj {
			found = &got[i]
		}
	}
	require.NotNil(t, found)
	assert.True(t, from.Equal(*found.From))
	assert.True(t, done.Equal(*found.WALDoneAt))
	assert.Nil(t, found.LakeDoneAt)
}
