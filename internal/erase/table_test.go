package erase

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestTable_SaveIsIdempotent(t *testing.T) {
	ctx := context.Background()
	db := openTestDB(t)
	require.NoError(t, EnsureTables(ctx, db), "EnsureTables twice")

	t1 := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	t2 := t1.Add(time.Hour)
	require.NoError(t, Save(ctx, db, Erasure{Subject: "did:dimo:b", ConfirmedAt: t2}))
	require.NoError(t, Save(ctx, db, Erasure{Subject: "did:dimo:a", ConfirmedAt: t1}))
	done := t2.Add(time.Hour)
	require.NoError(t, Save(ctx, db, Erasure{Subject: "did:dimo:a", ConfirmedAt: t1, LakeDoneAt: &done}))

	got, err := Pending(ctx, db)
	require.NoError(t, err)
	require.Len(t, got, 2, "re-saving a subject replaces its row")
	assert.Equal(t, "did:dimo:a", got[0].Subject, "oldest confirmed_at first")
	require.NotNil(t, got[0].LakeDoneAt)
	assert.True(t, done.Equal(*got[0].LakeDoneAt))
	assert.Nil(t, got[0].WALDoneAt)

	phys := done.Add(time.Hour)
	require.NoError(t, Save(ctx, db, Erasure{Subject: "did:dimo:a", ConfirmedAt: t1, PhysicalDoneAt: &phys}))
	got, err = Pending(ctx, db)
	require.NoError(t, err)
	require.Len(t, got, 1)
	assert.Equal(t, "did:dimo:b", got[0].Subject, "physically done rows leave Pending")
}

func TestErasureFiles_UnionAcrossBatches(t *testing.T) {
	ctx := context.Background()
	db := openTestDB(t)
	paths := make([]string, 0, 1200)
	for i := range 1200 {
		paths = append(paths, fmt.Sprintf("s3://b/main/raw_events/ducklake-%04d.parquet", i))
	}
	require.NoError(t, addErasureFiles(ctx, db, "did:dimo:a", paths))
	require.NoError(t, addErasureFiles(ctx, db, "did:dimo:b", paths[:1]), "a path may be stored for several subjects")
	require.NoError(t, addErasureFiles(ctx, db, "did:dimo:a", []string{paths[5], "s3://b/new.parquet"}))

	got, err := erasureFiles(ctx, db, "did:dimo:a")
	require.NoError(t, err)
	assert.Len(t, got, 1201, "union of both calls, no duplicates")
	assert.Contains(t, got, "s3://b/new.parquet")
	assert.Contains(t, got, paths[1199])
	var rows int
	require.NoError(t, db.QueryRowContext(ctx, "SELECT count(*) FROM meta.din_erasure_files WHERE subject = 'did:dimo:a'").Scan(&rows))
	assert.Equal(t, 1201, rows)
	b, err := erasureFiles(ctx, db, "did:dimo:b")
	require.NoError(t, err)
	assert.Equal(t, paths[:1], b)
}
