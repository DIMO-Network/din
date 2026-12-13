package erase

import (
	"context"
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
