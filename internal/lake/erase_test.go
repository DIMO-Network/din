package lake

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/DIMO-Network/cloudevent"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	eraseS = "did:dimo:erase:s"
	eraseR = "did:dimo:erase:r"
)

var eraseT = time.Date(2026, 6, 8, 10, 0, 0, 0, time.UTC)

func writeErase(t *testing.T, l *Lake, evs ...cloudevent.StoredEvent) {
	t.Helper()
	w, err := l.NewWriter(context.Background(), RawTable)
	require.NoError(t, err)
	defer w.Close() //nolint:errcheck
	require.NoError(t, w.WriteBundle(context.Background(), evs))
}

func keyed(e cloudevent.StoredEvent, key string) cloudevent.StoredEvent {
	e.DataIndexKey = key
	return e
}

// seedErase writes S at T-1h, T, T+1h and R at T+1h, padded so the bundle is
// file-backed rather than inlined.
func seedErase(t *testing.T, l *Lake) {
	t.Helper()
	evs := []cloudevent.StoredEvent{
		testEvent("s-1", "dimo.status", eraseS, eraseT.Add(-time.Hour)),
		testEvent("s0", "dimo.status", eraseS, eraseT),
		testEvent("s+1", "dimo.status", eraseS, eraseT.Add(time.Hour)),
		testEvent("r+1", "dimo.status", eraseR, eraseT.Add(time.Hour)),
	}
	for i := range 300 {
		evs = append(evs, testEvent(fmt.Sprintf("pad%d", i), "dimo.status", "did:dimo:pad", eraseT))
	}
	writeErase(t, l, evs...)
}

func subjectIDs(t *testing.T, l *Lake, subject string) []string {
	t.Helper()
	rows, err := l.DB().QueryContext(context.Background(),
		`SELECT id FROM lake.raw_events WHERE subject = ? ORDER BY "time"`, subject)
	require.NoError(t, err)
	defer rows.Close() //nolint:errcheck
	var out []string
	for rows.Next() {
		var id string
		require.NoError(t, rows.Scan(&id))
		out = append(out, id)
	}
	require.NoError(t, rows.Err())
	return out
}

func TestEraseRows_FromBound(t *testing.T) {
	t.Parallel()
	l, _ := openTestLake(t)
	ctx := context.Background()
	seedErase(t, l)
	from := eraseT
	n, err := l.DeleteSubjectRows(ctx, eraseS, &from, nil)
	require.NoError(t, err)
	assert.EqualValues(t, 2, n)
	assert.Equal(t, []string{"s-1"}, subjectIDs(t, l, eraseS))
	assert.Equal(t, []string{"r+1"}, subjectIDs(t, l, eraseR))
}

func TestEraseRows_NilFromDeletesAll(t *testing.T) {
	t.Parallel()
	l, _ := openTestLake(t)
	seedErase(t, l)
	n, err := l.DeleteSubjectRows(context.Background(), eraseS, nil, nil)
	require.NoError(t, err)
	assert.EqualValues(t, 3, n)
	assert.Empty(t, subjectIDs(t, l, eraseS))
	assert.Equal(t, []string{"r+1"}, subjectIDs(t, l, eraseR))
}

func TestEraseBlobKeys(t *testing.T) {
	t.Parallel()
	l, _ := openTestLake(t)
	writeErase(t, l,
		keyed(testEvent("a", "dimo.status", eraseS, eraseT.Add(time.Hour)), "k1"),
		keyed(testEvent("b", "dimo.status", eraseS, eraseT.Add(-time.Hour)), "k2"),
		testEvent("c", "dimo.status", eraseS, eraseT.Add(2*time.Hour)),
		keyed(testEvent("d", "dimo.status", eraseR, eraseT.Add(time.Hour)), "k3"),
	)
	from := eraseT
	got, err := l.EraseBlobKeys(context.Background(), eraseS, &from)
	require.NoError(t, err)
	assert.Equal(t, []string{"k1"}, got)
	all, err := l.EraseBlobKeys(context.Background(), eraseS, nil)
	require.NoError(t, err)
	assert.Equal(t, []string{"k1", "k2"}, all)
}

// TestEraseRows_OnlyCollectedKeys: a keyed row that commits between the key
// read and the DELETE keeps its row (so its blob is still referenced and found
// by the next pass) instead of losing the row and orphaning the blob.
func TestEraseRows_OnlyCollectedKeys(t *testing.T) {
	t.Parallel()
	for name, inline := range map[string]bool{"file-backed": false, "inlined": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			l, _ := openTestLake(t)
			ctx := context.Background()
			from := eraseT
			pad := func(prefix string) []cloudevent.StoredEvent {
				if inline {
					return nil
				}
				var evs []cloudevent.StoredEvent
				for i := range 300 {
					evs = append(evs, testEvent(fmt.Sprintf("%s%d", prefix, i), "dimo.status", "did:dimo:pad", eraseT))
				}
				return evs
			}
			writeErase(t, l, append(pad("pa"),
				keyed(testEvent("k1a", "dimo.status", eraseS, eraseT.Add(time.Hour)), "k1"),
				keyed(testEvent("k1b", "dimo.status", eraseS, eraseT.Add(2*time.Hour)), "k1"),
				testEvent("plain", "dimo.status", eraseS, eraseT.Add(time.Hour)),
				keyed(testEvent("before", "dimo.status", eraseS, eraseT.Add(-time.Hour)), "k0"),
				keyed(testEvent("other", "dimo.status", eraseR, eraseT.Add(time.Hour)), "kr"),
			)...)

			keys, err := l.EraseBlobKeys(ctx, eraseS, &from)
			require.NoError(t, err)
			require.Equal(t, []string{"k1"}, keys)
			// The sink commits a new keyed row after the key read.
			writeErase(t, l, append(pad("pb"),
				keyed(testEvent("late", "dimo.status", eraseS, eraseT.Add(3*time.Hour)), "k9"))...)

			n, err := l.DeleteSubjectRows(ctx, eraseS, &from, keys)
			require.NoError(t, err)
			assert.EqualValues(t, 3, n, "the two k1 rows and the keyless row")
			assert.Equal(t, []string{"before", "late"}, subjectIDs(t, l, eraseS), "the uncollected k9 row survives")
			assert.Equal(t, []string{"other"}, subjectIDs(t, l, eraseR))
			left, err := l.CountSubjectRows(ctx, eraseS, &from)
			require.NoError(t, err)
			assert.EqualValues(t, 1, left, "the recount sees it, so the pass is not done")

			keys, err = l.EraseBlobKeys(ctx, eraseS, &from)
			require.NoError(t, err)
			require.Equal(t, []string{"k9"}, keys, "the next pass collects its key")
			n, err = l.DeleteSubjectRows(ctx, eraseS, &from, keys)
			require.NoError(t, err)
			assert.EqualValues(t, 1, n)
			assert.Equal(t, []string{"before"}, subjectIDs(t, l, eraseS))
			left, err = l.CountSubjectRows(ctx, eraseS, &from)
			require.NoError(t, err)
			assert.Zero(t, left)
		})
	}
}

func TestEraseRows_RecountsBeforeDone(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	from := eraseT

	t.Run("file-backed", func(t *testing.T) {
		t.Parallel()
		l, _ := openTestLake(t)
		seedErase(t, l)
		n, err := l.CountSubjectRows(ctx, eraseS, &from)
		require.NoError(t, err)
		assert.EqualValues(t, 2, n)
		_, err = l.DeleteSubjectRows(ctx, eraseS, &from, nil)
		require.NoError(t, err)
		n, err = l.CountSubjectRows(ctx, eraseS, &from)
		require.NoError(t, err)
		assert.Zero(t, n)
	})
	t.Run("inlined", func(t *testing.T) {
		t.Parallel()
		l, dataPath := openTestLake(t)
		writeErase(t, l, testEvent("i1", "dimo.status", eraseS, eraseT.Add(time.Hour)))
		assert.Zero(t, countParquetFiles(t, dataPath), "tiny bundle must inline")
		n, err := l.CountSubjectRows(ctx, eraseS, &from)
		require.NoError(t, err)
		assert.EqualValues(t, 1, n)
		_, err = l.DeleteSubjectRows(ctx, eraseS, &from, nil)
		require.NoError(t, err)
		n, err = l.CountSubjectRows(ctx, eraseS, &from)
		require.NoError(t, err)
		assert.Zero(t, n)
	})
}

// seedMoreSubjectRows adds enough subject rows that a delete lands as a delete
// file instead of being inlined into the catalog.
func seedMoreSubjectRows(t *testing.T, l *Lake) {
	t.Helper()
	var more []cloudevent.StoredEvent
	for i := range 60 {
		more = append(more, testEvent(fmt.Sprintf("more%d", i), "dimo.status", eraseS, eraseT.Add(time.Hour)))
	}
	for i := range 300 {
		more = append(more, testEvent(fmt.Sprintf("pad2-%d", i), "dimo.status", "did:dimo:pad", eraseT))
	}
	writeErase(t, l, more...)
}

func deleteFiles(t *testing.T, l *Lake) int {
	t.Helper()
	var n int
	require.NoError(t, l.DB().QueryRowContext(context.Background(),
		`SELECT count(*) FROM ducklake_list_files('lake','raw_events') WHERE delete_file IS NOT NULL`).Scan(&n))
	return n
}

func TestRewriteTables_ReclaimsDeletes(t *testing.T) {
	t.Parallel()
	l, _ := openTestLake(t)
	ctx := context.Background()
	seedErase(t, l)
	seedMoreSubjectRows(t, l)
	from := eraseT
	_, err := l.DeleteSubjectRows(ctx, eraseS, &from, nil)
	require.NoError(t, err)
	require.Positive(t, deleteFiles(t, l), "delete must leave a merge-on-read delete file")

	replaced, err := l.RewriteTables(ctx, []string{"nope", "raw_events"})
	require.NoError(t, err)
	assert.NotEmpty(t, replaced)
	assert.Zero(t, deleteFiles(t, l))
	assert.Equal(t, []string{"s-1"}, subjectIDs(t, l, eraseS))
}

func TestFilesReleased(t *testing.T) {
	t.Parallel()
	l, _ := openTestLake(t)
	ctx := context.Background()

	// Pin the scheduled-files catalog column.
	var col string
	require.NoError(t, l.DB().QueryRowContext(ctx,
		`SELECT column_name FROM (DESCRIBE SELECT * FROM __ducklake_metadata_lake.ducklake_files_scheduled_for_deletion)
		 WHERE column_name = 'path'`).Scan(&col))

	released, err := l.FilesReleased(ctx, nil)
	require.NoError(t, err)
	assert.True(t, released, "no paths: nothing to wait for")

	seedErase(t, l)
	seedMoreSubjectRows(t, l)
	from := eraseT
	_, err = l.DeleteSubjectRows(ctx, eraseS, &from, nil)
	require.NoError(t, err)
	replaced, err := l.RewriteTables(ctx, []string{"raw_events"})
	require.NoError(t, err)
	require.NotEmpty(t, replaced)
	for _, p := range replaced {
		_, err := os.Stat(p)
		require.NoError(t, err, "pre-rewrite file still on disk right after the rewrite")
	}

	assert.Positive(t, subjectRowsInParquet(t, l, eraseS, replaced), "replaced holds the erased rows")
	released, err = l.FilesReleased(ctx, replaced)
	require.NoError(t, err)
	assert.False(t, released, "rewrite alone releases nothing")

	// Expire without cleanup: files are scheduled, not deleted.
	m := NewMaintainer(l, MaintConfig{SnapshotKeep: time.Nanosecond, FileCleanupGrace: time.Hour}, zerolog.Nop())
	require.NoError(t, m.Cycle(ctx))
	released, err = l.FilesReleased(ctx, replaced)
	require.NoError(t, err)
	assert.False(t, released, "expired but not yet cleaned up")

	m = NewMaintainer(l, MaintConfig{SnapshotKeep: time.Nanosecond, FileCleanupGrace: -time.Second}, zerolog.Nop())
	require.NoError(t, m.Cycle(ctx))
	released, err = l.FilesReleased(ctx, replaced)
	require.NoError(t, err)
	assert.True(t, released)
	for _, p := range replaced {
		_, err := os.Stat(p)
		assert.True(t, os.IsNotExist(err), "erased bytes still on disk: %s", p)
	}
}

// subjectRowsInParquet counts the subject's rows across the given parquet
// files, skipping delete files (a different schema).
func subjectRowsInParquet(t *testing.T, l *Lake, subject string, files []string) int {
	t.Helper()
	total := 0
	for _, f := range files {
		if strings.HasSuffix(f, "-delete.parquet") {
			continue
		}
		if _, err := os.Stat(f); err != nil {
			continue
		}
		var n int
		require.NoError(t, l.DB().QueryRowContext(context.Background(), fmt.Sprintf(
			`SELECT count(*) FROM read_parquet(%s) WHERE subject = ?`, sqlString(f)), subject).Scan(&n))
		total += n
	}
	return total
}

func allParquet(t *testing.T, root string) []string {
	t.Helper()
	var out []string
	require.NoError(t, filepath.WalkDir(root, func(p string, d os.DirEntry, err error) error {
		if err == nil && !d.IsDir() && strings.HasSuffix(p, ".parquet") {
			out = append(out, p)
		}
		return nil
	}))
	return out
}

func TestFilesReleased_WholeFileDrop(t *testing.T) {
	t.Parallel()
	l, dataPath := openTestLake(t)
	ctx := context.Background()
	// The subject's rows live in a file of their own: the DELETE drops the whole
	// file (ends it) and writes no delete file, so before/after never sees it.
	var own []cloudevent.StoredEvent
	for i := range 300 {
		own = append(own, testEvent(fmt.Sprintf("own%d", i), "dimo.status", eraseS, eraseT.Add(time.Hour)))
	}
	writeErase(t, l, own...)
	var other []cloudevent.StoredEvent
	for i := range 300 {
		other = append(other, testEvent(fmt.Sprintf("oth%d", i), "dimo.status", eraseR, eraseT))
	}
	writeErase(t, l, other...)
	require.Equal(t, 300, subjectRowsInParquet(t, l, eraseS, allParquet(t, dataPath)))

	from := eraseT
	n, err := l.DeleteSubjectRows(ctx, eraseS, &from, nil)
	require.NoError(t, err)
	require.EqualValues(t, 300, n)
	replaced, err := l.RewriteTables(ctx, []string{"raw_events"})
	require.NoError(t, err)
	require.NotEmpty(t, replaced)
	assert.Equal(t, 300, subjectRowsInParquet(t, l, eraseS, replaced), "replaced holds the erased rows")

	released, err := l.FilesReleased(ctx, replaced)
	require.NoError(t, err)
	assert.False(t, released)
	m := NewMaintainer(l, MaintConfig{SnapshotKeep: time.Nanosecond, FileCleanupGrace: time.Hour}, zerolog.Nop())
	require.NoError(t, m.Cycle(ctx))
	released, err = l.FilesReleased(ctx, replaced)
	require.NoError(t, err)
	assert.False(t, released, "expired, not cleaned up")

	m = NewMaintainer(l, MaintConfig{SnapshotKeep: time.Nanosecond, FileCleanupGrace: -time.Second}, zerolog.Nop())
	require.NoError(t, m.Cycle(ctx))
	released, err = l.FilesReleased(ctx, replaced)
	require.NoError(t, err)
	assert.True(t, released)
	assert.Zero(t, subjectRowsInParquet(t, l, eraseS, allParquet(t, dataPath)))
}

func TestDeletedInlinedRows(t *testing.T) {
	t.Parallel()
	l, dataPath := openTestLake(t)
	ctx := context.Background()
	writeErase(t, l,
		testEvent("i1", "dimo.status", eraseS, eraseT.Add(time.Hour)),
		testEvent("i2", "dimo.status", eraseR, eraseT.Add(time.Hour)),
		testEvent("i3", "dimo.status", eraseR, eraseT),
	)
	require.Zero(t, countParquetFiles(t, dataPath), "tiny bundle must inline")

	n, err := l.DeletedInlinedRows(ctx, eraseS)
	require.NoError(t, err)
	assert.Zero(t, n, "nothing deleted yet")

	from := eraseT
	_, err = l.DeleteSubjectRows(ctx, eraseS, &from, nil)
	require.NoError(t, err)
	n, err = l.DeletedInlinedRows(ctx, eraseS)
	require.NoError(t, err)
	assert.Positive(t, n, "deleted inlined row stays in the catalog")
	n, err = l.DeletedInlinedRows(ctx, eraseR)
	require.NoError(t, err)
	assert.Zero(t, n, "other subject's rows are not counted")

	replaced, err := l.RewriteTables(ctx, EraseTables)
	require.NoError(t, err)
	require.NotEmpty(t, replaced, "the flush's file must be tracked")
	assert.Equal(t, 1, subjectRowsInParquet(t, l, eraseS, replaced), "flushed deleted row is in a replaced file")

	m := NewMaintainer(l, MaintConfig{SnapshotKeep: time.Nanosecond, FileCleanupGrace: -time.Second}, zerolog.Nop())
	require.NoError(t, m.Cycle(ctx))
	n, err = l.DeletedInlinedRows(ctx, eraseS)
	require.NoError(t, err)
	assert.Zero(t, n)
	released, err := l.FilesReleased(ctx, replaced)
	require.NoError(t, err)
	assert.True(t, released)
	assert.Zero(t, subjectRowsInParquet(t, l, eraseS, allParquet(t, dataPath)), "no parquet file holds the erased row")
}

func TestCatalogFilePath_NoMangling(t *testing.T) {
	t.Parallel()
	got := catalogFilePath("s3://bucket/lake/", "main/", true, "raw_events/", true, "type=x/f.parquet", true)
	assert.Equal(t, "s3://bucket/lake/main/raw_events/type=x/f.parquet", got)
	got = catalogFilePath("/data/", "main/", true, "raw_events/", true, "f-delete.parquet", true)
	assert.Equal(t, "/data/main/raw_events/f-delete.parquet", got)
	assert.Equal(t, "s3://other/abs.parquet", catalogFilePath("s3://b/", "main/", true, "t/", true, "s3://other/abs.parquet", false))
	assert.Equal(t, "f.parquet", pathBase("s3://bucket/a/b/f.parquet"))
}

func TestFilesReleased_LargePathList(t *testing.T) {
	t.Parallel()
	l, _ := openTestLake(t)
	ctx := context.Background()
	seedErase(t, l)
	seedMoreSubjectRows(t, l)
	from := eraseT
	_, err := l.DeleteSubjectRows(ctx, eraseS, &from, nil)
	require.NoError(t, err)
	replaced, err := l.RewriteTables(ctx, []string{"raw_events"})
	require.NoError(t, err)
	require.NotEmpty(t, replaced)
	seen := map[string]bool{}
	for _, p := range replaced {
		assert.False(t, seen[p], "duplicate path %s", p)
		seen[p] = true
	}

	synthetic := make([]string, 0, 2000)
	for i := range 2000 {
		synthetic = append(synthetic, fmt.Sprintf("s3://b/main/raw_events/ducklake-fake-%d.parquet", i))
	}
	released, err := l.FilesReleased(ctx, synthetic)
	require.NoError(t, err)
	assert.True(t, released, "unknown paths are released")
	released, err = l.FilesReleased(ctx, append(synthetic, replaced...))
	require.NoError(t, err)
	assert.False(t, released, "a real, still-referenced path among thousands is found")

	m := NewMaintainer(l, MaintConfig{SnapshotKeep: time.Nanosecond, FileCleanupGrace: -time.Second}, zerolog.Nop())
	require.NoError(t, m.Cycle(ctx))
	released, err = l.FilesReleased(ctx, append(synthetic, replaced...))
	require.NoError(t, err)
	assert.True(t, released)
}

// TestRewriteTables_TracksScheduledFiles: a file the DELETE ended whole and
// snapshot expiry already scheduled for deletion is gone from the file tables
// but still on disk. RewriteTables must report it, so FilesReleased waits for
// cleanup.
func TestRewriteTables_TracksScheduledFiles(t *testing.T) {
	t.Parallel()
	l, dataPath := openTestLake(t)
	ctx := context.Background()
	var own []cloudevent.StoredEvent
	for i := range 300 {
		own = append(own, testEvent(fmt.Sprintf("own%d", i), "dimo.status", eraseS, eraseT.Add(time.Hour)))
	}
	writeErase(t, l, own...)
	from := eraseT
	n, err := l.DeleteSubjectRows(ctx, eraseS, &from, nil)
	require.NoError(t, err)
	require.EqualValues(t, 300, n)
	m := NewMaintainer(l, MaintConfig{SnapshotKeep: time.Nanosecond, FileCleanupGrace: time.Hour}, zerolog.Nop())
	require.NoError(t, m.Cycle(ctx))
	require.Equal(t, 300, subjectRowsInParquet(t, l, eraseS, allParquet(t, dataPath)), "scheduled file still on disk")

	replaced, err := l.RewriteTables(ctx, EraseTables)
	require.NoError(t, err)
	assert.Equal(t, 300, subjectRowsInParquet(t, l, eraseS, replaced), "replaced holds the scheduled file, as an absolute path")
	released, err := l.FilesReleased(ctx, replaced)
	require.NoError(t, err)
	assert.False(t, released, "scheduled but not cleaned up")

	m = NewMaintainer(l, MaintConfig{SnapshotKeep: time.Nanosecond, FileCleanupGrace: -time.Second}, zerolog.Nop())
	require.NoError(t, m.Cycle(ctx))
	released, err = l.FilesReleased(ctx, replaced)
	require.NoError(t, err)
	assert.True(t, released)
	assert.Zero(t, subjectRowsInParquet(t, l, eraseS, allParquet(t, dataPath)))
}
