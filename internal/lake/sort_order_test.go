package lake

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/DIMO-Network/cloudevent"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/require"
)

// writeInterleavedBundles writes `bundles` bundles of n events through the real
// Writer, mirroring ingest: time-ordered with subjects interleaved, spanning
// several (type, day) partitions per write.
func writeInterleavedBundles(t *testing.T, ctx context.Context, l *Lake, bundles, n int) {
	t.Helper()
	base := time.Date(2026, 6, 8, 0, 0, 0, 0, time.UTC)
	for b := range bundles {
		bundle := make([]cloudevent.StoredEvent, 0, n)
		for i := range n {
			j := b*n + i
			ceType := "dimo.status"
			if j%2 == 1 {
				ceType = "dimo.event"
			}
			bundle = append(bundle, testEvent(fmt.Sprintf("e%06d", j), ceType,
				fmt.Sprintf("did:erc721:137:0xVeh:%04d", (j*7919)%500),
				base.Add(time.Duration(j)*2*time.Second)))
		}
		w, err := l.NewWriter(ctx, RawTable)
		require.NoError(t, err)
		require.NoError(t, w.WriteBundle(ctx, bundle))
		require.NoError(t, w.Close())
	}
}

// rawEventFileInversions returns, per live raw_events data file, the number of
// adjacent row pairs out of (subject, "time") order.
func rawEventFileInversions(t *testing.T, ctx context.Context, l *Lake, dataDir string) map[string]int {
	t.Helper()
	rows, err := l.DB().QueryContext(ctx, `SELECT data_file FROM ducklake_list_files('lake', 'raw_events')`)
	require.NoError(t, err)
	defer rows.Close() //nolint:errcheck
	var files []string
	for rows.Next() {
		var f string
		require.NoError(t, rows.Scan(&f))
		if !filepath.IsAbs(f) {
			f = filepath.Join(dataDir, f)
		}
		files = append(files, f)
	}
	require.NoError(t, rows.Err())
	out := make(map[string]int, len(files))
	for _, f := range files {
		var inversions int
		require.NoError(t, l.DB().QueryRowContext(ctx, fmt.Sprintf(`
			SELECT count(*) FROM (
				SELECT subject, "time",
					lag(subject) OVER (ORDER BY file_row_number) AS ps,
					lag("time") OVER (ORDER BY file_row_number) AS pt
				FROM read_parquet(%s, file_row_number = true))
			WHERE subject < ps OR (subject = ps AND "time" < pt)`, sqlString(f))).Scan(&inversions))
		out[filepath.Base(f)] = inversions
	}
	return out
}

func openSortTestLake(t *testing.T, ctx context.Context) (*Lake, string) {
	t.Helper()
	dir := t.TempDir()
	l, err := Open(ctx, Config{
		CatalogDSN:   filepath.Join(dir, "meta.ducklake"),
		DataPath:     filepath.Join(dir, "data"),
		RowGroupSize: 16384,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = l.Close() })
	return l, filepath.Join(dir, "data")
}

// TestWriter_FilesSortedBySubject pins the physical layout dq's per-vehicle reads
// depend on at insert time: every freshly written raw_events file in (subject,
// "time") order, so each row group covers a narrow subject range.
//
// DuckDB 2.0.x (DuckLake 1.1) loses the order on inserts into a table that is
// both PARTITIONED BY and SORTED BY (duckdb/ducklake#1894; 1.5.4 wrote these
// sorted). Pre-sorting the bundle in Go does not help: the partitioned writer
// interleaves rows itself. Until upstream fixes it, the steady-state guarantee
// is TestMaintain_RestoresSubjectOrder: one maintenance cycle (merge_adjacent_files)
// rewrites the files sorted. Remove the Skip once #1894 ships.
func TestWriter_FilesSortedBySubject(t *testing.T) {
	t.Skip("duckdb/ducklake#1894: partitioned+sorted inserts write unsorted files on DuckDB 2.0.x; covered after maintenance by TestMaintain_RestoresSubjectOrder")
	t.Parallel()
	ctx := context.Background()
	l, dataDir := openSortTestLake(t, ctx)
	writeInterleavedBundles(t, ctx, l, 1, 80000)
	inv := rawEventFileInversions(t, ctx, l, dataDir)
	require.GreaterOrEqual(t, len(inv), 4, "the bundle spans 2 types x 2 days")
	for f, n := range inv {
		require.Zerof(t, n, "%s is not in (subject, time) order", f)
	}
}

// TestMaintain_RestoresSubjectOrder pins the steady state: after one maintenance
// cycle every live raw_events file is in (subject, "time") order, whatever order
// the inserts left them in. This bounds the duckdb/ducklake#1894 regression to
// one LAKE_MAINTENANCE_INTERVAL of fresh data.
func TestMaintain_RestoresSubjectOrder(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	l, dataDir := openSortTestLake(t, ctx)
	writeInterleavedBundles(t, ctx, l, 4, 20000)

	m := NewMaintainer(l, MaintConfig{FileCleanupGrace: -1}, zerolog.Nop())
	require.NoError(t, m.Cycle(ctx))

	inv := rawEventFileInversions(t, ctx, l, dataDir)
	require.GreaterOrEqual(t, len(inv), 4, "4 bundles over 2 types x 2 days compact to one file per partition")
	for f, n := range inv {
		require.Zerof(t, n, "%s is not in (subject, time) order after maintenance", f)
	}
}
