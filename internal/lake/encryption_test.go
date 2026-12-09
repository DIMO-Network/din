package lake

import (
	"context"
	"database/sql"
	"errors"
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

// writeEncBundle opens a lake (encrypted or not), writes one single-day,
// single-type bundle (one parquet file), and returns that file's path plus the
// still-open lake so the caller can query it. The lake closes on test cleanup.
func writeEncBundle(t *testing.T, encrypted bool) (file string, l *Lake) {
	t.Helper()
	ctx := context.Background()
	dir := t.TempDir()
	dataPath := filepath.Join(dir, "data")
	l, err := Open(ctx, Config{
		CatalogDSN: filepath.Join(dir, "meta.ducklake"),
		DataPath:   dataPath,
		Encrypted:  encrypted,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = l.Close() })

	w, err := l.NewWriter(ctx, RawTable)
	require.NoError(t, err)
	base := time.Date(2026, 6, 8, 0, 0, 0, 0, time.UTC)
	var bundle []cloudevent.StoredEvent
	for i := range 3000 {
		bundle = append(bundle, testEvent(
			fmt.Sprintf("evt-%05d", i), "dimo.status",
			fmt.Sprintf("did:erc721:137:0xVeh:%d", i%64),
			base.Add(time.Duration(i)*time.Second)))
	}
	require.NoError(t, w.WriteBundle(ctx, bundle))
	require.NoError(t, w.Close())

	require.NoError(t, filepath.WalkDir(dataPath, func(p string, d os.DirEntry, err error) error {
		if err == nil && !d.IsDir() && strings.HasSuffix(p, ".parquet") {
			file = p
		}
		return nil
	}))
	require.NotEmpty(t, file, "expected a parquet file on disk")
	return file, l
}

// TestOpen_EncryptionMismatchFailsFast pins S9: encryption is fixed at catalog
// creation (a one-way door), and cfg.Encrypted only shapes the ATTACH — it does
// NOT convert an existing catalog. Reopening with the wrong flag must fail fast in
// BOTH directions rather than silently writing plaintext into a catalog the
// operator believes is encrypted (or attaching an encrypted catalog without the
// flag). The dangerous direction — encrypted catalog + Encrypted=false — proceeds
// silently at ATTACH, so assertEncryptionState is what catches it.
func TestOpen_EncryptionMismatchFailsFast(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	newCatalog := func(t *testing.T, encrypted bool) Config {
		t.Helper()
		dir := t.TempDir()
		cfg := Config{
			CatalogDSN: filepath.Join(dir, "meta.ducklake"),
			DataPath:   filepath.Join(dir, "data"),
			Encrypted:  encrypted,
		}
		l, err := Open(ctx, cfg)
		require.NoError(t, err)
		require.NoError(t, l.Close())
		return cfg
	}

	t.Run("encrypted catalog reopened plaintext errors", func(t *testing.T) {
		t.Parallel()
		cfg := newCatalog(t, true)
		cfg.Encrypted = false
		_, err := Open(ctx, cfg)
		require.Error(t, err, "attaching an encrypted catalog without ENCRYPTED must fail fast")
		assert.Contains(t, err.Error(), "encryption mismatch")
	})

	t.Run("plaintext catalog reopened encrypted errors", func(t *testing.T) {
		t.Parallel()
		cfg := newCatalog(t, false)
		cfg.Encrypted = true
		_, err := Open(ctx, cfg)
		require.Error(t, err, "attaching a plaintext catalog with ENCRYPTED must fail")
	})
}

// TestWriter_Encrypted proves Config.Encrypted reaches DuckLake's ATTACH and
// gives real at-rest protection: reads through the catalog stay transparent,
// but the raw data file on disk is unreadable as plain parquet (the per-file
// key lives only in the catalog). The non-encrypted control rules out a false
// positive where read_parquet would have failed for an unrelated reason.
func TestWriter_Encrypted(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	encFile, encLake := writeEncBundle(t, true)

	// Transparent read through the catalog: DuckLake fetches the key and decrypts.
	var n int
	require.NoError(t, encLake.DB().QueryRowContext(ctx,
		"SELECT count(*) FROM lake.raw_events").Scan(&n))
	assert.Equal(t, 3000, n, "encrypted lake must read back through the catalog")

	// The catalog actually persisted a per-file key — guards against a future
	// DuckLake change making ENCRYPTED a silent no-op while the raw read still
	// happens to fail for some other reason.
	var keyed int
	require.NoError(t, encLake.DB().QueryRowContext(ctx,
		"SELECT count(*) FROM __ducklake_metadata_lake.ducklake_data_file WHERE encryption_key IS NOT NULL AND encryption_key != ''").Scan(&keyed))
	assert.Positive(t, keyed, "catalog must store a per-file encryption key")

	// At-rest proof: reading the file directly (no catalog, no key) must fail,
	// and fail *because it is encrypted*, not for some unrelated reason.
	var dummy int
	err := encLake.DB().QueryRowContext(ctx, fmt.Sprintf(
		"SELECT count(*) FROM read_parquet(%s)", sqlString(encFile))).Scan(&dummy)
	require.Error(t, err, "an encrypted data file must not be readable as plain parquet")
	assert.Contains(t, strings.ToLower(err.Error()), "encrypt",
		"raw read must fail specifically because the file is encrypted")

	// Control: a non-encrypted lake's file IS directly readable, so the error
	// above is the encryption, not some unrelated read failure.
	plainFile, plainLake := writeEncBundle(t, false)
	require.NoError(t, plainLake.DB().QueryRowContext(ctx, fmt.Sprintf(
		"SELECT count(*) FROM read_parquet(%s)", sqlString(plainFile))).Scan(&dummy),
		"a non-encrypted data file must be directly readable")
	assert.Equal(t, 3000, dummy)
}

// TestMaintainer_EncryptedFlushThenMerge pins the DuckDB 1.5.x encrypted-catalog
// compaction fix. On an ENCRYPTED catalog, 1.5.x writes INSERTs to flat paths
// (DuckLake's default keeps partition values out of object keys when encrypting)
// but ducklake_flush_inlined_data always writes hive paths. A partition holding
// both then fails ducklake_merge_adjacent_files with "INTERNAL Error:
// DuckLakeCompactor: Files have different hive partition path" every cycle.
// The sequence here is din's own: a tiny bundle inlines, a maintenance cycle
// flushes it to a file, bigger bundles land in the same (type, day) partition,
// and the next cycle must merge them. Every data file must stay encrypted.
func TestMaintainer_EncryptedFlushThenMerge(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dir := t.TempDir()
	dataPath := filepath.Join(dir, "data")
	l, err := Open(ctx, Config{
		CatalogDSN: filepath.Join(dir, "meta.ducklake"),
		DataPath:   dataPath,
		Encrypted:  true,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = l.Close() })

	m := NewMaintainer(l, MaintConfig{SnapshotKeep: 72 * time.Hour}, zerolog.Nop())
	w, err := l.NewWriter(ctx, RawTable)
	require.NoError(t, err)
	defer w.Close() //nolint:errcheck

	day := time.Date(2026, 6, 8, 0, 0, 0, 0, time.UTC)
	bundle := func(prefix string, n int, start time.Time) []cloudevent.StoredEvent {
		events := make([]cloudevent.StoredEvent, 0, n)
		for i := range n {
			events = append(events, testEvent(fmt.Sprintf("%s-%05d", prefix, i), "dimo.status",
				fmt.Sprintf("did:erc721:137:0xVeh:%d", i%16), start.Add(time.Duration(i)*time.Second)))
		}
		return events
	}
	liveFiles := func() int {
		var n int
		require.NoError(t, l.DB().QueryRowContext(ctx,
			"SELECT count(*) FROM __ducklake_metadata_lake.ducklake_data_file WHERE end_snapshot IS NULL").Scan(&n))
		return n
	}

	// The flush path: a tiny bundle inlines, and the first cycle writes it out.
	require.NoError(t, w.WriteBundle(ctx, bundle("tiny", 3, day)))
	require.Zero(t, countParquetFiles(t, dataPath), "the tiny bundle must inline, or the flush path is not exercised")
	require.NoError(t, m.Cycle(ctx))
	require.Equal(t, 1, liveFiles(), "the first cycle must flush the inlined rows to one file")

	// The insert path: two file-backed bundles in the same (type, day) partition.
	require.NoError(t, w.WriteBundle(ctx, bundle("a", 3000, day.Add(time.Hour))))
	require.NoError(t, w.WriteBundle(ctx, bundle("b", 3000, day.Add(2*time.Hour))))
	before := liveFiles()
	require.Equal(t, 3, before)

	require.NoError(t, m.Cycle(ctx), "flushed and inserted files in one partition must merge")
	assert.Less(t, liveFiles(), before, "the merge must have compacted the partition")

	var rows int
	require.NoError(t, l.DB().QueryRowContext(ctx, "SELECT count(*) FROM lake.raw_events").Scan(&rows))
	assert.Equal(t, 6003, rows)

	var plaintext int
	require.NoError(t, l.DB().QueryRowContext(ctx,
		`SELECT count(*) FROM __ducklake_metadata_lake.ducklake_data_file
		 WHERE end_snapshot IS NULL AND (encryption_key IS NULL OR encryption_key = '')`).Scan(&plaintext))
	assert.Zero(t, plaintext, "every live data file must keep a per-file key")

	// At rest, no file on disk (merged output or superseded input still inside the
	// cleanup grace) is readable as plain parquet.
	var files []string
	require.NoError(t, filepath.WalkDir(dataPath, func(p string, d os.DirEntry, err error) error {
		if err == nil && !d.IsDir() && strings.HasSuffix(p, ".parquet") {
			files = append(files, p)
		}
		return nil
	}))
	require.NotEmpty(t, files)
	for _, f := range files {
		var dummy int
		err := l.DB().QueryRowContext(ctx, fmt.Sprintf(
			"SELECT count(*) FROM read_parquet(%s)", sqlString(f))).Scan(&dummy)
		require.Error(t, err, "%s must not be readable without its key", f)
		assert.Contains(t, strings.ToLower(err.Error()), "encrypt")
	}
}

// TestOpen_HiveFilePatternOnlyWhenEncrypted pins where the fix applies: an
// encrypted catalog gets hive_file_pattern=true catalog-global, so every writer
// (din's 1.5.x and dq's 2.0.x alike) and every table use the hive layout the
// 1.5.x flush already uses. An unencrypted catalog, prod's setting, gets no new
// option. Re-asserting it on reboot must mint no snapshot.
func TestOpen_HiveFilePatternOnlyWhenEncrypted(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	hiveOption := func(t *testing.T, l *Lake) (value, scope string, found bool) {
		t.Helper()
		err := l.DB().QueryRowContext(ctx,
			"SELECT value, scope FROM ducklake_options('lake') WHERE option_name = 'hive_file_pattern'").Scan(&value, &scope)
		if errors.Is(err, sql.ErrNoRows) {
			return "", "", false
		}
		require.NoError(t, err)
		return value, scope, true
	}
	snapshots := func(t *testing.T, l *Lake) int {
		t.Helper()
		var n int
		require.NoError(t, l.DB().QueryRowContext(ctx, "SELECT count(*) FROM lake.snapshots()").Scan(&n))
		return n
	}

	t.Run("encrypted", func(t *testing.T) {
		t.Parallel()
		dir := t.TempDir()
		cfg := Config{CatalogDSN: filepath.Join(dir, "meta.ducklake"), DataPath: filepath.Join(dir, "data"), Encrypted: true}
		l, err := Open(ctx, cfg)
		require.NoError(t, err)
		value, scope, found := hiveOption(t, l)
		require.True(t, found, "an encrypted catalog must pin hive_file_pattern")
		assert.Equal(t, "true", value)
		assert.Equal(t, "GLOBAL", scope, "catalog-global, so dq's tables get it too")
		before := snapshots(t, l)
		require.NoError(t, l.Close())

		l2, err := Open(ctx, cfg)
		require.NoError(t, err)
		defer l2.Close() //nolint:errcheck
		assert.Equal(t, before, snapshots(t, l2), "re-asserting the option must not mint a snapshot")
	})

	t.Run("unencrypted", func(t *testing.T) {
		t.Parallel()
		l, _ := openTestLake(t)
		_, _, found := hiveOption(t, l)
		assert.False(t, found, "an unencrypted catalog must not get the option")
	})
}
