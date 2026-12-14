package lake

import (
	"context"
	"database/sql"
	"fmt"
	"sort"
	"strings"
	"time"
)

// EraseTables are the lake tables a subject erasure touches; the rewrite pass
// runs over each so the deleted rows' bytes leave the data files.
var EraseTables = []string{"raw_events", "signals", "events", "signals_latest", "events_latest", "raw_types_latest"}

// maxDeleteRounds bounds the repeat-until-zero delete loop.
const maxDeleteRounds = 10

// fromArg is the bound for the `(? IS NULL OR "time" >= ?)` guard: nil means
// the subject's whole history.
func fromArg(from *time.Time) any {
	if from == nil {
		return nil
	}
	return from.UTC()
}

// EraseBlobKeys returns the distinct non-empty blob keys of the subject's raw
// rows at or after from (nil: all rows).
func (l *Lake) EraseBlobKeys(ctx context.Context, subject string, from *time.Time) ([]string, error) {
	f := fromArg(from)
	rows, err := l.db.QueryContext(ctx,
		`SELECT DISTINCT data_index_key FROM lake.raw_events
		 WHERE subject = ? AND (? IS NULL OR "time" >= ?)
		   AND data_index_key IS NOT NULL AND data_index_key <> ''
		 ORDER BY data_index_key`, subject, f, f)
	if err != nil {
		return nil, fmt.Errorf("erase blob keys: %w", err)
	}
	defer rows.Close() //nolint:errcheck
	var keys []string
	for rows.Next() {
		var k string
		if err := rows.Scan(&k); err != nil {
			return nil, err
		}
		keys = append(keys, k)
	}
	return keys, rows.Err()
}

// DeleteSubjectRows deletes the subject's raw rows at or after from (nil: all)
// whose blob key is empty or among keys, and returns the total removed. keys
// must be the blob keys the caller just read (EraseBlobKeys) and deleted: a row
// that committed after that read carries a key nobody deleted, so it survives
// for the next pass instead of orphaning its blob. The caller's recount then
// fails until a later pass collects the key (late, never early).
//
// It repeats until a round removes nothing (at most maxDeleteRounds): a DELETE
// racing compaction can remove nothing while rows remain, so the caller must
// still recount before declaring done.
func (l *Lake) DeleteSubjectRows(ctx context.Context, subject string, from *time.Time, keys []string) (int64, error) {
	f := fromArg(from)
	q := `DELETE FROM lake.raw_events WHERE subject = ? AND (? IS NULL OR "time" >= ?)
		AND (data_index_key IS NULL OR data_index_key = '')`
	args := []any{subject, f, f}
	if len(keys) > 0 {
		q = `DELETE FROM lake.raw_events WHERE subject = ? AND (? IS NULL OR "time" >= ?)
		AND (data_index_key IS NULL OR data_index_key = '' OR list_contains(?::VARCHAR[], data_index_key))`
		args = append(args, keys)
	}
	var total int64
	for range maxDeleteRounds {
		var n int64
		err := retryCatalog(ctx, func() error {
			res, err := l.db.ExecContext(ctx, q, args...)
			if err != nil {
				return err
			}
			n, err = res.RowsAffected()
			return err
		})
		if err != nil {
			return total, fmt.Errorf("erase delete: %w", err)
		}
		total += n
		if n == 0 {
			break
		}
	}
	return total, nil
}

// CountSubjectRows counts the subject's raw rows at or after from (nil: all).
func (l *Lake) CountSubjectRows(ctx context.Context, subject string, from *time.Time) (int64, error) {
	f := fromArg(from)
	var n int64
	err := l.db.QueryRowContext(ctx,
		`SELECT count(*) FROM lake.raw_events WHERE subject = ? AND (? IS NULL OR "time" >= ?)`,
		subject, f, f).Scan(&n)
	return n, err
}

func (l *Lake) tableExists(ctx context.Context, table string) (bool, error) {
	var n int
	err := l.db.QueryRowContext(ctx,
		`SELECT count(*) FROM duckdb_tables() WHERE database_name = 'lake' AND table_name = ?`,
		table).Scan(&n)
	return n > 0, err
}

// activeFilePaths returns the absolute paths of the current data and delete
// files of the given tables, as DuckLake's list-files function reports them.
func (l *Lake) activeFilePaths(ctx context.Context, tables []string) (map[string]struct{}, error) {
	out := map[string]struct{}{}
	for _, t := range tables {
		if err := l.collectFilePaths(ctx, t, out); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func (l *Lake) collectFilePaths(ctx context.Context, table string, out map[string]struct{}) error {
	rows, err := l.db.QueryContext(ctx, fmt.Sprintf(
		"SELECT data_file, delete_file FROM ducklake_list_files('lake', %s)", sqlString(table)))
	if err != nil {
		return err
	}
	defer rows.Close() //nolint:errcheck
	for rows.Next() {
		var d, del sql.NullString
		if err := rows.Scan(&d, &del); err != nil {
			return err
		}
		if d.Valid {
			out[d.String] = struct{}{}
		}
		if del.Valid {
			out[del.String] = struct{}{}
		}
	}
	return rows.Err()
}

// RewriteTables rewrites every listed table that exists, with a zero delete
// threshold, so merge-on-read delete files are folded into fresh data files.
// It returns the (sorted, deduplicated) absolute paths of the data and delete
// files the rewrite replaced, plus every file already ended or scheduled for
// deletion: those can still hold erased bytes until FilesReleased says
// otherwise. A mixed-partition-path refusal is returned as ErrMixedPartitionPaths.
func (l *Lake) RewriteTables(ctx context.Context, tables []string) ([]string, error) {
	var existing []string
	for _, t := range tables {
		ok, err := l.tableExists(ctx, t)
		if err != nil {
			return nil, fmt.Errorf("erase rewrite %s: %w", t, err)
		}
		if ok {
			existing = append(existing, t)
		}
	}
	// Flush inlined rows first: otherwise the Maintainer's flush can later write
	// a deleted inlined row into a new parquet file, masked by a delete file.
	// Flushed here, that file lands in the before/after diff below.
	for _, t := range existing {
		q := fmt.Sprintf("CALL ducklake_flush_inlined_data('lake', table_name => %s)", sqlString(t))
		if err := retryCatalog(ctx, func() error { _, err := l.execCountTxn(ctx, q); return err }); err != nil {
			return nil, fmt.Errorf("erase flush %s: %w", t, err)
		}
	}
	before, err := l.activeFilePaths(ctx, existing)
	if err != nil {
		return nil, fmt.Errorf("erase list files: %w", err)
	}
	var rewriteErr error
	for _, t := range existing {
		q := fmt.Sprintf("CALL ducklake_rewrite_data_files('lake', %s, delete_threshold => 0)", sqlString(t))
		if err := retryCatalog(ctx, func() error { _, err := l.execCountTxn(ctx, q); return err }); err != nil {
			rewriteErr = fmt.Errorf("erase rewrite %s: %w", t, err)
			if isMixedPartitionPaths(err) {
				rewriteErr = ErrMixedPartitionPaths
			}
			break
		}
	}
	// Collected even after a partial failure, so a caller keeps the files of the
	// tables that did commit.
	after, err := l.activeFilePaths(ctx, existing)
	if err != nil {
		if rewriteErr != nil {
			return nil, rewriteErr
		}
		return nil, fmt.Errorf("erase list files: %w", err)
	}
	set := map[string]struct{}{}
	for p := range before {
		if _, ok := after[p]; !ok {
			set[p] = struct{}{}
		}
	}
	// Files already ended (a DELETE that dropped every row of a file, or another
	// rewrite/merge since) are inactive yet still hold the bytes until cleanup.
	// Including them errs toward late, never early.
	ended, err := l.endedFilePaths(ctx, existing)
	if err != nil {
		if rewriteErr != nil {
			return nil, rewriteErr
		}
		return nil, fmt.Errorf("erase list ended files: %w", err)
	}
	for _, p := range ended {
		set[p] = struct{}{}
	}
	// Files snapshot expiry already scheduled for deletion are gone from the
	// file tables but stay on disk until cleanup: e.g. a file the DELETE ended
	// whole, expired before dq finished. Queried after the ended files, so a
	// file expired between the two queries is still caught.
	scheduled, err := l.scheduledFilePaths(ctx)
	if err != nil {
		if rewriteErr != nil {
			return nil, rewriteErr
		}
		return nil, fmt.Errorf("erase list scheduled files: %w", err)
	}
	for _, p := range scheduled {
		set[p] = struct{}{}
	}
	replaced := make([]string, 0, len(set))
	for p := range set {
		replaced = append(replaced, p)
	}
	sort.Strings(replaced)
	return replaced, rewriteErr
}

// endedFilePaths returns the absolute paths of the tables' data and delete
// files whose end_snapshot is set (superseded but not yet cleaned up).
func (l *Lake) endedFilePaths(ctx context.Context, tables []string) ([]string, error) {
	dataPath, err := l.catalogDataPath(ctx)
	if err != nil {
		return nil, err
	}
	var out []string
	for _, f := range []struct{ tbl, col string }{{"ducklake_data_file", "data_file_id"}, {"ducklake_delete_file", "delete_file_id"}} {
		for _, t := range tables {
			rows, err := l.db.QueryContext(ctx, fmt.Sprintf(
				`SELECT s.path, s.path_is_relative, t.path, t.path_is_relative, f.path, f.path_is_relative
				 FROM __ducklake_metadata_lake.%s f
				 JOIN __ducklake_metadata_lake.ducklake_table t ON t.table_id = f.table_id
				 JOIN __ducklake_metadata_lake.ducklake_schema s ON s.schema_id = t.schema_id
				 WHERE t.table_name = ? AND t.end_snapshot IS NULL AND f.end_snapshot IS NOT NULL`, f.tbl), t)
			if err != nil {
				return nil, err
			}
			paths, err := scanEndedPaths(rows, dataPath)
			if err != nil {
				return nil, err
			}
			out = append(out, paths...)
		}
	}
	return out, nil
}

// scheduledFilePaths returns the absolute paths of the files in
// ducklake_files_scheduled_for_deletion (expired, not yet cleaned up). That
// table has no table id, so it returns every scheduled file, which can only
// make physical done later, never earlier: each is deleted at the next cleanup
// past the grace. Its relative paths are relative to data_path itself.
func (l *Lake) scheduledFilePaths(ctx context.Context) ([]string, error) {
	dataPath, err := l.catalogDataPath(ctx)
	if err != nil {
		return nil, err
	}
	rows, err := l.db.QueryContext(ctx,
		`SELECT path, path_is_relative FROM __ducklake_metadata_lake.ducklake_files_scheduled_for_deletion`)
	if err != nil {
		return nil, err
	}
	defer rows.Close() //nolint:errcheck
	var out []string
	for rows.Next() {
		var p string
		var rel bool
		if err := rows.Scan(&p, &rel); err != nil {
			return nil, err
		}
		out = append(out, catalogFilePath(dataPath, "", true, "", true, p, rel))
	}
	return out, rows.Err()
}

func (l *Lake) catalogDataPath(ctx context.Context) (string, error) {
	var dataPath string
	err := l.db.QueryRowContext(ctx,
		`SELECT value FROM __ducklake_metadata_lake.ducklake_metadata WHERE key = 'data_path'`).Scan(&dataPath)
	return dataPath, err
}

func scanEndedPaths(rows *sql.Rows, dataPath string) ([]string, error) {
	defer rows.Close() //nolint:errcheck
	var out []string
	for rows.Next() {
		var sp, tp, fp string
		var sr, tr, fr bool
		if err := rows.Scan(&sp, &sr, &tp, &tr, &fp, &fr); err != nil {
			return nil, err
		}
		p := catalogFilePath(dataPath, sp, sr, tp, tr, fp, fr)
		out = append(out, p)
	}
	return out, rows.Err()
}

// FilesReleased reports whether none of paths (as RewriteTables returned them)
// is still referenced by the catalog: not in any data or delete file row, of any
// snapshot, and not scheduled for deletion. DuckLake schedules superseded files
// only when snapshot expiry runs and deletes them in cleanup, so this turns true
// only after both. Catalog paths are relative, so files match on their unique
// ducklake-<uuid> base name.
func (l *Lake) FilesReleased(ctx context.Context, paths []string) (bool, error) {
	if len(paths) == 0 {
		return true, nil
	}
	want := make(map[string]struct{}, len(paths))
	for _, p := range paths {
		want[pathBase(p)] = struct{}{}
	}
	// One pass per catalog table, compared in Go: three transfers per call
	// regardless of len(paths).
	for _, tbl := range []string{"ducklake_data_file", "ducklake_delete_file", "ducklake_files_scheduled_for_deletion"} {
		found, err := l.anyCatalogPath(ctx, tbl, want)
		if err != nil {
			return false, fmt.Errorf("erase files released: %w", err)
		}
		if found {
			return false, nil
		}
	}
	return true, nil
}

func (l *Lake) anyCatalogPath(ctx context.Context, table string, want map[string]struct{}) (bool, error) {
	rows, err := l.db.QueryContext(ctx, "SELECT path FROM __ducklake_metadata_lake."+table)
	if err != nil {
		return false, err
	}
	defer rows.Close() //nolint:errcheck
	for rows.Next() {
		var p string
		if err := rows.Scan(&p); err != nil {
			return false, err
		}
		if _, ok := want[pathBase(p)]; ok {
			return true, nil
		}
	}
	return false, rows.Err()
}

// pathBase is the last path element; plain string work so s3:// and gs:// paths
// are never normalised.
func pathBase(p string) string {
	return p[strings.LastIndexByte(p, '/')+1:]
}

// catalogFilePath builds a file's absolute path from DuckLake's stored parts by
// concatenation (stored directory paths end in '/'); filepath.Join would turn
// s3://bucket into s3:/bucket.
func catalogFilePath(dataPath, sp string, sr bool, tp string, tr bool, fp string, fr bool) string {
	if !fr {
		return fp
	}
	dir := withSlash(tp)
	if tr {
		dir = withSlash(sp) + dir
		if sr {
			dir = withSlash(dataPath) + dir
		}
	}
	return dir + fp
}

func withSlash(s string) string {
	if s == "" || strings.HasSuffix(s, "/") {
		return s
	}
	return s + "/"
}

// DeletedInlinedRows counts the subject's rows that are deleted but still
// physically in the catalog's inlined-data tables (end_snapshot set): a DELETE
// leaves them there until snapshot expiry and a flush remove them.
func (l *Lake) DeletedInlinedRows(ctx context.Context, subject string) (int64, error) {
	var total int64
	for _, t := range EraseTables {
		names, err := l.inlinedTableNames(ctx, t)
		if err != nil {
			return 0, err
		}
		for _, n := range names {
			var hasSubject int
			if err := l.db.QueryRowContext(ctx, fmt.Sprintf(
				`SELECT count(*) FROM (DESCRIBE SELECT * FROM __ducklake_metadata_lake.%s) WHERE column_name = 'subject'`,
				quoteIdent(n))).Scan(&hasSubject); err != nil {
				return 0, fmt.Errorf("erase inlined describe: %w", err)
			}
			if hasSubject == 0 {
				return 0, fmt.Errorf("erase inlined: %s has no subject column", n)
			}
			var c int64
			if err := l.db.QueryRowContext(ctx, fmt.Sprintf(
				`SELECT count(*) FROM __ducklake_metadata_lake.%s WHERE subject = ? AND end_snapshot IS NOT NULL`,
				quoteIdent(n)), subject).Scan(&c); err != nil {
				return 0, fmt.Errorf("erase inlined count: %w", err)
			}
			total += c
		}
	}
	return total, nil
}

func (l *Lake) inlinedTableNames(ctx context.Context, table string) ([]string, error) {
	rows, err := l.db.QueryContext(ctx,
		`SELECT i.table_name FROM __ducklake_metadata_lake.ducklake_inlined_data_tables i
		 JOIN __ducklake_metadata_lake.ducklake_table t ON t.table_id = i.table_id
		 WHERE t.table_name = ? AND t.end_snapshot IS NULL`, table)
	if err != nil {
		return nil, fmt.Errorf("erase inlined tables: %w", err)
	}
	defer rows.Close() //nolint:errcheck
	var names []string
	for rows.Next() {
		var n string
		if err := rows.Scan(&n); err != nil {
			return nil, err
		}
		names = append(names, n)
	}
	return names, rows.Err()
}

func quoteIdent(s string) string { return `"` + strings.ReplaceAll(s, `"`, `""`) + `"` }
