package lake

import (
	"context"
	"database/sql"
	"fmt"
	"path/filepath"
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
// and returns the total removed. It repeats until a round removes nothing (at
// most maxDeleteRounds): a DELETE racing compaction can remove nothing while
// rows remain, so the caller must still recount before declaring done.
func (l *Lake) DeleteSubjectRows(ctx context.Context, subject string, from *time.Time) (int64, error) {
	f := fromArg(from)
	var total int64
	for range maxDeleteRounds {
		var n int64
		err := retryCatalog(ctx, func() error {
			res, err := l.db.ExecContext(ctx,
				`DELETE FROM lake.raw_events WHERE subject = ? AND (? IS NULL OR "time" >= ?)`,
				subject, f, f)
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
// It returns the (sorted) absolute paths of the data and delete files the
// rewrite replaced: those still hold the erased bytes until FilesReleased says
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
	before, err := l.activeFilePaths(ctx, existing)
	if err != nil {
		return nil, fmt.Errorf("erase list files: %w", err)
	}
	for _, t := range existing {
		q := fmt.Sprintf("CALL ducklake_rewrite_data_files('lake', %s, delete_threshold => 0)", sqlString(t))
		if _, err := l.execCountTxn(ctx, q); err != nil {
			if isMixedPartitionPaths(err) {
				return nil, ErrMixedPartitionPaths
			}
			return nil, fmt.Errorf("erase rewrite %s: %w", t, err)
		}
	}
	after, err := l.activeFilePaths(ctx, existing)
	if err != nil {
		return nil, fmt.Errorf("erase list files: %w", err)
	}
	var replaced []string
	for p := range before {
		if _, ok := after[p]; !ok {
			replaced = append(replaced, p)
		}
	}
	sort.Strings(replaced)
	return replaced, nil
}

// FilesReleased reports whether none of paths (as RewriteTables returned them)
// is still referenced by the catalog: not in any data or delete file row, of any
// snapshot, and not scheduled for deletion. DuckLake schedules superseded files
// only when snapshot expiry runs and deletes them in cleanup, so this turns true
// only after both. Catalog paths are relative, so files match on their unique
// ducklake-<uuid> base name.
func (l *Lake) FilesReleased(ctx context.Context, paths []string) (bool, error) {
	for _, p := range paths {
		base := filepath.Base(p)
		var n int
		err := l.db.QueryRowContext(ctx, `SELECT
			(SELECT count(*) FROM __ducklake_metadata_lake.ducklake_data_file WHERE path = ? OR path LIKE ?) +
			(SELECT count(*) FROM __ducklake_metadata_lake.ducklake_delete_file WHERE path = ? OR path LIKE ?) +
			(SELECT count(*) FROM __ducklake_metadata_lake.ducklake_files_scheduled_for_deletion WHERE path = ? OR path LIKE ?)`,
			base, "%/"+base, base, "%/"+base, base, "%/"+base).Scan(&n)
		if err != nil {
			return false, fmt.Errorf("erase files released: %w", err)
		}
		if n > 0 {
			return false, nil
		}
	}
	return true, nil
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
				continue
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
