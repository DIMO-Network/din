package lake

import (
	"context"
	"database/sql"
	"fmt"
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

// RewriteTables rewrites every listed table that exists, with a zero delete
// threshold, so merge-on-read delete files are folded into fresh data files.
// A mixed-partition-path refusal is returned as ErrMixedPartitionPaths.
func (l *Lake) RewriteTables(ctx context.Context, tables []string) error {
	for _, t := range tables {
		ok, err := l.tableExists(ctx, t)
		if err != nil {
			return fmt.Errorf("erase rewrite %s: %w", t, err)
		}
		if !ok {
			continue
		}
		q := fmt.Sprintf("CALL ducklake_rewrite_data_files('lake', %s, delete_threshold => 0)", sqlString(t))
		if _, err := l.execCountTxn(ctx, q); err != nil {
			if isMixedPartitionPaths(err) {
				return ErrMixedPartitionPaths
			}
			return fmt.Errorf("erase rewrite %s: %w", t, err)
		}
	}
	return nil
}

// FilesReleasedSince reports whether every snapshot that could still reference
// the pre-rewrite files is gone and their bytes are cleaned up: the oldest live
// snapshot is newer than t, and no file scheduled for deletion at or before t
// remains (DuckLake's ducklake_files_scheduled_for_deletion.schedule_start).
func (l *Lake) FilesReleasedSince(ctx context.Context, t time.Time) (bool, error) {
	var oldest sql.NullTime
	if err := l.db.QueryRowContext(ctx,
		`SELECT min(snapshot_time) FROM lake.snapshots()`).Scan(&oldest); err != nil {
		return false, fmt.Errorf("erase snapshots: %w", err)
	}
	if !oldest.Valid || !oldest.Time.After(t) {
		return false, nil
	}
	var pending int
	if err := l.db.QueryRowContext(ctx,
		`SELECT count(*) FROM __ducklake_metadata_lake.ducklake_files_scheduled_for_deletion
		 WHERE schedule_start <= ?`, t.UTC()).Scan(&pending); err != nil {
		return false, fmt.Errorf("erase scheduled files: %w", err)
	}
	return pending == 0, nil
}
