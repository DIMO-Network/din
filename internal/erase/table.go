// Package erase records cars the DIMO directory has hard-deleted and tracks
// how far din's erasure of each has progressed.
package erase

import (
	"context"
	"database/sql"
	"fmt"
	"sort"
	"strings"
	"time"
)

// Table names live in the `meta` catalog database (not a DuckLake table, so
// progress updates mint no snapshots). Same conventions as
// lake.ConsumerProgressTable: no constraints, upsert = delete-then-insert.
const (
	erasuresDDL = `CREATE TABLE IF NOT EXISTS meta.din_erasures (
	subject VARCHAR,
	hard_deleted_from TIMESTAMP WITH TIME ZONE,
	confirmed_at TIMESTAMP WITH TIME ZONE,
	wal_done_at TIMESTAMP WITH TIME ZONE,
	lake_first_at TIMESTAMP WITH TIME ZONE,
	lake_done_at TIMESTAMP WITH TIME ZONE,
	rewrite_done_at TIMESTAMP WITH TIME ZONE,
	physical_done_at TIMESTAMP WITH TIME ZONE)`

	cursorDDL = `CREATE TABLE IF NOT EXISTS meta.din_erase_cursor (
	seq BIGINT,
	updated_at TIMESTAMP WITH TIME ZONE)`

	// filesDDL holds the data/delete file paths a subject's rewrite replaced:
	// physical deletion is done once none is left in the catalog. Each car
	// runs its own rewrite, but one path may still be stored for several
	// subjects: every rewrite also records all files already ended or
	// scheduled for deletion lake-wide.
	filesDDL = `CREATE TABLE IF NOT EXISTS meta.din_erasure_files (
	subject VARCHAR,
	path VARCHAR)`
)

// Erasure is one hard-deleted car and its erasure progress. From is the start
// of the final era; nil means the car was hard-deleted from genesis (erase its
// whole history). The *At fields are nil until that stage completes.
type Erasure struct {
	Subject        string
	From           *time.Time
	ConfirmedAt    time.Time
	WALDoneAt      *time.Time
	LakeFirstAt    *time.Time
	LakeDoneAt     *time.Time
	RewriteDoneAt  *time.Time
	PhysicalDoneAt *time.Time
}

// EnsureTables creates the erasure tables if missing.
func EnsureTables(ctx context.Context, db *sql.DB) error {
	for _, ddl := range []string{erasuresDDL, cursorDDL, filesDDL} {
		if _, err := db.ExecContext(ctx, ddl); err != nil {
			return fmt.Errorf("erase ensure tables: %w", err)
		}
	}
	return nil
}

// Pending returns erasures whose physical deletion is not yet complete, oldest
// confirmation first.
func Pending(ctx context.Context, db *sql.DB) ([]Erasure, error) {
	rows, err := db.QueryContext(ctx, `SELECT subject, hard_deleted_from, confirmed_at, wal_done_at,
		lake_first_at, lake_done_at, rewrite_done_at, physical_done_at
		FROM meta.din_erasures WHERE physical_done_at IS NULL ORDER BY confirmed_at, subject`)
	if err != nil {
		return nil, fmt.Errorf("erase pending: %w", err)
	}
	defer rows.Close() //nolint:errcheck
	var out []Erasure
	for rows.Next() {
		var e Erasure
		var from, conf, wal, first, done, rewrite, phys sql.NullTime
		if err := rows.Scan(&e.Subject, &from, &conf, &wal, &first, &done, &rewrite, &phys); err != nil {
			return nil, fmt.Errorf("erase pending scan: %w", err)
		}
		e.From, e.ConfirmedAt = nullTime(from), conf.Time
		e.WALDoneAt, e.LakeFirstAt, e.LakeDoneAt = nullTime(wal), nullTime(first), nullTime(done)
		e.RewriteDoneAt, e.PhysicalDoneAt = nullTime(rewrite), nullTime(phys)
		out = append(out, e)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("erase pending rows: %w", err)
	}
	return out, nil
}

func nullTime(n sql.NullTime) *time.Time {
	if !n.Valid {
		return nil
	}
	t := n.Time
	return &t
}

// Save upserts the erasure row for e.Subject in one meta transaction.
func Save(ctx context.Context, db *sql.DB, e Erasure) error {
	return inTxn(ctx, db, func(conn *sql.Conn) error { return saveOn(ctx, conn, e) })
}

func saveOn(ctx context.Context, conn *sql.Conn, e Erasure) error {
	if _, err := conn.ExecContext(ctx, "DELETE FROM meta.din_erasures WHERE subject = ?", e.Subject); err != nil {
		return fmt.Errorf("erasure delete: %w", err)
	}
	if _, err := conn.ExecContext(ctx, `INSERT INTO meta.din_erasures VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
		e.Subject, e.From, e.ConfirmedAt, e.WALDoneAt, e.LakeFirstAt, e.LakeDoneAt, e.RewriteDoneAt, e.PhysicalDoneAt); err != nil {
		return fmt.Errorf("erasure insert: %w", err)
	}
	return nil
}

func hasErasure(ctx context.Context, db *sql.DB, subject string) (bool, error) {
	var n int64
	if err := db.QueryRowContext(ctx, "SELECT count(*) FROM meta.din_erasures WHERE subject = ?", subject).Scan(&n); err != nil {
		return false, fmt.Errorf("erasure exists: %w", err)
	}
	return n > 0, nil
}

// readCursor returns the last export seq fully handled; 0 when none.
func readCursor(ctx context.Context, db *sql.DB) (int64, error) {
	var seq sql.NullInt64
	if err := db.QueryRowContext(ctx, "SELECT max(seq) FROM meta.din_erase_cursor").Scan(&seq); err != nil {
		return 0, fmt.Errorf("erase cursor read: %w", err)
	}
	return seq.Int64, nil
}

func saveCursorOn(ctx context.Context, conn *sql.Conn, seq int64, now time.Time) error {
	if _, err := conn.ExecContext(ctx, "DELETE FROM meta.din_erase_cursor"); err != nil {
		return fmt.Errorf("erase cursor delete: %w", err)
	}
	if _, err := conn.ExecContext(ctx, "INSERT INTO meta.din_erase_cursor VALUES (?, ?)", seq, now); err != nil {
		return fmt.Errorf("erase cursor insert: %w", err)
	}
	return nil
}

// queryer is *sql.DB or *sql.Conn.
type queryer interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
}

// erasureFiles returns the file paths recorded for subject, sorted.
func erasureFiles(ctx context.Context, q queryer, subject string) ([]string, error) {
	rows, err := q.QueryContext(ctx, "SELECT DISTINCT path FROM meta.din_erasure_files WHERE subject = ? ORDER BY path", subject)
	if err != nil {
		return nil, fmt.Errorf("erasure files read: %w", err)
	}
	defer rows.Close() //nolint:errcheck
	var out []string
	for rows.Next() {
		var p string
		if err := rows.Scan(&p); err != nil {
			return nil, fmt.Errorf("erasure files scan: %w", err)
		}
		out = append(out, p)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("erasure files rows: %w", err)
	}
	return out, nil
}

// filesInsertBatch bounds the rows per INSERT statement.
const filesInsertBatch = 500

// addErasureFiles records paths for subject on top of what is stored (a later
// rewrite never drops an earlier path: it may be scheduled for deletion and so
// gone from the listing, yet still on disk). Delete-then-insert of the union in
// one meta transaction; nothing is written when no path is new.
func addErasureFiles(ctx context.Context, db *sql.DB, subject string, paths []string) error {
	return inTxn(ctx, db, func(conn *sql.Conn) error {
		stored, err := erasureFiles(ctx, conn, subject)
		if err != nil {
			return err
		}
		set := make(map[string]struct{}, len(stored)+len(paths))
		for _, p := range stored {
			set[p] = struct{}{}
		}
		for _, p := range paths {
			set[p] = struct{}{}
		}
		if len(set) == len(stored) {
			return nil
		}
		all := make([]string, 0, len(set))
		for p := range set {
			all = append(all, p)
		}
		sort.Strings(all)
		if _, err := conn.ExecContext(ctx, "DELETE FROM meta.din_erasure_files WHERE subject = ?", subject); err != nil {
			return fmt.Errorf("erasure files delete: %w", err)
		}
		for start := 0; start < len(all); start += filesInsertBatch {
			chunk := all[start:min(start+filesInsertBatch, len(all))]
			args := make([]any, 0, 2*len(chunk))
			for _, p := range chunk {
				args = append(args, subject, p)
			}
			q := "INSERT INTO meta.din_erasure_files VALUES " + strings.TrimSuffix(strings.Repeat("(?, ?), ", len(chunk)), ", ")
			if _, err := conn.ExecContext(ctx, q, args...); err != nil {
				return fmt.Errorf("erasure files insert: %w", err)
			}
		}
		return nil
	})
}

// inTxn runs fn in one transaction on a dedicated connection. The ROLLBACK is
// uncancellable: duckdb-go short-circuits ExecContext once ctx is done, which
// would leave the txn open on the pooled conn (see lake.RecordConsumerProgress).
func inTxn(ctx context.Context, db *sql.DB, fn func(conn *sql.Conn) error) error {
	conn, err := db.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close() //nolint:errcheck
	if _, err := conn.ExecContext(ctx, "BEGIN"); err != nil {
		return err
	}
	rollback := func() { _, _ = conn.ExecContext(context.WithoutCancel(ctx), "ROLLBACK") }
	if err := fn(conn); err != nil {
		rollback()
		return err
	}
	if _, err := conn.ExecContext(ctx, "COMMIT"); err != nil {
		rollback()
		return fmt.Errorf("erase commit: %w", err)
	}
	return nil
}
