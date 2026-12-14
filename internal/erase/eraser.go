package erase

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/DIMO-Network/din/internal/lake"
	"github.com/DIMO-Network/din/internal/objstore"
	"github.com/rs/zerolog"
)

// Config sets the eraser's cadence. Partitions are not here: the WAL purge is
// injected as a closure that captures them.
type Config struct {
	// Interval between ticks (export poll + one Step per pending erasure).
	Interval time.Duration
	// Settle is how long after the first lake pass the second runs, so rows
	// the sink still held in memory (and redeliveries) are caught.
	Settle time.Duration
	// SnapshotRetention is the lake's LAKE_SNAPSHOT_RETENTION. The files a
	// rewrite replaced stay referenced until snapshots older than the rewrite
	// expire, so the physical-done catalog scans are skipped until
	// rewrite_done_at + SnapshotRetention. Zero checks every tick.
	SnapshotRetention time.Duration
}

const (
	defaultInterval = 30 * time.Second
	defaultSettle   = 10 * time.Minute
)

// Lake is the lake surface the eraser drives; *lake.Lake implements it.
type Lake interface {
	EraseBlobKeys(ctx context.Context, subject string, from *time.Time) ([]string, error)
	DeleteSubjectRows(ctx context.Context, subject string, from *time.Time, keys []string) (int64, error)
	CountSubjectRows(ctx context.Context, subject string, from *time.Time) (int64, error)
	RewriteTables(ctx context.Context, tables []string) (replaced []string, err error)
	FilesReleased(ctx context.Context, paths []string) (bool, error)
	DeletedInlinedRows(ctx context.Context, subject string) (int64, error)
	DB() *sql.DB
}

var _ Lake = (*lake.Lake)(nil)

// WAL purges one subject's messages from the NATS WAL. purged=false with a nil
// error means it skipped the purge (stream.PurgeSubject: the DID sanitizes to
// a different token); the eraser logs it and moves on.
type WAL func(ctx context.Context, subject string) (purged bool, err error)

// Eraser drives each confirmed hard delete through its stages: WAL purge, a
// first lake pass (blobs, then rows), a settle pass that must recount zero,
// the rewrite once dq has finished too, and physical release of the replaced
// files. Each stage is recorded in meta.din_erasures, so a restart resumes.
// After the settle pass every tick recounts the raw rows: rows that land late
// (a slow sink commit, events admitted after the WAL purge) are deleted again,
// and a recount at the physical stage re-runs the rewrite.
type Eraser struct {
	cfg   Config
	feed  *Feed
	lake  Lake
	blobs objstore.Store
	wal   WAL
	now   func() time.Time
	log   zerolog.Logger
}

// New wires an Eraser. Constructing one registers the din_erase_* metrics.
func New(cfg Config, feed *Feed, lk Lake, blobs objstore.Store, wal WAL, log zerolog.Logger) *Eraser {
	if cfg.Interval <= 0 {
		cfg.Interval = defaultInterval
	}
	if cfg.Settle <= 0 {
		cfg.Settle = defaultSettle
	}
	registerMetrics()
	return &Eraser{
		cfg: cfg, feed: feed, lake: lk, blobs: blobs, wal: wal, now: time.Now,
		log: log.With().Str("component", "eraser").Logger(),
	}
}

// Run ticks at cfg.Interval until ctx is canceled. Each tick polls the export
// feed, then Steps every pending erasure. Errors are logged and counted, never
// fatal: they are retried on the next tick.
func (e *Eraser) Run(ctx context.Context) error {
	ticker := time.NewTicker(e.cfg.Interval)
	defer ticker.Stop()
	for {
		e.tick(ctx)
		select {
		case <-ticker.C:
		case <-ctx.Done():
			return nil
		}
	}
}

func (e *Eraser) tick(ctx context.Context) {
	if e.feed != nil {
		added, err := e.feed.Poll(ctx)
		eraseConfirmedTotal.Add(float64(added))
		if err != nil && ctx.Err() == nil {
			eraseStepErrorsTotal.WithLabelValues(stepPoll).Inc()
			e.log.Error().Err(err).Int("added", added).Msg("erase: export poll failed")
		}
	}
	pending, err := Pending(ctx, e.lake.DB())
	if err != nil {
		if ctx.Err() == nil {
			eraseStepErrorsTotal.WithLabelValues(stepPending).Inc()
			e.log.Error().Err(err).Msg("erase: reading pending erasures failed")
		}
		return
	}
	open := 0
	var oldest, oldestUnsettled time.Time
	for _, x := range pending {
		if ctx.Err() != nil {
			return
		}
		x, err := e.Step(ctx, x)
		if err != nil && ctx.Err() == nil {
			e.log.Error().Err(err).Str("subject", x.Subject).Msg("erase: step failed; retrying next tick")
		}
		if x.PhysicalDoneAt == nil {
			open++
			oldest = earliest(oldest, x.ConfirmedAt)
		}
		// Unsettled: raw rows of the era may still be readable in the lake.
		if x.LakeDoneAt == nil || errors.Is(err, errLateRows) {
			oldestUnsettled = earliest(oldestUnsettled, x.ConfirmedAt)
		}
	}
	erasePendingGauge.Set(float64(open))
	eraseOldestPendingSeconds.Set(e.ageSeconds(oldest))
	eraseOldestUnsettledSeconds.Set(e.ageSeconds(oldestUnsettled))
}

func earliest(cur, t time.Time) time.Time {
	if cur.IsZero() || t.Before(cur) {
		return t
	}
	return cur
}

// ageSeconds is the age of t; 0 when t is zero (nothing to report).
func (e *Eraser) ageSeconds(t time.Time) float64 {
	if t.IsZero() {
		return 0
	}
	return e.now().Sub(t).Seconds()
}

// Step advances one erasure as far as it can, then saves it. On a failed
// stage it stops there, still saving the stages already done, counts the
// failure under that stage, and returns the error; the next Step resumes.
func (e *Eraser) Step(ctx context.Context, x Erasure) (Erasure, error) {
	stage, err := e.advance(ctx, &x)
	if err != nil {
		err = fmt.Errorf("%s: %w", stage, err)
		if ctx.Err() == nil {
			eraseStepErrorsTotal.WithLabelValues(stage).Inc()
		}
	}
	if serr := e.save(ctx, x); serr != nil {
		if ctx.Err() == nil {
			eraseStepErrorsTotal.WithLabelValues(stepSave).Inc()
		}
		err = errors.Join(err, fmt.Errorf("%s: %w", stepSave, serr))
	}
	return x, err
}

// advance runs the stages not yet done, in order, each guarded by its
// timestamp. It returns the failing stage's label with its error.
func (e *Eraser) advance(ctx context.Context, x *Erasure) (string, error) {
	log := e.log.With().Str("subject", x.Subject).Logger()

	if x.WALDoneAt == nil {
		purged, err := e.purgeWAL(ctx, x.Subject)
		if err != nil {
			return stepWAL, err
		}
		if !purged {
			eraseWALSkippedTotal.Inc()
			log.Warn().Msg("erase: WAL purge skipped (the DID sanitizes to a different subject token); the settle pass and WAL max age cover it")
		}
		x.WALDoneAt = timePtr(e.now())
	}

	if x.LakeFirstAt == nil {
		keys, rows, err := e.lakePass(ctx, *x)
		if err != nil {
			return stepLakeFirst, err
		}
		x.LakeFirstAt = timePtr(e.now())
		log.Info().Int("blobs", keys).Int64("rows", rows).Msg("erase: first lake pass done")
	}

	if x.LakeDoneAt == nil {
		if e.now().Before(x.LakeFirstAt.Add(e.cfg.Settle)) {
			return "", nil
		}
		keys, rows, err := e.lakePass(ctx, *x)
		if err != nil {
			return stepLakeSettle, err
		}
		left, err := e.lake.CountSubjectRows(ctx, x.Subject, x.From)
		if err != nil {
			return stepLakeSettle, fmt.Errorf("recount: %w", err)
		}
		if left > 0 {
			return stepLakeSettle, fmt.Errorf("%d rows remain after the settle pass (a DELETE raced compaction, or a row committed after the blob keys were read)", left)
		}
		x.LakeDoneAt = timePtr(e.now())
		log.Info().Int("blobs", keys).Int64("rows", rows).Msg("erase: settle pass done, recount 0")
	}

	if x.RewriteDoneAt == nil {
		// Rows that landed after the settle pass are deleted before the
		// rewrite, and on every tick while waiting for dq (dq's raw-types check
		// fails while they exist).
		if _, err := e.recheckLate(ctx, *x); err != nil {
			return stepLakeRecheck, err
		}
		done, err := dqDone(ctx, e.lake.DB(), x.Subject)
		if err != nil {
			return stepRewrite, err
		}
		if !done {
			return "", nil
		}
		// Each car runs its own rewrite, right after its own dq read: a rewrite
		// that started earlier (another car's) predates dq's deletes for this
		// car, so its replaced set would miss them. A second rewrite in a tick
		// finds little to do, and RewriteTables' ended-file union still covers
		// what an earlier one replaced.
		replaced, rerr := e.lake.RewriteTables(ctx, lake.EraseTables)
		// Kept even when the rewrite failed part-way: the tables that did commit
		// replaced files that still hold the erased bytes.
		if len(replaced) > 0 {
			if err := addErasureFiles(ctx, e.lake.DB(), x.Subject, replaced); err != nil {
				return stepRewrite, errors.Join(rerr, err)
			}
		}
		if rerr != nil {
			return stepRewrite, fmt.Errorf("rewrite (%d replaced files kept): %w", len(replaced), rerr)
		}
		x.RewriteDoneAt = timePtr(e.now())
		log.Info().Int("replaced_files", len(replaced)).Msg("erase: rewrite done")
	}

	if x.PhysicalDoneAt == nil {
		ready, files, perr := e.physicalReady(ctx, *x)
		// Every tick, whether or not the catalog was scanned, and last before
		// the stamp: rows that landed after the rewrite sit in files it never
		// saw. Delete them and run the rewrite (and so the release) again.
		late, lerr := e.recheckLate(ctx, *x)
		if late > 0 {
			x.RewriteDoneAt = nil
			log.Warn().Int64("rows", late).Msg("erase: raw rows landed after the rewrite; rewriting again")
		}
		if lerr != nil {
			return stepLakeRecheck, errors.Join(lerr, perr)
		}
		if perr != nil {
			return stepPhysical, perr
		}
		if late > 0 || !ready {
			return "", nil
		}
		x.PhysicalDoneAt = timePtr(e.now())
		log.Info().Int("files", files).Msg("erase: physically erased")
	}
	return "", nil
}

// physicalReady reports whether none of the subject's stored files is left in
// the catalog and no deleted inlined row of the subject remains. Before
// rewrite_done_at + SnapshotRetention the replaced files are still referenced
// by unexpired snapshots, so the catalog scans are skipped.
func (e *Eraser) physicalReady(ctx context.Context, x Erasure) (ready bool, files int, err error) {
	if e.now().Before(x.RewriteDoneAt.Add(e.cfg.SnapshotRetention)) {
		return false, 0, nil
	}
	paths, err := erasureFiles(ctx, e.lake.DB(), x.Subject)
	if err != nil {
		return false, 0, err
	}
	released, err := e.lake.FilesReleased(ctx, paths)
	if err != nil || !released {
		return false, len(paths), err
	}
	inlined, err := e.lake.DeletedInlinedRows(ctx, x.Subject)
	if err != nil || inlined > 0 {
		return false, len(paths), err
	}
	return true, len(paths), nil
}

// errLateRows marks a recheck that found era rows after lake_done_at and could
// not clear them yet: they are still readable in the lake.
var errLateRows = errors.New("raw rows of the erased era remain after lake_done_at")

// recheckLate recounts the subject's era rows once the settle pass is done.
// Found rows (late commits) get a full lake pass, blobs then rows, and a
// recount that must be zero. It returns how many rows the first count found.
func (e *Eraser) recheckLate(ctx context.Context, x Erasure) (int64, error) {
	found, err := e.lake.CountSubjectRows(ctx, x.Subject, x.From)
	if err != nil {
		return 0, fmt.Errorf("recount: %w", err)
	}
	if found == 0 {
		return 0, nil
	}
	keys, rows, err := e.lakePass(ctx, x)
	eraseLateRowsTotal.Add(float64(rows))
	if err != nil {
		return found, fmt.Errorf("%w: %d found: %w", errLateRows, found, err)
	}
	left, err := e.lake.CountSubjectRows(ctx, x.Subject, x.From)
	if err != nil {
		return found, fmt.Errorf("%w: %d found, recount: %w", errLateRows, found, err)
	}
	if left > 0 {
		return found, fmt.Errorf("%w: %d found, %d left after deleting them", errLateRows, found, left)
	}
	e.log.Warn().Str("subject", x.Subject).Int64("found", found).Int("blobs", keys).Int64("rows", rows).
		Msg("erase: deleted raw rows that landed after the settle pass")
	return found, nil
}

func (e *Eraser) purgeWAL(ctx context.Context, subject string) (bool, error) {
	if e.wal == nil {
		return false, nil
	}
	return e.wal(ctx, subject)
}

// lakePass deletes the era's blobs by exact key, then its raw rows: blobs
// first, because the keys are read from the rows. Only rows whose key was just
// deleted (or that have none) go: a row committed after the key read keeps its
// row, so its blob is found by the next pass instead of orphaned.
func (e *Eraser) lakePass(ctx context.Context, x Erasure) (int, int64, error) {
	keys, err := e.lake.EraseBlobKeys(ctx, x.Subject, x.From)
	if err != nil {
		return 0, 0, fmt.Errorf("blob keys: %w", err)
	}
	if len(keys) > 0 {
		if e.blobs == nil {
			return 0, 0, fmt.Errorf("%d blobs to delete but no blob store", len(keys))
		}
		if err := e.blobs.DeleteObjects(ctx, keys); err != nil {
			return 0, 0, fmt.Errorf("delete %d blobs: %w", len(keys), err)
		}
	}
	n, err := e.lake.DeleteSubjectRows(ctx, x.Subject, x.From, keys)
	if err != nil {
		return len(keys), n, fmt.Errorf("delete rows: %w", err)
	}
	return len(keys), n, nil
}

// save upserts x; once x is physically done its file rows go in the same meta
// transaction.
func (e *Eraser) save(ctx context.Context, x Erasure) error {
	return inTxn(ctx, e.lake.DB(), func(conn *sql.Conn) error {
		if err := saveOn(ctx, conn, x); err != nil {
			return err
		}
		if x.PhysicalDoneAt == nil {
			return nil
		}
		if _, err := conn.ExecContext(ctx, "DELETE FROM meta.din_erasure_files WHERE subject = ?", x.Subject); err != nil {
			return fmt.Errorf("erasure files clear: %w", err)
		}
		return nil
	})
}

// dqDone reports whether dq has recorded the car's decoded rows erased
// (meta.dq_erasures.done_at set). It reads the table by name: the postgres
// extension caches its table list, so duckdb_tables() would stay blind to a
// table dq creates after din attached. Only the missing-table Catalog Error
// means "not yet"; any other error is returned.
func dqDone(ctx context.Context, db *sql.DB, subject string) (bool, error) {
	var done sql.NullTime
	err := db.QueryRowContext(ctx, "SELECT done_at FROM meta.dq_erasures WHERE subject = ?", subject).Scan(&done)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return false, nil
	case err != nil && isMissingDQTable(err):
		return false, nil
	case err != nil:
		return false, fmt.Errorf("reading meta.dq_erasures: %w", err)
	}
	return done.Valid, nil
}

// isMissingDQTable matches DuckDB's Catalog Error for the absent table (the
// same match dq uses for meta.din_erasures).
func isMissingDQTable(err error) bool {
	return strings.Contains(err.Error(), "Table with name dq_erasures does not exist")
}

func timePtr(t time.Time) *time.Time { return &t }
