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
}

const (
	defaultInterval = 30 * time.Second
	defaultSettle   = 10 * time.Minute
)

// Lake is the lake surface the eraser drives; *lake.Lake implements it.
type Lake interface {
	EraseBlobKeys(ctx context.Context, subject string, from *time.Time) ([]string, error)
	DeleteSubjectRows(ctx context.Context, subject string, from *time.Time) (int64, error)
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

// tickRewrite is one tick's shared rewrite: every car whose rows were deleted
// before the tick began is covered by a rewrite run during it.
type tickRewrite struct {
	ran      bool
	replaced []string
	err      error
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
	shared := &tickRewrite{}
	open := 0
	var oldest time.Time
	for _, x := range pending {
		if ctx.Err() != nil {
			return
		}
		x, err := e.step(ctx, x, shared)
		if err != nil && ctx.Err() == nil {
			e.log.Error().Err(err).Str("subject", x.Subject).Msg("erase: step failed; retrying next tick")
		}
		if x.PhysicalDoneAt == nil {
			open++
			if oldest.IsZero() || x.ConfirmedAt.Before(oldest) {
				oldest = x.ConfirmedAt
			}
		}
	}
	erasePendingGauge.Set(float64(open))
	if open == 0 {
		eraseOldestPendingSeconds.Set(0)
	} else {
		eraseOldestPendingSeconds.Set(e.now().Sub(oldest).Seconds())
	}
}

// Step advances one erasure as far as it can, then saves it. On a failed
// stage it stops there, still saving the stages already done, counts the
// failure under that stage, and returns the error; the next Step resumes.
func (e *Eraser) Step(ctx context.Context, x Erasure) (Erasure, error) {
	return e.step(ctx, x, nil)
}

func (e *Eraser) step(ctx context.Context, x Erasure, shared *tickRewrite) (Erasure, error) {
	stage, err := e.advance(ctx, &x, shared)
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
func (e *Eraser) advance(ctx context.Context, x *Erasure, shared *tickRewrite) (string, error) {
	log := e.log.With().Str("subject", x.Subject).Logger()
	// Rows deleted before this Step began were deleted before the tick's shared
	// rewrite ran, so only such a car may reuse it.
	deletedBeforeStep := x.LakeDoneAt != nil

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
			return stepLakeSettle, fmt.Errorf("%d rows remain after the settle pass (a DELETE raced compaction?)", left)
		}
		x.LakeDoneAt = timePtr(e.now())
		log.Info().Int("blobs", keys).Int64("rows", rows).Msg("erase: settle pass done, recount 0")
	}

	if x.RewriteDoneAt == nil {
		done, err := dqDone(ctx, e.lake.DB(), x.Subject)
		if err != nil {
			return stepRewrite, err
		}
		if !done {
			return "", nil
		}
		replaced, rerr := e.rewrite(ctx, shared, deletedBeforeStep)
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
		paths, err := erasureFiles(ctx, e.lake.DB(), x.Subject)
		if err != nil {
			return stepPhysical, err
		}
		released, err := e.lake.FilesReleased(ctx, paths)
		if err != nil {
			return stepPhysical, err
		}
		if !released {
			return "", nil
		}
		inlined, err := e.lake.DeletedInlinedRows(ctx, x.Subject)
		if err != nil {
			return stepPhysical, err
		}
		if inlined > 0 {
			return "", nil
		}
		x.PhysicalDoneAt = timePtr(e.now())
		log.Info().Int("files", len(paths)).Msg("erase: physically erased")
	}
	return "", nil
}

func (e *Eraser) purgeWAL(ctx context.Context, subject string) (bool, error) {
	if e.wal == nil {
		return false, nil
	}
	return e.wal(ctx, subject)
}

// lakePass deletes the era's blobs by exact key, then its raw rows: blobs
// first, because the keys are read from the rows.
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
	n, err := e.lake.DeleteSubjectRows(ctx, x.Subject, x.From)
	if err != nil {
		return len(keys), n, fmt.Errorf("delete rows: %w", err)
	}
	return len(keys), n, nil
}

// rewrite runs RewriteTables over lake.EraseTables, or reuses the tick's run
// for a car whose rows were deleted before the tick began. A failed shared run
// is not retried within the tick.
func (e *Eraser) rewrite(ctx context.Context, shared *tickRewrite, deletedBeforeStep bool) ([]string, error) {
	if shared == nil || !deletedBeforeStep {
		return e.lake.RewriteTables(ctx, lake.EraseTables)
	}
	if !shared.ran {
		shared.replaced, shared.err = e.lake.RewriteTables(ctx, lake.EraseTables)
		shared.ran = true
	}
	return shared.replaced, shared.err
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
