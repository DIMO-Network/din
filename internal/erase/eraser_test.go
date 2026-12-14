package erase

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/DIMO-Network/cloudevent"
	"github.com/DIMO-Network/did-directory/pkg/control"
	"github.com/DIMO-Network/din/internal/fsstore"
	"github.com/DIMO-Network/din/internal/lake"
	"github.com/DIMO-Network/din/internal/objstore"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	subjS = "did:dimo:eraser:s"
	subjR = "did:dimo:eraser:r"
)

var (
	eraseFrom = time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC)
	eraseT0   = time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC)
)

type fakeRow struct {
	subject string
	t       time.Time
	key     string
}

// fakeLake fakes the lake erase ops over in-memory rows. DB() is a real
// file-catalog lake, so Pending/Save and the meta tables are real (ruling 2).
type fakeLake struct {
	mu            sync.Mutex
	db            *sql.DB
	rows          []fakeRow
	extraCount    int64 // added to every recount: a DELETE that raced compaction
	deleteCalls   int
	rewriteTables [][]string
	rewriteOut    []string
	rewriteErr    error
	// rewriteResults, when set, answers call n with rewriteResults[n-1].
	rewriteResults []rewriteResult
	// onRewrite runs after call n returns its result, outside the lock.
	onRewrite     func(call int)
	releasedCalls [][]string
	released      bool
	inlined       int64
	countCalls    int
	// onBlobKeys runs after EraseBlobKeys call n has read the keys, outside
	// the lock: a row the sink commits between the key read and the DELETE.
	onBlobKeys   func(call int)
	blobKeyCalls int
}

func (f *fakeLake) DB() *sql.DB { return f.db }

func inEra(r fakeRow, subject string, from *time.Time) bool {
	return r.subject == subject && (from == nil || !r.t.Before(*from))
}

func (f *fakeLake) EraseBlobKeys(_ context.Context, subject string, from *time.Time) ([]string, error) {
	f.mu.Lock()
	f.blobKeyCalls++
	call := f.blobKeyCalls
	set := map[string]struct{}{}
	for _, r := range f.rows {
		if inEra(r, subject, from) && r.key != "" {
			set[r.key] = struct{}{}
		}
	}
	keys := make([]string, 0, len(set))
	for k := range set {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	hook := f.onBlobKeys
	f.mu.Unlock()
	if hook != nil {
		hook(call)
	}
	return keys, nil
}

// DeleteSubjectRows deletes era rows that have no key or one of keys, as the
// lake does.
func (f *fakeLake) DeleteSubjectRows(_ context.Context, subject string, from *time.Time, keys []string) (int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.deleteCalls++
	kept := f.rows[:0]
	var n int64
	for _, r := range f.rows {
		if inEra(r, subject, from) && (r.key == "" || slices.Contains(keys, r.key)) {
			n++
			continue
		}
		kept = append(kept, r)
	}
	f.rows = kept
	return n, nil
}

func (f *fakeLake) CountSubjectRows(_ context.Context, subject string, from *time.Time) (int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.countCalls++
	n := f.extraCount
	for _, r := range f.rows {
		if inEra(r, subject, from) {
			n++
		}
	}
	return n, nil
}

type rewriteResult struct {
	out []string
	err error
}

func (f *fakeLake) RewriteTables(_ context.Context, tables []string) ([]string, error) {
	f.mu.Lock()
	f.rewriteTables = append(f.rewriteTables, slices.Clone(tables))
	call := len(f.rewriteTables)
	out, err := slices.Clone(f.rewriteOut), f.rewriteErr
	if call <= len(f.rewriteResults) {
		out, err = slices.Clone(f.rewriteResults[call-1].out), f.rewriteResults[call-1].err
	}
	hook := f.onRewrite
	f.mu.Unlock()
	if hook != nil {
		hook(call)
	}
	return out, err
}

func (f *fakeLake) FilesReleased(_ context.Context, paths []string) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	got := slices.Clone(paths)
	sort.Strings(got)
	f.releasedCalls = append(f.releasedCalls, got)
	return f.released, nil
}

func (f *fakeLake) DeletedInlinedRows(context.Context, string) (int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.inlined, nil
}

func (f *fakeLake) set(fn func(*fakeLake)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	fn(f)
}

func (f *fakeLake) snapshot() fakeLake {
	f.mu.Lock()
	defer f.mu.Unlock()
	return fakeLake{
		rows: slices.Clone(f.rows), deleteCalls: f.deleteCalls, countCalls: f.countCalls,
		rewriteTables: slices.Clone(f.rewriteTables), releasedCalls: slices.Clone(f.releasedCalls),
	}
}

type fakeBlobs struct {
	mu      sync.Mutex
	deleted []string
	calls   int
	err     error
}

func (b *fakeBlobs) PutObject(context.Context, string, []byte) error { return nil }
func (b *fakeBlobs) ListObjectsV2(context.Context, string) ([]objstore.ObjectInfo, error) {
	return nil, nil
}

func (b *fakeBlobs) DeleteObjects(_ context.Context, keys []string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.calls++
	if b.err != nil {
		return b.err
	}
	b.deleted = append(b.deleted, keys...)
	return nil
}

func (b *fakeBlobs) setErr(err error) {
	b.mu.Lock()
	b.err = err
	b.mu.Unlock()
}

func (b *fakeBlobs) deletedKeys() []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return slices.Clone(b.deleted)
}

type fakeWAL struct {
	mu     sync.Mutex
	calls  []string
	purged bool
	err    error
}

func (w *fakeWAL) purge(_ context.Context, subject string) (bool, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.calls = append(w.calls, subject)
	if w.err != nil {
		return false, w.err
	}
	return w.purged, nil
}

func (w *fakeWAL) callCount() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return len(w.calls)
}

type testClock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *testClock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *testClock) advance(d time.Duration) {
	c.mu.Lock()
	c.t = c.t.Add(d)
	c.mu.Unlock()
}

type rig struct {
	e     *Eraser
	lake  *fakeLake
	blobs *fakeBlobs
	wal   *fakeWAL
	clock *testClock
	db    *sql.DB
}

func newRig(t *testing.T, settle time.Duration) *rig {
	t.Helper()
	db := openTestDB(t)
	r := &rig{
		lake:  &fakeLake{db: db},
		blobs: &fakeBlobs{},
		wal:   &fakeWAL{purged: true},
		clock: &testClock{t: eraseT0},
		db:    db,
	}
	r.e = New(Config{Interval: time.Second, Settle: settle}, nil, r.lake, r.blobs, r.wal.purge, zerolog.Nop())
	r.e.now = r.clock.now
	return r
}

func saveErasure(t *testing.T, db *sql.DB, x Erasure) {
	t.Helper()
	require.NoError(t, Save(context.Background(), db, x))
}

// pendingFor reloads subject's erasure from meta.din_erasures; nil once it has
// left Pending.
func pendingFor(t *testing.T, db *sql.DB, subject string) *Erasure {
	t.Helper()
	all, err := Pending(context.Background(), db)
	require.NoError(t, err)
	for i := range all {
		if all[i].Subject == subject {
			return &all[i]
		}
	}
	return nil
}

func (r *rig) step(t *testing.T, subject string) (Erasure, error) {
	t.Helper()
	x := pendingFor(t, r.db, subject)
	require.NotNil(t, x, "%s not pending", subject)
	return r.e.Step(context.Background(), *x)
}

func createDQTable(t *testing.T, db *sql.DB) {
	t.Helper()
	_, err := db.ExecContext(context.Background(),
		`CREATE TABLE meta.dq_erasures (subject VARCHAR, hard_deleted_from TIMESTAMPTZ, done_at TIMESTAMPTZ)`)
	require.NoError(t, err)
}

func markDQ(t *testing.T, db *sql.DB, subject string, done *time.Time) {
	t.Helper()
	ctx := context.Background()
	_, err := db.ExecContext(ctx, "DELETE FROM meta.dq_erasures WHERE subject = ?", subject)
	require.NoError(t, err)
	_, err = db.ExecContext(ctx, "INSERT INTO meta.dq_erasures VALUES (?, ?, ?)", subject, eraseFrom, done)
	require.NoError(t, err)
}

func storedPaths(t *testing.T, db *sql.DB, subject string) []string {
	t.Helper()
	rows, err := db.QueryContext(context.Background(),
		"SELECT path FROM meta.din_erasure_files WHERE subject = ? ORDER BY path", subject)
	require.NoError(t, err)
	defer rows.Close() //nolint:errcheck
	var out []string
	for rows.Next() {
		var p string
		require.NoError(t, rows.Scan(&p))
		out = append(out, p)
	}
	require.NoError(t, rows.Err())
	return out
}

func counterValue(t *testing.T, c prometheus.Counter) float64 {
	t.Helper()
	var m dto.Metric
	require.NoError(t, c.Write(&m))
	return m.GetCounter().GetValue()
}

func gaugeValue(t *testing.T, g prometheus.Gauge) float64 {
	t.Helper()
	var m dto.Metric
	require.NoError(t, g.Write(&m))
	return m.GetGauge().GetValue()
}

func stepErrors(t *testing.T, step string) float64 {
	t.Helper()
	return counterValue(t, eraseStepErrorsTotal.WithLabelValues(step))
}

// lakeDone is an erasure past both lake passes, waiting for dq and the rewrite.
func lakeDone(subject string) Erasure {
	at := eraseT0.Add(-time.Hour)
	return Erasure{Subject: subject, From: timePtr(eraseFrom), ConfirmedAt: eraseT0.Add(-2 * time.Hour),
		WALDoneAt: &at, LakeFirstAt: &at, LakeDoneAt: &at}
}

func TestEraser_StepsInOrder(t *testing.T) {
	r := newRig(t, 10*time.Minute)
	r.lake.rows = []fakeRow{
		{subjS, eraseFrom.Add(time.Hour), "k1"},
		{subjS, eraseFrom.Add(2 * time.Hour), "k1"},
		{subjS, eraseFrom.Add(3 * time.Hour), ""},
		{subjS, eraseFrom.Add(-time.Hour), "k0"},
		{subjR, eraseFrom.Add(time.Hour), "k2"},
	}
	saveErasure(t, r.db, Erasure{Subject: subjS, From: timePtr(eraseFrom), ConfirmedAt: eraseT0})

	x, err := r.step(t, subjS)
	require.NoError(t, err)
	assert.Equal(t, []string{subjS}, r.wal.calls)
	require.NotNil(t, x.WALDoneAt)
	assert.True(t, eraseT0.Equal(*x.WALDoneAt))
	require.NotNil(t, x.LakeFirstAt)
	assert.True(t, eraseT0.Equal(*x.LakeFirstAt))
	assert.Nil(t, x.LakeDoneAt, "the settle pass has not run")
	assert.Nil(t, x.RewriteDoneAt)
	assert.Equal(t, []string{"k1"}, r.blobs.deletedKeys(), "only the final era's blobs")
	assert.Equal(t, []fakeRow{{subjS, eraseFrom.Add(-time.Hour), "k0"}, {subjR, eraseFrom.Add(time.Hour), "k2"}},
		r.lake.snapshot().rows, "rows before the era and other subjects stay")
	assert.Empty(t, r.lake.snapshot().rewriteTables)

	got := pendingFor(t, r.db, subjS)
	require.NotNil(t, got)
	require.NotNil(t, got.WALDoneAt)
	require.NotNil(t, got.LakeFirstAt)
	assert.True(t, eraseT0.Equal(*got.LakeFirstAt), "progress is saved")
	assert.Nil(t, got.LakeDoneAt)
}

func TestEraser_NilFromErasesWholeHistory(t *testing.T) {
	r := newRig(t, 10*time.Minute)
	r.lake.rows = []fakeRow{
		{subjS, time.Unix(0, 0).UTC(), "k0"},
		{subjS, eraseFrom.Add(time.Hour), "k1"},
		{subjR, eraseFrom, "k2"},
	}
	saveErasure(t, r.db, Erasure{Subject: subjS, ConfirmedAt: eraseT0})

	x, err := r.step(t, subjS)
	require.NoError(t, err)
	require.NotNil(t, x.LakeFirstAt)
	assert.Equal(t, []string{"k0", "k1"}, r.blobs.deletedKeys())
	assert.Equal(t, []fakeRow{{subjR, eraseFrom, "k2"}}, r.lake.snapshot().rows)
}

func TestEraser_SettlePassCatchesLateRows(t *testing.T) {
	r := newRig(t, 10*time.Minute)
	r.lake.rows = []fakeRow{{subjS, eraseFrom.Add(time.Hour), "k1"}}
	saveErasure(t, r.db, Erasure{Subject: subjS, From: timePtr(eraseFrom), ConfirmedAt: eraseT0})
	_, err := r.step(t, subjS)
	require.NoError(t, err)
	firstDeletes := r.lake.snapshot().deleteCalls

	// The sink lands rows it still held in memory after the first pass.
	r.lake.set(func(f *fakeLake) { f.rows = append(f.rows, fakeRow{subjS, eraseFrom.Add(2 * time.Hour), "k3"}) })

	r.clock.advance(9 * time.Minute)
	x, err := r.step(t, subjS)
	require.NoError(t, err)
	assert.Nil(t, x.LakeDoneAt, "settle has not elapsed")
	assert.Equal(t, firstDeletes, r.lake.snapshot().deleteCalls, "nothing more is deleted before settle")
	assert.Equal(t, []string{"k1"}, r.blobs.deletedKeys())
	assert.Len(t, r.lake.snapshot().rows, 1)

	r.clock.advance(time.Minute)
	x, err = r.step(t, subjS)
	require.NoError(t, err)
	require.NotNil(t, x.LakeDoneAt)
	assert.True(t, r.clock.now().Equal(*x.LakeDoneAt))
	assert.Equal(t, []string{"k1", "k3"}, r.blobs.deletedKeys())
	assert.Empty(t, r.lake.snapshot().rows)
	got := pendingFor(t, r.db, subjS)
	require.NotNil(t, got.LakeDoneAt)

	t.Run("non-zero recount keeps lake_done_at nil", func(t *testing.T) {
		r := newRig(t, 10*time.Minute)
		r.lake.rows = []fakeRow{{subjS, eraseFrom.Add(time.Hour), "k1"}}
		saveErasure(t, r.db, Erasure{Subject: subjS, From: timePtr(eraseFrom), ConfirmedAt: eraseT0})
		_, err := r.step(t, subjS)
		require.NoError(t, err)

		r.lake.set(func(f *fakeLake) { f.extraCount = 1 })
		r.clock.advance(10 * time.Minute)
		before := stepErrors(t, "lake_settle")
		x, err := r.step(t, subjS)
		require.Error(t, err)
		assert.Nil(t, x.LakeDoneAt)
		assert.Nil(t, pendingFor(t, r.db, subjS).LakeDoneAt)
		assert.InDelta(t, 1, stepErrors(t, "lake_settle")-before, 0)

		r.lake.set(func(f *fakeLake) { f.extraCount = 0 })
		x, err = r.step(t, subjS)
		require.NoError(t, err)
		assert.NotNil(t, x.LakeDoneAt)
	})
}

// TestEraser_BlobRaceKeepsRowAndBlob: a keyed row committed between a pass's
// key read and its DELETE keeps both its row and its blob; a later pass
// collects the key and deletes the blob, then the row.
func TestEraser_BlobRaceKeepsRowAndBlob(t *testing.T) {
	for name, raceCall := range map[string]int{"first pass": 1, "settle pass": 2} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t, 10*time.Minute)
			r.lake.rows = []fakeRow{{subjS, eraseFrom.Add(time.Hour), "k1"}}
			r.lake.onBlobKeys = func(call int) {
				if call == raceCall {
					r.lake.set(func(f *fakeLake) { f.rows = append(f.rows, fakeRow{subjS, eraseFrom.Add(2 * time.Hour), "k9"}) })
				}
			}
			saveErasure(t, r.db, Erasure{Subject: subjS, From: timePtr(eraseFrom), ConfirmedAt: eraseT0})

			_, err := r.step(t, subjS)
			require.NoError(t, err)
			if raceCall == 2 {
				r.clock.advance(10 * time.Minute)
				x, err := r.step(t, subjS)
				require.Error(t, err, "the surviving row fails the settle recount")
				assert.Nil(t, x.LakeDoneAt)
			}
			assert.Equal(t, []fakeRow{{subjS, eraseFrom.Add(2 * time.Hour), "k9"}}, r.lake.snapshot().rows,
				"the row whose key was not collected survives")
			assert.NotContains(t, r.blobs.deletedKeys(), "k9", "and so does its blob")

			r.clock.advance(10 * time.Minute)
			x, err := r.step(t, subjS)
			require.NoError(t, err)
			require.NotNil(t, x.LakeDoneAt)
			assert.Equal(t, []string{"k1", "k9"}, r.blobs.deletedKeys(), "the next pass deletes its blob")
			assert.Empty(t, r.lake.snapshot().rows)
		})
	}
}

// TestEraser_LateRowsAfterLakeDone: rows that land after lake_done_at are
// deleted while waiting for dq, and rows that land after the rewrite make the
// physical stage delete them and rewrite again before physical_done_at.
func TestEraser_LateRowsAfterLakeDone(t *testing.T) {
	r := newRig(t, 10*time.Minute)
	saveErasure(t, r.db, lakeDone(subjS))
	createDQTable(t, r.db)
	markDQ(t, r.db, subjS, nil)
	r.lake.set(func(f *fakeLake) {
		f.rows = []fakeRow{{subjS, eraseFrom.Add(5 * time.Hour), "k5"}, {subjS, eraseFrom.Add(-time.Hour), "k0"}}
		f.rewriteOut = []string{"/lake/a.parquet"}
	})
	lateBefore := counterValue(t, eraseLateRowsTotal)

	x, err := r.step(t, subjS)
	require.NoError(t, err)
	assert.Equal(t, []fakeRow{{subjS, eraseFrom.Add(-time.Hour), "k0"}}, r.lake.snapshot().rows, "deleted while dq is not done")
	assert.Equal(t, []string{"k5"}, r.blobs.deletedKeys())
	assert.Nil(t, x.RewriteDoneAt)
	assert.InDelta(t, 1, counterValue(t, eraseLateRowsTotal)-lateBefore, 0)

	markDQ(t, r.db, subjS, timePtr(eraseT0))
	x, err = r.step(t, subjS)
	require.NoError(t, err)
	require.NotNil(t, x.RewriteDoneAt)
	assert.Nil(t, x.PhysicalDoneAt, "FilesReleased false")

	// A row lands after the rewrite; the replaced files are released anyway.
	r.clock.advance(time.Hour)
	r.lake.set(func(f *fakeLake) {
		f.rows = append(f.rows, fakeRow{subjS, eraseFrom.Add(6 * time.Hour), "k6"})
		f.released = true
		f.rewriteOut = []string{"/lake/b.parquet"}
	})
	x, err = r.step(t, subjS)
	require.NoError(t, err)
	assert.Nil(t, x.PhysicalDoneAt, "physical done waits for the late row's own rewrite")
	assert.Nil(t, x.RewriteDoneAt, "the rewrite is run again")
	assert.Nil(t, pendingFor(t, r.db, subjS).RewriteDoneAt, "and that is saved")
	assert.Equal(t, []fakeRow{{subjS, eraseFrom.Add(-time.Hour), "k0"}}, r.lake.snapshot().rows)
	assert.Equal(t, []string{"k5", "k6"}, r.blobs.deletedKeys())
	assert.Len(t, r.lake.snapshot().rewriteTables, 1)

	r.lake.set(func(f *fakeLake) { f.released = false })
	x, err = r.step(t, subjS)
	require.NoError(t, err)
	assert.Len(t, r.lake.snapshot().rewriteTables, 2, "a fresh rewrite over the files the late row landed in")
	require.NotNil(t, x.RewriteDoneAt)
	assert.True(t, r.clock.now().Equal(*x.RewriteDoneAt))
	assert.Equal(t, []string{"/lake/a.parquet", "/lake/b.parquet"}, storedPaths(t, r.db, subjS), "both rewrites' files are tracked")
	assert.Nil(t, x.PhysicalDoneAt)

	r.lake.set(func(f *fakeLake) { f.released = true })
	x, err = r.step(t, subjS)
	require.NoError(t, err)
	require.NotNil(t, x.PhysicalDoneAt)
	calls := r.lake.snapshot().releasedCalls
	assert.Equal(t, []string{"/lake/a.parquet", "/lake/b.parquet"}, calls[len(calls)-1])
	assert.InDelta(t, 2, counterValue(t, eraseLateRowsTotal)-lateBefore, 0)
}

// TestEraser_LateRowsThatStayAreUnsettled: rows found after lake_done_at that
// a re-delete cannot clear fail the step, are counted under lake_recheck, and
// keep the erasure in the unsettled gauge until they are gone.
func TestEraser_LateRowsThatStayAreUnsettled(t *testing.T) {
	r := newRig(t, 10*time.Minute)
	saveErasure(t, r.db, lakeDone(subjS))
	r.lake.set(func(f *fakeLake) { f.extraCount = 1 })

	before := stepErrors(t, "lake_recheck")
	x, err := r.step(t, subjS)
	require.Error(t, err)
	assert.ErrorIs(t, err, errLateRows)
	assert.Nil(t, x.RewriteDoneAt)
	assert.InDelta(t, 1, stepErrors(t, "lake_recheck")-before, 0)

	r.e.tick(context.Background())
	assert.InDelta(t, (2 * time.Hour).Seconds(), gaugeValue(t, eraseOldestUnsettledSeconds), 0,
		"age since confirmed_at")
	assert.InDelta(t, (2 * time.Hour).Seconds(), gaugeValue(t, eraseOldestPendingSeconds), 0)

	r.lake.set(func(f *fakeLake) { f.extraCount = 0 })
	r.e.tick(context.Background())
	assert.Zero(t, gaugeValue(t, eraseOldestUnsettledSeconds), "settled again")
	assert.InDelta(t, (2 * time.Hour).Seconds(), gaugeValue(t, eraseOldestPendingSeconds), 0, "still not physically done")
}

// TestEraser_UnsettledGauge: an erasure before lake_done_at is unsettled; one
// past it waiting on dq or physical release is not.
func TestEraser_UnsettledGauge(t *testing.T) {
	r := newRig(t, 10*time.Minute)
	saveErasure(t, r.db, lakeDone(subjR)) // confirmed 2h ago, settled
	saveErasure(t, r.db, Erasure{Subject: subjS, From: timePtr(eraseFrom), ConfirmedAt: eraseT0.Add(-time.Hour)})

	r.e.tick(context.Background())
	assert.InDelta(t, time.Hour.Seconds(), gaugeValue(t, eraseOldestUnsettledSeconds), 0, "S has not passed its settle pass")
	assert.InDelta(t, (2 * time.Hour).Seconds(), gaugeValue(t, eraseOldestPendingSeconds), 0)

	r.clock.advance(10 * time.Minute)
	r.e.tick(context.Background())
	require.NotNil(t, pendingFor(t, r.db, subjS).LakeDoneAt)
	assert.Zero(t, gaugeValue(t, eraseOldestUnsettledSeconds))
}

// TestEraser_PhysicalScansWaitForRetention: the catalog scans start only at
// rewrite_done_at + SnapshotRetention, while the late-rows recount runs on
// every tick.
func TestEraser_PhysicalScansWaitForRetention(t *testing.T) {
	r := newRig(t, 10*time.Minute)
	r.e.cfg.SnapshotRetention = 72 * time.Hour
	saveErasure(t, r.db, lakeDone(subjS))
	createDQTable(t, r.db)
	markDQ(t, r.db, subjS, timePtr(eraseT0))
	r.lake.set(func(f *fakeLake) {
		f.rewriteOut = []string{"/lake/a.parquet"}
		f.released = true
	})

	x, err := r.step(t, subjS)
	require.NoError(t, err)
	require.NotNil(t, x.RewriteDoneAt)
	assert.Nil(t, x.PhysicalDoneAt)
	assert.Empty(t, r.lake.snapshot().releasedCalls, "nothing can be released before retention")

	r.clock.advance(72*time.Hour - time.Second)
	counts := r.lake.snapshot().countCalls
	x, err = r.step(t, subjS)
	require.NoError(t, err)
	assert.Nil(t, x.PhysicalDoneAt)
	assert.Empty(t, r.lake.snapshot().releasedCalls)
	assert.Greater(t, r.lake.snapshot().countCalls, counts, "the late-rows recount still runs")

	r.clock.advance(time.Second)
	x, err = r.step(t, subjS)
	require.NoError(t, err)
	require.NotNil(t, x.PhysicalDoneAt)
	assert.Equal(t, [][]string{{"/lake/a.parquet"}}, r.lake.snapshot().releasedCalls)

	t.Run("a late row during the wait restarts the clock", func(t *testing.T) {
		r := newRig(t, 10*time.Minute)
		r.e.cfg.SnapshotRetention = 72 * time.Hour
		saveErasure(t, r.db, lakeDone(subjS))
		createDQTable(t, r.db)
		markDQ(t, r.db, subjS, timePtr(eraseT0))
		r.lake.set(func(f *fakeLake) { f.released = true })
		x, err := r.step(t, subjS)
		require.NoError(t, err)
		require.NotNil(t, x.RewriteDoneAt)

		r.clock.advance(time.Hour)
		r.lake.set(func(f *fakeLake) { f.rows = []fakeRow{{subjS, eraseFrom.Add(time.Hour), ""}} })
		x, err = r.step(t, subjS)
		require.NoError(t, err)
		assert.Nil(t, x.RewriteDoneAt)
		assert.Empty(t, r.lake.snapshot().rows)

		x, err = r.step(t, subjS)
		require.NoError(t, err)
		require.NotNil(t, x.RewriteDoneAt)
		assert.True(t, eraseT0.Add(time.Hour).Equal(*x.RewriteDoneAt))
		r.clock.advance(72*time.Hour - time.Second)
		x, err = r.step(t, subjS)
		require.NoError(t, err)
		assert.Nil(t, x.PhysicalDoneAt, "72h from the second rewrite, not the first")
		r.clock.advance(time.Second)
		x, err = r.step(t, subjS)
		require.NoError(t, err)
		assert.NotNil(t, x.PhysicalDoneAt)
	})
}

func TestEraser_RewriteWaitsForDQ(t *testing.T) {
	r := newRig(t, 10*time.Minute)
	r.lake.rewriteOut = []string{"/lake/main/raw_events/ducklake-a.parquet", "/lake/main/raw_events/ducklake-b-delete.parquet"}
	saveErasure(t, r.db, lakeDone(subjS))

	x, err := r.step(t, subjS)
	require.NoError(t, err, "a missing meta.dq_erasures means dq is not done yet")
	assert.Nil(t, x.RewriteDoneAt)
	assert.Empty(t, r.lake.snapshot().rewriteTables)

	createDQTable(t, r.db)
	markDQ(t, r.db, subjR, timePtr(eraseT0))
	markDQ(t, r.db, subjS, nil)
	x, err = r.step(t, subjS)
	require.NoError(t, err)
	assert.Nil(t, x.RewriteDoneAt, "dq row without done_at, and another car's done row, are not done")
	assert.Empty(t, r.lake.snapshot().rewriteTables)

	markDQ(t, r.db, subjS, timePtr(eraseT0))
	x, err = r.step(t, subjS)
	require.NoError(t, err)
	assert.Equal(t, [][]string{lake.EraseTables}, r.lake.snapshot().rewriteTables)
	require.NotNil(t, x.RewriteDoneAt)
	assert.True(t, eraseT0.Equal(*x.RewriteDoneAt))
	assert.Equal(t, r.lake.rewriteOut, storedPaths(t, r.db, subjS), "replaced paths are persisted")
	require.NotNil(t, pendingFor(t, r.db, subjS).RewriteDoneAt)

	_, err = r.step(t, subjS)
	require.NoError(t, err)
	assert.Len(t, r.lake.snapshot().rewriteTables, 1, "the rewrite runs once")
}

func TestEraser_DQReadErrorIsNotNotDone(t *testing.T) {
	r := newRig(t, 10*time.Minute)
	saveErasure(t, r.db, lakeDone(subjS))
	_, err := r.db.ExecContext(context.Background(), `CREATE TABLE meta.dq_erasures (subject VARCHAR, finished TIMESTAMPTZ)`)
	require.NoError(t, err)

	before := stepErrors(t, "rewrite")
	x, err := r.step(t, subjS)
	require.Error(t, err, "only the missing-table error means not done")
	assert.Nil(t, x.RewriteDoneAt)
	assert.Empty(t, r.lake.snapshot().rewriteTables)
	assert.InDelta(t, 1, stepErrors(t, "rewrite")-before, 0)
}

func TestEraser_RewritePartialFailureKeepsPaths(t *testing.T) {
	r := newRig(t, 10*time.Minute)
	saveErasure(t, r.db, lakeDone(subjS))
	createDQTable(t, r.db)
	markDQ(t, r.db, subjS, timePtr(eraseT0))
	r.lake.set(func(f *fakeLake) {
		f.rewriteOut = []string{"/lake/p1.parquet"}
		f.rewriteErr = errors.New("TransactionContext Error: conflict")
	})

	before := stepErrors(t, "rewrite")
	x, err := r.step(t, subjS)
	require.Error(t, err)
	assert.Nil(t, x.RewriteDoneAt)
	assert.Equal(t, []string{"/lake/p1.parquet"}, storedPaths(t, r.db, subjS), "the partial set is kept")
	assert.InDelta(t, 1, stepErrors(t, "rewrite")-before, 0)
	assert.Empty(t, r.lake.snapshot().releasedCalls)

	r.lake.set(func(f *fakeLake) {
		f.rewriteOut = []string{"/lake/p2.parquet", "/lake/p3.parquet"}
		f.rewriteErr = nil
	})
	x, err = r.step(t, subjS)
	require.NoError(t, err)
	assert.Len(t, r.lake.snapshot().rewriteTables, 2, "retried on the next step")
	require.NotNil(t, x.RewriteDoneAt)
	want := []string{"/lake/p1.parquet", "/lake/p2.parquet", "/lake/p3.parquet"}
	assert.Equal(t, want, storedPaths(t, r.db, subjS), "earlier paths are never dropped")
	assert.Equal(t, [][]string{want}, r.lake.snapshot().releasedCalls)
	assert.Nil(t, x.PhysicalDoneAt)
}

func TestEraser_PhysicalAfterRelease(t *testing.T) {
	r := newRig(t, 10*time.Minute)
	saveErasure(t, r.db, lakeDone(subjS))
	createDQTable(t, r.db)
	markDQ(t, r.db, subjS, timePtr(eraseT0))
	r.lake.set(func(f *fakeLake) { f.rewriteOut = []string{"/lake/b.parquet", "/lake/a.parquet"} })

	x, err := r.step(t, subjS)
	require.NoError(t, err)
	require.NotNil(t, x.RewriteDoneAt)
	assert.Nil(t, x.PhysicalDoneAt, "FilesReleased false")
	assert.Equal(t, [][]string{{"/lake/a.parquet", "/lake/b.parquet"}}, r.lake.snapshot().releasedCalls)

	r.lake.set(func(f *fakeLake) { f.released, f.inlined = true, 2 })
	x, err = r.step(t, subjS)
	require.NoError(t, err)
	assert.Nil(t, x.PhysicalDoneAt, "deleted inlined rows remain")
	require.NotNil(t, pendingFor(t, r.db, subjS))

	r.lake.set(func(f *fakeLake) { f.inlined = 0 })
	r.clock.advance(time.Hour)
	x, err = r.step(t, subjS)
	require.NoError(t, err)
	require.NotNil(t, x.PhysicalDoneAt)
	assert.True(t, r.clock.now().Equal(*x.PhysicalDoneAt))
	assert.Nil(t, pendingFor(t, r.db, subjS), "the erasure leaves Pending")
	assert.Empty(t, storedPaths(t, r.db, subjS), "file rows are dropped once released")
}

func TestEraser_StepErrorKeepsProgress(t *testing.T) {
	r := newRig(t, 10*time.Minute)
	r.lake.rows = []fakeRow{{subjS, eraseFrom.Add(time.Hour), "k1"}}
	saveErasure(t, r.db, Erasure{Subject: subjS, From: timePtr(eraseFrom), ConfirmedAt: eraseT0})
	r.blobs.setErr(errors.New("s3: access denied"))

	before := stepErrors(t, "lake_first")
	x, err := r.step(t, subjS)
	require.Error(t, err)
	assert.NotNil(t, x.WALDoneAt)
	assert.Nil(t, x.LakeFirstAt)
	assert.InDelta(t, 1, stepErrors(t, "lake_first")-before, 0)
	assert.Zero(t, r.lake.snapshot().deleteCalls, "rows stay until their blobs are gone")
	got := pendingFor(t, r.db, subjS)
	require.NotNil(t, got.WALDoneAt, "wal_done_at is kept")
	assert.Nil(t, got.LakeFirstAt)

	r.blobs.setErr(nil)
	x, err = r.step(t, subjS)
	require.NoError(t, err)
	require.NotNil(t, x.LakeFirstAt, "the next Step resumes")
	assert.Equal(t, []string{"k1"}, r.blobs.deletedKeys())
	assert.Empty(t, r.lake.snapshot().rows)
	assert.Equal(t, 1, r.wal.callCount(), "the WAL step is not repeated")
}

func TestEraser_WALSkipCounted(t *testing.T) {
	r := newRig(t, 10*time.Minute)
	r.wal.purged = false
	saveErasure(t, r.db, Erasure{Subject: subjS, From: timePtr(eraseFrom), ConfirmedAt: eraseT0})

	before := counterValue(t, eraseWALSkippedTotal)
	x, err := r.step(t, subjS)
	require.NoError(t, err)
	require.NotNil(t, x.WALDoneAt, "a skipped purge still marks the WAL step done")
	assert.NotNil(t, x.LakeFirstAt)
	assert.InDelta(t, 1, counterValue(t, eraseWALSkippedTotal)-before, 0)
}

func TestEraser_WALErrorStopsStep(t *testing.T) {
	r := newRig(t, 10*time.Minute)
	r.wal.err = errors.New("nats: timeout")
	r.lake.rows = []fakeRow{{subjS, eraseFrom.Add(time.Hour), "k1"}}
	saveErasure(t, r.db, Erasure{Subject: subjS, From: timePtr(eraseFrom), ConfirmedAt: eraseT0})

	before := stepErrors(t, "wal")
	x, err := r.step(t, subjS)
	require.Error(t, err)
	assert.Nil(t, x.WALDoneAt)
	assert.Nil(t, x.LakeFirstAt)
	assert.InDelta(t, 1, stepErrors(t, "wal")-before, 0)
	assert.Empty(t, r.blobs.deletedKeys())
}

// TestEraser_TickRewritesEachCar: every rewrite-ready car runs its own
// RewriteTables right after its own dq read, and stores what it returned.
func TestEraser_TickRewritesEachCar(t *testing.T) {
	r := newRig(t, 10*time.Minute)
	createDQTable(t, r.db)
	saveErasure(t, r.db, lakeDone(subjS))
	rx := lakeDone(subjR)
	rx.ConfirmedAt = rx.ConfirmedAt.Add(time.Minute) // stepped after S
	saveErasure(t, r.db, rx)
	markDQ(t, r.db, subjS, timePtr(eraseT0))
	markDQ(t, r.db, subjR, timePtr(eraseT0))
	saveErasure(t, r.db, Erasure{Subject: "did:dimo:eraser:new", From: timePtr(eraseFrom), ConfirmedAt: eraseT0})
	r.lake.set(func(f *fakeLake) {
		f.rewriteResults = []rewriteResult{{out: []string{"/lake/s-run.parquet"}}, {out: []string{"/lake/r-run.parquet"}}}
	})

	r.e.tick(context.Background())
	assert.Len(t, r.lake.snapshot().rewriteTables, 2, "one rewrite per car")
	for s, want := range map[string]string{subjS: "/lake/s-run.parquet", subjR: "/lake/r-run.parquet"} {
		got := pendingFor(t, r.db, s)
		require.NotNil(t, got)
		assert.NotNil(t, got.RewriteDoneAt, s)
		assert.Equal(t, []string{want}, storedPaths(t, r.db, s))
	}
	assert.NotNil(t, pendingFor(t, r.db, "did:dimo:eraser:new").LakeFirstAt)
	assert.InDelta(t, 3, gaugeValue(t, erasePendingGauge), 0)
	assert.InDelta(t, (2 * time.Hour).Seconds(), gaugeValue(t, eraseOldestPendingSeconds), 0)
}

// TestEraser_DQDoneDuringRewriteGetsOwnRewrite: dq finishing car R while car
// S's rewrite runs must not hand R that rewrite's result: S's replaced set was
// taken before dq deleted R's decoded rows, so R's bytes would stay untracked.
func TestEraser_DQDoneDuringRewriteGetsOwnRewrite(t *testing.T) {
	cases := map[string]rewriteResult{
		"own rewrite fails":    {err: errors.New("TransactionContext Error: conflict")},
		"own rewrite succeeds": {out: []string{"/lake/r-run.parquet"}},
	}
	for name, own := range cases {
		t.Run(name, func(t *testing.T) {
			r := newRig(t, 10*time.Minute)
			createDQTable(t, r.db)
			saveErasure(t, r.db, lakeDone(subjS))
			rx := lakeDone(subjR)
			rx.ConfirmedAt = rx.ConfirmedAt.Add(time.Minute) // stepped after S
			saveErasure(t, r.db, rx)
			markDQ(t, r.db, subjS, timePtr(eraseT0))
			markDQ(t, r.db, subjR, nil) // dq not done for R when the tick starts
			r.lake.set(func(f *fakeLake) {
				f.rewriteResults = []rewriteResult{{out: []string{"/lake/s-run.parquet"}}, own}
				f.onRewrite = func(call int) {
					if call == 1 {
						markDQ(t, r.db, subjR, timePtr(eraseT0)) // dq finishes R mid-rewrite
					}
				}
			})

			r.e.tick(context.Background())
			assert.Len(t, r.lake.snapshot().rewriteTables, 2, "R runs its own rewrite after its own dq read")
			assert.Equal(t, []string{"/lake/s-run.parquet"}, storedPaths(t, r.db, subjS))
			got := pendingFor(t, r.db, subjR)
			require.NotNil(t, got)
			assert.Equal(t, own.out, storedPaths(t, r.db, subjR), "R never gets S's replaced set")
			assert.Equal(t, own.err == nil, got.RewriteDoneAt != nil, "R's rewrite_done_at comes from its own rewrite")
		})
	}
}

func TestEraser_RunPollsAndSteps(t *testing.T) {
	db := openTestDB(t)
	from := eraseFrom
	d := &fakeDirectory{lines: []dirLine{tombLine(1, subjS, "hard")}}
	feed := newFeed(t, db, d, &fakeControl{state: map[string]*control.State{
		subjS: {DID: subjS, Deactivated: true, HardDeleted: true, HardDeletedFrom: &from},
	}})
	lk := &fakeLake{db: db, rows: []fakeRow{{subjS, eraseFrom.Add(time.Hour), "k1"}}}
	blobs := &fakeBlobs{}
	wal := &fakeWAL{purged: true}
	e := New(Config{Interval: 10 * time.Millisecond, Settle: time.Hour}, feed, lk, blobs, wal.purge, zerolog.Nop())

	before := counterValue(t, eraseConfirmedTotal)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- e.Run(ctx) }()
	require.Eventually(t, func() bool {
		x := pendingFor(t, db, subjS)
		return x != nil && x.LakeFirstAt != nil
	}, 10*time.Second, 10*time.Millisecond)
	cancel()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("Run did not stop on cancel")
	}
	assert.InDelta(t, 1, counterValue(t, eraseConfirmedTotal)-before, 0)
	assert.Equal(t, []string{"k1"}, blobs.deletedKeys())
	assert.Equal(t, 1, wal.callCount())
}

func TestEraser_NewRegistersMetrics(t *testing.T) {
	_ = New(Config{}, nil, &fakeLake{}, &fakeBlobs{}, (&fakeWAL{}).purge, zerolog.Nop())
	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)
	names := map[string]bool{}
	for _, f := range families {
		names[f.GetName()] = true
	}
	for _, n := range []string{"din_erase_confirmed_total", "din_erase_step_errors_total", "din_erase_pending",
		"din_erase_oldest_pending_seconds", "din_erase_oldest_unsettled_seconds", "din_erase_late_rows_total",
		"din_erase_wal_skipped_total"} {
		assert.True(t, names[n], "%s not registered", n)
	}
}

// TestEraser_RealLake runs every stage against a real file-catalog lake and a
// filesystem blob store: blobs and rows go, the rewrite's paths are stored,
// and physical done waits for snapshot expiry and file cleanup.
func TestEraser_RealLake(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	dataPath := filepath.Join(dir, "data")
	l, err := lake.Open(ctx, lake.Config{CatalogDSN: filepath.Join(dir, "meta.ducklake"), DataPath: dataPath})
	require.NoError(t, err)
	t.Cleanup(func() { _ = l.Close() })
	db := l.DB()
	require.NoError(t, EnsureTables(ctx, db))
	blobs, err := fsstore.New(filepath.Join(dir, "blobs"))
	require.NoError(t, err)
	for _, k := range []string{"k0", "k1", "k2"} {
		require.NoError(t, blobs.PutObject(ctx, k, []byte(k)))
	}

	ev := func(id, subject string, ts time.Time, key string) cloudevent.StoredEvent {
		return cloudevent.StoredEvent{
			RawEvent: cloudevent.RawEvent{
				CloudEventHeader: cloudevent.CloudEventHeader{
					SpecVersion: cloudevent.SpecVersion, Type: "dimo.status", Subject: subject,
					Source: "0xConn", Producer: "0xDev", ID: id, Time: ts,
				},
				Data: []byte(`{"v":1}`),
			},
			DataIndexKey: key,
		}
	}
	evs := []cloudevent.StoredEvent{
		ev("s-before", subjS, eraseFrom.Add(-time.Hour), "k0"),
		ev("r", subjR, eraseFrom.Add(time.Hour), "k2"),
	}
	for i := range 60 {
		evs = append(evs, ev(fmt.Sprintf("s%d", i), subjS, eraseFrom.Add(time.Hour), "k1"))
	}
	for i := range 300 {
		evs = append(evs, ev(fmt.Sprintf("pad%d", i), "did:dimo:eraser:pad", eraseFrom, ""))
	}
	w, err := l.NewWriter(ctx, lake.RawTable)
	require.NoError(t, err)
	require.NoError(t, w.WriteBundle(ctx, evs))
	require.NoError(t, w.Close())

	saveErasure(t, db, Erasure{Subject: subjS, From: timePtr(eraseFrom), ConfirmedAt: eraseT0})
	clock := &testClock{t: eraseT0}
	e := New(Config{Settle: time.Minute}, nil, l, blobs, (&fakeWAL{purged: true}).purge, zerolog.Nop())
	e.now = clock.now
	step := func() Erasure {
		t.Helper()
		x := pendingFor(t, db, subjS)
		require.NotNil(t, x)
		got, err := e.Step(ctx, *x)
		require.NoError(t, err)
		return got
	}

	x := step()
	require.NotNil(t, x.LakeFirstAt)
	n, err := l.CountSubjectRows(ctx, subjS, timePtr(eraseFrom))
	require.NoError(t, err)
	assert.Zero(t, n)
	_, err = os.Stat(filepath.Join(dir, "blobs", "k1"))
	assert.True(t, os.IsNotExist(err), "the era's blob is deleted")
	for _, k := range []string{"k0", "k2"} {
		_, err = os.Stat(filepath.Join(dir, "blobs", k))
		require.NoError(t, err, "blob %s must stay", k)
	}

	clock.advance(time.Minute)
	x = step()
	require.NotNil(t, x.LakeDoneAt)

	createDQTable(t, db)
	markDQ(t, db, subjS, timePtr(eraseT0))
	x = step()
	require.NotNil(t, x.RewriteDoneAt)
	assert.Nil(t, x.PhysicalDoneAt, "the replaced files are still in the catalog")
	paths := storedPaths(t, db, subjS)
	require.NotEmpty(t, paths)
	assert.Positive(t, subjectRowsIn(t, db, subjS, paths), "the stored paths hold the erased rows")

	m := lake.NewMaintainer(l, lake.MaintConfig{SnapshotKeep: time.Nanosecond, FileCleanupGrace: -time.Second}, zerolog.Nop())
	require.NoError(t, m.Cycle(ctx))
	x = step()
	require.NotNil(t, x.PhysicalDoneAt)
	assert.Nil(t, pendingFor(t, db, subjS))

	var parquet []string
	require.NoError(t, filepath.WalkDir(dataPath, func(p string, d os.DirEntry, err error) error {
		if err == nil && !d.IsDir() && strings.HasSuffix(p, ".parquet") {
			parquet = append(parquet, p)
		}
		return nil
	}))
	assert.Zero(t, subjectRowsIn(t, db, subjS, parquet, eraseFrom), "no data file holds an erased row")
	var kept int
	require.NoError(t, db.QueryRowContext(ctx, `SELECT count(*) FROM lake.raw_events WHERE subject = ?`, subjS).Scan(&kept))
	assert.Equal(t, 1, kept, "the row before the era stays")
}

// subjectRowsIn counts the subject's rows in the given data files (delete files
// and missing files skipped), optionally only at or after from[0].
func subjectRowsIn(t *testing.T, db *sql.DB, subject string, files []string, from ...time.Time) int {
	t.Helper()
	total := 0
	for _, f := range files {
		if strings.HasSuffix(f, "-delete.parquet") {
			continue
		}
		if _, err := os.Stat(f); err != nil {
			continue
		}
		q := fmt.Sprintf(`SELECT count(*) FROM read_parquet('%s') WHERE subject = ?`, strings.ReplaceAll(f, "'", "''"))
		args := []any{subject}
		if len(from) > 0 {
			q += ` AND "time" >= ?`
			args = append(args, from[0])
		}
		var n int
		require.NoError(t, db.QueryRowContext(context.Background(), q, args...).Scan(&n))
		total += n
	}
	return total
}

// TestEraser_DQLagPastSnapshotKeep: dq finishes only after snapshot expiry has
// moved a file din's DELETE ended whole into scheduled-for-deletion (still on
// disk within the cleanup grace). The rewrite must track it, so physical done
// waits for cleanup instead of being set with the erased rows on disk.
func TestEraser_DQLagPastSnapshotKeep(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	dataPath := filepath.Join(dir, "data")
	l, err := lake.Open(ctx, lake.Config{CatalogDSN: filepath.Join(dir, "meta.ducklake"), DataPath: dataPath})
	require.NoError(t, err)
	t.Cleanup(func() { _ = l.Close() })
	db := l.DB()
	require.NoError(t, EnsureTables(ctx, db))
	blobs, err := fsstore.New(filepath.Join(dir, "blobs"))
	require.NoError(t, err)
	ev := func(id, subject string, ts time.Time) cloudevent.StoredEvent {
		return cloudevent.StoredEvent{RawEvent: cloudevent.RawEvent{
			CloudEventHeader: cloudevent.CloudEventHeader{SpecVersion: cloudevent.SpecVersion, Type: "dimo.status",
				Subject: subject, Source: "0xConn", Producer: "0xDev", ID: id, Time: ts},
			Data: []byte(`{"v":1}`)}}
	}
	write := func(evs []cloudevent.StoredEvent) {
		w, err := l.NewWriter(ctx, lake.RawTable)
		require.NoError(t, err)
		require.NoError(t, w.WriteBundle(ctx, evs))
		require.NoError(t, w.Close())
	}
	// One bundle of only S's era rows: the DELETE ends that whole file.
	var own, other []cloudevent.StoredEvent
	for i := range 400 {
		own = append(own, ev(fmt.Sprintf("s%d", i), subjS, eraseFrom.Add(time.Hour)))
		other = append(other, ev(fmt.Sprintf("p%d", i), "did:dimo:eraser:pad", eraseFrom))
	}
	write(own)
	write(other)
	onDisk := func() int {
		var parquet []string
		require.NoError(t, filepath.WalkDir(dataPath, func(p string, d os.DirEntry, err error) error {
			if err == nil && !d.IsDir() && strings.HasSuffix(p, ".parquet") {
				parquet = append(parquet, p)
			}
			return nil
		}))
		return subjectRowsIn(t, db, subjS, parquet, eraseFrom)
	}

	saveErasure(t, db, Erasure{Subject: subjS, From: timePtr(eraseFrom), ConfirmedAt: eraseT0})
	clock := &testClock{t: eraseT0}
	e := New(Config{Settle: time.Minute}, nil, l, blobs, (&fakeWAL{purged: true}).purge, zerolog.Nop())
	e.now = clock.now
	step := func() Erasure {
		t.Helper()
		x := pendingFor(t, db, subjS)
		require.NotNil(t, x)
		got, err := e.Step(ctx, *x)
		require.NoError(t, err)
		return got
	}
	step()
	clock.advance(time.Minute)
	require.NotNil(t, step().LakeDoneAt)

	// More than SnapshotKeep passes before dq finishes: expiry schedules the
	// ended file; the cleanup grace keeps it on disk.
	m := lake.NewMaintainer(l, lake.MaintConfig{SnapshotKeep: time.Nanosecond, FileCleanupGrace: time.Hour}, zerolog.Nop())
	require.NoError(t, m.Cycle(ctx))
	var sched int
	require.NoError(t, db.QueryRowContext(ctx,
		`SELECT count(*) FROM __ducklake_metadata_lake.ducklake_files_scheduled_for_deletion`).Scan(&sched))
	require.Positive(t, sched, "the ended file is scheduled, not yet deleted")
	require.Equal(t, 400, onDisk(), "the erased rows are still on disk")

	createDQTable(t, db)
	markDQ(t, db, subjS, timePtr(eraseT0))
	x := step()
	require.NotNil(t, x.RewriteDoneAt)
	paths := storedPaths(t, db, subjS)
	assert.Equal(t, 400, subjectRowsIn(t, db, subjS, paths, eraseFrom), "the stored paths cover the scheduled file")
	assert.Nil(t, x.PhysicalDoneAt, "erased rows still on disk")

	m = lake.NewMaintainer(l, lake.MaintConfig{SnapshotKeep: time.Nanosecond, FileCleanupGrace: -time.Second}, zerolog.Nop())
	require.NoError(t, m.Cycle(ctx))
	x = step()
	require.NotNil(t, x.PhysicalDoneAt)
	assert.Zero(t, onDisk())
}

// TestEraser_RealLakeLateRowsAfterRewrite: rows that commit after the rewrite
// are found by the physical stage's recount once the first rewrite's files are
// released; they are deleted, a second rewrite tracks the files they landed in,
// and physical done waits until no parquet file on disk holds an erased row.
func TestEraser_RealLakeLateRowsAfterRewrite(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	dataPath := filepath.Join(dir, "data")
	l, err := lake.Open(ctx, lake.Config{CatalogDSN: filepath.Join(dir, "meta.ducklake"), DataPath: dataPath})
	require.NoError(t, err)
	t.Cleanup(func() { _ = l.Close() })
	db := l.DB()
	require.NoError(t, EnsureTables(ctx, db))
	blobs, err := fsstore.New(filepath.Join(dir, "blobs"))
	require.NoError(t, err)
	require.NoError(t, blobs.PutObject(ctx, "k-late", []byte("late")))
	ev := func(id, subject string, ts time.Time, key string) cloudevent.StoredEvent {
		return cloudevent.StoredEvent{RawEvent: cloudevent.RawEvent{
			CloudEventHeader: cloudevent.CloudEventHeader{SpecVersion: cloudevent.SpecVersion, Type: "dimo.status",
				Subject: subject, Source: "0xConn", Producer: "0xDev", ID: id, Time: ts},
			Data: []byte(`{"v":1}`)}, DataIndexKey: key}
	}
	// Each bundle mixes S's era rows with padding, so the DELETE leaves a
	// merge-on-read delete file over a data file that still holds S's bytes.
	write := func(prefix string, key string) {
		var evs []cloudevent.StoredEvent
		for i := range 60 {
			evs = append(evs, ev(fmt.Sprintf("%s-s%d", prefix, i), subjS, eraseFrom.Add(time.Hour), key))
		}
		for i := range 300 {
			evs = append(evs, ev(fmt.Sprintf("%s-p%d", prefix, i), "did:dimo:eraser:pad", eraseFrom, ""))
		}
		w, err := l.NewWriter(ctx, lake.RawTable)
		require.NoError(t, err)
		require.NoError(t, w.WriteBundle(ctx, evs))
		require.NoError(t, w.Close())
	}
	onDisk := func() int {
		var parquet []string
		require.NoError(t, filepath.WalkDir(dataPath, func(p string, d os.DirEntry, err error) error {
			if err == nil && !d.IsDir() && strings.HasSuffix(p, ".parquet") {
				parquet = append(parquet, p)
			}
			return nil
		}))
		return subjectRowsIn(t, db, subjS, parquet, eraseFrom)
	}
	release := func() {
		m := lake.NewMaintainer(l, lake.MaintConfig{SnapshotKeep: time.Nanosecond, FileCleanupGrace: -time.Second}, zerolog.Nop())
		require.NoError(t, m.Cycle(ctx))
	}
	write("a", "")

	saveErasure(t, db, Erasure{Subject: subjS, From: timePtr(eraseFrom), ConfirmedAt: eraseT0})
	clock := &testClock{t: eraseT0}
	e := New(Config{Settle: time.Minute}, nil, l, blobs, (&fakeWAL{purged: true}).purge, zerolog.Nop())
	e.now = clock.now
	step := func() Erasure {
		t.Helper()
		x := pendingFor(t, db, subjS)
		require.NotNil(t, x)
		got, err := e.Step(ctx, *x)
		require.NoError(t, err)
		return got
	}
	step()
	clock.advance(time.Minute)
	require.NotNil(t, step().LakeDoneAt)
	createDQTable(t, db)
	markDQ(t, db, subjS, timePtr(eraseT0))
	require.NotNil(t, step().RewriteDoneAt)

	// A slow sink commit lands S's era rows (with a blob) after the rewrite.
	write("late", "k-late")
	release() // the first rewrite's files are gone
	x := step()
	assert.Nil(t, x.PhysicalDoneAt, "the late rows were found")
	assert.Nil(t, x.RewriteDoneAt, "so the rewrite runs again")
	n, err := l.CountSubjectRows(ctx, subjS, timePtr(eraseFrom))
	require.NoError(t, err)
	assert.Zero(t, n, "and they are deleted")
	_, err = os.Stat(filepath.Join(dir, "blobs", "k-late"))
	assert.True(t, os.IsNotExist(err), "with their blob")
	require.Equal(t, 60, onDisk(), "their bytes are still in a data file, masked by a delete file")

	x = step()
	require.NotNil(t, x.RewriteDoneAt)
	assert.Nil(t, x.PhysicalDoneAt, "the second rewrite's files are not released yet")
	assert.Equal(t, 60, subjectRowsIn(t, db, subjS, storedPaths(t, db, subjS), eraseFrom), "the stored paths cover the late rows' file")

	release()
	x = step()
	require.NotNil(t, x.PhysicalDoneAt)
	assert.Zero(t, onDisk(), "no data file holds an erased row")
}
