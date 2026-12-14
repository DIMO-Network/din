package erase

import (
	"sync"

	"github.com/prometheus/client_golang/prometheus"
)

// Step labels for din_erase_step_errors_total.
const (
	stepPoll       = "poll"
	stepPending    = "pending"
	stepWAL        = "wal"
	stepLakeFirst  = "lake_first"
	stepLakeSettle = "lake_settle"
	// stepLakeRecheck: the recount (and re-delete) of raw rows after
	// lake_done_at.
	stepLakeRecheck = "lake_recheck"
	stepRewrite     = "rewrite"
	stepPhysical    = "physical"
	stepSave        = "save"
)

// The din_erase_* metrics are eraser-owned. NOT promauto: package erase is
// imported by the din binary in every mode, and only a process that constructs
// an Eraser should export them (same reasoning as lake's
// registerMaintenanceMetrics). Registration happens in registerMetrics, called
// from New only.
var (
	eraseConfirmedTotal = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "din_erase_confirmed_total",
		Help: "Hard-deleted cars the export feed confirmed against /control and recorded in meta.din_erasures.",
	})
	eraseStepErrorsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "din_erase_step_errors_total",
		Help: "Failed eraser steps (poll, pending, wal, lake_first, lake_settle, lake_recheck, rewrite, physical, save); each is retried next tick. poll counts export-feed failures, which hold the cursor and so block every later hard delete.",
	}, []string{"step"})
	erasePendingGauge = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "din_erase_pending",
		Help: "meta.din_erasures rows without physical_done_at, as of the last tick.",
	})
	eraseOldestPendingSeconds = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "din_erase_oldest_pending_seconds",
		Help: "Age (since confirmed_at) of the oldest erasure without physical_done_at, as of the last tick; 0 when none. Physical done waits for LAKE_SNAPSHOT_RETENTION after the rewrite, so this is normally above it.",
	})
	eraseOldestUnsettledSeconds = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "din_erase_oldest_unsettled_seconds",
		Help: "Age (since confirmed_at) of the oldest erasure whose raw rows may still be readable: no lake_done_at yet, or rows found after it that the last tick could not delete. 0 when none.",
	})
	eraseLateRowsTotal = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "din_erase_late_rows_total",
		Help: "Raw rows of an erased era deleted after its settle pass: late sink commits, or events admitted after the WAL purge.",
	})
	eraseWALSkippedTotal = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "din_erase_wal_skipped_total",
		Help: "WAL purges skipped because the subject sanitizes to a different NATS token; the settle pass and the WAL max age cover them.",
	})
)

// registerMetricsOnce guards registerMetrics: tests construct many Erasers and
// duplicate registration would panic.
var registerMetricsOnce sync.Once

// registerMetrics exports the din_erase_* set with the default registry. Every
// step label is initialised to 0 so increase() sees the first error.
func registerMetrics() {
	registerMetricsOnce.Do(func() {
		for _, s := range []string{stepPoll, stepPending, stepWAL, stepLakeFirst, stepLakeSettle, stepLakeRecheck, stepRewrite, stepPhysical, stepSave} {
			eraseStepErrorsTotal.WithLabelValues(s)
		}
		prometheus.MustRegister(eraseConfirmedTotal, eraseStepErrorsTotal, erasePendingGauge,
			eraseOldestPendingSeconds, eraseOldestUnsettledSeconds, eraseLateRowsTotal, eraseWALSkippedTotal)
	})
}
