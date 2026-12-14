// Boot-time PostgreSQL-catalog connection budgeting (scale review #11). The
// DuckDB pool is sized MaxConns = partitions*writerConns+2 (cmd/din lakeConfig)
// and every pooled conn ATTACHes both the ducklake catalog ("lake") and the
// progress side database ("meta") to the SAME Postgres — worst case ~2 libpq
// connections each — so the catalog demand scales linearly with the partition
// count with nothing validating it against the server's max_connections. These
// helpers compute the budget so boot can log it (always) and warn LOUDLY when
// one pod alone would crowd the server.

package lake

import (
	"context"
	"fmt"
)

// CatalogConnBudget returns this pod's worst-case libpq connection demand on
// the catalog Postgres and whether it crosses the warn threshold. podConns is
// (partitions*writerConns + 2) DuckDB conns × 2 attaches (lake + meta). The
// threshold is a heuristic QUARTER share of max_connections: one pod taking
// more leaves too little for the rest of the fleet — ~2 more din replicas, dq's
// read pools, the maintenance pod, and operator/maintenance sessions.
// maxConnections <= 0 means "unknown" and never warns.
func CatalogConnBudget(partitions, writerConns, maxConnections int) (podConns int, warn bool) {
	podConns = (partitions*writerConns + 2) * 2
	warn = maxConnections > 0 && podConns > maxConnections/4
	return podConns, warn
}

// CatalogMaxConnections reads max_connections from the catalog Postgres through
// the attached `meta` database (postgres_query pushes the statement to the
// server verbatim), so the probe needs no extra driver or DSN plumbing. It
// returns 0 for a file catalog — nothing to budget against.
func (l *Lake) CatalogMaxConnections(ctx context.Context) (int, error) {
	if !l.pgCatalog {
		return 0, nil
	}
	var maxConns int
	err := l.db.QueryRowContext(ctx,
		`SELECT max_connections FROM postgres_query('meta',
			'SELECT current_setting(''max_connections'')::int AS max_connections')`).Scan(&maxConns)
	if err != nil {
		return 0, fmt.Errorf("lake: reading catalog max_connections: %w", err)
	}
	return maxConns, nil
}
