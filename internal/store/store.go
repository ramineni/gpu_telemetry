// Package store is the pipeline's telemetry database: PostgreSQL tables that
// hold the list of GPUs and their readings.
//
// Collectors write to it with SaveReadings, the retention job trims it with
// DeleteReadingsBefore, and the API gateway reads from it. The tables, keys
// and queries are described in docs/database.md.
package store

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5/pgxpool"
)

// Options configures a TelemetryDB.
type Options struct {
	// URL is a PostgreSQL connection string, such as
	// "postgres://user:password@host:5432/telemetry". It holds the password,
	// so it comes from the environment and is never logged. Errors from this
	// package do not repeat it.
	URL string
	// MaxConns limits connections to the database; default 4. Every
	// connection costs PostgreSQL memory, and the plan budgets about 60 for
	// the whole pipeline (docs/database.md).
	MaxConns int32
	// AppName shows next to each connection in pg_stat_activity, for example
	// "collector".
	AppName string
	// ReadOnly makes every connection refuse writes, whatever the database
	// user is allowed to do. The API gateway sets it, so a bug there cannot
	// change data. It is a second guard next to a read-only database role
	// (docs/database.md, Access).
	ReadOnly bool
}

// TelemetryDB is a pool of connections to the telemetry database. It is safe
// for concurrent use.
type TelemetryDB struct {
	pool *pgxpool.Pool
}

// Open prepares a connection pool. It does not connect, so a collector can
// start before the database does; use Ping to find out whether it is reachable.
func Open(ctx context.Context, opts Options) (*TelemetryDB, error) {
	if opts.URL == "" {
		return nil, errors.New("store: database URL is required")
	}
	if opts.MaxConns < 0 {
		return nil, errors.New("store: MaxConns must not be negative")
	}
	cfg, err := pgxpool.ParseConfig(opts.URL)
	if err != nil {
		// pgx hides the password in this message.
		return nil, fmt.Errorf("store: parse database URL: %w", err)
	}
	cfg.MaxConns = 4
	if opts.MaxConns > 0 {
		cfg.MaxConns = opts.MaxConns
	}
	if opts.AppName != "" {
		cfg.ConnConfig.RuntimeParams["application_name"] = opts.AppName
	}
	if opts.ReadOnly {
		cfg.ConnConfig.RuntimeParams["default_transaction_read_only"] = "on"
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("store: create connection pool: %w", err)
	}
	return &TelemetryDB{pool: pool}, nil
}

// Ping reports whether the database can be reached.
func (db *TelemetryDB) Ping(ctx context.Context) error {
	if err := db.pool.Ping(ctx); err != nil {
		return fmt.Errorf("store: ping database: %w", err)
	}
	return nil
}

// CheckWritable reports whether the database can take writes: it is reachable
// and is not a standby or in read-only mode. A collector uses it to decide
// whether fetching makes sense, because a batch that cannot be saved still
// uses up a delivery attempt, and Ping does not notice a read-only database.
// It writes nothing. A full disk or a missing grant still goes unnoticed; the
// collector's cooldown after failed batches covers those.
func (db *TelemetryDB) CheckWritable(ctx context.Context) error {
	var readOnly string
	if err := db.pool.QueryRow(ctx, "SHOW transaction_read_only").Scan(&readOnly); err != nil {
		return fmt.Errorf("store: check database: %w", err)
	}
	if readOnly != "off" {
		return errors.New("store: database is read-only")
	}
	return nil
}

// Close waits for running queries to finish, then closes every connection.
func (db *TelemetryDB) Close() { db.pool.Close() }
