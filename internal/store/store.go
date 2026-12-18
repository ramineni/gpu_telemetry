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

// checkWritableSQL asks, in one round trip, whether transactions are read-only
// and whether this user may do what SaveReadings does. A table that does not
// exist makes has_table_privilege fail, which is also "cannot save".
const checkWritableSQL = `
SELECT current_setting('transaction_read_only'),
       has_table_privilege('gpus', 'INSERT') AND has_table_privilege('gpus', 'UPDATE'),
       has_table_privilege('telemetry', 'INSERT')`

// CheckWritable reports whether SaveReadings can work: the database is
// reachable, is not a standby or in read-only mode, the tables exist and this
// user may write to them. A collector uses it to decide whether fetching makes
// sense, because a batch that cannot be saved still uses up a delivery
// attempt, and Ping does not notice a read-only database or a missing grant.
// It writes nothing. A full disk still goes unnoticed; the collector's
// cooldown after failed batches covers that.
func (db *TelemetryDB) CheckWritable(ctx context.Context) error {
	var readOnly string
	var gpusOK, telemetryOK bool
	if err := db.pool.QueryRow(ctx, checkWritableSQL).Scan(&readOnly, &gpusOK, &telemetryOK); err != nil {
		return fmt.Errorf("store: check database: %w", err)
	}
	switch {
	case readOnly != "off":
		return errors.New("store: database is read-only")
	case !gpusOK || !telemetryOK:
		return errors.New("store: this database user may not write to the gpus and telemetry tables")
	}
	return nil
}

// Close waits for running queries to finish, then closes every connection.
func (db *TelemetryDB) Close() { db.pool.Close() }
