// Package storetest gives tests a real PostgreSQL database to work in.
//
// Tests that use it need a server. Set TELEMETRY_TEST_DATABASE_URL to a
// database that tests may create schemas in, for example
//
//	postgres://postgres:postgres@localhost:5432/postgres?sslmode=disable
//
// When the variable is not set the test is skipped, so plain `go test` works
// without PostgreSQL.
package storetest

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"io"
	"log/slog"
	"net/url"
	"os"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"gputelemetry/internal/store"
)

// Env is the environment variable that holds the test server's URL.
const Env = "TELEMETRY_TEST_DATABASE_URL"

// Database is a migrated telemetry database in a schema of its own, removed
// when the test ends. Tests can run in parallel without seeing each other's rows.
type Database struct {
	*store.TelemetryDB
	// Pool reads the tables directly, so a test can check what was saved
	// without trusting the code under test.
	Pool *pgxpool.Pool
	// URL connects to the test's schema.
	URL string
}

// New returns a fresh database, or skips the test if no server is configured.
func New(t *testing.T) *Database {
	t.Helper()
	base := os.Getenv(Env)
	if base == "" {
		t.Skipf("%s is not set", Env)
	}
	ctx := context.Background()
	admin, err := pgxpool.New(ctx, base)
	require.NoError(t, err)
	t.Cleanup(admin.Close)

	raw := make([]byte, 6)
	_, err = rand.Read(raw)
	require.NoError(t, err)
	schema := "telemetry_test_" + hex.EncodeToString(raw)
	_, err = admin.Exec(ctx, "CREATE SCHEMA "+schema)
	require.NoError(t, err)
	t.Cleanup(func() { _, _ = admin.Exec(context.Background(), "DROP SCHEMA "+schema+" CASCADE") })

	u, err := url.Parse(base)
	require.NoError(t, err)
	q := u.Query()
	q.Set("search_path", schema)
	u.RawQuery = q.Encode()

	require.NoError(t, store.Migrate(ctx, u.String(), slog.New(slog.NewTextHandler(io.Discard, nil))))
	db, err := store.Open(ctx, store.Options{URL: u.String(), AppName: "storetest"})
	require.NoError(t, err)
	t.Cleanup(db.Close)
	pool, err := pgxpool.New(ctx, u.String())
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	return &Database{TelemetryDB: db, Pool: pool, URL: u.String()}
}

// Count returns the number of rows in table.
func (d *Database) Count(t *testing.T, table string) (n int) {
	t.Helper()
	require.NoError(t, d.Pool.QueryRow(context.Background(), "SELECT count(*) FROM "+table).Scan(&n))
	return n
}
