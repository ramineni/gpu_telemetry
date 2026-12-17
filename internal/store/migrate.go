package store

import (
	"context"
	"database/sql"
	"embed"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"

	_ "github.com/jackc/pgx/v5/stdlib" // registers the "pgx" driver for database/sql
	"github.com/pressly/goose/v3"
	"github.com/pressly/goose/v3/lock"
)

//go:embed migrations/*.sql
var migrations embed.FS

// migrationFiles is the embedded folder, so that goose finds the files at the root.
var migrationFiles = func() fs.FS {
	sub, err := fs.Sub(migrations, "migrations")
	if err != nil { // only possible if the embed pattern above is wrong
		panic(err)
	}
	return sub
}()

// Migrate creates or upgrades the tables to the latest version and logs each
// step. It is safe to run more than once, and safe to run from several
// processes at once: they take turns through a PostgreSQL advisory lock.
//
// It needs a database user that may create tables, which the collectors and
// the gateway do not have. Run it once per install or upgrade, from the
// migrate command.
func Migrate(ctx context.Context, databaseURL string, logger *slog.Logger) (err error) {
	db, err := sql.Open("pgx", databaseURL)
	if err != nil {
		return fmt.Errorf("store: open database for migration: %w", err)
	}
	defer func() { err = errors.Join(err, db.Close()) }()

	locker, err := lock.NewPostgresSessionLocker()
	if err != nil {
		return fmt.Errorf("store: create migration lock: %w", err)
	}
	provider, err := goose.NewProvider(goose.DialectPostgres, db, migrationFiles, goose.WithSessionLocker(locker))
	if err != nil {
		return fmt.Errorf("store: prepare migrations: %w", err)
	}
	results, err := provider.Up(ctx)
	for _, r := range results {
		logger.Info("applied migration", "version", r.Source.Version, "file", r.Source.Path, "took", r.Duration)
	}
	if err != nil {
		return fmt.Errorf("store: migrate: %w", err)
	}
	if len(results) == 0 {
		logger.Info("database is up to date")
	}
	return nil
}
