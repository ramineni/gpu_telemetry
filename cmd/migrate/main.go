// Command migrate creates or upgrades the telemetry database's tables. Run it
// once per install or upgrade, before the collectors and the gateway start. It
// needs a database user that may create tables, which those services do not
// have, and it can safely run again or from several places at once.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"gputelemetry/internal/config"
	"gputelemetry/internal/observability"
	"gputelemetry/internal/store"
)

// Config holds the settings, as flags or MIGRATE_-prefixed environment variables.
type Config struct {
	DatabaseURL string // holds the password; never logged
	Timeout     time.Duration
	LogLevel    string
	LogFormat   string
}

func parseConfig(args []string, getenv func(string) string, errOut io.Writer) (Config, error) {
	var c Config
	fs := flag.NewFlagSet("migrate", flag.ContinueOnError)
	fs.SetOutput(errOut)
	fs.StringVar(&c.DatabaseURL, "database-url", "", "PostgreSQL connection URL of a user that may create tables (required). Prefer the MIGRATE_DATABASE_URL variable")
	fs.DurationVar(&c.Timeout, "timeout", 2*time.Minute, "give up after this long, for example while waiting for the database to start")
	fs.StringVar(&c.LogLevel, "log-level", "info", "debug, info, warn or error")
	fs.StringVar(&c.LogFormat, "log-format", "json", "json or text")
	if err := config.Load(fs, "MIGRATE_", args, getenv); err != nil {
		return Config{}, err
	}
	switch {
	case c.DatabaseURL == "":
		return Config{}, errors.New("database-url is required")
	case c.Timeout <= 0:
		return Config{}, errors.New("timeout must be positive")
	}
	return c, nil
}

func main() {
	cfg, err := parseConfig(os.Args[1:], os.Getenv, os.Stderr)
	if errors.Is(err, flag.ErrHelp) {
		return
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "migrate:", err)
		os.Exit(2)
	}
	logger, err := observability.NewLogger(os.Stderr, cfg.LogLevel, cfg.LogFormat)
	if err != nil {
		fmt.Fprintln(os.Stderr, "migrate:", err)
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	runErr := run(ctx, cfg, logger)
	stop() // not deferred: os.Exit below would skip it
	if runErr != nil {
		logger.Error("migration failed", "error", runErr)
		os.Exit(1)
	}
}

// run applies the migrations, retrying while the database is not reachable yet,
// which is normal when a new install starts everything at once.
func run(ctx context.Context, cfg Config, logger *slog.Logger) error {
	ctx, cancel := context.WithTimeout(ctx, cfg.Timeout)
	defer cancel()
	return store.Migrate(ctx, cfg.DatabaseURL, logger)
}
