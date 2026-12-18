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

	"github.com/cenkalti/backoff/v5"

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
	fs.DurationVar(&c.Timeout, "timeout", 2*time.Minute, "give up after this long in total, including waiting for the database to start")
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

// pingTimeout limits one attempt to reach the database; waitFirst and waitLongest
// are the pause between attempts, which doubles from one to the other.
const (
	pingTimeout = 5 * time.Second
	waitFirst   = 500 * time.Millisecond
	waitLongest = 10 * time.Second
)

// run waits for the database to be reachable, then applies the migrations.
// Waiting is normal when a new install starts everything at once. Only
// reachability is retried: a migration that fails is a real error and stops the
// run, so that nobody waits out the timeout on a broken script. Everything is
// bounded by cfg.Timeout.
func run(ctx context.Context, cfg Config, logger *slog.Logger) error {
	ctx, cancel := context.WithTimeout(ctx, cfg.Timeout)
	defer cancel()
	db, err := store.Open(ctx, store.Options{URL: cfg.DatabaseURL, MaxConns: 1, AppName: "migrate"})
	if err != nil {
		return err // a URL that cannot be parsed will not get better
	}
	defer db.Close()
	if err := waitUntilReachable(ctx, db.Ping, logger, waitFirst, waitLongest); err != nil {
		return err
	}
	return store.Migrate(ctx, cfg.DatabaseURL, logger)
}

// waitUntilReachable calls ping until it succeeds or ctx ends, pausing longer
// after each failure, and logs each failure and the pause that follows.
func waitUntilReachable(ctx context.Context, ping func(context.Context) error, logger *slog.Logger, minWait, maxWait time.Duration) error {
	b := backoff.NewExponentialBackOff()
	b.InitialInterval, b.MaxInterval = minWait, maxWait
	var last error
	_, err := backoff.Retry(ctx, func() (struct{}, error) {
		pingCtx, cancel := context.WithTimeout(ctx, pingTimeout)
		defer cancel()
		last = ping(pingCtx)
		return struct{}{}, last
	},
		backoff.WithBackOff(b),
		backoff.WithMaxElapsedTime(0), // ctx carries the deadline
		backoff.WithNotify(func(err error, wait time.Duration) {
			logger.Warn("database is not reachable yet; trying again", "error", err, "retry_in", wait)
		}))
	if err != nil {
		return fmt.Errorf("wait for database: %w (last attempt: %w)", err, last)
	}
	return nil
}
