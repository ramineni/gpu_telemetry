// Command retention deletes readings older than the retention period. It is
// meant to run hourly as a Kubernetes CronJob and exits when done. A non-zero
// exit means some readings could not be deleted; the next run picks them up,
// and the failed Job is what raises the alert.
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

// Config holds the settings, as flags or RETENTION_-prefixed environment variables.
type Config struct {
	DatabaseURL string // holds the password; never logged
	Retention   time.Duration
	Timeout     time.Duration
	LogLevel    string
	LogFormat   string
}

func parseConfig(args []string, getenv func(string) string, errOut io.Writer) (Config, error) {
	var c Config
	fs := flag.NewFlagSet("retention", flag.ContinueOnError)
	fs.SetOutput(errOut)
	fs.StringVar(&c.DatabaseURL, "database-url", "", "PostgreSQL connection URL (required). Prefer the RETENTION_DATABASE_URL variable")
	fs.DurationVar(&c.Retention, "retention", 24*time.Hour, "how long to keep readings")
	fs.DurationVar(&c.Timeout, "timeout", 10*time.Minute, "stop after this long; the next run continues")
	fs.StringVar(&c.LogLevel, "log-level", "info", "debug, info, warn or error")
	fs.StringVar(&c.LogFormat, "log-format", "json", "json or text")
	if err := config.Load(fs, "RETENTION_", args, getenv); err != nil {
		return Config{}, err
	}
	switch {
	case c.DatabaseURL == "":
		return Config{}, errors.New("database-url is required")
	case c.Retention <= 0 || c.Timeout <= 0:
		return Config{}, errors.New("retention and timeout must be positive")
	}
	return c, nil
}

func main() {
	cfg, err := parseConfig(os.Args[1:], os.Getenv, os.Stderr)
	if errors.Is(err, flag.ErrHelp) {
		return
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "retention:", err)
		os.Exit(2)
	}
	logger, err := observability.NewLogger(os.Stderr, cfg.LogLevel, cfg.LogFormat)
	if err != nil {
		fmt.Fprintln(os.Stderr, "retention:", err)
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	runErr := run(ctx, cfg, logger, time.Now())
	stop() // not deferred: os.Exit below would skip it
	if runErr != nil {
		logger.Error("retention run failed", "error", runErr)
		os.Exit(1)
	}
}

// run deletes the readings that were taken before now minus the retention period.
func run(ctx context.Context, cfg Config, logger *slog.Logger, now time.Time) error {
	ctx, cancel := context.WithTimeout(ctx, cfg.Timeout)
	defer cancel()
	db, err := store.Open(ctx, store.Options{URL: cfg.DatabaseURL, MaxConns: 1, AppName: "retention"})
	if err != nil {
		return fmt.Errorf("open database: %w", err)
	}
	defer db.Close()

	cutoff := now.Add(-cfg.Retention)
	logger.Info("deleting expired readings", "older_than", cutoff.UTC().Format(time.RFC3339), "retention", cfg.Retention)
	start := time.Now()
	deleted, err := db.DeleteReadingsBefore(ctx, cutoff)
	logger.Info("finished deleting expired readings", "deleted", deleted, "took", time.Since(start).Round(time.Millisecond))
	if err != nil {
		return fmt.Errorf("delete expired readings (%d deleted before the failure): %w", deleted, err)
	}
	return nil
}
