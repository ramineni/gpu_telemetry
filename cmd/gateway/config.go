package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"time"

	"gputelemetry/internal/api"
	"gputelemetry/internal/config"
)

// Config holds the gateway's settings. Each is a flag, and can also be set
// with an environment variable named GATEWAY_ plus the flag name in capitals
// with underscores, for example GATEWAY_DATABASE_URL. A flag overrides the
// variable.
type Config struct {
	ListenAddr    string // address of the REST API
	AdminAddr     string // address of /healthz, /readyz and /metrics
	DatabaseURL   string // holds the password; never logged
	DatabaseConns int
	QueryTimeout  time.Duration
	MaxRequests   int
	ShutdownGrace time.Duration
	LogLevel      string
	LogFormat     string
}

func parseConfig(args []string, getenv func(string) string, errOut io.Writer) (Config, error) {
	var c Config
	fs := flag.NewFlagSet("gateway", flag.ContinueOnError)
	fs.SetOutput(errOut)
	fs.StringVar(&c.ListenAddr, "listen-addr", ":8080", "address the REST API listens on")
	fs.StringVar(&c.AdminAddr, "admin-addr", ":9100", "address for /healthz, /readyz and /metrics")
	fs.StringVar(&c.DatabaseURL, "database-url", "", "PostgreSQL connection URL (required), for a read-only user. Prefer the GATEWAY_DATABASE_URL variable, so that the password stays out of the process list")
	fs.IntVar(&c.DatabaseConns, "database-conns", 10, "most database connections this gateway opens")
	fs.DurationVar(&c.QueryTimeout, "query-timeout", api.DefaultQueryTimeout, "how long one request may wait for the database before it gets 503")
	fs.IntVar(&c.MaxRequests, "max-requests", api.DefaultMaxRequests, "requests worked on at once; more are refused with 503 at once, which bounds memory")
	fs.DurationVar(&c.ShutdownGrace, "shutdown-grace", 10*time.Second, "how long requests in progress may finish on shutdown")
	fs.StringVar(&c.LogLevel, "log-level", "info", "debug, info, warn or error")
	fs.StringVar(&c.LogFormat, "log-format", "json", "json or text")
	if err := config.Load(fs, "GATEWAY_", args, getenv); err != nil {
		return Config{}, err
	}
	return c, c.validate()
}

func (c Config) validate() error {
	switch {
	case c.DatabaseURL == "":
		return errors.New("database-url is required")
	case c.DatabaseConns <= 0:
		return fmt.Errorf("database-conns must be positive")
	case c.QueryTimeout <= 0 || c.ShutdownGrace <= 0:
		return errors.New("query-timeout and shutdown-grace must be positive")
	case c.MaxRequests <= 0:
		return errors.New("max-requests must be positive")
	}
	return nil
}
