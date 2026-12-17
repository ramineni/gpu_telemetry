package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"strings"
	"time"

	"gputelemetry/internal/config"
)

// Config holds the collector's settings. Each is a flag, and can also be set
// with an environment variable named COLLECTOR_ plus the flag name in capitals
// with underscores, for example COLLECTOR_DATABASE_URL. A flag overrides the
// variable.
type Config struct {
	BrokerDNS     string   // headless Service that lists the brokers (Kubernetes)
	BrokerPort    string   // port the brokers listen on
	BrokerAddrs   []string // fixed broker list (local runs); used instead of BrokerDNS
	DatabaseURL   string   // holds the password; never logged
	DatabaseConns int
	BatchSize     int
	FetchWait     time.Duration
	ShutdownGrace time.Duration
	AdminAddr     string
	LogLevel      string
	LogFormat     string
}

func parseConfig(args []string, getenv func(string) string, errOut io.Writer) (Config, error) {
	var c Config
	var addrs string
	fs := flag.NewFlagSet("collector", flag.ContinueOnError)
	fs.SetOutput(errOut)
	fs.StringVar(&c.BrokerDNS, "broker-dns", "", "headless Service name that resolves to every broker (in Kubernetes)")
	fs.StringVar(&c.BrokerPort, "broker-port", "9000", "port the brokers listen on, used with -broker-dns")
	fs.StringVar(&addrs, "broker-addrs", "", "comma-separated broker host:port list, for local runs; replaces -broker-dns")
	fs.StringVar(&c.DatabaseURL, "database-url", "", "PostgreSQL connection URL (required). Prefer the COLLECTOR_DATABASE_URL variable, so that the password stays out of the process list")
	fs.IntVar(&c.DatabaseConns, "database-conns", 4, "most database connections this collector opens")
	fs.IntVar(&c.BatchSize, "batch-size", 100, "most messages fetched from a broker at once")
	fs.DurationVar(&c.FetchWait, "fetch-wait", 20*time.Second, "how long a broker may wait for messages before answering empty")
	fs.DurationVar(&c.ShutdownGrace, "shutdown-grace", 10*time.Second, "how long a batch in progress may finish on shutdown")
	fs.StringVar(&c.AdminAddr, "admin-addr", ":9100", "address for /healthz, /readyz and /metrics")
	fs.StringVar(&c.LogLevel, "log-level", "info", "debug, info, warn or error")
	fs.StringVar(&c.LogFormat, "log-format", "json", "json or text")
	if err := config.Load(fs, "COLLECTOR_", args, getenv); err != nil {
		return Config{}, err
	}
	for _, a := range strings.Split(addrs, ",") {
		if a = strings.TrimSpace(a); a != "" {
			c.BrokerAddrs = append(c.BrokerAddrs, a)
		}
	}
	return c, c.validate()
}

func (c Config) validate() error {
	switch {
	case c.DatabaseURL == "":
		return errors.New("database-url is required")
	case c.BrokerDNS == "" && len(c.BrokerAddrs) == 0:
		return errors.New("one of broker-dns or broker-addrs is required")
	case c.DatabaseConns <= 0 || c.BatchSize <= 0:
		return fmt.Errorf("database-conns and batch-size must be positive")
	case c.FetchWait <= 0 || c.ShutdownGrace <= 0:
		return errors.New("fetch-wait and shutdown-grace must be positive")
	}
	return nil
}
