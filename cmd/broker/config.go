package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"strings"
	"time"
)

// Config holds the broker's settings. Each is a flag, and can also be set with
// an environment variable named MQ_BROKER_ plus the flag name in capitals with
// underscores, for example MQ_BROKER_DATA_DIR. A flag overrides the variable.
type Config struct {
	GRPCAddr        string
	AdminAddr       string
	DataDir         string
	SegmentBytes    int64
	MaxBytes        int64
	DeadMaxBytes    int64
	LeaseTTL        time.Duration
	MaxLeased       int
	MaxInflight     int
	MaxAttempts     int
	MaxFetchWait    time.Duration
	ShutdownTimeout time.Duration
	LogLevel        string
	LogFormat       string
}

// deadSegmentBytes is the segment size of the dead-letter log, which must be
// at most half of its limit.
const deadSegmentBytes = 4 << 20

func parseConfig(args []string, getenv func(string) string, errOut io.Writer) (Config, error) {
	var c Config
	fs := flag.NewFlagSet("broker", flag.ContinueOnError)
	fs.SetOutput(errOut)
	fs.StringVar(&c.GRPCAddr, "grpc-addr", ":9000", "address for the queue API (gRPC)")
	fs.StringVar(&c.AdminAddr, "admin-addr", ":9100", "address for /healthz, /readyz and /metrics")
	fs.StringVar(&c.DataDir, "data-dir", "", "directory for the message log (required)")
	fs.Int64Var(&c.SegmentBytes, "segment-bytes", 16<<20, "size of one log segment file, in bytes")
	fs.Int64Var(&c.MaxBytes, "max-bytes", 1<<30, "disk limit of the message log, in bytes; at least twice segment-bytes")
	fs.Int64Var(&c.DeadMaxBytes, "dead-max-bytes", 64<<20, "disk limit of the dead-letter log, in bytes; at least 8 MiB")
	fs.DurationVar(&c.LeaseTTL, "lease-ttl", 30*time.Second, "how long a collector may hold a message before it is redelivered")
	fs.IntVar(&c.MaxLeased, "max-leased", 50_000, "most messages leased at once")
	fs.IntVar(&c.MaxInflight, "max-inflight-publishes", 64, "most Publish calls handled at once; more are answered RESOURCE_EXHAUSTED")
	fs.IntVar(&c.MaxAttempts, "max-attempts", 10, "deliveries before a message moves to the dead-letter log")
	fs.DurationVar(&c.MaxFetchWait, "max-fetch-wait", 20*time.Second, "longest a Fetch may wait for messages")
	fs.DurationVar(&c.ShutdownTimeout, "shutdown-timeout", 25*time.Second, "how long to wait for requests to finish on shutdown")
	fs.StringVar(&c.LogLevel, "log-level", "info", "debug, info, warn or error")
	fs.StringVar(&c.LogFormat, "log-format", "json", "json or text")

	// Environment first, so that flags given on the command line win.
	var envErr error
	fs.VisitAll(func(f *flag.Flag) {
		name := "MQ_BROKER_" + strings.ToUpper(strings.ReplaceAll(f.Name, "-", "_"))
		if v := getenv(name); v != "" {
			if err := fs.Set(f.Name, v); err != nil {
				envErr = errors.Join(envErr, fmt.Errorf("%s: %w", name, err))
			}
		}
	})
	if envErr != nil {
		return Config{}, envErr
	}
	if err := fs.Parse(args); err != nil {
		return Config{}, err
	}
	return c, c.validate()
}

func (c Config) validate() error {
	switch {
	case c.DataDir == "":
		return errors.New("data-dir is required")
	case c.SegmentBytes <= 0 || c.MaxBytes <= 0:
		return errors.New("segment-bytes and max-bytes must be positive")
	case c.DeadMaxBytes < 2*deadSegmentBytes:
		return fmt.Errorf("dead-max-bytes must be at least %d", 2*deadSegmentBytes)
	case c.LeaseTTL <= 0 || c.MaxFetchWait <= 0 || c.ShutdownTimeout <= 0:
		return errors.New("lease-ttl, max-fetch-wait and shutdown-timeout must be positive")
	case c.MaxLeased <= 0 || c.MaxAttempts <= 0 || c.MaxInflight <= 0:
		return errors.New("max-leased, max-attempts and max-inflight-publishes must be positive")
	}
	return nil
}
