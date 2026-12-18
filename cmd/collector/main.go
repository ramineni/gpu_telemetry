// Command collector reads GPU readings from the message queue and saves them
// to the telemetry database. Run as many as the load needs: each one fetches
// from every broker, so collectors can be added or removed at any time.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"golang.org/x/sync/singleflight"

	"gputelemetry/internal/collector"
	"gputelemetry/internal/mq/client"
	"gputelemetry/internal/observability"
	"gputelemetry/internal/store"
	"gputelemetry/internal/version"
)

// databaseCheckTimeout limits one reachability check of the database.
const databaseCheckTimeout = 2 * time.Second

// databaseCheckAge is how long a successful check is trusted. Without it every
// fetch, hundreds a second at peak, would start with a round trip to the database.
const databaseCheckAge = time.Second

func main() {
	cfg, err := parseConfig(os.Args[1:], os.Getenv, os.Stderr)
	if errors.Is(err, flag.ErrHelp) {
		return
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "collector:", err)
		os.Exit(2)
	}
	logger, err := observability.NewLogger(os.Stderr, cfg.LogLevel, cfg.LogFormat)
	if err != nil {
		fmt.Fprintln(os.Stderr, "collector:", err)
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	runErr := run(ctx, cfg, logger, nil)
	stop() // not deferred: os.Exit below would skip it
	if runErr != nil {
		logger.Error("collector stopped with an error", "error", runErr)
		os.Exit(1)
	}
}

// run starts the collector and returns after ctx ends and it has shut down, or
// as soon as something fails. onReady, if set, receives the admin address.
//
// Shutdown order: stop fetching and let batches in progress finish and
// acknowledge, then stop the admin server, and close the database last,
// because the batches need it.
func run(ctx context.Context, cfg Config, logger *slog.Logger, onReady func(adminAddr string)) (err error) {
	logger.Info("starting collector", "version", version.String(), "admin_addr", cfg.AdminAddr,
		"broker_dns", cfg.BrokerDNS, "broker_addrs", cfg.BrokerAddrs, "batch_size", cfg.BatchSize)

	// The pool connects on first use, so the collector starts even if the
	// database is not up yet. It then fetches nothing until the database answers.
	db, err := store.Open(ctx, store.Options{URL: cfg.DatabaseURL, MaxConns: int32(cfg.DatabaseConns), AppName: "collector"})
	if err != nil {
		return fmt.Errorf("open database: %w", err)
	}
	defer db.Close()
	database := newDatabaseCheck(db.Ping, databaseCheckTimeout, databaseCheckAge)

	reg := observability.NewRegistry()
	var resolver client.Resolver
	if len(cfg.BrokerAddrs) > 0 {
		resolver = client.Static(cfg.BrokerAddrs...)
	} else {
		resolver = client.DNS(cfg.BrokerDNS, cfg.BrokerPort)
	}
	queue, err := client.NewCollectorClient(resolver, client.CollectorClientOptions{
		BatchSize:     cfg.BatchSize,
		FetchWait:     cfg.FetchWait,
		ShutdownGrace: cfg.ShutdownGrace,
		// A fetched batch uses up one delivery attempt, and the broker gives up
		// on a message after ten. Not fetching while the database is down keeps
		// an outage from using them up.
		CanFetch: database.check,
		Logger:   logger,
		Metrics:  client.NewMetrics(reg),
	})
	if err != nil {
		return fmt.Errorf("create queue client: %w", err)
	}
	saver := collector.New(db, collector.Options{Logger: logger, Metrics: collector.NewMetrics(reg)})

	adminListener, err := net.Listen("tcp", cfg.AdminAddr)
	if err != nil {
		return fmt.Errorf("listen on %s: %w", cfg.AdminAddr, err)
	}
	adminCtx, stopAdmin := context.WithCancel(context.Background())
	defer stopAdmin()
	adminDone := make(chan error, 1)
	go func() {
		adminDone <- observability.ServeAdmin(adminCtx, adminListener,
			observability.AdminHandler(reg, func() error { return database.check(context.Background()) }))
	}()

	runCtx, stopRun := context.WithCancel(ctx)
	defer stopRun()
	queueDone := make(chan error, 1)
	go func() { queueDone <- queue.Run(runCtx, saver.HandleBatch) }()
	logger.Info("collector is ready", "admin", adminListener.Addr().String())
	if onReady != nil {
		onReady(adminListener.Addr().String())
	}

	// Wait for the first of: a shutdown request, or either part stopping on
	// its own, which only happens on a failure. Then stop the other parts in order.
	var runErr error
	var queueExited, adminExited bool
	select {
	case <-ctx.Done():
		logger.Info("shutting down")
	case err := <-queueDone:
		queueExited, runErr = true, exitedEarly("queue client", err)
	case err := <-adminDone:
		adminExited, runErr = true, exitedEarly("admin server", err)
	}
	stopRun()
	if !queueExited {
		if err := <-queueDone; err != nil {
			runErr = errors.Join(runErr, fmt.Errorf("queue client: %w", err))
		}
	}
	stopAdmin()
	if !adminExited {
		if err := <-adminDone; err != nil {
			runErr = errors.Join(runErr, fmt.Errorf("admin server: %w", err))
		}
	}
	return runErr
}

// exitedEarly describes a part that stopped before shutdown was requested. It
// is a failure even when err is nil, because neither part ever returns on its own.
func exitedEarly(name string, err error) error {
	if err == nil {
		return fmt.Errorf("%s exited before shutdown", name)
	}
	return fmt.Errorf("%s exited before shutdown: %w", name, err)
}

// databaseCheck asks whether the database is reachable, and remembers a
// success for a short time. Failures are not remembered: the next caller asks
// again, so recovery is noticed at once. Concurrent callers share one check.
type databaseCheck struct {
	ping    func(context.Context) error
	timeout time.Duration
	maxAge  time.Duration

	mu     sync.Mutex
	okAt   time.Time
	flight singleflight.Group
	now    func() time.Time
}

func newDatabaseCheck(ping func(context.Context) error, timeout, maxAge time.Duration) *databaseCheck {
	return &databaseCheck{ping: ping, timeout: timeout, maxAge: maxAge, now: time.Now}
}

// check returns nil if the database answered recently, and otherwise asks it.
func (d *databaseCheck) check(ctx context.Context) error {
	d.mu.Lock()
	fresh := d.now().Sub(d.okAt) < d.maxAge
	d.mu.Unlock()
	if fresh {
		return nil
	}
	_, err, _ := d.flight.Do("ping", func() (any, error) {
		// Not tied to the first caller's ctx: others are waiting on this answer.
		pingCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), d.timeout)
		defer cancel()
		if err := d.ping(pingCtx); err != nil {
			return nil, err
		}
		d.mu.Lock()
		d.okAt = d.now()
		d.mu.Unlock()
		return nil, nil
	})
	return err
}
