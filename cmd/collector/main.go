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

	"github.com/prometheus/client_golang/prometheus"
	"golang.org/x/sync/singleflight"

	"gputelemetry/internal/collector"
	"gputelemetry/internal/mq/client"
	"gputelemetry/internal/observability"
	"gputelemetry/internal/store"
	"gputelemetry/internal/version"
)

// databaseCheckTimeout limits one check of the database.
const databaseCheckTimeout = 2 * time.Second

// The gate closes for databaseCooldownFirst after a batch fails to save, doubling
// with each further failure up to databaseCooldownLongest. The check of the
// database catches an unreachable or read-only database; the cooldown covers
// what it cannot see (a full disk, a missing grant, a schema mismatch) by
// spreading out the delivery attempts those failures use up. Ten attempts then
// take minutes, not seconds, which is time to notice collector_save_errors_total.
const (
	databaseCooldownFirst   = time.Second
	databaseCooldownLongest = 30 * time.Second
)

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
	database := newDatabaseCheck(db.CheckWritable, databaseCheckTimeout, databaseCheckAge)

	reg := observability.NewRegistry()
	reg.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{
		Name: "collector_fetching_paused",
		Help: "1 while the collector does not fetch, because the database cannot take writes or a batch just failed to save.",
	}, database.paused))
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
		// on a message after ten. Not fetching while the database cannot take
		// writes, or while saves keep failing, keeps an outage from using them up.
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
			observability.AdminHandler(reg, func() error { return database.probe(context.Background()) }))
	}()

	runCtx, stopRun := context.WithCancel(ctx)
	defer stopRun()
	queueDone := make(chan error, 1)
	go func() { queueDone <- queue.Run(runCtx, database.watch(saver.HandleBatch)) }()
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

// databaseCheck decides whether the collector may fetch. It asks the database
// whether it can take writes, and remembers the answer for a short time, a
// failure as well as a success: several broker loops ask at once and again
// every second while the database is down, and one check a second is enough.
// Concurrent callers share one check.
//
// It also hears how batches end (watch). After a batch fails to save it keeps
// the gate closed for a cooldown that grows with repeated failures, even if
// the database answers, because some failures leave it answering.
type databaseCheck struct {
	ping    func(context.Context) error
	timeout time.Duration
	maxAge  time.Duration

	mu          sync.Mutex
	checkedAt   time.Time     // when the last check ended; zero after a batch failed
	checkErr    error         // the last check's answer
	closedUntil time.Time     // the gate stays closed until then
	cooldown    time.Duration // length of the current closure; zero when saves work
	flight      singleflight.Group
	now         func() time.Time
}

func newDatabaseCheck(ping func(context.Context) error, timeout, maxAge time.Duration) *databaseCheck {
	return &databaseCheck{ping: ping, timeout: timeout, maxAge: maxAge, now: time.Now}
}

// check is the gate for fetching. It returns nil if the database can take
// writes and no save failed recently.
func (d *databaseCheck) check(ctx context.Context) error {
	d.mu.Lock()
	until, now := d.closedUntil, d.now()
	d.mu.Unlock()
	if now.Before(until) {
		return fmt.Errorf("a batch failed to save; waiting until %s", until.Format(time.TimeOnly))
	}
	return d.probe(ctx)
}

// probe returns the answer of a check made in the last maxAge, and otherwise
// asks the database. It is what /readyz reports: the database itself, not the
// cooldown.
func (d *databaseCheck) probe(ctx context.Context) error {
	d.mu.Lock()
	if !d.checkedAt.IsZero() && d.now().Sub(d.checkedAt) < d.maxAge {
		err := d.checkErr
		d.mu.Unlock()
		return err
	}
	d.mu.Unlock()
	_, err, _ := d.flight.Do("ping", func() (any, error) {
		// Not tied to the first caller's ctx: others are waiting on this answer.
		pingCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), d.timeout)
		defer cancel()
		err := d.ping(pingCtx)
		d.mu.Lock()
		d.checkedAt, d.checkErr = d.now(), err
		d.mu.Unlock()
		return nil, err
	})
	return err
}

// paused is 1 while the collector is not fetching, because the database cannot
// take writes or a batch just failed to save, and 0 otherwise. It is the
// metric to alert on: a collector that stays paused is not draining its brokers.
func (d *databaseCheck) paused() float64 {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.checkErr != nil || d.now().Before(d.closedUntil) {
		return 1
	}
	return 0
}

// watch wraps the batch handler so that the check hears how each batch ended.
func (d *databaseCheck) watch(h client.Handler) client.Handler {
	return func(ctx context.Context, batch []client.Delivery) error {
		err := h(ctx, batch)
		if err != nil {
			d.batchFailed()
		} else {
			d.batchSucceeded()
		}
		return err
	}
}

// batchFailed closes the gate and forgets the last success. Batches already in
// flight when the gate closed fail together; they count as one failure.
func (d *databaseCheck) batchFailed() {
	d.mu.Lock()
	defer d.mu.Unlock()
	now := d.now()
	d.checkedAt = time.Time{} // ask the database again before the next fetch
	if now.Before(d.closedUntil) {
		return
	}
	d.cooldown = min(max(2*d.cooldown, databaseCooldownFirst), databaseCooldownLongest)
	d.closedUntil = now.Add(d.cooldown)
}

// batchSucceeded opens the gate and resets the cooldown.
func (d *databaseCheck) batchSucceeded() {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.cooldown, d.closedUntil = 0, time.Time{}
}
