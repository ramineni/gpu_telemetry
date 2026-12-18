package main

import (
	"context"
	"errors"
	"flag"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/durationpb"

	"gputelemetry/internal/mq/client"
	mqv1 "gputelemetry/proto/mq/v1"
)

func noEnv(string) string { return "" }

func TestParseConfigDefaultsAndBrokerList(t *testing.T) {
	c, err := parseConfig([]string{"-database-url", "postgres://x", "-broker-addrs", "a:9000, b:9000,,"}, noEnv, io.Discard)
	require.NoError(t, err)
	assert.Equal(t, []string{"a:9000", "b:9000"}, c.BrokerAddrs)
	assert.Equal(t, 100, c.BatchSize)
	assert.Equal(t, 4, c.DatabaseConns)
	assert.Equal(t, ":9100", c.AdminAddr)
	assert.Equal(t, 20*time.Second, c.FetchWait)
}

func TestParseConfigTakesSecretsFromTheEnvironment(t *testing.T) {
	env := map[string]string{"COLLECTOR_DATABASE_URL": "postgres://u:p@db/telemetry", "COLLECTOR_BROKER_DNS": "mq-headless"}
	c, err := parseConfig([]string{"-batch-size", "50"}, func(k string) string { return env[k] }, io.Discard)
	require.NoError(t, err)
	assert.Equal(t, "postgres://u:p@db/telemetry", c.DatabaseURL)
	assert.Equal(t, "mq-headless", c.BrokerDNS)
	assert.Equal(t, 50, c.BatchSize)
}

func TestParseConfigErrors(t *testing.T) {
	ok := []string{"-database-url", "postgres://x", "-broker-dns", "mq"}
	for name, args := range map[string][]string{
		"no database":  {"-broker-dns", "mq"},
		"no brokers":   {"-database-url", "postgres://x"},
		"zero batch":   append([]string{"-batch-size", "0"}, ok...),
		"zero conns":   append([]string{"-database-conns", "0"}, ok...),
		"zero wait":    append([]string{"-fetch-wait", "0s"}, ok...),
		"zero grace":   append([]string{"-shutdown-grace", "0s"}, ok...),
		"unknown flag": append([]string{"-nope"}, ok...),
		"bad duration": append([]string{"-fetch-wait", "soon"}, ok...),
	} {
		_, err := parseConfig(args, noEnv, io.Discard)
		assert.Error(t, err, name)
	}
	_, err := parseConfig([]string{"-h"}, noEnv, io.Discard)
	assert.ErrorIs(t, err, flag.ErrHelp)
}

// Every broker loop asks, once a second each, while the database is down; one
// check a second must be enough. An answer, good or bad, is reused for maxAge.
func TestDatabaseCheckReusesAnAnswerBrieflyThenAsksAgain(t *testing.T) {
	var calls atomic.Int32
	var failing atomic.Bool
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	d := newDatabaseCheck(func(context.Context) error {
		calls.Add(1)
		if failing.Load() {
			return errors.New("connection refused")
		}
		return nil
	}, time.Second, time.Second)
	d.now = func() time.Time { return now }
	ctx := context.Background()

	require.NoError(t, d.check(ctx))
	require.NoError(t, d.check(ctx))
	assert.EqualValues(t, 1, calls.Load(), "the second call reuses the success")

	now = now.Add(2 * time.Second)
	failing.Store(true)
	require.Error(t, d.check(ctx), "an old success is not trusted")
	require.Error(t, d.check(ctx))
	require.Error(t, d.check(ctx))
	assert.EqualValues(t, 2, calls.Load(), "the failure is reused too, so loops do not each ping the database")
	assert.EqualValues(t, 1, d.paused(), "a failed check is reported as paused")

	now = now.Add(time.Second)
	failing.Store(false)
	require.NoError(t, d.check(ctx), "recovery is noticed within maxAge")
	assert.EqualValues(t, 3, calls.Load())
	assert.EqualValues(t, 0, d.paused())
}

// Some failures leave the database answering (a full disk, a missing grant),
// so after a failed batch the gate must close on its own, for longer each
// time, and reopen at once after a batch that saves.
func TestDatabaseCheckClosesAfterAFailedBatchAndBacksOff(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	d := newDatabaseCheck(func(context.Context) error { return nil }, time.Second, 0)
	d.now = func() time.Time { return now }
	ctx := context.Background()
	require.NoError(t, d.check(ctx))

	d.batchFailed()
	require.Error(t, d.check(ctx), "the database answers, but a batch just failed")
	require.NoError(t, d.probe(ctx), "readiness reports the database, not the cooldown")
	now = now.Add(databaseCooldownFirst)
	require.NoError(t, d.check(ctx), "the first cooldown is short")

	d.batchFailed()
	d.batchFailed() // a second batch in flight at the same time counts once
	now = now.Add(databaseCooldownFirst)
	require.Error(t, d.check(ctx), "the second cooldown is twice as long")
	now = now.Add(databaseCooldownFirst)
	require.NoError(t, d.check(ctx))

	for range 10 {
		now = now.Add(databaseCooldownLongest)
		d.batchFailed()
	}
	now = now.Add(databaseCooldownLongest - time.Second)
	require.Error(t, d.check(ctx))
	now = now.Add(time.Second)
	require.NoError(t, d.check(ctx), "the cooldown never exceeds its maximum")

	d.batchFailed()
	d.batchSucceeded()
	require.NoError(t, d.check(ctx), "a batch that saves reopens the gate")
	d.batchFailed()
	now = now.Add(databaseCooldownFirst)
	require.NoError(t, d.check(ctx), "and the next cooldown starts short again")
}

// The metric to alert on: a collector that stays paused is not draining its brokers.
func TestDatabaseCheckReportsWhenFetchingIsPaused(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	var failing atomic.Bool
	d := newDatabaseCheck(func(context.Context) error {
		if failing.Load() {
			return errors.New("database is read-only")
		}
		return nil
	}, time.Second, 0)
	d.now = func() time.Time { return now }
	ctx := context.Background()

	require.NoError(t, d.check(ctx))
	assert.Zero(t, d.paused(), "the database takes writes")

	failing.Store(true)
	require.Error(t, d.check(ctx))
	assert.EqualValues(t, 1, d.paused(), "the database cannot take writes")
	failing.Store(false)
	require.NoError(t, d.check(ctx))
	assert.Zero(t, d.paused(), "and recovers at once")

	d.batchFailed()
	assert.EqualValues(t, 1, d.paused(), "the database answers, but a batch just failed to save")
	now = now.Add(databaseCooldownFirst)
	assert.Zero(t, d.paused(), "the cooldown is over")
}

func TestDatabaseCheckWatchReportsEachBatchResult(t *testing.T) {
	d := newDatabaseCheck(func(context.Context) error { return nil }, time.Second, 0)
	fail := errors.New("disk full")
	var result error
	h := d.watch(func(context.Context, []client.Delivery) error { return result })

	result = fail
	require.ErrorIs(t, h(context.Background(), nil), fail)
	require.Error(t, d.check(context.Background()))
	result = nil
	require.NoError(t, h(context.Background(), nil))
	require.NoError(t, d.check(context.Background()))
}

func TestDatabaseCheckSharesOneCheckBetweenConcurrentCallers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var calls atomic.Int32
		release := make(chan struct{})
		d := newDatabaseCheck(func(context.Context) error { calls.Add(1); <-release; return nil }, time.Second, 0)
		var wg sync.WaitGroup
		for range 10 {
			wg.Go(func() { assert.NoError(t, d.check(context.Background())) })
		}
		synctest.Wait() // all ten are now waiting: one in the check, nine on its answer
		assert.EqualValues(t, 1, calls.Load(), "ten callers must make one check")
		close(release)
		wg.Wait()
		assert.EqualValues(t, 1, calls.Load())
	})
}

func TestDatabaseCheckGivesUpAfterItsTimeout(t *testing.T) {
	d := newDatabaseCheck(func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() }, 50*time.Millisecond, time.Second)
	assert.ErrorIs(t, d.check(context.Background()), context.DeadlineExceeded)
}

// With the database down, the collector must still start, say it is not ready,
// serve metrics, and stop cleanly.
func TestRunWithoutADatabaseStartsReportsNotReadyAndStopsCleanly(t *testing.T) {
	cfg := Config{
		BrokerAddrs: []string{"127.0.0.1:1"}, BrokerPort: "9000",
		DatabaseURL:   "postgres://collector:s3cret@127.0.0.1:1/telemetry?connect_timeout=1&sslmode=disable",
		DatabaseConns: 2, BatchSize: 10, FetchWait: 100 * time.Millisecond, ShutdownGrace: time.Second,
		AdminAddr: "127.0.0.1:0",
	}
	var logs strings.Builder
	logger := slog.New(slog.NewTextHandler(&logs, nil))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	ready := make(chan string, 1)
	done := make(chan error, 1)
	go func() { done <- run(ctx, cfg, logger, func(addr string) { ready <- addr }) }()
	var admin string
	select {
	case admin = <-ready:
	case err := <-done:
		t.Fatalf("run returned early: %v", err)
	case <-time.After(10 * time.Second):
		t.Fatal("collector did not start")
	}

	get := func(path string) (int, string) {
		t.Helper()
		resp, err := http.Get("http://" + admin + path)
		require.NoError(t, err)
		defer func() { _ = resp.Body.Close() }()
		b, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, string(b)
	}
	code, _ := get("/healthz")
	assert.Equal(t, http.StatusOK, code, "alive")
	code, _ = get("/readyz")
	assert.Equal(t, http.StatusServiceUnavailable, code, "not ready while the database is unreachable")
	_, metrics := get("/metrics")
	assert.Contains(t, metrics, "collector_messages_rejected_total")
	assert.Contains(t, metrics, "mq_client_brokers")

	cancel()
	select {
	case err := <-done:
		assert.NoError(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("collector did not stop")
	}
	assert.NotContains(t, logs.String(), "s3cret", "the database password must never be logged")
}

func TestRunReportsAnUnusableDatabaseURLAndAddressInUse(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	cfg := Config{BrokerAddrs: []string{"a:1"}, DatabaseURL: "postgres://u:p@h/db?sslmode=bogus", DatabaseConns: 1, BatchSize: 1,
		FetchWait: time.Second, ShutdownGrace: time.Second, AdminAddr: "127.0.0.1:0"}
	assert.Error(t, run(context.Background(), cfg, logger, nil))

	cfg.DatabaseURL = "postgres://u:p@127.0.0.1:1/db?sslmode=disable"
	cfg.AdminAddr = "256.0.0.1:1"
	assert.Error(t, run(context.Background(), cfg, logger, nil))
}

// brokerStub is a broker that only counts how often it is asked for messages.
type brokerStub struct {
	mqv1.UnimplementedQueueServiceServer
	fetches atomic.Int32
}

func (b *brokerStub) Fetch(ctx context.Context, _ *mqv1.FetchRequest) (*mqv1.FetchResponse, error) {
	b.fetches.Add(1)
	<-ctx.Done()
	return &mqv1.FetchResponse{LeaseTtl: durationpb.New(time.Second)}, nil
}

func startBrokerStub(t *testing.T) (*brokerStub, string) {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	b := &brokerStub{}
	srv := grpc.NewServer()
	mqv1.RegisterQueueServiceServer(srv, b)
	go func() { _ = srv.Serve(l) }()
	t.Cleanup(srv.Stop)
	return b, l.Addr().String()
}

// A fetched batch uses up a delivery attempt, so while the database is down the
// collector must leave the messages in the broker.
func TestRunDoesNotFetchWhileTheDatabaseIsDown(t *testing.T) {
	broker, addr := startBrokerStub(t)
	cfg := Config{
		BrokerAddrs: []string{addr}, DatabaseConns: 1, BatchSize: 10, FetchWait: time.Second, ShutdownGrace: time.Second,
		DatabaseURL: "postgres://collector:p@127.0.0.1:1/telemetry?connect_timeout=1&sslmode=disable", AdminAddr: "127.0.0.1:0",
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	ready := make(chan string, 1)
	go func() {
		done <- run(ctx, cfg, slog.New(slog.NewTextHandler(io.Discard, nil)), func(a string) { ready <- a })
	}()
	<-ready

	assert.Never(t, func() bool { return broker.fetches.Load() > 0 }, 700*time.Millisecond, 20*time.Millisecond)
	cancel()
	assert.NoError(t, <-done)
}
