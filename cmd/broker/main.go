// Command broker runs one message queue broker. Brokers are independent
// shards: they do not talk to each other, and streamers and collectors spread
// themselves across all of them.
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
	"path/filepath"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/keepalive"

	"gputelemetry/internal/mq/broker"
	"gputelemetry/internal/mq/wal"
	"gputelemetry/internal/observability"
	"gputelemetry/internal/version"
	mqv1 "gputelemetry/proto/mq/v1"
)

// maxMessageBytes bounds one gRPC message. A full batch is about 1 MiB.
const maxMessageBytes = 4 << 20

func main() {
	cfg, err := parseConfig(os.Args[1:], os.Getenv, os.Stderr)
	if errors.Is(err, flag.ErrHelp) {
		return
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "broker:", err)
		os.Exit(2)
	}
	logger, err := observability.NewLogger(os.Stderr, cfg.LogLevel, cfg.LogFormat)
	if err != nil {
		fmt.Fprintln(os.Stderr, "broker:", err)
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	runErr := run(ctx, cfg, logger, nil)
	stop() // not deferred: os.Exit below would skip it
	if runErr != nil {
		logger.Error("broker stopped with an error", "error", runErr)
		os.Exit(1)
	}
}

// run starts the broker and returns after ctx ends and it has shut down, or
// as soon as something fails. onReady, if set, receives the addresses that
// the API and admin servers are listening on.
func run(ctx context.Context, cfg Config, logger *slog.Logger, onReady func(grpcAddr, adminAddr string)) (err error) {
	logger.Info("starting broker", "version", version.String(), "data_dir", cfg.DataDir,
		"grpc_addr", cfg.GRPCAddr, "admin_addr", cfg.AdminAddr)

	walOpts := func(dir string, segment, limit int64) wal.Options {
		return wal.Options{Dir: filepath.Join(cfg.DataDir, dir), SegmentBytes: segment, MaxBytes: limit, Logger: logger}
	}
	mainLog, err := wal.Open(walOpts("log", cfg.SegmentBytes, cfg.MaxBytes))
	if err != nil {
		return fmt.Errorf("open message log: %w", err)
	}
	defer func() { err = errors.Join(err, closeLog("message log", mainLog)) }()
	deadLog, err := wal.Open(walOpts("dead", deadSegmentBytes, cfg.DeadMaxBytes))
	if err != nil {
		return fmt.Errorf("open dead-letter log: %w", err)
	}
	defer func() { err = errors.Join(err, closeLog("dead-letter log", deadLog)) }()

	q, err := broker.New(broker.Options{
		Log: mainLog, DeadLetter: deadLog, Logger: logger,
		LeaseTTL: cfg.LeaseTTL, MaxLeased: cfg.MaxLeased, MaxInflight: cfg.MaxInflight, MaxAttempts: cfg.MaxAttempts, MaxFetchWait: cfg.MaxFetchWait,
	})
	if err != nil {
		return err
	}

	reg := observability.NewRegistry()
	reg.MustRegister(broker.NewCollector(q, mainLog, deadLog))
	metrics := observability.NewGRPCMetrics()
	reg.MustRegister(metrics)

	grpcListener, err := net.Listen("tcp", cfg.GRPCAddr)
	if err != nil {
		return fmt.Errorf("listen on %s: %w", cfg.GRPCAddr, err)
	}
	adminListener, err := net.Listen("tcp", cfg.AdminAddr)
	if err != nil {
		_ = grpcListener.Close()
		return fmt.Errorf("listen on %s: %w", cfg.AdminAddr, err)
	}

	// Ready means able to take work. A full broker stays ready: leaving the
	// Service would stop collectors from draining it.
	var shuttingDown atomic.Bool
	ready := func() error {
		if shuttingDown.Load() {
			return errors.New("shutting down")
		}
		select {
		case <-mainLog.Failed():
			return errors.New("log disk failure")
		default:
			return nil
		}
	}

	srv := grpc.NewServer(
		observability.UnaryInterceptors(metrics, logger),
		grpc.MaxRecvMsgSize(maxMessageBytes),
		grpc.MaxSendMsgSize(maxMessageBytes),
		// Clients ping every 30 s to notice dead connections. The default
		// policy answers pings more often than every 5 minutes, or on an
		// idle connection, with "too many pings" and closes the connection.
		grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{MinTime: 10 * time.Second, PermitWithoutStream: true}),
	)
	mqv1.RegisterQueueServiceServer(srv, broker.NewServer(q))
	metrics.InitializeMetrics(srv) // start every series at zero

	adminCtx, stopAdmin := context.WithCancel(context.Background())
	defer stopAdmin()
	serveErr := make(chan error, 2)
	var wg sync.WaitGroup
	wg.Go(func() { serveErr <- fmt.Errorf("gRPC server: %w", srv.Serve(grpcListener)) })
	wg.Go(func() {
		if err := observability.ServeAdmin(adminCtx, adminListener, observability.AdminHandler(reg, ready)); err != nil {
			serveErr <- fmt.Errorf("admin server: %w", err)
		}
	})
	logger.Info("broker is ready", "log_id", q.LogID(), "grpc", grpcListener.Addr().String(), "admin", adminListener.Addr().String())
	if onReady != nil {
		onReady(grpcListener.Addr().String(), adminListener.Addr().String())
	}

	var runErr error
	select {
	case <-ctx.Done():
		logger.Info("shutting down")
	case <-mainLog.Failed():
		runErr = errors.New("message log failed; exiting so the broker restarts and recovers")
	case runErr = <-serveErr:
	}

	// Stop being ready, wake waiting fetches, let running requests finish, then
	// close the logs, which saves acknowledgements. The logs close last, via defer.
	shuttingDown.Store(true)
	q.Close()
	stopped := make(chan struct{})
	go func() { srv.GracefulStop(); close(stopped) }()
	select {
	case <-stopped:
	case <-time.After(cfg.ShutdownTimeout):
		logger.Warn("requests did not finish in time; closing connections", "timeout", cfg.ShutdownTimeout)
		srv.Stop()
		<-stopped
	}
	stopAdmin()
	wg.Wait()
	return runErr
}

func closeLog(name string, l *wal.Log) error {
	if err := l.Close(); err != nil {
		return fmt.Errorf("close %s: %w", name, err)
	}
	return nil
}
