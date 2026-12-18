// Command streamer replays recorded GPU readings into the message queue. It
// stands in for the live feed of a real cluster. Run as many as the load
// needs: they split the GPUs between them, so every GPU is sent once, and
// streamers can be added or removed at any time.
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
	"syscall"

	"golang.org/x/sync/errgroup"

	"gputelemetry/internal/mq/client"
	"gputelemetry/internal/observability"
	"gputelemetry/internal/streamer"
	"gputelemetry/internal/version"
)

func main() {
	cfg, err := parseConfig(os.Args[1:], os.Getenv, os.Stderr)
	if errors.Is(err, flag.ErrHelp) {
		return
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "streamer:", err)
		os.Exit(2)
	}
	logger, err := observability.NewLogger(os.Stderr, cfg.LogLevel, cfg.LogFormat)
	if err != nil {
		fmt.Fprintln(os.Stderr, "streamer:", err)
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	runErr := run(ctx, cfg, logger, nil)
	stop() // not deferred: os.Exit below would skip it
	if runErr != nil {
		logger.Error("streamer stopped with an error", "error", runErr)
		os.Exit(1)
	}
}

// run starts the streamer and returns after ctx ends and it has shut down, or
// as soon as something fails. onReady, if set, receives the admin address.
//
// Shutdown: the streamer stops mid-pass, then the connections to the brokers
// close. The streamer keeps nothing on disk, so there is nothing to save.
func run(ctx context.Context, cfg Config, logger *slog.Logger, onReady func(adminAddr string)) (err error) {
	logger.Info("starting streamer", "version", version.String(), "recording", cfg.RecordingPath, "self_id", cfg.SelfID,
		"peer_dns", cfg.PeerDNS, "broker_dns", cfg.BrokerDNS, "broker_addrs", cfg.BrokerAddrs, "interval", cfg.Interval)

	rec, err := loadRecording(cfg.RecordingPath)
	if err != nil {
		return err
	}
	logger.Info("loaded the recording", "gpus", len(rec.GPUs), "readings", rec.Readings())

	selfID, peers := cfg.SelfID, peerFinder(cfg)
	if selfID == "" {
		selfID = aloneID
	}
	reg := observability.NewRegistry()
	var resolver client.Resolver
	if len(cfg.BrokerAddrs) > 0 {
		resolver = client.Static(cfg.BrokerAddrs...)
	} else {
		resolver = client.DNS(cfg.BrokerDNS, cfg.BrokerPort)
	}
	queue, err := client.NewStreamerClient(resolver, client.StreamerClientOptions{Logger: logger, Metrics: client.NewMetrics(reg)})
	if err != nil {
		return fmt.Errorf("create queue client: %w", err)
	}
	defer func() {
		if cerr := queue.Close(); cerr != nil {
			err = errors.Join(err, fmt.Errorf("close queue client: %w", cerr))
		}
	}()
	s, err := streamer.New(rec, peers, queue, streamer.Options{
		SelfID: selfID, Interval: cfg.Interval, BatchSize: cfg.BatchSize, PublishTimeout: cfg.PublishTimeout, HandoffPasses: cfg.HandoffPasses,
		Logger: logger, Metrics: streamer.NewMetrics(reg, len(rec.GPUs)),
	})
	if err != nil {
		return fmt.Errorf("create streamer: %w", err)
	}

	adminListener, err := net.Listen("tcp", cfg.AdminAddr)
	if err != nil {
		return fmt.Errorf("listen on %s: %w", cfg.AdminAddr, err)
	}
	// Ready as soon as the recording is loaded, and not when this streamer is
	// in the peer list: the headless Service lists only ready pods, so a
	// streamer that waited for the list would never get into it.
	handler := observability.AdminHandler(reg, func() error { return nil })

	// Either part stopping ends the other. A shutdown request ends both, and
	// Run returns nil once its pass has stopped.
	group, groupCtx := errgroup.WithContext(ctx)
	group.Go(func() error { return observability.ServeAdmin(groupCtx, adminListener, handler) })
	group.Go(func() error { return s.Run(groupCtx) })
	logger.Info("streamer is ready", "admin", adminListener.Addr().String())
	if onReady != nil {
		onReady(adminListener.Addr().String())
	}
	if err := group.Wait(); err != nil {
		return err
	}
	logger.Info("shut down")
	return nil
}

// loadRecording reads the recording file. The file is part of the image, so a
// problem with it is a mistake in the build and stops the streamer from starting.
func loadRecording(path string) (*streamer.Recording, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("open recording: %w", err)
	}
	defer func() { _ = f.Close() }() // read-only file: a close error loses nothing
	rec, err := streamer.LoadRecording(f)
	if err != nil {
		return nil, fmt.Errorf("load recording %s: %w", path, err)
	}
	return rec, nil
}

// peerFinder returns how this streamer learns who else is running. With no
// peer settings at all it is alone and sends every GPU.
func peerFinder(cfg Config) streamer.PeerFinder {
	switch {
	case len(cfg.PeerAddrs) > 0:
		return streamer.StaticPeers(cfg.PeerAddrs...)
	case cfg.PeerDNS != "":
		return streamer.DNSPeers(cfg.PeerDNS)
	}
	return streamer.StaticPeers(aloneID)
}
