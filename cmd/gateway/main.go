// Command gateway serves the REST API of the telemetry pipeline: the list of
// GPUs and each GPU's readings, read straight from PostgreSQL. Run two or more
// behind a Service; they keep no state.
//
//	gateway [flags]    serve the API
//	gateway openapi    print the OpenAPI document and exit (make openapi)
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"syscall"

	"gputelemetry/internal/api"
	"gputelemetry/internal/observability"
	"gputelemetry/internal/store"
	"gputelemetry/internal/version"
)

func main() {
	if len(os.Args) == 2 && os.Args[1] == "openapi" {
		if err := printOpenAPI(os.Stdout); err != nil {
			fmt.Fprintln(os.Stderr, "gateway:", err)
			os.Exit(1)
		}
		return
	}
	cfg, err := parseConfig(os.Args[1:], os.Getenv, os.Stderr)
	if errors.Is(err, flag.ErrHelp) {
		return
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "gateway:", err)
		os.Exit(2)
	}
	logger, err := observability.NewLogger(os.Stderr, cfg.LogLevel, cfg.LogFormat)
	if err != nil {
		fmt.Fprintln(os.Stderr, "gateway:", err)
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	runErr := run(ctx, cfg, logger, nil)
	stop() // not deferred: os.Exit below would skip it
	if runErr != nil {
		logger.Error("gateway stopped with an error", "error", runErr)
		os.Exit(1)
	}
}

// printOpenAPI writes the OpenAPI document. It needs no database, because no
// request is served.
func printOpenAPI(w io.Writer) error {
	spec, err := api.New(api.Options{}).OpenAPIYAML()
	if err != nil {
		return fmt.Errorf("build OpenAPI document: %w", err)
	}
	_, err = w.Write(spec)
	return err
}

// run serves the API until ctx ends and returns after shutdown, or as soon as
// something fails. onReady, if set, receives the API and admin addresses.
//
// Shutdown order: stop the API and let requests in progress finish, then stop
// the admin server, and close the database last, because requests use it.
//
// The gateway is ready as soon as it runs, even when the database is down: a
// request then gets a clear 503 from the API, which is better for a client
// than a Service with no pods behind it. The database being down is shown by
// gateway_requests_total{code="503"}.
func run(ctx context.Context, cfg Config, logger *slog.Logger, onReady func(apiAddr, adminAddr string)) error {
	logger.Info("starting gateway", "version", version.String(), "listen_addr", cfg.ListenAddr, "admin_addr", cfg.AdminAddr)

	// The pool connects on first use, so the gateway starts before the
	// database is up. Connections are read-only whatever the user may do.
	db, err := store.Open(ctx, databaseOptions(cfg))
	if err != nil {
		return fmt.Errorf("open database: %w", err)
	}
	defer db.Close()

	reg := observability.NewRegistry()
	handler := api.New(api.Options{
		Reader: db, QueryTimeout: cfg.QueryTimeout, MaxRequests: cfg.MaxRequests, Logger: logger, Metrics: api.NewMetrics(reg),
	}).Handler()

	apiListener, err := net.Listen("tcp", cfg.ListenAddr)
	if err != nil {
		return fmt.Errorf("listen on %s: %w", cfg.ListenAddr, err)
	}
	adminListener, err := net.Listen("tcp", cfg.AdminAddr)
	if err != nil {
		_ = apiListener.Close()
		return fmt.Errorf("listen on %s: %w", cfg.AdminAddr, err)
	}

	adminCtx, stopAdmin := context.WithCancel(context.Background())
	defer stopAdmin()
	adminDone := make(chan error, 1)
	go func() {
		adminDone <- observability.ServeAdmin(adminCtx, adminListener,
			observability.AdminHandler(reg, func() error { return nil }))
	}()
	apiCtx, stopAPI := context.WithCancel(context.Background())
	defer stopAPI()
	apiDone := make(chan error, 1)
	go func() { apiDone <- api.Serve(apiCtx, apiListener, handler, cfg.ShutdownGrace) }()

	logger.Info("gateway is ready", "api", apiListener.Addr().String(), "admin", adminListener.Addr().String())
	if onReady != nil {
		onReady(apiListener.Addr().String(), adminListener.Addr().String())
	}

	// Wait for the first of: a shutdown request, or either server stopping on
	// its own, which only happens on a failure.
	var runErr error
	var apiExited, adminExited bool
	select {
	case <-ctx.Done():
		logger.Info("shutting down")
	case err := <-apiDone:
		apiExited, runErr = true, exitedEarly("API server", err)
	case err := <-adminDone:
		adminExited, runErr = true, exitedEarly("admin server", err)
	}
	stopAPI()
	if !apiExited {
		if err := <-apiDone; err != nil {
			runErr = errors.Join(runErr, fmt.Errorf("API server: %w", err))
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

// databaseOptions is how the gateway connects: with the most connections it
// may open, named in pg_stat_activity, and read-only whatever the database
// user is allowed to do.
func databaseOptions(cfg Config) store.Options {
	return store.Options{URL: cfg.DatabaseURL, MaxConns: int32(cfg.DatabaseConns), AppName: "gateway", ReadOnly: true}
}

// exitedEarly describes a server that stopped before shutdown was requested.
// It is a failure even when err is nil, because neither server returns on its own.
func exitedEarly(name string, err error) error {
	if err == nil {
		return fmt.Errorf("%s exited before shutdown", name)
	}
	return fmt.Errorf("%s exited before shutdown: %w", name, err)
}
