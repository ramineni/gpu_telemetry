package main

import (
	"bytes"
	"context"
	"flag"
	"io"
	"log/slog"
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"gputelemetry/internal/store"
	"gputelemetry/internal/store/storetest"
)

func noEnv(string) string { return "" }

func TestParseConfigDefaults(t *testing.T) {
	c, err := parseConfig([]string{"-database-url", "postgres://x"}, noEnv, io.Discard)
	require.NoError(t, err)
	assert.Equal(t, ":8080", c.ListenAddr)
	assert.Equal(t, ":9100", c.AdminAddr)
	assert.Equal(t, 10, c.DatabaseConns)
	assert.Equal(t, 5*time.Second, c.QueryTimeout)
	assert.Equal(t, 32, c.MaxRequests)
}

func TestParseConfigTakesTheDatabaseURLFromTheEnvironment(t *testing.T) {
	env := map[string]string{"GATEWAY_DATABASE_URL": "postgres://u:p@db/telemetry"}
	c, err := parseConfig([]string{"-listen-addr", ":9999"}, func(k string) string { return env[k] }, io.Discard)
	require.NoError(t, err)
	assert.Equal(t, "postgres://u:p@db/telemetry", c.DatabaseURL)
	assert.Equal(t, ":9999", c.ListenAddr)
}

func TestParseConfigErrors(t *testing.T) {
	ok := []string{"-database-url", "postgres://x"}
	for name, args := range map[string][]string{
		"no database":   {},
		"zero conns":    append([]string{"-database-conns", "0"}, ok...),
		"zero timeout":  append([]string{"-query-timeout", "0s"}, ok...),
		"zero grace":    append([]string{"-shutdown-grace", "0s"}, ok...),
		"zero requests": append([]string{"-max-requests", "0"}, ok...),
		"unknown flag":  append([]string{"-nope"}, ok...),
		"bad duration":  append([]string{"-query-timeout", "soon"}, ok...),
		"help is shown": {"-h"},
	} {
		_, err := parseConfig(args, noEnv, io.Discard)
		assert.Error(t, err, name)
	}
	_, err := parseConfig([]string{"-h"}, noEnv, io.Discard)
	assert.ErrorIs(t, err, flag.ErrHelp)
}

func TestPrintOpenAPIWritesTheDocument(t *testing.T) {
	var out bytes.Buffer
	require.NoError(t, printOpenAPI(&out))
	assert.Contains(t, out.String(), "openapi: 3.1.0")
	assert.Contains(t, out.String(), "/api/v1/gpus")
}

// running starts the gateway and returns the API and admin base URLs. The
// gateway stops when the test ends, and the test fails if it stops badly.
func running(t *testing.T, cfg Config, logs io.Writer) (apiURL, adminURL string, stop func() error) {
	t.Helper()
	cfg.ListenAddr, cfg.AdminAddr = "127.0.0.1:0", "127.0.0.1:0"
	cfg.DatabaseConns, cfg.QueryTimeout, cfg.ShutdownGrace = 2, 2*time.Second, time.Second
	ctx, cancel := context.WithCancel(context.Background())
	ready := make(chan [2]string, 1)
	done := make(chan error, 1)
	go func() {
		done <- run(ctx, cfg, slog.New(slog.NewTextHandler(logs, nil)), func(a, b string) { ready <- [2]string{a, b} })
	}()
	var addrs [2]string
	select {
	case addrs = <-ready:
	case err := <-done:
		cancel()
		t.Fatalf("gateway stopped before it was ready: %v", err)
	case <-time.After(10 * time.Second):
		cancel()
		t.Fatal("gateway did not become ready")
	}
	stopped := false
	stop = func() error {
		if stopped {
			return nil
		}
		stopped = true
		cancel()
		return <-done
	}
	t.Cleanup(func() { _ = stop() })
	return "http://" + addrs[0], "http://" + addrs[1], stop
}

func status(t *testing.T, url string) int {
	t.Helper()
	resp, err := http.Get(url)
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, resp.Body)
	return resp.StatusCode
}

func TestGatewayIsReadyAndAnswers503WhenTheDatabaseIsDown(t *testing.T) {
	var logs bytes.Buffer
	const secret = "s3cret-password"
	// Port 1 refuses connections, so this is a database that is down.
	apiURL, adminURL, stop := running(t, Config{DatabaseURL: "postgres://u:" + secret + "@127.0.0.1:1/telemetry"}, &logs)

	assert.Equal(t, http.StatusOK, status(t, adminURL+"/readyz"), "ready, so that clients get a clear 503 and not a refused connection")
	assert.Equal(t, http.StatusOK, status(t, adminURL+"/healthz"))
	assert.Equal(t, http.StatusServiceUnavailable, status(t, apiURL+"/api/v1/gpus"))
	assert.Equal(t, http.StatusOK, status(t, adminURL+"/metrics"))
	assert.Equal(t, http.StatusOK, status(t, apiURL+"/openapi.yaml"))

	require.NoError(t, stop())
	assert.NotContains(t, logs.String(), secret, "the database password is never logged")
}

func TestGatewayServesTheDatabaseAndStopsCleanly(t *testing.T) {
	db := storetest.New(t)
	_, err := db.SaveReadings(context.Background(),
		[]store.GPU{{UUID: "GPU-a", Index: 1, Device: "nvidia1", ModelName: "H100", Hostname: "h", SeenAt: time.Now()}},
		[]store.Reading{{GPUUUID: "GPU-a", MetricName: "M", Timestamp: time.Now(), Value: 1}})
	require.NoError(t, err)

	apiURL, _, stop := running(t, Config{DatabaseURL: db.URL}, io.Discard)
	assert.Equal(t, http.StatusOK, status(t, apiURL+"/api/v1/gpus"))
	assert.Equal(t, http.StatusOK, status(t, apiURL+"/api/v1/gpus/GPU-a/telemetry"))
	assert.Equal(t, http.StatusNotFound, status(t, apiURL+"/api/v1/gpus/GPU-b/telemetry"))
	require.NoError(t, stop())
}

func TestGatewayRefusesToStartWhenAnAddressIsTaken(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer func() { _ = l.Close() }()

	cfg := Config{DatabaseURL: "postgres://u:p@127.0.0.1:1/x", ListenAddr: l.Addr().String(), AdminAddr: "127.0.0.1:0",
		DatabaseConns: 1, QueryTimeout: time.Second, ShutdownGrace: time.Second}
	err = run(context.Background(), cfg, slog.New(slog.DiscardHandler), nil)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "listen")

	cfg.ListenAddr, cfg.AdminAddr = "127.0.0.1:0", l.Addr().String()
	err = run(context.Background(), cfg, slog.New(slog.DiscardHandler), nil)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "listen")
}

func TestGatewayRejectsADatabaseURLItCannotParseWithoutRepeatingIt(t *testing.T) {
	cfg := Config{DatabaseURL: "postgres://u:s3cret@host:notaport/x", ListenAddr: "127.0.0.1:0", AdminAddr: "127.0.0.1:0",
		DatabaseConns: 1, QueryTimeout: time.Second, ShutdownGrace: time.Second}
	err := run(context.Background(), cfg, slog.New(slog.DiscardHandler), nil)
	require.Error(t, err)
	assert.NotContains(t, err.Error(), "s3cret")
}

func TestGatewayConnectsReadOnly(t *testing.T) {
	opts := databaseOptions(Config{DatabaseURL: "postgres://x", DatabaseConns: 7})
	assert.True(t, opts.ReadOnly, "a bug in the gateway must not be able to change data")
	assert.EqualValues(t, 7, opts.MaxConns)
	assert.Equal(t, "gateway", opts.AppName)
}
