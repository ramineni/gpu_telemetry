package main

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"gputelemetry/internal/store"
	"gputelemetry/internal/store/storetest"
)

func TestParseConfig(t *testing.T) {
	noEnv := func(string) string { return "" }
	c, err := parseConfig([]string{"-database-url", "postgres://x"}, noEnv, io.Discard)
	require.NoError(t, err)
	assert.Equal(t, 24*time.Hour, c.Retention)
	assert.Equal(t, 10*time.Minute, c.Timeout)

	c, err = parseConfig([]string{"-retention", "6h"}, func(k string) string {
		return map[string]string{"RETENTION_DATABASE_URL": "postgres://y"}[k]
	}, io.Discard)
	require.NoError(t, err)
	assert.Equal(t, "postgres://y", c.DatabaseURL)
	assert.Equal(t, 6*time.Hour, c.Retention)

	for name, args := range map[string][]string{
		"no database":    nil,
		"zero retention": {"-database-url", "x", "-retention", "0s"},
		"zero timeout":   {"-database-url", "x", "-timeout", "0s"},
	} {
		_, err := parseConfig(args, noEnv, io.Discard)
		assert.Error(t, err, name)
	}
}

func TestRunFailsWhenTheDatabaseIsDown(t *testing.T) {
	cfg := Config{DatabaseURL: "postgres://u:s3cret@127.0.0.1:1/telemetry?connect_timeout=1&sslmode=disable", Retention: time.Hour, Timeout: 5 * time.Second}
	err := run(context.Background(), cfg, slog.New(slog.NewTextHandler(io.Discard, nil)), time.Now())
	require.Error(t, err, "a CronJob must fail, not pass, when it could not delete")
	assert.NotContains(t, err.Error(), "s3cret")

	cfg.DatabaseURL = "postgres://u:p@h/db?sslmode=bogus"
	assert.Error(t, run(context.Background(), cfg, slog.New(slog.NewTextHandler(io.Discard, nil)), time.Now()))
}

func TestRunDeletesOnlyReadingsOlderThanTheRetentionPeriod(t *testing.T) {
	d := storetest.New(t)
	now := time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)
	gpu := store.GPU{UUID: "GPU-a", Device: "nvidia0", ModelName: "H100", Hostname: "h", SeenAt: now}
	reading := func(age time.Duration) store.Reading {
		return store.Reading{GPUUUID: "GPU-a", MetricName: "m", Timestamp: now.Add(-age), Value: 1}
	}
	_, err := d.SaveReadings(context.Background(), []store.GPU{gpu},
		[]store.Reading{reading(25 * time.Hour), reading(24*time.Hour + time.Second), reading(24 * time.Hour), reading(time.Hour)})
	require.NoError(t, err)

	cfg := Config{DatabaseURL: d.URL, Retention: 24 * time.Hour, Timeout: 30 * time.Second}
	require.NoError(t, run(context.Background(), cfg, slog.New(slog.NewTextHandler(io.Discard, nil)), now))
	assert.Equal(t, 2, d.Count(t, "telemetry"), "the reading exactly 24 hours old is kept")
	assert.Equal(t, 1, d.Count(t, "gpus"))
}
