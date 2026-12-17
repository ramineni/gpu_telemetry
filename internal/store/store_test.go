package store

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// unreachableURL points at a port where nothing listens.
const unreachableURL = "postgres://collector:s3cret@127.0.0.1:1/telemetry?connect_timeout=1&sslmode=disable"

func TestOpenChecksOptionsWithoutLeakingThePassword(t *testing.T) {
	_, err := Open(context.Background(), Options{})
	assert.ErrorContains(t, err, "URL is required")

	_, err = Open(context.Background(), Options{URL: "postgres://collector:s3cret@localhost/telemetry?sslmode=bogus"})
	require.Error(t, err)
	assert.NotContains(t, err.Error(), "s3cret", "errors must not repeat the password")

	_, err = Open(context.Background(), Options{URL: unreachableURL, MaxConns: -1})
	assert.ErrorContains(t, err, "MaxConns")
}

func TestOpenDoesNotNeedTheDatabaseButPingDoes(t *testing.T) {
	db, err := Open(context.Background(), Options{URL: unreachableURL, AppName: "collector"})
	require.NoError(t, err, "a collector must be able to start before the database")
	defer db.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err = db.Ping(ctx)
	require.Error(t, err)
	assert.NotContains(t, err.Error(), "s3cret")
}

func TestSaveReadingsWithNothingToSaveSkipsTheDatabase(t *testing.T) {
	db, err := Open(context.Background(), Options{URL: unreachableURL})
	require.NoError(t, err)
	defer db.Close()
	n, err := db.SaveReadings(context.Background(), nil, nil)
	assert.NoError(t, err)
	assert.Zero(t, n)
}

func TestMigrateReportsAnUnreachableDatabase(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	err := Migrate(ctx, unreachableURL, slog.New(slog.NewTextHandler(io.Discard, nil)))
	require.Error(t, err)
	assert.NotContains(t, err.Error(), "s3cret")
}

func TestLatestPerGPUKeepsTheNewestAndSortsByUUID(t *testing.T) {
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	in := []GPU{
		{UUID: "GPU-b", Hostname: "old", SeenAt: t0},
		{UUID: "GPU-a", Hostname: "only", SeenAt: t0},
		{UUID: "GPU-b", Hostname: "new", SeenAt: t0.Add(time.Minute)},
		{UUID: "GPU-b", Hostname: "mid", SeenAt: t0.Add(time.Second)},
	}
	orig := append([]GPU(nil), in...)

	got := latestPerGPU(in)
	require.Len(t, got, 2)
	assert.Equal(t, "GPU-a", got[0].UUID)
	assert.Equal(t, "new", got[1].Hostname)
	assert.Equal(t, orig, in, "the caller's slice must not be reordered")
	assert.Empty(t, latestPerGPU(nil))
}

func TestColumnsHaveOneEntryPerRowInEveryArray(t *testing.T) {
	now := time.Now()
	gpus := gpuColumns([]GPU{{UUID: "a", SeenAt: now}, {UUID: "b", SeenAt: now}})
	readings := readingColumns([]Reading{{GPUUUID: "a", Timestamp: now}, {GPUUUID: "b", Timestamp: now}, {GPUUUID: "b", Timestamp: now}})
	assert.Len(t, gpus, 7, "one argument for each placeholder of upsertGPUs")
	assert.Len(t, readings, 7, "one argument for each placeholder of insertReadings")
	assert.Equal(t, []string{"a", "b"}, gpus[0])
	assert.Equal(t, []string{"a", "b", "b"}, readings[0])
}
