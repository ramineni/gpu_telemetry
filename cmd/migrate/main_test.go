package main

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"gputelemetry/internal/store/storetest"
)

func TestParseConfig(t *testing.T) {
	env := map[string]string{"MIGRATE_DATABASE_URL": "postgres://owner:p@db/telemetry"}
	c, err := parseConfig([]string{"-timeout", "5m"}, func(k string) string { return env[k] }, io.Discard)
	require.NoError(t, err)
	assert.Equal(t, "postgres://owner:p@db/telemetry", c.DatabaseURL)
	assert.Equal(t, 5*time.Minute, c.Timeout)

	noEnv := func(string) string { return "" }
	_, err = parseConfig(nil, noEnv, io.Discard)
	assert.ErrorContains(t, err, "database-url")
	_, err = parseConfig([]string{"-database-url", "x", "-timeout", "0s"}, noEnv, io.Discard)
	assert.ErrorContains(t, err, "timeout")
}

func TestRunFailsWithinTheTimeoutWhenTheDatabaseIsDown(t *testing.T) {
	cfg := Config{DatabaseURL: "postgres://owner:s3cret@127.0.0.1:1/telemetry?connect_timeout=1&sslmode=disable", Timeout: 3 * time.Second}
	start := time.Now()
	err := run(context.Background(), cfg, slog.New(slog.NewTextHandler(io.Discard, nil)))
	require.Error(t, err)
	assert.Less(t, time.Since(start), 10*time.Second)
	assert.NotContains(t, err.Error(), "s3cret")
}

// A new install starts the database and the migration together; the migration
// must wait for it, not fail on the first refused connection.
func TestWaitUntilReachableRetriesUntilTheDatabaseAnswers(t *testing.T) {
	tests := map[string]struct {
		failures int
		wantErr  bool
	}{
		"up at once":           {failures: 0},
		"up after three tries": {failures: 3},
		"never up":             {failures: 1 << 30, wantErr: true},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) { // fake time: the waits cost nothing
				ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
				defer cancel()
				tries := 0
				ping := func(context.Context) error {
					if tries++; tries <= tc.failures {
						return errors.New("connection refused")
					}
					return nil
				}
				err := waitUntilReachable(ctx, ping, slog.New(slog.DiscardHandler), waitFirst, waitLongest)
				if tc.wantErr {
					require.ErrorContains(t, err, "connection refused", "the cause stays visible")
					assert.Greater(t, tries, 3)
					return
				}
				require.NoError(t, err)
				assert.Equal(t, tc.failures+1, tries)
			})
		})
	}
}

// storetest.New has already migrated its schema, so this is the "run it again" case.
func TestRunSucceedsOnAnUpToDateDatabase(t *testing.T) {
	d := storetest.New(t)
	cfg := Config{DatabaseURL: d.URL, Timeout: 30 * time.Second}
	require.NoError(t, run(context.Background(), cfg, slog.New(slog.NewTextHandler(io.Discard, nil))))
	assert.Zero(t, d.Count(t, "gpus"))
}
