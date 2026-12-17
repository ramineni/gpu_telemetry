package store_test

import (
	"context"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"gputelemetry/internal/store"
	"gputelemetry/internal/store/storetest"
)

var quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

// These tests need a PostgreSQL server; see package storetest.

var t0 = time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)

func gpu(uuid string, seen time.Time) store.GPU {
	return store.GPU{UUID: uuid, Index: 3, Device: "nvidia3", ModelName: "NVIDIA H100 80GB HBM3", Hostname: "host-1", DriverVersion: "535.129.03", SeenAt: seen}
}

func reading(uuid, metric string, at time.Time, v float64) store.Reading {
	return store.Reading{GPUUUID: uuid, MetricName: metric, Timestamp: at, Value: v}
}

func TestMigrateCanRunAgain(t *testing.T) {
	d := storetest.New(t)
	require.NoError(t, store.Migrate(context.Background(), d.URL, quiet))
	assert.Zero(t, d.Count(t, "gpus"))
	assert.Zero(t, d.Count(t, "telemetry"))
}

func TestSaveReadingsStoresTheGPUAndItsReadings(t *testing.T) {
	d := storetest.New(t)
	ctx := context.Background()
	r := reading("GPU-a", "DCGM_FI_DEV_GPU_UTIL", t0, 97)
	r.Pod = "trainer-0"
	n, err := d.SaveReadings(ctx, []store.GPU{gpu("GPU-a", t0)}, []store.Reading{r, reading("GPU-a", "DCGM_FI_DEV_GPU_TEMP", t0, 64.5)})
	require.NoError(t, err)
	assert.Equal(t, 2, n)

	var (
		host, driver string
		first, last  time.Time
	)
	require.NoError(t, d.Pool.QueryRow(ctx, `SELECT hostname, driver_version, first_seen, last_seen FROM gpus WHERE uuid = 'GPU-a'`).
		Scan(&host, &driver, &first, &last))
	assert.Equal(t, "host-1", host)
	assert.Equal(t, "535.129.03", driver)
	assert.True(t, first.Equal(t0) && last.Equal(t0))

	var pod, namespace *string
	var value float64
	require.NoError(t, d.Pool.QueryRow(ctx, `SELECT value, pod, namespace FROM telemetry WHERE metric_name = 'DCGM_FI_DEV_GPU_UTIL'`).Scan(&value, &pod, &namespace))
	assert.Equal(t, 97.0, value)
	require.NotNil(t, pod)
	assert.Equal(t, "trainer-0", *pod)
	assert.Nil(t, namespace, "an empty optional field is stored as NULL")
}

func TestSaveReadingsIgnoresRepeats(t *testing.T) {
	d := storetest.New(t)
	ctx := context.Background()
	gpus := []store.GPU{gpu("GPU-a", t0)}
	batch := []store.Reading{reading("GPU-a", "DCGM_FI_DEV_GPU_UTIL", t0, 97)}

	n, err := d.SaveReadings(ctx, gpus, batch)
	require.NoError(t, err)
	assert.Equal(t, 1, n)

	// A redelivered message, and the same reading twice inside one batch.
	repeat := append([]store.Reading{batch[0], batch[0]}, reading("GPU-a", "DCGM_FI_DEV_GPU_TEMP", t0, 64))
	n, err = d.SaveReadings(ctx, gpus, repeat)
	require.NoError(t, err)
	assert.Equal(t, 1, n, "only the new metric is counted")
	assert.Equal(t, 2, d.Count(t, "telemetry"))
}

func TestSaveReadingsIsAllOrNothing(t *testing.T) {
	d := storetest.New(t)
	// The second reading names a GPU that is not in the batch: a foreign key error.
	_, err := d.SaveReadings(context.Background(), []store.GPU{gpu("GPU-a", t0)},
		[]store.Reading{reading("GPU-a", "m", t0, 1), reading("GPU-missing", "m", t0, 1)})
	require.Error(t, err)
	assert.Zero(t, d.Count(t, "gpus"), "the GPU saved earlier in the transaction was rolled back")
	assert.Zero(t, d.Count(t, "telemetry"))
}

func TestGPUDetailsFollowTheNewestReading(t *testing.T) {
	d := storetest.New(t)
	ctx := context.Background()
	save := func(g store.GPU) {
		t.Helper()
		_, err := d.SaveReadings(ctx, []store.GPU{g}, []store.Reading{reading(g.UUID, "m", g.SeenAt, 1)})
		require.NoError(t, err)
	}
	state := func() (host string, last time.Time) {
		t.Helper()
		require.NoError(t, d.Pool.QueryRow(ctx, `SELECT hostname, last_seen FROM gpus WHERE uuid = 'GPU-a'`).Scan(&host, &last))
		return host, last
	}
	save(gpu("GPU-a", t0))

	moved := gpu("GPU-a", t0.Add(10*time.Second))
	moved.Hostname = "host-2"
	save(moved)
	host, last := state()
	assert.Equal(t, "host-2", host, "new details are saved at once")
	assert.True(t, last.Equal(t0.Add(10*time.Second)))

	stale := gpu("GPU-a", t0.Add(5*time.Second))
	stale.Hostname = "host-old"
	save(stale)
	host, _ = state()
	assert.Equal(t, "host-2", host, "a delayed message does not bring back old details")

	save(func() store.GPU { g := moved; g.SeenAt = t0.Add(20 * time.Second); return g }())
	_, last = state()
	assert.True(t, last.Equal(t0.Add(10*time.Second)), "unchanged details within a minute do not rewrite the row")

	save(func() store.GPU { g := moved; g.SeenAt = t0.Add(90 * time.Second); return g }())
	_, last = state()
	assert.True(t, last.Equal(t0.Add(90*time.Second)), "after a minute last_seen moves on")
}

func TestSaveReadingsAcceptsTheSameGPUTwiceAndNoDriverVersion(t *testing.T) {
	d := storetest.New(t)
	a, b := gpu("GPU-a", t0), gpu("GPU-a", t0.Add(time.Second))
	a.DriverVersion, b.DriverVersion = "", ""
	_, err := d.SaveReadings(context.Background(), []store.GPU{a, b}, []store.Reading{reading("GPU-a", "m", t0, 1)})
	require.NoError(t, err)
	var driver *string
	require.NoError(t, d.Pool.QueryRow(context.Background(), `SELECT driver_version FROM gpus`).Scan(&driver))
	assert.Nil(t, driver)
}

func TestCollectorsSavingTheSameGPUsTogetherDoNotDeadlock(t *testing.T) {
	d := storetest.New(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	uuids := []string{"GPU-a", "GPU-b", "GPU-c", "GPU-d"}
	var wg sync.WaitGroup
	for w := range 8 {
		wg.Go(func() {
			for i := range 25 {
				at := t0.Add(time.Duration(w*100+i) * time.Second)
				var gpus []store.GPU
				var rs []store.Reading
				// Each worker lists the GPUs in a different order.
				for k := range uuids {
					u := uuids[(k+w)%len(uuids)]
					g := gpu(u, at)
					g.Hostname = "host-" + string(rune('a'+w))
					gpus, rs = append(gpus, g), append(rs, reading(u, "m", at, float64(i)))
				}
				if _, err := d.SaveReadings(ctx, gpus, rs); err != nil {
					t.Errorf("worker %d: %v", w, err)
					return
				}
			}
		})
	}
	wg.Wait()
	assert.Equal(t, 4*8*25, d.Count(t, "telemetry"))
}

func TestDeleteReadingsBeforeKeepsGPUsAndTheCutoffItself(t *testing.T) {
	d := storetest.New(t)
	ctx := context.Background()
	cutoff := t0.Add(time.Hour)
	for _, u := range []string{"GPU-a", "GPU-b"} {
		_, err := d.SaveReadings(ctx, []store.GPU{gpu(u, t0)}, []store.Reading{
			reading(u, "m", cutoff.Add(-time.Second), 1), // expired
			reading(u, "m", cutoff, 2),                   // exactly at the cutoff: kept
			reading(u, "m", cutoff.Add(time.Second), 3),
		})
		require.NoError(t, err)
	}
	deleted, err := d.DeleteReadingsBefore(ctx, cutoff)
	require.NoError(t, err)
	assert.EqualValues(t, 2, deleted)
	assert.Equal(t, 4, d.Count(t, "telemetry"))
	assert.Equal(t, 2, d.Count(t, "gpus"))

	deleted, err = d.DeleteReadingsBefore(ctx, cutoff)
	require.NoError(t, err)
	assert.Zero(t, deleted, "running it again finds nothing more")
}

func TestDeleteReadingsBeforeStopsWhenTheContextEnds(t *testing.T) {
	d := storetest.New(t)
	_, err := d.SaveReadings(context.Background(), []store.GPU{gpu("GPU-a", t0)}, []store.Reading{reading("GPU-a", "m", t0, 1)})
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = d.DeleteReadingsBefore(ctx, t0.Add(time.Hour))
	assert.Error(t, err)
	assert.Equal(t, 1, d.Count(t, "telemetry"))
}

// A row the database refuses must fail the whole batch and leave nothing
// behind, so that the batch can be handled again after the cause is fixed.
func TestSaveReadingsReportsARefusedRowAndSavesNothing(t *testing.T) {
	d := storetest.New(t)
	bad := gpu("GPU-b", t0)
	bad.Hostname = "host\x00name" // PostgreSQL does not accept a NUL byte in text
	_, err := d.SaveReadings(context.Background(), []store.GPU{gpu("GPU-a", t0), bad},
		[]store.Reading{reading("GPU-a", "m", t0, 1), reading("GPU-b", "m", t0, 1)})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "save GPUs")
	assert.Zero(t, d.Count(t, "gpus"))
	assert.Zero(t, d.Count(t, "telemetry"))
}
