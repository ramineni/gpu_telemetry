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

func saveGPUs(t *testing.T, d *storetest.Database, uuids ...string) {
	t.Helper()
	var gpus []store.GPU
	var readings []store.Reading
	for _, u := range uuids {
		gpus = append(gpus, gpu(u, t0))
		readings = append(readings, reading(u, "M", t0, 1))
	}
	_, err := d.SaveReadings(context.Background(), gpus, readings)
	require.NoError(t, err)
}

func TestListGPUsPagesInUUIDOrder(t *testing.T) {
	d := storetest.New(t)
	ctx := context.Background()
	saveGPUs(t, d, "GPU-c", "GPU-a", "GPU-e", "GPU-b", "GPU-d")

	var got []string
	after := ""
	for pages := 0; ; pages++ {
		require.Less(t, pages, 10, "paging does not end")
		page, err := d.ListGPUs(ctx, after, 2)
		require.NoError(t, err)
		for _, g := range page.GPUs {
			got = append(got, g.UUID)
		}
		if !page.More {
			break
		}
		after = page.GPUs[len(page.GPUs)-1].UUID
	}
	assert.Equal(t, []string{"GPU-a", "GPU-b", "GPU-c", "GPU-d", "GPU-e"}, got)

	page, err := d.ListGPUs(ctx, "", 5)
	require.NoError(t, err)
	assert.False(t, page.More, "a page that is exactly full, with nothing after it, is the last")
	g := page.GPUs[0]
	assert.Equal(t, store.KnownGPU{
		UUID: "GPU-a", Index: 3, Device: "nvidia3", ModelName: "NVIDIA H100 80GB HBM3", Hostname: "host-1",
		DriverVersion: "535.129.03", FirstSeen: t0, LastSeen: t0,
	}, g)
}

func TestListGPUsOfAnEmptyDatabaseIsEmpty(t *testing.T) {
	d := storetest.New(t)
	page, err := d.ListGPUs(context.Background(), "", 10)
	require.NoError(t, err)
	assert.Empty(t, page.GPUs)
	assert.False(t, page.More)
}

func TestReadReadingsReturnsTimeOrderWithInclusiveBounds(t *testing.T) {
	d := storetest.New(t)
	ctx := context.Background()
	var rs []store.Reading
	for i := range 5 { // 12:00:00 to 12:00:04, two metrics each, saved out of order
		at := t0.Add(time.Duration(4-i) * time.Second)
		rs = append(rs, reading("GPU-a", "B", at, float64(i)), reading("GPU-a", "A", at, float64(i)))
	}
	rs = append(rs, reading("GPU-b", "A", t0, 99)) // another GPU, never returned
	_, err := d.SaveReadings(ctx, []store.GPU{gpu("GPU-a", t0), gpu("GPU-b", t0)}, rs)
	require.NoError(t, err)

	start, end := t0.Add(time.Second), t0.Add(3*time.Second)
	page, err := d.ReadReadings(ctx, store.ReadingsQuery{GPUUUID: "GPU-a", Start: &start, End: &end, Limit: 100})
	require.NoError(t, err)
	assert.False(t, page.More)
	var got []string
	for _, r := range page.Readings {
		got = append(got, r.Timestamp.Format("05")+r.MetricName)
	}
	assert.Equal(t, []string{"01A", "01B", "02A", "02B", "03A", "03B"}, got,
		"both bounds are included, and metrics at one time are in name order")
	assert.Equal(t, "GPU-a", page.Readings[0].GPUUUID)
	assert.Equal(t, time.UTC, page.Readings[0].Timestamp.Location())
}

func TestReadReadingsFollowedByCursorReturnsEveryReadingOnce(t *testing.T) {
	d := storetest.New(t)
	ctx := context.Background()
	var rs []store.Reading
	for i := range 20 {
		at := t0.Add(time.Duration(i) * time.Second)
		rs = append(rs, reading("GPU-a", "A", at, float64(i)), reading("GPU-a", "B", at, float64(i)))
	}
	_, err := d.SaveReadings(ctx, []store.GPU{gpu("GPU-a", t0)}, rs)
	require.NoError(t, err)

	start, end := t0.Add(2*time.Second), t0.Add(17*time.Second)
	for _, size := range []int{1, 3, 7, 16, 31, 32, 33, 100} { // 32 readings: 16 and 32 end exactly on the last reading // a page ends between metrics of one time for the odd sizes
		var got []store.Reading
		var after *store.ReadingKey
		for pages := 0; ; pages++ {
			require.Less(t, pages, 100, "paging does not end")
			page, err := d.ReadReadings(ctx, store.ReadingsQuery{GPUUUID: "GPU-a", Start: &start, End: &end, After: after, Limit: size})
			require.NoError(t, err)
			require.LessOrEqual(t, len(page.Readings), size)
			got = append(got, page.Readings...)
			if len(got) == 32 {
				require.False(t, page.More, "page size %d: the page with the last reading says nothing follows", size)
			}
			if !page.More {
				break
			}
			last := page.Readings[len(page.Readings)-1]
			after = &store.ReadingKey{Timestamp: last.Timestamp, MetricName: last.MetricName}
		}
		require.Len(t, got, 32, "page size %d: readings from 2 s to 17 s, two metrics each", size)
		assert.Equal(t, got[0].Timestamp, start)
		assert.Equal(t, got[31].Timestamp, end)
	}
}

func TestReadReadingsToldApartUnknownGPUAndEmptyRange(t *testing.T) {
	d := storetest.New(t)
	ctx := context.Background()
	saveGPUs(t, d, "GPU-a")

	start := t0.Add(time.Hour)
	page, err := d.ReadReadings(ctx, store.ReadingsQuery{GPUUUID: "GPU-a", Start: &start, Limit: 10})
	require.NoError(t, err, "a known GPU with nothing in the range is not an error")
	assert.Empty(t, page.Readings)

	_, err = d.ReadReadings(ctx, store.ReadingsQuery{GPUUUID: "GPU-zzz", Limit: 10})
	assert.ErrorIs(t, err, store.ErrGPUNotFound)
}

func TestReadOnlyConnectionsRefuseWrites(t *testing.T) {
	d := storetest.New(t)
	ctx := context.Background()
	saveGPUs(t, d, "GPU-a")
	ro, err := store.Open(ctx, store.Options{URL: d.URL, ReadOnly: true})
	require.NoError(t, err)
	t.Cleanup(ro.Close)

	_, err = ro.SaveReadings(ctx, []store.GPU{gpu("GPU-b", t0)}, []store.Reading{reading("GPU-b", "M", t0, 1)})
	assert.Error(t, err, "writing through a read-only connection")
	page, err := ro.ListGPUs(ctx, "", 10)
	require.NoError(t, err, "reading still works")
	assert.Len(t, page.GPUs, 1)
}

// Each part of the pipeline can do what it needs and nothing more
// (docs/database.md, Access). The test acts as each role in turn.
func TestAccessRolesGetOnlyTheRightsTheyNeed(t *testing.T) {
	d := storetest.New(t)
	ctx := context.Background()
	saveGPUs(t, d, "GPU-a")

	// attempt runs sql as role in a transaction that is rolled back, so the
	// attempts do not affect each other. A refusal is "permission denied".
	attempt := func(role, sql string) error {
		conn, err := d.Pool.Acquire(ctx)
		require.NoError(t, err)
		defer conn.Release()
		tx, err := conn.Begin(ctx)
		require.NoError(t, err)
		defer func() { _ = tx.Rollback(ctx) }()
		_, err = tx.Exec(ctx, "SET LOCAL ROLE "+role)
		require.NoError(t, err)
		_, err = tx.Exec(ctx, sql)
		return err
	}
	const (
		readGPUs      = `SELECT count(*) FROM gpus`
		readReadings  = `SELECT count(*) FROM telemetry`
		insertReading = `INSERT INTO telemetry (gpu_uuid, ts, metric_name, value) VALUES ('GPU-a', now(), 'M2', 1)`
		updateGPU     = `UPDATE gpus SET hostname = 'other'`
		deleteReading = `DELETE FROM telemetry`
		deleteGPU     = `DELETE FROM gpus`
		createTable   = `CREATE TABLE intruder (x int)`
	)
	for _, tc := range []struct {
		role    string
		allowed []string
		denied  []string
	}{
		{"telemetry_collector", []string{readGPUs, readReadings, insertReading, updateGPU}, []string{deleteReading, deleteGPU, createTable}},
		{"telemetry_gateway", []string{readGPUs, readReadings}, []string{insertReading, updateGPU, deleteReading, deleteGPU, createTable}},
		{"telemetry_retention", []string{readGPUs, readReadings, deleteReading}, []string{insertReading, updateGPU, deleteGPU, createTable}},
	} {
		t.Run(tc.role, func(t *testing.T) {
			for _, sql := range tc.allowed {
				assert.NoError(t, attempt(tc.role, sql), sql)
			}
			for _, sql := range tc.denied {
				err := attempt(tc.role, sql)
				require.Error(t, err, sql)
				assert.Contains(t, err.Error(), "permission denied", sql)
			}
		})
	}
}

// The collector fetches only while this passes, so it has to notice what a
// bare "can I connect" does not: a user without the rights SaveReadings needs.
// The rights are the ones migration 00002 gives each role; the test connects as
// each of them.
func TestCheckWritableSeesMissingRights(t *testing.T) {
	d := storetest.New(t)
	ctx := context.Background()
	require.NoError(t, d.CheckWritable(ctx), "the owner can write")

	for _, tc := range []struct {
		role    string
		wantErr string // part of the error, or "" for none
	}{
		{"telemetry_collector", ""},
		{"telemetry_gateway", "may not write"},
		{"telemetry_retention", "may not write"},
	} {
		t.Run(tc.role, func(t *testing.T) {
			db, err := store.Open(ctx, store.Options{URL: d.URL + "&options=-c%20role%3D" + tc.role, MaxConns: 1})
			require.NoError(t, err)
			defer db.Close()
			err = db.CheckWritable(ctx)
			if tc.wantErr == "" {
				assert.NoError(t, err)
				return
			}
			require.Error(t, err)
			assert.Contains(t, err.Error(), tc.wantErr)
		})
	}

	ro, err := store.Open(ctx, store.Options{URL: d.URL, MaxConns: 1, ReadOnly: true})
	require.NoError(t, err)
	defer ro.Close()
	assert.ErrorContains(t, ro.CheckWritable(ctx), "read-only")
}
