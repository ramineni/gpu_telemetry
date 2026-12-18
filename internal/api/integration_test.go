package api_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"gputelemetry/internal/api"
	"gputelemetry/internal/store"
	"gputelemetry/internal/store/storetest"
)

// These tests run the API on a real PostgreSQL database; see package storetest.

var t0 = time.Date(2025, 7, 18, 20, 42, 0, 0, time.UTC)

type gpuList struct {
	GPUs       []map[string]any `json:"gpus"`
	NextCursor string           `json:"next_cursor"`
}

type telemetryPage struct {
	GPUUUID    string `json:"gpu_uuid"`
	NextCursor string `json:"next_cursor"`
	Readings   []struct {
		Timestamp  time.Time `json:"timestamp"`
		MetricName string    `json:"metric_name"`
		Value      float64   `json:"value"`
	} `json:"readings"`
}

// serve runs the API on db and returns its address.
func serve(t *testing.T, db *storetest.Database) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(api.New(api.Options{Reader: db}).Handler())
	t.Cleanup(srv.Close)
	return srv
}

func fetch(t *testing.T, srv *httptest.Server, path string, into any) int {
	t.Helper()
	resp, err := http.Get(srv.URL + path)
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()
	if into != nil && resp.StatusCode == http.StatusOK {
		require.NoError(t, json.NewDecoder(resp.Body).Decode(into))
	}
	return resp.StatusCode
}

// seed saves two metrics every second for seconds seconds, for each GPU.
func seed(t *testing.T, db *storetest.Database, seconds int, uuids ...string) {
	t.Helper()
	var gpus []store.GPU
	var readings []store.Reading
	for _, u := range uuids {
		gpus = append(gpus, store.GPU{UUID: u, Index: 1, Device: "nvidia1", ModelName: "H100", Hostname: "host-1", SeenAt: t0})
		for i := range seconds {
			at := t0.Add(time.Duration(i) * time.Second)
			readings = append(readings,
				store.Reading{GPUUUID: u, Timestamp: at, MetricName: "DCGM_FI_DEV_GPU_UTIL", Value: float64(i)},
				store.Reading{GPUUUID: u, Timestamp: at, MetricName: "DCGM_FI_DEV_GPU_TEMP", Value: float64(i) + 0.5})
		}
	}
	_, err := db.SaveReadings(context.Background(), gpus, readings)
	require.NoError(t, err)
}

func TestListGPUsFollowingTheCursorReturnsEveryGPUOnce(t *testing.T) {
	db := storetest.New(t)
	seed(t, db, 1, "GPU-c", "GPU-a", "GPU-d", "GPU-b", "GPU-e")
	srv := serve(t, db)

	var got []string
	path := "/api/v1/gpus?limit=2"
	for range 10 {
		var page gpuList
		require.Equal(t, http.StatusOK, fetch(t, srv, path, &page))
		for _, g := range page.GPUs {
			got = append(got, g["uuid"].(string))
		}
		if page.NextCursor == "" {
			assert.Equal(t, []string{"GPU-a", "GPU-b", "GPU-c", "GPU-d", "GPU-e"}, got)
			return
		}
		path = "/api/v1/gpus?limit=2&cursor=" + url.QueryEscape(page.NextCursor)
	}
	t.Fatal("paging did not end")
}

func TestTelemetryIsInTimeOrderWithInclusiveBounds(t *testing.T) {
	db := storetest.New(t)
	seed(t, db, 10, "GPU-a", "GPU-b")
	srv := serve(t, db)

	start, end := t0.Add(2*time.Second), t0.Add(4*time.Second)
	var page telemetryPage
	path := fmt.Sprintf("/api/v1/gpus/GPU-a/telemetry?start_time=%s&end_time=%s",
		url.QueryEscape(start.Format(time.RFC3339)), url.QueryEscape(end.Format(time.RFC3339)))
	require.Equal(t, http.StatusOK, fetch(t, srv, path, &page))

	require.Len(t, page.Readings, 6, "seconds 2, 3 and 4, two metrics each: both bounds are included")
	assert.Equal(t, start, page.Readings[0].Timestamp)
	assert.Equal(t, end, page.Readings[5].Timestamp)
	for i := 1; i < len(page.Readings); i++ {
		assert.False(t, page.Readings[i].Timestamp.Before(page.Readings[i-1].Timestamp), "readings are in time order")
	}
	assert.Equal(t, "GPU-a", page.GPUUUID)
	assert.Empty(t, page.NextCursor)
}

func TestTelemetryFollowingTheCursorReturnsEveryReadingOnce(t *testing.T) {
	db := storetest.New(t)
	seed(t, db, 30, "GPU-a")
	srv := serve(t, db)

	end := url.QueryEscape(t0.Add(25 * time.Second).Format(time.RFC3339))
	start := url.QueryEscape(t0.Add(3 * time.Second).Format(time.RFC3339))
	seen := map[string]bool{}
	var last time.Time
	path := "/api/v1/gpus/GPU-a/telemetry?limit=7&start_time=" + start + "&end_time=" + end
	for pages := 0; ; pages++ {
		require.Less(t, pages, 20, "paging does not end")
		var page telemetryPage
		require.Equal(t, http.StatusOK, fetch(t, srv, path, &page))
		for _, r := range page.Readings {
			key := r.Timestamp.Format(time.RFC3339) + r.MetricName
			require.False(t, seen[key], "%s came twice", key)
			seen[key] = true
			require.False(t, r.Timestamp.Before(last), "time order across pages")
			last = r.Timestamp
		}
		if page.NextCursor == "" {
			break
		}
		path = "/api/v1/gpus/GPU-a/telemetry?limit=7&end_time=" + end + "&cursor=" + url.QueryEscape(page.NextCursor)
	}
	assert.Len(t, seen, 2*23, "seconds 3 to 25, two metrics each")
}

func TestTelemetryOfAKnownGPUWithNothingInRangeIsEmptyAndOfAnUnknownGPUIs404(t *testing.T) {
	db := storetest.New(t)
	seed(t, db, 3, "GPU-a")
	srv := serve(t, db)

	var page telemetryPage
	later := url.QueryEscape(t0.Add(time.Hour).Format(time.RFC3339))
	require.Equal(t, http.StatusOK, fetch(t, srv, "/api/v1/gpus/GPU-a/telemetry?start_time="+later, &page))
	assert.Empty(t, page.Readings)
	assert.Equal(t, http.StatusNotFound, fetch(t, srv, "/api/v1/gpus/GPU-zzz/telemetry", nil))
}

func TestTelemetryOfOneGPUDoesNotIncludeAnother(t *testing.T) {
	db := storetest.New(t)
	seed(t, db, 3, "GPU-a", "GPU-aa", "GPU-b")
	srv := serve(t, db)
	var page telemetryPage
	require.Equal(t, http.StatusOK, fetch(t, srv, "/api/v1/gpus/GPU-a/telemetry", &page))
	assert.Len(t, page.Readings, 6, "GPU-aa shares a prefix with GPU-a and must not leak in")
}

func TestDatabaseOutageGets503(t *testing.T) {
	db := storetest.New(t)
	seed(t, db, 1, "GPU-a")
	srv := serve(t, db)
	require.Equal(t, http.StatusOK, fetch(t, srv, "/api/v1/gpus", nil))
	db.Close() // the pool is gone, as if the database had stopped answering
	assert.Equal(t, http.StatusServiceUnavailable, fetch(t, srv, "/api/v1/gpus", nil))
	assert.Equal(t, http.StatusServiceUnavailable, fetch(t, srv, "/api/v1/gpus/GPU-a/telemetry", nil))
}

func TestWorkloadDetailsAreReturnedWhenKnown(t *testing.T) {
	db := storetest.New(t)
	_, err := db.SaveReadings(context.Background(),
		[]store.GPU{{UUID: "GPU-a", Index: 1, Device: "nvidia1", ModelName: "H100", Hostname: "h", DriverVersion: "535", SeenAt: t0}},
		[]store.Reading{
			{GPUUUID: "GPU-a", MetricName: "A", Timestamp: t0, Value: 1, Namespace: "ml", Pod: "trainer-0", Container: "main"},
			{GPUUUID: "GPU-a", MetricName: "B", Timestamp: t0, Value: 2},
		})
	require.NoError(t, err)
	srv := serve(t, db)

	var page struct {
		Readings []map[string]any `json:"readings"`
	}
	require.Equal(t, http.StatusOK, fetch(t, srv, "/api/v1/gpus/GPU-a/telemetry", &page))
	require.Len(t, page.Readings, 2)
	assert.Equal(t, map[string]any{"timestamp": "2025-07-18T20:42:00Z", "metric_name": "A", "value": 1.0,
		"namespace": "ml", "pod": "trainer-0", "container": "main"}, page.Readings[0])
	assert.Equal(t, map[string]any{"timestamp": "2025-07-18T20:42:00Z", "metric_name": "B", "value": 2.0}, page.Readings[1],
		"unknown workload details are left out")

	var gpus gpuList
	require.Equal(t, http.StatusOK, fetch(t, srv, "/api/v1/gpus", &gpus))
	assert.Equal(t, "535", gpus.GPUs[0]["driver_version"])
}
