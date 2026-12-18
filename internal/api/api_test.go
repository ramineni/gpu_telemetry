package api

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"gputelemetry/internal/store"
)

// fakeReader stands in for the database. It answers from fixed pages, records
// what it was asked, and can fail.
type fakeReader struct {
	mu       sync.Mutex
	gpuPage  store.GPUPage
	readings store.ReadingsPage
	err      error
	block    bool // wait for the request to end, like a database that does not answer

	listAfter string
	listLimit int
	query     store.ReadingsQuery
}

func (f *fakeReader) ListGPUs(ctx context.Context, after string, limit int) (store.GPUPage, error) {
	f.mu.Lock()
	f.listAfter, f.listLimit = after, limit
	f.mu.Unlock()
	if f.block {
		<-ctx.Done()
		return store.GPUPage{}, ctx.Err()
	}
	return f.gpuPage, f.err
}

func (f *fakeReader) ReadReadings(ctx context.Context, q store.ReadingsQuery) (store.ReadingsPage, error) {
	f.mu.Lock()
	f.query = q
	f.mu.Unlock()
	if f.block {
		<-ctx.Done()
		return store.ReadingsPage{}, ctx.Err()
	}
	return f.readings, f.err
}

var t0 = time.Date(2025, 7, 18, 20, 42, 0, 0, time.UTC)

func newTestAPI(t *testing.T, r TelemetryReader) (*API, *prometheus.Registry, *strings.Builder) {
	t.Helper()
	reg := prometheus.NewRegistry()
	logs := &strings.Builder{}
	a := New(Options{Reader: r, Logger: slog.New(slog.NewTextHandler(logs, nil)), Metrics: NewMetrics(reg)})
	return a, reg, logs
}

func get(h http.Handler, target string) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, target, nil))
	return rec
}

func decode(t *testing.T, rec *httptest.ResponseRecorder) map[string]any {
	t.Helper()
	var m map[string]any
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &m), rec.Body.String())
	return m
}

func TestListGPUsReturnsTheGPUsAndTheNextCursor(t *testing.T) {
	fake := &fakeReader{gpuPage: store.GPUPage{More: true, GPUs: []store.KnownGPU{
		{UUID: "GPU-a", Index: 2, Device: "nvidia2", ModelName: "H100", Hostname: "h1", DriverVersion: "535", FirstSeen: t0, LastSeen: t0.Add(time.Minute)},
		{UUID: "GPU-b", Hostname: "h2"},
	}}}
	a, _, _ := newTestAPI(t, fake)

	rec := get(a.Handler(), "/api/v1/gpus?limit=2")
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	body := decode(t, rec)
	gpus := body["gpus"].([]any)
	require.Len(t, gpus, 2)
	first := gpus[0].(map[string]any)
	assert.Equal(t, map[string]any{
		"uuid": "GPU-a", "gpu_index": 2.0, "device": "nvidia2", "model_name": "H100", "hostname": "h1",
		"driver_version": "535", "first_seen": "2025-07-18T20:42:00Z", "last_seen": "2025-07-18T20:43:00Z",
	}, first)
	assert.NotContains(t, gpus[1], "driver_version", "an unknown driver version is left out")
	next := body["next_cursor"].(string)
	assert.Equal(t, 2, fake.listLimit)

	// The cursor leads to the page after the last GPU shown.
	fake.gpuPage = store.GPUPage{}
	rec = get(a.Handler(), "/api/v1/gpus?cursor="+url.QueryEscape(next))
	require.Equal(t, http.StatusOK, rec.Code)
	assert.Equal(t, "GPU-b", fake.listAfter)
	assert.Equal(t, DefaultPageSize, fake.listLimit)
	assert.NotContains(t, decode(t, rec), "next_cursor", "the last page has no cursor")
}

func TestEmptyListsAreArraysNotNull(t *testing.T) {
	a, _, _ := newTestAPI(t, &fakeReader{})
	assert.JSONEq(t, `{"gpus":[]}`, get(a.Handler(), "/api/v1/gpus").Body.String())
	assert.JSONEq(t, `{"gpu_uuid":"GPU-a","readings":[]}`, get(a.Handler(), "/api/v1/gpus/GPU-a/telemetry").Body.String())
}

func TestTelemetryPassesTheQueryAndReturnsReadingsInOrder(t *testing.T) {
	fake := &fakeReader{readings: store.ReadingsPage{More: true, Readings: []store.Reading{
		{GPUUUID: "GPU-a", Timestamp: t0.Add(1500 * time.Microsecond), MetricName: "DCGM_FI_DEV_GPU_TEMP", Value: 64.5, Pod: "trainer-0"},
		{GPUUUID: "GPU-a", Timestamp: t0.Add(2 * time.Millisecond), MetricName: "DCGM_FI_DEV_GPU_UTIL", Value: 97},
	}}}
	a, _, _ := newTestAPI(t, fake)

	// "+02:00" shows that times in other zones are understood.
	rec := get(a.Handler(), "/api/v1/gpus/GPU-a/telemetry?start_time=2025-07-18T22:42:00%2B02:00&end_time=2025-07-18T20:43:00.5Z&limit=2")
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())

	q := fake.query
	assert.Equal(t, "GPU-a", q.GPUUUID)
	require.NotNil(t, q.Start)
	require.NotNil(t, q.End)
	assert.True(t, q.Start.Equal(t0), "start %v", q.Start)
	assert.True(t, q.End.Equal(t0.Add(time.Minute+500*time.Millisecond)), "end %v", q.End)
	assert.Nil(t, q.After)
	assert.Equal(t, 2, q.Limit)

	body := decode(t, rec)
	assert.Equal(t, "GPU-a", body["gpu_uuid"])
	readings := body["readings"].([]any)
	require.Len(t, readings, 2)
	assert.Equal(t, map[string]any{
		"timestamp": "2025-07-18T20:42:00.0015Z", "metric_name": "DCGM_FI_DEV_GPU_TEMP", "value": 64.5, "pod": "trainer-0",
	}, readings[0])

	// The cursor names the last reading, and comes back to the store as After.
	fake.readings = store.ReadingsPage{}
	next := body["next_cursor"].(string)
	rec = get(a.Handler(), "/api/v1/gpus/GPU-a/telemetry?end_time=2025-07-18T20:43:00Z&cursor="+url.QueryEscape(next))
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	require.NotNil(t, fake.query.After)
	assert.Equal(t, store.ReadingKey{Timestamp: t0.Add(2 * time.Millisecond), MetricName: "DCGM_FI_DEV_GPU_UTIL"}, *fake.query.After)
	assert.Nil(t, fake.query.Start)
}

func TestTelemetryWithoutBoundsAsksForNone(t *testing.T) {
	fake := &fakeReader{}
	a, _, _ := newTestAPI(t, fake)
	require.Equal(t, http.StatusOK, get(a.Handler(), "/api/v1/gpus/GPU-a/telemetry").Code)
	assert.Nil(t, fake.query.Start)
	assert.Nil(t, fake.query.End)
	assert.Equal(t, 1000, fake.query.Limit)
}

func TestBadRequestsGet400AndNeverReachTheDatabase(t *testing.T) {
	fake := &fakeReader{}
	a, _, _ := newTestAPI(t, fake)
	tests := []struct{ name, target string }{
		{"time is not a time", "/api/v1/gpus/GPU-a/telemetry?start_time=yesterday"},
		{"date without a time", "/api/v1/gpus/GPU-a/telemetry?end_time=2025-07-18"},
		{"time without a zone", "/api/v1/gpus/GPU-a/telemetry?end_time=2025-07-18T20:42:00"},
		{"start after end", "/api/v1/gpus/GPU-a/telemetry?start_time=2025-07-18T20:43:00Z&end_time=2025-07-18T20:42:00Z"},
		{"limit zero", "/api/v1/gpus/GPU-a/telemetry?limit=0"},
		{"limit too large", "/api/v1/gpus/GPU-a/telemetry?limit=10001"},
		{"limit not a number", "/api/v1/gpus/GPU-a/telemetry?limit=many"},
		{"cursor garbage", "/api/v1/gpus/GPU-a/telemetry?cursor=!!!"},
		{"cursor of the wrong kind", "/api/v1/gpus/GPU-a/telemetry?cursor=" + encodeGPUCursor("GPU-a")},
		// PostgreSQL refuses these as text, which must not look like an outage.
		{"uuid with a NUL byte", "/api/v1/gpus/GPU-a%00b/telemetry"},
		{"uuid that is not UTF-8", "/api/v1/gpus/GPU-%ff/telemetry"},
		{"uuid too long", "/api/v1/gpus/" + strings.Repeat("a", 300) + "/telemetry"},
		{"cursor with a NUL byte", "/api/v1/gpus/GPU-a/telemetry?cursor=" + encodeGPUCursor("1234|M\x00")},
		{"cursor time out of range", "/api/v1/gpus/GPU-a/telemetry?cursor=" + encodeGPUCursor("900000000000000000|M")},
		{"gpu cursor with a NUL byte", "/api/v1/gpus?cursor=" + encodeGPUCursor("GPU-a\x00")},
		{"gpu limit zero", "/api/v1/gpus?limit=0"},
		{"gpu limit too large", "/api/v1/gpus?limit=10001"},
		{"gpu cursor garbage", "/api/v1/gpus?cursor=!!!"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			rec := get(a.Handler(), tc.target)
			assert.Equal(t, http.StatusBadRequest, rec.Code, rec.Body.String())
			assert.Equal(t, "application/problem+json", rec.Header().Get("Content-Type"))
			assert.NotEmpty(t, decode(t, rec)["detail"])
		})
	}
	assert.Zero(t, fake.query, "no query reached the database")
	assert.Zero(t, fake.listLimit)
}

func TestTheLargestPageIsAccepted(t *testing.T) {
	fake := &fakeReader{}
	a, _, _ := newTestAPI(t, fake)
	require.Equal(t, http.StatusOK, get(a.Handler(), "/api/v1/gpus/GPU-a/telemetry?limit=10000").Code)
	assert.Equal(t, 10000, fake.query.Limit)
}

func TestUnknownGPUGets404(t *testing.T) {
	a, _, _ := newTestAPI(t, &fakeReader{err: store.ErrGPUNotFound})
	rec := get(a.Handler(), "/api/v1/gpus/GPU-nope/telemetry")
	assert.Equal(t, http.StatusNotFound, rec.Code)
	assert.Equal(t, "Not Found", decode(t, rec)["title"])
}

func TestDatabaseFailureGets503WithoutLeakingTheCause(t *testing.T) {
	a, _, logs := newTestAPI(t, &fakeReader{err: errors.New("dial tcp 10.0.0.7:5432: connection refused")})
	for _, target := range []string{"/api/v1/gpus", "/api/v1/gpus/GPU-a/telemetry"} {
		rec := get(a.Handler(), target)
		assert.Equal(t, http.StatusServiceUnavailable, rec.Code, target)
		assert.NotContains(t, rec.Body.String(), "10.0.0.7", "the response does not reveal internals")
	}
	assert.Contains(t, logs.String(), "10.0.0.7", "the log has the cause")
	assert.Contains(t, logs.String(), "level=ERROR")
}

func TestARequestThatWaitsTooLongForTheDatabaseGets503(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := New(Options{Reader: &fakeReader{block: true}, QueryTimeout: 3 * time.Second, Logger: slog.New(slog.DiscardHandler)})
		done := make(chan *httptest.ResponseRecorder)
		go func() { done <- get(a.Handler(), "/api/v1/gpus/GPU-a/telemetry") }()
		synctest.Wait() // the request is waiting on the database
		time.Sleep(3 * time.Second)
		rec := <-done
		assert.Equal(t, http.StatusServiceUnavailable, rec.Code)
	})
}

func TestMetricsCountRequestsByRouteAndStatus(t *testing.T) {
	a, reg, _ := newTestAPI(t, &fakeReader{})
	get(a.Handler(), "/api/v1/gpus")
	get(a.Handler(), "/api/v1/gpus")
	get(a.Handler(), "/api/v1/gpus?limit=0")
	get(a.Handler(), "/api/v1/gpus/GPU-a/telemetry")
	get(a.Handler(), "/no/such/path/12345")

	count := func(route, code string) float64 {
		mfs, err := reg.Gather()
		require.NoError(t, err)
		for _, mf := range mfs {
			if mf.GetName() != "gateway_requests_total" {
				continue
			}
			for _, m := range mf.Metric {
				labels := map[string]string{}
				for _, l := range m.Label {
					labels[l.GetName()] = l.GetValue()
				}
				if labels["route"] == route && labels["code"] == code {
					return m.Counter.GetValue()
				}
			}
		}
		return 0
	}
	assert.Equal(t, 2.0, count("GET /api/v1/gpus", "200"))
	assert.Equal(t, 1.0, count("GET /api/v1/gpus", "400"))
	assert.Equal(t, 1.0, count("GET /api/v1/gpus/{uuid}/telemetry", "200"))
	assert.Equal(t, 1.0, count(unmatchedRoute, "404"), "a made-up path is one label value, not a new one each time")
}

func TestOpenAPIDocumentIsServed(t *testing.T) {
	a, _, _ := newTestAPI(t, &fakeReader{})
	rec := get(a.Handler(), "/openapi.yaml")
	require.Equal(t, http.StatusOK, rec.Code)
	assert.Contains(t, rec.Body.String(), "/api/v1/gpus/{uuid}/telemetry")
	assert.Equal(t, http.StatusNotFound, get(a.Handler(), "/docs").Code, "the documentation page is off")
}

// The committed document must match the code. If this fails, run make openapi.
func TestCommittedOpenAPIDocumentIsUpToDate(t *testing.T) {
	want, err := os.ReadFile("../../api/openapi.yaml")
	require.NoError(t, err, "run make openapi to create it")
	got, err := New(Options{}).OpenAPIYAML()
	require.NoError(t, err)
	assert.Equal(t, string(want), string(got), "api/openapi.yaml is out of date: run make openapi")
}

func TestOpenAPIDocumentDescribesTheResponsesTheAPIGives(t *testing.T) {
	doc, err := New(Options{}).OpenAPIYAML()
	require.NoError(t, err)
	text := string(doc)
	assert.NotContains(t, text, `"422"`, "refused requests get 400")
	for _, want := range []string{`"400"`, `"404"`, `"503"`, "start_time", "end_time", "next_cursor", "inclusive"} {
		assert.Contains(t, text, want)
	}
}
