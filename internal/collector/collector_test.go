package collector

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"gputelemetry/internal/mq/client"
	"gputelemetry/internal/readingrules"
	"gputelemetry/internal/store"
	telemetryv1 "gputelemetry/proto/telemetry/v1"
)

var now = time.Date(2026, 7, 18, 20, 42, 34, 0, time.UTC)

// fakeDB records what the Collector asks it to save.
type fakeDB struct {
	mu       sync.Mutex
	calls    int
	gpus     []store.GPU
	readings []store.Reading
	repeats  int   // how many readings to report as already saved
	err      error // returned by SaveReadings
}

func (f *fakeDB) SaveReadings(ctx context.Context, gpus []store.GPU, readings []store.Reading) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	if f.err != nil {
		return 0, f.err
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	f.gpus, f.readings = append(f.gpus, gpus...), append(f.readings, readings...)
	return len(readings) - f.repeats, nil
}

// good returns a valid reading to change in a test.
func good() *telemetryv1.Reading {
	return &telemetryv1.Reading{
		GpuUuid: "GPU-5fd4f087", MetricName: "DCGM_FI_DEV_GPU_UTIL", Value: 97, Timestamp: timestamppb.New(now),
		GpuIndex: 3, Device: "nvidia3", ModelName: "NVIDIA H100 80GB HBM3", Hostname: "mtv5-dgx1-hgpu-031", DriverVersion: "535.129.03",
	}
}

func delivery(t *testing.T, offset uint64, r *telemetryv1.Reading) client.Delivery {
	t.Helper()
	payload, err := proto.Marshal(r)
	require.NoError(t, err)
	return client.Delivery{Offset: offset, Attempt: 1, Message: client.Message{ID: "msg-" + string(rune('a'+offset)), Payload: payload}}
}

func newCollector(db ReadingSaver, buf *bytes.Buffer, reg prometheus.Registerer) *Collector {
	var w = &bytes.Buffer{}
	if buf != nil {
		w = buf
	}
	c := New(db, Options{Logger: slog.New(slog.NewTextHandler(w, nil)), Metrics: NewMetrics(reg)})
	c.now = func() time.Time { return now }
	return c
}

func TestHandleBatchSavesEveryValidReading(t *testing.T) {
	db := &fakeDB{}
	c := newCollector(db, nil, prometheus.NewRegistry())

	r1 := good()
	r1.Timestamp = timestamppb.New(now.Add(123456789 * time.Nanosecond)) // finer than the database keeps
	r1.Pod = "trainer-0"
	r2 := good()
	r2.MetricName = "DCGM_FI_DEV_GPU_TEMP"
	r2.Value = 64.5
	r3 := good()
	r3.GpuUuid, r3.GpuIndex, r3.DriverVersion = "GPU-bc7a12ab", 4, ""

	require.NoError(t, c.HandleBatch(context.Background(), []client.Delivery{delivery(t, 0, r1), delivery(t, 1, r2), delivery(t, 2, r3)}))

	require.Equal(t, 1, db.calls, "one transaction for the whole batch")
	require.Len(t, db.readings, 3)
	assert.Equal(t, store.Reading{
		GPUUUID: "GPU-5fd4f087", Timestamp: now.Add(123456 * time.Microsecond), MetricName: "DCGM_FI_DEV_GPU_UTIL", Value: 97, Pod: "trainer-0",
	}, db.readings[0], "the time is cut to microseconds, as the database keeps it")
	assert.Equal(t, 64.5, db.readings[1].Value)
	require.Len(t, db.gpus, 3)
	assert.Equal(t, store.GPU{
		UUID: "GPU-bc7a12ab", Index: 4, Device: "nvidia3", ModelName: "NVIDIA H100 80GB HBM3", Hostname: "mtv5-dgx1-hgpu-031", SeenAt: now,
	}, db.gpus[2])
}

func TestHandleBatchCountsNewReadingsAndRepeats(t *testing.T) {
	db := &fakeDB{repeats: 1}
	reg := prometheus.NewRegistry()
	c := newCollector(db, nil, reg)
	r2 := good()
	r2.MetricName = "other"
	require.NoError(t, c.HandleBatch(context.Background(), []client.Delivery{delivery(t, 0, good()), delivery(t, 1, r2)}))

	assert.EqualValues(t, 2, testutil.ToFloat64(c.metrics.received))
	assert.EqualValues(t, 1, testutil.ToFloat64(c.metrics.saved))
	assert.EqualValues(t, 1, testutil.ToFloat64(c.metrics.duplicates))
	assert.Equal(t, 1, testutil.CollectAndCount(c.metrics.saveDuration))
}

func TestReadingFromMessageRejectsWhatTheDatabaseCannotTake(t *testing.T) {
	change := func(f func(*telemetryv1.Reading)) *telemetryv1.Reading { r := good(); f(r); return r }
	tests := []struct {
		name   string
		r      *telemetryv1.Reading
		reason string
		detail string
	}{
		{"no GPU", change(func(r *telemetryv1.Reading) { r.GpuUuid = "" }), reasonMissingField, "gpu_uuid"},
		{"no metric", change(func(r *telemetryv1.Reading) { r.MetricName = "" }), reasonMissingField, "metric_name"},
		{"no hostname", change(func(r *telemetryv1.Reading) { r.Hostname = "" }), reasonMissingField, "hostname"},
		{"no model", change(func(r *telemetryv1.Reading) { r.ModelName = "" }), reasonMissingField, "model_name"},
		{"no device", change(func(r *telemetryv1.Reading) { r.Device = "" }), reasonMissingField, "device"},
		{"slot too large", change(func(r *telemetryv1.Reading) { r.GpuIndex = math.MaxInt16 + 1 }), reasonBadValue, "gpu_index"},
		{"NaN", change(func(r *telemetryv1.Reading) { r.Value = math.NaN() }), reasonBadValue, "NaN"},
		{"infinite", change(func(r *telemetryv1.Reading) { r.Value = math.Inf(-1) }), reasonBadValue, "-Inf"},
		{"no time", change(func(r *telemetryv1.Reading) { r.Timestamp = nil }), reasonBadTimestamp, "missing"},
		{"impossible time", change(func(r *telemetryv1.Reading) { r.Timestamp = &timestamppb.Timestamp{Seconds: 1 << 40} }), reasonBadTimestamp, "invalid"},
		{"clock far ahead", change(func(r *telemetryv1.Reading) { r.Timestamp = timestamppb.New(now.Add(time.Hour + time.Second)) }), reasonBadTimestamp, "ahead"},
		{"NUL byte", change(func(r *telemetryv1.Reading) { r.Pod = "a\x00b" }), reasonBadText, "NUL"},
		{"text too long", change(func(r *telemetryv1.Reading) { r.Hostname = strings.Repeat("h", readingrules.MaxTextBytes+1) }), reasonBadText, "hostname"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, _, rej := readingFromMessage(delivery(t, 0, tt.r), now)
			require.NotNil(t, rej)
			assert.Equal(t, tt.reason, rej.reason)
			assert.Contains(t, rej.detail, tt.detail)
		})
	}

	t.Run("not a reading at all", func(t *testing.T) {
		_, _, rej := readingFromMessage(client.Delivery{Message: client.Message{Payload: []byte{0xff, 0xff, 0xff}}}, now)
		require.NotNil(t, rej)
		assert.Equal(t, reasonUnreadable, rej.reason)
	})
}

func TestReadingFromMessageAcceptsTheEdges(t *testing.T) {
	for name, f := range map[string]func(*telemetryv1.Reading){
		"an hour ahead":      func(r *telemetryv1.Reading) { r.Timestamp = timestamppb.New(now.Add(time.Hour)) },
		"an old reading":     func(r *telemetryv1.Reading) { r.Timestamp = timestamppb.New(now.Add(-72 * time.Hour)) },
		"slot 32767":         func(r *telemetryv1.Reading) { r.GpuIndex = math.MaxInt16 },
		"longest text":       func(r *telemetryv1.Reading) { r.Hostname = strings.Repeat("h", readingrules.MaxTextBytes) },
		"zero value":         func(r *telemetryv1.Reading) { r.Value = 0 },
		"negative value":     func(r *telemetryv1.Reading) { r.Value = -1.5 },
		"no optional fields": func(r *telemetryv1.Reading) { r.DriverVersion, r.Namespace, r.Pod, r.Container = "", "", "", "" },
	} {
		t.Run(name, func(t *testing.T) {
			r := good()
			f(r)
			_, _, rej := readingFromMessage(delivery(t, 0, r), now)
			assert.Nil(t, rej)
		})
	}
}

func TestHandleBatchDropsRejectedMessagesAndSavesTheRest(t *testing.T) {
	db := &fakeDB{}
	reg := prometheus.NewRegistry()
	var logs bytes.Buffer
	c := newCollector(db, &logs, reg)

	nan := good()
	nan.Value = math.NaN()
	noHost := good()
	noHost.Hostname = ""
	batch := []client.Delivery{
		delivery(t, 0, good()), delivery(t, 1, nan), delivery(t, 2, noHost),
		{Offset: 3, Attempt: 1, Message: client.Message{ID: "junk", Payload: []byte{0xff, 0xff}}},
	}

	require.NoError(t, c.HandleBatch(context.Background(), batch), "rejected messages must not hold up the batch")
	assert.Len(t, db.readings, 1)
	assert.EqualValues(t, 1, testutil.ToFloat64(c.metrics.rejected.WithLabelValues(reasonBadValue)))
	assert.EqualValues(t, 1, testutil.ToFloat64(c.metrics.rejected.WithLabelValues(reasonMissingField)))
	assert.EqualValues(t, 1, testutil.ToFloat64(c.metrics.rejected.WithLabelValues(reasonUnreadable)))
	assert.Contains(t, logs.String(), "message_id=junk")
	assert.Contains(t, logs.String(), "reason=unreadable")
}

func TestHandleBatchSkipsTheDatabaseWhenNothingIsValid(t *testing.T) {
	db := &fakeDB{err: errors.New("must not be called")}
	c := newCollector(db, nil, prometheus.NewRegistry())
	bad := good()
	bad.GpuUuid = ""
	require.NoError(t, c.HandleBatch(context.Background(), []client.Delivery{delivery(t, 0, bad)}))
	assert.Zero(t, db.calls)

	require.NoError(t, c.HandleBatch(context.Background(), nil))
	assert.Zero(t, db.calls)
}

func TestHandleBatchLeavesTheBatchForRedeliveryWhenTheDatabaseFails(t *testing.T) {
	cause := errors.New("connection refused")
	db := &fakeDB{err: cause}
	c := newCollector(db, nil, prometheus.NewRegistry())
	d := delivery(t, 0, good())
	d.Attempt = 4

	err := c.HandleBatch(context.Background(), []client.Delivery{d})
	require.Error(t, err)
	assert.ErrorIs(t, err, cause, "the cause must stay visible to whoever logs it")
	assert.Contains(t, err.Error(), "attempt 4", "shows how close the batch is to the broker's limit")
	assert.EqualValues(t, 1, testutil.ToFloat64(c.metrics.saveErrors))
	assert.Zero(t, testutil.ToFloat64(c.metrics.saved))
}

// fussyDB refuses, by value, every reading of the GPUs named in refuse, as
// PostgreSQL does with a value it cannot store. Other readings are saved.
type fussyDB struct {
	fakeDB
	refuse map[string]string // GPU UUID -> SQLSTATE
	other  error             // returned for every call after failOn calls, if set
	failOn int
}

func (f *fussyDB) SaveReadings(ctx context.Context, gpus []store.GPU, readings []store.Reading) (int, error) {
	f.mu.Lock()
	n := f.calls + 1
	f.mu.Unlock()
	if f.other != nil && n > f.failOn {
		f.mu.Lock()
		f.calls++
		f.mu.Unlock()
		return 0, f.other
	}
	for _, r := range readings {
		if code, ok := f.refuse[r.GPUUUID]; ok {
			f.mu.Lock()
			f.calls++
			f.mu.Unlock()
			return 0, fmt.Errorf("store: insert readings: %w", &pgconn.PgError{Code: code})
		}
	}
	return f.fakeDB.SaveReadings(ctx, gpus, readings)
}

func readingOf(gpu string) *telemetryv1.Reading {
	r := good()
	r.GpuUuid = gpu
	return r
}

// One reading that PostgreSQL refuses by value must not fail the 99 good ones
// with it: retrying the batch cannot help, and after ten attempts the broker
// would dead-letter all of it.
func TestHandleBatchDropsOnlyTheReadingsTheDatabaseRefusesByValue(t *testing.T) {
	tests := map[string]struct {
		code        string
		wantRefused int
		wantErr     bool
	}{
		"data exception":         {code: "22003", wantRefused: 1},
		"constraint":             {code: "23514", wantRefused: 1},
		"connection failure":     {code: "08006", wantErr: true},
		"out of disk (class 53)": {code: "53100", wantErr: true},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			db := &fussyDB{refuse: map[string]string{"GPU-bad": tc.code}}
			c := newCollector(db, nil, prometheus.NewRegistry())
			batch := []client.Delivery{
				delivery(t, 0, readingOf("GPU-a")), delivery(t, 1, readingOf("GPU-bad")), delivery(t, 2, readingOf("GPU-b")),
			}
			err := c.HandleBatch(context.Background(), batch)
			if tc.wantErr {
				require.Error(t, err, "other failures are retried with the whole batch")
				assert.Equal(t, 1, db.calls, "and are not split")
				return
			}
			require.NoError(t, err)
			assert.Len(t, db.readings, 2)
			assert.EqualValues(t, 1, testutil.ToFloat64(c.metrics.rejected.WithLabelValues(reasonRefused)))
			assert.EqualValues(t, 2, testutil.ToFloat64(c.metrics.saved))
		})
	}
}

func TestHandleBatchRetriesTheBatchIfSavingOneByOneHitsAnotherFailure(t *testing.T) {
	cause := errors.New("connection reset")
	// The whole batch is refused (call 1), then the first reading is saved
	// (call 2) and the second finds the connection gone (call 3).
	db := &fussyDB{refuse: map[string]string{"GPU-bad": "22003"}, other: cause, failOn: 2}
	c := newCollector(db, nil, prometheus.NewRegistry())
	batch := []client.Delivery{delivery(t, 0, readingOf("GPU-a")), delivery(t, 1, readingOf("GPU-bad"))}
	err := c.HandleBatch(context.Background(), batch)
	assert.ErrorIs(t, err, cause, "the batch is delivered again; the saved reading is skipped by the database then")
}

func TestHandleBatchPassesTheContextToTheDatabase(t *testing.T) {
	db := &fakeDB{}
	c := newCollector(db, nil, prometheus.NewRegistry())
	ctx, cancel := context.WithCancel(context.Background())
	cancel() // the lease is about to end
	err := c.HandleBatch(ctx, []client.Delivery{delivery(t, 0, good())})
	assert.ErrorIs(t, err, context.Canceled)
}

func TestHandleBatchLogsOnlyTheFirstRejectionsOfABatch(t *testing.T) {
	var logs bytes.Buffer
	c := newCollector(&fakeDB{}, &logs, prometheus.NewRegistry())
	bad := good()
	bad.MetricName = ""
	var batch []client.Delivery
	for i := range 40 {
		batch = append(batch, delivery(t, uint64(i%20), bad))
	}
	require.NoError(t, c.HandleBatch(context.Background(), batch))

	lines := strings.Count(logs.String(), "\n")
	assert.Equal(t, maxRejectLogs+1, lines, "a few examples and one summary, not 40 lines")
	assert.EqualValues(t, 40, testutil.ToFloat64(c.metrics.rejected.WithLabelValues(reasonMissingField)), "every one is still counted")
	assert.NotContains(t, logs.String(), strings.Repeat("0", 70), "only the start of a payload is logged")
}

func TestHandleBatchWorksWithoutMetricsAndFromSeveralBrokersAtOnce(t *testing.T) {
	db := &fakeDB{}
	c := New(db, Options{Logger: slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil))}) // no Metrics
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for range 20 {
				assert.NoError(t, c.HandleBatch(context.Background(), []client.Delivery{delivery(t, 0, good())}))
			}
		})
	}
	wg.Wait()
	assert.Equal(t, 160, db.calls)
}

func TestMetricsStartAtZeroForEveryReason(t *testing.T) {
	c := newCollector(&fakeDB{}, nil, prometheus.NewRegistry())
	assert.Equal(t, 6, testutil.CollectAndCount(c.metrics.rejected), "a missing series would look like no problem")
}
