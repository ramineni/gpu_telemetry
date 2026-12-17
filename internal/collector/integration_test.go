package collector

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"

	"gputelemetry/internal/mq/client"
	"gputelemetry/internal/store/storetest"
)

// These tests send real messages through a Collector into PostgreSQL; see
// package storetest for how to run them.

func TestCollectorSavesMessagesToPostgreSQLAndToleratesRedelivery(t *testing.T) {
	d := storetest.New(t)
	c := newCollector(d.TelemetryDB, nil, prometheus.NewRegistry())

	var batch []client.Delivery
	for g, uuid := range []string{"GPU-a", "GPU-b", "GPU-c"} {
		for m, metric := range []string{"DCGM_FI_DEV_GPU_UTIL", "DCGM_FI_DEV_GPU_TEMP"} {
			r := good()
			r.GpuUuid, r.GpuIndex, r.MetricName, r.Value = uuid, uint32(g), metric, float64(10*g+m)
			batch = append(batch, delivery(t, uint64(g*2+m), r))
		}
	}
	ctx := context.Background()
	require.NoError(t, c.HandleBatch(ctx, batch))
	assert.Equal(t, 3, d.Count(t, "gpus"))
	assert.Equal(t, 6, d.Count(t, "telemetry"))

	// The broker delivers the same batch again, as after a lost acknowledgement.
	require.NoError(t, c.HandleBatch(ctx, batch))
	assert.Equal(t, 6, d.Count(t, "telemetry"), "a repeat adds nothing")
	assert.EqualValues(t, 6, testutil.ToFloat64(c.metrics.saved))
	assert.EqualValues(t, 6, testutil.ToFloat64(c.metrics.duplicates))

	var value float64
	require.NoError(t, d.Pool.QueryRow(ctx, `SELECT value FROM telemetry WHERE gpu_uuid = 'GPU-c' AND metric_name = 'DCGM_FI_DEV_GPU_TEMP' AND ts = $1`,
		now).Scan(&value))
	assert.Equal(t, 21.0, value)
}

func TestCollectorDoesNotLetOneBadMessageBlockTheBatch(t *testing.T) {
	d := storetest.New(t)
	c := newCollector(d.TelemetryDB, nil, prometheus.NewRegistry())

	nul := good()
	nul.Pod = "pod\x00name" // PostgreSQL would refuse this row, and with it the whole batch
	other := good()
	other.MetricName = "DCGM_FI_DEV_GPU_TEMP"
	require.NoError(t, c.HandleBatch(context.Background(), []client.Delivery{delivery(t, 0, nul), delivery(t, 1, other)}))

	assert.Equal(t, 1, d.Count(t, "telemetry"))
	assert.EqualValues(t, 1, testutil.ToFloat64(c.metrics.rejected.WithLabelValues(reasonBadText)))
}

func TestCollectorReturnsAnErrorWhileTheDatabaseIsClosed(t *testing.T) {
	d := storetest.New(t)
	c := newCollector(d.TelemetryDB, nil, prometheus.NewRegistry())
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_, err := d.Pool.Exec(ctx, `ALTER TABLE telemetry RENAME TO telemetry_gone`) // the outage
	require.NoError(t, err)

	err = c.HandleBatch(context.Background(), []client.Delivery{delivery(t, 0, good())})
	require.Error(t, err, "the batch must be redelivered, not acknowledged")
	assert.EqualValues(t, 1, testutil.ToFloat64(c.metrics.saveErrors))
	assert.Zero(t, d.Count(t, "gpus"), "the GPU row was rolled back with the failed insert")
}

func TestSeveralCollectorsSaveOverlappingBatchesTogether(t *testing.T) {
	d := storetest.New(t)
	var wg sync.WaitGroup
	for w := range 6 {
		wg.Go(func() {
			c := newCollector(d.TelemetryDB, nil, prometheus.NewRegistry())
			for i := range 20 {
				var batch []client.Delivery
				for g := range 5 {
					r := good()
					r.GpuUuid = "GPU-" + string(rune('a'+(g+w)%5))
					r.Timestamp = timestamppb.New(now.Add(time.Duration(i) * time.Second))
					batch = append(batch, delivery(t, uint64(g), r))
				}
				assert.NoError(t, c.HandleBatch(context.Background(), batch))
			}
		})
	}
	wg.Wait()
	assert.Equal(t, 5, d.Count(t, "gpus"))
	assert.Equal(t, 5*20, d.Count(t, "telemetry"), "all six collectors saved the same readings, which are kept once")
}
