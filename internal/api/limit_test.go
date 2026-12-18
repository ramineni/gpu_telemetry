package api

import (
	"context"
	"net/http"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"gputelemetry/internal/store"
)

// heldReader answers a request only when the test says so, so that the test
// knows exactly how many requests are in progress.
type heldReader struct {
	entered chan struct{} // one value for each request that reached the database
	release chan struct{} // closed to let every held request finish
}

func newHeldReader() *heldReader {
	return &heldReader{entered: make(chan struct{}, 100), release: make(chan struct{})}
}

func (h *heldReader) ListGPUs(ctx context.Context, _ string, _ int) (store.GPUPage, error) {
	h.entered <- struct{}{}
	select {
	case <-h.release:
		return store.GPUPage{}, nil
	case <-ctx.Done():
		return store.GPUPage{}, ctx.Err()
	}
}

func (h *heldReader) ReadReadings(context.Context, store.ReadingsQuery) (store.ReadingsPage, error) {
	return store.ReadingsPage{}, nil
}

// Each request in progress holds rows and JSON in memory, so a burst of slow
// requests must not all be taken. The extra ones are refused at once, without
// queueing, and are not mistaken for a database failure.
func TestRequestsBeyondTheLimitAreRefusedAtOnceAndCounted(t *testing.T) {
	const limit = 3
	reader := newHeldReader()
	reg := prometheus.NewRegistry()
	metrics := NewMetrics(reg)
	a := New(Options{Reader: reader, MaxRequests: limit, Metrics: metrics})

	done := make(chan int, limit)
	for range limit {
		go func() { done <- get(a.Handler(), "/api/v1/gpus").Code }()
	}
	for range limit {
		<-reader.entered // all three are now inside, holding their slots
	}

	rec := get(a.Handler(), "/api/v1/gpus")
	assert.Equal(t, http.StatusServiceUnavailable, rec.Code, "the request over the limit")
	assert.Equal(t, "1", rec.Header().Get("Retry-After"))
	assert.Equal(t, "application/problem+json", rec.Header().Get("Content-Type"))
	assert.Equal(t, "the gateway is busy, try again shortly", decode(t, rec)["detail"])
	assert.EqualValues(t, 1, testutil.ToFloat64(metrics.shed))
	assert.Len(t, reader.entered, 0, "the refused request never reached the database")

	close(reader.release)
	for range limit {
		assert.Equal(t, http.StatusOK, <-done)
	}
	assert.Equal(t, http.StatusOK, get(a.Handler(), "/api/v1/gpus").Code, "the slots are free again")
	assert.EqualValues(t, 1, testutil.ToFloat64(metrics.shed))
}

func TestTheLimitDefaultsAndWorksWithoutMetrics(t *testing.T) {
	for _, max := range []int{0, -1} {
		a := New(Options{Reader: &fakeReader{}, MaxRequests: max})
		require.Equal(t, http.StatusOK, get(a.Handler(), "/api/v1/gpus").Code, "max %d", max)
	}
	var m *Metrics
	m.shedRequest() // a nil *Metrics records nothing
}
