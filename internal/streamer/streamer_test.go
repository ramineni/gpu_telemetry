package streamer

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"gputelemetry/internal/mq/client"
	telemetryv1 "gputelemetry/proto/telemetry/v1"
)

var t0 = time.Date(2026, 7, 18, 20, 42, 34, 123456789, time.UTC) // with nanoseconds, which the database does not keep

// testRecording has n GPUs with three metrics each.
func testRecording(n int) *Recording {
	gpus := testGPUs(n)
	for i := range gpus {
		gpus[i].Index, gpus[i].Device, gpus[i].ModelName, gpus[i].Hostname = uint32(i%8), fmt.Sprintf("nvidia%d", i%8), "H100", fmt.Sprintf("host-%d", i/8)
		gpus[i].DriverVersion = "535.129.03"
		for m := range 3 {
			gpus[i].Metrics = append(gpus[i].Metrics, MetricValue{Name: fmt.Sprintf("metric_%d", m), Value: float64(i*10 + m)})
		}
	}
	return &Recording{GPUs: gpus}
}

// fakeBroker records what is published. fail, if set, decides the result of each call.
type fakeBroker struct {
	mu      sync.Mutex
	batches [][]client.Message
	fail    func(call int, ctx context.Context) error
}

func (f *fakeBroker) Publish(ctx context.Context, msgs []client.Message) error {
	f.mu.Lock()
	call := len(f.batches)
	f.batches = append(f.batches, append([]client.Message(nil), msgs...))
	fail := f.fail
	f.mu.Unlock()
	if fail != nil {
		return fail(call, ctx)
	}
	return nil
}

// calls returns how many times Publish has been called.
func (f *fakeBroker) calls() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.batches)
}

func (f *fakeBroker) messages() (all []client.Message) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, b := range f.batches {
		all = append(all, b...)
	}
	return all
}

// fakePeers answers with the next of its results each time it is asked, and with the last one after that.
type fakePeers struct {
	mu      sync.Mutex
	results []peerResult
	asked   int
}

type peerResult struct {
	peers []string
	err   error
}

func (f *fakePeers) Peers(context.Context) ([]string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	r := f.results[min(f.asked, len(f.results)-1)]
	f.asked++
	return r.peers, r.err
}

func alive(ids ...string) peerResult { return peerResult{peers: sortedIDs(ids)} }

type rig struct {
	*Streamer
	broker *fakeBroker
	logs   *bytes.Buffer
	reg    *prometheus.Registry
	now    time.Time
}

// newRig returns a Streamer with the given ID, over a fake clock that starts at t0.
func newRig(t *testing.T, rec *Recording, self string, peers *fakePeers, mod ...func(*Options)) *rig {
	t.Helper()
	r := &rig{broker: &fakeBroker{}, logs: &bytes.Buffer{}, reg: prometheus.NewRegistry(), now: t0}
	opts := Options{SelfID: self, BatchSize: 4, Logger: slog.New(slog.NewTextHandler(r.logs, &slog.HandlerOptions{Level: slog.LevelDebug})), Metrics: NewMetrics(r.reg, len(rec.GPUs))}
	for _, m := range mod {
		m(&opts)
	}
	s, err := New(rec, peers, r.broker, opts)
	require.NoError(t, err)
	s.now = func() time.Time { return r.now }
	r.Streamer = s
	return r
}

func decode(t *testing.T, m client.Message) *telemetryv1.Reading {
	t.Helper()
	var r telemetryv1.Reading
	require.NoError(t, proto.Unmarshal(m.Payload, &r))
	return &r
}

func (r *rig) counter(c prometheus.Collector) float64 { return testutil.ToFloat64(c) }

func TestStreamersShareTheRecordingWithNothingSentTwiceOrMissed(t *testing.T) {
	rec := testRecording(20)
	ids := []string{"10.0.0.1", "10.0.0.2", "10.0.0.3"}
	sent := map[string]string{} // message ID -> which streamer sent it
	for _, self := range ids {
		r := newRig(t, rec, self, &fakePeers{results: []peerResult{alive(ids...)}})
		r.sendPass(context.Background())
		for _, m := range r.broker.messages() {
			assert.NotContains(t, sent, m.ID, "%s and %s both sent it", sent[m.ID], self)
			sent[m.ID] = self
		}
	}
	assert.Len(t, sent, rec.Readings(), "every reading was sent by exactly one streamer")
}

func TestAPassSendsReadingsInBatchesWithTheGPUDetailsAndTheTimeOfThePass(t *testing.T) {
	rec := testRecording(5) // 15 readings
	r := newRig(t, rec, "10.0.0.1", &fakePeers{results: []peerResult{alive("10.0.0.1")}})
	r.sendPass(context.Background())

	var sizes []int
	for _, b := range r.broker.batches {
		sizes = append(sizes, len(b))
	}
	assert.Equal(t, []int{4, 4, 4, 3}, sizes, "full batches, then the rest")

	msgs := r.broker.messages()
	require.Len(t, msgs, 15)
	ids := map[string]bool{}
	for _, m := range msgs {
		assert.False(t, ids[m.ID], "IDs are unique: %s", m.ID)
		ids[m.ID] = true
	}
	rd := decode(t, msgs[0])
	g := rec.GPUs[0]
	assert.Equal(t, g.UUID, rd.GpuUuid)
	assert.Equal(t, "metric_0", rd.MetricName)
	assert.Equal(t, 0.0, rd.Value)
	assert.Equal(t, g.Hostname, rd.Hostname)
	assert.Equal(t, g.Device, rd.Device)
	assert.Equal(t, "H100", rd.ModelName)
	assert.Equal(t, "535.129.03", rd.DriverVersion)
	at := t0.Truncate(time.Microsecond)
	assert.Equal(t, at, rd.Timestamp.AsTime(), "the time of the pass, cut to what the database keeps")
	assert.Equal(t, fmt.Sprintf("%s/metric_0/%d", g.UUID, at.UnixMicro()), msgs[0].ID, "the ID is the GPU, metric and time")
	assert.EqualValues(t, 15, r.counter(r.m.sent))
	assert.Equal(t, 1, testutil.CollectAndCount(r.m.passDuration))
}

func TestEachPassCarriesTheTimeItWasSent(t *testing.T) {
	r := newRig(t, testRecording(2), "10.0.0.1", &fakePeers{results: []peerResult{alive("10.0.0.1")}})
	r.sendPass(context.Background())
	r.now = r.now.Add(10 * time.Second)
	r.sendPass(context.Background())

	msgs := r.broker.messages()
	require.Len(t, msgs, 12)
	assert.Equal(t, t0.Truncate(time.Microsecond), decode(t, msgs[0]).Timestamp.AsTime())
	assert.Equal(t, t0.Add(10*time.Second).Truncate(time.Microsecond), decode(t, msgs[6]).Timestamp.AsTime())
	assert.NotEqual(t, msgs[0].ID, msgs[6].ID, "the same reading in a later pass is a new reading")
}

func TestNothingIsSentUntilTheStreamerIsInThePeerList(t *testing.T) {
	peers := &fakePeers{results: []peerResult{alive("10.0.0.2"), alive("10.0.0.2", "10.0.0.1")}}
	r := newRig(t, testRecording(20), "10.0.0.1", peers)

	r.sendPass(context.Background())
	assert.Empty(t, r.broker.messages(), "this streamer is not in the list, so a streamer sending all would be a duplicate")
	assert.Contains(t, r.logs.String(), "not in the list yet")
	assert.Zero(t, r.counter(r.m.owned))
	assert.EqualValues(t, 1, r.counter(r.m.peers))

	r.sendPass(context.Background())
	assert.NotEmpty(t, r.broker.messages())
	assert.Greater(t, r.counter(r.m.owned), 0.0)
	assert.EqualValues(t, 2, r.counter(r.m.peers))
}

func TestALookupThatFailsKeepsTheLastList(t *testing.T) {
	ids := []string{"10.0.0.1", "10.0.0.2"}
	for name, bad := range map[string]peerResult{
		"error":        {err: errors.New("no such host")},
		"empty answer": {peers: nil},
	} {
		t.Run(name, func(t *testing.T) {
			peers := &fakePeers{results: []peerResult{alive(ids...), bad, bad, alive(ids...)}}
			r := newRig(t, testRecording(20), "10.0.0.1", peers)
			r.sendPass(context.Background())
			first := len(r.broker.messages())
			require.Positive(t, first)

			r.sendPass(context.Background())
			r.sendPass(context.Background())
			assert.Equal(t, 3*first, len(r.broker.messages()), "the same GPUs are sent while the lookup fails")
			assert.Equal(t, 1, bytes.Count(r.logs.Bytes(), []byte("keeping the last list")), "a failure is logged once, not on every pass")

			r.sendPass(context.Background())
			assert.Contains(t, r.logs.String(), "works again")
			assert.Equal(t, 1, bytes.Count(r.logs.Bytes(), []byte("list of streamers changed")), "an unchanged list is not announced again")
		})
	}
}

func TestWithoutAnyListNothingIsSent(t *testing.T) {
	r := newRig(t, testRecording(5), "10.0.0.1", &fakePeers{results: []peerResult{{err: errors.New("no such host")}}})
	r.sendPass(context.Background())
	assert.Empty(t, r.broker.messages(), "with no list the streamer cannot tell which GPUs are its own")
}

func TestWhenAStreamerLeavesTheOthersTakeOnlyItsGPUs(t *testing.T) {
	rec := testRecording(30)
	ids := []string{"10.0.0.1", "10.0.0.2", "10.0.0.3"}
	peers := &fakePeers{results: []peerResult{alive(ids...), alive("10.0.0.1", "10.0.0.3")}}
	r := newRig(t, rec, "10.0.0.1", peers)
	r.sendPass(context.Background())
	before := map[string]bool{}
	for _, m := range r.broker.messages() {
		before[decode(t, m).GpuUuid] = true
	}
	r.broker.batches = nil
	r.sendPass(context.Background())
	after := map[string]bool{}
	for _, m := range r.broker.messages() {
		after[decode(t, m).GpuUuid] = true
	}
	for uuid := range before {
		assert.True(t, after[uuid], "a GPU this streamer already had must stay with it")
	}
	assert.Greater(t, len(after), len(before), "it took over some of the GPUs of the one that left")
}

func TestFailedBatchesAreDroppedAndCountedAndTheRestIsStillSent(t *testing.T) {
	r := newRig(t, testRecording(5), "10.0.0.1", &fakePeers{results: []peerResult{alive("10.0.0.1")}})
	r.broker.fail = func(call int, _ context.Context) error {
		if call == 1 {
			return fmt.Errorf("%w (last broker error: unavailable)", context.DeadlineExceeded)
		}
		return nil
	}
	r.sendPass(context.Background())

	assert.Len(t, r.broker.batches, 4, "the pass went on after the failed batch")
	assert.EqualValues(t, 11, r.counter(r.m.sent))
	assert.EqualValues(t, 4, r.counter(r.m.dropped.WithLabelValues(dropTimeout)))
	assert.Equal(t, 1, bytes.Count(r.logs.Bytes(), []byte("readings are being dropped")))

	r.sendPass(context.Background())
	assert.Contains(t, r.logs.String(), "publishing recovered")
}

func TestFailuresAreLoggedLoudlyOnlyWhenTheyStart(t *testing.T) {
	r := newRig(t, testRecording(5), "10.0.0.1", &fakePeers{results: []peerResult{alive("10.0.0.1")}})
	r.broker.fail = func(int, context.Context) error { return errors.New("all brokers are down") }
	for range 3 {
		r.sendPass(context.Background())
	}
	assert.Equal(t, 1, bytes.Count(r.logs.Bytes(), []byte("level=WARN msg=\"cannot publish")), "12 failed batches, one warning")
	assert.EqualValues(t, 45, r.counter(r.m.dropped.WithLabelValues(dropError)))
}

func TestASecondOutageIsLoggedLoudlyAgain(t *testing.T) {
	r := newRig(t, testRecording(1), "10.0.0.1", &fakePeers{results: []peerResult{alive("10.0.0.1")}})
	down := true
	r.broker.fail = func(int, context.Context) error {
		if down {
			return errors.New("all brokers are down")
		}
		return nil
	}
	r.sendPass(context.Background()) // first outage
	down = false
	r.sendPass(context.Background())
	r.sendPass(context.Background())
	down = true
	r.sendPass(context.Background()) // second outage

	assert.Equal(t, 2, bytes.Count(r.logs.Bytes(), []byte("cannot publish")), "each outage is announced once")
	assert.Equal(t, 1, bytes.Count(r.logs.Bytes(), []byte("publishing recovered")), "and its end is announced once")
}

func TestTheReasonForADropIsTheCauseOfTheFailure(t *testing.T) {
	for name, tc := range map[string]struct {
		err    error
		reason string
	}{
		"timeout":  {fmt.Errorf("publish: %w", context.DeadlineExceeded), dropTimeout},
		"rejected": {fmt.Errorf("%w: invalid argument", client.ErrInvalid), dropRejected},
		"other":    {client.ErrClosed, dropError},
	} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t, testRecording(1), "10.0.0.1", &fakePeers{results: []peerResult{alive("10.0.0.1")}})
			r.broker.fail = func(int, context.Context) error { return tc.err }
			r.sendPass(context.Background())
			assert.EqualValues(t, 3, r.counter(r.m.dropped.WithLabelValues(tc.reason)))
		})
	}
}

func TestOnlyWhatTheClientDidNotStoreIsCountedAsDropped(t *testing.T) {
	r := newRig(t, testRecording(1), "10.0.0.1", &fakePeers{results: []peerResult{alive("10.0.0.1")}})
	r.broker.fail = func(int, context.Context) error {
		return &client.PublishError{Stored: 2, Err: context.DeadlineExceeded}
	}
	r.sendPass(context.Background())
	assert.EqualValues(t, 2, r.counter(r.m.sent))
	assert.EqualValues(t, 1, r.counter(r.m.dropped.WithLabelValues(dropTimeout)))
}

func TestShuttingDownMidPassStopsWithoutCountingDrops(t *testing.T) {
	r := newRig(t, testRecording(5), "10.0.0.1", &fakePeers{results: []peerResult{alive("10.0.0.1")}})
	ctx, cancel := context.WithCancel(context.Background())
	r.broker.fail = func(call int, ctx context.Context) error {
		if call == 1 {
			cancel() // the pod is told to stop while a batch is in flight
			return ctx.Err()
		}
		return nil
	}
	r.sendPass(ctx)
	assert.Len(t, r.broker.batches, 2, "no more batches after the stop")
	assert.EqualValues(t, 4, r.counter(r.m.sent), "what was stored before the stop is counted")
	assert.Zero(t, r.counter(r.m.dropped.WithLabelValues(dropError))+r.counter(r.m.dropped.WithLabelValues(dropTimeout)))
	assert.Contains(t, r.logs.String(), "stopping in the middle of a pass")
}

func TestAStreamerThatHasBeenToldToStopSendsNothing(t *testing.T) {
	r := newRig(t, testRecording(5), "10.0.0.1", &fakePeers{results: []peerResult{alive("10.0.0.1")}})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	r.sendPass(ctx)
	assert.Empty(t, r.broker.messages())
}

func TestABatchThatHangsIsGivenUpAfterThePublishTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t, testRecording(1), "10.0.0.1", &fakePeers{results: []peerResult{alive("10.0.0.1")}},
			func(o *Options) { o.PublishTimeout = 5 * time.Second })
		r.broker.fail = func(_ int, ctx context.Context) error { <-ctx.Done(); return ctx.Err() }
		start := time.Now()
		r.sendPass(context.Background())
		assert.Equal(t, 5*time.Second, time.Since(start), "the pass waited for the limit and no longer")
		assert.EqualValues(t, 3, r.counter(r.m.dropped.WithLabelValues(dropTimeout)))
	})
}

func TestRunSendsAPassEveryIntervalUntilItIsStopped(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t, testRecording(1), "10.0.0.1", &fakePeers{results: []peerResult{alive("10.0.0.1")}},
			func(o *Options) { o.BatchSize = 100 })
		r.Streamer.now = time.Now
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() { done <- r.Run(ctx) }()

		synctest.Wait()
		assert.Equal(t, 1, r.broker.calls(), "the first pass is sent at once")
		time.Sleep(10 * time.Second)
		synctest.Wait()
		assert.Equal(t, 2, r.broker.calls())
		time.Sleep(25 * time.Second)
		synctest.Wait()
		assert.Equal(t, 4, r.broker.calls(), "two more at 20 s and 30 s")

		cancel()
		synctest.Wait()
		assert.NoError(t, <-done)
		time.Sleep(time.Minute)
		assert.Equal(t, 4, r.broker.calls(), "nothing after the stop")
	})
}

func TestAPassThatTakesLongerThanTheIntervalIsReported(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t, testRecording(1), "10.0.0.1", &fakePeers{results: []peerResult{alive("10.0.0.1")}},
			func(o *Options) { o.BatchSize = 100; o.Interval = 2 * time.Second })
		r.Streamer.now = time.Now
		r.broker.fail = func(int, context.Context) error { time.Sleep(3 * time.Second); return nil }
		r.sendPass(context.Background())
		assert.EqualValues(t, 1, r.counter(r.m.overruns))
		assert.Contains(t, r.logs.String(), "took longer than the interval")
	})
}

func TestNewChecksItsArguments(t *testing.T) {
	rec, peers, pub := testRecording(1), StaticPeers("a"), &fakeBroker{}
	for name, tc := range map[string]struct {
		rec  *Recording
		opts Options
		want string
	}{
		"no ID":            {rec, Options{}, "SelfID"},
		"no recording":     {nil, Options{SelfID: "a"}, "no GPUs"},
		"empty recording":  {&Recording{}, Options{SelfID: "a"}, "no GPUs"},
		"negative batch":   {rec, Options{SelfID: "a", BatchSize: -1}, "negative"},
		"negative timeout": {rec, Options{SelfID: "a", PublishTimeout: -1}, "negative"},
		"negative pause":   {rec, Options{SelfID: "a", Interval: -1}, "negative"},
	} {
		_, err := New(tc.rec, peers, pub, tc.opts)
		require.Error(t, err, name)
		assert.Contains(t, err.Error(), tc.want, name)
	}
	s, err := New(rec, peers, pub, Options{SelfID: "10.0.0.1"})
	require.NoError(t, err)
	assert.Equal(t, 10*time.Second, s.opts.Interval)
	assert.Equal(t, 5*time.Second, s.opts.PublishTimeout)
	assert.Equal(t, 100, s.opts.BatchSize)
}

func TestWorksWithoutMetricsAndMetricsStartAtZero(t *testing.T) {
	s, err := New(testRecording(1), StaticPeers("10.0.0.1"), &fakeBroker{}, Options{SelfID: "10.0.0.1", Logger: slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil))})
	require.NoError(t, err)
	s.sendPass(context.Background()) // no Metrics: must not panic

	m := NewMetrics(prometheus.NewRegistry(), 247)
	assert.Equal(t, 4, testutil.CollectAndCount(m.dropped), "a missing series would look like no problem")
	assert.EqualValues(t, 0, testutil.ToFloat64(m.owned))
}
