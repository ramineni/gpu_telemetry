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

func TestAStreamerCountsItselfWhenDNSLeavesItOut(t *testing.T) {
	rec := testRecording(20)
	both := []string{"10.0.0.1", "10.0.0.2"}
	for name, answers := range map[string][]peerResult{
		// A new pod is listed by DNS only after a delay.
		"not listed yet": {alive("10.0.0.2"), alive(both...)},
		// A pod being stopped is taken off at once, while its drain still runs.
		"already taken off": {alive(both...), alive("10.0.0.2")},
	} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t, rec, "10.0.0.1", &fakePeers{results: answers})
			want := gpusOf(t, newRigSent(t, rec, "10.0.0.1", both))

			r.sendPass(context.Background())
			assert.Equal(t, want, gpusOf(t, r.broker.messages()), "it sends its own share, as if it were listed")
			assert.EqualValues(t, 2, r.counter(r.m.peers))
			assert.EqualValues(t, len(want), r.counter(r.m.owned))

			r.broker.batches = nil
			r.sendPass(context.Background())
			assert.Equal(t, want, gpusOf(t, r.broker.messages()), "the list did not change, so neither does its share")
			assert.Equal(t, 1, bytes.Count(r.logs.Bytes(), []byte("list of streamers changed")))
		})
	}
}

// gpusOf returns the GPUs that msgs carry readings of.
func gpusOf(t *testing.T, msgs []client.Message) map[string]bool {
	t.Helper()
	gpus := map[string]bool{}
	for _, m := range msgs {
		gpus[decode(t, m).GpuUuid] = true
	}
	return gpus
}

// newRigSent returns what self sends in one pass when the list is peers.
func newRigSent(t *testing.T, rec *Recording, self string, peers []string) []client.Message {
	t.Helper()
	r := newRig(t, rec, self, &fakePeers{results: []peerResult{alive(peers...)}})
	r.sendPass(context.Background())
	return r.broker.messages()
}

func TestGPUsGivenAwayAreStillSentForTheHandoffPasses(t *testing.T) {
	rec := testRecording(30)
	one, three := []string{"10.0.0.1"}, []string{"10.0.0.1", "10.0.0.2", "10.0.0.3"}
	all := gpusOf(t, newRigSent(t, rec, "10.0.0.1", one))
	mine := gpusOf(t, newRigSent(t, rec, "10.0.0.1", three))
	require.Less(t, len(mine), len(all), "the test needs GPUs to move")

	for _, passes := range []int{0, 1, 3} {
		t.Run(fmt.Sprint(passes, " passes"), func(t *testing.T) {
			r := newRig(t, rec, "10.0.0.1", &fakePeers{results: []peerResult{alive(one...), alive(three...)}}, func(o *Options) { o.HandoffPasses = passes })
			r.sendPass(context.Background()) // alone: everything; the first list is not a change
			assert.Zero(t, r.counter(r.m.handoff))

			for pass := 1; pass <= passes+1; pass++ {
				r.broker.batches = nil
				r.sendPass(context.Background())
				got := r.broker.messages()
				if pass <= passes {
					assert.Equal(t, all, gpusOf(t, got), "pass %d: still sending what it gave away", pass)
					assert.Len(t, got, len(all)*3, "pass %d: each reading once, no GPU twice", pass)
				} else {
					assert.Equal(t, mine, gpusOf(t, got), "after the overlap only its own share")
					assert.Zero(t, r.counter(r.m.handoff))
				}
			}
			assert.EqualValues(t, len(mine), r.counter(r.m.owned), "owned counts its share only, never the handoff")
		})
	}
}

func TestAChangeDuringAHandoffStartsANewOneFromWhatWasBeingSent(t *testing.T) {
	rec := testRecording(30)
	one := []string{"10.0.0.1"}
	two := []string{"10.0.0.1", "10.0.0.2"}
	three := []string{"10.0.0.1", "10.0.0.2", "10.0.0.3"}
	all := gpusOf(t, newRigSent(t, rec, "10.0.0.1", one))
	mine := gpusOf(t, newRigSent(t, rec, "10.0.0.1", three))

	peers := &fakePeers{results: []peerResult{alive(one...), alive(two...), alive(three...)}}
	r := newRig(t, rec, "10.0.0.1", peers, func(o *Options) { o.HandoffPasses = 2 })
	r.sendPass(context.Background()) // alone
	r.sendPass(context.Background()) // two streamers: handoff pass 1 of 2
	r.broker.batches = nil
	r.sendPass(context.Background()) // three: a new handoff of 2 passes, from all it was sending
	assert.Equal(t, all, gpusOf(t, r.broker.messages()), "nothing is let go before a full overlap")
	r.broker.batches = nil
	r.sendPass(context.Background())
	assert.Equal(t, all, gpusOf(t, r.broker.messages()))
	r.broker.batches = nil
	r.sendPass(context.Background())
	assert.Equal(t, mine, gpusOf(t, r.broker.messages()))
}

func TestALeavingStreamerKeepsItsGPUsAndTakesNoOthers(t *testing.T) {
	rec := testRecording(30)
	all := []string{"10.0.0.1", "10.0.0.2", "10.0.0.3"}
	mine := gpusOf(t, newRigSent(t, rec, "10.0.0.1", all))
	// 10.0.0.1 and 10.0.0.2 are both being stopped: DNS drops one, then both.
	peers := &fakePeers{results: []peerResult{alive(all...), alive("10.0.0.1", "10.0.0.3"), alive("10.0.0.3")}}
	r := newRig(t, rec, "10.0.0.1", peers, func(o *Options) { o.HandoffPasses = 3 })
	r.sendPass(context.Background())
	r.sendPass(context.Background()) // 10.0.0.2 left: this one takes some of its GPUs, with a handoff
	took := gpusOf(t, r.broker.messages())
	r.broker.batches = nil
	r.sendPass(context.Background()) // now this one is taken off too
	assert.Equal(t, took, gpusOf(t, r.broker.messages()), "a leaving streamer keeps what it was sending")
	assert.NotEqual(t, len(rec.GPUs), len(gpusOf(t, r.broker.messages())), "it did not count itself in with the one survivor and take everything")
	assert.Contains(t, r.logs.String(), "no longer listed")
	assert.Subset(t, keys(took), keys(mine))
}

func keys(m map[string]bool) (out []string) {
	for k := range m {
		out = append(out, k)
	}
	return out
}

func TestAStreamerLeftWithNoGPUsStillSendsItsHandoff(t *testing.T) {
	rec := testRecording(1)
	self := "10.0.0.1"
	var other string // a peer that wins the only GPU
	for i := 2; other == ""; i++ {
		if id := fmt.Sprintf("10.0.0.%d", i); Owner(rec.GPUs[0].UUID, []string{self, id}) == id {
			other = id
		}
	}
	r := newRig(t, rec, self, &fakePeers{results: []peerResult{alive(self), alive(self, other)}}, func(o *Options) { o.HandoffPasses = 1 })
	r.sendPass(context.Background())
	r.broker.batches = nil
	r.sendPass(context.Background())
	assert.Len(t, r.broker.messages(), 3, "it owns nothing now, but still sends the GPU it gave away")
	assert.Zero(t, r.counter(r.m.owned))
	r.broker.batches = nil
	r.sendPass(context.Background())
	assert.Empty(t, r.broker.messages(), "and then stops")
}

func TestAGPUWonBackDuringAHandoffIsSentOnce(t *testing.T) {
	rec := testRecording(30)
	one, three := []string{"10.0.0.1"}, []string{"10.0.0.1", "10.0.0.2", "10.0.0.3"}
	all := gpusOf(t, newRigSent(t, rec, "10.0.0.1", one))
	peers := &fakePeers{results: []peerResult{alive(one...), alive(three...), alive(one...)}}
	r := newRig(t, rec, "10.0.0.1", peers, func(o *Options) { o.HandoffPasses = 3 })
	r.sendPass(context.Background())
	r.sendPass(context.Background())
	r.broker.batches = nil
	r.sendPass(context.Background()) // alone again: everything is its own, nothing to hand off
	msgs := r.broker.messages()
	assert.Equal(t, all, gpusOf(t, msgs))
	assert.Len(t, msgs, len(all)*3, "each reading once")
	assert.Zero(t, r.counter(r.m.handoff))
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

// With every broker down each batch waits for its own timeout, so a long pass
// would take minutes and send readings stamped with the time it started. A pass
// stops at one interval, and everything it did not send is counted.
func TestAPassStopsAtTheIntervalWhenEveryBatchTimesOut(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t, testRecording(20), "10.0.0.1", &fakePeers{results: []peerResult{alive("10.0.0.1")}},
			func(o *Options) { o.PublishTimeout = 5 * time.Second; o.Interval = 12 * time.Second })
		r.broker.fail = func(_ int, ctx context.Context) error { <-ctx.Done(); return ctx.Err() }
		start := time.Now()
		r.sendPass(context.Background())

		assert.Equal(t, 12*time.Second, time.Since(start), "the pass stopped at the interval, not after 15 batches of 5 s")
		assert.Equal(t, 3, r.broker.calls(), "two batches timed out, and the third was cut by the pass limit")
		dropped := func(reason string) float64 { return r.counter(r.m.dropped.WithLabelValues(reason)) }
		assert.EqualValues(t, 12, dropped(dropTimeout), "three batches of four were tried")
		assert.EqualValues(t, 48, dropped(dropDeadline), "the other 12 batches were never tried")
		assert.EqualValues(t, 60, dropped(dropTimeout)+dropped(dropDeadline), "every reading of the 20 GPUs is accounted for")
		assert.Contains(t, r.logs.String(), "reached its time limit")
		assert.True(t, r.dropping)
	})
}

// A slow pass that reaches its limit while the brokers still answer loses only
// what it had not sent, and the next pass starts normally.
func TestAPassThatReachesTheLimitWhileBrokersAnswerSlowlyDropsOnlyTheRest(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t, testRecording(4), "10.0.0.1", &fakePeers{results: []peerResult{alive("10.0.0.1")}},
			func(o *Options) { o.Interval = 5 * time.Second }) // 12 readings in batches of 4
		r.broker.fail = func(int, context.Context) error { time.Sleep(3 * time.Second); return nil }
		r.sendPass(context.Background())
		// Batch 1 ends at 3 s and batch 2 at 6 s, past the limit: its answer
		// still counts, and the third batch is never started.
		assert.Equal(t, 2, r.broker.calls())
		assert.EqualValues(t, 8, r.counter(r.m.sent))
		assert.EqualValues(t, 4, r.counter(r.m.dropped.WithLabelValues(dropDeadline)))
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
		"negative handoff": {rec, Options{SelfID: "a", HandoffPasses: -1}, "negative"},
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
	assert.Equal(t, 5, testutil.CollectAndCount(m.dropped), "a missing series would look like no problem")
	assert.EqualValues(t, 0, testutil.ToFloat64(m.owned))
}
