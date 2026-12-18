package client

import (
	"context"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	mqv1 "gputelemetry/proto/mq/v1"
)

func fastCollectorClient(t *testing.T, r Resolver, mod ...func(*CollectorClientOptions)) *CollectorClient {
	t.Helper()
	o := CollectorClientOptions{
		BatchSize: 7, FetchWait: 50 * time.Millisecond, ErrorBackoffMin: 5 * time.Millisecond, ErrorBackoffMax: 20 * time.Millisecond,
		AckTimeout: time.Second, ShutdownGrace: 2 * time.Second, RefreshInterval: 30 * time.Millisecond, GateRecheck: 5 * time.Millisecond, Logger: quiet,
	}
	for _, m := range mod {
		m(&o)
	}
	c, err := NewCollectorClient(r, o)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// running is a CollectorClient.Run in a goroutine.
type running struct {
	cancel context.CancelFunc
	done   chan error
}

func run(t *testing.T, c *CollectorClient, h Handler) *running {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	r := &running{cancel: cancel, done: make(chan error, 1)}
	go func() { r.done <- c.Run(ctx, h) }()
	t.Cleanup(func() { r.stop(t) })
	return r
}

// stop cancels Run and waits for it, so no goroutine outlives the test.
func (r *running) stop(t *testing.T) {
	t.Helper()
	r.cancel()
	select {
	case err := <-r.done:
		if err != nil {
			t.Errorf("Run returned %v, want nil", err)
		}
		r.done <- nil // a second stop must not block
	case <-time.After(5 * time.Second):
		t.Error("Run did not return after cancel")
	}
}

// onceThenEmpty returns a fetch function that hands out first once and then
// behaves like an empty broker.
func onceThenEmpty(first *mqv1.FetchResponse) func(context.Context, *mqv1.FetchRequest) (*mqv1.FetchResponse, error) {
	var sent atomic.Bool
	return func(ctx context.Context, req *mqv1.FetchRequest) (*mqv1.FetchResponse, error) {
		if sent.CompareAndSwap(false, true) {
			return first, nil
		}
		return longPoll(ctx, req)
	}
}

func TestCollectorClientAcknowledgesAfterTheHandlerSucceeds(t *testing.T) {
	s := &stub{fetch: onceThenEmpty(batchOf("L1", 10*time.Second, 5, 6))}
	var got []Delivery
	var mu sync.Mutex
	c := fastCollectorClient(t, Static(startStub(t, s)))
	run(t, c, func(_ context.Context, b []Delivery) error {
		mu.Lock()
		got = append(got, b...)
		mu.Unlock()
		return nil
	})
	require.Eventually(t, func() bool { return s.acks.Load() == 1 }, 3*time.Second, tick, "an acknowledgement")

	mu.Lock()
	defer mu.Unlock()
	if len(got) != 2 || got[0].Offset != 5 || got[0].Message.ID != "id5" || string(got[1].Message.Payload) != "payload6" || got[0].Attempt != 1 {
		t.Errorf("handler received %+v", got)
	}
	if ack := s.lastAck(); ack.LogId != "L1" || !slices.Equal(ack.Offsets, []uint64{5, 6}) {
		t.Errorf("acknowledged %v in log %q, want offsets [5 6] in L1", ack.Offsets, ack.LogId)
	}
	if req := s.fetchReqs[0]; req.MaxMessages != 7 || req.MaxWait.AsDuration() != 50*time.Millisecond {
		t.Errorf("fetch request = %v", req)
	}
}

func TestCollectorClientLeavesFailedBatchesUnacknowledged(t *testing.T) {
	for name, fail := range map[string]func() error{
		"handler error": func() error { return errTest },
		"handler panic": func() error { panic("boom") },
	} {
		t.Run(name, func(t *testing.T) {
			var fetches atomic.Int64
			s := &stub{fetch: func(ctx context.Context, req *mqv1.FetchRequest) (*mqv1.FetchResponse, error) {
				if fetches.Add(1) <= 2 { // the same batch comes back, as after a lease expiry
					return batchOf("L", 10*time.Second, 1), nil
				}
				return longPoll(ctx, req)
			}}
			var calls atomic.Int64
			c := fastCollectorClient(t, Static(startStub(t, s)))
			run(t, c, func(context.Context, []Delivery) error {
				if calls.Add(1) == 1 {
					return fail()
				}
				return nil
			})
			require.Eventually(t, func() bool { return s.acks.Load() == 1 }, 3*time.Second, tick, "the redelivered batch to be acknowledged")
			if calls.Load() != 2 {
				t.Errorf("handler ran %d times, want 2", calls.Load())
			}
		})
	}
}

func TestCollectorClientHandlerDeadlineIsShorterThanTheLease(t *testing.T) {
	check := func(name string, lease time.Duration, mod func(*CollectorClientOptions), lo, hi time.Duration) {
		t.Run(name, func(t *testing.T) {
			s := &stub{fetch: onceThenEmpty(batchOf("L", lease, 1))}
			got := make(chan time.Duration, 1)
			run(t, fastCollectorClient(t, Static(startStub(t, s)), mod), func(ctx context.Context, _ []Delivery) error {
				d, ok := ctx.Deadline()
				if !ok {
					t.Error("handler context has no deadline")
				}
				got <- time.Until(d)
				return nil
			})
			select {
			case d := <-got:
				if d < lo || d > hi {
					t.Errorf("handler had %v, want between %v and %v", d, lo, hi)
				}
			case <-time.After(3 * time.Second):
				t.Fatal("handler never ran")
			}
		})
	}
	check("from the lease", 10*time.Second, func(*CollectorClientOptions) {}, 8500*time.Millisecond, 9*time.Second)
	check("margin is configurable", 10*time.Second, func(o *CollectorClientOptions) { o.LeaseMargin = 0.5 }, 4500*time.Millisecond, 5*time.Second)
	check("fallback without a lease", 0, func(o *CollectorClientOptions) { o.HandlerTimeout = 700 * time.Millisecond }, 500*time.Millisecond, 700*time.Millisecond)
}

func TestCollectorClientFetchesOnlyWhenDownstreamIsReady(t *testing.T) {
	s := &stub{}
	var ready atomic.Bool
	var gateCalls atomic.Int64
	c := fastCollectorClient(t, Static(startStub(t, s)), func(o *CollectorClientOptions) {
		o.CanFetch = func(context.Context) error {
			gateCalls.Add(1)
			if !ready.Load() {
				return errTest
			}
			return nil
		}
	})
	run(t, c, func(context.Context, []Delivery) error { return nil })
	require.Never(t, func() bool { return s.fetches.Load() > 0 }, 200*time.Millisecond, tick, "a fetch while downstream was unavailable")
	if gateCalls.Load() < 2 {
		t.Error("the readiness check was not repeated")
	}
	ready.Store(true)
	require.Eventually(t, func() bool { return s.fetches.Load() > 0 }, 2*time.Second, tick, "fetching to resume")
}

func TestCollectorClientDeadBrokerDoesNotBlockTheOthers(t *testing.T) {
	dead := &stub{fetch: func(context.Context, *mqv1.FetchRequest) (*mqv1.FetchResponse, error) {
		return nil, status.Error(codes.Unavailable, "down")
	}}
	live := &stub{fetch: onceThenEmpty(batchOf("L", 10*time.Second, 9))}
	got := make(chan uint64, 1)
	c := fastCollectorClient(t, Static(startStub(t, dead), startStub(t, live)))
	run(t, c, func(_ context.Context, b []Delivery) error { got <- b[0].Offset; return nil })
	select {
	case o := <-got:
		if o != 9 {
			t.Errorf("offset %d", o)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("a failing broker stopped the other from being consumed")
	}
	require.Eventually(t, func() bool { return dead.fetches.Load() > 2 }, time.Second, tick, "the failing broker to be retried")
}

func TestCollectorClientFollowsTheBrokerSet(t *testing.T) {
	a, b := &stub{}, &stub{}
	addrA, addrB := startStub(t, a), startStub(t, b)
	r := &fakeResolver{}
	r.set(nil, addrA)
	run(t, fastCollectorClient(t, r), func(context.Context, []Delivery) error { return nil })

	require.Eventually(t, func() bool { return a.fetches.Load() > 0 }, 2*time.Second, tick, "the first broker to be fetched from")
	if b.fetches.Load() != 0 {
		t.Error("fetched from a broker that is not in the list")
	}
	r.set(nil, addrA, addrB)
	require.Eventually(t, func() bool { return b.fetches.Load() > 0 }, 2*time.Second, tick, "the new broker to be fetched from")

	r.set(errTest) // a failed lookup keeps both
	r.askedAgain(t, 3)
	before := b.fetches.Load()
	require.Eventually(t, func() bool { return b.fetches.Load() > before }, 2*time.Second, tick, "a failed lookup stopped a loop")

	r.set(nil, addrB)  // the first broker leaves
	r.askedAgain(t, 3) // it has been acted on, and a fetch in progress has ended
	frozen := a.fetches.Load()
	r.askedAgain(t, 3)
	if a.fetches.Load() != frozen {
		t.Error("still fetching from a broker that left")
	}
}

func TestCollectorClientAcknowledgementFailures(t *testing.T) {
	// The same batch each time, so the loop moves on to the next fetch either way.
	oneBatch := func(_ context.Context, _ *mqv1.FetchRequest) (*mqv1.FetchResponse, error) {
		return batchOf("L", 10*time.Second, 1), nil
	}
	script := func(codes ...codes.Code) (*stub, *atomic.Int64) {
		var n atomic.Int64
		return &stub{fetch: oneBatch, ack: func(context.Context, *mqv1.AckRequest) (*mqv1.AckResponse, error) {
			i := int(n.Add(1)) - 1
			if i < len(codes) && codes[i] != 0 {
				return nil, status.Error(codes[i], "scripted")
			}
			return &mqv1.AckResponse{}, nil
		}}, &n
	}
	run1 := func(t *testing.T, s *stub, retries int) *atomic.Int64 {
		var handled atomic.Int64
		c := fastCollectorClient(t, Static(startStub(t, s)), func(o *CollectorClientOptions) { o.AckRetries = retries })
		run(t, c, func(context.Context, []Delivery) error { handled.Add(1); return nil })
		return &handled
	}

	t.Run("a transient failure is retried", func(t *testing.T) {
		s, _ := script(codes.Unavailable, codes.Unavailable) // third try succeeds
		run1(t, s, 3)
		require.Eventually(t, func() bool { return s.acks.Load() >= 3 }, 3*time.Second, tick, "the third acknowledgement")
	})
	t.Run("a replaced log is dropped at once", func(t *testing.T) {
		s, n := script(codes.FailedPrecondition)
		handled := run1(t, s, 3)
		require.Eventually(t, func() bool { return handled.Load() >= 2 }, 3*time.Second, tick, "the next batch")
		if got := n.Load(); got != handled.Load() && got != handled.Load()-1 {
			t.Errorf("%d acknowledgements for %d batches: the refused one must not be retried", got, handled.Load())
		}
	})
	t.Run("gives up after the retries", func(t *testing.T) {
		always := make([]codes.Code, 50)
		for i := range always {
			always[i] = codes.Unavailable
		}
		s, _ := script(always...)
		handled := run1(t, s, 2)
		require.Eventually(t, func() bool { return handled.Load() >= 2 }, 3*time.Second, tick, "a second batch")
		// Each batch costs 1 try plus 2 retries.
		if got := s.acks.Load(); got < 3 || got > 3*handled.Load() {
			t.Errorf("%d acknowledgement calls for %d batches", got, handled.Load())
		}
	})
}

func TestCollectorClientShutdownLetsTheHandlerFinish(t *testing.T) {
	s := &stub{fetch: onceThenEmpty(batchOf("L", 10*time.Second, 3))}
	started, release := make(chan struct{}), make(chan struct{})
	c := fastCollectorClient(t, Static(startStub(t, s)))
	r := run(t, c, func(ctx context.Context, _ []Delivery) error {
		close(started)
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	<-started
	r.cancel()
	select {
	case err := <-r.done:
		t.Fatalf("Run returned (%v) while a handler was still working", err)
	case <-time.After(200 * time.Millisecond):
	}
	close(release)
	select {
	case err := <-r.done:
		if err != nil {
			t.Fatal(err)
		}
		r.done <- nil
	case <-time.After(3 * time.Second):
		t.Fatal("Run did not return after the handler finished")
	}
	if ack := s.lastAck(); ack == nil || ack.LogId != "L" {
		t.Errorf("the finished batch was not acknowledged: %v", ack)
	}
}

// A broker that leaves the list stops being fetched from, but its handler may
// be in the middle of a database transaction. Shutdown must wait for it, as it
// does for the handlers of brokers still in the list, because the caller closes
// the database as soon as Run returns.
func TestCollectorClientShutdownWaitsForTheHandlerOfABrokerThatLeft(t *testing.T) {
	a := &stub{fetch: onceThenEmpty(batchOf("L", 10*time.Second, 3))} // the only broker with a batch
	b := &stub{}
	addrA, addrB := startStub(t, a), startStub(t, b)
	r := &fakeResolver{}
	r.set(nil, addrA, addrB)
	started, release := make(chan struct{}), make(chan struct{})
	rn := run(t, fastCollectorClient(t, r), func(context.Context, []Delivery) error {
		close(started)
		<-release
		return nil
	})
	<-started
	r.set(nil, addrB)  // broker a leaves while its handler is working
	r.askedAgain(t, 3) // the removal has been acted on

	rn.cancel()
	select {
	case err := <-rn.done:
		t.Fatalf("Run returned (%v) while the handler of a removed broker was still working", err)
	case <-time.After(300 * time.Millisecond):
	}
	close(release)
	select {
	case err := <-rn.done:
		require.NoError(t, err)
		rn.done <- nil
	case <-time.After(3 * time.Second):
		t.Fatal("Run did not return after the handler finished")
	}
	if ack := a.lastAck(); ack == nil || ack.LogId != "L" {
		t.Errorf("the finished batch was not acknowledged: %v", ack)
	}
}

// A gate that is closed costs nothing to ask again, so the first fetch after it
// opens must not wait out the long pause that follows repeated fetch failures.
func TestCollectorClientFetchesPromptlyWhenTheGateOpensEvenWithLongErrorBackoff(t *testing.T) {
	s := &stub{}
	var asked atomic.Int64
	c := fastCollectorClient(t, Static(startStub(t, s)), func(o *CollectorClientOptions) {
		o.ErrorBackoffMin, o.ErrorBackoffMax = time.Hour, time.Hour
		o.CanFetch = func(context.Context) error {
			if asked.Add(1) <= 20 {
				return errTest
			}
			return nil
		}
	})
	run(t, c, func(context.Context, []Delivery) error { return nil })
	require.Eventually(t, func() bool { return s.fetches.Load() > 0 }, 3*time.Second, tick, "a fetch soon after the gate opened")
}

// A loop that ended by itself because it could not connect must be started
// again on a later lookup, not left registered and idle for good.
func TestCollectorClientRestartsALoopThatCouldNotConnect(t *testing.T) {
	s := &stub{}
	addr := startStub(t, s)
	c := fastCollectorClient(t, Static(addr))
	var dials atomic.Int64
	c.dial = func(addr string, extra []grpc.DialOption) (*grpc.ClientConn, error) {
		if dials.Add(1) == 1 {
			return nil, errTest
		}
		return dial(addr, extra)
	}
	run(t, c, func(context.Context, []Delivery) error { return nil })
	require.Eventually(t, func() bool { return s.fetches.Load() > 0 }, 3*time.Second, tick, "fetching after the second dial")
	require.EqualValues(t, 2, dials.Load())
}

func TestCollectorClientShutdownCancelsHandlersAfterTheGracePeriod(t *testing.T) {
	s := &stub{fetch: onceThenEmpty(batchOf("L", time.Minute, 3))}
	started := make(chan struct{})
	cancelled := make(chan struct{})
	c := fastCollectorClient(t, Static(startStub(t, s)), func(o *CollectorClientOptions) { o.ShutdownGrace = 150 * time.Millisecond })
	r := run(t, c, func(ctx context.Context, _ []Delivery) error {
		close(started)
		<-ctx.Done()
		close(cancelled)
		return ctx.Err()
	})
	<-started
	begin := time.Now()
	r.cancel()
	select {
	case <-cancelled:
	case <-time.After(3 * time.Second):
		t.Fatal("the handler was never cancelled")
	}
	if took := time.Since(begin); took < 100*time.Millisecond {
		t.Errorf("handler cancelled after %v, before the grace period", took)
	}
	if err := <-r.done; err != nil {
		t.Fatal(err)
	}
	r.done <- nil
	if s.acks.Load() != 0 {
		t.Error("a cancelled batch was acknowledged")
	}
}

func TestCollectorClientDoesNotSpinOnInstantEmptyAnswers(t *testing.T) {
	s := &stub{fetch: func(context.Context, *mqv1.FetchRequest) (*mqv1.FetchResponse, error) {
		return &mqv1.FetchResponse{LogId: "L"}, nil
	}}
	begin := time.Now()
	run(t, fastCollectorClient(t, Static(startStub(t, s))), func(context.Context, []Delivery) error { return nil })
	// Each empty answer is followed by a pause of emptyPause, so five fetches
	// take at least four pauses. A loop that spins would be done at once.
	require.Eventually(t, func() bool { return s.fetches.Load() >= 5 }, 5*time.Second, tick, "five fetches")
	if took := time.Since(begin); took < 4*emptyPause*9/10 {
		t.Errorf("five fetches took %v: the loop is spinning", took)
	}
}

func TestCollectorClientAcknowledgesWithTheLogOfEachFetch(t *testing.T) {
	var n atomic.Int64
	s := &stub{fetch: func(ctx context.Context, req *mqv1.FetchRequest) (*mqv1.FetchResponse, error) {
		switch n.Add(1) {
		case 1:
			return batchOf("old-log", time.Minute, 1), nil
		case 2:
			return batchOf("new-log", time.Minute, 1), nil // the disk was replaced in between
		}
		return longPoll(ctx, req)
	}}
	run(t, fastCollectorClient(t, Static(startStub(t, s))), func(context.Context, []Delivery) error { return nil })
	require.Eventually(t, func() bool { return s.acks.Load() == 2 }, 3*time.Second, tick, "two acknowledgements")
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ackReqs[0].LogId != "old-log" || s.ackReqs[1].LogId != "new-log" {
		t.Errorf("acknowledged with %q then %q", s.ackReqs[0].LogId, s.ackReqs[1].LogId)
	}
}

func TestCollectorClientMetrics(t *testing.T) {
	m := NewMetrics(prometheus.NewRegistry())
	s := &stub{fetch: onceThenEmpty(batchOf("L", time.Minute, 1, 2, 3))}
	run(t, fastCollectorClient(t, Static(startStub(t, s)), func(o *CollectorClientOptions) { o.Metrics = m }), func(context.Context, []Delivery) error { return nil })
	require.Eventually(t, func() bool { return testutil.ToFloat64(m.batches.WithLabelValues("acked")) == 1 }, 3*time.Second, tick, "the batch to be acknowledged")
	if got := testutil.ToFloat64(m.messages); got != 3 {
		t.Errorf("messages = %v, want 3", got)
	}
	if got := testutil.ToFloat64(m.brokers.WithLabelValues("collector")); got != 1 {
		t.Errorf("brokers = %v, want 1", got)
	}
}

func TestCollectorClientOptionsAreChecked(t *testing.T) {
	for name, o := range map[string]CollectorClientOptions{
		"negative batch":   {BatchSize: -1},
		"margin of 1":      {LeaseMargin: 1},
		"negative margin":  {LeaseMargin: -0.1},
		"backoff inverted": {ErrorBackoffMin: time.Minute, ErrorBackoffMax: time.Second},
	} {
		if _, err := NewCollectorClient(Static("a:1"), o); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	c, err := NewCollectorClient(Static("a:1"), CollectorClientOptions{})
	if err != nil || c.opts.BatchSize != 100 || c.opts.FetchWait != 20*time.Second || c.opts.AckRetries != 3 {
		t.Errorf("defaults = %+v, %v", c.opts, err)
	}
	if c, _ := NewCollectorClient(Static("a:1"), CollectorClientOptions{AckRetries: -1}); c.opts.AckRetries != -1 {
		t.Error("a negative AckRetries should be kept to mean no retries")
	}
	_ = errors.New
}
