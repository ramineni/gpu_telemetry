package client

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	mqv1 "gputelemetry/proto/mq/v1"
)

func TestStreamerClientFailsOverKeepingMessageIDs(t *testing.T) {
	bad, good := &stub{publish: failWith(codes.Unavailable)}, &stub{}
	p := fastStreamerClient(t, Static(startStub(t, bad), startStub(t, good)), func(o *StreamerClientOptions) { o.Cooldown = time.Minute })
	for i := range 6 {
		batch := msgs(fmt.Sprintf("a%d", i), fmt.Sprintf("b%d", i))
		if err := p.Publish(context.Background(), batch); err != nil {
			t.Fatal(err)
		}
	}
	got := good.publishedIDs()
	if len(got) != 6 {
		t.Fatalf("the healthy broker stored %d batches, want 6", len(got))
	}
	for i, ids := range got {
		if want := []string{fmt.Sprintf("a%d", i), fmt.Sprintf("b%d", i)}; !slices.Equal(ids, want) {
			t.Errorf("batch %d arrived with IDs %v, want %v", i, ids, want)
		}
	}
	if n := bad.publishes.Load(); n > 1 {
		t.Errorf("the failing broker was tried %d times, want at most once while it rests", n)
	}
}

func TestStreamerClientRetriesRetryableFailures(t *testing.T) {
	blocks := func(ctx context.Context, _ *mqv1.PublishRequest) (*mqv1.PublishResponse, error) {
		<-ctx.Done() // never answers, so the attempt times out
		return nil, status.FromContextError(ctx.Err()).Err()
	}
	for name, fn := range map[string]func(context.Context, *mqv1.PublishRequest) (*mqv1.PublishResponse, error){
		"unavailable":       failWith(codes.Unavailable),
		"full":              failWith(codes.ResourceExhausted),
		"internal":          failWith(codes.Internal),
		"unknown":           failWith(codes.Unknown),
		"attempt times out": blocks,
	} {
		t.Run(name, func(t *testing.T) {
			bad, good := &stub{publish: fn}, &stub{}
			p := fastStreamerClient(t, Static(startStub(t, bad), startStub(t, good)), func(o *StreamerClientOptions) { o.AttemptTimeout = 100 * time.Millisecond })
			for i := range 4 {
				if err := p.Publish(context.Background(), msgs(fmt.Sprint("m", i))); err != nil {
					t.Fatal(err)
				}
			}
			if n := len(good.publishedIDs()); n != 4 {
				t.Errorf("healthy broker stored %d batches, want 4", n)
			}
		})
	}
}

func TestStreamerClientDoesNotRetryPermanentErrors(t *testing.T) {
	for _, code := range []codes.Code{codes.InvalidArgument, codes.Unimplemented, codes.PermissionDenied} {
		a, b := &stub{publish: failWith(code)}, &stub{publish: failWith(code)}
		p := fastStreamerClient(t, Static(startStub(t, a), startStub(t, b)))
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second) // so that a wrongly retried error fails instead of hanging
		err := p.Publish(ctx, msgs("x"))
		cancel()
		if !errors.Is(err, ErrInvalid) {
			t.Errorf("%v: err = %v, want ErrInvalid", code, err)
		}
		if n := a.publishes.Load() + b.publishes.Load(); n != 1 {
			t.Errorf("%v: %d attempts, want exactly 1", code, n)
		}
	}
}

func TestStreamerClientRejectsInvalidBatchesWithoutCallingABroker(t *testing.T) {
	s := &stub{}
	p := fastStreamerClient(t, Static(startStub(t, s)), func(o *StreamerClientOptions) { o.MaxBatchBytes = 100 })
	for name, batch := range map[string][]Message{
		"empty batch": nil,
		"empty ID":    {{ID: "", Payload: []byte("x")}},
		"ID too long": {{ID: strings.Repeat("x", maxIDLen+1)}},
		"too large":   {{ID: "a", Payload: make([]byte, 100)}},
	} {
		if err := p.Publish(context.Background(), batch); !errors.Is(err, ErrInvalid) {
			t.Errorf("%s: err = %v, want ErrInvalid", name, err)
		}
	}
	if n := s.publishes.Load(); n != 0 {
		t.Errorf("%d calls reached the broker, want none", n)
	}
}

func TestStreamerClientRestsAFailedBroker(t *testing.T) {
	bad, good := &stub{publish: failWith(codes.Unavailable)}, &stub{}
	p := fastStreamerClient(t, Static(startStub(t, bad), startStub(t, good)), func(o *StreamerClientOptions) { o.Cooldown = 300 * time.Millisecond })
	for range 10 {
		if err := p.Publish(context.Background(), msgs("a")); err != nil {
			t.Fatal(err)
		}
	}
	if n := bad.publishes.Load(); n != 1 {
		t.Fatalf("the failing broker was tried %d times during its rest, want 1", n)
	}
	// After its rest the broker is tried again, which must happen without
	// being asked for: publishing goes on until it does.
	require.Eventually(t, func() bool {
		if err := p.Publish(context.Background(), msgs("b")); err != nil {
			t.Error(err)
		}
		return bad.publishes.Load() >= 2
	}, 5*time.Second, tick, "the broker to be tried again after resting")
}

func TestStreamerClientWaitsUntilABrokerRecovers(t *testing.T) {
	var up atomic.Bool
	s := &stub{publish: func(context.Context, *mqv1.PublishRequest) (*mqv1.PublishResponse, error) {
		if !up.Load() {
			return nil, status.Error(codes.Unavailable, "down")
		}
		return &mqv1.PublishResponse{}, nil
	}}
	p := fastStreamerClient(t, Static(startStub(t, s)))
	done := make(chan error, 1)
	go func() { done <- p.Publish(context.Background(), msgs("a")) }()
	// Wait until it has tried and failed a few times, so that it is certainly
	// in its retry loop and not yet started.
	require.Eventually(t, func() bool { return s.publishes.Load() >= 3 }, 5*time.Second, tick, "Publish to retry")
	select {
	case err := <-done:
		t.Fatalf("Publish returned %v while every broker was down", err)
	default:
	}
	up.Store(true)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if n := s.publishes.Load(); n < 3 {
		t.Errorf("only %d attempts, want it to have retried", n)
	}
}

func TestStreamerClientStopsWhenContextEnds(t *testing.T) {
	s := &stub{publish: failWith(codes.Unavailable)}
	p := fastStreamerClient(t, Static(startStub(t, s)))
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	err := p.Publish(ctx, msgs("a"))
	if !errors.Is(err, context.DeadlineExceeded) || !strings.Contains(err.Error(), "last broker error") {
		t.Fatalf("err = %v, want the deadline and the last broker error", err)
	}
	if s.publishes.Load() < 2 {
		t.Error("did not retry before giving up")
	}

	// No brokers at all behaves the same.
	empty := &fakeResolver{}
	p2 := fastStreamerClient(t, empty)
	ctx2, cancel2 := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel2()
	if err := p2.Publish(ctx2, msgs("a")); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("with no brokers: err = %v, want the deadline", err)
	}
}

func TestStreamerClientSplitsLargeBatches(t *testing.T) {
	t.Run("by message count", func(t *testing.T) {
		s := &stub{}
		p := fastStreamerClient(t, Static(startStub(t, s)), func(o *StreamerClientOptions) { o.MaxBatchMessages = 3 })
		if err := p.Publish(context.Background(), msgs("1", "2", "3", "4", "5", "6", "7")); err != nil {
			t.Fatal(err)
		}
		var sizes []int
		var all []string
		for _, ids := range s.publishedIDs() {
			sizes = append(sizes, len(ids))
			all = append(all, ids...)
		}
		if !slices.Equal(sizes, []int{3, 3, 1}) || !slices.Equal(all, []string{"1", "2", "3", "4", "5", "6", "7"}) {
			t.Errorf("chunks of %v carrying %v", sizes, all)
		}
	})
	t.Run("by size", func(t *testing.T) {
		s := &stub{}
		// Each message is 1 + 3 bytes ("a" plus "p-a"), so two fit in 10 and three do not.
		p := fastStreamerClient(t, Static(startStub(t, s)), func(o *StreamerClientOptions) { o.MaxBatchBytes = 10 })
		if err := p.Publish(context.Background(), msgs("a", "b", "c", "d", "e")); err != nil {
			t.Fatal(err)
		}
		var sizes []int
		for _, ids := range s.publishedIDs() {
			sizes = append(sizes, len(ids))
		}
		if !slices.Equal(sizes, []int{2, 2, 1}) {
			t.Errorf("chunk sizes = %v, want [2 2 1]", sizes)
		}
	})
	t.Run("partial failure", func(t *testing.T) {
		var calls atomic.Int64
		s := &stub{publish: func(context.Context, *mqv1.PublishRequest) (*mqv1.PublishResponse, error) {
			if calls.Add(1) > 1 {
				return nil, status.Error(codes.InvalidArgument, "no")
			}
			return &mqv1.PublishResponse{}, nil
		}}
		p := fastStreamerClient(t, Static(startStub(t, s)), func(o *StreamerClientOptions) { o.MaxBatchMessages = 3 })
		err := p.Publish(context.Background(), msgs("1", "2", "3", "4", "5", "6"))
		var pe *PublishError
		if !errors.As(err, &pe) || pe.Stored != 3 || !errors.Is(err, ErrInvalid) {
			t.Fatalf("err = %v, want a PublishError with 3 stored wrapping ErrInvalid", err)
		}
	})
}

func TestStreamerClientSpreadsLoad(t *testing.T) {
	stubs := []*stub{{}, {}, {}}
	var addrs []string
	for _, s := range stubs {
		addrs = append(addrs, startStub(t, s))
	}
	p := fastStreamerClient(t, Static(addrs...))
	for range 30 {
		if err := p.Publish(context.Background(), msgs("a")); err != nil {
			t.Fatal(err)
		}
	}
	for i, s := range stubs {
		if n := s.publishes.Load(); n != 10 {
			t.Errorf("broker %d got %d batches, want 10", i, n)
		}
	}

	// Streamers that start together must not all start on the same broker.
	first := map[int]bool{}
	for range 24 {
		q := fastStreamerClient(t, Static(addrs...))
		before := [3]int64{stubs[0].publishes.Load(), stubs[1].publishes.Load(), stubs[2].publishes.Load()}
		if err := q.Publish(context.Background(), msgs("a")); err != nil {
			t.Fatal(err)
		}
		for i, s := range stubs {
			if s.publishes.Load() > before[i] {
				first[i] = true
			}
		}
	}
	if len(first) < 2 {
		t.Errorf("24 new streamers all started on broker %v", first)
	}
}

func TestStreamerClientFollowsTheResolver(t *testing.T) {
	a, b := &stub{}, &stub{}
	addrA, addrB := startStub(t, a), startStub(t, b)
	r := &fakeResolver{}
	r.set(nil, addrA)
	p := fastStreamerClient(t, r)
	publish := func() {
		t.Helper()
		if err := p.Publish(context.Background(), msgs("x")); err != nil {
			t.Error(err) // not Fatal: require.Eventually calls this from another goroutine
		}
	}

	publish()
	if a.publishes.Load() != 1 {
		t.Fatal("the first broker was not used")
	}

	r.set(nil, addrA, addrB) // a broker appears
	require.Eventually(t, func() bool { publish(); return b.publishes.Load() > 0 }, 2*time.Second, tick, "the new broker to be used")

	// A failing or empty lookup keeps the last known brokers.
	r.set(errTest)
	r.askedAgain(t, 3)
	publish()
	r.set(nil)
	r.askedAgain(t, 3)
	publish()

	r.set(nil, addrB) // a broker disappears
	r.askedAgain(t, 3)
	before := a.publishes.Load()
	for range 6 {
		publish()
	}
	if a.publishes.Load() != before {
		t.Error("a broker that left the list was still used")
	}
}

func TestStreamerClientClose(t *testing.T) {
	s := &stub{publish: failWith(codes.Unavailable)}
	p := fastStreamerClient(t, Static(startStub(t, s)))
	done := make(chan error, 1)
	go func() { done <- p.Publish(context.Background(), msgs("a")) }()
	require.Eventually(t, func() bool { return s.publishes.Load() >= 1 }, 5*time.Second, tick, "Publish to be waiting")
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if !errors.Is(err, ErrClosed) {
			t.Errorf("waiting Publish returned %v, want ErrClosed", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("a waiting Publish did not return after Close")
	}
	if err := p.Publish(context.Background(), msgs("a")); !errors.Is(err, ErrClosed) {
		t.Errorf("Publish after Close = %v, want ErrClosed", err)
	}
	if err := p.Close(); err != nil {
		t.Errorf("second Close = %v", err)
	}
}

func TestStreamerClientMetrics(t *testing.T) {
	reg := prometheus.NewRegistry()
	m := NewMetrics(reg)
	bad, good := &stub{publish: failWith(codes.Unavailable)}, &stub{}
	p := fastStreamerClient(t, Static(startStub(t, bad), startStub(t, good)), func(o *StreamerClientOptions) { o.Metrics = m; o.Cooldown = time.Minute })
	for range 4 {
		if err := p.Publish(context.Background(), msgs("a")); err != nil {
			t.Fatal(err)
		}
	}
	_ = p.Publish(context.Background(), nil)
	if got := testutil.ToFloat64(m.publishes.WithLabelValues("ok")); got != 4 {
		t.Errorf("ok publishes = %v, want 4", got)
	}
	if got := testutil.ToFloat64(m.publishes.WithLabelValues("invalid")); got != 1 {
		t.Errorf("invalid publishes = %v, want 1", got)
	}
	if got := testutil.ToFloat64(m.attempts.WithLabelValues("retryable")); got != 1 {
		t.Errorf("retryable attempts = %v, want 1 (the broker rests after failing)", got)
	}
	if got := testutil.ToFloat64(m.brokers.WithLabelValues("streamer")); got != 2 {
		t.Errorf("brokers = %v, want 2", got)
	}
}

func TestStreamerClientOptionsAreChecked(t *testing.T) {
	for name, o := range map[string]StreamerClientOptions{
		"negative timeout":  {AttemptTimeout: -1},
		"negative batch":    {MaxBatchMessages: -1},
		"max below min":     {BackoffMin: time.Second, BackoffMax: time.Millisecond},
		"negative cooldown": {Cooldown: -1},
	} {
		if _, err := NewStreamerClient(Static("127.0.0.1:1"), o); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}
