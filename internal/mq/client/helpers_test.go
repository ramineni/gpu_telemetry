package client

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"

	mqv1 "gputelemetry/proto/mq/v1"
)

var quiet = slog.New(slog.DiscardHandler)

// stub is a broker whose answers a test scripts. Counters are atomic, and the
// requests it received are kept for inspection.
type stub struct {
	mqv1.UnimplementedQueueServiceServer

	publish func(context.Context, *mqv1.PublishRequest) (*mqv1.PublishResponse, error)
	fetch   func(context.Context, *mqv1.FetchRequest) (*mqv1.FetchResponse, error)
	ack     func(context.Context, *mqv1.AckRequest) (*mqv1.AckResponse, error)

	publishes, fetches, acks atomic.Int64

	mu        sync.Mutex
	published [][]string // message IDs of each Publish request
	fetchReqs []*mqv1.FetchRequest
	ackReqs   []*mqv1.AckRequest
}

func (s *stub) Publish(ctx context.Context, req *mqv1.PublishRequest) (*mqv1.PublishResponse, error) {
	s.publishes.Add(1)
	ids := make([]string, len(req.Messages))
	for i, m := range req.Messages {
		ids[i] = m.Id
	}
	s.mu.Lock()
	s.published = append(s.published, ids)
	s.mu.Unlock()
	if s.publish != nil {
		return s.publish(ctx, req)
	}
	return &mqv1.PublishResponse{}, nil
}

func (s *stub) Fetch(ctx context.Context, req *mqv1.FetchRequest) (*mqv1.FetchResponse, error) {
	s.fetches.Add(1)
	s.mu.Lock()
	s.fetchReqs = append(s.fetchReqs, req)
	s.mu.Unlock()
	if s.fetch != nil {
		return s.fetch(ctx, req)
	}
	return longPoll(ctx, req)
}

func (s *stub) Ack(ctx context.Context, req *mqv1.AckRequest) (*mqv1.AckResponse, error) {
	s.acks.Add(1)
	s.mu.Lock()
	s.ackReqs = append(s.ackReqs, req)
	s.mu.Unlock()
	if s.ack != nil {
		return s.ack(ctx, req)
	}
	return &mqv1.AckResponse{Acked: uint32(len(req.Offsets))}, nil
}

func (s *stub) publishedIDs() [][]string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([][]string(nil), s.published...)
}

func (s *stub) lastAck() *mqv1.AckRequest {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.ackReqs) == 0 {
		return nil
	}
	return s.ackReqs[len(s.ackReqs)-1]
}

// longPoll answers an empty fetch after the requested wait, like a broker with
// nothing to hand out.
func longPoll(ctx context.Context, req *mqv1.FetchRequest) (*mqv1.FetchResponse, error) {
	select {
	case <-time.After(req.MaxWait.AsDuration()):
		return &mqv1.FetchResponse{LogId: "log"}, nil
	case <-ctx.Done():
		return nil, status.FromContextError(ctx.Err()).Err()
	}
}

func failWith(code codes.Code) func(context.Context, *mqv1.PublishRequest) (*mqv1.PublishResponse, error) {
	return func(context.Context, *mqv1.PublishRequest) (*mqv1.PublishResponse, error) {
		return nil, status.Error(code, "scripted failure")
	}
}

// startStub serves s on a free local port and returns its address.
func startStub(t *testing.T, s *stub) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer()
	mqv1.RegisterQueueServiceServer(srv, s)
	go func() { _ = srv.Serve(l) }()
	t.Cleanup(srv.Stop)
	return l.Addr().String()
}

// batchOf builds a fetch response of messages with the given offsets.
func batchOf(logID string, lease time.Duration, offsets ...uint64) *mqv1.FetchResponse {
	r := &mqv1.FetchResponse{LogId: logID}
	if lease > 0 {
		r.LeaseTtl = durationpb.New(lease)
	}
	for _, o := range offsets {
		r.Deliveries = append(r.Deliveries, &mqv1.Delivery{
			Offset: o, Attempt: 1,
			Message: &mqv1.Message{Id: fmt.Sprintf("id%d", o), Payload: []byte(fmt.Sprintf("payload%d", o))},
		})
	}
	return r
}

// fakeResolver is a Resolver whose answer a test changes.
type fakeResolver struct {
	mu    sync.Mutex
	addrs []string
	err   error
	asked atomic.Int64 // calls to Addresses
}

// askedAgain waits until the client has asked the resolver n more times, and
// has therefore acted on every answer but the last of them.
func (f *fakeResolver) askedAgain(t *testing.T, n int64) {
	t.Helper()
	want := f.asked.Load() + n
	require.Eventually(t, func() bool { return f.asked.Load() >= want }, 5*time.Second, tick, "the resolver to be asked %d more times", n)
}

func (f *fakeResolver) set(err error, addrs ...string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.addrs, f.err = addrs, err
}

func (f *fakeResolver) Addresses(context.Context) ([]string, error) {
	f.asked.Add(1)
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.addrs...), f.err
}

func msgs(ids ...string) []Message {
	out := make([]Message, len(ids))
	for i, id := range ids {
		out[i] = Message{ID: id, Payload: []byte("p-" + id)}
	}
	return out
}

// tick is how often tests check a condition they are waiting for.
const tick = 5 * time.Millisecond

func fastStreamerClient(t *testing.T, r Resolver, mod ...func(*StreamerClientOptions)) *StreamerClient {
	t.Helper()
	o := StreamerClientOptions{
		AttemptTimeout: 300 * time.Millisecond, BackoffMin: 5 * time.Millisecond, BackoffMax: 20 * time.Millisecond,
		Cooldown: 200 * time.Millisecond, RefreshInterval: 30 * time.Millisecond, Logger: quiet,
	}
	for _, m := range mod {
		m(&o)
	}
	p, err := NewStreamerClient(r, o)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Close() })
	return p
}

var errTest = errors.New("test error")
