package client

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	mqv1 "gputelemetry/proto/mq/v1"
)

// StreamerClientOptions configures a StreamerClient. Zero values take the defaults noted.
type StreamerClientOptions struct {
	AttemptTimeout   time.Duration // limit for one try on one broker; default 1 s
	BackoffMin       time.Duration // first wait after every broker failed; default 100 ms
	BackoffMax       time.Duration // longest wait between rounds; default 5 s
	Cooldown         time.Duration // how long a failed broker is tried last; default 2 s
	RefreshInterval  time.Duration // how often to ask the Resolver; default 5 s
	MaxBatchMessages int           // largest chunk sent to a broker; default 1,000
	MaxBatchBytes    int           // largest chunk in bytes; default 1 MiB

	DialOptions []grpc.DialOption // added to the defaults, mainly for tests
	Logger      *slog.Logger      // default slog.Default()
	Metrics     *Metrics          // optional
}

func (o *StreamerClientOptions) setDefaults() error {
	o.AttemptTimeout = cmp.Or(o.AttemptTimeout, time.Second)
	o.BackoffMin = cmp.Or(o.BackoffMin, defaultBackoffMin)
	o.BackoffMax = cmp.Or(o.BackoffMax, defaultBackoffMax)
	o.Cooldown = cmp.Or(o.Cooldown, 2*time.Second)
	o.RefreshInterval = cmp.Or(o.RefreshInterval, defaultRefresh)
	o.MaxBatchMessages = cmp.Or(o.MaxBatchMessages, 1000)
	o.MaxBatchBytes = cmp.Or(o.MaxBatchBytes, 1<<20)
	if o.Logger == nil {
		o.Logger = slog.Default()
	}
	if o.AttemptTimeout < 0 || o.BackoffMin < 0 || o.BackoffMax < 0 || o.Cooldown < 0 ||
		o.RefreshInterval < 0 || o.MaxBatchMessages < 0 || o.MaxBatchBytes < 0 {
		return errors.New("client: options must not be negative")
	}
	if o.BackoffMax < o.BackoffMin {
		return errors.New("client: BackoffMax must not be less than BackoffMin")
	}
	return nil
}

// PublishError is returned when a batch was split into chunks and some, but
// not all, were stored before it failed. Publishing the whole batch again is
// safe: repeats are discarded by the database downstream.
type PublishError struct {
	Stored int // messages stored before the failure
	Err    error
}

func (e *PublishError) Error() string {
	return fmt.Sprintf("client: %d messages stored before failure: %v", e.Stored, e.Err)
}
func (e *PublishError) Unwrap() error { return e.Err }

// brokerConn is the StreamerClient's connection to one broker.
type brokerConn struct {
	addr      string
	conn      *grpc.ClientConn
	client    mqv1.QueueServiceClient
	restUntil atomic.Int64 // unix nanoseconds; the broker is tried last until then
}

// StreamerClient publishes messages to the broker fleet. It is safe for concurrent use.
type StreamerClient struct {
	opts StreamerClientOptions
	r    Resolver
	log  *slog.Logger
	next atomic.Uint64 // rotation counter; starts random

	mu      sync.RWMutex
	brokers map[string]*brokerConn

	closing   chan struct{}
	closeOnce sync.Once
	stop      context.CancelFunc
	done      chan struct{}
	closeErr  error
}

// NewStreamerClient connects to the brokers r reports. It does not wait for them to
// be reachable: Publish keeps retrying until one is.
func NewStreamerClient(r Resolver, opts StreamerClientOptions) (*StreamerClient, error) {
	if err := opts.setDefaults(); err != nil {
		return nil, err
	}
	ctx, stop := context.WithCancel(context.Background())
	p := &StreamerClient{
		opts: opts, r: r, log: opts.Logger,
		brokers: make(map[string]*brokerConn),
		closing: make(chan struct{}), stop: stop, done: make(chan struct{}),
	}
	p.next.Store(rand.Uint64()) // so streamers that start together do not start on the same broker
	p.refresh(ctx)
	go func() {
		defer close(p.done)
		t := time.NewTicker(opts.RefreshInterval)
		defer t.Stop()
		for {
			select {
			case <-t.C:
				p.refresh(ctx)
			case <-ctx.Done():
				return
			}
		}
	}()
	return p, nil
}

// refresh asks the Resolver for the brokers and updates the connections. On
// failure it keeps the last known brokers.
func (p *StreamerClient) refresh(ctx context.Context) {
	addrs, err := lookup(ctx, p.r)
	if err != nil {
		if ctx.Err() == nil {
			p.log.Warn("could not refresh the broker list; keeping the last known one", "error", err)
		}
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	select {
	case <-p.closing:
		return
	default:
	}
	for _, a := range addrs {
		if p.brokers[a] != nil {
			continue
		}
		conn, err := dial(a, p.opts.DialOptions)
		if err != nil {
			p.log.Error("could not connect to broker", "broker", a, "error", err)
			continue
		}
		p.brokers[a] = &brokerConn{addr: a, conn: conn, client: mqv1.NewQueueServiceClient(conn)}
		p.log.Info("broker added", "broker", a)
	}
	for a, b := range p.brokers {
		if !slices.Contains(addrs, a) {
			_ = b.conn.Close()
			delete(p.brokers, a)
			p.log.Info("broker removed", "broker", a)
		}
	}
	p.opts.Metrics.setBrokers("streamer", len(p.brokers))
}

// Close stops refreshing and closes every connection. Publish calls that are
// waiting return ErrClosed.
func (p *StreamerClient) Close() error {
	p.closeOnce.Do(func() {
		close(p.closing)
		p.stop()
		<-p.done
		p.mu.Lock()
		defer p.mu.Unlock()
		for a, b := range p.brokers {
			p.closeErr = errors.Join(p.closeErr, b.conn.Close())
			delete(p.brokers, a)
		}
	})
	return p.closeErr
}

// Publish stores msgs on one of the brokers and returns once a broker has
// confirmed that they are safely on disk. It blocks until that happens or ctx
// ends, so a fleet that is down or full slows the caller down instead of
// growing memory. Use a context with a deadline to bound the wait.
//
// A retry reuses the same message IDs, so a batch can be stored twice if a
// broker stored it but its answer was lost. Collectors must discard repeats.
//
// Batches over the broker's limits are split. If that fails part way, the
// error is a *PublishError saying how many messages were stored.
func (p *StreamerClient) Publish(ctx context.Context, msgs []Message) error {
	start := time.Now()
	chunks, err := p.split(msgs)
	if err != nil {
		p.opts.Metrics.publish("invalid", 0)
		return err
	}
	stored := 0
	for _, c := range chunks {
		if err := p.publishChunk(ctx, c); err != nil {
			p.opts.Metrics.publish(failureLabel(err), 0)
			if stored > 0 {
				return &PublishError{Stored: stored, Err: err}
			}
			return err
		}
		stored += len(c)
	}
	p.opts.Metrics.publish("ok", time.Since(start))
	return nil
}

func failureLabel(err error) string {
	switch {
	case errors.Is(err, ErrInvalid):
		return "invalid"
	case errors.Is(err, ErrClosed):
		return "closed"
	}
	return "cancelled"
}

// split checks msgs and cuts them into chunks the brokers will accept.
func (p *StreamerClient) split(msgs []Message) ([][]Message, error) {
	if len(msgs) == 0 {
		return nil, fmt.Errorf("%w: empty batch", ErrInvalid)
	}
	var chunks [][]Message
	var size, from int
	for i, m := range msgs {
		if m.ID == "" || len(m.ID) > maxIDLen {
			return nil, fmt.Errorf("%w: message %d: ID must be 1 to %d bytes", ErrInvalid, i, maxIDLen)
		}
		n := len(m.ID) + len(m.Payload)
		if n > p.opts.MaxBatchBytes {
			return nil, fmt.Errorf("%w: message %d is %d bytes, limit is %d", ErrInvalid, i, n, p.opts.MaxBatchBytes)
		}
		if i > from && (i-from >= p.opts.MaxBatchMessages || size+n > p.opts.MaxBatchBytes) {
			chunks = append(chunks, msgs[from:i])
			from, size = i, 0
		}
		size += n
	}
	return append(chunks, msgs[from:]), nil
}

// publishChunk keeps trying brokers until one stores the chunk.
func (p *StreamerClient) publishChunk(ctx context.Context, msgs []Message) error {
	req := &mqv1.PublishRequest{Messages: make([]*mqv1.Message, len(msgs))}
	for i, m := range msgs {
		req.Messages[i] = &mqv1.Message{Id: m.ID, Payload: m.Payload}
	}
	bo := newBackoff(p.opts.BackoffMin, p.opts.BackoffMax)
	var lastErr error
	for {
		for _, b := range p.ordered() {
			if err := p.stopped(ctx, lastErr); err != nil {
				return err
			}
			err := p.try(ctx, b, req)
			if err == nil {
				return nil
			}
			if ctx.Err() != nil {
				return p.stopped(ctx, err)
			}
			if permanent(err) {
				p.opts.Metrics.attempt("permanent")
				return fmt.Errorf("%w: %w", ErrInvalid, err)
			}
			p.opts.Metrics.attempt("retryable")
			lastErr = err
			b.restUntil.Store(time.Now().Add(p.opts.Cooldown).UnixNano())
			p.log.Debug("publish failed; trying another broker", "broker", b.addr, "error", err)
		}
		if err := pause(ctx, p.closing, bo); err != nil {
			return p.stopped(ctx, lastErr)
		}
	}
}

// stopped returns why publishing must stop, or nil to carry on. last is the
// most recent broker error, to help whoever reads it.
func (p *StreamerClient) stopped(ctx context.Context, last error) error {
	select {
	case <-p.closing:
		return ErrClosed
	default:
	}
	if err := ctx.Err(); err != nil {
		if last != nil {
			return fmt.Errorf("%w (last broker error: %v)", err, last)
		}
		return err
	}
	return nil
}

func (p *StreamerClient) try(ctx context.Context, b *brokerConn, req *mqv1.PublishRequest) error {
	ctx, cancel := context.WithTimeout(ctx, p.opts.AttemptTimeout)
	defer cancel()
	_, err := b.client.Publish(ctx, req)
	if err == nil {
		p.opts.Metrics.attempt("ok")
	}
	return err
}

// permanent reports whether retrying elsewhere cannot help.
func permanent(err error) bool {
	switch status.Code(err) {
	case codes.InvalidArgument, codes.Unimplemented, codes.Unauthenticated, codes.PermissionDenied:
		return true
	}
	return false
}

// ordered returns the brokers in the order to try them: rotating from the
// next position so that load spreads, with brokers that failed recently last.
func (p *StreamerClient) ordered() []*brokerConn {
	p.mu.RLock()
	all := make([]*brokerConn, 0, len(p.brokers))
	for _, b := range p.brokers {
		all = append(all, b)
	}
	p.mu.RUnlock()
	if len(all) == 0 {
		return nil
	}
	slices.SortFunc(all, func(a, b *brokerConn) int { return cmp.Compare(a.addr, b.addr) })
	start := int((p.next.Add(1) - 1) % uint64(len(all)))
	rotated := append(slices.Clone(all[start:]), all[:start]...)

	now := time.Now().UnixNano()
	var ready, resting []*brokerConn
	for _, b := range rotated {
		if b.restUntil.Load() > now {
			resting = append(resting, b)
		} else {
			ready = append(ready, b)
		}
	}
	return append(ready, resting...)
}
