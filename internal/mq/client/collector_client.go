package client

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"runtime/debug"
	"slices"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"

	mqv1 "gputelemetry/proto/mq/v1"
)

// Handler processes a batch. Return nil once every message is safely handled,
// which acknowledges the whole batch. Return an error to leave the batch for
// redelivery after its lease expires.
//
// The context ends shortly before the lease does, and when shutdown runs out
// of grace time. Handlers for different brokers can run at the same time, so a
// Handler must be safe for concurrent use.
type Handler func(ctx context.Context, batch []Delivery) error

// CollectorClientOptions configures a CollectorClient. Zero values take the defaults noted.
type CollectorClientOptions struct {
	BatchSize       int           // most messages per fetch; default 100
	FetchWait       time.Duration // how long a broker may wait for messages; default 20 s
	ErrorBackoffMin time.Duration // first wait after a failure; default 1 s
	ErrorBackoffMax time.Duration // longest wait after repeated failures; default 30 s
	AckTimeout      time.Duration // limit for one Ack call; default 5 s
	AckRetries      int           // extra tries for a failed Ack; default 3, negative for none
	ShutdownGrace   time.Duration // how long a running handler may finish after Run is cancelled; default 10 s
	LeaseMargin     float64       // fraction of the lease kept in reserve; default 0.1
	HandlerTimeout  time.Duration // handler limit if the broker does not report its lease; default 25 s
	RefreshInterval time.Duration // how often to ask the Resolver; default 5 s
	GateRecheck     time.Duration // how often CanFetch is asked again while it fails; default 1 s

	// CanFetch, if set, runs before every fetch. While it returns an error
	// nothing is fetched. Use it to hold off while a downstream system such as
	// the database is down: a fetched batch uses up one delivery attempt, and
	// the broker gives up on a message after too many.
	CanFetch func(ctx context.Context) error

	DialOptions []grpc.DialOption // added to the defaults, mainly for tests
	Logger      *slog.Logger      // default slog.Default()
	Metrics     *Metrics          // optional
}

func (o *CollectorClientOptions) setDefaults() error {
	o.BatchSize = cmp.Or(o.BatchSize, 100)
	o.FetchWait = cmp.Or(o.FetchWait, 20*time.Second)
	o.ErrorBackoffMin = cmp.Or(o.ErrorBackoffMin, time.Second)
	o.ErrorBackoffMax = cmp.Or(o.ErrorBackoffMax, 30*time.Second)
	o.AckTimeout = cmp.Or(o.AckTimeout, 5*time.Second)
	o.AckRetries = cmp.Or(o.AckRetries, 3)
	o.ShutdownGrace = cmp.Or(o.ShutdownGrace, 10*time.Second)
	o.LeaseMargin = cmp.Or(o.LeaseMargin, 0.1)
	o.HandlerTimeout = cmp.Or(o.HandlerTimeout, 25*time.Second)
	o.RefreshInterval = cmp.Or(o.RefreshInterval, defaultRefresh)
	o.GateRecheck = cmp.Or(o.GateRecheck, time.Second)
	if o.Logger == nil {
		o.Logger = slog.Default()
	}
	if o.BatchSize < 0 || o.FetchWait < 0 || o.ErrorBackoffMin < 0 || o.ErrorBackoffMax < 0 || o.AckTimeout < 0 ||
		o.ShutdownGrace < 0 || o.HandlerTimeout < 0 || o.RefreshInterval < 0 || o.GateRecheck < 0 || o.LeaseMargin < 0 || o.LeaseMargin >= 1 {
		return errors.New("client: invalid collector options")
	}
	if o.ErrorBackoffMax < o.ErrorBackoffMin {
		return errors.New("client: ErrorBackoffMax must not be less than ErrorBackoffMin")
	}
	return nil
}

// emptyPause stops a loop from spinning if a broker answers an empty fetch
// immediately instead of waiting.
const emptyPause = 100 * time.Millisecond

// CollectorClient fetches messages from every broker and passes them to a Handler.
type CollectorClient struct {
	opts CollectorClientOptions
	r    Resolver
	log  *slog.Logger
	dial func(addr string, extra []grpc.DialOption) (*grpc.ClientConn, error) // replaced in tests
}

// NewCollectorClient returns a CollectorClient that finds brokers through r.
func NewCollectorClient(r Resolver, opts CollectorClientOptions) (*CollectorClient, error) {
	if err := opts.setDefaults(); err != nil {
		return nil, err
	}
	return &CollectorClient{opts: opts, r: r, log: opts.Logger, dial: dial}, nil
}

// brokerLoop is the fetch loop for one broker.
type brokerLoop struct {
	cancel context.CancelFunc
	done   chan struct{}
}

// Run starts a fetch loop for every broker and keeps the set up to date as
// brokers come and go. It blocks until ctx ends, then stops fetching, gives
// running handlers up to ShutdownGrace to finish and acknowledge, and returns
// nil.
func (c *CollectorClient) Run(ctx context.Context, h Handler) error {
	// Handlers outlive ctx so that they can finish during shutdown.
	handlerCtx, cancelHandlers := context.WithCancel(context.WithoutCancel(ctx))
	defer cancelHandlers()

	loops := make(map[string]*brokerLoop)
	// Loops of brokers that have gone. Each finishes its batch and then ends, but
	// until it has, shutdown must wait for it as well: its handler may be in the
	// middle of a database transaction.
	var retired []*brokerLoop
	lookups := &streak{log: c.log, what: "broker lookup"}
	ticker := time.NewTicker(c.opts.RefreshInterval)
	defer ticker.Stop()
	for {
		if addrs, err := lookup(ctx, c.r); err != nil {
			if ctx.Err() == nil {
				lookups.fail(err)
			}
		} else {
			lookups.ok()
			retired = append(retired, c.reconcile(ctx, handlerCtx, loops, addrs, h)...)
			retired = slices.DeleteFunc(retired, (*brokerLoop).finished) // bounds the list
		}
		select {
		case <-ctx.Done():
			return c.shutdown(slices.Concat(slices.Collect(maps.Values(loops)), retired), cancelHandlers)
		case <-ticker.C:
		}
	}
}

// finished reports whether the loop has ended.
func (l *brokerLoop) finished() bool {
	select {
	case <-l.done:
		return true
	default:
		return false
	}
}

// reconcile starts a loop for each new broker and stops the loop of each
// broker that has gone. A stopped loop finishes the batch it is handling. It
// returns the loops it stopped, so that the caller can wait for them at shutdown.
func (c *CollectorClient) reconcile(ctx, handlerCtx context.Context, loops map[string]*brokerLoop, addrs []string, h Handler) (removed []*brokerLoop) {
	for _, a := range addrs {
		if old := loops[a]; old != nil {
			if !old.finished() {
				continue
			}
			// A loop that ended by itself (it could not connect) is started
			// again on the next lookup. Only a removed loop is taken out of the
			// map on purpose.
			old.cancel()
			c.log.Info("restarting the loop of a broker whose loop had stopped", "broker", a)
		}
		loopCtx, cancel := context.WithCancel(ctx)
		l := &brokerLoop{cancel: cancel, done: make(chan struct{})}
		loops[a] = l
		c.log.Info("broker added", "broker", a)
		go func() {
			defer close(l.done)
			c.runBroker(loopCtx, handlerCtx, a, h)
		}()
	}
	for a, l := range loops {
		if !slices.Contains(addrs, a) {
			l.cancel()
			delete(loops, a)
			removed = append(removed, l)
			c.log.Info("broker removed", "broker", a)
		}
	}
	c.opts.Metrics.setBrokers("collector", len(loops))
	return removed
}

// shutdown waits for every loop, cancelling the handlers if they overrun the
// grace period.
func (c *CollectorClient) shutdown(loops []*brokerLoop, cancelHandlers context.CancelFunc) error {
	all := make(chan struct{})
	go func() {
		for _, l := range loops {
			<-l.done
		}
		close(all)
	}()
	select {
	case <-all:
	case <-time.After(c.opts.ShutdownGrace):
		c.log.Warn("handlers did not finish in time; cancelling them", "grace", c.opts.ShutdownGrace)
		cancelHandlers()
		<-all
	}
	return nil
}

// runBroker fetches from one broker until ctx ends.
func (c *CollectorClient) runBroker(ctx, handlerCtx context.Context, addr string, h Handler) {
	conn, err := c.dial(addr, c.opts.DialOptions)
	if err != nil {
		c.log.Error("could not connect to broker", "broker", addr, "error", err)
		return
	}
	// A connection we have finished with can fail to close only if it is already
	// closed; there is nothing to retry, so the error is dropped.
	defer func() { _ = conn.Close() }()
	client := mqv1.NewQueueServiceClient(conn)
	log := c.log.With("broker", addr)
	failures := &streak{log: log, what: "fetching"}
	paused := &streak{log: log, what: "not fetching: downstream is not ready;"}
	bo := newBackoff(c.opts.ErrorBackoffMin, c.opts.ErrorBackoffMax)
	var logID string

	for ctx.Err() == nil {
		if gate := c.opts.CanFetch; gate != nil {
			if err := gate(ctx); err != nil {
				if ctx.Err() == nil {
					// Asking again is cheap and uses no delivery attempt, so check at a
					// steady short interval, not with the growing wait after a failure:
					// that wait would delay the first fetch after the downstream recovers.
					paused.fail(err)                        // warns once when it starts, then logs at debug level
					_ = sleep(ctx, nil, c.opts.GateRecheck) // fails only when ctx ends; the loop condition then stops
				}
				continue
			}
		}

		paused.ok()
		started := time.Now()
		resp, err := c.fetch(ctx, client)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			c.opts.Metrics.fetchError()
			failures.fail(err)
			_ = pause(ctx, nil, bo) // as above
			continue
		}
		failures.ok()
		if logID != "" && resp.LogId != logID {
			log.Info("broker's log was replaced", "old", logID, "new", resp.LogId)
		}
		logID = resp.LogId
		if len(resp.Deliveries) == 0 {
			// A broker that waited has already slowed us down. Pause only if the
			// answer came back too fast, so that we cannot spin.
			if d := emptyPause - time.Since(started); d > 0 {
				_ = sleep(ctx, nil, d) // as above
			}
			continue
		}

		if c.handleAndAck(ctx, handlerCtx, client, log, resp, h) {
			bo.Reset()
		} else {
			_ = pause(ctx, nil, bo) // as above
		}
	}
}

func (c *CollectorClient) fetch(ctx context.Context, client mqv1.QueueServiceClient) (*mqv1.FetchResponse, error) {
	ctx, cancel := context.WithTimeout(ctx, c.opts.FetchWait+5*time.Second)
	defer cancel()
	return client.Fetch(ctx, &mqv1.FetchRequest{
		MaxMessages: uint32(c.opts.BatchSize),
		MaxWait:     durationpb.New(c.opts.FetchWait),
	})
}

// handleAndAck runs the handler and, if it succeeds, acknowledges the batch.
// It reports whether both succeeded.
func (c *CollectorClient) handleAndAck(ctx, handlerCtx context.Context, client mqv1.QueueServiceClient, log *slog.Logger,
	resp *mqv1.FetchResponse, h Handler) bool {
	batch := make([]Delivery, len(resp.Deliveries))
	offsets := make([]uint64, len(resp.Deliveries))
	for i, d := range resp.Deliveries {
		batch[i] = Delivery{Offset: d.Offset, Attempt: d.Attempt, Message: Message{ID: d.Message.GetId(), Payload: d.Message.GetPayload()}}
		offsets[i] = d.Offset
	}
	c.opts.Metrics.delivered(len(batch))

	// The lease started a little before the response arrived, so the margin
	// also covers the time the response took.
	timeout := c.opts.HandlerTimeout
	if ttl := resp.LeaseTtl.AsDuration(); ttl > 0 {
		timeout = time.Duration(float64(ttl) * (1 - c.opts.LeaseMargin))
	}
	start := time.Now()
	err := c.handle(handlerCtx, h, batch, timeout, log)
	c.opts.Metrics.handled(time.Since(start))
	if err != nil {
		c.opts.Metrics.batch("handler_error")
		log.Warn("handler failed; the batch will be redelivered", "messages", len(batch), "error", err)
		return false
	}
	if err := c.ack(ctx, handlerCtx, client, resp.LogId, offsets, log); err != nil {
		c.opts.Metrics.batch("ack_failed")
		log.Warn("could not acknowledge; the batch will be redelivered", "messages", len(batch), "error", err)
		return false
	}
	c.opts.Metrics.batch("acked")
	return true
}

// handle calls h with a deadline. A panic becomes an error, so one bad batch
// cannot take the process down.
func (c *CollectorClient) handle(ctx context.Context, h Handler, batch []Delivery, timeout time.Duration, log *slog.Logger) (err error) {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	defer func() {
		if r := recover(); r != nil {
			log.Error("panic in handler", "panic", fmt.Sprint(r), "stack", string(debug.Stack()))
			err = fmt.Errorf("handler panic: %v", r)
		}
	}()
	return h(ctx, batch)
}

// ack acknowledges offsets. It is not cut short by shutdown, so that finished
// work is not redelivered, but it gives up once the grace period is over.
func (c *CollectorClient) ack(ctx, handlerCtx context.Context, client mqv1.QueueServiceClient, logID string, offsets []uint64, log *slog.Logger) error {
	bo := newBackoff(50*time.Millisecond, time.Second)
	var err error
	for try := 0; try <= max(c.opts.AckRetries, 0); try++ {
		if try > 0 {
			if sleep(handlerCtx, nil, bo.NextBackOff()) != nil {
				break
			}
		}
		callCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), c.opts.AckTimeout)
		_, err = client.Ack(callCtx, &mqv1.AckRequest{LogId: logID, Offsets: offsets})
		cancel()
		switch status.Code(err) {
		case codes.OK:
			return nil
		case codes.FailedPrecondition:
			// The broker's log was replaced, so these offsets mean nothing now.
			log.Warn("dropping acknowledgement for a replaced log", "log_id", logID)
			return nil
		case codes.InvalidArgument:
			return err
		}
	}
	return err
}
