package streamer

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"gputelemetry/internal/mq/client"
	telemetryv1 "gputelemetry/proto/telemetry/v1"
)

// Publisher stores batches of messages in the queue. *client.StreamerClient
// implements it.
type Publisher interface {
	// Publish returns once a broker has confirmed that the batch is on its
	// disk, or when ctx ends. See client.StreamerClient.Publish.
	Publish(ctx context.Context, msgs []client.Message) error
}

// Options configures a Streamer.
type Options struct {
	// SelfID is this streamer's ID in the peer list: its pod IP. Required.
	SelfID string
	// Interval is the time between passes; default 10 s. One pass sends every
	// GPU this streamer owns once.
	Interval time.Duration
	// PublishTimeout limits the time spent on one batch, brokers failing over
	// included; default 5 s. When it runs out the batch is dropped.
	PublishTimeout time.Duration
	// BatchSize is the most readings per Publish; default 100.
	BatchSize int

	Logger  *slog.Logger // default slog.Default()
	Metrics *Metrics     // optional
}

func (o *Options) setDefaults() error {
	if o.SelfID == "" {
		return errors.New("streamer: SelfID is required")
	}
	o.SelfID = NormalizeID(o.SelfID)
	if o.Interval == 0 {
		o.Interval = 10 * time.Second
	}
	if o.PublishTimeout == 0 {
		o.PublishTimeout = 5 * time.Second
	}
	if o.BatchSize == 0 {
		o.BatchSize = 100
	}
	if o.Logger == nil {
		o.Logger = slog.Default()
	}
	if o.Interval < 0 || o.PublishTimeout < 0 || o.BatchSize < 0 {
		return errors.New("streamer: Interval, PublishTimeout and BatchSize must not be negative")
	}
	return nil
}

// Streamer sends this streamer's share of the recording to the queue, again
// and again. Run it with Run.
//
// Telemetry is live data: a reading that cannot be sent in time is dropped
// and counted, never queued up. The next pass carries a fresher reading, and
// a streamer that fell behind would only send old data later.
type Streamer struct {
	rec   *Recording
	peers PeerFinder
	pub   Publisher
	opts  Options
	log   *slog.Logger
	m     *Metrics
	now   func() time.Time // the streamer's clock; replaced in tests

	// State of the passes. Only the goroutine in Run touches it.
	peerList      []string // the last peer list that was received
	owned         []int    // indexes in rec.GPUs of the GPUs this streamer sends
	lookupFailing bool     // the last peer lookup failed
	dropping      bool     // the last pass dropped readings
}

// New returns a Streamer that sends its share of rec through pub, with peers
// telling it who else is running.
func New(rec *Recording, peers PeerFinder, pub Publisher, opts Options) (*Streamer, error) {
	if err := opts.setDefaults(); err != nil {
		return nil, err
	}
	if rec == nil || len(rec.GPUs) == 0 {
		return nil, errors.New("streamer: the recording has no GPUs")
	}
	return &Streamer{rec: rec, peers: peers, pub: pub, opts: opts, log: opts.Logger, m: opts.Metrics, now: time.Now}, nil
}

// Run sends a pass immediately and then one every Interval, until ctx ends. It
// returns nil. A pass that takes longer than the interval delays the next one
// instead of overlapping with it.
func (s *Streamer) Run(ctx context.Context) error {
	ticker := time.NewTicker(s.opts.Interval)
	defer ticker.Stop()
	for {
		s.sendPass(ctx)
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
}

// sendPass sends every reading of the GPUs this streamer owns, stamped with the
// time the pass started.
func (s *Streamer) sendPass(ctx context.Context) {
	start := s.now()
	s.refreshPeers(ctx)
	if len(s.owned) == 0 || ctx.Err() != nil {
		return
	}

	// Every reading of the pass has this time, cut to microseconds as the
	// database keeps it. Sending a reading again keeps its time, so the
	// database can tell it is a repeat.
	at := timestamppb.New(start.Truncate(time.Microsecond))
	batch := make([]client.Message, 0, s.opts.BatchSize)
	var sent, dropped int
	reason := ""

	flush := func() (stop bool) {
		if len(batch) == 0 {
			return false
		}
		n, why, err := s.publish(ctx, batch)
		sent += n
		s.m.sentReadings(n)
		if err != nil {
			if ctx.Err() != nil { // shutting down: not a failure of the brokers
				s.log.Info("stopping in the middle of a pass", "not_sent", len(batch)-n)
				return true
			}
			dropped += len(batch) - n
			s.m.droppedReadings(why, len(batch)-n)
			reason = why
			s.logDrop(len(batch)-n, why, err)
		}
		batch = batch[:0]
		return false
	}

	for _, i := range s.owned {
		g := &s.rec.GPUs[i]
		for _, metric := range g.Metrics {
			msg, err := encode(g, metric, at)
			if err != nil {
				dropped++
				s.m.droppedReadings(dropEncode, 1)
				s.log.Error("could not encode a reading; skipping it", "gpu_uuid", g.UUID, "metric_name", metric.Name, "error", err)
				continue
			}
			if batch = append(batch, msg); len(batch) == s.opts.BatchSize && flush() {
				return
			}
		}
	}
	if flush() {
		return
	}

	took := s.now().Sub(start)
	overran := took > s.opts.Interval
	s.m.passTook(took, overran)
	if overran {
		s.log.Warn("a pass took longer than the interval; the next one starts late", "took", took, "interval", s.opts.Interval)
	}
	if dropped == 0 && s.dropping {
		s.log.Info("publishing recovered", "sent", sent)
	}
	s.dropping = dropped > 0
	s.log.Debug("sent pass", "sent", sent, "dropped", dropped, "gpus", len(s.owned), "took", took, "last_drop_reason", reason)
}

// publish sends a batch within the time limit. It returns how many readings
// the brokers stored, and, on failure, why the rest were not. A batch is stored
// as a whole or not at all, apart from one that the client had to split, which
// reports how far it got.
func (s *Streamer) publish(ctx context.Context, batch []client.Message) (stored int, reason string, err error) {
	ctx, cancel := context.WithTimeout(ctx, s.opts.PublishTimeout)
	defer cancel()
	err = s.pub.Publish(ctx, batch)
	if err == nil {
		return len(batch), "", nil
	}
	var partial *client.PublishError
	if errors.As(err, &partial) {
		stored = partial.Stored
	}
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		reason = dropTimeout
	case errors.Is(err, client.ErrInvalid):
		reason = dropRejected
	default:
		reason = dropError
	}
	return stored, reason, err
}

// logDrop logs a failed batch. It says so loudly once, when publishing starts
// failing, and quietly while it goes on, so that a long outage is not one log
// line per batch.
func (s *Streamer) logDrop(n int, reason string, err error) {
	if s.dropping {
		s.log.Debug("dropped readings; brokers still unavailable", "dropped", n, "reason", reason, "error", err)
		return
	}
	s.dropping = true
	s.log.Warn("cannot publish; readings are being dropped until a broker takes them",
		"dropped", n, "reason", reason, "error", err, "timeout", s.opts.PublishTimeout)
}

// refreshPeers asks who else is running, and recalculates which GPUs this
// streamer owns if the answer changed. If the lookup fails or finds nobody it
// keeps the last list: a DNS hiccup must not make every streamer think it is
// alone and send everything, nor think there is no work and send nothing.
func (s *Streamer) refreshPeers(ctx context.Context) {
	peers, err := s.peers.Peers(ctx)
	if err == nil && len(peers) == 0 {
		err = errors.New("no streamers found")
	}
	if err != nil {
		if ctx.Err() == nil && !s.lookupFailing {
			s.log.Warn("could not look up the other streamers; keeping the last list", "peers", len(s.peerList), "error", err)
		}
		s.lookupFailing = ctx.Err() == nil || s.lookupFailing
		return
	}
	if s.lookupFailing {
		s.log.Info("looking up the other streamers works again")
		s.lookupFailing = false
	}
	if slices.Equal(peers, s.peerList) {
		return
	}
	s.peerList = peers
	s.owned = ownedBy(s.opts.SelfID, peers, s.rec.GPUs)
	s.m.setPeers(len(peers), len(s.owned))
	s.log.Info("the list of streamers changed", "peers", len(peers), "owned_gpus", len(s.owned), "recorded_gpus", len(s.rec.GPUs))
	if !slices.Contains(peers, s.opts.SelfID) {
		s.log.Warn("this streamer is not in the list yet, so it sends nothing", "self", s.opts.SelfID, "peers", peers)
	}
}

// encode builds the queue message for one reading.
//
// The message ID is the GPU, metric and time. It is the same every time this
// reading is sent, so a retry on another broker carries the same ID, and it
// is unique, because a GPU has one reading per metric per pass.
func encode(g *RecordedGPU, m MetricValue, at *timestamppb.Timestamp) (client.Message, error) {
	r := &telemetryv1.Reading{
		GpuUuid: g.UUID, MetricName: m.Name, Value: m.Value, Timestamp: at,
		GpuIndex: g.Index, Device: g.Device, ModelName: g.ModelName, Hostname: g.Hostname, DriverVersion: g.DriverVersion,
		Namespace: m.Namespace, Pod: m.Pod, Container: m.Container,
	}
	payload, err := proto.Marshal(r)
	if err != nil {
		return client.Message{}, err
	}
	return client.Message{ID: fmt.Sprintf("%s/%s/%d", g.UUID, m.Name, at.AsTime().UnixMicro()), Payload: payload}, nil
}
