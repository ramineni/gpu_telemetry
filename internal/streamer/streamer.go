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
	// HandoffPasses is how many passes this streamer keeps sending the GPUs it
	// has just given away when the peer list changes; 0, the default, stops
	// at once. Streamers learn of a change at different times (DNS caches the
	// list), so without an overlap a GPU can have no sender for a while. With
	// it, the GPU is sent twice for a short time instead, and the database
	// keeps one copy of readings that carry the same time.
	HandoffPasses int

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
	if o.Interval < 0 || o.PublishTimeout < 0 || o.BatchSize < 0 || o.HandoffPasses < 0 {
		return errors.New("streamer: Interval, PublishTimeout, BatchSize and HandoffPasses must not be negative")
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
	owned         []int    // indexes in rec.GPUs of the GPUs this streamer owns
	handoff       []int    // GPUs given away at the last change, still sent; never in owned
	handoffLeft   int      // passes left to send handoff
	lookupFailing bool     // the last peer lookup failed
	listed        bool     // DNS has listed this streamer at least once
	leaving       bool     // DNS listed it once and no longer does: it is draining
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
// returns nil. A pass is cut off when it has run for one Interval (see
// sendPass), so passes do not overlap and the next one starts on time.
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
//
// A pass is given one Interval. Every reading in it carries the time the pass
// started, so a pass that dragged on while the brokers were down (one timeout
// per batch, 25 batches or more) would send readings minutes old, stamped as
// current. At the limit the rest of the pass is dropped and counted, and the
// next pass sends fresh readings. A pass that takes longer only because the
// brokers are slow, but still succeeds, is not cut short unless it reaches
// the limit, and is counted as an overrun.
func (s *Streamer) sendPass(ctx context.Context) {
	start := s.now()
	s.refreshPeers(ctx)
	if len(s.owned)+len(s.handoff) == 0 || ctx.Err() != nil {
		return
	}
	passCtx, cancelPass := context.WithTimeout(ctx, s.opts.Interval)
	defer cancelPass()
	total := 0 // readings in this pass, to count what a cut-off pass leaves unsent
	for _, i := range slices.Concat(s.owned, s.handoff) {
		total += len(s.rec.GPUs[i].Metrics)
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
		n, why, err := s.publish(passCtx, batch)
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

	cutOff := false
gpus:
	for _, i := range slices.Concat(s.owned, s.handoff) {
		g := &s.rec.GPUs[i]
		if passCtx.Err() != nil && ctx.Err() == nil {
			cutOff = true
			break gpus
		}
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
	if cutOff {
		// Everything not sent or dropped yet, including the batch being built.
		left := total - sent - dropped
		dropped += left
		s.m.droppedReadings(dropDeadline, left)
		reason = dropDeadline
		s.log.Warn("a pass reached its time limit; dropping the rest of it, the next pass sends fresh readings",
			"limit", s.opts.Interval, "sent", sent, "dropped", left)
	} else {
		if flush() {
			return
		}
		s.endHandoffPass() // a pass that was cut off has not handed over everything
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
	s.log.Debug("sent pass", "sent", sent, "dropped", dropped, "gpus", len(s.owned), "handoff_gpus", len(s.handoff), "took", took, "last_drop_reason", reason)
}

// endHandoffPass counts down the overlap after a change of peer list, and
// stops sending the GPUs given away once it has run its course.
func (s *Streamer) endHandoffPass() {
	if s.handoffLeft == 0 {
		return
	}
	s.handoffLeft--
	if s.handoffLeft == 0 {
		s.log.Info("handed over the GPUs given away", "gpus", len(s.handoff))
		s.handoff = nil
		s.m.setHandoff(0)
	}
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
//
// A streamer that DNS leaves out is in one of two cases, and must keep
// sending in both; another streamer that does not know yet sends the same
// GPUs too, which the handoff and the database's key make harmless.
//   - DNS has never listed it: it has just started, and appears in DNS only
//     after a delay. It counts itself in, and sends its share from the start.
//   - DNS listed it before: it is being stopped and runs its drain (the
//     chart's preStop sleep). It keeps its last list and so its GPUs, as for
//     a failed lookup. It must not recalculate: as other leaving streamers
//     drop out of DNS too, it would take their GPUs and the survivors'.
func (s *Streamer) refreshPeers(ctx context.Context) {
	peers, err := s.peers.Peers(ctx)
	if err == nil && len(peers) == 0 {
		err = errors.New("no streamers found")
	}
	if err == nil {
		switch {
		case slices.Contains(peers, s.opts.SelfID):
			s.listed, s.leaving = true, false
		case s.listed:
			if !s.leaving {
				s.log.Info("this streamer is no longer listed, so it is being stopped; it keeps sending its GPUs until then", "gpus", len(s.owned)+len(s.handoff))
				s.leaving = true
			}
			return
		default:
			peers = sortedIDs(append(slices.Clone(peers), s.opts.SelfID))
		}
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
	sending := slices.Concat(s.owned, s.handoff)
	s.peerList = peers
	s.owned = ownedBy(s.opts.SelfID, peers, s.rec.GPUs)
	s.setHandoff(sending)
	s.m.setPeers(len(peers), len(s.owned))
	s.log.Info("the list of streamers changed", "peers", len(peers), "owned_gpus", len(s.owned), "handoff_gpus", len(s.handoff), "recorded_gpus", len(s.rec.GPUs))
}

// setHandoff starts an overlap after a change of list: the GPUs this streamer
// was sending and no longer owns are sent for HandoffPasses more passes. A
// change during an overlap starts it again from what was being sent, so a GPU
// is never let go before a full overlap. Before the first list nothing was
// being sent, so the first list starts no overlap.
func (s *Streamer) setHandoff(sending []int) {
	s.handoff, s.handoffLeft = nil, 0
	if s.opts.HandoffPasses > 0 {
		for _, i := range sending {
			if !slices.Contains(s.owned, i) && !slices.Contains(s.handoff, i) {
				s.handoff = append(s.handoff, i)
			}
		}
		if len(s.handoff) > 0 {
			s.handoffLeft = s.opts.HandoffPasses
		}
	}
	s.m.setHandoff(len(s.handoff))
}

// encode builds the queue message for one reading.
//
// The message ID is the GPU, metric and time. It is the same every time this
// reading is sent, so a retry on another broker carries the same ID, and it
// is unique, because a GPU has one reading per metric per pass.
func encode(g *RecordedGPU, m MetricValue, at *timestamppb.Timestamp) (client.Message, error) {
	payload, err := proto.Marshal(readingOf(g, m, at))
	if err != nil {
		return client.Message{}, err
	}
	return client.Message{ID: messageID(g.UUID, m.Name, at.AsTime().UnixMicro()), Payload: payload}, nil
}

// readingOf is the wire form of one metric of one GPU at one time.
func readingOf(g *RecordedGPU, m MetricValue, at *timestamppb.Timestamp) *telemetryv1.Reading {
	return &telemetryv1.Reading{
		GpuUuid: g.UUID, MetricName: m.Name, Value: m.Value, Timestamp: at,
		GpuIndex: g.Index, Device: g.Device, ModelName: g.ModelName, Hostname: g.Hostname, DriverVersion: g.DriverVersion,
		Namespace: m.Namespace, Pod: m.Pod, Container: m.Container,
	}
}

// messageID names a reading by its GPU, metric and time in microseconds.
func messageID(gpuUUID, metric string, micros int64) string {
	return fmt.Sprintf("%s/%s/%d", gpuUUID, metric, micros)
}
