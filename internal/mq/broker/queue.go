// Package broker turns the disk log into a queue: it leases messages to
// collectors, redelivers them when a lease expires, and sets aside messages
// that keep failing.
//
// The queue tracks offsets only. Payloads stay on disk and are read when a
// message is handed out. All lease state lives in memory, so after a restart
// every unacknowledged message is ready again.
package broker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"gputelemetry/internal/mq/wal"
)

var (
	// ErrClosed means the queue has been closed.
	ErrClosed = errors.New("broker: closed")
	// ErrWrongLog means an Ack was meant for a different log, for example one
	// the broker had before its disk was replaced.
	ErrWrongLog = errors.New("broker: log ID does not match")
	// ErrInvalid means the request breaks a limit or is malformed.
	ErrInvalid = errors.New("broker: invalid request")
	// ErrBusy means too many publishes are in flight. The caller should try
	// another broker or retry shortly.
	ErrBusy = errors.New("broker: too many publishes in flight")
)

const (
	defaultFetch = 100
	maxIDLen     = 256
)

// Log is the storage the queue needs. *wal.Log implements it.
type Log interface {
	ID() string
	Append(ctx context.Context, payloads [][]byte) (uint64, error)
	Read(offset uint64) ([]byte, error)
	Size(offset uint64) (int, bool)
	NextPending(from uint64) (uint64, bool)
	Ack(offsets []uint64) int
	Stats() wal.Stats
}

// DeadLetterLog stores messages that were given up on. *wal.Log implements it.
type DeadLetterLog interface {
	Append(ctx context.Context, payloads [][]byte) (uint64, error)
}

// Options configures a Queue. Zero values take the defaults noted below.
type Options struct {
	Log        Log           // required
	DeadLetter DeadLetterLog // required

	LeaseTTL         time.Duration // how long a collector holds a message; default 30 s
	MaxLeased        int           // messages leased at once; default 50,000
	MaxInflight      int           // Publish calls handled at once; default 64
	MaxAttempts      int           // deliveries before dead-lettering; default 10
	MaxBatchMessages int           // per Publish or Fetch; default 1,000
	MaxBatchBytes    int           // per Publish or Fetch; default 1 MiB
	MaxFetchWait     time.Duration // longest a Fetch may wait; default 20 s
	// MaxQuarantined is how many unreadable messages are kept on disk for an
	// operator; default 16. Each can pin a whole segment, so the number must
	// be small. Beyond it an unreadable message is acknowledged and counted as
	// lost, so that a failing disk cannot fill the broker with pinned segments.
	MaxQuarantined int

	Logger *slog.Logger // default slog.Default()
}

func (o *Options) setDefaults() error {
	if o.Log == nil || o.DeadLetter == nil {
		return errors.New("broker: Log and DeadLetter are required")
	}
	if o.LeaseTTL == 0 {
		o.LeaseTTL = 30 * time.Second
	}
	if o.MaxLeased == 0 {
		o.MaxLeased = 50_000
	}
	if o.MaxInflight == 0 {
		o.MaxInflight = 64
	}
	if o.MaxAttempts == 0 {
		o.MaxAttempts = 10
	}
	if o.MaxBatchMessages == 0 {
		o.MaxBatchMessages = 1000
	}
	if o.MaxBatchBytes == 0 {
		o.MaxBatchBytes = 1 << 20
	}
	if o.MaxFetchWait == 0 {
		o.MaxFetchWait = 20 * time.Second
	}
	if o.MaxQuarantined == 0 {
		o.MaxQuarantined = 16
	}
	if o.Logger == nil {
		o.Logger = slog.Default()
	}
	if o.LeaseTTL < 0 || o.MaxLeased < 0 || o.MaxInflight < 0 || o.MaxAttempts < 0 || o.MaxBatchMessages < 0 ||
		o.MaxBatchBytes < 0 || o.MaxFetchWait < 0 || o.MaxQuarantined < 0 {
		return errors.New("broker: options must not be negative")
	}
	return nil
}

// entry is what the queue remembers about a message that has been handed out
// and not yet acknowledged. The state map finds it by offset, and the expiries
// list points at it, in the order its lease will end.
//
// An entry that is acknowledged or set aside while leased is removed from the
// map at once, but stays in the expiries list until it reaches the front or
// the list is compacted (see compactExpiriesLocked). Its leased flag is cleared
// so that it is then discarded instead of expiring.
type entry struct {
	offset   uint64
	attempts uint32    // times it has been leased
	leased   bool      // false while it waits for redelivery, and once removed
	deadline time.Time // when the current lease expires
}

// Stats is a snapshot of the queue's counters.
type Stats struct {
	Pending     int // stored and not acknowledged, including those below
	Leased      int // currently held by a collector
	Redelivery  int // expired and waiting to be handed out again
	Quarantined int // unreadable messages that are skipped but kept on disk
	Waiting     int // Fetch calls waiting for a message: collectors with nothing to do

	Published, Delivered, Redelivered, Acked, Expired uint64
	DeadLettered, DeadLetterDropped, BusyRejections   uint64
	Lost                                              uint64 // unreadable messages dropped because MaxQuarantined was reached
}

// Queue leases messages from a Log to collectors. It is safe for concurrent use.
type Queue struct {
	opts Options
	log  Log
	dead DeadLetterLog
	id   string
	lg   *slog.Logger

	mu          sync.Mutex
	closed      bool
	cursor      uint64              // offsets below it have been handed out at least once
	state       map[uint64]*entry   // messages handed out and not acknowledged
	nLeased     int                 // entries with leased set
	expiries    []*entry            // leased entries, oldest lease first, and stale ones
	stale       int                 // entries in expiries with leased cleared
	redeliver   []uint64            // expired messages, oldest first
	quarantined map[uint64]struct{} // skipped because they cannot be read
	changed     chan struct{}       // closed and replaced whenever a Fetch might succeed
	closing     chan struct{}       // closed by Close
	slots       chan struct{}       // one token per Publish in flight

	published, delivered, redelivered, acked, expired atomic.Uint64
	deadLettered, deadDropped, busy, lost             atomic.Uint64
	waiting                                           atomic.Int32 // Fetch calls inside their wait
}

// New creates a Queue over the logs in opts.
func New(opts Options) (*Queue, error) {
	if err := opts.setDefaults(); err != nil {
		return nil, err
	}
	return &Queue{
		opts:        opts,
		log:         opts.Log,
		dead:        opts.DeadLetter,
		id:          opts.Log.ID(),
		lg:          opts.Logger,
		state:       make(map[uint64]*entry),
		quarantined: make(map[uint64]struct{}),
		changed:     make(chan struct{}),
		closing:     make(chan struct{}),
		slots:       make(chan struct{}, opts.MaxInflight),
	}, nil
}

// LeaseTTL is how long a collector may hold a message before it is redelivered.
func (q *Queue) LeaseTTL() time.Duration { return q.opts.LeaseTTL }

// LogID identifies the underlying log. Collectors send it back with Ack.
func (q *Queue) LogID() string { return q.id }

// Close wakes every waiting Fetch with ErrClosed and rejects further Publish
// and Fetch calls. Ack is still accepted: a collector that saved a batch just
// before shutdown must be able to say so, or the batch is saved again after the
// restart. It does not close the logs; the caller owns them, and must stop
// serving requests before it closes them.
func (q *Queue) Close() {
	q.mu.Lock()
	defer q.mu.Unlock()
	if !q.closed {
		q.closed = true
		close(q.closing)
	}
}

// notifyLocked wakes every waiting Fetch so it can look again.
func (q *Queue) notifyLocked() {
	close(q.changed)
	q.changed = make(chan struct{})
}

// Publish stores msgs durably and returns the offset of the first one. After
// an error other than wal.ErrFull the messages may or may not be stored, so a
// retry can create duplicates. Collectors must tolerate that.
func (q *Queue) Publish(ctx context.Context, msgs []Message) (uint64, error) {
	if err := q.validate(msgs); err != nil {
		return 0, err
	}
	q.mu.Lock()
	closed := q.closed
	q.mu.Unlock()
	if closed {
		return 0, ErrClosed
	}
	// Each call holds its messages until the single writer reaches it. Turning
	// callers away beyond the limit keeps that memory bounded.
	select {
	case q.slots <- struct{}{}:
		defer func() { <-q.slots }()
	default:
		q.busy.Add(1)
		return 0, ErrBusy
	}
	records := make([][]byte, len(msgs))
	for i, m := range msgs {
		records[i] = encodeRecord(m)
	}
	first, err := q.log.Append(ctx, records)
	if err != nil {
		return 0, err
	}
	q.published.Add(uint64(len(msgs)))
	q.mu.Lock()
	q.notifyLocked()
	q.mu.Unlock()
	return first, nil
}

func (q *Queue) validate(msgs []Message) error {
	if len(msgs) == 0 {
		return fmt.Errorf("%w: empty batch", ErrInvalid)
	}
	if len(msgs) > q.opts.MaxBatchMessages {
		return fmt.Errorf("%w: %d messages, limit is %d", ErrInvalid, len(msgs), q.opts.MaxBatchMessages)
	}
	size := 0
	for _, m := range msgs {
		if m.ID == "" || len(m.ID) > maxIDLen {
			return fmt.Errorf("%w: message ID must be 1 to %d bytes", ErrInvalid, maxIDLen)
		}
		size += len(m.ID) + len(m.Payload)
	}
	if size > q.opts.MaxBatchBytes {
		return fmt.Errorf("%w: %d bytes, limit is %d", ErrInvalid, size, q.opts.MaxBatchBytes)
	}
	return nil
}

// Fetch leases up to n messages to the caller. Messages whose lease expired
// come first, then new ones. If none is available it waits up to wait for a
// publish, an acknowledgement or a lease expiry, and then returns no messages.
// An empty result is not an error; the caller should simply ask again.
//
// The caller must Ack what it has finished with before the lease expires.
// Anything else becomes available to other callers.
func (q *Queue) Fetch(ctx context.Context, n int, wait time.Duration) ([]Delivery, error) {
	if n <= 0 {
		n = defaultFetch
	}
	n = min(n, q.opts.MaxBatchMessages)
	wait = min(max(wait, 0), q.opts.MaxFetchWait)

	var timeout <-chan time.Time
	var expiry *time.Timer // ends the next lease; made when first needed
	if wait > 0 {
		t := time.NewTimer(wait)
		defer t.Stop()
		timeout = t.C
	}
	for {
		picked, wake, next, dead, err := q.reserve(n)
		if err != nil {
			return nil, err
		}
		q.deadLetter(dead)
		if len(picked) > 0 {
			ds, err := q.load(picked)
			if err != nil || len(ds) > 0 {
				return ds, err
			}
			continue // every message was acknowledged while we read it
		}
		if timeout == nil {
			return nil, nil
		}
		var expiryC <-chan time.Time
		if !next.IsZero() {
			// One timer for the whole call, reset on each wake, instead of a
			// new timer and a deferred Stop per wake.
			if expiry == nil {
				expiry = time.NewTimer(time.Until(next))
				defer expiry.Stop()
			} else {
				expiry.Reset(time.Until(next))
			}
			expiryC = expiry.C
		}
		var end bool
		var endErr error
		q.waiting.Add(1)
		select {
		case <-wake:
		case <-expiryC:
		case <-timeout:
			end = true
		case <-ctx.Done():
			end, endErr = true, ctx.Err()
		case <-q.closing:
			end, endErr = true, ErrClosed
		}
		q.waiting.Add(-1)
		if end {
			return nil, endErr
		}
	}
}

type pick struct {
	offset  uint64
	attempt uint32
}

// reserve expires old leases and leases up to n messages, all under the lock.
// Choosing a message and recording its lease happen together, which is what
// stops two collectors from receiving the same message.
//
// It also returns a channel that closes when something changes, the time the
// oldest lease expires (zero if none), and messages that used up their attempts.
func (q *Queue) reserve(n int) (picked []pick, wake <-chan struct{}, next time.Time, dead []uint64, err error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed {
		return nil, nil, time.Time{}, nil, ErrClosed
	}
	now := time.Now()
	dead = q.expireLocked(now)
	deadline := now.Add(q.opts.LeaseTTL)

	bytes := 0
	for len(picked) < n && q.nLeased < q.opts.MaxLeased {
		off, again, ok := q.peekLocked()
		if !ok {
			break
		}
		size, ok := q.log.Size(off)
		if !ok { // acknowledged or gone: nothing to hand out
			q.skipLocked(off, again)
			if again {
				delete(q.state, off) // it cannot be redelivered, so forget it, or the entry would stay for good
			}
			continue
		}
		if len(picked) > 0 && bytes+size > q.opts.MaxBatchBytes {
			break
		}
		q.skipLocked(off, again) // takes it off its waiting list
		e := q.state[off]
		if e == nil {
			e = &entry{offset: off}
			q.state[off] = e
		}
		e.attempts++
		e.leased, e.deadline = true, deadline
		q.nLeased++
		// Every lease lasts the same time, so appending keeps the list in order.
		q.expiries = append(q.expiries, e)
		picked = append(picked, pick{off, e.attempts})
		bytes += size
	}
	if len(q.expiries) > 0 {
		next = q.expiries[0].deadline
	}
	return picked, q.changed, next, dead, nil
}

// peekLocked returns the next message to hand out. Messages waiting for
// redelivery come first. It reports whether the message is a redelivery.
func (q *Queue) peekLocked() (offset uint64, redelivery, ok bool) {
	for len(q.redeliver) > 0 {
		off := q.redeliver[0]
		if q.state[off] != nil {
			return off, true, true
		}
		q.redeliver = q.redeliver[1:] // acknowledged while waiting
	}
	offset, ok = q.log.NextPending(q.cursor)
	return offset, false, ok
}

// skipLocked moves past the message peekLocked returned.
func (q *Queue) skipLocked(off uint64, redelivery bool) {
	if redelivery {
		q.redeliver = q.redeliver[1:]
		return
	}
	q.cursor = off + 1
}

// expireLocked ends every lease whose time has passed. Messages with attempts
// left join the redelivery list. The rest are returned for dead-lettering.
//
// An entry that was acknowledged or set aside while leased stays in the list
// with leased cleared, and is discarded here when it reaches the front.
func (q *Queue) expireLocked(now time.Time) (dead []uint64) {
	for len(q.expiries) > 0 {
		e := q.expiries[0]
		if e.leased && e.deadline.After(now) {
			break
		}
		q.expiries = q.expiries[1:]
		if !e.leased {
			q.stale--
			continue
		}
		e.leased = false
		q.nLeased--
		q.expired.Add(1)
		if int(e.attempts) >= q.opts.MaxAttempts {
			delete(q.state, e.offset)
			dead = append(dead, e.offset)
		} else {
			q.redeliver = append(q.redeliver, e.offset)
		}
	}
	return dead
}

// forgetLocked removes everything the queue remembers about a message.
func (q *Queue) forgetLocked(off uint64) {
	if e := q.state[off]; e != nil {
		if e.leased {
			e.leased = false
			q.nLeased--
			q.stale++
			q.compactExpiriesLocked()
		}
		delete(q.state, off)
	}
}

// minStale is how many stale entries the expiries list may hold before it is
// worth compacting, so that a queue with few leases does not compact on every
// acknowledgement.
const minStale = 1024

// compactExpiriesLocked drops the stale entries from the expiries list once
// they outnumber the live ones (and minStale). Without it an acknowledged
// message stays in the list until its lease would have ended, so the list
// would grow with the acknowledgement rate times the lease time, not with the
// lease cap: tens of megabytes at the design's peak. Compacting only when stale
// entries are the majority costs O(1) per acknowledgement on average, and keeps
// the list at most twice the live entries plus minStale.
func (q *Queue) compactExpiriesLocked() {
	if q.stale <= max(q.nLeased, minStale) {
		return
	}
	live := q.expiries[:0]
	for _, e := range q.expiries {
		if e.leased {
			live = append(live, e)
		}
	}
	clear(q.expiries[len(live):]) // let the dropped entries be collected
	q.expiries, q.stale = live, 0
}

// load reads the leased messages from disk. It runs without the lock, so a
// message may have been acknowledged meanwhile; those are left out.
func (q *Queue) load(picked []pick) ([]Delivery, error) {
	ds := make([]Delivery, 0, len(picked))
	for _, p := range picked {
		rec, err := q.log.Read(p.offset)
		switch {
		case errors.Is(err, wal.ErrNotFound):
			continue
		case errors.Is(err, wal.ErrCorrupt):
			q.quarantine(p.offset, "message is damaged on disk", err)
			continue
		case err != nil:
			// The leases stay and expire normally, so nothing is lost.
			return nil, fmt.Errorf("broker: read message %d: %w", p.offset, err)
		}
		m, err := decodeRecord(rec)
		if err != nil {
			q.quarantine(p.offset, "message has an invalid format", err)
			continue
		}
		ds = append(ds, Delivery{Offset: p.offset, Message: m, Attempt: p.attempt})
	}

	q.mu.Lock()
	out := ds[:0]
	for _, d := range ds {
		if e := q.state[d.Offset]; e != nil && e.leased && e.attempts == d.Attempt {
			out = append(out, d)
		}
	}
	q.mu.Unlock()
	for _, d := range out {
		q.delivered.Add(1)
		if d.Attempt > 1 {
			q.redelivered.Add(1)
		}
	}
	return out, nil
}

// quarantine stops a message that cannot be read from being handed out. It
// stays on disk, so its segment is kept until an operator deals with it.
//
// Only MaxQuarantined messages are kept this way, because each pins its
// segment and a failing disk could otherwise pin them all. Beyond that the
// message is acknowledged, which lets its segment go, and counted as lost: the
// pipeline favours availability over keeping one damaged reading.
func (q *Queue) quarantine(off uint64, why string, err error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.forgetLocked(off)
	if len(q.quarantined) >= q.opts.MaxQuarantined {
		q.lost.Add(1)
		q.lg.Error("too many unreadable messages to keep; dropping this one",
			"offset", off, "reason", why, "error", err, "kept", len(q.quarantined))
		q.log.Ack([]uint64{off})
		q.notifyLocked()
		return
	}
	q.lg.Error("skipping unreadable message; it stays on disk", "offset", off, "reason", why, "error", err)
	q.quarantined[off] = struct{}{}
}

// deadLetterChunkBytes bounds one append to the dead-letter log, so that a
// large number of messages is stored in a few writes, each with one fsync,
// instead of one write per message.
const deadLetterChunkBytes = 1 << 20

// deadLetter moves messages that used up their attempts to the dead-letter
// log, then acknowledges them in the main log. They are stored first, so a
// crash in between leaves a message in both logs, never in neither.
//
// It is not cancellable: by now the queue has forgotten these messages, so
// giving up midway would leave them unacknowledged and never delivered again
// until the broker restarts.
func (q *Queue) deadLetter(offsets []uint64) {
	var (
		offs []uint64
		recs [][]byte
		size int
	)
	for _, off := range offsets {
		if _, ok := q.log.Size(off); !ok {
			continue // acknowledged in the meantime
		}
		rec, err := q.log.Read(off)
		if errors.Is(err, wal.ErrNotFound) {
			continue
		}
		if err != nil {
			q.quarantine(off, "cannot read message to dead-letter it", err)
			continue
		}
		if len(recs) > 0 && size+len(rec) > deadLetterChunkBytes {
			q.storeDeadLetters(offs, recs)
			offs, recs, size = offs[:0], recs[:0], 0
		}
		offs, recs, size = append(offs, off), append(recs, rec), size+len(rec)
	}
	q.storeDeadLetters(offs, recs)
}

// storeDeadLetters appends recs to the dead-letter log in one write and then
// acknowledges their offsets in the main log. If the dead-letter log is full
// they are acknowledged anyway: blocking the main queue would be worse than
// losing them. If it fails otherwise they are set aside, so they stay on disk.
func (q *Queue) storeDeadLetters(offs []uint64, recs [][]byte) {
	if len(recs) == 0 {
		return
	}
	_, err := q.dead.Append(context.Background(), recs)
	switch {
	case err == nil:
		q.deadLettered.Add(uint64(len(offs)))
		q.lg.Warn("messages gave up after too many attempts; moved to the dead-letter log",
			"count", len(offs), "first_offset", offs[0], "attempts", q.opts.MaxAttempts)
	case errors.Is(err, wal.ErrFull):
		q.deadDropped.Add(uint64(len(offs)))
		q.lg.Error("dead-letter log is full; dropping messages", "count", len(offs), "first_offset", offs[0])
	default:
		for _, off := range offs {
			q.quarantine(off, "cannot write to the dead-letter log", err)
		}
		return
	}
	q.mu.Lock()
	q.log.Ack(offs)
	q.notifyLocked()
	q.mu.Unlock()
}

// Ack marks messages as done and returns how many were newly acknowledged. It
// is accepted even if the lease has expired, because the work was finished, and
// even after Close (see Close). Offsets that are unknown or already done are
// ignored. More offsets than MaxBatchMessages is refused with ErrInvalid.
//
// logID must be the value of LogID, so that an Ack meant for a log that has
// since been replaced is refused instead of removing the wrong message.
func (q *Queue) Ack(logID string, offsets []uint64) (int, error) {
	if logID != q.id {
		return 0, ErrWrongLog
	}
	// Every offset is looked up under the lock, so an unbounded list would stall
	// every fetch and publish. A collector never acknowledges more than it fetched.
	if len(offsets) > q.opts.MaxBatchMessages {
		return 0, fmt.Errorf("%w: %d offsets, limit is %d", ErrInvalid, len(offsets), q.opts.MaxBatchMessages)
	}
	// The queue forgets the messages first, under its lock, so that none of them
	// is handed out again. Marking them in the log comes after the lock is
	// released: it may delete a segment file, which can be slow on a busy disk,
	// and every Fetch and Publish waits for this lock. In between, a message
	// that was never leased could still be handed out once more; that is a
	// repeat, which the database discards.
	q.mu.Lock()
	for _, off := range offsets {
		q.forgetLocked(off)
		delete(q.quarantined, off)
	}
	q.notifyLocked() // room under the lease cap may have opened up
	q.mu.Unlock()

	n := q.log.Ack(offsets)
	q.acked.Add(uint64(n))
	return n, nil
}

// Stats returns a snapshot. Leases are only ended when a Fetch runs, so
// Leased can be briefly higher than the truth while no one is fetching.
func (q *Queue) Stats() Stats {
	q.mu.Lock()
	s := Stats{Leased: q.nLeased, Quarantined: len(q.quarantined)}
	for _, off := range q.redeliver {
		if q.state[off] != nil {
			s.Redelivery++
		}
	}
	q.mu.Unlock()
	s.Pending = q.log.Stats().Pending
	s.Published, s.Delivered, s.Redelivered = q.published.Load(), q.delivered.Load(), q.redelivered.Load()
	s.Acked, s.Expired = q.acked.Load(), q.expired.Load()
	s.DeadLettered, s.DeadLetterDropped, s.BusyRejections = q.deadLettered.Load(), q.deadDropped.Load(), q.busy.Load()
	s.Lost = q.lost.Load()
	s.Waiting = int(q.waiting.Load())
	return s
}
