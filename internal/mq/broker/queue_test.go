package broker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"gputelemetry/internal/mq/wal"
)

const ttl = 30 * time.Second

var quiet = slog.New(slog.DiscardHandler)

// env is a Queue over real disk logs. Tests run inside a synctest bubble, so
// time is fake: a lease expires the moment the test sleeps past it.
type env struct {
	t         *testing.T
	dir       string
	log, dead *wal.Log
	q         *Queue
	mod       func(*Options)
}

func walOptions(dir string, segment, limit int64) wal.Options {
	return wal.Options{Dir: dir, SegmentBytes: segment, MaxBytes: limit, CheckpointInterval: time.Hour, Logger: quiet}
}

// run executes f in a fresh bubble with a new queue. mod adjusts the options.
func run(t *testing.T, mod func(*Options), f func(e *env)) {
	t.Helper()
	dir := t.TempDir()
	synctest.Test(t, func(t *testing.T) {
		e := &env{t: t, dir: dir, mod: mod}
		e.open()
		defer e.close()
		f(e)
	})
}

func (e *env) open() {
	e.t.Helper()
	var err error
	if e.log, err = wal.Open(walOptions(filepath.Join(e.dir, "main"), 1<<20, 1<<30)); err != nil {
		e.t.Fatal(err)
	}
	if e.dead, err = wal.Open(walOptions(filepath.Join(e.dir, "dead"), 1<<20, 1<<30)); err != nil {
		e.t.Fatal(err)
	}
	opts := Options{Log: e.log, DeadLetter: e.dead, Logger: quiet}
	if e.mod != nil {
		e.mod(&opts)
	}
	if e.q, err = New(opts); err != nil {
		e.t.Fatal(err)
	}
}

func (e *env) close() {
	e.q.Close()
	if err := errors.Join(e.log.Close(), e.dead.Close()); err != nil {
		e.t.Error(err)
	}
}

// restart simulates a broker restart: same disks, new queue, no lease state.
func (e *env) restart() {
	e.close()
	e.open()
}

// publish stores messages with IDs m<from> ... m<to-1> and payloads p<i>.
func (e *env) publish(from, to int) {
	e.t.Helper()
	for start := from; start < to; start += 500 { // stay within the batch limit
		var msgs []Message
		for i := start; i < min(start+500, to); i++ {
			msgs = append(msgs, Message{ID: fmt.Sprintf("m%d", i), Payload: fmt.Appendf(nil, "p%d", i)})
		}
		if _, err := e.q.Publish(context.Background(), msgs); err != nil {
			e.t.Fatal(err)
		}
	}
}

func (e *env) fetch(n int) []Delivery {
	e.t.Helper()
	ds, err := e.q.Fetch(context.Background(), n, 0)
	if err != nil {
		e.t.Fatal(err)
	}
	return ds
}

func (e *env) ack(ds ...Delivery) int {
	e.t.Helper()
	n, err := e.q.Ack(e.q.LogID(), offsets(ds))
	if err != nil {
		e.t.Fatal(err)
	}
	return n
}

func offsets(ds []Delivery) []uint64 {
	out := make([]uint64, len(ds))
	for i, d := range ds {
		out[i] = d.Offset
	}
	return out
}

func wantOffsets(t *testing.T, ds []Delivery, want ...uint64) {
	t.Helper()
	got := offsets(ds)
	if len(want) == 0 {
		want = []uint64{}
	}
	if !slices.Equal(got, want) {
		t.Fatalf("offsets = %v, want %v", got, want)
	}
}

func wantAttempts(t *testing.T, ds []Delivery, want ...uint32) {
	t.Helper()
	var got []uint32
	for _, d := range ds {
		got = append(got, d.Attempt)
	}
	if !slices.Equal(got, want) {
		t.Fatalf("attempts = %v, want %v", got, want)
	}
}

func TestFetchLeasesInOrderAndAck(t *testing.T) {
	run(t, nil, func(e *env) {
		e.publish(0, 5)
		first := e.fetch(3)
		wantOffsets(t, first, 0, 1, 2)
		wantAttempts(t, first, 1, 1, 1)
		if m := first[1].Message; m.ID != "m1" || string(m.Payload) != "p1" {
			t.Errorf("message = %+v, want ID m1 and payload p1", m)
		}
		second := e.fetch(3)
		wantOffsets(t, second, 3, 4)
		if got := e.fetch(3); len(got) != 0 {
			t.Fatalf("fetch with everything leased returned %v", offsets(got))
		}
		if n := e.ack(append(first, second...)...); n != 5 {
			t.Fatalf("Ack = %d, want 5", n)
		}
		if st := e.q.Stats(); st.Pending != 0 || st.Leased != 0 || st.Acked != 5 || st.Published != 5 || st.Delivered != 5 {
			t.Errorf("stats = %+v", st)
		}
	})
}

// The central guarantee: however many collectors fetch at once, no message is
// leased to two of them. Run with -race.
func TestCollectorsNeverShareAMessage(t *testing.T) {
	const total, collectors = 2000, 10
	run(t, nil, func(e *env) {
		e.publish(0, total)
		var mu sync.Mutex
		seen := map[uint64]int{}
		var wg sync.WaitGroup
		for range collectors {
			wg.Go(func() {
				for {
					ds, err := e.q.Fetch(context.Background(), 7, 0)
					if err != nil {
						t.Error(err)
						return
					}
					if len(ds) == 0 {
						return
					}
					mu.Lock()
					for _, d := range ds {
						seen[d.Offset]++
					}
					mu.Unlock()
				}
			})
		}
		wg.Wait()
		if len(seen) != total {
			t.Fatalf("%d distinct messages delivered, want %d", len(seen), total)
		}
		for off, n := range seen {
			if n != 1 {
				t.Fatalf("message %d delivered %d times", off, n)
			}
		}
	})
}

func TestExpiredLeasesAreRedeliveredFirst(t *testing.T) {
	run(t, nil, func(e *env) {
		e.publish(0, 4)
		wantOffsets(t, e.fetch(2), 0, 1)

		time.Sleep(ttl - time.Second)
		wantOffsets(t, e.fetch(2), 2, 3) // 0 and 1 are still leased

		time.Sleep(time.Second) // now 0 and 1 expire, 2 and 3 are still held
		again := e.fetch(10)
		wantOffsets(t, again, 0, 1)
		wantAttempts(t, again, 2, 2)
		if st := e.q.Stats(); st.Expired != 2 || st.Redelivered != 2 {
			t.Errorf("stats = %+v, want 2 expired and 2 redelivered", st)
		}
	})
}

func TestLateAckIsAcceptedAndNotRedelivered(t *testing.T) {
	run(t, nil, func(e *env) {
		e.publish(0, 2)
		ds := e.fetch(1)
		time.Sleep(ttl + time.Second)
		if n := e.ack(ds...); n != 1 {
			t.Fatalf("late Ack = %d, want 1", n)
		}
		wantOffsets(t, e.fetch(5), 1)
		if st := e.q.Stats(); st.Redelivery != 0 {
			t.Errorf("redelivery list = %d, want 0", st.Redelivery)
		}
	})
}

// An acknowledged lease must disappear completely. If it were still counted,
// it would "expire" later and shrink the room left under the lease cap.
func TestAcknowledgedLeaseNeverExpires(t *testing.T) {
	run(t, func(o *Options) { o.MaxLeased = 2 }, func(e *env) {
		e.publish(0, 6)
		e.ack(e.fetch(2)...)
		time.Sleep(2 * ttl)
		wantOffsets(t, e.fetch(10), 2, 3) // the cap of 2 still holds
		if st := e.q.Stats(); st.Expired != 0 || st.Leased != 2 || st.Redelivery != 0 {
			t.Fatalf("stats = %+v, want nothing expired and 2 leased", st)
		}
	})
}

func TestAckIgnoresUnknownAndRepeatedOffsets(t *testing.T) {
	run(t, nil, func(e *env) {
		e.publish(0, 2)
		ds := e.fetch(1)
		if n, err := e.q.Ack(e.q.LogID(), []uint64{0, 0, 99}); err != nil || n != 1 {
			t.Fatalf("Ack = %d, %v; want 1, nil", n, err)
		}
		if n := e.ack(ds...); n != 0 {
			t.Fatalf("second Ack = %d, want 0", n)
		}
	})
}

func TestAckOfMoreThanABatchIsRefusedAndChangesNothing(t *testing.T) {
	run(t, nil, func(e *env) { // the batch limit is 1,000
		e.publish(0, 1200)
		ds := e.fetch(1000)
		tests := map[string]struct {
			offsets []uint64
			wantErr bool
		}{
			"as many as a batch": {offsets: offsets(ds[:5]), wantErr: false},
			"one more":           {offsets: make([]uint64, 1001), wantErr: true},
			"a million":          {offsets: make([]uint64, 1_000_000), wantErr: true},
		}
		for name, tc := range tests {
			n, err := e.q.Ack(e.q.LogID(), tc.offsets)
			if tc.wantErr != (err != nil) || tc.wantErr && !errors.Is(err, ErrInvalid) {
				t.Fatalf("%s: Ack = %d, %v; want an ErrInvalid error: %v", name, n, err, tc.wantErr)
			}
		}
		if st := e.q.Stats(); st.Pending != 1195 || st.Leased != 995 {
			t.Fatalf("stats = %+v, want 1195 pending and 995 leased: only the valid Ack took effect", st)
		}
	})
}

// An acknowledged lease stays in the expiries list until it reaches the front.
// While one older lease is held, say by a stalled collector, every message
// acknowledged behind it piles up in the list for the rest of the lease time.
// The list must stay small however many messages pass through.
func TestExpiriesListStaysSmallWhileMessagesAreAcknowledgedBehindAHeldLease(t *testing.T) {
	run(t, nil, func(e *env) {
		const total = 20_000
		e.publish(0, total+1)
		held := e.fetch(1) // never acknowledged within the test: it stays at the front
		longest := 0
		for range total / 100 { // all within one lease time
			e.ack(e.fetch(100)...)
			e.q.mu.Lock()
			longest = max(longest, len(e.q.expiries))
			e.q.mu.Unlock()
		}
		if limit := minStale + 100 + 1; longest > limit {
			t.Fatalf("expiries list reached %d entries after acknowledging %d messages, want at most %d", longest, total, limit)
		}
		e.q.mu.Lock()
		if e.q.stale != len(e.q.expiries)-e.q.nLeased {
			t.Fatalf("stale = %d, but list has %d entries and %d are leased", e.q.stale, len(e.q.expiries), e.q.nLeased)
		}
		e.q.mu.Unlock()
		if n := e.ack(held...); n != 1 {
			t.Fatalf("the held lease was lost by compaction: Ack = %d, want 1", n)
		}
	})
}

// Compacting must not touch leases that are still held.
func TestCompactingTheExpiriesListKeepsLiveLeases(t *testing.T) {
	run(t, nil, func(e *env) {
		e.publish(0, 3000)
		held := e.fetch(100) // never acknowledged until the end
		for range 25 {
			e.ack(e.fetch(100)...)
		}
		time.Sleep(ttl + time.Second) // the held leases expire
		if st := e.q.Stats(); st.Leased != 100 || st.Pending != 3000-2500 {
			t.Fatalf("stats = %+v, want the 100 held leases and 500 pending", st)
		}
		got := e.fetch(100)
		wantOffsets(t, got, offsets(held)...)
		for _, d := range got {
			if d.Attempt != 2 {
				t.Fatalf("offset %d: attempt = %d, want 2", d.Offset, d.Attempt)
			}
		}
	})
}

func TestAckWithWrongLogIDIsRefused(t *testing.T) {
	run(t, nil, func(e *env) {
		e.publish(0, 1)
		e.fetch(1)
		if _, err := e.q.Ack("another-log", []uint64{0}); !errors.Is(err, ErrWrongLog) {
			t.Fatalf("Ack = %v, want ErrWrongLog", err)
		}
		if st := e.q.Stats(); st.Pending != 1 {
			t.Errorf("message was removed by a refused Ack: %+v", st)
		}
	})
}

func TestLeaseCapHoldsBackMessagesUntilAcked(t *testing.T) {
	run(t, func(o *Options) { o.MaxLeased = 3 }, func(e *env) {
		e.publish(0, 6)
		held := e.fetch(10)
		wantOffsets(t, held, 0, 1, 2)
		if got := e.fetch(10); len(got) != 0 {
			t.Fatalf("fetch over the cap returned %v", offsets(got))
		}
		e.ack(held[0])
		wantOffsets(t, e.fetch(10), 3)
	})
}

func TestFetchByteLimit(t *testing.T) {
	run(t, func(o *Options) { o.MaxBatchBytes = 250 }, func(e *env) {
		var msgs []Message
		for i := range 5 {
			msgs = append(msgs, Message{ID: fmt.Sprint(i), Payload: make([]byte, 100)})
		}
		// Publish within the limit, two at a time (about 103 bytes each).
		for i := 0; i < 5; i += 2 {
			if _, err := e.q.Publish(context.Background(), msgs[i:min(i+2, 5)]); err != nil {
				t.Fatal(err)
			}
		}
		wantOffsets(t, e.fetch(10), 0, 1)
		wantOffsets(t, e.fetch(10), 2, 3)
		wantOffsets(t, e.fetch(10), 4)
	})
}

func TestFetchWaitsAndWakes(t *testing.T) {
	type result struct {
		ds  []Delivery
		err error
	}
	// start begins a waiting Fetch and returns once it is blocked.
	start := func(e *env, ctx context.Context, wait time.Duration) <-chan result {
		ch := make(chan result, 1)
		go func() {
			ds, err := e.q.Fetch(ctx, 1, wait)
			ch <- result{ds, err}
		}()
		synctest.Wait()
		return ch
	}
	notDone := func(t *testing.T, ch <-chan result) {
		t.Helper()
		select {
		case r := <-ch:
			t.Fatalf("Fetch returned early: %v, %v", offsets(r.ds), r.err)
		default:
		}
	}

	t.Run("publish", func(t *testing.T) {
		run(t, nil, func(e *env) {
			ch := start(e, context.Background(), time.Minute)
			notDone(t, ch)
			e.publish(0, 1)
			if r := <-ch; r.err != nil || len(r.ds) != 1 {
				t.Fatalf("got %v, %v", offsets(r.ds), r.err)
			}
		})
	})
	t.Run("ack frees room under the cap", func(t *testing.T) {
		run(t, func(o *Options) { o.MaxLeased = 1 }, func(e *env) {
			e.publish(0, 2)
			held := e.fetch(1)
			ch := start(e, context.Background(), time.Minute)
			notDone(t, ch)
			e.ack(held...)
			if r := <-ch; r.err != nil {
				t.Fatal(r.err)
			} else {
				wantOffsets(t, r.ds, 1)
			}
		})
	})
	t.Run("lease expiry", func(t *testing.T) {
		// The wait must outlast the lease, so raise the 20 s cap.
		run(t, func(o *Options) { o.MaxFetchWait = 2 * time.Minute }, func(e *env) {
			e.publish(0, 1)
			e.fetch(1)
			ch := start(e, context.Background(), time.Minute)
			notDone(t, ch)
			time.Sleep(ttl) // the waiter must notice the expiry by itself
			r := <-ch
			if r.err != nil {
				t.Fatal(r.err)
			}
			wantOffsets(t, r.ds, 0)
			wantAttempts(t, r.ds, 2)
		})
	})
	t.Run("timeout returns empty", func(t *testing.T) {
		run(t, nil, func(e *env) {
			ch := start(e, context.Background(), 5*time.Second)
			time.Sleep(5 * time.Second)
			if r := <-ch; r.err != nil || len(r.ds) != 0 {
				t.Fatalf("got %v, %v; want empty and no error", offsets(r.ds), r.err)
			}
		})
	})
	t.Run("wait is capped", func(t *testing.T) {
		run(t, func(o *Options) { o.MaxFetchWait = 2 * time.Second }, func(e *env) {
			ch := start(e, context.Background(), time.Hour)
			time.Sleep(2 * time.Second)
			if r := <-ch; r.err != nil || len(r.ds) != 0 {
				t.Fatalf("got %v, %v", offsets(r.ds), r.err)
			}
		})
	})
	t.Run("context cancelled", func(t *testing.T) {
		run(t, nil, func(e *env) {
			ctx, cancel := context.WithCancel(context.Background())
			ch := start(e, ctx, time.Minute)
			cancel()
			if r := <-ch; !errors.Is(r.err, context.Canceled) {
				t.Fatalf("err = %v, want context.Canceled", r.err)
			}
		})
	})
	t.Run("queue closed", func(t *testing.T) {
		run(t, nil, func(e *env) {
			ch := start(e, context.Background(), time.Minute)
			e.q.Close()
			if r := <-ch; !errors.Is(r.err, ErrClosed) {
				t.Fatalf("err = %v, want ErrClosed", r.err)
			}
		})
	})
}

func TestAttemptLimitMovesMessageToDeadLetterLog(t *testing.T) {
	run(t, func(o *Options) { o.MaxAttempts = 3 }, func(e *env) {
		e.publish(0, 2)
		e.fetch(1) // message 0 is never acknowledged
		for attempt := 2; attempt <= 3; attempt++ {
			time.Sleep(ttl)
			bad := e.fetch(1)
			wantOffsets(t, bad, 0)
			wantAttempts(t, bad, uint32(attempt))
		}
		time.Sleep(ttl) // third lease expires, so the limit is reached
		ds := e.fetch(5)
		wantOffsets(t, ds, 1) // message 0 is not handed out again
		wantAttempts(t, ds, 1)

		st := e.q.Stats()
		if st.DeadLettered != 1 || st.Pending != 1 {
			t.Fatalf("stats = %+v, want 1 dead-lettered and 1 pending", st)
		}
		rec, err := e.dead.Read(0)
		if err != nil {
			t.Fatal(err)
		}
		if m, err := decodeRecord(rec); err != nil || m.ID != "m0" || string(m.Payload) != "p0" {
			t.Fatalf("dead-letter record = %+v, %v", m, err)
		}
		time.Sleep(10 * ttl)
		if got := e.fetch(5); len(got) != 0 && got[0].Offset == 0 {
			t.Fatal("dead-lettered message was delivered again")
		}
	})
}

func TestFullDeadLetterLogDropsMessage(t *testing.T) {
	dir := t.TempDir()
	synctest.Test(t, func(t *testing.T) {
		main, err := wal.Open(walOptions(filepath.Join(dir, "main"), 1<<20, 1<<30))
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = main.Close() }()
		dead, err := wal.Open(walOptions(filepath.Join(dir, "dead"), 100, 200))
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = dead.Close() }()
		for range 2 { // fill the dead-letter log: two 100-byte segments
			if _, err := dead.Append(context.Background(), [][]byte{make([]byte, 84)}); err != nil {
				t.Fatal(err)
			}
		}
		q, err := New(Options{Log: main, DeadLetter: dead, MaxAttempts: 1, Logger: quiet})
		if err != nil {
			t.Fatal(err)
		}
		defer q.Close()
		if _, err := q.Publish(context.Background(), []Message{{ID: "a", Payload: []byte("x")}}); err != nil {
			t.Fatal(err)
		}
		if ds, _ := q.Fetch(context.Background(), 1, 0); len(ds) != 1 {
			t.Fatal("no delivery")
		}
		time.Sleep(ttl)
		_, _ = q.Fetch(context.Background(), 1, 0) // only its effect on the stats matters
		if st := q.Stats(); st.DeadLetterDropped != 1 || st.DeadLettered != 0 || st.Pending != 0 {
			t.Fatalf("stats = %+v, want the message dropped and acknowledged", st)
		}
	})
}

// failingDeadLog stands in for a dead-letter log whose disk has failed.
type failingDeadLog struct{}

func (failingDeadLog) Append(context.Context, [][]byte) (uint64, error) {
	return 0, errors.New("disk failure")
}

// countingDeadLog stores nothing; it counts the writes it is asked for.
type countingDeadLog struct{ appends, records int }

func (c *countingDeadLog) Append(_ context.Context, recs [][]byte) (uint64, error) {
	c.appends++
	c.records += len(recs)
	return 0, nil
}

// Each write to the dead-letter log costs an fsync, so many messages that give
// up together must share writes instead of costing one each inside Fetch.
func TestManyMessagesGivingUpTogetherShareDeadLetterWrites(t *testing.T) {
	dead := &countingDeadLog{}
	run(t, func(o *Options) { o.MaxAttempts = 1; o.DeadLetter = dead }, func(e *env) {
		const n = 300
		e.publish(0, n)
		for got := 0; got < n; {
			got += len(e.fetch(500)) // all of them are leased, and none is acknowledged
		}
		time.Sleep(ttl) // every lease expires with no attempts left
		e.fetch(1)
		if st := e.q.Stats(); st.DeadLettered != n || st.Pending != 0 {
			t.Fatalf("stats = %+v, want %d dead-lettered and none pending", st, n)
		}
		if dead.records != n || dead.appends > 2 {
			t.Fatalf("%d records in %d writes, want %d records in at most 2 writes", dead.records, dead.appends, n)
		}
	})
}

func TestUnwritableDeadLetterLogQuarantinesMessage(t *testing.T) {
	run(t, func(o *Options) { o.MaxAttempts = 1; o.DeadLetter = failingDeadLog{} }, func(e *env) {
		e.publish(0, 1)
		e.fetch(1)
		time.Sleep(ttl)
		e.fetch(1)
		if st := e.q.Stats(); st.Quarantined != 1 || st.Pending != 1 {
			t.Fatalf("stats = %+v, want the message kept and quarantined", st)
		}
	})
}

func TestDamagedMessageIsSkippedAndKept(t *testing.T) {
	run(t, nil, func(e *env) {
		e.publish(0, 3) // each record is 16 header bytes + 1 length + 2 ID + 2 payload
		const recordSize = 16 + 1 + 2 + 2
		f, err := os.OpenFile(filepath.Join(e.dir, "main", fmt.Sprintf("%020d.seg", 0)), os.O_WRONLY, 0)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f.WriteAt([]byte{0xff}, recordSize+16+4); err != nil { // payload of message 1
			t.Fatal(err)
		}
		_ = f.Close()

		ds := e.fetch(10)
		wantOffsets(t, ds, 0, 2)
		st := e.q.Stats()
		if st.Quarantined != 1 || st.Leased != 2 || st.Pending != 3 {
			t.Fatalf("stats = %+v, want 1 quarantined, 2 leased, 3 pending", st)
		}
		e.ack(ds...)
		time.Sleep(10 * ttl)
		if got := e.fetch(10); len(got) != 0 {
			t.Fatalf("damaged message was delivered: %v", offsets(got))
		}
	})
}

// readHook runs a function while the queue is reading a message from disk.
type readHook struct {
	Log
	onRead func(offset uint64)
}

func (h readHook) Read(offset uint64) ([]byte, error) {
	if h.onRead != nil {
		h.onRead(offset)
	}
	return h.Log.Read(offset)
}

// Each unreadable message pins a segment, so only a few are kept. The rest are
// acknowledged, which lets their segments go, and counted as lost.
func TestUnreadableMessagesBeyondTheCapAreDroppedAndCounted(t *testing.T) {
	run(t, func(o *Options) { o.MaxQuarantined = 1 }, func(e *env) {
		e.publish(0, 3)
		const recordSize = 16 + 1 + 2 + 2
		f, err := os.OpenFile(filepath.Join(e.dir, "main", fmt.Sprintf("%020d.seg", 0)), os.O_WRONLY, 0)
		if err != nil {
			t.Fatal(err)
		}
		for _, i := range []int64{0, 1} { // damage the payloads of messages 0 and 1
			if _, err := f.WriteAt([]byte{0xff}, i*recordSize+16+4); err != nil {
				t.Fatal(err)
			}
		}
		_ = f.Close()

		wantOffsets(t, e.fetch(10), 2)
		st := e.q.Stats()
		if st.Quarantined != 1 || st.Lost != 1 || st.Pending != 2 {
			t.Fatalf("stats = %+v, want 1 kept, 1 lost and 2 pending (the kept one and the leased one)", st)
		}
	})
}

// A Fetch that wakes several times while it waits, each time for something
// that gives it nothing to hand out, must still end when the next lease expires.
func TestFetchWakingRepeatedlyStillEndsWhenALeaseExpires(t *testing.T) {
	run(t, func(o *Options) { o.MaxFetchWait = 2 * time.Minute }, func(e *env) {
		e.publish(0, 3)
		held := e.fetch(3)
		got := make(chan []Delivery, 1)
		go func() {
			ds, err := e.q.Fetch(context.Background(), 5, 3*ttl)
			if err != nil {
				t.Error(err)
			}
			got <- ds
		}()
		synctest.Wait()
		for _, d := range held[1:] { // two wakes, each with nothing to hand out
			e.ack(d)
			synctest.Wait()
			select {
			case ds := <-got:
				t.Fatalf("Fetch returned %v before any lease expired", offsets(ds))
			default:
			}
		}
		time.Sleep(ttl + time.Second) // the lease of message 0 expires
		synctest.Wait()
		select {
		case ds := <-got:
			wantOffsets(t, ds, 0)
			wantAttempts(t, ds, 2)
		default:
			t.Fatal("Fetch did not return the redelivered message")
		}
	})
}

func TestMessageAckedWhileBeingReadIsLeftOut(t *testing.T) {
	var q *Queue
	hook := readHook{}
	run(t, func(o *Options) {
		hook.Log = o.Log
		hook.onRead = func(off uint64) {
			if off == 1 {
				if _, err := q.Ack(q.LogID(), []uint64{1}); err != nil {
					t.Error(err)
				}
			}
		}
		o.Log = hook
	}, func(e *env) {
		q = e.q
		e.publish(0, 3)
		wantOffsets(t, e.fetch(10), 0, 2)
		if st := e.q.Stats(); st.Leased != 2 {
			t.Errorf("leased = %d, want 2", st.Leased)
		}
	})
}

func TestRestartMakesUnacknowledgedMessagesReadyAgain(t *testing.T) {
	run(t, nil, func(e *env) {
		e.publish(0, 3)
		ds := e.fetch(3)
		e.ack(ds[1])
		e.restart()
		again := e.fetch(10)
		wantOffsets(t, again, 0, 2)
		wantAttempts(t, again, 1, 1)
		if n, err := e.q.Ack("an-old-log", []uint64{0}); !errors.Is(err, ErrWrongLog) || n != 0 {
			t.Errorf("Ack with the wrong ID = %d, %v", n, err)
		}
	})
}

func TestPublishValidation(t *testing.T) {
	run(t, func(o *Options) { o.MaxBatchMessages = 2; o.MaxBatchBytes = 20 }, func(e *env) {
		long := string(make([]byte, maxIDLen+1))
		for name, msgs := range map[string][]Message{
			"empty batch":    nil,
			"too many":       {{ID: "a"}, {ID: "b"}, {ID: "c"}},
			"empty ID":       {{ID: ""}},
			"ID too long":    {{ID: long}},
			"too many bytes": {{ID: "a", Payload: make([]byte, 20)}},
		} {
			if _, err := e.q.Publish(context.Background(), msgs); !errors.Is(err, ErrInvalid) {
				t.Errorf("%s: err = %v, want ErrInvalid", name, err)
			}
		}
		if st := e.q.Stats(); st.Published != 0 {
			t.Errorf("rejected messages were counted: %+v", st)
		}
	})
}

// holdAppend blocks every Append until release is closed, so a test can keep
// publishes in flight.
type holdAppend struct {
	Log
	release chan struct{}
}

func (h holdAppend) Append(ctx context.Context, payloads [][]byte) (uint64, error) {
	<-h.release
	return h.Log.Append(ctx, payloads)
}

func TestPublishLimitTurnsAwayExtraCallers(t *testing.T) {
	var hold holdAppend
	run(t, func(o *Options) {
		// Created inside the bubble, so that goroutines waiting on it count as idle.
		hold.release = make(chan struct{})
		hold.Log = o.Log
		o.Log = hold
		o.MaxInflight = 2
	}, func(e *env) {
		results := make(chan error, 2)
		for i := range 2 {
			go func() {
				_, err := e.q.Publish(context.Background(), []Message{{ID: fmt.Sprint("held", i)}})
				results <- err
			}()
		}
		synctest.Wait() // both are inside Append now

		if _, err := e.q.Publish(context.Background(), []Message{{ID: "extra"}}); !errors.Is(err, ErrBusy) {
			t.Fatalf("third publish = %v, want ErrBusy", err)
		}
		close(hold.release)
		for range 2 {
			if err := <-results; err != nil {
				t.Fatalf("held publish failed: %v", err)
			}
		}
		// The slots are free again.
		e.publish(0, 1)
		if st := e.q.Stats(); st.BusyRejections != 1 || st.Published != 3 {
			t.Errorf("stats = %+v, want 1 rejection and 3 published", st)
		}
	})
}

func TestLeaseTTLIsReported(t *testing.T) {
	run(t, func(o *Options) { o.LeaseTTL = 45 * time.Second }, func(e *env) {
		if got := e.q.LeaseTTL(); got != 45*time.Second {
			t.Errorf("LeaseTTL = %v, want 45s", got)
		}
	})
}

func TestFullLogRejectsPublish(t *testing.T) {
	dir := t.TempDir()
	synctest.Test(t, func(t *testing.T) {
		main, err := wal.Open(walOptions(filepath.Join(dir, "main"), 100, 200))
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = main.Close() }()
		dead, err := wal.Open(walOptions(filepath.Join(dir, "dead"), 1<<20, 1<<30))
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = dead.Close() }()
		q, err := New(Options{Log: main, DeadLetter: dead, Logger: quiet})
		if err != nil {
			t.Fatal(err)
		}
		defer q.Close()
		big := []Message{{ID: "a", Payload: make([]byte, 70)}}
		for range 2 {
			if _, err := q.Publish(context.Background(), big); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := q.Publish(context.Background(), big); !errors.Is(err, wal.ErrFull) {
			t.Fatalf("err = %v, want wal.ErrFull", err)
		}
	})
}

func TestClosedQueueRejectsPublishAndFetchButTakesAcks(t *testing.T) {
	run(t, nil, func(e *env) {
		e.publish(0, 2)
		held := e.fetch(2)
		e.q.Close()
		e.q.Close() // safe to repeat
		if _, err := e.q.Publish(context.Background(), []Message{{ID: "a"}}); !errors.Is(err, ErrClosed) {
			t.Errorf("Publish: %v, want ErrClosed", err)
		}
		if _, err := e.q.Fetch(context.Background(), 1, 0); !errors.Is(err, ErrClosed) {
			t.Errorf("Fetch: %v, want ErrClosed", err)
		}
		// A collector that saved its batch just before shutdown can still say so,
		// or the batch would be saved again after the restart.
		n, err := e.q.Ack(e.q.LogID(), []uint64{held[0].Offset, held[1].Offset})
		if err != nil || n != 2 {
			t.Errorf("Ack = %d, %v, want 2, nil", n, err)
		}
		if got := e.q.Stats().Pending; got != 0 {
			t.Errorf("pending = %d after the acks, want 0", got)
		}
	})
}

func TestNewRejectsBadOptions(t *testing.T) {
	if _, err := New(Options{}); err == nil {
		t.Error("New without logs succeeded")
	}
	run(t, nil, func(e *env) {
		if _, err := New(Options{Log: e.log, DeadLetter: e.dead, LeaseTTL: -1}); err == nil {
			t.Error("negative lease time accepted")
		}
		if _, err := New(Options{Log: e.log, DeadLetter: e.dead, MaxInflight: -1}); err == nil {
			t.Error("negative in-flight limit accepted")
		}
	})
}

func TestRecordRoundTrip(t *testing.T) {
	for _, m := range []Message{{ID: "x"}, {ID: "id", Payload: []byte("data")}, {ID: string(make([]byte, 300)), Payload: []byte{0}}} {
		got, err := decodeRecord(encodeRecord(m))
		if err != nil || got.ID != m.ID || string(got.Payload) != string(m.Payload) {
			t.Errorf("round trip of %q: %+v, %v", m.ID[:1], got, err)
		}
	}
	for _, bad := range [][]byte{nil, {}, {5, 'a'}, {0x80}} {
		if _, err := decodeRecord(bad); !errors.Is(err, errMalformed) {
			t.Errorf("decodeRecord(%v) = %v, want errMalformed", bad, err)
		}
	}
}
