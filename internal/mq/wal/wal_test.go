package wal

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/renameio/v2"
)

func testOptions(dir string) Options {
	return Options{
		Dir:                dir,
		CheckpointInterval: time.Hour, // tests save explicitly or through Close
		Logger:             slog.New(slog.DiscardHandler),
	}
}

// endOf returns the offset that the next record will get.
func endOf(l *Log) uint64 {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.segments[len(l.segments)-1].end()
}

func mustOpen(t *testing.T, o Options) *Log {
	t.Helper()
	l, err := Open(o)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = l.Close() })
	return l
}

func mustAppend(t *testing.T, l *Log, payloads ...string) uint64 {
	t.Helper()
	b := make([][]byte, len(payloads))
	for i, p := range payloads {
		b[i] = []byte(p)
	}
	first, err := l.Append(context.Background(), b)
	if err != nil {
		t.Fatalf("Append: %v", err)
	}
	return first
}

func mustClose(t *testing.T, l *Log) {
	t.Helper()
	if err := l.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

// crash releases the log as a killed process would: nothing more is saved.
func crash(t *testing.T, l *Log) {
	t.Helper()
	l.close1.Do(func() {
		close(l.closing)
		l.wg.Wait()
		if err := l.releaseFiles(); err != nil {
			t.Fatalf("crash: %v", err)
		}
	})
}

func pending(l *Log) []uint64 {
	var out []uint64
	for from := uint64(0); ; {
		o, ok := l.NextPending(from)
		if !ok {
			return out
		}
		out = append(out, o)
		from = o + 1
	}
}

func wantPending(t *testing.T, l *Log, want ...uint64) {
	t.Helper()
	if got := pending(l); fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("pending = %v, want %v", got, want)
	}
	if got := l.Stats().Pending; got != len(want) {
		t.Fatalf("Stats().Pending = %d, want %d", got, len(want))
	}
}

func wantRead(t *testing.T, l *Log, offset uint64, want string) {
	t.Helper()
	got, err := l.Read(offset)
	if err != nil || string(got) != want {
		t.Fatalf("Read(%d) = %q, %v; want %q", offset, got, err, want)
	}
}

func TestAppendReadAndReopen(t *testing.T) {
	o := testOptions(t.TempDir())
	l := mustOpen(t, o)
	if first := mustAppend(t, l, "a", "", "ccc"); first != 0 {
		t.Fatalf("first offset = %d, want 0", first)
	}
	if first := mustAppend(t, l, "d"); first != 3 {
		t.Fatalf("second batch offset = %d, want 3", first)
	}
	id := l.ID()
	mustClose(t, l)

	l = mustOpen(t, o)
	if l.ID() != id {
		t.Error("log ID changed after reopening")
	}
	for i, want := range []string{"a", "", "ccc", "d"} {
		wantRead(t, l, uint64(i), want)
	}
	if n, ok := l.Size(2); !ok || n != 3 {
		t.Errorf("Size(2) = %d, %v; want 3, true", n, ok)
	}
	if _, err := l.Read(4); !errors.Is(err, ErrNotFound) {
		t.Errorf("Read past the end: %v, want ErrNotFound", err)
	}
	if endOf(l) != 4 {
		t.Errorf("End = %d, want 4", endOf(l))
	}
}

func TestAcksSurviveClose(t *testing.T) {
	o := testOptions(t.TempDir())
	l := mustOpen(t, o)
	mustAppend(t, l, "0", "1", "2", "3")
	if n := l.Ack([]uint64{1, 3, 3, 99}); n != 2 {
		t.Fatalf("Ack = %d, want 2 (repeats and unknown offsets ignored)", n)
	}
	wantPending(t, l, 0, 2)
	mustClose(t, l)
	wantPending(t, mustOpen(t, o), 0, 2)
}

func TestAcksAfterLastCheckpointAreRedelivered(t *testing.T) {
	o := testOptions(t.TempDir())
	l := mustOpen(t, o)
	mustAppend(t, l, "0", "1", "2")
	l.Ack([]uint64{0})
	if err := l.checkpoint(); err != nil {
		t.Fatal(err)
	}
	l.Ack([]uint64{1})
	crash(t, l)
	wantPending(t, mustOpen(t, o), 1, 2)
}

func TestUnusableCheckpointRedeliversEverything(t *testing.T) {
	for name, damage := range map[string]func(path string) error{
		"missing": os.Remove,
		"damaged": func(p string) error {
			b, err := os.ReadFile(p)
			if err != nil {
				return err
			}
			b[len(b)/2] ^= 0xff
			return os.WriteFile(p, b, 0o600)
		},
		"empty": func(p string) error { return os.Truncate(p, 0) },
	} {
		t.Run(name, func(t *testing.T) {
			o := testOptions(t.TempDir())
			l := mustOpen(t, o)
			mustAppend(t, l, "0", "1")
			l.Ack([]uint64{0})
			mustClose(t, l)
			if err := damage(l.checkpointPath()); err != nil {
				t.Fatal(err)
			}
			wantPending(t, mustOpen(t, o), 0, 1)
		})
	}
}

// A crash can cut the last write anywhere. Every earlier record must survive.
func TestTornWriteAtEveryByte(t *testing.T) {
	src := t.TempDir()
	l := mustOpen(t, testOptions(src))
	mustAppend(t, l, "first", "second")
	keep := l.Stats().Bytes
	mustAppend(t, l, "the last record")
	mustClose(t, l)
	whole, err := os.ReadFile(segmentPath(src, 0))
	if err != nil {
		t.Fatal(err)
	}
	meta, err := os.ReadFile(filepath.Join(src, "meta"))
	if err != nil {
		t.Fatal(err)
	}

	for cut := keep; cut < int64(len(whole)); cut++ {
		for _, tail := range []string{"short", "zeros"} {
			data := bytes.Clone(whole[:cut])
			if tail == "zeros" { // the file grew but its data never arrived
				data = append(data, make([]byte, int64(len(whole))-cut)...)
			}
			dir := t.TempDir()
			if err := errors.Join(
				os.WriteFile(segmentPath(dir, 0), data, 0o600),
				os.WriteFile(filepath.Join(dir, "meta"), meta, 0o600),
			); err != nil {
				t.Fatal(err)
			}
			o := testOptions(dir)
			l := mustOpen(t, o)
			wantPending(t, l, 0, 1)
			if first := mustAppend(t, l, "new"); first != 2 {
				t.Fatalf("cut %d %s: next offset = %d, want 2", cut, tail, first)
			}
			mustClose(t, l)
			l = mustOpen(t, o)
			wantRead(t, l, 1, "second")
			wantRead(t, l, 2, "new")
			mustClose(t, l)
		}
	}
}

// smallSegments starts a new segment for every batch of one record.
func smallSegments(dir string) Options {
	o := testOptions(dir)
	o.SegmentBytes = headerSize + 4
	o.MaxBytes = 4 * o.SegmentBytes
	return o
}

func TestDamagedOlderSegmentRefusesToOpen(t *testing.T) {
	o := smallSegments(t.TempDir())
	l := mustOpen(t, o)
	mustAppend(t, l, "aaaa")
	mustAppend(t, l, "bbbb")
	mustClose(t, l)
	path := segmentPath(o.Dir, 0)
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	b[headerSize] ^= 0xff
	if err := os.WriteFile(path, b, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(o); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("Open = %v, want ErrCorrupt", err)
	}
	// The failed Open must release the lock and leave the data alone.
	b[headerSize] ^= 0xff
	if err := os.WriteFile(path, b, 0o600); err != nil {
		t.Fatal(err)
	}
	wantPending(t, mustOpen(t, o), 0, 1)
}

// A crash can tear only the last group commit, so damage far before the end of
// the newest segment is bit rot in confirmed data. Open must refuse it instead
// of dropping everything after it.
func TestDamageFarFromTheEndOfTheNewestSegmentRefusesToOpen(t *testing.T) {
	tests := map[string]struct {
		flipAt  int64 // byte to damage, counted from the start of the segment
		corrupt bool  // whether Open must refuse
	}{
		"early in the segment":         {flipAt: headerSize + 10, corrupt: true},
		"within the last group commit": {flipAt: -1, corrupt: false}, // set below: near the end
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			o := testOptions(t.TempDir())
			o.SegmentBytes = 16 << 20
			o.MaxBytes = 64 << 20
			l := mustOpen(t, o)
			big := bytes.Repeat([]byte("x"), 1<<20)
			for range 10 { // about 10 MiB, more than a crash can tear
				if _, err := l.Append(context.Background(), [][]byte{big}); err != nil {
					t.Fatal(err)
				}
			}
			mustClose(t, l)
			path := segmentPath(o.Dir, 0)
			b, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			at := tc.flipAt
			if at < 0 {
				at = int64(len(b)) - 100
			}
			b[at] ^= 0xff
			if err := os.WriteFile(path, b, 0o600); err != nil {
				t.Fatal(err)
			}
			l, err = Open(o)
			if tc.corrupt {
				if !errors.Is(err, ErrCorrupt) {
					t.Fatalf("Open = %v, want ErrCorrupt", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("Open = %v, want the torn tail dropped", err)
			}
			wantPending(t, l, 0, 1, 2, 3, 4, 5, 6, 7, 8)
			mustClose(t, l)
		})
	}
}

func TestAppendRefusesABatchLargerThanAGroupCommit(t *testing.T) {
	o := testOptions(t.TempDir())
	o.SegmentBytes = 16 << 20
	o.MaxBytes = 64 << 20
	l := mustOpen(t, o)
	defer mustClose(t, l)
	_, err := l.Append(context.Background(), [][]byte{make([]byte, maxGroupBytes)})
	if !errors.Is(err, ErrTooLarge) {
		t.Fatalf("Append = %v, want ErrTooLarge", err)
	}
}

// The log keeps working when it cannot save acknowledgements, but a crash would
// then redeliver them all, so the failures must be counted for someone to see.
func TestFailedCheckpointsAreCounted(t *testing.T) {
	o := testOptions(t.TempDir())
	l := mustOpen(t, o)
	defer func() { _ = l.Close() }()
	mustAppend(t, l, "a")
	// A non-empty directory where the checkpoint file belongs makes the rename fail.
	blocker := filepath.Join(o.Dir, checkpointName)
	if err := errors.Join(os.RemoveAll(blocker), os.MkdirAll(filepath.Join(blocker, "x"), 0o700)); err != nil {
		t.Fatal(err)
	}
	l.Ack([]uint64{0})
	if err := l.checkpoint(); err == nil {
		t.Fatal("checkpoint = nil, want an error")
	}
	if got := l.Stats().CheckpointFailures; got != 1 {
		t.Fatalf("CheckpointFailures = %d, want 1", got)
	}
	if err := os.RemoveAll(blocker); err != nil {
		t.Fatal(err)
	}
	if err := l.checkpoint(); err != nil {
		t.Fatalf("checkpoint after the disk recovered = %v", err)
	}
	if got := l.Stats().CheckpointFailures; got != 1 {
		t.Fatalf("CheckpointFailures = %d, want it unchanged at 1", got)
	}
}

func TestRecoveryReportsHowManyBytesItCut(t *testing.T) {
	o := testOptions(t.TempDir())
	l := mustOpen(t, o)
	mustAppend(t, l, "first", "second")
	mustClose(t, l)
	l = mustOpen(t, o)
	if got := l.Stats().RecoveredDroppedBytes; got != 0 {
		t.Fatalf("RecoveredDroppedBytes after a clean stop = %d, want 0", got)
	}
	mustClose(t, l)
	path := segmentPath(o.Dir, 0)
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write(make([]byte, 100)); err != nil { // the start of a write that never finished
		t.Fatal(err)
	}
	_ = f.Close()
	l = mustOpen(t, o)
	if got := l.Stats().RecoveredDroppedBytes; got != 100 {
		t.Fatalf("RecoveredDroppedBytes = %d, want 100", got)
	}
}

func TestOpenRemovesLeftoverTempFiles(t *testing.T) {
	o := testOptions(t.TempDir())
	mustClose(t, mustOpen(t, o))
	// Create one exactly as a crash would: started, but never renamed.
	f, err := renameio.NewPendingFile(filepath.Join(o.Dir, checkpointName), renameio.WithTempDir(o.Dir))
	if err != nil {
		t.Fatal(err)
	}
	_ = f.File.Close()
	other := filepath.Join(o.Dir, ".keep") // not ours
	if err := os.WriteFile(other, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	mustClose(t, mustOpen(t, o))
	if _, err := os.Stat(f.Name()); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("leftover temporary file: %v, want it removed", err)
	}
	if _, err := os.Stat(other); err != nil {
		t.Errorf("unrelated file: %v, want it kept", err)
	}
}

func TestReadDetectsDamage(t *testing.T) {
	o := testOptions(t.TempDir())
	l := mustOpen(t, o)
	mustAppend(t, l, "aaaa", "bbbb")
	if _, err := l.segments[0].f.WriteAt([]byte("X"), headerSize); err != nil {
		t.Fatal(err)
	}
	if _, err := l.Read(0); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("Read = %v, want ErrCorrupt", err)
	}
	wantRead(t, l, 1, "bbbb")
}

func TestFullLogDrainsAndRecovers(t *testing.T) {
	o := smallSegments(t.TempDir())
	l := mustOpen(t, o)
	for i := range 4 {
		mustAppend(t, l, fmt.Sprintf("%04d", i))
	}
	if _, err := l.Append(context.Background(), [][]byte{[]byte("over")}); !errors.Is(err, ErrFull) {
		t.Fatalf("Append to full log = %v, want ErrFull", err)
	}
	l.Ack([]uint64{1}) // a segment in the middle can be freed
	if _, err := l.Read(1); !errors.Is(err, ErrNotFound) {
		t.Errorf("Read of deleted record = %v, want ErrNotFound", err)
	}
	if first := mustAppend(t, l, "next"); first != 4 {
		t.Fatalf("offset after draining = %d, want 4", first)
	}
	mustClose(t, l)

	l = mustOpen(t, o)
	wantPending(t, l, 0, 2, 3, 4)
	l.Ack([]uint64{0, 2, 3, 4})
	if st := l.Stats(); st.Segments != 1 || st.Pending != 0 {
		t.Errorf("after acknowledging everything: %+v, want only the active segment", st)
	}
	mustClose(t, l)
	if l = mustOpen(t, o); endOf(l) != 5 {
		t.Errorf("End after reopening a drained log = %d, want 5", endOf(l))
	}
}

func TestLimitsAndOptions(t *testing.T) {
	l := mustOpen(t, smallSegments(t.TempDir()))
	if _, err := l.Append(context.Background(), [][]byte{[]byte("12345")}); !errors.Is(err, ErrTooLarge) {
		t.Errorf("oversized batch = %v, want ErrTooLarge", err)
	}
	if _, err := l.Append(context.Background(), nil); err == nil {
		t.Error("empty batch was accepted")
	}
	for name, o := range map[string]Options{
		"no directory":     {},
		"limit too small":  {Dir: t.TempDir(), SegmentBytes: 100, MaxBytes: 199},
		"segment too big":  {Dir: t.TempDir(), SegmentBytes: 2 << 30, MaxBytes: 8 << 30},
		"negative segment": {Dir: t.TempDir(), SegmentBytes: -1},
		"negative ticker":  {Dir: t.TempDir(), CheckpointInterval: -1},
	} {
		if _, err := Open(o); err == nil {
			t.Errorf("%s: Open succeeded", name)
		}
	}
}

func TestSecondOpenIsRejected(t *testing.T) {
	o := testOptions(t.TempDir())
	mustOpen(t, o)
	if _, err := Open(o); err == nil {
		t.Fatal("the same directory was opened twice")
	}
}

func TestEmptyDiskGetsNewID(t *testing.T) {
	o := testOptions(t.TempDir())
	l := mustOpen(t, o)
	id := l.ID()
	mustClose(t, l)
	if err := os.Remove(segmentPath(o.Dir, 0)); err != nil {
		t.Fatal(err)
	}
	if mustOpen(t, o).ID() == id {
		t.Error("log ID was reused although offsets restarted")
	}
}

// Read does its disk read outside the log's lock, so the segment can be
// acknowledged and deleted, or the log closed, while a read is under way. Such
// a read must give the answer it would have given a moment later, not the
// file error of a closed file. The hook runs the event between Read finding
// the record and reading it, which makes the order certain.
func TestReadWhileItsSegmentIsDeletedOrTheLogClosed(t *testing.T) {
	tests := map[string]struct {
		during func(l *Log)
		want   error
	}{
		"acknowledged and deleted": {during: func(l *Log) { l.Ack([]uint64{0}) }, want: ErrNotFound},
		"closed":                   {during: func(l *Log) { _ = l.Close() }, want: ErrClosed},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			o := smallSegments(t.TempDir()) // one record to a segment
			ff := faulty(&o)
			l := mustOpen(t, o)
			mustAppend(t, l, "aaaa")
			mustAppend(t, l, "bbbb") // record 0 is no longer in the active segment
			hook := func() { tc.during(l) }
			ff.readHook.Store(&hook)

			_, err := l.Read(0)
			if !errors.Is(err, tc.want) {
				t.Errorf("Read = %v, want %v", err, tc.want)
			}
		})
	}
}

func TestClosed(t *testing.T) {
	l := mustOpen(t, testOptions(t.TempDir()))
	mustAppend(t, l, "a")
	mustClose(t, l)
	mustClose(t, l)
	if _, err := l.Append(context.Background(), [][]byte{nil}); !errors.Is(err, ErrClosed) {
		t.Errorf("Append = %v, want ErrClosed", err)
	}
	if _, err := l.Read(0); !errors.Is(err, ErrClosed) {
		t.Errorf("Read = %v, want ErrClosed", err)
	}
	if n := l.Ack([]uint64{0}); n != 0 {
		t.Errorf("Ack = %d, want 0", n)
	}
}

// faultyFile fails on demand, in the way a full or broken disk would.
type faultyFile struct {
	file
	write, sync, truncate *atomic.Bool
	syncs                 *atomic.Int64
	syncGate              chan struct{}           // if set, every Sync waits for a token
	readHook              *atomic.Pointer[func()] // if set, runs before every read
}

var errDisk = errors.New("disk error")

func (f *faultyFile) WriteAt(b []byte, off int64) (int, error) {
	if f.write.Load() {
		n, _ := f.file.WriteAt(b[:len(b)/2], off)
		return n, errDisk
	}
	return f.file.WriteAt(b, off)
}

func (f *faultyFile) ReadAt(b []byte, off int64) (int, error) {
	if h := f.readHook.Load(); h != nil {
		(*h)()
	}
	return f.file.ReadAt(b, off)
}

func (f *faultyFile) Sync() error {
	f.syncs.Add(1)
	if f.syncGate != nil {
		<-f.syncGate
	}
	if f.sync.Load() {
		return errDisk
	}
	return f.file.Sync()
}

func (f *faultyFile) Truncate(n int64) error {
	if f.truncate.Load() {
		return errDisk
	}
	return f.file.Truncate(n)
}

func faulty(o *Options) *faultyFile {
	ff := &faultyFile{write: new(atomic.Bool), sync: new(atomic.Bool), truncate: new(atomic.Bool), syncs: new(atomic.Int64), readHook: new(atomic.Pointer[func()])}
	o.wrap = func(f *os.File) file {
		c := *ff
		c.file = f
		return &c
	}
	return ff
}

func TestFailedWriteIsUndone(t *testing.T) {
	o := testOptions(t.TempDir())
	ff := faulty(&o)
	l := mustOpen(t, o)
	mustAppend(t, l, "kept")
	ff.write.Store(true)
	if _, err := l.Append(context.Background(), [][]byte{[]byte("a longer lost record")}); !errors.Is(err, errDisk) {
		t.Fatalf("Append = %v, want disk error", err)
	}
	ff.write.Store(false)
	if first := mustAppend(t, l, "x"); first != 1 {
		t.Fatalf("offset after failed write = %d, want 1", first)
	}
	mustClose(t, l)
	l = mustOpen(t, o)
	wantPending(t, l, 0, 1)
	wantRead(t, l, 1, "x")
}

func TestUnsafeDiskErrorsStopTheLog(t *testing.T) {
	for name, arm := range map[string]func(*faultyFile){
		"flush fails":         func(f *faultyFile) { f.sync.Store(true) },
		"write and undo fail": func(f *faultyFile) { f.write.Store(true); f.truncate.Store(true) },
	} {
		t.Run(name, func(t *testing.T) {
			o := testOptions(t.TempDir())
			ff := faulty(&o)
			l := mustOpen(t, o)
			mustAppend(t, l, "kept")
			arm(ff)
			if _, err := l.Append(context.Background(), [][]byte{[]byte("lost")}); !errors.Is(err, errDisk) {
				t.Fatalf("Append = %v, want disk error", err)
			}
			<-l.Failed()
			if _, err := l.Append(context.Background(), [][]byte{nil}); !errors.Is(err, ErrFailed) {
				t.Errorf("next Append = %v, want ErrFailed", err)
			}
			wantPending(t, l, 0)
			crash(t, l)

			o.wrap = nil
			wantRead(t, mustOpen(t, o), 0, "kept")
		})
	}
}

func TestConcurrentAppendsShareFlushes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const callers = 50
		o := testOptions(t.TempDir())
		ff := faulty(&o)
		ff.syncGate = make(chan struct{}, callers+1)
		l := mustOpen(t, o)
		defer mustClose(t, l)

		var wg sync.WaitGroup
		for i := range callers {
			wg.Go(func() {
				if _, err := l.Append(context.Background(), [][]byte{fmt.Append(nil, i)}); err != nil {
					t.Error(err)
				}
			})
		}
		synctest.Wait() // the first flush is waiting for the gate, and the rest are queued behind it
		for range callers + 1 {
			ff.syncGate <- struct{}{}
		}
		wg.Wait()
		if n := ff.syncs.Load(); n > callers/2 {
			t.Errorf("%d appends used %d flushes; they should share", callers, n)
		}
		if n := l.Stats().Pending; n != callers {
			t.Errorf("pending = %d, want %d", n, callers)
		}
	})
}

func TestAppendHonoursContextWhileWaiting(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// Made inside the bubble: a channel from outside is not seen as blocking.
		o := testOptions(t.TempDir())
		ff := faulty(&o)
		ff.syncGate = make(chan struct{})
		l := mustOpen(t, o)
		defer mustClose(t, l)
		first := make(chan error, 1)
		go func() {
			_, err := l.Append(context.Background(), [][]byte{nil})
			first <- err
		}()
		synctest.Wait() // the first append is inside its flush, waiting for the gate
		if ff.syncs.Load() == 0 {
			t.Fatal("the first append never reached its flush")
		}
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		if _, err := l.Append(ctx, [][]byte{nil}); !errors.Is(err, context.Canceled) {
			t.Errorf("Append = %v, want context.Canceled", err)
		}
		close(ff.syncGate)
		if err := <-first; err != nil {
			t.Error(err)
		}
	})
}

// Run with -race: appends, reads, acknowledgements, deletions and checkpoints.
func TestConcurrentUse(t *testing.T) {
	const writers, batches = 4, 100
	o := testOptions(t.TempDir())
	o.SegmentBytes = 1024
	o.CheckpointInterval = time.Millisecond
	l := mustOpen(t, o)
	var writing, reading sync.WaitGroup
	for range writers {
		writing.Go(func() {
			for range batches {
				if _, err := l.Append(context.Background(), [][]byte{[]byte("one"), []byte("two")}); err != nil {
					t.Error(err)
				}
			}
		})
	}
	stop := make(chan struct{})
	var acked int
	reading.Go(func() {
		for from := uint64(0); ; {
			o, ok := l.NextPending(from)
			if !ok {
				select {
				case <-stop:
					if _, more := l.NextPending(from); !more {
						return
					}
				default:
					runtime.Gosched() // give the writers the processor
				}
				continue
			}
			if _, err := l.Read(o); err != nil {
				t.Error(err)
			}
			acked += l.Ack([]uint64{o})
			from = o + 1
		}
	})
	writing.Wait()
	close(stop)
	reading.Wait()
	if want := writers * batches * 2; acked != want {
		t.Errorf("acknowledged %d records, want %d", acked, want)
	}
	if st := l.Stats(); st.Pending != 0 || st.Segments != 1 {
		t.Errorf("final state %+v, want empty", st)
	}
}

func BenchmarkAppend(b *testing.B) {
	o := testOptions(b.TempDir())
	o.MaxBytes = 1 << 40
	l, err := Open(o)
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = l.Close() }()
	batch := make([][]byte, 100)
	for i := range batch {
		batch[i] = make([]byte, 450)
	}
	b.SetParallelism(2)
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if _, err := l.Append(context.Background(), batch); err != nil {
				b.Error(err)
				return
			}
		}
	})
	b.ReportMetric(float64(b.N*len(batch))/b.Elapsed().Seconds(), "msgs/s")
}

// The acknowledgement bitmap uses 64-bit words, so test around their edges.
func TestNextPendingAcrossBitmapWords(t *testing.T) {
	o := testOptions(t.TempDir())
	l := mustOpen(t, o)
	const n = 200
	mustAppend(t, l, make([]string, n)...)
	left := map[uint64]bool{0: true, 63: true, 64: true, 127: true, 192: true, 199: true}
	var ack []uint64
	for i := range uint64(n) {
		if !left[i] {
			ack = append(ack, i)
		}
	}
	l.Ack(ack)
	wantPending(t, l, 0, 63, 64, 127, 192, 199)
	mustClose(t, l)
	l = mustOpen(t, o)
	wantPending(t, l, 0, 63, 64, 127, 192, 199)
	l.Ack([]uint64{192, 199})
	if got, ok := l.NextPending(128); ok {
		t.Errorf("NextPending(128) = %d, want none", got)
	}
}
