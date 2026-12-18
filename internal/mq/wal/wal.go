// Package wal implements the broker's durable, segmented message log.
//
// Records get consecutive offsets. Append returns only once its records are
// flushed to disk, and concurrent appends share one flush. Records can be
// acknowledged in any order, and a full segment is deleted once every record
// in it has been acknowledged.
//
// Acknowledgements are checkpointed periodically rather than flushed one by
// one. A crash can therefore make an acknowledged record pending again, but
// never the reverse.
package wal

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gofrs/flock"
)

var (
	// ErrFull means the log is at its disk limit. Acknowledging frees space.
	ErrFull = errors.New("wal: disk limit reached")
	// ErrTooLarge means a batch is larger than a segment, or larger than a group
	// commit (4 MiB), whichever is smaller.
	ErrTooLarge = errors.New("wal: batch too large")
	// ErrClosed means the log has been closed.
	ErrClosed = errors.New("wal: closed")
	// ErrFailed means a disk error left the log unsafe to write. Reopen it to recover.
	ErrFailed = errors.New("wal: failed")
	// ErrNotFound means the offset is not stored, or was acknowledged and deleted.
	ErrNotFound = errors.New("wal: offset not found")
	// ErrCorrupt means data that was already confirmed as durable is damaged.
	ErrCorrupt = errors.New("wal: corrupt data")
)

// maxGroupBytes stops a group commit from growing without limit.
const maxGroupBytes = 4 << 20

// maxTornBytes is the most that a crash can leave half-written at the end of
// the newest segment. Only the group being flushed can be torn, and a group is
// at most maxGroupBytes plus the request that crossed that line, which Append
// limits to maxGroupBytes. Recovery drops a damaged tail up to this size; more
// than that is damage in the middle of confirmed data, which it must not hide.
const maxTornBytes = 2 * maxGroupBytes

// idLen is the length of a hex-encoded log ID.
const idLen = 32

// Options configures a Log. Zero values take the defaults noted below.
type Options struct {
	Dir                string        // required; created if missing
	SegmentBytes       int64         // size at which a new segment starts; default 16 MiB
	MaxBytes           int64         // disk limit; default 1 GiB, at least 2*SegmentBytes
	CheckpointInterval time.Duration // how often to save acknowledgements; default 1 s
	Logger             *slog.Logger  // default slog.Default()

	wrap func(*os.File) file // test hook for injecting disk errors
}

// setDefaults fills in unset options and rejects invalid ones.
func (o *Options) setDefaults() error {
	if o.Dir == "" {
		return errors.New("wal: Dir is required")
	}
	if o.SegmentBytes == 0 {
		o.SegmentBytes = 16 << 20
	}
	if o.MaxBytes == 0 {
		o.MaxBytes = 1 << 30
	}
	if o.CheckpointInterval == 0 {
		o.CheckpointInterval = time.Second
	}
	if o.Logger == nil {
		o.Logger = slog.Default()
	}
	if o.wrap == nil {
		o.wrap = func(f *os.File) file { return f }
	}
	// Record positions are 32-bit, and a segment can overshoot by one group.
	if o.SegmentBytes < 0 || o.SegmentBytes > 1<<30 {
		return errors.New("wal: SegmentBytes must be between 1 byte and 1 GiB")
	}
	// The active segment is never deleted, so a smaller limit could leave the
	// log full even after everything was acknowledged.
	if o.MaxBytes < 2*o.SegmentBytes {
		return errors.New("wal: MaxBytes must be at least twice SegmentBytes")
	}
	if o.CheckpointInterval < 0 {
		return errors.New("wal: CheckpointInterval must be positive")
	}
	return nil
}

// Stats is a snapshot of the log's state.
type Stats struct {
	Pending  int   // records not yet acknowledged
	Bytes    int64 // disk space used by segments
	Segments int
	// CheckpointFailures counts failed saves of the acknowledgements. The log
	// keeps working, but a crash now redelivers every message acknowledged
	// since the last save that worked.
	CheckpointFailures uint64
	// RecoveredDroppedBytes is how much damaged data was cut from the end of
	// the newest segment when the log was opened. Anything above zero means a
	// crash interrupted a write. It does not change while the log runs.
	RecoveredDroppedBytes int64
}

type appendRequest struct {
	payloads [][]byte
	bytes    int64
	first    uint64
	err      error
	done     chan struct{}
}

// Log is a durable message log. It is safe for concurrent use.
type Log struct {
	opts Options
	log  *slog.Logger
	id   string
	lock *flock.Flock // held to stop a second process from opening Dir

	mu       sync.RWMutex // guards segments, their contents, bytes and closed
	segments []*segment   // ordered by base; the last one is active
	bytes    int64
	closed   bool

	requests chan *appendRequest // unbuffered, so no request is ever orphaned
	closing  chan struct{}
	failed   chan struct{}
	failErr  error // set before failed is closed
	wg       sync.WaitGroup
	closeErr error
	close1   sync.Once

	ckptMu sync.Mutex
	dirty  atomic.Bool // acknowledgements changed since the last checkpoint

	ckptFailures atomic.Uint64 // failed checkpoint saves
	droppedBytes int64         // cut from the newest segment by recovery; set before Open returns
}

// Open opens the log in opts.Dir, recovering it if needed.
//
// An incomplete or damaged tail in the newest segment is what a crash during a
// write leaves behind, so it is dropped. Damage anywhere else returns ErrCorrupt.
func Open(opts Options) (_ *Log, err error) {
	if err := opts.setDefaults(); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(opts.Dir, 0o750); err != nil {
		return nil, fmt.Errorf("wal: create directory: %w", err)
	}
	l := &Log{
		opts:     opts,
		log:      opts.Logger,
		requests: make(chan *appendRequest),
		closing:  make(chan struct{}),
		failed:   make(chan struct{}),
	}
	defer func() {
		if err != nil {
			_ = l.releaseFiles()
		}
	}()
	if err := l.lockDir(); err != nil {
		return nil, err
	}
	if err := l.recover(); err != nil {
		return nil, err
	}
	l.wg.Go(l.writeLoop)
	l.wg.Go(l.checkpointLoop)
	return l, nil
}

// lockDir takes an exclusive lock on the directory, so that two processes cannot
// write to the same log. The operating system releases it if the process dies.
func (l *Log) lockDir() error {
	l.lock = flock.New(filepath.Join(l.opts.Dir, "lock"))
	locked, err := l.lock.TryLock()
	if err != nil {
		return fmt.Errorf("wal: lock %s: %w", l.opts.Dir, err)
	}
	if !locked {
		return fmt.Errorf("wal: %s is in use by another process", l.opts.Dir)
	}
	return nil
}

// recover rebuilds the in-memory state from disk: log ID, segments, then
// acknowledgements. For an empty directory it creates a new log.
func (l *Log) recover() error {
	entries, err := os.ReadDir(l.opts.Dir)
	if err != nil {
		return fmt.Errorf("wal: list segments: %w", err)
	}
	var bases []uint64
	for _, e := range entries {
		if base, ok := parseSegmentName(e.Name()); ok {
			bases = append(bases, base)
		} else if isTempFile(e.Name()) {
			// Left by a crash during an atomic write. Harmless, but they add up.
			if err := os.Remove(filepath.Join(l.opts.Dir, e.Name())); err != nil {
				return fmt.Errorf("wal: remove leftover file: %w", err)
			}
		}
	}
	slices.Sort(bases)

	if err := l.loadID(len(bases) == 0); err != nil {
		return err
	}
	if len(bases) == 0 {
		return l.addSegment(0)
	}
	var next uint64
	for i, base := range bases {
		// Gaps are normal because acknowledged segments are deleted.
		if base < next {
			return fmt.Errorf("%w: segment %d overlaps the one before it", ErrCorrupt, base)
		}
		s, err := l.loadSegment(base, i == len(bases)-1)
		if err != nil {
			return err
		}
		next = s.end()
	}
	l.restoreAcks()
	l.mu.Lock()
	gone := l.unlinkAckedLocked()
	l.mu.Unlock()
	l.deleteFiles(gone)
	// Save now so that the checkpoint never describes records dropped above.
	l.dirty.Store(true)
	if err := l.checkpoint(); err != nil {
		return fmt.Errorf("wal: write checkpoint: %w", err)
	}
	return nil
}

// loadID reads the log ID. A log with no segments always gets a new ID, because
// its offsets restart at 0 and acknowledgements for an earlier log must not match.
func (l *Log) loadID(empty bool) error {
	path := filepath.Join(l.opts.Dir, metaName)
	if !empty {
		b, err := os.ReadFile(path)
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("wal: read log ID: %w", err)
		}
		id := strings.TrimSpace(string(b))
		if _, err := hex.DecodeString(id); err == nil && len(id) == idLen {
			l.id = id
			return nil
		}
		l.log.Warn("log ID is missing or damaged; creating a new one")
	}
	raw := make([]byte, idLen/2)
	if _, err := rand.Read(raw); err != nil {
		return fmt.Errorf("wal: create log ID: %w", err)
	}
	l.id = hex.EncodeToString(raw)
	if err := writeFileAtomic(path, []byte(l.id+"\n")); err != nil {
		return fmt.Errorf("wal: save log ID: %w", err)
	}
	return nil
}

// loadSegment opens and checks an existing segment. It drops a damaged tail only
// if this is the newest segment; in any other, damage is an error.
func (l *Log) loadSegment(base uint64, newest bool) (*segment, error) {
	path := segmentPath(l.opts.Dir, base)
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return nil, fmt.Errorf("wal: open segment: %w", err)
	}
	s := &segment{base: base, path: path, f: l.opts.wrap(f)}
	l.segments = append(l.segments, s) // from here releaseFiles closes it
	info, err := f.Stat()
	if err != nil {
		return nil, fmt.Errorf("wal: stat segment: %w", err)
	}
	err = s.scan(info.Size())
	if errors.Is(err, errBadRecord) {
		if !newest {
			return nil, fmt.Errorf("%w: %s at byte %d", ErrCorrupt, path, s.size)
		}
		if dropped := info.Size() - s.size; dropped > maxTornBytes {
			// A crash cannot tear this much, so this is damage in the middle
			// of the segment. Dropping it would silently lose confirmed
			// messages, the same reason an older segment refuses to open.
			return nil, fmt.Errorf("%w: %s at byte %d, %d bytes after it would be dropped (a crash tears at most %d)",
				ErrCorrupt, path, s.size, dropped, maxTornBytes)
		}
		l.droppedBytes += info.Size() - s.size
		l.log.Warn("dropping incomplete data at the end of the log",
			"segment", path, "position", s.size, "dropped_bytes", info.Size()-s.size)
		err = errors.Join(s.f.Truncate(s.size), s.f.Sync())
	}
	if err != nil {
		return nil, fmt.Errorf("wal: recover segment: %w", err)
	}
	l.bytes += s.size
	return s, nil
}

// addSegment creates an empty segment and makes it the active one.
func (l *Log) addSegment(base uint64) error {
	path := segmentPath(l.opts.Dir, base)
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0o600)
	if err != nil {
		return fmt.Errorf("wal: create segment: %w", err)
	}
	if err := syncDir(l.opts.Dir); err != nil {
		return errors.Join(fmt.Errorf("wal: sync directory: %w", err), f.Close(), os.Remove(path))
	}
	l.mu.Lock()
	l.segments = append(l.segments, &segment{base: base, path: path, f: l.opts.wrap(f)})
	gone := l.unlinkAckedLocked()
	l.mu.Unlock()
	l.deleteFiles(gone)
	return nil
}

// ID identifies this log. It changes if the log is ever recreated empty.
func (l *Log) ID() string { return l.id }

// Failed is closed when a disk error makes the log unsafe to write to.
func (l *Log) Failed() <-chan struct{} { return l.failed }

// Append durably stores payloads at consecutive offsets and returns the first.
//
// ctx applies only until the write starts. An error other than ErrFull or
// ErrTooLarge does not prove the records were not stored, so retries may
// create duplicates.
func (l *Log) Append(ctx context.Context, payloads [][]byte) (uint64, error) {
	if len(payloads) == 0 {
		return 0, errors.New("wal: empty batch")
	}
	r := &appendRequest{payloads: payloads, done: make(chan struct{})}
	for _, p := range payloads {
		r.bytes += headerSize + int64(len(p))
	}
	if r.bytes > min(l.opts.SegmentBytes, maxGroupBytes) {
		return 0, ErrTooLarge
	}
	// Check first: select picks at random when several cases are ready.
	if err := l.stopped(); err != nil {
		return 0, err
	}
	select {
	case l.requests <- r:
		<-r.done
		return r.first, r.err
	case <-l.closing:
		return 0, ErrClosed
	case <-l.failed:
		return 0, l.stopped()
	case <-ctx.Done():
		return 0, ctx.Err()
	}
}

// stopped returns why the log no longer accepts appends, or nil if it does.
func (l *Log) stopped() error {
	select {
	case <-l.failed:
		return fmt.Errorf("%w: %w", ErrFailed, l.failErr)
	case <-l.closing:
		return ErrClosed
	default:
		return nil
	}
}

// writeLoop handles all appends in one goroutine until the log closes or fails.
// A single writer keeps offsets consecutive and makes shared flushes simple.
func (l *Log) writeLoop() {
	var buf []byte
	for l.stopped() == nil {
		select {
		case r := <-l.requests:
			buf = l.commit(l.gather(r), buf[:0])
		case <-l.closing:
		}
	}
}

// gather adds every append that is already waiting, so they share one flush.
func (l *Log) gather(first *appendRequest) []*appendRequest {
	group, size := []*appendRequest{first}, first.bytes
	for size < maxGroupBytes {
		select {
		case r := <-l.requests:
			group = append(group, r)
			size += r.bytes
		default:
			return group
		}
	}
	return group
}

// commit writes and flushes a group, then replies to every request in it. It
// returns buf for reuse. Only the write loop calls it, and nothing else changes
// the active segment's size or index, so it reads those without the lock.
func (l *Log) commit(group []*appendRequest, buf []byte) []byte {
	defer func() {
		for _, r := range group {
			close(r.done)
		}
	}()
	rejectAll := func(err error) {
		for _, r := range group {
			r.err = err
		}
	}

	active := l.active()
	if active.size >= l.opts.SegmentBytes {
		if err := l.addSegment(active.end()); err != nil {
			rejectAll(err)
			return buf
		}
		active = l.active()
	}

	l.mu.RLock()
	free := l.opts.MaxBytes - l.bytes
	l.mu.RUnlock()
	next := active.end()
	var sizes []int64
	for _, r := range group {
		if r.bytes > free {
			r.err = ErrFull
			continue
		}
		free -= r.bytes
		r.first = next
		for _, p := range r.payloads {
			buf = appendRecord(buf, next, p)
			sizes = append(sizes, headerSize+int64(len(p)))
			next++
		}
	}
	if len(sizes) == 0 {
		return buf
	}

	if _, err := active.f.WriteAt(buf, active.size); err != nil {
		rejectAll(fmt.Errorf("wal: write: %w", err))
		// Remove the partial write. Flush too, or it could reappear after a
		// power failure in a segment that recovery expects to be intact.
		if undo := errors.Join(active.f.Truncate(active.size), active.f.Sync()); undo != nil {
			l.fail(errors.Join(err, undo))
		}
		return buf
	}
	if err := active.f.Sync(); err != nil {
		// Never retry: the kernel may have dropped the data and would then
		// report the next flush as successful.
		l.fail(err)
		rejectAll(l.stopped())
		return buf
	}

	l.mu.Lock()
	for _, n := range sizes {
		active.add(n)
		l.bytes += n
	}
	l.mu.Unlock()
	return buf
}

// active returns the newest segment, the only one that is written to.
func (l *Log) active() *segment {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.segments[len(l.segments)-1]
}

// fail records an unrecoverable disk error and stops all further appends.
func (l *Log) fail(err error) {
	l.log.Error("log failed; reopen it to recover", "error", err)
	l.failErr = err
	close(l.failed) // only the write loop calls fail, and it then stops
}

// findLocked returns the segment holding offset and the record's index in it.
func (l *Log) findLocked(offset uint64) (*segment, int, bool) {
	i := sort.Search(len(l.segments), func(i int) bool { return l.segments[i].end() > offset })
	if i == len(l.segments) || offset < l.segments[i].base {
		return nil, 0, false
	}
	return l.segments[i], int(offset - l.segments[i].base), true
}

// Read returns the payload stored at offset.
//
// The disk read happens outside the log's lock: a slow read must not hold up
// appends, which need the lock to publish a flushed group, nor acknowledgements.
// The segment may be deleted or the log closed in the meantime, so a failed
// read is checked again afterwards to tell those apart from a disk error.
func (l *Log) Read(offset uint64) ([]byte, error) {
	l.mu.RLock()
	if l.closed {
		l.mu.RUnlock()
		return nil, ErrClosed
	}
	s, i, ok := l.findLocked(offset)
	if !ok {
		l.mu.RUnlock()
		return nil, ErrNotFound
	}
	loc := s.locate(i)
	l.mu.RUnlock()

	payload, err := loc.read()
	if err == nil || errors.Is(err, ErrCorrupt) {
		return payload, err
	}
	l.mu.RLock()
	defer l.mu.RUnlock()
	switch {
	case l.closed:
		return nil, ErrClosed
	case !slices.Contains(l.segments, s):
		return nil, ErrNotFound // acknowledged, so its segment was deleted
	}
	return nil, err
}

// Size returns the payload size at offset without reading it from disk. It
// reports false if the record is acknowledged or not stored.
func (l *Log) Size(offset uint64) (int, bool) {
	l.mu.RLock()
	defer l.mu.RUnlock()
	s, i, ok := l.findLocked(offset)
	if !ok || s.isAcked(i) {
		return 0, false
	}
	return int(s.recordSize(i) - headerSize), true
}

// NextPending returns the first unacknowledged offset at or after from.
func (l *Log) NextPending(from uint64) (uint64, bool) {
	l.mu.RLock()
	defer l.mu.RUnlock()
	first := sort.Search(len(l.segments), func(i int) bool { return l.segments[i].end() > from })
	for _, s := range l.segments[first:] {
		start := 0
		if from > s.base {
			start = int(from - s.base)
		}
		if i, ok := s.nextPending(start); ok {
			return s.base + uint64(i), true
		}
	}
	return 0, false
}

// Ack marks offsets as done and returns how many were pending. Unknown and
// already acknowledged offsets are ignored.
func (l *Log) Ack(offsets []uint64) int {
	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		return 0
	}
	n := 0
	for _, o := range offsets {
		if s, i, ok := l.findLocked(o); ok && s.ack(i) {
			n++
		}
	}
	var gone []*segment
	if n > 0 {
		l.dirty.Store(true)
		gone = l.unlinkAckedLocked()
	}
	l.mu.Unlock()
	l.deleteFiles(gone)
	return n
}

// unlinkAckedLocked takes the full segments that have no pending records out of
// the list and returns them; the caller deletes their files after releasing the
// lock, with deleteFiles. The active segment always stays, because its name
// preserves the next offset.
func (l *Log) unlinkAckedLocked() (gone []*segment) {
	active := l.segments[len(l.segments)-1]
	l.segments = slices.DeleteFunc(l.segments, func(s *segment) bool {
		if s == active || !s.fullyAcked() {
			return false
		}
		l.bytes -= s.size
		gone = append(gone, s)
		return true
	})
	return gone
}

// deleteFiles closes and removes segments that unlinkAckedLocked took out of
// the list. It runs without the lock, because deleting a file can be slow on a
// busy disk, and everything that reads or appends waits for that lock. Nothing
// can reach these segments any more, since they are no longer in the list. A
// failure is harmless: the next start finds the file and tries again.
func (l *Log) deleteFiles(gone []*segment) {
	for _, s := range gone {
		if err := errors.Join(s.f.Close(), os.Remove(s.path)); err != nil {
			l.log.Warn("could not delete segment", "segment", s.path, "error", err)
		}
	}
}

// Stats returns current totals.
func (l *Log) Stats() Stats {
	l.mu.RLock()
	defer l.mu.RUnlock()
	st := Stats{Bytes: l.bytes, Segments: len(l.segments), CheckpointFailures: l.ckptFailures.Load(), RecoveredDroppedBytes: l.droppedBytes}
	for _, s := range l.segments {
		st.Pending += s.pending()
	}
	return st
}

// checkpointLoop saves acknowledgements at a fixed interval until the log closes.
func (l *Log) checkpointLoop() {
	t := time.NewTicker(l.opts.CheckpointInterval)
	defer t.Stop()
	for {
		select {
		case <-t.C:
			if err := l.checkpoint(); err != nil {
				l.log.Warn("could not save acknowledgements", "error", err)
			}
		case <-l.closing:
			return
		}
	}
}

// Close finishes the write in progress, saves acknowledgements and releases
// all files. It is safe to call more than once.
func (l *Log) Close() error {
	l.close1.Do(func() {
		close(l.closing)
		l.wg.Wait()
		l.closeErr = errors.Join(l.checkpoint(), l.releaseFiles())
	})
	return l.closeErr
}

// releaseFiles closes every segment and releases the directory lock. It does not
// save acknowledgements; Close does that first.
func (l *Log) releaseFiles() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.closed = true
	var errs []error
	for _, s := range l.segments {
		errs = append(errs, s.f.Close())
	}
	if l.lock != nil {
		errs = append(errs, l.lock.Unlock()) // also closes the file
	}
	return errors.Join(errs...)
}

// checkpointPath returns the location of the checkpoint file.
func (l *Log) checkpointPath() string { return filepath.Join(l.opts.Dir, checkpointName) }
