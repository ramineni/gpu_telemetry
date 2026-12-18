package wal

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"os"
)

// A checkpoint is: magic | log ID | segments | CRC-32C of everything before it.
// Each segment is: base (8) | record count (4) | acknowledgement bitmap.
var checkpointMagic = []byte("MQACKS01")

var errBadCheckpoint = errors.New("checkpoint is damaged or belongs to another log")

// segmentAcks is the acknowledgement state of one segment.
type segmentAcks struct {
	base  uint64
	count int
	acked []uint64
}

// encodeCheckpoint converts the acknowledgement state of all segments to the
// file format above. The checksum at the end lets decodeCheckpoint detect damage.
func encodeCheckpoint(id string, segs []segmentAcks) []byte {
	b := append([]byte(nil), checkpointMagic...)
	b = append(b, id...)
	for _, s := range segs {
		b = binary.LittleEndian.AppendUint64(b, s.base)
		b = binary.LittleEndian.AppendUint32(b, uint32(s.count))
		for _, w := range s.acked {
			b = binary.LittleEndian.AppendUint64(b, w)
		}
	}
	return binary.LittleEndian.AppendUint32(b, crc32.Checksum(b, castagnoli))
}

// decodeCheckpoint is the reverse of encodeCheckpoint. It returns
// errBadCheckpoint if b is damaged or was saved by a log with a different ID.
func decodeCheckpoint(b []byte, id string) ([]segmentAcks, error) {
	prefix := append(append([]byte(nil), checkpointMagic...), id...)
	if len(b) < len(prefix)+4 || !bytes.HasPrefix(b, prefix) {
		return nil, errBadCheckpoint
	}
	body, sum := b[:len(b)-4], binary.LittleEndian.Uint32(b[len(b)-4:])
	if crc32.Checksum(body, castagnoli) != sum {
		return nil, errBadCheckpoint
	}
	var segs []segmentAcks
	for body = body[len(prefix):]; len(body) > 0; {
		if len(body) < 12 {
			return nil, errBadCheckpoint
		}
		s := segmentAcks{
			base:  binary.LittleEndian.Uint64(body),
			count: int(binary.LittleEndian.Uint32(body[8:])),
		}
		body = body[12:]
		words := (s.count + 63) / 64
		if len(body) < words*8 {
			return nil, errBadCheckpoint
		}
		s.acked = make([]uint64, words)
		for i := range s.acked {
			s.acked[i] = binary.LittleEndian.Uint64(body[i*8:])
		}
		body = body[words*8:]
		segs = append(segs, s)
	}
	return segs, nil
}

// checkpoint saves the acknowledgement state if it changed since the last save.
func (l *Log) checkpoint() error {
	l.ckptMu.Lock()
	defer l.ckptMu.Unlock()
	if !l.dirty.Swap(false) {
		return nil
	}
	l.mu.RLock()
	segs := make([]segmentAcks, len(l.segments))
	for i, s := range l.segments {
		segs[i] = segmentAcks{s.base, s.count(), append([]uint64(nil), s.acked...)}
	}
	l.mu.RUnlock()

	if err := writeFileAtomic(l.checkpointPath(), encodeCheckpoint(l.id, segs)); err != nil {
		l.dirty.Store(true) // try again next time
		l.ckptFailures.Add(1)
		return err
	}
	return nil
}

// restoreAcks applies the saved checkpoint. If there is no usable checkpoint,
// every record stays pending, which costs redelivery but never loses data.
func (l *Log) restoreAcks() {
	b, err := os.ReadFile(l.checkpointPath())
	if errors.Is(err, os.ErrNotExist) {
		return
	}
	var saved []segmentAcks
	if err == nil {
		saved, err = decodeCheckpoint(b, l.id)
	}
	if err != nil {
		l.log.Warn("ignoring acknowledgement checkpoint; messages will be redelivered", "error", err)
		return
	}
	byBase := make(map[uint64]segmentAcks, len(saved))
	for _, s := range saved {
		byBase[s.base] = s
	}
	for _, s := range l.segments {
		a := byBase[s.base]
		for i := range min(a.count, s.count()) {
			if a.acked[i/64]&(1<<(i%64)) != 0 {
				s.ack(i)
			}
		}
	}
}
