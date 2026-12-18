package wal

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math/bits"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/google/renameio/v2"
)

// A record on disk is: payload length (4) | CRC-32C (4) | offset (8) | payload.
// The checksum covers every other byte of the record. Integers are little-endian.
const headerSize = 16

const (
	segmentSuffix  = ".seg"
	checkpointName = "acks.ckpt" // which records are acknowledged
	metaName       = "meta"      // the log ID
)

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// errBadRecord marks bytes that are not a complete, intact record.
var errBadRecord = errors.New("bad record")

// file is the part of *os.File a segment needs. Tests substitute failing files.
type file interface {
	io.ReaderAt
	io.WriterAt
	Sync() error
	Truncate(size int64) error
	Close() error
}

// segment is one log file plus the in-memory index of its durable records.
// The owning Log guards all fields.
type segment struct {
	base      uint64   // offset of the first record
	path      string   // location on disk
	f         file     // open for the life of the segment
	size      int64    // bytes holding durable records
	positions []uint32 // file position of each record
	acked     []uint64 // bitmap with one bit per record
	ackedN    int      // number of bits set in acked
}

// segmentPath returns the file path of the segment whose first offset is base.
// The number is zero-padded so that names sort in offset order.
func segmentPath(dir string, base uint64) string {
	return filepath.Join(dir, fmt.Sprintf("%020d%s", base, segmentSuffix))
}

// parseSegmentName extracts the first offset from a segment file name. It
// reports false for any other file.
func parseSegmentName(name string) (base uint64, ok bool) {
	digits, found := strings.CutSuffix(name, segmentSuffix)
	if !found || len(digits) != 20 {
		return 0, false
	}
	base, err := strconv.ParseUint(digits, 10, 64)
	return base, err == nil
}

// appendRecord encodes one record, adds it to the end of dst and returns the
// extended slice.
func appendRecord(dst []byte, offset uint64, payload []byte) []byte {
	var h [headerSize]byte
	binary.LittleEndian.PutUint32(h[0:], uint32(len(payload)))
	binary.LittleEndian.PutUint64(h[8:], offset)
	binary.LittleEndian.PutUint32(h[4:], checksum(h[:], payload))
	dst = append(dst, h[:]...)
	return append(dst, payload...)
}

// checksum computes the CRC-32C of a record, skipping the four header bytes
// that hold the checksum itself.
func checksum(header, payload []byte) uint32 {
	c := crc32.Update(0, castagnoli, header[0:4])
	c = crc32.Update(c, castagnoli, header[8:headerSize])
	return crc32.Update(c, castagnoli, payload)
}

// verify checks that header and payload form the record stored at offset.
func verify(header, payload []byte, offset uint64) error {
	if binary.LittleEndian.Uint64(header[8:]) != offset ||
		binary.LittleEndian.Uint32(header[4:]) != checksum(header, payload) {
		return errBadRecord
	}
	return nil
}

// count returns how many records the segment holds.
func (s *segment) count() int { return len(s.positions) }

// end returns the offset just after the last record.
func (s *segment) end() uint64 { return s.base + uint64(len(s.positions)) }

// pending returns how many records are not yet acknowledged.
func (s *segment) pending() int { return s.count() - s.ackedN }

// fullyAcked reports whether no records are pending. It is true for an empty
// segment.
func (s *segment) fullyAcked() bool { return s.ackedN == s.count() }

// add indexes a durable record of n bytes that directly follows the last one.
func (s *segment) add(n int64) {
	if s.count()%64 == 0 {
		s.acked = append(s.acked, 0)
	}
	s.positions = append(s.positions, uint32(s.size))
	s.size += n
}

// ack marks record i as done and reports whether it was pending.
func (s *segment) ack(i int) bool {
	word, bit := i/64, uint64(1)<<(i%64)
	if s.acked[word]&bit != 0 {
		return false
	}
	s.acked[word] |= bit
	s.ackedN++
	return true
}

// isAcked reports whether record i has been acknowledged.
func (s *segment) isAcked(i int) bool {
	return s.acked[i/64]&(1<<(i%64)) != 0
}

// nextPending returns the first unacknowledged record at or after i.
func (s *segment) nextPending(i int) (int, bool) {
	for i < s.count() {
		free := ^s.acked[i/64] >> (i % 64)
		if free != 0 {
			i += bits.TrailingZeros64(free)
			return i, i < s.count()
		}
		i = (i/64 + 1) * 64
	}
	return 0, false
}

// recordSize returns the on-disk size of record i.
func (s *segment) recordSize(i int) int64 {
	if i+1 < s.count() {
		return int64(s.positions[i+1]) - int64(s.positions[i])
	}
	return s.size - int64(s.positions[i])
}

// location is where one record is on disk. Taking it needs the Log's lock, but
// reading from it does not: it holds its own copy of everything it needs, and
// the bytes it points to never change while the segment is in the log.
type location struct {
	f      file
	path   string
	offset uint64
	pos    int64
	size   int64
}

// locate returns where record i is.
func (s *segment) locate(i int) location {
	return location{f: s.f, path: s.path, offset: s.base + uint64(i), pos: int64(s.positions[i]), size: s.recordSize(i)}
}

// read returns the payload of the record after checking it.
func (loc location) read() ([]byte, error) {
	buf := make([]byte, loc.size)
	if _, err := loc.f.ReadAt(buf, loc.pos); err != nil {
		return nil, fmt.Errorf("read %s: %w", loc.path, err)
	}
	if err := verify(buf[:headerSize], buf[headerSize:], loc.offset); err != nil {
		return nil, fmt.Errorf("%w: %s offset %d", ErrCorrupt, loc.path, loc.offset)
	}
	return buf[headerSize:], nil
}

// scan rebuilds the index from disk. It returns errBadRecord if it stops
// before fileSize, leaving s.size at the end of the last intact record. Any
// other error is an I/O failure, which says nothing about the data itself.
func (s *segment) scan(fileSize int64) error {
	r := bufio.NewReaderSize(io.NewSectionReader(s.f, 0, fileSize), 1<<20)
	header := make([]byte, headerSize)
	var payload []byte
	for s.size < fileSize {
		remaining := fileSize - s.size
		if remaining < headerSize {
			return errBadRecord
		}
		if _, err := io.ReadFull(r, header); err != nil {
			return fmt.Errorf("scan %s: %w", s.path, err)
		}
		n := int64(binary.LittleEndian.Uint32(header))
		if n > remaining-headerSize {
			return errBadRecord
		}
		if int64(cap(payload)) < n {
			payload = make([]byte, n)
		}
		payload = payload[:n]
		if _, err := io.ReadFull(r, payload); err != nil {
			return fmt.Errorf("scan %s: %w", s.path, err)
		}
		if err := verify(header, payload, s.end()); err != nil {
			return err
		}
		s.add(headerSize + n)
	}
	return nil
}

// syncDir makes file creations and renames in dir durable.
func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	return errors.Join(d.Sync(), d.Close())
}

// writeFileAtomic replaces path so that a crash leaves the old or new content.
func writeFileAtomic(path string, data []byte) error {
	dir := filepath.Dir(path)
	// Keep the temporary file in dir. By default renameio tests whether the
	// system's temporary directory is usable, which costs extra files per call.
	if err := renameio.WriteFile(path, data, 0o600, renameio.WithTempDir(dir)); err != nil {
		return err
	}
	return syncDir(dir) // renameio flushes the file but not the rename
}

// isTempFile reports whether name is a temporary file of writeFileAtomic.
// renameio names them "." + target name + random digits.
func isTempFile(name string) bool {
	return strings.HasPrefix(name, "."+checkpointName) || strings.HasPrefix(name, "."+metaName)
}
