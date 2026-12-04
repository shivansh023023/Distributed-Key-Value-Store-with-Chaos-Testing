package storage

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"

	"github.com/shivansh023023/Distributed-Key-Value-Store-with-Chaos-Testing/pkg/raft"
)

// WAL format (docs/ARCHITECTURE.md §4.3), little-endian.
//
// Segment file "<seq>-<firstIndex>.wal" (both 16 hex digits). Replay order
// is by seq, the creation order. Ordering by first index would be wrong:
// logical truncation can make a newer segment start at a lower index than an
// older one.
//
//	header: magic "KVWL" (4) | version u32 (4) | firstIndex u64 (8)
//	frame:  len u32 | crc u32 | payload (len bytes)
//	payload: recType u8 | index u64 | term u64 | entryType u8 | data
//	crc = crc32c(len bytes ‖ payload)
const (
	walDirName      = "wal"
	segMagic        = "KVWL"
	segVersion      = 1
	segHeaderSize   = 16
	frameHeaderSize = 8
	payloadFixed    = 1 + 8 + 8 + 1
	recEntry        = 1

	// MaxRecordSize caps one frame's payload. A length field above it is
	// corrupt by definition, so a damaged length never causes a huge read
	// or allocation.
	MaxRecordSize = 64 << 20
)

var (
	errFrameShort   = errors.New("incomplete frame")
	errFrameLen     = errors.New("invalid frame length")
	errFrameCRC     = errors.New("frame checksum mismatch")
	errFramePayload = errors.New("invalid frame payload")
)

type segment struct {
	seq   uint64
	first uint64
	path  string
}

func segmentName(seq, first uint64) string {
	return fmt.Sprintf("%016x-%016x.wal", seq, first)
}

func parseSegmentName(name string) (seq, first uint64, ok bool) {
	base, found := strings.CutSuffix(name, ".wal")
	if !found {
		return 0, 0, false
	}
	a, b, found := strings.Cut(base, "-")
	if !found || len(a) != 16 || len(b) != 16 {
		return 0, 0, false
	}
	seq, err1 := strconv.ParseUint(a, 16, 64)
	first, err2 := strconv.ParseUint(b, 16, 64)
	return seq, first, err1 == nil && err2 == nil
}

// listSegments returns the WAL segments in dir in replay (seq) order.
func listSegments(dir string) ([]segment, error) {
	ents, err := os.ReadDir(dir)
	if err != nil {
		return nil, fmt.Errorf("storage: read WAL dir: %w", err)
	}
	var segs []segment
	for _, e := range ents {
		if !e.Type().IsRegular() {
			continue
		}
		seq, first, ok := parseSegmentName(e.Name())
		if !ok {
			continue
		}
		segs = append(segs, segment{seq: seq, first: first, path: filepath.Join(dir, e.Name())})
	}
	sort.Slice(segs, func(i, j int) bool { return segs[i].seq < segs[j].seq })
	for i := 1; i < len(segs); i++ {
		if segs[i].seq == segs[i-1].seq {
			return nil, fmt.Errorf("%w: duplicate WAL segment sequence %d", ErrCorrupt, segs[i].seq)
		}
	}
	return segs, nil
}

func encodeSegmentHeader(first uint64) []byte {
	b := make([]byte, 0, segHeaderSize)
	b = append(b, segMagic...)
	b = binary.LittleEndian.AppendUint32(b, segVersion)
	return binary.LittleEndian.AppendUint64(b, first)
}

// appendFrame encodes e as one WAL frame onto buf.
func appendFrame(buf []byte, e raft.LogEntry) []byte {
	start := len(buf)
	buf = binary.LittleEndian.AppendUint32(buf, uint32(payloadFixed+len(e.Data)))
	buf = append(buf, 0, 0, 0, 0) // checksum, filled in below
	buf = append(buf, recEntry)
	buf = binary.LittleEndian.AppendUint64(buf, e.Index)
	buf = binary.LittleEndian.AppendUint64(buf, e.Term)
	buf = append(buf, byte(e.Type))
	buf = append(buf, e.Data...)
	sum := crc32.Update(crc32.Checksum(buf[start:start+4], castagnoli), castagnoli, buf[start+frameHeaderSize:])
	binary.LittleEndian.PutUint32(buf[start+4:], sum)
	return buf
}

// decodeFrame parses one frame at the start of b, returning the entry and
// the frame's total size.
func decodeFrame(b []byte) (raft.LogEntry, int, error) {
	if len(b) < frameHeaderSize {
		return raft.LogEntry{}, 0, errFrameShort
	}
	n := binary.LittleEndian.Uint32(b[0:4])
	if n < payloadFixed || n > MaxRecordSize {
		return raft.LogEntry{}, 0, errFrameLen
	}
	size := frameHeaderSize + int(n)
	if len(b) < size {
		return raft.LogEntry{}, 0, errFrameShort
	}
	payload := b[frameHeaderSize:size]
	sum := crc32.Update(crc32.Checksum(b[0:4], castagnoli), castagnoli, payload)
	if sum != binary.LittleEndian.Uint32(b[4:8]) {
		return raft.LogEntry{}, 0, errFrameCRC
	}
	if payload[0] != recEntry || raft.EntryType(payload[17]) > raft.EntryNoop {
		return raft.LogEntry{}, 0, errFramePayload
	}
	e := raft.LogEntry{
		Index: binary.LittleEndian.Uint64(payload[1:9]),
		Term:  binary.LittleEndian.Uint64(payload[9:17]),
		Type:  raft.EntryType(payload[17]),
	}
	if len(payload) > payloadFixed {
		e.Data = bytes.Clone(payload[payloadFixed:])
	}
	return e, size, nil
}

// segmentScan is the result of reading one segment.
type segmentScan struct {
	entries  []raft.LogEntry
	validLen int64 // bytes up to the end of the last good frame
	torn     bool  // a torn tail follows validLen and must be truncated away
}

// scanSegment reads every frame of a segment.
//
// Only a torn tail in the newest segment is repaired. A crash during
// Append can leave the end of that segment incomplete. That Append never
// returned, so nothing was acknowledged and nothing a peer relies on is
// lost. A damaged region counts as torn only if it runs to end of file
// and is either
//
//   - all zero bytes (space allocated but never written), or
//   - an incomplete frame (EOF inside its header or payload) after which
//     no valid frame can be found.
//
// The second test guards against a bit flip in the length field of a
// middle frame. Such a frame also looks like it runs past EOF, but the
// intact frames after it betray it. Every other failure is ErrCorrupt:
// a complete frame with a bad checksum, damage followed by valid data, or
// any damage in an older segment, whose bytes were fsynced long ago. The
// node then refuses to start rather than silently drop history that may
// already be committed.
func scanSegment(seg segment, isLast bool) (segmentScan, error) {
	data, err := os.ReadFile(seg.path)
	if err != nil {
		return segmentScan{}, fmt.Errorf("storage: read segment: %w", err)
	}
	corrupt := func(off int, why string) error {
		return fmt.Errorf("%w: %s at offset %d: %s", ErrCorrupt, filepath.Base(seg.path), off, why)
	}
	if len(data) < segHeaderSize {
		// Segments are created via temp file + rename with the header
		// already fsynced, so a short header is never a torn write.
		return segmentScan{}, corrupt(0, "segment header truncated")
	}
	if string(data[:4]) != segMagic || binary.LittleEndian.Uint32(data[4:8]) != segVersion {
		return segmentScan{}, corrupt(0, "bad segment header")
	}
	if got := binary.LittleEndian.Uint64(data[8:16]); got != seg.first {
		return segmentScan{}, corrupt(8, fmt.Sprintf("header first index %d does not match file name (%d)", got, seg.first))
	}

	var sc segmentScan
	off := segHeaderSize
	for off < len(data) {
		e, n, ferr := decodeFrame(data[off:])
		if ferr == nil {
			sc.entries = append(sc.entries, e)
			off += n
			continue
		}
		if isLast && isTornTail(data[off:], ferr) {
			sc.torn = true
			break
		}
		return segmentScan{}, corrupt(off, ferr.Error())
	}
	sc.validLen = int64(off)
	return sc, nil
}

func isTornTail(tail []byte, ferr error) bool {
	if allZero(tail) {
		return true
	}
	if !errors.Is(ferr, errFrameShort) {
		return false
	}
	for i := 1; i+frameHeaderSize+payloadFixed <= len(tail); i++ {
		if _, _, err := decodeFrame(tail[i:]); err == nil {
			return false // intact data after the damage: not a tail
		}
	}
	return true
}

func allZero(b []byte) bool {
	for _, x := range b {
		if x != 0 {
			return false
		}
	}
	return true
}

// replayRecord applies one WAL record during replay. log holds the entries
// after the snapshot point snapIndex (log[0] has index snapIndex+1).
//
// A record supersedes the entry at its index and every entry after it.
// This is how conflict truncation is stored without rewriting old bytes.
// A record at or below snapIndex is not kept, since the snapshot covers
// it, but its superseding effect still applies: it clears every
// post-snapshot entry that older records had built up. Skipping it
// entirely could bring those stale entries back.
func replayRecord(log []raft.LogEntry, snapIndex uint64, e raft.LogEntry, where string) ([]raft.LogEntry, error) {
	if e.Index <= snapIndex {
		return log[:0], nil
	}
	next := snapIndex + 1 + uint64(len(log))
	if e.Index > next {
		return nil, fmt.Errorf("%w: %s: gap: entry %d, expected <= %d", ErrCorrupt, where, e.Index, next)
	}
	return append(log[:e.Index-snapIndex-1], e), nil
}

// validateLog checks the replayed log: terms never decrease along a Raft
// log, starting from the snapshot's term. The check runs once, at the end
// of replay. Mid-replay, stale entries that a later record will supersede
// may legitimately sit next to entries of different terms.
func validateLog(log []raft.LogEntry, snapTerm uint64) error {
	prev := snapTerm
	for _, e := range log {
		if e.Term < prev {
			return fmt.Errorf("%w: entry %d has term %d after term %d", ErrCorrupt, e.Index, e.Term, prev)
		}
		prev = e.Term
	}
	return nil
}
