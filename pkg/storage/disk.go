package storage

import (
	"fmt"
	"os"
	"path/filepath"
	"sync"

	"github.com/shivansh023023/Distributed-Key-Value-Store-with-Chaos-Testing/pkg/raft"
)

// DefaultSegmentSize is the size at which the WAL rolls over to a new
// segment.
const DefaultSegmentSize = 64 << 20

// Options configures DiskStorage.
type Options struct {
	// SegmentSize is the WAL segment rollover threshold in bytes. A batch
	// is never split across segments, so a segment may exceed it by one
	// batch. Zero means DefaultSegmentSize.
	SegmentSize int64
}

// segInfo tracks one live WAL segment.
type segInfo struct {
	seq      uint64
	path     string
	maxIndex uint64 // highest record index ever written to it (0 if none)
}

// DiskStorage is a crash-safe Storage on the local file system. See
// docs/ARCHITECTURE.md §4 for the format.
//
//	<dir>/hardstate                 atomically replaced HardState
//	<dir>/snapshot                  atomically replaced snapshot + WAL cut-off
//	<dir>/wal/<seq>-<first>.wal     CRC32C-framed, append-only log segments
//
// Every mutating method returns only after its data is fsynced. The log
// after the snapshot, and the snapshot itself, are cached in memory and
// rebuilt on Open, so reads never touch the disk.
//
// After any write or fsync error, the instance refuses all further
// mutations (fail-stop). Retrying an fsync after a failure is unsafe:
// the kernel may already have dropped the dirty pages and would report
// success for data that never reached the disk.
type DiskStorage struct {
	dir     string
	walDir  string
	segSize int64

	mu         sync.Mutex
	hs         raft.HardState
	snap       raft.Snapshot   // zero if none
	walSeq     uint64          // segments with seq < walSeq are void
	log        []raft.LogEntry // entries after the snapshot; log[0].Index == snap.LastIncludedIndex+1
	segs       []segInfo       // live segments in seq order; the last is active
	active     *os.File
	activeSize int64
	failed     error // sticky fatal I/O error
	closed     bool
}

var (
	_ Storage      = (*DiskStorage)(nil)
	_ raft.Storage = (*DiskStorage)(nil)
)

// Open opens (creating if needed) the storage in dir and recovers its
// state: hard state, then snapshot, then the WAL after the snapshot. It
// repairs a torn tail in the newest WAL segment. Any other damage returns
// an error wrapping ErrCorrupt, and the node must not start.
func Open(dir string, opts Options) (*DiskStorage, error) {
	segSize := opts.SegmentSize
	if segSize <= 0 {
		segSize = DefaultSegmentSize
	}
	s := &DiskStorage{dir: dir, walDir: filepath.Join(dir, walDirName), segSize: segSize}
	if err := os.MkdirAll(s.walDir, 0o755); err != nil {
		return nil, fmt.Errorf("storage: create %s: %w", s.walDir, err)
	}
	// Make the directories themselves durable: a directory entry is only
	// persistent once its parent directory is fsynced.
	for _, d := range []string{filepath.Dir(filepath.Clean(dir)), dir} {
		if err := syncDir(d); err != nil {
			return nil, err
		}
	}
	for _, d := range []string{dir, s.walDir} {
		if err := removeTempFiles(d); err != nil {
			return nil, err
		}
	}

	hs, hsExists, err := loadHardState(dir)
	if err != nil {
		return nil, err
	}
	s.hs = hs
	rec, snapExists, err := loadSnapshotFile(dir)
	if err != nil {
		return nil, err
	}
	s.snap, s.walSeq = rec.snap, rec.walSeq

	all, err := listSegments(s.walDir)
	if err != nil {
		return nil, err
	}
	// Finish any compaction a crash interrupted: segments before the
	// snapshot's cut-off are void.
	var segs []segment
	removed := false
	for _, seg := range all {
		if seg.seq < s.walSeq {
			if err := os.Remove(seg.path); err != nil {
				return nil, fmt.Errorf("storage: remove void segment: %w", err)
			}
			removed = true
			continue
		}
		segs = append(segs, seg)
	}
	if removed {
		if err := syncDir(s.walDir); err != nil {
			return nil, err
		}
	}

	var last segmentScan
	for i, seg := range segs {
		isLast := i == len(segs)-1
		sc, err := scanSegment(seg, isLast)
		if err != nil {
			return nil, err
		}
		info := segInfo{seq: seg.seq, path: seg.path}
		for _, e := range sc.entries {
			info.maxIndex = max(info.maxIndex, e.Index)
			if s.log, err = replayRecord(s.log, s.snap.LastIncludedIndex, e, filepath.Base(seg.path)); err != nil {
				return nil, err
			}
		}
		s.segs = append(s.segs, info)
		if isLast {
			last = sc
		}
	}
	if err := validateLog(s.log, s.snap.LastIncludedTerm); err != nil {
		return nil, err
	}
	if !hsExists && (len(s.log) > 0 || snapExists) {
		// Raft persists its term before it ever appends an entry or
		// installs a snapshot, so either one without a hard state means
		// the hardstate file was lost.
		return nil, fmt.Errorf("%w: log or snapshot present but %s is missing", ErrCorrupt, hardStateFile)
	}

	if len(segs) == 0 {
		if err := s.createSegment(max(s.walSeq, 1), s.nextIndexLocked()); err != nil {
			return nil, err
		}
		return s, nil
	}
	tail := segs[len(segs)-1]
	f, err := os.OpenFile(tail.path, os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		return nil, fmt.Errorf("storage: open active segment: %w", err)
	}
	if last.torn {
		// Cut the torn bytes off so the next append starts on a frame
		// boundary, and make the repair itself durable.
		if err := f.Truncate(last.validLen); err != nil {
			_ = f.Close()
			return nil, fmt.Errorf("storage: truncate torn tail: %w", err)
		}
		if err := f.Sync(); err != nil {
			_ = f.Close()
			return nil, fmt.Errorf("storage: fsync after truncating torn tail: %w", err)
		}
	}
	s.active, s.activeSize = f, last.validLen
	return s, nil
}

func (s *DiskStorage) firstIndexLocked() uint64 { return s.snap.LastIncludedIndex + 1 }
func (s *DiskStorage) nextIndexLocked() uint64  { return s.firstIndexLocked() + uint64(len(s.log)) }
func (s *DiskStorage) lastIndexLocked() uint64  { return s.nextIndexLocked() - 1 }

// createSegment creates and activates a new segment, crash-safely: the
// header goes to a temp file, is fsynced, and is renamed into place, and
// then the directory is fsynced. A segment file therefore always has a
// complete header.
func (s *DiskStorage) createSegment(seq, first uint64) error {
	name := segmentName(seq, first)
	if err := writeFileAtomic(s.walDir, name, encodeSegmentHeader(first)); err != nil {
		return err
	}
	f, err := os.OpenFile(filepath.Join(s.walDir, name), os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		return fmt.Errorf("storage: open new segment: %w", err)
	}
	if s.active != nil {
		_ = s.active.Close() // fully synced by the Append that filled it
	}
	s.active, s.activeSize = f, segHeaderSize
	s.segs = append(s.segs, segInfo{seq: seq, path: filepath.Join(s.walDir, name)})
	return nil
}

func (s *DiskStorage) usableLocked() error {
	if s.closed {
		return ErrClosed
	}
	return s.failed
}

func (s *DiskStorage) failLocked(err error) error {
	s.failed = fmt.Errorf("storage: fatal I/O error; refusing further writes: %w", err)
	return s.failed
}

// LoadHardState implements Storage.
func (s *DiskStorage) LoadHardState() (raft.HardState, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return raft.HardState{}, ErrClosed
	}
	return s.hs, nil
}

// SaveHardState implements Storage. It is atomic and durable on return.
func (s *DiskStorage) SaveHardState(hs raft.HardState) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.usableLocked(); err != nil {
		return err
	}
	if err := saveHardState(s.dir, hs); err != nil {
		return s.failLocked(err)
	}
	s.hs = hs
	return nil
}

// FirstIndex implements Storage.
func (s *DiskStorage) FirstIndex() (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return 0, ErrClosed
	}
	return s.firstIndexLocked(), nil
}

// LastIndex implements Storage.
func (s *DiskStorage) LastIndex() (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return 0, ErrClosed
	}
	return s.lastIndexLocked(), nil
}

// Term implements Storage.
func (s *DiskStorage) Term(i uint64) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return 0, ErrClosed
	}
	switch first, last := s.firstIndexLocked(), s.lastIndexLocked(); {
	case i == first-1:
		return s.snap.LastIncludedTerm, nil // the snapshot boundary (0, 0 without one)
	case i < first:
		return 0, fmt.Errorf("%w: term of %d (first index %d)", ErrCompacted, i, first)
	case i > last:
		return 0, fmt.Errorf("%w: term of %d (last %d)", ErrUnavailable, i, last)
	}
	return s.log[i-s.firstIndexLocked()].Term, nil
}

// Entries implements Storage. The result is a deep copy.
func (s *DiskStorage) Entries(lo, hi uint64) ([]raft.LogEntry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, ErrClosed
	}
	first, last := s.firstIndexLocked(), s.lastIndexLocked()
	switch {
	case lo > hi:
		return nil, fmt.Errorf("storage: Entries(%d, %d): lo > hi", lo, hi)
	case lo < first:
		return nil, fmt.Errorf("%w: Entries(%d, %d), first index %d", ErrCompacted, lo, hi, first)
	case hi > last+1:
		return nil, fmt.Errorf("%w: Entries(%d, %d) beyond last %d", ErrUnavailable, lo, hi, last)
	}
	src := s.log[lo-first : hi-first]
	out := make([]raft.LogEntry, len(src))
	for i, e := range src {
		out[i] = e
		out[i].Data = append([]byte(nil), e.Data...)
	}
	return out, nil
}

// Append implements Storage. Entries overwriting existing indices are
// written as new records. On replay they supersede the old ones, so no
// byte already on disk is ever modified.
func (s *DiskStorage) Append(entries []raft.LogEntry) error {
	if len(entries) == 0 {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.usableLocked(); err != nil {
		return err
	}
	firstNew, first, next := entries[0].Index, s.firstIndexLocked(), s.nextIndexLocked()
	switch {
	case firstNew < first:
		return fmt.Errorf("%w: Append at %d, first index %d", ErrCompacted, firstNew, first)
	case firstNew > next:
		return fmt.Errorf("storage: Append at %d would leave a gap (next is %d)", firstNew, next)
	}
	var buf []byte
	for i, e := range entries {
		if e.Index != firstNew+uint64(i) {
			return fmt.Errorf("storage: non-contiguous Append: index %d at position %d", e.Index, i)
		}
		if payloadFixed+len(e.Data) > MaxRecordSize {
			return fmt.Errorf("storage: entry %d is %d bytes, max %d", e.Index, len(e.Data), MaxRecordSize-payloadFixed)
		}
		buf = appendFrame(buf, e)
	}

	if s.activeSize >= s.segSize {
		if err := s.createSegment(s.segs[len(s.segs)-1].seq+1, firstNew); err != nil {
			return s.failLocked(err)
		}
	}
	// One write and one fsync per batch (group commit).
	if _, err := s.active.Write(buf); err != nil {
		return s.failLocked(err)
	}
	if err := s.active.Sync(); err != nil {
		return s.failLocked(err)
	}
	s.activeSize += int64(len(buf))
	act := &s.segs[len(s.segs)-1]
	act.maxIndex = max(act.maxIndex, entries[len(entries)-1].Index)

	s.log = s.log[:firstNew-first] // truncate any conflicting suffix
	for _, e := range entries {
		e.Data = append([]byte(nil), e.Data...)
		s.log = append(s.log, e)
	}
	return nil
}

// SaveSnapshot implements Storage.
//
// Crash safety hinges on one atomic step: the rename of the snapshot file,
// which carries walSeq, the cut-off below which WAL segments are void.
//
//   - Matching entry at LastIncludedIndex: the later entries are kept. The
//     cut-off moves only past the longest prefix of segments whose records
//     are all at or below LastIncludedIndex. Only a prefix is safe: a
//     covered segment that comes after an uncovered one may hold the
//     records that supersede stale entries in the older one.
//   - No matching entry: the whole log is discarded. A fresh segment is
//     created first, and the snapshot names it as the cut-off. Once the
//     rename lands, no old record can ever be replayed, including
//     discarded ones above LastIncludedIndex. If a crash comes before the
//     rename, the old snapshot still governs and the new segment is empty.
//
// Deleting the void segments afterwards is cleanup only. If it fails or is
// interrupted, Open completes it.
func (s *DiskStorage) SaveSnapshot(snap raft.Snapshot) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.usableLocked(); err != nil {
		return err
	}
	idx := snap.LastIncludedIndex
	if idx <= s.snap.LastIncludedIndex {
		return fmt.Errorf("%w: index %d, current %d", ErrStaleSnapshot, idx, s.snap.LastIncludedIndex)
	}
	first, last := s.firstIndexLocked(), s.lastIndexLocked()
	keep := idx <= last && s.log[idx-first].Term == snap.LastIncludedTerm

	var cut uint64
	if keep {
		cut = s.segs[len(s.segs)-1].seq // never past the active segment
		for _, sg := range s.segs[:len(s.segs)-1] {
			if sg.maxIndex > idx {
				cut = sg.seq
				break
			}
		}
	} else {
		if err := s.createSegment(s.segs[len(s.segs)-1].seq+1, idx+1); err != nil {
			return s.failLocked(err)
		}
		cut = s.segs[len(s.segs)-1].seq
	}

	stored := raft.Snapshot{
		LastIncludedIndex: idx,
		LastIncludedTerm:  snap.LastIncludedTerm,
		Data:              append([]byte(nil), snap.Data...),
	}
	if err := writeFileAtomic(s.dir, snapshotFile, encodeSnapshot(snapshotRecord{snap: stored, walSeq: cut})); err != nil {
		return s.failLocked(err)
	}

	// Durable. Now update the cache, then clean up.
	if keep {
		s.log = append([]raft.LogEntry(nil), s.log[idx-first+1:]...)
	} else {
		s.log = nil
	}
	s.snap, s.walSeq = stored, cut
	s.removeVoidSegmentsLocked()
	return nil
}

// removeVoidSegmentsLocked deletes segments before the cut-off. Failures
// are ignored: the files are already void (Open skips and removes them).
func (s *DiskStorage) removeVoidSegmentsLocked() {
	n := 0
	for n < len(s.segs) && s.segs[n].seq < s.walSeq {
		_ = os.Remove(s.segs[n].path)
		n++
	}
	if n > 0 {
		s.segs = append([]segInfo(nil), s.segs[n:]...)
		_ = syncDir(s.walDir)
	}
}

// LoadSnapshot implements Storage.
func (s *DiskStorage) LoadSnapshot() (raft.Snapshot, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return raft.Snapshot{}, ErrClosed
	}
	out := s.snap
	out.Data = append([]byte(nil), s.snap.Data...)
	return out, nil
}

// Close releases the active segment. It is idempotent.
func (s *DiskStorage) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	return s.active.Close()
}
