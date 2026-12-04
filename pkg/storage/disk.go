package storage

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"

	"github.com/shivansh023023/Distributed-Key-Value-Store-with-Chaos-Testing/pkg/raft"
)

// DefaultSegmentSize is the size at which the WAL rolls over to a new
// segment.
const DefaultSegmentSize = 64 << 20

// ErrSnapshotUnsupported is returned by SaveSnapshot until snapshots are
// implemented (Day 6).
var ErrSnapshotUnsupported = errors.New("storage: snapshots not yet supported")

// Options configures DiskStorage.
type Options struct {
	// SegmentSize is the WAL segment rollover threshold in bytes. A batch
	// is never split across segments, so a segment may exceed it by one
	// batch. Zero means DefaultSegmentSize.
	SegmentSize int64
}

// DiskStorage is a crash-safe Storage on the local file system. See
// docs/ARCHITECTURE.md §4 for the format.
//
//	<dir>/hardstate                 atomically replaced HardState
//	<dir>/wal/<seq>-<first>.wal     CRC32C-framed, append-only log segments
//
// Every mutating method returns only after its data is fsynced. The whole
// log is also cached in memory, rebuilt on Open, so reads never touch the
// disk.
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
	first      uint64          // index of log[0]; 1 until snapshots exist
	log        []raft.LogEntry // cache of the whole log
	active     *os.File        // newest segment, opened for append
	activeSeq  uint64
	activeSize int64
	failed     error // sticky fatal I/O error
	closed     bool
}

var (
	_ Storage      = (*DiskStorage)(nil)
	_ raft.Storage = (*DiskStorage)(nil)
)

// Open opens (creating if needed) the storage in dir and recovers its
// state. It repairs a torn tail in the newest WAL segment. Any other
// damage returns an error wrapping ErrCorrupt, and the node must not start.
func Open(dir string, opts Options) (*DiskStorage, error) {
	segSize := opts.SegmentSize
	if segSize <= 0 {
		segSize = DefaultSegmentSize
	}
	s := &DiskStorage{dir: dir, walDir: filepath.Join(dir, walDirName), segSize: segSize, first: 1}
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

	segs, err := listSegments(s.walDir)
	if err != nil {
		return nil, err
	}
	var last segmentScan
	for i, seg := range segs {
		isLast := i == len(segs)-1
		sc, err := scanSegment(seg, isLast)
		if err != nil {
			return nil, err
		}
		for _, e := range sc.entries {
			if s.log, err = replayLog(s.log, s.first, e, filepath.Base(seg.path)); err != nil {
				return nil, err
			}
		}
		if isLast {
			last = sc
		}
	}
	if !hsExists && len(s.log) > 0 {
		// Raft persists its term before it ever appends an entry, so log
		// entries without a hard state mean the hardstate file was lost.
		return nil, fmt.Errorf("%w: WAL has %d entries but %s is missing", ErrCorrupt, len(s.log), hardStateFile)
	}

	if len(segs) == 0 {
		if err := s.createSegment(1, s.first); err != nil {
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
	s.active, s.activeSeq, s.activeSize = f, tail.seq, last.validLen
	return s, nil
}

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
	s.active, s.activeSeq, s.activeSize = f, seq, segHeaderSize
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
	return s.first, nil
}

// LastIndex implements Storage.
func (s *DiskStorage) LastIndex() (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return 0, ErrClosed
	}
	return s.first + uint64(len(s.log)) - 1, nil
}

// Term implements Storage.
func (s *DiskStorage) Term(i uint64) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return 0, ErrClosed
	}
	switch last := s.first + uint64(len(s.log)) - 1; {
	case i == s.first-1:
		return 0, nil // the sentinel before the log (snapshot term from Day 6)
	case i < s.first:
		return 0, ErrCompacted
	case i > last:
		return 0, fmt.Errorf("%w: term of %d (last %d)", ErrUnavailable, i, last)
	}
	return s.log[i-s.first].Term, nil
}

// Entries implements Storage. The result is a deep copy.
func (s *DiskStorage) Entries(lo, hi uint64) ([]raft.LogEntry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, ErrClosed
	}
	last := s.first + uint64(len(s.log)) - 1
	switch {
	case lo > hi:
		return nil, fmt.Errorf("storage: Entries(%d, %d): lo > hi", lo, hi)
	case lo < s.first:
		return nil, ErrCompacted
	case hi > last+1:
		return nil, fmt.Errorf("%w: Entries(%d, %d) beyond last %d", ErrUnavailable, lo, hi, last)
	}
	src := s.log[lo-s.first : hi-s.first]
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
	firstNew, next := entries[0].Index, s.first+uint64(len(s.log))
	switch {
	case firstNew < s.first:
		return fmt.Errorf("%w: Append at %d, log starts at %d", ErrCompacted, firstNew, s.first)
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
		if err := s.createSegment(s.activeSeq+1, firstNew); err != nil {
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

	s.log = s.log[:firstNew-s.first] // truncate any conflicting suffix
	for _, e := range entries {
		e.Data = append([]byte(nil), e.Data...)
		s.log = append(s.log, e)
	}
	return nil
}

// SaveSnapshot is not implemented until Day 6.
func (s *DiskStorage) SaveSnapshot(SnapshotMeta, []byte) error {
	return ErrSnapshotUnsupported
}

// LoadSnapshot implements Storage. There is never a snapshot yet.
func (s *DiskStorage) LoadSnapshot() (SnapshotMeta, []byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return SnapshotMeta{}, nil, ErrClosed
	}
	return SnapshotMeta{}, nil, nil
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
