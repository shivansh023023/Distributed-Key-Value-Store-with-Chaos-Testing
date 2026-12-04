package storage

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/shivansh023023/Distributed-Key-Value-Store-with-Chaos-Testing/pkg/raft"
)

// ---------------------------------------------------------------------------
// helpers
// ---------------------------------------------------------------------------

func openT(t *testing.T, dir string, opts Options) *DiskStorage {
	t.Helper()
	s, err := Open(dir, opts)
	if err != nil {
		t.Fatalf("Open(%s): %v", dir, err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

func reopen(t *testing.T, s *DiskStorage, opts Options) *DiskStorage {
	t.Helper()
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	return openT(t, s.dir, opts)
}

func ent(i, term uint64, data string) raft.LogEntry {
	e := raft.LogEntry{Index: i, Term: term, Type: raft.EntryNormal}
	if data != "" {
		e.Data = []byte(data)
	}
	return e
}

func entries(lo, hi, term uint64) []raft.LogEntry {
	var es []raft.LogEntry
	for i := lo; i <= hi; i++ {
		es = append(es, ent(i, term, fmt.Sprintf("cmd-%d-t%d", i, term)))
	}
	return es
}

func mustAppend(t *testing.T, s *DiskStorage, es ...raft.LogEntry) {
	t.Helper()
	if err := s.Append(es); err != nil {
		t.Fatalf("Append(%d..): %v", es[0].Index, err)
	}
}

func allEntries(t *testing.T, s *DiskStorage) []raft.LogEntry {
	t.Helper()
	first, _ := s.FirstIndex()
	last, _ := s.LastIndex()
	es, err := s.Entries(first, last+1)
	if err != nil {
		t.Fatal(err)
	}
	return es
}

// newStoreWithLog opens a fresh store with a hard state (required before log
// entries, see Open) and the given batches appended.
func newStoreWithLog(t *testing.T, opts Options, batches ...[]raft.LogEntry) *DiskStorage {
	t.Helper()
	s := openT(t, t.TempDir(), opts)
	if err := s.SaveHardState(raft.HardState{CurrentTerm: 1}); err != nil {
		t.Fatal(err)
	}
	for _, b := range batches {
		mustAppend(t, s, b...)
	}
	return s
}

func segPaths(t *testing.T, s *DiskStorage) []string {
	t.Helper()
	segs, err := listSegments(s.walDir)
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, sg := range segs {
		out = append(out, sg.path)
	}
	return out
}

// frames returns the [start, end) byte ranges of every frame in a segment.
func frames(t *testing.T, path string) [][2]int {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var out [][2]int
	for off := segHeaderSize; off < len(data); {
		_, n, err := decodeFrame(data[off:])
		if err != nil {
			t.Fatalf("frames(%s): bad frame at %d: %v", path, off, err)
		}
		out = append(out, [2]int{off, off + n})
		off += n
	}
	return out
}

func mutateFile(t *testing.T, path string, f func([]byte) []byte) {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, f(bytes.Clone(data)), 0o644); err != nil {
		t.Fatal(err)
	}
}

func flipBit(off int) func([]byte) []byte {
	return func(b []byte) []byte { b[off] ^= 0x10; return b }
}

func expectCorrupt(t *testing.T, dir, what string) {
	t.Helper()
	s, err := Open(dir, Options{})
	if err == nil {
		_ = s.Close()
		t.Fatalf("%s: Open succeeded, want ErrCorrupt", what)
	}
	if !errors.Is(err, ErrCorrupt) {
		t.Fatalf("%s: Open error = %v, want ErrCorrupt", what, err)
	}
}

// copyDir makes a private copy of a data directory so destructive tests
// can run many variations against the same original.
func copyDir(t *testing.T, src string) string {
	t.Helper()
	dst := t.TempDir()
	err := filepath.WalkDir(src, func(p string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, _ := filepath.Rel(src, p)
		target := filepath.Join(dst, rel)
		if d.IsDir() {
			return os.MkdirAll(target, 0o755)
		}
		b, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		return os.WriteFile(target, b, 0o644)
	})
	if err != nil {
		t.Fatal(err)
	}
	return dst
}

// ---------------------------------------------------------------------------
// Interfaces
// ---------------------------------------------------------------------------

func TestDiskStorageSatisfiesInterfaces(t *testing.T) {
	// Also asserted at compile time in disk.go. This test keeps the
	// requirement visible next to the behaviour it guards.
	var s any = (*DiskStorage)(nil)
	if _, ok := s.(Storage); !ok {
		t.Error("*DiskStorage does not implement storage.Storage")
	}
	if _, ok := s.(raft.Storage); !ok {
		t.Error("*DiskStorage does not implement raft.Storage")
	}
}

// ---------------------------------------------------------------------------
// HardState
// ---------------------------------------------------------------------------

func TestHardStateRoundTripAndAtomicOverwrite(t *testing.T) {
	dir := t.TempDir()
	s := openT(t, dir, Options{})
	if hs, _ := s.LoadHardState(); hs != (raft.HardState{}) {
		t.Fatalf("fresh store hard state = %+v, want zero", hs)
	}
	for _, hs := range []raft.HardState{
		{CurrentTerm: 3, VotedFor: "n2"},
		{CurrentTerm: 4, VotedFor: raft.None},
		{CurrentTerm: 1 << 40, VotedFor: raft.NodeID(strings.Repeat("x", 300))},
	} {
		if err := s.SaveHardState(hs); err != nil {
			t.Fatal(err)
		}
		s = reopen(t, s, Options{})
		if got, _ := s.LoadHardState(); got != hs {
			t.Fatalf("after reopen: %+v, want %+v", got, hs)
		}
		if _, err := os.Stat(filepath.Join(dir, hardStateFile+tmpSuffix)); !os.IsNotExist(err) {
			t.Fatal("temp file left behind after a successful save")
		}
	}
}

func TestLeftoverTempFilesAreRemoved(t *testing.T) {
	s := newStoreWithLog(t, Options{}, entries(1, 3, 1))
	if err := s.SaveHardState(raft.HardState{CurrentTerm: 5, VotedFor: "a"}); err != nil {
		t.Fatal(err)
	}
	dir := s.dir
	_ = s.Close()
	// A crash mid-save leaves a temp file (possibly half-written) that
	// was never renamed over the real one. The same goes for a segment
	// being created.
	stray := []string{
		filepath.Join(dir, hardStateFile+tmpSuffix),
		filepath.Join(dir, walDirName, segmentName(9, 9)+tmpSuffix),
	}
	for _, p := range stray {
		if err := os.WriteFile(p, []byte("half-written garbage"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	s = openT(t, dir, Options{})
	for _, p := range stray {
		if _, err := os.Stat(p); !os.IsNotExist(err) {
			t.Errorf("%s survived Open", filepath.Base(p))
		}
	}
	if hs, _ := s.LoadHardState(); hs != (raft.HardState{CurrentTerm: 5, VotedFor: "a"}) {
		t.Fatalf("committed hard state disturbed by stray temp file: %+v", hs)
	}
	if last, _ := s.LastIndex(); last != 3 {
		t.Fatalf("log disturbed: last = %d", last)
	}
}

// Because of the rename protocol, a torn write can never appear in
// hardstate, so any damage there is media corruption. Every single-byte
// corruption and every truncation must be detected.
func TestHardStateCorruptionFailsOpen(t *testing.T) {
	s := openT(t, t.TempDir(), Options{})
	if err := s.SaveHardState(raft.HardState{CurrentTerm: 7, VotedFor: "node-3"}); err != nil {
		t.Fatal(err)
	}
	_ = s.Close()
	orig, _ := os.ReadFile(filepath.Join(s.dir, hardStateFile))

	for off := range orig {
		dir := copyDir(t, s.dir)
		mutateFile(t, filepath.Join(dir, hardStateFile), flipBit(off))
		expectCorrupt(t, dir, fmt.Sprintf("bit flip at byte %d", off))
	}
	for n := range len(orig) {
		dir := copyDir(t, s.dir)
		mutateFile(t, filepath.Join(dir, hardStateFile), func(b []byte) []byte { return b[:n] })
		expectCorrupt(t, dir, fmt.Sprintf("truncated to %d bytes", n))
	}
}

func TestMissingHardStateWithLogFailsOpen(t *testing.T) {
	s := newStoreWithLog(t, Options{}, entries(1, 2, 1))
	_ = s.Close()
	if err := os.Remove(filepath.Join(s.dir, hardStateFile)); err != nil {
		t.Fatal(err)
	}
	expectCorrupt(t, s.dir, "log entries without hardstate")
}

// ---------------------------------------------------------------------------
// WAL basics
// ---------------------------------------------------------------------------

func TestWALAppendReadAndReopen(t *testing.T) {
	var want []raft.LogEntry
	s := newStoreWithLog(t, Options{})
	for b := range 10 {
		var batch []raft.LogEntry
		for k := range 10 {
			i := uint64(b*10 + k + 1)
			e := ent(i, uint64(1+b/3), fmt.Sprintf("v%d", i))
			switch {
			case i%17 == 0:
				e.Type, e.Data = raft.EntryNoop, nil
			case i%13 == 0:
				e.Data = nil // empty command
			case i == 50:
				e.Data = bytes.Repeat([]byte{0xAB}, 100_000)
			}
			batch = append(batch, e)
		}
		mustAppend(t, s, batch...)
		want = append(want, batch...)
	}
	check := func(label string, s *DiskStorage) {
		t.Helper()
		if got := allEntries(t, s); !reflect.DeepEqual(got, want) {
			t.Fatalf("%s: log differs from what was appended", label)
		}
		if f, _ := s.FirstIndex(); f != 1 {
			t.Fatalf("%s: FirstIndex = %d", label, f)
		}
		if l, _ := s.LastIndex(); l != 100 {
			t.Fatalf("%s: LastIndex = %d", label, l)
		}
		for _, i := range []uint64{0, 1, 34, 100} {
			wantT := uint64(0)
			if i > 0 {
				wantT = want[i-1].Term
			}
			if got, err := s.Term(i); err != nil || got != wantT {
				t.Fatalf("%s: Term(%d) = %d, %v; want %d", label, i, got, err, wantT)
			}
		}
	}
	check("live", s)
	check("reopened", reopen(t, s, Options{}))
}

func TestEntriesBoundsAndOwnership(t *testing.T) {
	s := newStoreWithLog(t, Options{}, entries(1, 5, 1))
	if _, err := s.Entries(3, 7); !errors.Is(err, ErrUnavailable) {
		t.Errorf("Entries past end: %v, want ErrUnavailable", err)
	}
	if _, err := s.Term(6); !errors.Is(err, ErrUnavailable) {
		t.Errorf("Term past end: %v, want ErrUnavailable", err)
	}
	if es, err := s.Entries(3, 3); err != nil || len(es) != 0 {
		t.Errorf("empty range: %v, %v", es, err)
	}
	got, _ := s.Entries(1, 6)
	got[0].Data[0] = 'X' // caller owns the result
	again, _ := s.Entries(1, 2)
	if again[0].Data[0] == 'X' {
		t.Fatal("Entries returned the cache's own buffer")
	}
	if err := s.Append(entries(8, 8, 1)); err == nil {
		t.Error("Append with a gap succeeded")
	}
	if err := s.Append([]raft.LogEntry{ent(6, 1, "a"), ent(8, 1, "b")}); err == nil {
		t.Error("non-contiguous Append succeeded")
	}
}

// Conflict truncation is stored as new records. The bytes already on disk
// are never modified, and replay applies "a later record for index i
// supersedes everything from i onward".
func TestWALTruncationIsLogicalAndReplays(t *testing.T) {
	s := newStoreWithLog(t, Options{}, entries(1, 10, 1))
	seg := segPaths(t, s)[0]
	before, _ := os.ReadFile(seg)

	mustAppend(t, s, entries(6, 8, 2)...) // overwrite 6.. with term 2, ends at 8
	after, _ := os.ReadFile(seg)
	if !bytes.HasPrefix(after, before) {
		t.Fatal("truncation modified bytes already on disk")
	}
	want := append(entries(1, 5, 1), entries(6, 8, 2)...)
	if got := allEntries(t, s); !reflect.DeepEqual(got, want) {
		t.Fatalf("live log after truncation wrong: %d entries", len(got))
	}
	s = reopen(t, s, Options{})
	if got := allEntries(t, s); !reflect.DeepEqual(got, want) {
		t.Fatalf("replayed log after truncation wrong: %d entries", len(got))
	}
	// And it keeps working: truncate again, append, reopen.
	mustAppend(t, s, entries(7, 9, 3)...)
	s = reopen(t, s, Options{})
	want = append(append(entries(1, 5, 1), entries(6, 6, 2)...), entries(7, 9, 3)...)
	if got := allEntries(t, s); !reflect.DeepEqual(got, want) {
		t.Fatal("second truncation did not replay correctly")
	}
}

// Many small segments, then a truncation written into a segment whose
// first index is LOWER than an earlier segment's. Replay must follow
// creation order (seq), not index order. Naming segments by first index
// alone would replay them in the wrong order here.
func TestWALSegmentRolloverAndReplayOrder(t *testing.T) {
	opts := Options{SegmentSize: 1} // every Append rotates
	s := newStoreWithLog(t, opts, entries(1, 10, 1), entries(11, 20, 1), entries(21, 30, 2))
	mustAppend(t, s, entries(5, 6, 3)...) // new segment with first index 5 < 11, 21
	mustAppend(t, s, entries(7, 9, 3)...)
	segs := segPaths(t, s)
	if len(segs) < 5 {
		t.Fatalf("expected rollover into >= 5 segments, got %d", len(segs))
	}
	want := append(entries(1, 4, 1), entries(5, 9, 3)...)
	s = reopen(t, s, opts)
	if got := allEntries(t, s); !reflect.DeepEqual(got, want) {
		t.Fatalf("replay across segments: got %d entries, want %d", len(got), len(want))
	}

	// Realistic sizes: ~200 entries, 1 KiB segments.
	s2 := newStoreWithLog(t, Options{SegmentSize: 1024})
	var all []raft.LogEntry
	for b := uint64(0); b < 40; b++ {
		batch := entries(b*5+1, b*5+5, 1+b/10)
		mustAppend(t, s2, batch...)
		all = append(all, batch...)
	}
	if n := len(segPaths(t, s2)); n < 5 {
		t.Fatalf("1 KiB segments: only %d segments", n)
	}
	s2 = reopen(t, s2, Options{SegmentSize: 1024})
	if got := allEntries(t, s2); !reflect.DeepEqual(got, all) {
		t.Fatal("multi-segment reopen lost or reordered entries")
	}
}

func TestMissingMiddleSegmentFailsOpen(t *testing.T) {
	s := newStoreWithLog(t, Options{SegmentSize: 1}, entries(1, 5, 1), entries(6, 10, 1), entries(11, 15, 1))
	_ = s.Close()
	segs := segPaths(t, s)
	if err := os.Remove(segs[len(segs)-2]); err != nil { // the 6..10 segment
		t.Fatal(err)
	}
	expectCorrupt(t, s.dir, "missing middle segment (gap)")
}

// ---------------------------------------------------------------------------
// Crash simulation: torn tails are repaired
// ---------------------------------------------------------------------------

// Cut the newest frame at every possible length, as a crash in the middle
// of its write would. Recovery must keep everything before it, discard the
// fragment, and leave the file ready for appends.
func TestTornTailAtEveryByteIsRepaired(t *testing.T) {
	s := newStoreWithLog(t, Options{}, entries(1, 5, 1), entries(6, 6, 1))
	_ = s.Close()
	seg := segPaths(t, s)[0]
	fr := frames(t, seg)
	lastStart, lastEnd := fr[len(fr)-1][0], fr[len(fr)-1][1]

	for cut := lastStart + 1; cut < lastEnd; cut++ {
		dir := copyDir(t, s.dir)
		p := filepath.Join(dir, walDirName, filepath.Base(seg))
		mutateFile(t, p, func(b []byte) []byte { return b[:cut] })

		r, err := Open(dir, Options{})
		if err != nil {
			t.Fatalf("cut at %d of frame [%d,%d): Open: %v", cut, lastStart, lastEnd, err)
		}
		if last, _ := r.LastIndex(); last != 5 {
			t.Fatalf("cut at %d: LastIndex = %d, want 5", cut, last)
		}
		if fi, _ := os.Stat(p); fi.Size() != int64(lastStart) {
			t.Fatalf("cut at %d: file is %d bytes after repair, want %d", cut, fi.Size(), lastStart)
		}
		// The repaired log accepts new writes, and they survive a reopen.
		if err := r.Append([]raft.LogEntry{ent(6, 2, "after-repair")}); err != nil {
			t.Fatal(err)
		}
		_ = r.Close()
		r2, err := Open(dir, Options{})
		if err != nil {
			t.Fatalf("cut at %d: reopen after repair: %v", cut, err)
		}
		if es, _ := r2.Entries(6, 7); string(es[0].Data) != "after-repair" {
			t.Fatalf("cut at %d: post-repair append lost", cut)
		}
		_ = r2.Close()
	}
}

// A crash during a multi-entry batch keeps the batch's complete leading
// frames. They were never acknowledged, but they are valid. Raft treats
// them like entries whose AppendEntries reply was lost.
func TestTornBatchKeepsCompleteFrames(t *testing.T) {
	s := newStoreWithLog(t, Options{}, entries(1, 3, 1), entries(4, 6, 1))
	_ = s.Close()
	seg := segPaths(t, s)[0]
	fr := frames(t, seg)
	cut := (fr[4][0] + fr[4][1]) / 2 // inside entry 5's frame
	mutateFile(t, seg, func(b []byte) []byte { return b[:cut] })
	r := openT(t, s.dir, Options{})
	if last, _ := r.LastIndex(); last != 4 {
		t.Fatalf("LastIndex = %d, want 4", last)
	}
}

// Space allocated at the tail but never written reads back as zeros.
func TestZeroFilledTailIsRepaired(t *testing.T) {
	s := newStoreWithLog(t, Options{}, entries(1, 4, 1))
	_ = s.Close()
	seg := segPaths(t, s)[0]
	fi, _ := os.Stat(seg)
	mutateFile(t, seg, func(b []byte) []byte { return append(b, make([]byte, 4096)...) })
	r := openT(t, s.dir, Options{})
	if last, _ := r.LastIndex(); last != 4 {
		t.Fatalf("LastIndex = %d, want 4", last)
	}
	if fi2, _ := os.Stat(seg); fi2.Size() != fi.Size() {
		t.Fatalf("zero tail not truncated: %d bytes, want %d", fi2.Size(), fi.Size())
	}
}

// ---------------------------------------------------------------------------
// Corruption: never silently drop committed history
// ---------------------------------------------------------------------------

// Every single-byte corruption of a middle frame of the active segment,
// whether in its length, checksum, or payload, must fail Open. In
// particular, a corrupted length that makes the frame appear to run past
// EOF must not be mistaken for a torn tail, since intact frames follow it.
func TestBitFlipAnywhereInMiddleFrameFailsOpen(t *testing.T) {
	s := newStoreWithLog(t, Options{}, entries(1, 3, 1), entries(4, 6, 1))
	_ = s.Close()
	seg := segPaths(t, s)[0]
	mid := frames(t, seg)[2]
	for off := mid[0]; off < mid[1]; off++ {
		dir := copyDir(t, s.dir)
		mutateFile(t, filepath.Join(dir, walDirName, filepath.Base(seg)), flipBit(off))
		expectCorrupt(t, dir, fmt.Sprintf("flip at byte %d of middle frame [%d,%d)", off, mid[0], mid[1]))
	}
}

// Damage in an older (sealed) segment is always corruption, even in its
// last frame, where a torn write would be plausible in the active one.
func TestBitFlipInOlderSegmentFailsOpen(t *testing.T) {
	s := newStoreWithLog(t, Options{SegmentSize: 1}, entries(1, 4, 1), entries(5, 8, 1), entries(9, 12, 1))
	_ = s.Close()
	segs := segPaths(t, s)
	older := segs[len(segs)-2]
	fr := frames(t, older)
	for name, off := range map[string]int{
		"first frame":            fr[0][0] + 10,
		"last frame":             fr[len(fr)-1][1] - 1,
		"segment header (magic)": 1,
	} {
		dir := copyDir(t, s.dir)
		mutateFile(t, filepath.Join(dir, walDirName, filepath.Base(older)), flipBit(off))
		expectCorrupt(t, dir, "older segment, "+name)
	}
	// Truncating an older segment is corruption too: it is not the tail.
	dir := copyDir(t, s.dir)
	mutateFile(t, filepath.Join(dir, walDirName, filepath.Base(older)), func(b []byte) []byte { return b[:len(b)-3] })
	expectCorrupt(t, dir, "older segment truncated")
}

// A complete final frame with a bad checksum is NOT treated as torn. With
// the default ordered-data journaling of ext4/XFS, a crash shows up as a
// short file, not as garbage inside a full-length frame. Garbage therefore
// means media corruption of a record that may have been acknowledged.
// Failing loudly is the safe choice.
func TestCompleteFinalFrameWithBadChecksumFailsOpen(t *testing.T) {
	s := newStoreWithLog(t, Options{}, entries(1, 4, 1))
	_ = s.Close()
	seg := segPaths(t, s)[0]
	last := frames(t, seg)[3]
	mutateFile(t, seg, flipBit(last[1]-2))
	expectCorrupt(t, s.dir, "bit flip in complete final frame")
}

// ---------------------------------------------------------------------------
// Lifecycle and fail-stop
// ---------------------------------------------------------------------------

func TestClosedStorageRejectsCalls(t *testing.T) {
	s := newStoreWithLog(t, Options{}, entries(1, 2, 1))
	_ = s.Close()
	if err := s.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	if err := s.Append(entries(3, 3, 1)); !errors.Is(err, ErrClosed) {
		t.Errorf("Append after Close: %v", err)
	}
	if _, err := s.LastIndex(); !errors.Is(err, ErrClosed) {
		t.Errorf("LastIndex after Close: %v", err)
	}
	if err := s.SaveHardState(raft.HardState{CurrentTerm: 9}); !errors.Is(err, ErrClosed) {
		t.Errorf("SaveHardState after Close: %v", err)
	}
}

// After a failed write, the storage refuses all further mutations instead
// of retrying. A retried fsync can "succeed" after the kernel has already
// discarded the dirty data.
func TestWriteFailureIsSticky(t *testing.T) {
	s := newStoreWithLog(t, Options{}, entries(1, 2, 1))
	_ = s.active.Close() // the next write fails as if the device errored
	err := s.Append(entries(3, 3, 1))
	if err == nil {
		t.Fatal("Append on a broken file succeeded")
	}
	if err := s.SaveHardState(raft.HardState{CurrentTerm: 2}); err == nil || !strings.Contains(err.Error(), "fatal I/O error") {
		t.Fatalf("SaveHardState after a write failure: %v; want the sticky fatal error", err)
	}
	if last, _ := s.LastIndex(); last != 2 {
		t.Fatalf("failed Append changed the cached log: last = %d", last)
	}
}
