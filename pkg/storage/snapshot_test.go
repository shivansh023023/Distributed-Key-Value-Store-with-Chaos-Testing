package storage

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/shivansh023023/Distributed-Key-Value-Store-with-Chaos-Testing/pkg/raft"
)

func snapAt(i, term uint64, data string) raft.Snapshot {
	return raft.Snapshot{LastIncludedIndex: i, LastIncludedTerm: term, Data: []byte(data)}
}

func mustSnapshot(t *testing.T, s *DiskStorage, snap raft.Snapshot) {
	t.Helper()
	if err := s.SaveSnapshot(snap); err != nil {
		t.Fatalf("SaveSnapshot(%d): %v", snap.LastIncludedIndex, err)
	}
}

// expectState checks snapshot, first/last index, and the post-snapshot log.
func expectState(t *testing.T, label string, s *DiskStorage, snap raft.Snapshot, log []raft.LogEntry) {
	t.Helper()
	got, err := s.LoadSnapshot()
	if err != nil || !reflect.DeepEqual(got, snap) {
		t.Fatalf("%s: snapshot = %+v, %v; want %+v", label, got, err, snap)
	}
	first, _ := s.FirstIndex()
	if first != snap.LastIncludedIndex+1 {
		t.Fatalf("%s: FirstIndex = %d, want %d", label, first, snap.LastIncludedIndex+1)
	}
	if term, err := s.Term(snap.LastIncludedIndex); err != nil || term != snap.LastIncludedTerm {
		t.Fatalf("%s: Term(boundary) = %d, %v; want %d", label, term, err, snap.LastIncludedTerm)
	}
	if got := allEntries(t, s); !reflect.DeepEqual(got, log) && !(len(got) == 0 && len(log) == 0) {
		t.Fatalf("%s: log = %d entries %v, want %d", label, len(got), indices(got), len(log))
	}
}

func indices(es []raft.LogEntry) []uint64 {
	var out []uint64
	for _, e := range es {
		out = append(out, e.Index)
	}
	return out
}

func TestSnapshotRoundTripAndAtomicOverwrite(t *testing.T) {
	s := newStoreWithLog(t, Options{}, entries(1, 30, 1))
	if snap, _ := s.LoadSnapshot(); snap.LastIncludedIndex != 0 || snap.Data != nil {
		t.Fatalf("fresh store has snapshot %+v", snap)
	}

	s1 := snapAt(10, 1, "state@10")
	mustSnapshot(t, s, s1)
	expectState(t, "after first snapshot", s, s1, entries(11, 30, 1))
	s = reopen(t, s, Options{})
	expectState(t, "reopened", s, s1, entries(11, 30, 1))

	// Overwrite with a newer, larger snapshot.
	s2 := raft.Snapshot{LastIncludedIndex: 25, LastIncludedTerm: 1, Data: bytes.Repeat([]byte("big"), 100_000)}
	mustSnapshot(t, s, s2)
	s = reopen(t, s, Options{})
	expectState(t, "overwritten + reopened", s, s2, entries(26, 30, 1))
	if _, err := os.Stat(filepath.Join(s.dir, snapshotFile+tmpSuffix)); !os.IsNotExist(err) {
		t.Fatal("temp file left behind")
	}

	// Stale snapshots are refused and change nothing.
	for _, idx := range []uint64{25, 20} {
		if err := s.SaveSnapshot(snapAt(idx, 1, "old")); !errors.Is(err, ErrStaleSnapshot) {
			t.Fatalf("SaveSnapshot(%d) after 25: %v, want ErrStaleSnapshot", idx, err)
		}
	}
	expectState(t, "after stale attempts", s, s2, entries(26, 30, 1))

	// Compacted reads and appends fail with ErrCompacted.
	if _, err := s.Entries(20, 27); !errors.Is(err, ErrCompacted) {
		t.Errorf("Entries below first: %v", err)
	}
	if _, err := s.Term(24); !errors.Is(err, ErrCompacted) {
		t.Errorf("Term below boundary: %v", err)
	}
	if err := s.Append(entries(25, 26, 2)); !errors.Is(err, ErrCompacted) {
		t.Errorf("Append below first: %v", err)
	}
	// Appending right after the boundary works and survives reopen.
	mustAppend(t, s, entries(29, 32, 2)...)
	s = reopen(t, s, Options{})
	expectState(t, "append after snapshot", s, s2, append(entries(26, 28, 1), entries(29, 32, 2)...))
}

// §7: if the log has the snapshot's last entry (same index and term), keep
// what follows. Otherwise discard the whole log. The discard must survive
// a restart: replaying the WAL must not bring the conflicting entries back.
func TestSnapshotKeepsMatchingSuffixAndDiscardsConflictingLog(t *testing.T) {
	t.Run("matching entry keeps suffix", func(t *testing.T) {
		s := newStoreWithLog(t, Options{}, entries(1, 20, 2))
		mustSnapshot(t, s, snapAt(12, 2, "x"))
		expectState(t, "live", s, snapAt(12, 2, "x"), entries(13, 20, 2))
		expectState(t, "reopened", reopen(t, s, Options{}), snapAt(12, 2, "x"), entries(13, 20, 2))
	})
	t.Run("conflicting term discards log", func(t *testing.T) {
		s := newStoreWithLog(t, Options{}, entries(1, 20, 2))
		mustSnapshot(t, s, snapAt(12, 3, "x")) // we have term 2 at 12
		expectState(t, "live", s, snapAt(12, 3, "x"), nil)
		s = reopen(t, s, Options{})
		expectState(t, "reopened: entries 13..20 must not resurrect", s, snapAt(12, 3, "x"), nil)
		mustAppend(t, s, entries(13, 14, 3)...)
		expectState(t, "appending after discard", reopen(t, s, Options{}), snapAt(12, 3, "x"), entries(13, 14, 3))
	})
	t.Run("snapshot beyond log discards log", func(t *testing.T) {
		s := newStoreWithLog(t, Options{}, entries(1, 5, 1))
		mustSnapshot(t, s, snapAt(50, 4, "far ahead"))
		expectState(t, "live", s, snapAt(50, 4, "far ahead"), nil)
		expectState(t, "reopened", reopen(t, s, Options{}), snapAt(50, 4, "far ahead"), nil)
	})
}

// After compaction, only segments strictly covered by the snapshot (and
// only as a prefix) are deleted. Reopen loads the snapshot and replays
// just the rest.
func TestCompactionDeletesCoveredSegments(t *testing.T) {
	opts := Options{SegmentSize: 1} // one Append per segment
	s := newStoreWithLog(t, opts)
	for b := uint64(0); b < 10; b++ {
		mustAppend(t, s, entries(b*10+1, b*10+10, 1)...)
	}
	mustSnapshot(t, s, snapAt(55, 1, "s55"))
	// The empty initial segment and those holding 1..10 .. 41..50 are
	// fully covered. 51..60 straddles 55 and must stay, as must the
	// four after it.
	if after := segPaths(t, s); len(after) != 5 {
		t.Fatalf("after compaction %d segments remain, want 5 (51..60 through 91..100)", len(after))
	}
	s = reopen(t, s, opts)
	expectState(t, "reopened after compaction", s, snapAt(55, 1, "s55"), entries(56, 100, 1))

	mustSnapshot(t, s, snapAt(100, 1, "s100"))
	if n := len(segPaths(t, s)); n != 1 {
		t.Fatalf("snapshot of everything left %d segments, want just the active one", n)
	}
	s = reopen(t, s, opts)
	expectState(t, "fully compacted", s, snapAt(100, 1, "s100"), nil)
	mustAppend(t, s, entries(101, 103, 2)...)
	expectState(t, "append after full compaction", reopen(t, s, opts), snapAt(100, 1, "s100"), entries(101, 103, 2))
}

// The subtle case. Segment A holds 1..100 (term 1). Then a truncation
// rewrote 40..60 in term 2 (segment B), so the log ends at 60. The
// snapshot at 60 covers B entirely, but B's records are what supersede A's
// stale 61..100. A still has records above 60, so neither A nor B may be
// deleted, and replay must not resurrect 61..100.
func TestCompactionNeverResurrectsSupersededEntries(t *testing.T) {
	opts := Options{SegmentSize: 1}
	s := newStoreWithLog(t, opts, entries(1, 100, 1), entries(40, 60, 2))
	mustSnapshot(t, s, snapAt(60, 2, "s60"))
	expectState(t, "live", s, snapAt(60, 2, "s60"), nil)
	s = reopen(t, s, opts)
	expectState(t, "reopened", s, snapAt(60, 2, "s60"), nil)
	mustAppend(t, s, entries(61, 62, 3)...)
	expectState(t, "append + reopen", reopen(t, s, opts), snapAt(60, 2, "s60"), entries(61, 62, 3))
}

// A crash after the snapshot rename, but before the void segments were
// deleted, leaves them on disk. Open must ignore and delete them. This
// matters most when the snapshot discarded a conflicting log.
func TestCrashBeforeSegmentCleanupIsHarmless(t *testing.T) {
	opts := Options{SegmentSize: 1}
	s := newStoreWithLog(t, opts, entries(1, 10, 2), entries(11, 20, 2))
	_ = s.Close()
	backup := copyDir(t, s.dir) // the WAL before the snapshot

	s = openT(t, s.dir, opts)
	mustSnapshot(t, s, snapAt(15, 5, "conflicting")) // discards 1..20
	_ = s.Close()
	// Put the old segments back, as if the crash came before deletion.
	old, _ := filepath.Glob(filepath.Join(backup, walDirName, "*.wal"))
	for _, p := range old {
		b, _ := os.ReadFile(p)
		if err := os.WriteFile(filepath.Join(s.dir, walDirName, filepath.Base(p)), b, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	r := openT(t, s.dir, opts)
	expectState(t, "void segments present at Open", r, snapAt(15, 5, "conflicting"), nil)
	for _, p := range old {
		if _, err := os.Stat(filepath.Join(s.dir, walDirName, filepath.Base(p))); !os.IsNotExist(err) {
			t.Errorf("void segment %s not removed by Open", filepath.Base(p))
		}
	}
}

func TestSnapshotLeftoverTempIsRemoved(t *testing.T) {
	s := newStoreWithLog(t, Options{}, entries(1, 5, 1))
	mustSnapshot(t, s, snapAt(3, 1, "good"))
	_ = s.Close()
	tmp := filepath.Join(s.dir, snapshotFile+tmpSuffix)
	if err := os.WriteFile(tmp, []byte("half a snapshot"), 0o644); err != nil {
		t.Fatal(err)
	}
	r := openT(t, s.dir, Options{})
	if _, err := os.Stat(tmp); !os.IsNotExist(err) {
		t.Fatal("snapshot temp file survived Open")
	}
	expectState(t, "committed snapshot intact", r, snapAt(3, 1, "good"), entries(4, 5, 1))
}

// Every bit flip and every truncation of the snapshot file is detected.
// Since the snapshot replaces WAL segments that may already be deleted,
// there is nothing to fall back to: Open must fail.
func TestSnapshotCorruptionFailsOpen(t *testing.T) {
	s := newStoreWithLog(t, Options{}, entries(1, 8, 1))
	mustSnapshot(t, s, snapAt(6, 1, "snapshot-payload"))
	_ = s.Close()
	orig, _ := os.ReadFile(filepath.Join(s.dir, snapshotFile))
	for off := range orig {
		dir := copyDir(t, s.dir)
		mutateFile(t, filepath.Join(dir, snapshotFile), flipBit(off))
		expectCorrupt(t, dir, fmt.Sprintf("snapshot bit flip at byte %d", off))
	}
	for n := range len(orig) {
		dir := copyDir(t, s.dir)
		mutateFile(t, filepath.Join(dir, snapshotFile), func(b []byte) []byte { return b[:n] })
		expectCorrupt(t, dir, fmt.Sprintf("snapshot truncated to %d bytes", n))
	}
}

func TestSnapshotWithoutHardStateFailsOpen(t *testing.T) {
	s := newStoreWithLog(t, Options{}, entries(1, 4, 1))
	mustSnapshot(t, s, snapAt(4, 1, "all"))
	_ = s.Close()
	if err := os.Remove(filepath.Join(s.dir, hardStateFile)); err != nil {
		t.Fatal(err)
	}
	expectCorrupt(t, s.dir, "snapshot without hardstate")
}

func TestLoadSnapshotReturnsCopy(t *testing.T) {
	s := newStoreWithLog(t, Options{}, entries(1, 4, 1))
	mustSnapshot(t, s, snapAt(2, 1, "abc"))
	a, _ := s.LoadSnapshot()
	a.Data[0] = 'X'
	if b, _ := s.LoadSnapshot(); string(b.Data) != "abc" {
		t.Fatal("LoadSnapshot returned the store's own buffer")
	}
}
