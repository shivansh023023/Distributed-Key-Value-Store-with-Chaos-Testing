package raft_test

import (
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"testing"

	"github.com/shivansh023023/Distributed-Key-Value-Store-with-Chaos-Testing/pkg/raft"
	"github.com/shivansh023023/Distributed-Key-Value-Store-with-Chaos-Testing/pkg/storage"
)

// These tests run Raft on the real on-disk storage. A "crash" stops the node
// and closes its DiskStorage. A restart re-opens the directory, so every
// restart goes through WAL replay and HardState recovery. Small segments
// make sure replay crosses segment boundaries.

var diskOpts = storage.Options{SegmentSize: 512}

func diskOpener(t *testing.T, base string) func(raft.NodeID) raft.Storage {
	return func(id raft.NodeID) raft.Storage {
		s, err := storage.Open(filepath.Join(base, string(id)), diskOpts)
		if err != nil {
			t.Fatalf("storage.Open(%s): %v", id, err)
		}
		return s
	}
}

// durableHardState reads a stopped node's HardState straight from its
// directory, independently of the cluster.
func durableHardState(t *testing.T, base string, id raft.NodeID) raft.HardState {
	t.Helper()
	s, err := storage.Open(filepath.Join(base, string(id)), diskOpts)
	if err != nil {
		t.Fatalf("reopen %s: %v", id, err)
	}
	defer s.Close()
	hs, _ := s.LoadHardState()
	return hs
}

// crashAndVerify crashes id and checks that the term and vote it last held
// in memory are exactly what is on disk.
func crashAndVerify(t *testing.T, c *cluster, base string, id raft.NodeID) raft.Status {
	t.Helper()
	st := c.crash(id)
	if hs := durableHardState(t, base, id); hs.CurrentTerm != st.Term || hs.VotedFor != st.VotedFor {
		t.Fatalf("%s: in-memory term/vote %d/%q at crash, on disk %d/%q", id, st.Term, st.VotedFor, hs.CurrentTerm, hs.VotedFor)
	}
	return st
}

// restartAndVerify restarts id from disk and checks it did not come back
// with an older term than it crashed with.
func restartAndVerify(t *testing.T, c *cluster, id raft.NodeID, before raft.Status) {
	t.Helper()
	c.start(id)
	if st := c.node(id).Status(); st.Term < before.Term {
		t.Fatalf("%s restarted at term %d, crashed at %d: term went backwards", id, st.Term, before.Term)
	}
}

func TestDiskClusterSurvivesCrashesAndRestarts(t *testing.T) {
	base := t.TempDir()
	c := newDiskCluster(t, 5, 501, diskOpener(t, base))
	var cmds []string
	commit := func(n, expected int, among []raft.NodeID) uint64 {
		var last uint64
		for range n {
			cmd := fmt.Sprintf("cmd-%d", len(cmds))
			last = c.one(cmd, expected, among)
			cmds = append(cmds, cmd)
		}
		return last
	}

	commit(10, 5, c.ids)

	// Kill the leader. The majority carries on.
	leader, _ := c.checkOneLeader(c.ids)
	leaderSt := crashAndVerify(t, c, base, leader)
	alive := without(c.ids, leader)
	commit(10, 4, alive)

	// Kill a follower too. Three of five is still a majority.
	follower := alive[0]
	followerSt := crashAndVerify(t, c, base, follower)
	alive = without(alive, follower)
	commit(5, 3, alive)

	// Both come back from disk and catch up.
	restartAndVerify(t, c, leader, leaderSt)
	restartAndVerify(t, c, follower, followerSt)
	last := commit(5, 5, c.ids)
	c.waitApplied(c.ids, last)

	// Total outage: every node crashes at once, then all restart. Nothing
	// committed may be lost, and the cluster must keep going.
	before := map[raft.NodeID]raft.Status{}
	for _, id := range c.ids {
		before[id] = crashAndVerify(t, c, base, id)
	}
	for _, id := range c.ids {
		restartAndVerify(t, c, id, before[id])
	}
	last = commit(5, 5, c.ids)
	c.waitApplied(c.ids, last)

	// After all of this, every node has applied the same sequence. It
	// re-applied its whole log from index 1 after its last restart. Every
	// submitted command is in it.
	ref := c.applies.sequence(c.ids[0])
	for _, id := range c.ids[1:] {
		if got := c.applies.sequence(id); !slices.Equal(got, ref) {
			t.Fatalf("%s applied a different history than %s", id, c.ids[0])
		}
	}
	for _, cmd := range cmds {
		if !slices.Contains(ref, cmd) {
			t.Fatalf("committed command %q lost across restarts", cmd)
		}
	}
	segs, _ := filepath.Glob(filepath.Join(base, string(c.ids[0]), "wal", "*.wal"))
	t.Logf("%d commands, %d leader terms, %d WAL segments on %s", len(ref), c.leaders.terms(), len(segs), c.ids[0])
}

// A node crashes in the middle of a WAL write: its newest segment ends in a
// partial frame. On restart, recovery cuts the fragment off, and the node
// rejoins and catches up.
func TestDiskNodeRecoversFromTornWrite(t *testing.T) {
	base := t.TempDir()
	c := newDiskCluster(t, 3, 502, diskOpener(t, base))
	for i := range 8 {
		c.one(fmt.Sprintf("a%d", i), 3, c.ids)
	}
	leader, _ := c.checkOneLeader(c.ids)
	victim := without(c.ids, leader)[0]
	st := crashAndVerify(t, c, base, victim)

	// Simulate the torn write: a frame header claiming a 100-byte payload,
	// followed by only part of it.
	active := newestSegment(t, filepath.Join(base, string(victim), "wal"))
	frag := binary.LittleEndian.AppendUint32(nil, 100)
	frag = append(frag, 0xde, 0xad, 0xbe, 0xef, 1, 2, 3, 4, 5, 6, 7)
	f, err := os.OpenFile(active, os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write(frag); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()

	var last uint64
	for i := range 4 {
		last = c.one(fmt.Sprintf("b%d", i), 2, without(c.ids, victim))
	}
	restartAndVerify(t, c, victim, st)
	c.waitApplied([]raft.NodeID{victim}, last)
	if got, want := c.applies.sequence(victim), c.applies.sequence(leader); !slices.Equal(got, want) {
		t.Fatalf("recovered node applied %v, leader %v", got, want)
	}
}

// Corruption in the middle of a node's WAL keeps that node from starting:
// it must not rejoin with silently altered history. The rest of the cluster
// is unaffected.
func TestDiskCorruptionPreventsRestart(t *testing.T) {
	base := t.TempDir()
	c := newDiskCluster(t, 3, 503, diskOpener(t, base))
	for i := range 6 {
		c.one(fmt.Sprintf("a%d", i), 3, c.ids)
	}
	leader, _ := c.checkOneLeader(c.ids)
	victim := without(c.ids, leader)[0]
	c.crash(victim)

	walDir := filepath.Join(base, string(victim), "wal")
	segs, _ := filepath.Glob(filepath.Join(walDir, "*.wal"))
	sort.Strings(segs)
	b, err := os.ReadFile(segs[0])
	if err != nil {
		t.Fatal(err)
	}
	b[40] ^= 0x01 // inside the first frames of the oldest segment
	if err := os.WriteFile(segs[0], b, 0o644); err != nil {
		t.Fatal(err)
	}
	if s, err := storage.Open(filepath.Join(base, string(victim)), diskOpts); !errors.Is(err, storage.ErrCorrupt) {
		if s != nil {
			_ = s.Close()
		}
		t.Fatalf("Open of corrupted node: err = %v, want ErrCorrupt", err)
	}
	// Two healthy nodes still form a majority and keep committing.
	c.one("still-alive", 2, without(c.ids, victim))
}

func newestSegment(t *testing.T, walDir string) string {
	t.Helper()
	segs, err := filepath.Glob(filepath.Join(walDir, "*.wal"))
	if err != nil || len(segs) == 0 {
		t.Fatalf("no WAL segments in %s: %v", walDir, err)
	}
	sort.Strings(segs) // "<seq>-<first>": fixed-width hex seq sorts by creation
	return segs[len(segs)-1]
}
