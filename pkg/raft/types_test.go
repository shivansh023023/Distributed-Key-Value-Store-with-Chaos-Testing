package raft

import "testing"

// A freshly allocated node must start as a follower (Raft §5.2). Relying on
// the zero value means no constructor can forget to set it.
func TestStateZeroValueIsFollower(t *testing.T) {
	var s State
	if s != Follower {
		t.Fatalf("zero State = %v, want Follower", s)
	}
}

func TestStateString(t *testing.T) {
	tests := []struct {
		s    State
		want string
	}{
		{Follower, "Follower"},
		{Candidate, "Candidate"},
		{Leader, "Leader"},
		{State(42), "State(unknown)"},
	}
	for _, tt := range tests {
		if got := tt.s.String(); got != tt.want {
			t.Errorf("State(%d).String() = %q, want %q", uint8(tt.s), got, tt.want)
		}
	}
}

func TestEntryTypeZeroValueAndString(t *testing.T) {
	var et EntryType
	if et != EntryNormal {
		t.Fatalf("zero EntryType = %v, want Normal", et)
	}
	tests := []struct {
		et   EntryType
		want string
	}{
		{EntryNormal, "Normal"},
		{EntryNoop, "Noop"},
		{EntryType(42), "EntryType(unknown)"},
	}
	for _, tt := range tests {
		if got := tt.et.String(); got != tt.want {
			t.Errorf("EntryType(%d).String() = %q, want %q", uint8(tt.et), got, tt.want)
		}
	}
}

// None must equal the zero NodeID so that an unset VotedFor or leader field
// reads as "nobody" without explicit initialization.
func TestNoneIsZeroNodeID(t *testing.T) {
	var id NodeID
	if id != None {
		t.Fatalf("zero NodeID = %q, want None (%q)", id, None)
	}
}

// The zero LogEntry is the virtual sentinel at index 0, term 0. AppendEntries
// with PrevLogIndex=0, PrevLogTerm=0 must always match it.
func TestZeroLogEntryIsSentinel(t *testing.T) {
	var e LogEntry
	if e.Index != 0 || e.Term != 0 {
		t.Fatalf("zero LogEntry = {Index:%d Term:%d}, want {0 0}", e.Index, e.Term)
	}
	args := AppendEntriesArgs{}
	if args.PrevLogIndex != e.Index || args.PrevLogTerm != e.Term {
		t.Fatal("zero AppendEntriesArgs does not reference the sentinel entry")
	}
	if len(args.Entries) != 0 {
		t.Fatal("zero AppendEntriesArgs must be a heartbeat (no entries)")
	}
}

// A zero ApplyMsg must carry neither a command nor a snapshot, so a consumer
// can never mistake an uninitialized message for real work.
func TestZeroApplyMsgCarriesNothing(t *testing.T) {
	var m ApplyMsg
	if m.CommandValid || m.SnapshotValid {
		t.Fatalf("zero ApplyMsg has CommandValid=%v SnapshotValid=%v, want both false",
			m.CommandValid, m.SnapshotValid)
	}
}

// Zero-valued replies must be the "safe" negative answer: no vote, no
// success. A reply lost halfway through construction can never grant
// anything.
func TestZeroRepliesAreNegative(t *testing.T) {
	if (RequestVoteReply{}).VoteGranted {
		t.Error("zero RequestVoteReply grants a vote")
	}
	if (AppendEntriesReply{}).Success {
		t.Error("zero AppendEntriesReply reports success")
	}
}
