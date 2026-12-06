package kv

import (
	"bytes"
	"reflect"
	"strings"
	"testing"
)

func TestCommandCodecRoundTrip(t *testing.T) {
	cases := []Command{
		{Op: OpGet, Key: "k", ClientID: 1, SeqNum: 1},
		{Op: OpPut, Key: "", Value: "", ClientID: 1<<64 - 1, SeqNum: 1<<64 - 1},
		{Op: OpAppend, Key: "κλειδί", Value: strings.Repeat("v", 100_000), ClientID: 7, SeqNum: 9},
		{Op: OpDelete, Key: "a\x00b", ClientID: 3, SeqNum: 4},
	}
	for _, c := range cases {
		got, err := DecodeCommand(EncodeCommand(c))
		if err != nil || got != c {
			t.Errorf("round trip %+v: got %+v, %v", c, got, err)
		}
	}
}

func TestCommandDecodeRejectsGarbage(t *testing.T) {
	good := EncodeCommand(Command{Op: OpPut, Key: "key", Value: "value", ClientID: 1, SeqNum: 2})
	for n := range len(good) {
		if _, err := DecodeCommand(good[:n]); err == nil {
			t.Errorf("truncated to %d bytes: decoded without error", n)
		}
	}
	if _, err := DecodeCommand(append(bytes.Clone(good), 0)); err == nil {
		t.Error("trailing byte accepted")
	}
	bad := bytes.Clone(good)
	bad[1] = 99 // op
	if _, err := DecodeCommand(bad); err == nil {
		t.Error("unknown op accepted")
	}
	bad = bytes.Clone(good)
	bad[0] = 2 // version
	if _, err := DecodeCommand(bad); err == nil {
		t.Error("unknown version accepted")
	}
}

// The snapshot encoding must be a pure function of the state: map
// iteration order must not leak into the bytes.
func TestStateEncodingIsDeterministicAndRoundTrips(t *testing.T) {
	img := stateImage{Data: map[string]string{}, Sessions: map[uint64]session{}}
	for i := range 200 {
		img.Data[string(rune('a'+i%26))+strings.Repeat("x", i)] = strings.Repeat("v", i)
		img.Sessions[uint64(i*7919)] = session{LastSeq: uint64(i), LastReply: Reply{Value: "r", Found: i%2 == 0, Err: OK}}
	}
	first := encodeState(img)
	for range 20 {
		if !bytes.Equal(encodeState(img), first) {
			t.Fatal("encoding of the same state differs between calls")
		}
	}
	got, err := decodeState(first)
	if err != nil || !reflect.DeepEqual(got, img) {
		t.Fatalf("round trip mismatch: %v", err)
	}
	for _, n := range []int{0, 1, len(first) / 2, len(first) - 1} {
		if _, err := decodeState(first[:n]); err == nil {
			t.Errorf("truncated snapshot (%d bytes) decoded without error", n)
		}
	}
	empty, err := decodeState(encodeState(stateImage{}))
	if err != nil || len(empty.Data) != 0 || len(empty.Sessions) != 0 {
		t.Fatalf("empty state round trip: %+v, %v", empty, err)
	}
}

// Exactly-once rules, applied directly to the state machine.
func TestExecuteDeduplicatesWrites(t *testing.T) {
	s := &Server{data: map[string]string{}, sessions: map[uint64]session{}}
	app := func(seq uint64, v string) Reply {
		return s.executeLocked(Command{Op: OpAppend, Key: "k", Value: v, ClientID: 5, SeqNum: seq})
	}
	app(1, "a")
	app(1, "a") // retry of 1: must not re-execute
	app(2, "b")
	if r := app(1, "a"); r.Err != ErrStaleRequest {
		t.Errorf("delayed duplicate of seq 1 after seq 2: %+v, want ErrStaleRequest", r)
	}
	if s.data["k"] != "ab" {
		t.Fatalf("value = %q, want %q", s.data["k"], "ab")
	}
	if s.stats.Deduplicated != 2 {
		t.Fatalf("Deduplicated = %d, want 2", s.stats.Deduplicated)
	}

	// A retried Delete returns the original answer (it existed), not
	// what re-executing it would say (it no longer exists).
	del := Command{Op: OpDelete, Key: "k", ClientID: 5, SeqNum: 3}
	if r := s.executeLocked(del); !r.Found {
		t.Fatal("Delete of existing key reported not found")
	}
	if r := s.executeLocked(del); !r.Found {
		t.Fatal("retried Delete lost its original reply")
	}

	// Gets are never cached: each one reads the current state.
	s.executeLocked(Command{Op: OpPut, Key: "g", Value: "1", ClientID: 6, SeqNum: 1})
	get := Command{Op: OpGet, Key: "g", ClientID: 5, SeqNum: 4}
	if r := s.executeLocked(get); r.Value != "1" {
		t.Fatalf("Get = %+v", r)
	}
	s.executeLocked(Command{Op: OpPut, Key: "g", Value: "2", ClientID: 6, SeqNum: 2})
	if r := s.executeLocked(get); r.Value != "2" {
		t.Fatalf("retried Get returned a stale cached value %+v", r)
	}
	// Clients are independent.
	s.executeLocked(Command{Op: OpAppend, Key: "k", Value: "z", ClientID: 9, SeqNum: 1})
	if s.data["k"] != "z" {
		t.Fatalf("other client's write was deduplicated: %q", s.data["k"])
	}
}
