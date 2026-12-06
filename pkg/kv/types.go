package kv

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"slices"
)

// Op is a key-value operation.
type Op uint8

const (
	OpGet Op = iota + 1
	OpPut
	OpAppend
	OpDelete
)

// String implements fmt.Stringer.
func (o Op) String() string {
	switch o {
	case OpGet:
		return "Get"
	case OpPut:
		return "Put"
	case OpAppend:
		return "Append"
	case OpDelete:
		return "Delete"
	default:
		return fmt.Sprintf("Op(%d)", o)
	}
}

// isWrite reports whether the op mutates state, and so is deduplicated.
func (o Op) isWrite() bool { return o == OpPut || o == OpAppend || o == OpDelete }

// Command is one client request. It is also the Raft log entry payload.
//
// (ClientID, SeqNum) identifies a logical operation. A client retries an
// operation with the same pair until it gets an answer, and uses a
// strictly larger SeqNum for its next operation. The state machine executes
// each write at most once per pair.
type Command struct {
	Op       Op
	Key      string
	Value    string // Put and Append only
	ClientID uint64
	SeqNum   uint64
}

// Err is a request outcome that travels in a Reply. The empty Err (OK)
// means success.
type Err string

const (
	OK Err = ""
	// ErrWrongLeader: this server cannot commit the request (it is not
	// the leader, lost leadership, or another entry took the request's
	// log slot). Retry, preferably at LeaderHint.
	ErrWrongLeader Err = "ErrWrongLeader"
	// ErrTimeout: the request did not commit before the caller's deadline.
	// It may still commit later, which is why retries reuse the SeqNum.
	ErrTimeout Err = "ErrTimeout"
	// ErrShutdown: the server is stopping.
	ErrShutdown Err = "ErrShutdown"
	// ErrStaleRequest: the SeqNum is older than the client's latest
	// write. The client has already moved on, so no one should be
	// waiting for this.
	ErrStaleRequest Err = "ErrStaleRequest"
)

// Reply is the result of a Command.
type Reply struct {
	Value      string // Get: the value
	Found      bool   // Get: key existed. Delete: key existed before.
	Err        Err
	LeaderHint string // with ErrWrongLeader: who this server believes leads (raft.NodeID)
}

// ---------------------------------------------------------------------------
// Binary codec. Deterministic: the same value always encodes to the same
// bytes (maps are written in sorted key order). Every replica therefore
// produces identical snapshots of identical state, which keeps snapshots
// comparable and makes the format testable byte for byte.
// ---------------------------------------------------------------------------

const (
	commandVersion  = 1
	snapshotVersion = 1
)

var errTruncated = errors.New("kv: truncated encoding")

type encoder struct{ b []byte }

func (e *encoder) u8(v uint8)   { e.b = append(e.b, v) }
func (e *encoder) u64(v uint64) { e.b = binary.LittleEndian.AppendUint64(e.b, v) }
func (e *encoder) str(s string) {
	if len(s) > math.MaxUint32 {
		panic("kv: string too long to encode")
	}
	e.b = binary.LittleEndian.AppendUint32(e.b, uint32(len(s)))
	e.b = append(e.b, s...)
}
func (e *encoder) boolean(v bool) {
	if v {
		e.u8(1)
	} else {
		e.u8(0)
	}
}

type decoder struct {
	b   []byte
	err error
}

func (d *decoder) take(n int) []byte {
	if d.err != nil {
		return nil
	}
	if len(d.b) < n {
		d.err = errTruncated
		return nil
	}
	out := d.b[:n]
	d.b = d.b[n:]
	return out
}

func (d *decoder) u8() uint8 {
	if b := d.take(1); b != nil {
		return b[0]
	}
	return 0
}

func (d *decoder) u64() uint64 {
	if b := d.take(8); b != nil {
		return binary.LittleEndian.Uint64(b)
	}
	return 0
}

func (d *decoder) str() string {
	b := d.take(4)
	if b == nil {
		return ""
	}
	return string(d.take(int(binary.LittleEndian.Uint32(b))))
}

func (d *decoder) boolean() bool { return d.u8() != 0 }

func (d *decoder) finish() error {
	if d.err == nil && len(d.b) != 0 {
		d.err = fmt.Errorf("kv: %d trailing bytes", len(d.b))
	}
	return d.err
}

// EncodeCommand encodes c for the Raft log.
func EncodeCommand(c Command) []byte {
	var e encoder
	e.u8(commandVersion)
	e.u8(uint8(c.Op))
	e.u64(c.ClientID)
	e.u64(c.SeqNum)
	e.str(c.Key)
	e.str(c.Value)
	return e.b
}

// DecodeCommand decodes a Raft log entry payload.
func DecodeCommand(b []byte) (Command, error) {
	d := decoder{b: b}
	if v := d.u8(); d.err == nil && v != commandVersion {
		return Command{}, fmt.Errorf("kv: unsupported command version %d", v)
	}
	c := Command{Op: Op(d.u8()), ClientID: d.u64(), SeqNum: d.u64(), Key: d.str(), Value: d.str()}
	if err := d.finish(); err != nil {
		return Command{}, err
	}
	if c.Op < OpGet || c.Op > OpDelete {
		return Command{}, fmt.Errorf("kv: unknown op %d", c.Op)
	}
	return c, nil
}

// session is the deduplication record for one client: its latest executed
// write and the reply that write produced.
type session struct {
	LastSeq   uint64
	LastReply Reply
}

// stateImage is everything the state machine must snapshot. The session
// table is included because restoring the data without it would let a
// retried write execute a second time after an InstallSnapshot or restart.
type stateImage struct {
	Data     map[string]string
	Sessions map[uint64]session
}

func encodeState(s stateImage) []byte {
	var e encoder
	e.u8(snapshotVersion)
	keys := make([]string, 0, len(s.Data))
	for k := range s.Data {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	e.u64(uint64(len(keys)))
	for _, k := range keys {
		e.str(k)
		e.str(s.Data[k])
	}
	ids := make([]uint64, 0, len(s.Sessions))
	for id := range s.Sessions {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	e.u64(uint64(len(ids)))
	for _, id := range ids {
		ss := s.Sessions[id]
		e.u64(id)
		e.u64(ss.LastSeq)
		e.str(ss.LastReply.Value)
		e.boolean(ss.LastReply.Found)
		e.str(string(ss.LastReply.Err))
	}
	return e.b
}

func decodeState(b []byte) (stateImage, error) {
	d := decoder{b: b}
	if v := d.u8(); d.err == nil && v != snapshotVersion {
		return stateImage{}, fmt.Errorf("kv: unsupported snapshot version %d", v)
	}
	s := stateImage{Data: map[string]string{}, Sessions: map[uint64]session{}}
	for n := d.u64(); n > 0 && d.err == nil; n-- {
		k := d.str()
		s.Data[k] = d.str()
	}
	for n := d.u64(); n > 0 && d.err == nil; n-- {
		id := d.u64()
		s.Sessions[id] = session{
			LastSeq:   d.u64(),
			LastReply: Reply{Value: d.str(), Found: d.boolean(), Err: Err(d.str())},
		}
	}
	return s, d.finish()
}
