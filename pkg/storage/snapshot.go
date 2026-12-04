package storage

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io/fs"
	"os"
	"path/filepath"

	"github.com/shivansh023023/Distributed-Key-Value-Store-with-Chaos-Testing/pkg/raft"
)

// On-disk snapshot record (docs/ARCHITECTURE.md §4.4), little-endian:
//
//	offset  size  field
//	0       4     magic "KVSN"
//	4       1     version (=1)
//	5       8     lastIncludedIndex
//	13      8     lastIncludedTerm
//	21      8     walSeq: WAL segments with a lower seq are void
//	29      8     dataLen
//	37      n     data
//	37+n    4     crc32c over bytes [0, 37+n)
//
// It is written with the same temp file + fsync + rename + dir fsync
// protocol as the hard state, so a crash leaves either the old snapshot or
// the new one, never a mix.
//
// walSeq ties the snapshot to the WAL. Segments older than walSeq hold
// only history this snapshot replaces, sometimes including entries the
// snapshot *discarded* because they conflicted with it. Because the
// snapshot itself names the cut-off, the snapshot rename is the single
// atomic step that discards them. Deleting those files afterwards is just
// cleanup, and Open finishes it if a crash interrupts it.
const (
	snapshotFile    = "snapshot"
	snapshotMagic   = "KVSN"
	snapshotVersion = 1
	snapshotFixed   = 4 + 1 + 8 + 8 + 8 + 8
)

type snapshotRecord struct {
	snap   raft.Snapshot
	walSeq uint64
}

func encodeSnapshot(r snapshotRecord) []byte {
	b := make([]byte, 0, snapshotFixed+len(r.snap.Data)+4)
	b = append(b, snapshotMagic...)
	b = append(b, snapshotVersion)
	b = binary.LittleEndian.AppendUint64(b, r.snap.LastIncludedIndex)
	b = binary.LittleEndian.AppendUint64(b, r.snap.LastIncludedTerm)
	b = binary.LittleEndian.AppendUint64(b, r.walSeq)
	b = binary.LittleEndian.AppendUint64(b, uint64(len(r.snap.Data)))
	b = append(b, r.snap.Data...)
	return binary.LittleEndian.AppendUint32(b, crc32.Checksum(b, castagnoli))
}

func decodeSnapshot(b []byte) (snapshotRecord, error) {
	bad := func(why string) (snapshotRecord, error) {
		return snapshotRecord{}, fmt.Errorf("%w: %s: %s", ErrCorrupt, snapshotFile, why)
	}
	if len(b) < snapshotFixed+4 {
		return bad(fmt.Sprintf("%d bytes is too short", len(b)))
	}
	body, sum := b[:len(b)-4], binary.LittleEndian.Uint32(b[len(b)-4:])
	if crc32.Checksum(body, castagnoli) != sum {
		return bad("checksum mismatch")
	}
	if string(body[:4]) != snapshotMagic {
		return bad("bad magic")
	}
	if body[4] != snapshotVersion {
		return bad(fmt.Sprintf("unsupported version %d", body[4]))
	}
	n := binary.LittleEndian.Uint64(body[29:37])
	if uint64(len(body)-snapshotFixed) != n {
		return bad("length mismatch")
	}
	r := snapshotRecord{
		snap: raft.Snapshot{
			LastIncludedIndex: binary.LittleEndian.Uint64(body[5:13]),
			LastIncludedTerm:  binary.LittleEndian.Uint64(body[13:21]),
		},
		walSeq: binary.LittleEndian.Uint64(body[21:29]),
	}
	if n > 0 {
		r.snap.Data = append([]byte(nil), body[snapshotFixed:]...)
	}
	if r.snap.LastIncludedIndex == 0 {
		return bad("snapshot at index 0")
	}
	return r, nil
}

// loadSnapshotFile reads dir/snapshot. exists is false if there is none.
func loadSnapshotFile(dir string) (r snapshotRecord, exists bool, err error) {
	b, err := os.ReadFile(filepath.Join(dir, snapshotFile))
	if errors.Is(err, fs.ErrNotExist) {
		return snapshotRecord{}, false, nil
	}
	if err != nil {
		return snapshotRecord{}, false, fmt.Errorf("storage: read snapshot: %w", err)
	}
	r, err = decodeSnapshot(b)
	return r, true, err
}
