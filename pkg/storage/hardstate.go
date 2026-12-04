package storage

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"strings"

	"github.com/shivansh023023/Distributed-Key-Value-Store-with-Chaos-Testing/pkg/raft"
)

// On-disk HardState record (docs/ARCHITECTURE.md §4.2), little-endian:
//
//	offset  size  field
//	0       4     magic "KVHS"
//	4       1     version (=1)
//	5       8     currentTerm
//	13      2     votedForLen
//	15      n     votedFor (n = 0 means None)
//	15+n    4     crc32c over bytes [0, 15+n)
const (
	hardStateFile    = "hardstate"
	hardStateMagic   = "KVHS"
	hardStateVersion = 1
	hardStateFixed   = 4 + 1 + 8 + 2 // bytes before votedFor
	tmpSuffix        = ".tmp"
)

// castagnoli is the CRC32C table. Go uses the SSE4.2 / ARMv8 CRC
// instructions for it when the CPU has them.
var castagnoli = crc32.MakeTable(crc32.Castagnoli)

func encodeHardState(hs raft.HardState) ([]byte, error) {
	if len(hs.VotedFor) > math.MaxUint16 {
		return nil, fmt.Errorf("storage: VotedFor is %d bytes, max %d", len(hs.VotedFor), math.MaxUint16)
	}
	b := make([]byte, 0, hardStateFixed+len(hs.VotedFor)+4)
	b = append(b, hardStateMagic...)
	b = append(b, hardStateVersion)
	b = binary.LittleEndian.AppendUint64(b, hs.CurrentTerm)
	b = binary.LittleEndian.AppendUint16(b, uint16(len(hs.VotedFor)))
	b = append(b, hs.VotedFor...)
	return binary.LittleEndian.AppendUint32(b, crc32.Checksum(b, castagnoli)), nil
}

func decodeHardState(b []byte) (raft.HardState, error) {
	bad := func(why string) (raft.HardState, error) {
		return raft.HardState{}, fmt.Errorf("%w: %s: %s", ErrCorrupt, hardStateFile, why)
	}
	if len(b) < hardStateFixed+4 {
		return bad(fmt.Sprintf("%d bytes is too short", len(b)))
	}
	// Verify the checksum before trusting any field, including the length.
	body, sum := b[:len(b)-4], binary.LittleEndian.Uint32(b[len(b)-4:])
	if crc32.Checksum(body, castagnoli) != sum {
		return bad("checksum mismatch")
	}
	if string(body[:4]) != hardStateMagic {
		return bad("bad magic")
	}
	if body[4] != hardStateVersion {
		return bad(fmt.Sprintf("unsupported version %d", body[4]))
	}
	n := int(binary.LittleEndian.Uint16(body[13:15]))
	if len(body) != hardStateFixed+n {
		return bad("length mismatch")
	}
	return raft.HardState{
		CurrentTerm: binary.LittleEndian.Uint64(body[5:13]),
		VotedFor:    raft.NodeID(body[hardStateFixed:]),
	}, nil
}

// loadHardState reads dir/hardstate. exists is false if the file does not
// exist, which is normal for a brand-new node.
func loadHardState(dir string) (hs raft.HardState, exists bool, err error) {
	b, err := os.ReadFile(filepath.Join(dir, hardStateFile))
	if errors.Is(err, fs.ErrNotExist) {
		return raft.HardState{}, false, nil
	}
	if err != nil {
		return raft.HardState{}, false, fmt.Errorf("storage: read hard state: %w", err)
	}
	hs, err = decodeHardState(b)
	return hs, true, err
}

func saveHardState(dir string, hs raft.HardState) error {
	b, err := encodeHardState(hs)
	if err != nil {
		return err
	}
	return writeFileAtomic(dir, hardStateFile, b)
}

// writeFileAtomic replaces dir/name with data such that, after a crash at
// any point, the file holds either its old contents or the new contents,
// never a mix:
//
//  1. write data to name.tmp and fsync it: the new bytes are durable;
//  2. rename name.tmp to name: atomic replacement on POSIX;
//  3. fsync dir: the rename itself is durable.
//
// Without step 3, a power loss can undo the rename after we have already
// reported success, and the old value comes back.
func writeFileAtomic(dir, name string, data []byte) error {
	tmp := filepath.Join(dir, name+tmpSuffix)
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return fmt.Errorf("storage: create %s: %w", tmp, err)
	}
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		return fmt.Errorf("storage: write %s: %w", tmp, err)
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return fmt.Errorf("storage: fsync %s: %w", tmp, err)
	}
	if err := f.Close(); err != nil {
		return fmt.Errorf("storage: close %s: %w", tmp, err)
	}
	if err := os.Rename(tmp, filepath.Join(dir, name)); err != nil {
		return fmt.Errorf("storage: rename %s: %w", tmp, err)
	}
	return syncDir(dir)
}

// syncDir fsyncs a directory, making creations, renames, and deletions of
// its entries durable.
func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return fmt.Errorf("storage: open dir %s: %w", dir, err)
	}
	defer d.Close()
	if err := d.Sync(); err != nil {
		return fmt.Errorf("storage: fsync dir %s: %w", dir, err)
	}
	return nil
}

// removeTempFiles deletes leftover *.tmp files in dir. They are the debris
// of a write that crashed before its rename, so they were never committed.
func removeTempFiles(dir string) error {
	ents, err := os.ReadDir(dir)
	if err != nil {
		return fmt.Errorf("storage: read dir %s: %w", dir, err)
	}
	removed := false
	for _, e := range ents {
		if e.Type().IsRegular() && strings.HasSuffix(e.Name(), tmpSuffix) {
			if err := os.Remove(filepath.Join(dir, e.Name())); err != nil {
				return fmt.Errorf("storage: remove %s: %w", e.Name(), err)
			}
			removed = true
		}
	}
	if removed {
		return syncDir(dir)
	}
	return nil
}
