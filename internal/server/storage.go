package server

import (
	"encoding/binary"
	"encoding/json"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"

	"github.com/VideoGameOutlaw/quorumcraft/internal/raft"
)

const snapshotMagic = "QSNP"

type diskHard struct {
	Term     raft.Term   `json:"term"`
	VotedFor raft.NodeID `json:"voted_for"`
}

func writeHardState(dir string, hs raft.HardState) error {
	b, _ := json.Marshal(diskHard{Term: hs.Term, VotedFor: hs.VotedFor})
	return writeFileAtomic(filepath.Join(dir, "hardstate"), b)
}

func readHardState(dir string) (raft.HardState, bool, error) {
	b, err := os.ReadFile(filepath.Join(dir, "hardstate"))
	if os.IsNotExist(err) {
		return raft.HardState{}, false, nil
	}
	if err != nil {
		return raft.HardState{}, false, err
	}
	var d diskHard
	if err := json.Unmarshal(b, &d); err != nil {
		return raft.HardState{}, false, err
	}
	return raft.HardState{Term: d.Term, VotedFor: d.VotedFor}, true, nil
}

func writeSnapshot(dir string, snap raft.Snapshot) error {
	// layout: magic(4) index(8) term(8) crc(4) data
	buf := make([]byte, 24+len(snap.Data))
	copy(buf[0:4], snapshotMagic)
	binary.LittleEndian.PutUint64(buf[4:12], uint64(snap.Index))
	binary.LittleEndian.PutUint64(buf[12:20], uint64(snap.Term))
	binary.LittleEndian.PutUint32(buf[20:24], crc32.Checksum(snap.Data, castagnoli))
	copy(buf[24:], snap.Data)
	return writeFileAtomic(filepath.Join(dir, "snapshot"), buf)
}

func readSnapshot(dir string) (raft.Snapshot, bool, error) {
	b, err := os.ReadFile(filepath.Join(dir, "snapshot"))
	if os.IsNotExist(err) {
		return raft.Snapshot{}, false, nil
	}
	if err != nil {
		return raft.Snapshot{}, false, err
	}
	if len(b) < 24 || string(b[0:4]) != snapshotMagic {
		return raft.Snapshot{}, false, fmt.Errorf("bad snapshot header")
	}
	index := raft.Index(binary.LittleEndian.Uint64(b[4:12]))
	term := raft.Term(binary.LittleEndian.Uint64(b[12:20]))
	crc := binary.LittleEndian.Uint32(b[20:24])
	data := b[24:]
	if crc32.Checksum(data, castagnoli) != crc {
		return raft.Snapshot{}, false, fmt.Errorf("snapshot checksum mismatch")
	}
	return raft.Snapshot{Index: index, Term: term, Data: data}, true, nil
}

func writeFileAtomic(path string, data []byte) error {
	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, ".tmp-*")
	if err != nil {
		return err
	}
	name := tmp.Name()
	defer os.Remove(name)
	if _, err := tmp.Write(data); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(name, path); err != nil {
		return err
	}
	return syncDir(dir)
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}
