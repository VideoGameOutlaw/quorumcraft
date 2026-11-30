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

const snapshotMagic = "QSN2"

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

// Snapshot file layout: magic(4) crc(4) index(8) term(8) confLen(4) conf data.
// The checksum covers everything after itself.
const snapshotHeader = 28

func writeSnapshot(dir string, snap raft.Snapshot) error {
	conf, err := json.Marshal(snap.Conf)
	if err != nil {
		return err
	}
	buf := make([]byte, snapshotHeader, snapshotHeader+len(conf)+len(snap.Data))
	copy(buf[0:4], snapshotMagic)
	binary.LittleEndian.PutUint64(buf[8:16], uint64(snap.Index))
	binary.LittleEndian.PutUint64(buf[16:24], uint64(snap.Term))
	binary.LittleEndian.PutUint32(buf[24:28], uint32(len(conf)))
	buf = append(append(buf, conf...), snap.Data...)
	binary.LittleEndian.PutUint32(buf[4:8], crc32.Checksum(buf[8:], castagnoli))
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
	if len(b) < snapshotHeader || string(b[0:4]) != snapshotMagic {
		return raft.Snapshot{}, false, fmt.Errorf("bad snapshot header")
	}
	if crc32.Checksum(b[8:], castagnoli) != binary.LittleEndian.Uint32(b[4:8]) {
		return raft.Snapshot{}, false, fmt.Errorf("snapshot checksum mismatch")
	}
	snap := raft.Snapshot{
		Index: raft.Index(binary.LittleEndian.Uint64(b[8:16])),
		Term:  raft.Term(binary.LittleEndian.Uint64(b[16:24])),
	}
	n := int(binary.LittleEndian.Uint32(b[24:28]))
	if n > len(b)-snapshotHeader {
		return raft.Snapshot{}, false, fmt.Errorf("bad snapshot header")
	}
	if err := json.Unmarshal(b[snapshotHeader:snapshotHeader+n], &snap.Conf); err != nil {
		return raft.Snapshot{}, false, fmt.Errorf("snapshot configuration: %w", err)
	}
	snap.Data = b[snapshotHeader+n:]
	return snap, true, nil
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
