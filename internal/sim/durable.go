package sim

import (
	"encoding/binary"
	"encoding/json"
	"fmt"

	"github.com/VideoGameOutlaw/quorumcraft/internal/raft"
	"github.com/VideoGameOutlaw/quorumcraft/internal/wal"
)

// durable is the simulated disk. It survives crashes; nothing else does.
type durable struct {
	hard     raft.HardState
	entries  []raft.Entry
	base     raft.Index
	baseTerm raft.Term
	snap     raft.Snapshot

	// The entries really live in the daemon's write-ahead log, on a directory in
	// memory that can fail or lose power at any operation. The fields above say
	// what that log has promised to hold.
	fs      *wal.MemFS
	w       *wal.WAL
	cutting raft.Index // a truncation from here failed part-way, 0 if none
}

func (d *durable) append(from raft.Index, entries []raft.Entry) {
	if len(entries) == 0 {
		return
	}
	last := d.base + raft.Index(len(d.entries))
	if from > last+1 {
		// Gap: ignore, storage would reject this write.
		return
	}
	if from <= last {
		cut := from - d.base - 1
		if cut < 0 {
			cut = 0
		}
		d.entries = d.entries[:cut]
	}
	d.entries = append(d.entries, entries...)
}

func (d *durable) compact(idx raft.Index, term raft.Term) {
	if idx <= d.base {
		return
	}
	if idx >= d.base+raft.Index(len(d.entries)) {
		d.base = idx
		d.baseTerm = term
		d.entries = nil
		return
	}
	drop := int(idx - d.base)
	d.entries = append([]raft.Entry(nil), d.entries[drop:]...)
	d.base = idx
	d.baseTerm = term
}

func (d *durable) truncate(from raft.Index) {
	if from <= d.base {
		d.entries = nil
		return
	}
	keep := int(from - d.base - 1)
	if keep < len(d.entries) {
		d.entries = d.entries[:keep]
	}
}

func (d *durable) last() raft.Index { return d.base + raft.Index(len(d.entries)) }

// has reports whether the entry at idx with this term is on disk, in the log or
// covered by the snapshot (whose prefix is committed).
func (d *durable) has(idx raft.Index, term raft.Term) bool {
	if idx <= d.base {
		return true
	}
	return idx <= d.last() && d.entries[idx-d.base-1].Term == term
}

// conf is the latest configuration on disk, read without the code under test:
// the last configuration entry, or else the snapshot's, or else the bootstrap.
func (d *durable) conf(bootstrap raft.Membership) raft.ConfState {
	for i := len(d.entries) - 1; i >= 0; i-- {
		if d.entries[i].Type != raft.EntryConfChange {
			continue
		}
		var cc struct {
			Final           bool
			Old, New, Learn []raft.NodeID
		}
		if json.Unmarshal(d.entries[i].Data, &cc) == nil {
			cs := raft.ConfState{Voters: cc.New, Learners: cc.Learn}
			if !cc.Final {
				cs.OldVoters = cc.Old
			}
			return cs
		}
	}
	if d.snap.Index > 0 {
		return d.snap.Conf
	}
	return raft.ConfState{Voters: bootstrap.Voters, Learners: bootstrap.Learners}
}

// walSegment keeps segments short so that rotation and compaction happen.
const walSegment = 600

func (d *durable) open(bug string) error {
	if d.fs == nil {
		d.fs = wal.NewMemFS()
	}
	w, err := wal.OpenFS(d.fs)
	if err != nil {
		return err
	}
	w.SetMaxSegmentSize(walSegment)
	if bug == "wal-truncate-rewrites" {
		w.PlantRewriteOnTruncate()
	}
	d.w = w
	return nil
}

// write carries out one persistence effect. The promises change only if all of
// it succeeded.
func (d *durable) write(e raft.Effect) error {
	switch e.Kind {
	case raft.EffectPersistHardState:
		if err := d.fs.Touch(); err != nil {
			return err
		}
		d.hard = e.HardState
	case raft.EffectPersistEntries:
		var batch []wal.Entry
		for i, ent := range e.Entries {
			data := binary.AppendUvarint([]byte{byte(ent.Type)}, uint64(ent.Term))
			batch = append(batch, wal.Entry{Index: uint64(e.From) + uint64(i), Data: append(data, ent.Data...)})
		}
		if err := d.w.AppendBatch(batch); err != nil {
			return err
		}
		if err := d.w.Sync(); err != nil {
			return err
		}
		d.append(e.From, e.Entries)
	case raft.EffectPersistTruncate:
		d.cutting = e.Index
		if err := d.w.Truncate(uint64(e.Index)); err != nil {
			return err
		}
		d.cutting = 0
		d.truncate(e.Index)
	case raft.EffectPersistSnapshot:
		if err := d.fs.Touch(); err != nil {
			return err
		}
		d.snap = e.Snapshot
		d.compact(e.Snapshot.Index, e.Snapshot.Term)
		return d.w.Compact(uint64(e.Snapshot.Index))
	}
	return nil
}

// recover reopens the log after a crash, checks that it kept every promise, and
// adopts what it holds.
func (d *durable) recover(bug string) error {
	if err := d.open(bug); err != nil {
		return err
	}
	records, err := d.w.ReadAll()
	if err != nil {
		return err
	}
	var entries []raft.Entry
	for _, r := range records {
		if r.Index <= uint64(d.base) {
			continue
		}
		if want := uint64(d.base) + uint64(len(entries)) + 1; r.Index != want {
			return fmt.Errorf("log continues at index %d, want %d", r.Index, want)
		}
		term, n := binary.Uvarint(r.Data[1:])
		entries = append(entries, raft.Entry{Type: raft.EntryType(r.Data[0]), Term: raft.Term(term), Data: r.Data[1+n:]})
	}
	for i, e := range d.entries {
		idx := d.base + raft.Index(i) + 1
		if d.cutting != 0 && idx >= d.cutting {
			break
		}
		if i >= len(entries) || !sameEntry(entries[i], e) {
			return fmt.Errorf("durable entry %d is gone", idx)
		}
	}
	d.entries, d.cutting = entries, 0
	return nil
}
