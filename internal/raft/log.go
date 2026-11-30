package raft

import "fmt"

// EntryType distinguishes normal client commands from protocol bookkeeping.
type EntryType uint8

const (
	EntryNormal     EntryType = iota
	EntryConfChange           // joint-consensus membership transition
	EntryNoop                 // appended by a new leader to commit its term
)

// Entry is a single replicated log entry.
type Entry struct {
	Term Term
	Type EntryType
	Data []byte
}

func (e Entry) String() string {
	return fmt.Sprintf("{%d %d}", e.Term, e.Type)
}

// Log is a Raft log anchored on a snapshot. Entries before baseIndex have been
// compacted into the snapshot. The entry at position baseIndex+1 is stored at
// entries[0].
type Log struct {
	baseIndex Index
	baseTerm  Term
	entries   []Entry
	version   uint64 // bumped by every change
}

// BaseIndex is the snapshot index; entries before it are gone.
func (l *Log) BaseIndex() Index { return l.baseIndex }

// BaseTerm is the term of the snapshot entry.
func (l *Log) BaseTerm() Term { return l.baseTerm }

// FirstIndex is the index of the first entry still in the log.
func (l *Log) FirstIndex() Index { return l.baseIndex + 1 }

// LastIndex is the index of the last entry in the log (baseIndex if empty).
func (l *Log) LastIndex() Index { return l.baseIndex + Index(len(l.entries)) }

// LastTerm is the term of the last entry (baseTerm if empty).
func (l *Log) LastTerm() Term {
	if len(l.entries) == 0 {
		return l.baseTerm
	}
	return l.entries[len(l.entries)-1].Term
}

// TermAt returns the term of the entry at index i, or 0 if i is outside the log.
func (l *Log) TermAt(i Index) Term {
	if i == l.baseIndex {
		return l.baseTerm
	}
	if i < l.baseIndex || i > l.LastIndex() {
		return 0
	}
	return l.entries[i-l.baseIndex-1].Term
}

// At returns the entry at index i and whether it exists.
func (l *Log) At(i Index) (Entry, bool) {
	if i <= l.baseIndex || i > l.LastIndex() {
		return Entry{}, false
	}
	return l.entries[i-l.baseIndex-1], true
}

// Slice returns entries in [lo, hi] inclusive, clipped to the log range.
func (l *Log) Slice(lo, hi Index) []Entry {
	if lo <= l.baseIndex {
		lo = l.baseIndex + 1
	}
	if hi > l.LastIndex() {
		hi = l.LastIndex()
	}
	if lo > hi {
		return nil
	}
	start := lo - l.baseIndex - 1
	end := hi - l.baseIndex
	out := make([]Entry, end-start)
	copy(out, l.entries[start:end])
	return out
}

// Append adds entries after the last index.
func (l *Log) Append(entries ...Entry) {
	l.version++
	l.entries = append(l.entries, entries...)
}

// Truncate removes every entry at or after index from.
func (l *Log) Truncate(from Index) {
	l.version++
	if from <= l.baseIndex {
		l.entries = nil
		return
	}
	keep := int(from - l.baseIndex - 1)
	if keep < len(l.entries) {
		l.entries = l.entries[:keep]
	}
}

// Restore replaces the log with a snapshot (discarding all entries).
func (l *Log) Restore(s Snapshot) {
	l.version++
	l.baseIndex = s.Index
	l.baseTerm = s.Term
	l.entries = nil
}

// Compact discards entries through idx while keeping any suffix, which is what
// a locally created snapshot needs (unlike Restore, which supersedes the log).
func (l *Log) Compact(idx Index, term Term) {
	l.version++
	if idx <= l.baseIndex {
		return
	}
	if idx >= l.LastIndex() {
		l.baseIndex = idx
		l.baseTerm = term
		l.entries = nil
		return
	}
	drop := int(idx - l.baseIndex)
	l.entries = append([]Entry(nil), l.entries[drop:]...)
	l.baseIndex = idx
	l.baseTerm = term
}

// UpToDate reports whether a candidate whose last entry is (lastIndex,lastTerm)
// has a log at least as up to date as this one, per Raft section 5.4.1.
func (l *Log) UpToDate(lastIndex Index, lastTerm Term) bool {
	myTerm := l.LastTerm()
	if lastTerm != myTerm {
		return lastTerm > myTerm
	}
	return lastIndex >= l.LastIndex()
}

// Version changes whenever the log does, so callers can cache derived facts.
func (l *Log) Version() uint64 { return l.version }

// Clone returns an independent copy of the log.
func (l *Log) Clone() Log {
	cp := Log{baseIndex: l.baseIndex, baseTerm: l.baseTerm}
	cp.entries = make([]Entry, len(l.entries))
	copy(cp.entries, l.entries)
	return cp
}
