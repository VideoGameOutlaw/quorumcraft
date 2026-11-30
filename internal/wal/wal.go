// Package wal implements a checksummed, segmented write-ahead log.
//
// Record layout (little endian):
//
//	uint32 length | uint32 crc32c(rest of header, data) | uint64 index | uint64 synced | data
//
// synced is the length of the segment prefix that was known to be durable when
// the record was written. Recovery uses it to tell two kinds of damage apart. A
// bad record at the tail is a write that a crash interrupted: it was never
// acknowledged and is removed. A bad record that a later record names as already
// synced, or one in a segment that is not the last, held acknowledged entries;
// removing it would break a promise Raft has made, so Open refuses with
// ErrCorrupt.
package wal

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
)

const (
	ext            = ".seg"
	headerSize     = 24
	maxRecord      = 1 << 28
	defaultMaxSize = 4 << 20 // 4 MiB
)

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// ErrCorrupt reports damage to records that had been made durable.
var ErrCorrupt = errors.New("wal: corrupt record in the durable part of the log")

// Entry is one durable record, normally a Raft log entry.
type Entry struct {
	Index uint64
	Data  []byte
}

// WAL is a segmented append-only log. The zero value is not usable; call Create
// or Open.
type WAL struct {
	mu       sync.Mutex
	fs       FS
	maxSize  int64
	segments []*segment
	active   *segment
	lastIdx  uint64
	firstIdx uint64

	rewriteOnTruncate bool
}

type segment struct {
	f    File
	name string
	base uint64 // index of the first record in this segment
	size int64

	synced int64 // durable prefix
}

// Create makes (or opens) a WAL in dir.
func Create(dir string) (*WAL, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	if err := SyncDir(filepath.Dir(dir)); err != nil {
		return nil, err
	}
	return OpenFS(osFS{dir})
}

// Open opens an existing WAL, creating it if necessary.
func Open(dir string) (*WAL, error) { return Create(dir) }

// OpenFS opens the WAL in a directory, creating it if it is empty.
func OpenFS(fs FS) (*WAL, error) {
	w := &WAL{fs: fs, maxSize: defaultMaxSize}
	segs, err := w.loadSegments()
	if err != nil {
		return nil, err
	}
	if len(segs) == 0 {
		seg, err := w.newSegment(1)
		if err != nil {
			return nil, err
		}
		w.segments = []*segment{seg}
		w.active = seg
		w.firstIdx = 1
		return w, nil
	}
	w.segments = segs
	w.active = segs[len(segs)-1]
	w.firstIdx = segs[0].base
	if err := w.recover(); err != nil {
		w.Close()
		return nil, err
	}
	return w, nil
}

func (w *WAL) loadSegments() ([]*segment, error) {
	names, err := w.fs.List()
	if err != nil {
		return nil, err
	}
	sort.Strings(names)
	var segs []*segment
	for _, name := range names {
		if !strings.HasSuffix(name, ext) {
			continue
		}
		base, err := parseName(name)
		if err != nil {
			return nil, err
		}
		f, size, err := w.fs.Open(name)
		if err != nil {
			return nil, err
		}
		segs = append(segs, &segment{f: f, name: name, base: base, size: size})
	}
	return segs, nil
}

func parseName(name string) (uint64, error) {
	name = strings.TrimSuffix(name, ext)
	return strconv.ParseUint(name, 16, 64)
}

func (w *WAL) newSegment(base uint64) (*segment, error) {
	name := fmt.Sprintf("%016x%s", base, ext)
	f, err := w.fs.Create(name)
	if err != nil {
		return nil, err
	}
	// Without this a crash could lose the whole file, synced data included.
	if err := w.fs.SyncDir(); err != nil {
		f.Close()
		return nil, err
	}
	return &segment{f: f, name: name, base: base}, nil
}

// recover scans every segment, removes a torn tail, and refuses anything worse.
func (w *WAL) recover() error {
	// A removal that a killed process did not get to sync must not come undone
	// after new entries have taken the place of the removed ones.
	if err := w.fs.SyncDir(); err != nil {
		return err
	}
	var prev uint64
	for i, seg := range w.segments {
		buf := make([]byte, seg.size)
		if _, err := seg.f.ReadAt(buf, 0); err != nil && seg.size > 0 {
			return err
		}
		var entries []Entry
		pos := int64(0)
		for pos < int64(len(buf)) {
			e, _, n, ok := parseRecord(buf[pos:])
			if !ok || (prev != 0 && e.Index <= prev) {
				break
			}
			entries = append(entries, e)
			prev = e.Index
			pos += n
		}
		if pos < int64(len(buf)) {
			if i != len(w.segments)-1 {
				return fmt.Errorf("%w: %s offset %d", ErrCorrupt, seg.name, pos)
			}
			if at := syncedBeyond(buf, pos); at >= 0 {
				return fmt.Errorf("%w: %s offset %d (a record at %d follows it)", ErrCorrupt, seg.name, pos, at)
			}
			if err := seg.f.Truncate(pos); err != nil {
				return err
			}
		}
		seg.size = pos
		// The prefix may have survived in the page cache only (a killed process),
		// so it counts as durable once synced here.
		if err := seg.f.Sync(); err != nil {
			return err
		}
		seg.synced = pos
		if len(entries) > 0 {
			w.lastIdx = entries[len(entries)-1].Index
		}
	}
	return nil
}

// syncedBeyond looks for an intact record after the damage at pos which was
// written when the damaged bytes were already durable. It returns its offset,
// or -1.
func syncedBeyond(buf []byte, pos int64) int64 {
	for at := pos + 1; at+headerSize <= int64(len(buf)); at++ {
		if _, synced, _, ok := parseRecord(buf[at:]); ok && synced > pos && synced <= at {
			return at
		}
	}
	return -1
}

// parseRecord decodes the record at the start of b.
func parseRecord(b []byte) (e Entry, synced, size int64, ok bool) {
	if len(b) < headerSize {
		return e, 0, 0, false
	}
	n := int64(binary.LittleEndian.Uint32(b[0:4]))
	e.Index = binary.LittleEndian.Uint64(b[8:16])
	synced = int64(binary.LittleEndian.Uint64(b[16:24]))
	if n > maxRecord || e.Index == 0 || synced < 0 || headerSize+n > int64(len(b)) {
		return e, 0, 0, false
	}
	if recordCRC(b[:headerSize+n]) != binary.LittleEndian.Uint32(b[4:8]) {
		return e, 0, 0, false
	}
	e.Data = append([]byte(nil), b[headerSize:headerSize+n]...)
	return e, synced, headerSize + n, true
}

// recordCRC covers the length, the index and the synced mark as well as the data.
func recordCRC(rec []byte) uint32 {
	crc := crc32.Checksum(rec[0:4], castagnoli)
	return crc32.Update(crc, castagnoli, rec[8:])
}

// Append writes an entry. Call Sync for durability.
func (w *WAL) Append(e Entry) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.appendLocked(e)
}

func (w *WAL) appendLocked(e Entry) error {
	if e.Index == 0 {
		return fmt.Errorf("wal: index 0 is reserved")
	}
	if e.Index <= w.lastIdx {
		return fmt.Errorf("wal: index %d not greater than last %d", e.Index, w.lastIdx)
	}
	if w.active.size >= w.maxSize {
		// Recovery trusts every segment but the last, so the old one has to be
		// durable before the new one exists.
		if err := w.syncLocked(); err != nil {
			return err
		}
		seg, err := w.newSegment(e.Index)
		if err != nil {
			return err
		}
		w.segments = append(w.segments, seg)
		w.active = seg
	}
	if int64(len(e.Data)) > maxRecord {
		return fmt.Errorf("wal: record of %d bytes is too large", len(e.Data))
	}
	buf := make([]byte, headerSize+len(e.Data))
	binary.LittleEndian.PutUint32(buf[0:4], uint32(len(e.Data)))
	binary.LittleEndian.PutUint64(buf[8:16], e.Index)
	binary.LittleEndian.PutUint64(buf[16:24], uint64(w.active.synced))
	copy(buf[headerSize:], e.Data)
	binary.LittleEndian.PutUint32(buf[4:8], recordCRC(buf))
	if _, err := w.active.f.WriteAt(buf, w.active.size); err != nil {
		return err
	}
	w.active.size += int64(len(buf))
	w.lastIdx = e.Index
	if w.firstIdx == 0 || e.Index < w.firstIdx {
		w.firstIdx = e.Index
	}
	return nil
}

// AppendBatch writes several entries atomically from the caller's point of view
// (one mutex acquisition) but does not fsync.
func (w *WAL) AppendBatch(entries []Entry) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, e := range entries {
		if err := w.appendLocked(e); err != nil {
			return err
		}
	}
	return nil
}

// Sync makes everything appended so far durable.
func (w *WAL) Sync() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.syncLocked()
}

func (w *WAL) syncLocked() error {
	for _, seg := range w.segments {
		if seg.synced == seg.size {
			continue
		}
		if err := seg.f.Sync(); err != nil {
			return err
		}
		seg.synced = seg.size
	}
	return nil
}

// ReadAll returns every valid entry in order.
func (w *WAL) ReadAll() ([]Entry, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	var out []Entry
	for _, seg := range w.segments {
		entries, err := readSegment(seg)
		if err != nil {
			return nil, err
		}
		out = append(out, entries...)
	}
	return out, nil
}

// ReadFrom returns entries with index >= idx.
func (w *WAL) ReadFrom(idx uint64) ([]Entry, error) {
	all, err := w.ReadAll()
	if err != nil {
		return nil, err
	}
	i := sort.Search(len(all), func(i int) bool { return all[i].Index >= idx })
	return all[i:], nil
}

func readSegment(seg *segment) ([]Entry, error) {
	out, _, err := readUntil(seg, 0)
	return out, err
}

// readUntil returns the entries with index < stop (all of them if stop is 0) and
// the offset at which they end.
func readUntil(seg *segment, stop uint64) ([]Entry, int64, error) {
	buf := make([]byte, seg.size)
	if _, err := seg.f.ReadAt(buf, 0); err != nil && seg.size > 0 {
		return nil, 0, err
	}
	var out []Entry
	pos := int64(0)
	for pos < seg.size {
		e, _, n, ok := parseRecord(buf[pos:])
		if !ok {
			return out, pos, fmt.Errorf("%w: %s offset %d", ErrCorrupt, seg.name, pos)
		}
		if stop != 0 && e.Index >= stop {
			break
		}
		out = append(out, e)
		pos += n
	}
	return out, pos, nil
}

// Truncate removes every entry with index >= from and makes the removal durable.
// It is used when a follower overwrites a conflicting log suffix. Retained
// entries are never rewritten, so a crash at any point keeps all of them.
func (w *WAL) Truncate(from uint64) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if from > w.lastIdx || from == 0 {
		return nil
	}
	// Drop whole segments from the end, so that a crash leaves a prefix.
	removed := false
	for len(w.segments) > 1 {
		seg := w.segments[len(w.segments)-1]
		if seg.base < from {
			break
		}
		seg.f.Close()
		if err := w.fs.Remove(seg.name); err != nil {
			return err
		}
		w.segments = w.segments[:len(w.segments)-1]
		removed = true
	}
	if removed {
		if err := w.fs.SyncDir(); err != nil {
			return err
		}
	}
	seg := w.segments[len(w.segments)-1]
	w.active = seg
	entries, pos, err := readUntil(seg, from)
	if err != nil {
		return err
	}
	if w.rewriteOnTruncate {
		return w.rewrite(seg, entries)
	}
	if err := seg.f.Truncate(pos); err != nil {
		return err
	}
	if err := seg.f.Sync(); err != nil {
		return err
	}
	seg.size, seg.synced = pos, pos
	if len(entries) > 0 {
		w.lastIdx = entries[len(entries)-1].Index
	} else {
		w.lastIdx = from - 1
	}
	return nil
}

// PlantRewriteOnTruncate restores the old, unsafe Truncate, which emptied the
// segment and wrote the retained entries again. The simulator must notice.
func (w *WAL) PlantRewriteOnTruncate() { w.rewriteOnTruncate = true }

func (w *WAL) rewrite(seg *segment, entries []Entry) error {
	if err := seg.f.Truncate(0); err != nil {
		return err
	}
	seg.size, seg.synced, w.lastIdx = 0, 0, seg.base-1
	for _, e := range entries {
		if err := w.appendLocked(e); err != nil {
			return err
		}
	}
	return w.syncLocked()
}

// Compact discards segments that lie entirely at or before idx.
func (w *WAL) Compact(idx uint64) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	for len(w.segments) > 1 {
		seg := w.segments[0]
		entries, err := readSegment(seg)
		if err != nil {
			return err
		}
		if len(entries) == 0 || entries[len(entries)-1].Index > idx {
			break
		}
		seg.f.Close()
		if err := w.fs.Remove(seg.name); err != nil {
			return err
		}
		if err := w.fs.SyncDir(); err != nil {
			return err
		}
		w.segments = w.segments[1:]
		w.firstIdx = w.segments[0].base
	}
	return nil
}

// SetMaxSegmentSize changes the rotation threshold (used by tests).
func (w *WAL) SetMaxSegmentSize(n int64) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if n > headerSize {
		w.maxSize = n
	}
}

// FirstIndex returns the first retained index (0 if empty).
func (w *WAL) FirstIndex() uint64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.firstIdx
}

// LastIndex returns the last appended index (0 if empty).
func (w *WAL) LastIndex() uint64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.lastIdx
}

// SyncDir fsyncs a directory, which is required after creating or renaming a
// file to make the directory entry durable.
func SyncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

// Close closes all segment files.
func (w *WAL) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	var firstErr error
	for _, seg := range w.segments {
		if err := seg.f.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	w.segments = nil
	return firstErr
}
