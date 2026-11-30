// Package wal implements a checksummed, segmented write-ahead log.
//
// Record layout (little endian):
//
//	uint32 length | uint32 crc32c(data) | uint64 index | data
//
// A record is only valid if it is completely present and its checksum matches.
// Recovery truncates a torn or corrupt tail at the last valid record, which is
// exactly the behaviour a Raft log needs after a crash mid-write.
package wal

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
)

const (
	ext            = ".seg"
	headerSize     = 16
	defaultMaxSize = 4 << 20 // 4 MiB
)

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// Entry is one durable record, normally a Raft log entry.
type Entry struct {
	Index uint64
	Data  []byte
}

// WAL is a segmented append-only log. The zero value is not usable; call Create
// or Open.
type WAL struct {
	mu       sync.Mutex
	dir      string
	maxSize  int64
	segments []*segment
	active   *segment
	lastIdx  uint64
	firstIdx uint64
	readOnly bool
}

type segment struct {
	f    *os.File
	path string
	base uint64 // index of the first record in this segment
	size int64
}

// Create makes (or opens) a WAL in dir.
func Create(dir string) (*WAL, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	w := &WAL{dir: dir, maxSize: defaultMaxSize}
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
		return nil, err
	}
	return w, nil
}

// Open opens an existing WAL, creating it if necessary.
func Open(dir string) (*WAL, error) { return Create(dir) }

func (w *WAL) loadSegments() ([]*segment, error) {
	ents, err := os.ReadDir(w.dir)
	if err != nil {
		return nil, err
	}
	var paths []string
	for _, e := range ents {
		if !e.IsDir() && strings.HasSuffix(e.Name(), ext) {
			paths = append(paths, filepath.Join(w.dir, e.Name()))
		}
	}
	sort.Strings(paths)
	var segs []*segment
	for _, p := range paths {
		base, err := parseName(filepath.Base(p))
		if err != nil {
			return nil, err
		}
		f, err := os.OpenFile(p, os.O_RDWR, 0o644)
		if err != nil {
			return nil, err
		}
		fi, _ := f.Stat()
		var size int64
		if fi != nil {
			size = fi.Size()
		}
		segs = append(segs, &segment{f: f, path: p, base: base, size: size})
	}
	return segs, nil
}

func parseName(name string) (uint64, error) {
	name = strings.TrimSuffix(name, ext)
	return strconv.ParseUint(name, 16, 64)
}

func (w *WAL) newSegment(base uint64) (*segment, error) {
	name := fmt.Sprintf("%016x%s", base, ext)
	path := filepath.Join(w.dir, name)
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o644)
	if err != nil {
		return nil, err
	}
	return &segment{f: f, path: path, base: base}, nil
}

// recover scans every segment, truncating any torn or corrupt tail.
func (w *WAL) recover() error {
	for i, seg := range w.segments {
		last, valid, err := scan(seg.f, seg.size)
		if err != nil {
			return err
		}
		if valid < seg.size {
			if err := seg.f.Truncate(valid); err != nil {
				return err
			}
			seg.size = valid
		}
		if last != 0 {
			w.lastIdx = last
		}
		if i == len(w.segments)-1 && valid < seg.size {
			// Torn tail on the active segment only.
		}
	}
	if w.lastIdx == 0 {
		// Empty WAL: leave firstIdx at the first segment base.
	}
	return nil
}

// scan returns the last index and the length of the valid prefix.
func scan(f *os.File, size int64) (uint64, int64, error) {
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return 0, 0, err
	}
	var last uint64
	var pos int64
	hdr := make([]byte, headerSize)
	var prev uint64
	for {
		if pos+headerSize > size {
			return last, pos, nil
		}
		if _, err := io.ReadFull(f, hdr); err != nil {
			return last, pos, nil
		}
		n := binary.LittleEndian.Uint32(hdr[0:4])
		crc := binary.LittleEndian.Uint32(hdr[4:8])
		idx := binary.LittleEndian.Uint64(hdr[8:16])
		if n > 1<<28 || idx == 0 || (prev != 0 && idx <= prev) {
			return last, pos, nil
		}
		if pos+headerSize+int64(n) > size {
			return last, pos, nil
		}
		data := make([]byte, n)
		if _, err := io.ReadFull(f, data); err != nil {
			return last, pos, nil
		}
		if crc32.Checksum(data, castagnoli) != crc {
			return last, pos, nil
		}
		last = idx
		prev = idx
		pos += headerSize + int64(n)
	}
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
		seg, err := w.newSegment(e.Index)
		if err != nil {
			return err
		}
		w.segments = append(w.segments, seg)
		w.active = seg
	}
	buf := make([]byte, headerSize+len(e.Data))
	binary.LittleEndian.PutUint32(buf[0:4], uint32(len(e.Data)))
	binary.LittleEndian.PutUint32(buf[4:8], crc32.Checksum(e.Data, castagnoli))
	binary.LittleEndian.PutUint64(buf[8:16], e.Index)
	copy(buf[headerSize:], e.Data)
	if _, err := w.active.f.Write(buf); err != nil {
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

// Sync fsyncs every segment that may hold unflushed data.
func (w *WAL) Sync() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, seg := range w.segments {
		if err := seg.f.Sync(); err != nil {
			return err
		}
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
	if _, err := seg.f.Seek(0, io.SeekStart); err != nil {
		return nil, err
	}
	var out []Entry
	hdr := make([]byte, headerSize)
	for {
		if _, err := io.ReadFull(seg.f, hdr); err != nil {
			return out, nil
		}
		n := binary.LittleEndian.Uint32(hdr[0:4])
		crc := binary.LittleEndian.Uint32(hdr[4:8])
		idx := binary.LittleEndian.Uint64(hdr[8:16])
		data := make([]byte, n)
		if _, err := io.ReadFull(seg.f, data); err != nil {
			return out, nil
		}
		if crc32.Checksum(data, castagnoli) != crc {
			return out, fmt.Errorf("wal: checksum mismatch at index %d", idx)
		}
		out = append(out, Entry{Index: idx, Data: data})
	}
}

// Truncate removes every entry with index >= from. It is used when a follower
// overwrites a conflicting log suffix.
func (w *WAL) Truncate(from uint64) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if from > w.lastIdx {
		return nil
	}
	// Drop whole segments that start at or after from.
	keep := w.segments[:0]
	for _, seg := range w.segments {
		if seg.base >= from && seg != w.segments[0] {
			seg.f.Close()
			os.Remove(seg.path)
			continue
		}
		keep = append(keep, seg)
	}
	w.segments = keep
	seg := w.segments[len(w.segments)-1]
	// Rebuild the tail segment, keeping only entries < from.
	entries, err := readSegment(seg)
	if err != nil && len(entries) == 0 {
		return err
	}
	if err := seg.f.Truncate(0); err != nil {
		return err
	}
	if _, err := seg.f.Seek(0, io.SeekStart); err != nil {
		return err
	}
	seg.size = 0
	w.active = seg
	w.lastIdx = seg.base - 1
	w.firstIdx = w.segments[0].base
	for _, e := range entries {
		if e.Index >= from {
			break
		}
		if e.Index <= w.lastIdx {
			continue
		}
		if err := w.appendLocked(e); err != nil {
			return err
		}
	}
	return nil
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
		os.Remove(seg.path)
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
