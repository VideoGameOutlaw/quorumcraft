package wal

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

func TestRoundTripAndReopen(t *testing.T) {
	dir := t.TempDir()
	w, err := Create(dir)
	if err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 100; i++ {
		if err := w.Append(Entry{Index: uint64(i), Data: []byte(fmt.Sprintf("value-%d", i))}); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Sync(); err != nil {
		t.Fatal(err)
	}
	if w.LastIndex() != 100 {
		t.Fatalf("last index = %d", w.LastIndex())
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	w2, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer w2.Close()
	entries, err := w2.ReadAll()
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 100 {
		t.Fatalf("got %d entries", len(entries))
	}
	for i, e := range entries {
		if e.Index != uint64(i+1) {
			t.Fatalf("entry %d index %d", i, e.Index)
		}
		if string(e.Data) != fmt.Sprintf("value-%d", i+1) {
			t.Fatalf("entry %d data %q", i, e.Data)
		}
	}
}

func TestTornTailRecovery(t *testing.T) {
	dir := t.TempDir()
	w, _ := Create(dir)
	for i := 1; i <= 3; i++ {
		w.Append(Entry{Index: uint64(i), Data: bytes.Repeat([]byte("x"), 32)})
	}
	w.Sync()
	w.Close()

	segs, _ := filepath.Glob(filepath.Join(dir, "*.seg"))
	if len(segs) != 1 {
		t.Fatalf("segments: %v", segs)
	}
	fi, _ := os.Stat(segs[0])
	if err := os.Truncate(segs[0], fi.Size()-7); err != nil {
		t.Fatal(err)
	}

	w2, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer w2.Close()
	entries, err := w2.ReadAll()
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 2 {
		t.Fatalf("torn tail should drop the last entry, got %d", len(entries))
	}
	if w2.LastIndex() != 2 {
		t.Fatalf("last index = %d", w2.LastIndex())
	}
	// The log must remain appendable after recovery.
	if err := w2.Append(Entry{Index: 3, Data: []byte("again")}); err != nil {
		t.Fatal(err)
	}
}

func TestCorruptRecordIsDiscarded(t *testing.T) {
	dir := t.TempDir()
	w, _ := Create(dir)
	w.Append(Entry{Index: 1, Data: []byte("one")})
	w.Append(Entry{Index: 2, Data: []byte("two")})
	w.Sync()
	w.Close()

	segs, _ := filepath.Glob(filepath.Join(dir, "*.seg"))
	f, _ := os.OpenFile(segs[0], os.O_RDWR, 0o644)
	fi, _ := f.Stat()
	// Flip a byte inside the second record's payload.
	f.WriteAt([]byte{0xff}, fi.Size()-2)
	f.Close()

	w2, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer w2.Close()
	entries, err := w2.ReadAll()
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 || string(entries[0].Data) != "one" {
		t.Fatalf("expected only the first record, got %+v", entries)
	}
}

func writeFour(t *testing.T, sync bool) (dir, seg string) {
	t.Helper()
	dir = t.TempDir()
	w, err := Create(dir)
	if err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 4; i++ {
		if err := w.Append(Entry{Index: uint64(i), Data: bytes.Repeat([]byte{byte(i)}, 40)}); err != nil {
			t.Fatal(err)
		}
		if sync {
			if err := w.Sync(); err != nil {
				t.Fatal(err)
			}
		}
	}
	w.Close()
	segs, _ := filepath.Glob(filepath.Join(dir, "*.seg"))
	return dir, segs[0]
}

func flip(t *testing.T, path string, off int64) {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	b[off] ^= 0x40
	if err := os.WriteFile(path, b, 0o644); err != nil {
		t.Fatal(err)
	}
}

// Damage to a synced record in the middle must not be mistaken for a torn tail:
// dropping it and everything after it would forget acknowledged entries. Every
// byte of the record is covered, the header included.
func TestDamageInTheDurablePartIsRefused(t *testing.T) {
	const rec = headerSize + 40
	for off := int64(rec); off < 2*rec; off++ {
		dir, seg := writeFour(t, true)
		flip(t, seg, off)
		if w, err := Open(dir); !errors.Is(err, ErrCorrupt) {
			if err == nil {
				w.Close()
			}
			t.Fatalf("flip at offset %d: err=%v", off, err)
		}
	}
}

// The same damage in a batch that was never synced is an interrupted write: the
// blocks of one batch can reach the disk in any order.
func TestDamageInAnUnsyncedBatchIsATornTail(t *testing.T) {
	dir, seg := writeFour(t, false)
	flip(t, seg, headerSize+40+5)
	w, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if w.LastIndex() != 1 {
		t.Fatalf("last index %d, want 1", w.LastIndex())
	}
}

func TestDamageInAnEarlierSegmentIsRefused(t *testing.T) {
	dir := t.TempDir()
	w, _ := Create(dir)
	w.SetMaxSegmentSize(200)
	for i := 1; i <= 20; i++ {
		w.Append(Entry{Index: uint64(i), Data: bytes.Repeat([]byte("y"), 40)})
	}
	w.Sync()
	w.Close()
	segs, _ := filepath.Glob(filepath.Join(dir, "*.seg"))
	if len(segs) < 3 {
		t.Fatalf("want several segments, got %d", len(segs))
	}
	fi, _ := os.Stat(segs[0])
	if err := os.Truncate(segs[0], fi.Size()-3); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(dir); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("err=%v", err)
	}
}

// Appending straight after recovery must continue at the truncation point. A
// file offset left past the torn bytes used to leave a hole, and the next open
// lost everything written after it.
func TestAppendAfterTornTailLeavesNoHole(t *testing.T) {
	dir, seg := writeFour(t, true)
	fi, _ := os.Stat(seg)
	os.Truncate(seg, fi.Size()-7)
	w, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Append(Entry{Index: 4, Data: []byte("again")}); err != nil {
		t.Fatal(err)
	}
	w.Sync()
	w.Close()
	w, err = Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if w.LastIndex() != 4 {
		t.Fatalf("last index %d, want 4", w.LastIndex())
	}
}

func TestTruncateAcrossSegmentsAndAppendBelow(t *testing.T) {
	dir := t.TempDir()
	w, _ := Create(dir)
	w.SetMaxSegmentSize(200)
	for i := 1; i <= 30; i++ {
		w.Append(Entry{Index: uint64(i), Data: bytes.Repeat([]byte{byte(i)}, 40)})
	}
	w.Sync()
	if err := w.Truncate(7); err != nil {
		t.Fatal(err)
	}
	if err := w.Append(Entry{Index: 7, Data: []byte("new")}); err != nil {
		t.Fatal(err)
	}
	// A snapshot install discards the whole suffix and then continues beyond it.
	w.Append(Entry{Index: 8, Data: []byte("stale")})
	if err := w.Truncate(5); err != nil {
		t.Fatal(err)
	}
	if err := w.Append(Entry{Index: 41, Data: []byte("after snapshot")}); err != nil {
		t.Fatal(err)
	}
	w.Sync()
	w.Close()
	w, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	got, _ := w.ReadAll()
	var idx []uint64
	for _, e := range got {
		idx = append(idx, e.Index)
	}
	if fmt.Sprint(idx) != "[1 2 3 4 41]" {
		t.Fatalf("indices %v", idx)
	}
}

func TestTruncateAndReopen(t *testing.T) {
	dir := t.TempDir()
	w, _ := Create(dir)
	for i := 1; i <= 50; i++ {
		w.Append(Entry{Index: uint64(i), Data: []byte{byte(i)}})
	}
	if err := w.Truncate(21); err != nil {
		t.Fatal(err)
	}
	if w.LastIndex() != 20 {
		t.Fatalf("last index after truncate = %d", w.LastIndex())
	}
	w.Close()
	w2, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer w2.Close()
	entries, _ := w2.ReadAll()
	if len(entries) != 20 {
		t.Fatalf("got %d entries after reopen", len(entries))
	}
	if entries[19].Index != 20 {
		t.Fatalf("last entry index %d", entries[19].Index)
	}
}

func TestSegmentedRotationAndCompact(t *testing.T) {
	dir := t.TempDir()
	w, _ := Create(dir)
	w.SetMaxSegmentSize(64)
	for i := 1; i <= 40; i++ {
		if err := w.Append(Entry{Index: uint64(i), Data: bytes.Repeat([]byte("z"), 20)}); err != nil {
			t.Fatal(err)
		}
	}
	if len(w.segments) < 2 {
		t.Fatalf("expected rotation, have %d segments", len(w.segments))
	}
	entries, _ := w.ReadAll()
	if len(entries) != 40 {
		t.Fatalf("got %d entries", len(entries))
	}
	if err := w.Compact(20); err != nil {
		t.Fatal(err)
	}
	if w.FirstIndex() < 2 {
		t.Fatalf("first index after compact = %d", w.FirstIndex())
	}
	rest, _ := w.ReadAll()
	if len(rest) == 0 || rest[len(rest)-1].Index != 40 {
		t.Fatalf("after compact, lost tail: %d entries", len(rest))
	}
	w.Close()
	w2, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer w2.Close()
	rest2, _ := w2.ReadAll()
	if len(rest2) != len(rest) {
		t.Fatalf("reopen entry count %d != %d", len(rest2), len(rest))
	}
}

func FuzzRecover(f *testing.F) {
	f.Add([]byte{})
	f.Add(bytes.Repeat([]byte{0}, 32))
	f.Add([]byte("not a wal record at all"))
	f.Fuzz(func(t *testing.T, data []byte) {
		dir := t.TempDir()
		name := filepath.Join(dir, fmt.Sprintf("%016x.seg", 1))
		if err := os.WriteFile(name, data, 0o644); err != nil {
			t.Fatal(err)
		}
		w, err := Open(dir)
		if err != nil {
			return
		}
		defer w.Close()
		entries, err := w.ReadAll()
		if err != nil {
			return
		}
		var prev uint64
		for _, e := range entries {
			if e.Index <= prev {
				t.Fatalf("non-increasing index %d after %d", e.Index, prev)
			}
			prev = e.Index
		}
	})
}
