package wal

import (
	"errors"
	"fmt"
	"math/rand"
	"testing"
)

// crashModel runs a random workload and remembers what has been promised.
type crashModel struct {
	synced map[uint64]string // entries whose Sync returned
	floor  uint64            // compacted through here
	next   uint64
}

func (c *crashModel) run(w *WAL, rng *rand.Rand, steps int) (cut uint64, err error) {
	for i := 0; i < steps; i++ {
		switch r := rng.Intn(10); {
		case r < 6:
			var batch []Entry
			for n := 1 + rng.Intn(4); n > 0; n-- {
				e := Entry{Index: c.next, Data: []byte(fmt.Sprintf("%d-%d-%0*d", c.next, rng.Int63(), rng.Intn(60), 0))}
				batch = append(batch, e)
				c.next++
			}
			if err := w.AppendBatch(batch); err != nil {
				return 0, err
			}
			if err := w.Sync(); err != nil {
				return 0, err
			}
			for _, e := range batch {
				c.synced[e.Index] = string(e.Data)
			}
		case r < 9 && c.next > c.floor+2:
			from := c.floor + 1 + uint64(rng.Int63n(int64(c.next-c.floor-1)))
			if err := w.Truncate(from); err != nil {
				return from, err
			}
			for idx := range c.synced {
				if idx >= from {
					delete(c.synced, idx)
				}
			}
			c.next = from
		default:
			if c.next > c.floor+6 {
				c.floor = c.next - 4
				if err := w.Compact(c.floor); err != nil {
					return 0, err
				}
			}
		}
	}
	return 0, nil
}

// TestEveryKillPointKeepsSyncedEntries kills the log at each storage operation
// in turn, as a process kill and as a power loss that keeps an arbitrary part of
// the unsynced bytes. Whatever had been synced, and was not being removed, must
// be there afterwards, and the log must accept new entries.
func TestEveryKillPointKeepsSyncedEntries(t *testing.T) {
	points := 0
	for seed := int64(1); seed <= 60; seed++ {
		for _, power := range []bool{false, true} {
			for kill := 0; ; kill++ {
				if !killAt(t, seed, power, kill, false) {
					break
				}
				points++
			}
		}
	}
	t.Logf("%d kill points", points)
}

// killAt reports whether the workload was long enough to reach the kill point.
func killAt(t *testing.T, seed int64, power bool, kill int, planted bool) bool {
	t.Helper()
	fs := NewMemFS()
	w, err := OpenFS(fs)
	if err != nil {
		t.Fatal(err)
	}
	w.SetMaxSegmentSize(400)
	w.rewriteOnTruncate = planted
	m := &crashModel{synced: map[uint64]string{}, next: 1}
	rng := rand.New(rand.NewSource(seed))
	fs.KillAfter(kill)
	cut, err := m.run(w, rng, 40)
	if err == nil {
		return false
	}
	if !errors.Is(err, ErrInjected) {
		t.Fatalf("seed %d kill %d: %v", seed, kill, err)
	}
	fs.Reboot(power, func(n int) int { return rng.Intn(n + 1) })
	w, err = OpenFS(fs)
	if err != nil {
		t.Fatalf("seed %d power=%v kill %d: reopen: %v", seed, power, kill, err)
	}
	entries, err := w.ReadAll()
	if err != nil {
		t.Fatal(err)
	}
	got := map[uint64]string{}
	for i, e := range entries {
		got[e.Index] = string(e.Data)
		if i > 0 && e.Index != entries[i-1].Index+1 {
			t.Fatalf("seed %d power=%v kill %d: hole before index %d", seed, power, kill, e.Index)
		}
	}
	for idx, data := range m.synced {
		if idx <= m.floor || (cut != 0 && idx >= cut) {
			continue
		}
		if got[idx] != data {
			if planted {
				panic("caught")
			}
			t.Fatalf("seed %d power=%v kill %d: synced entry %d is gone", seed, power, kill, idx)
		}
	}
	if err := w.Append(Entry{Index: w.LastIndex() + 1, Data: []byte("more")}); err != nil {
		t.Fatal(err)
	}
	if err := w.Sync(); err != nil {
		t.Fatal(err)
	}
	if w, err = OpenFS(fs); err != nil {
		t.Fatalf("seed %d kill %d: second reopen: %v", seed, kill, err)
	}
	return true
}

// The kill-point test must be able to fail: the old Truncate does not survive it.
func TestKillPointsCatchTheRewritingTruncate(t *testing.T) {
	caught := false
	func() {
		defer func() { caught = recover() != nil }()
		for seed := int64(1); seed <= 60; seed++ {
			for kill := 0; killAt(t, seed, false, kill, true); kill++ {
			}
		}
	}()
	if !caught {
		t.Fatal("the rewriting truncate was not noticed")
	}
}

// Found by the simulator. A process kill left a segment removal unsynced; new
// entries were written and synced; then power failed and the removed segment
// came back, in conflict with what had replaced it.
func TestUnsyncedRemovalDoesNotComeBack(t *testing.T) {
	fs := NewMemFS()
	open := func() *WAL {
		w, err := OpenFS(fs)
		if err != nil {
			t.Fatal(err)
		}
		w.SetMaxSegmentSize(150)
		return w
	}
	w := open()
	write := func(idx uint64, tag string) {
		if err := w.Append(Entry{Index: idx, Data: []byte(fmt.Sprintf("%s-%060d", tag, idx))}); err != nil {
			t.Fatal(err)
		}
		if err := w.Sync(); err != nil {
			t.Fatal(err)
		}
	}
	for i := uint64(1); i <= 8; i++ {
		write(i, "old")
	}
	fs.KillAfter(1) // the first removal succeeds, its directory sync does not
	if err := w.Truncate(7); !errors.Is(err, ErrInjected) {
		t.Fatalf("err=%v", err)
	}
	fs.Reboot(false, nil)
	w = open()
	for i := w.LastIndex() + 1; i <= 10; i++ {
		write(i, "new")
	}
	fs.Reboot(true, func(int) int { return 0 })
	w = open()
	got, err := w.ReadAll()
	if err != nil || len(got) != 10 || string(got[9].Data[:3]) != "new" {
		t.Fatalf("%d entries, %v", len(got), err)
	}
}
