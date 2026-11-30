package kv

import (
	"math/rand"
	"testing"
)

func TestPutGetCASDeleteScan(t *testing.T) {
	s := New()
	if r := s.Apply(Command{Kind: KindPut, Key: "a", Value: "1"}); !r.OK {
		t.Fatal("put failed")
	}
	if v, ok := s.Get("a"); !ok || v != "1" {
		t.Fatalf("get = %q,%v", v, ok)
	}
	if r := s.Apply(Command{Kind: KindCAS, Key: "a", Old: "wrong", Value: "2"}); r.OK {
		t.Fatal("cas with wrong old succeeded")
	}
	if r := s.Apply(Command{Kind: KindCAS, Key: "a", Old: "1", Value: "2"}); !r.OK {
		t.Fatal("cas with correct old failed")
	}
	if v, _ := s.Get("a"); v != "2" {
		t.Fatalf("after cas = %q", v)
	}
	if r := s.Apply(Command{Kind: KindCAS, Key: "missing", Old: "", Value: "x"}); r.OK {
		t.Fatal("cas on absent key should fail")
	}
	s.Apply(Command{Kind: KindPut, Key: "b", Value: "3"})
	s.Apply(Command{Kind: KindPut, Key: "c", Value: "4"})
	pairs := s.Scan("", 0)
	if len(pairs) != 3 || pairs[0].Key != "a" || pairs[2].Key != "c" {
		t.Fatalf("scan = %+v", pairs)
	}
	if r := s.Apply(Command{Kind: KindDelete, Key: "a"}); !r.OK {
		t.Fatal("delete failed")
	}
	if _, ok := s.Get("a"); ok {
		t.Fatal("key still present")
	}
}

func TestSessionDedupeExactlyOnce(t *testing.T) {
	s := New()
	s.Apply(Command{Client: 7, Seq: 1, Kind: KindPut, Key: "k", Value: "1"})
	// Retry the same request: it must not overwrite a later value.
	s.Apply(Command{Client: 7, Seq: 2, Kind: KindPut, Key: "k", Value: "2"})
	r := s.Apply(Command{Client: 7, Seq: 1, Kind: KindPut, Key: "k", Value: "1"})
	if !r.Duplicate {
		t.Fatalf("late retry was not recognised: %+v", r)
	}
	if v, _ := s.Get("k"); v != "2" {
		t.Fatalf("dedupe failed, value = %q", v)
	}
	if r := s.Apply(Command{Client: 7, Seq: 2, Kind: KindPut, Key: "k", Value: "2"}); !r.OK || !r.Duplicate {
		t.Fatalf("a retry of the latest command should replay its result: %+v", r)
	}

	// A different client with the same seq is a different session.
	s.Apply(Command{Client: 8, Seq: 1, Kind: KindPut, Key: "k", Value: "8"})
	if v, _ := s.Get("k"); v != "8" {
		t.Fatalf("other client blocked, value = %q", v)
	}
}

func TestSnapshotRestorePreservesSessions(t *testing.T) {
	s := New()
	s.Apply(Command{Client: 1, Seq: 1, Kind: KindPut, Key: "x", Value: "v1"})
	s.Apply(Command{Client: 1, Seq: 2, Kind: KindCAS, Key: "x", Old: "nope", Value: "z"})
	s2 := New()
	if err := s2.Restore(s.Snapshot()); err != nil {
		t.Fatal(err)
	}
	if v, ok := s2.Get("x"); !ok || v != "v1" {
		t.Fatalf("restored x=%q %v", v, ok)
	}
	s2.Apply(Command{Client: 2, Seq: 1, Kind: KindPut, Key: "x", Value: "other"})
	r := s2.Apply(Command{Client: 1, Seq: 2, Kind: KindCAS, Key: "x", Old: "other", Value: "z"})
	if !r.Duplicate || r.OK || r.Value != "v1" {
		t.Fatalf("retry after restore must return the first result, got %+v", r)
	}
	if v, _ := s2.Get("x"); v != "other" {
		t.Fatalf("retry re-executed: x=%q", v)
	}
}

// Keys and values are arbitrary bytes. A JSON image replaced invalid UTF-8.
func TestSnapshotIsBinarySafe(t *testing.T) {
	s := New()
	key, val := "k\xff\xfe", "\x80\x00\xc3"
	s.Apply(Command{Client: 1, Seq: 1, Kind: KindPut, Key: key, Value: val})
	s2 := New()
	if err := s2.Restore(s.Snapshot()); err != nil {
		t.Fatal(err)
	}
	if got, ok := s2.Get(key); !ok || got != val {
		t.Fatalf("got %q %v", got, ok)
	}
	img := s.Snapshot()
	for i := 0; i < len(img); i++ {
		if New().Restore(img[:i]) == nil {
			t.Fatalf("truncated image of %d bytes was accepted", i)
		}
	}
}

func TestOldSequenceIsNotAnsweredWithAnotherResult(t *testing.T) {
	s := New()
	s.Apply(Command{Client: 1, Seq: 1, Kind: KindCAS, Key: "k", Old: "x", Value: "y"}) // fails
	s.Apply(Command{Client: 1, Seq: 2, Kind: KindPut, Key: "k", Value: "v"})           // succeeds
	r := s.Apply(Command{Client: 1, Seq: 1, Kind: KindCAS, Key: "k", Old: "v", Value: "y"})
	if r.OK || r.Err != ErrStaleSequence {
		t.Fatalf("late duplicate of seq 1 got the result of seq 2: %+v", r)
	}
}

func TestSessionExpiryIsDeterministicAndSafe(t *testing.T) {
	a, b := New(), New()
	a.SetMaxSessions(3)
	b.SetMaxSessions(3)
	for i := uint64(1); i <= 3; i++ {
		c := Command{Client: i, Seq: 1, Kind: KindPut, Key: "k", Value: "v"}
		a.Apply(c)
		b.Apply(c)
	}
	// Replica b continues from a snapshot of a, so expiry order must survive it.
	if err := b.Restore(a.Snapshot()); err != nil {
		t.Fatal(err)
	}
	for _, s := range []*Store{a, b} {
		s.Apply(Command{Client: 1, Seq: 2, Kind: KindPut, Key: "k", Value: "w"}) // refresh 1
		s.Apply(Command{Client: 9, Seq: 1, Kind: KindPut, Key: "k", Value: "n"}) // expires 2
		r := s.Apply(Command{Client: 2, Seq: 2, Kind: KindPut, Key: "k", Value: "late"})
		if r.OK || r.Err != ErrSessionExpired {
			t.Fatalf("command of an expired session ran: %+v", r)
		}
		if v, _ := s.Get("k"); v != "n" {
			t.Fatalf("k=%q", v)
		}
	}
	if string(a.Snapshot()) != string(b.Snapshot()) {
		t.Fatal("replicas diverged")
	}
}

func TestCommandCodecRoundTrip(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	for i := 0; i < 500; i++ {
		c := Command{
			Client: rng.Uint64(),
			Seq:    rng.Uint64(),
			Kind:   Kind(1 + rng.Intn(5)),
			Key:    randString(rng, rng.Intn(20)),
			Value:  randString(rng, rng.Intn(20)),
			Old:    randString(rng, rng.Intn(20)),
			Limit:  rng.Intn(100),
		}
		got, err := DecodeCommand(c.Encode())
		if err != nil {
			t.Fatalf("decode: %v", err)
		}
		if got != c {
			t.Fatalf("round trip mismatch\n got %+v\nwant %+v", got, c)
		}
	}
}

func TestResultCodecRoundTrip(t *testing.T) {
	r := Result{OK: true, Found: true, Value: "v", Pairs: []Pair{{Key: "a", Value: "1"}, {Key: "b", Value: "2"}}}
	got, err := DecodeResult(r.Encode())
	if err != nil {
		t.Fatal(err)
	}
	if got.Value != r.Value || len(got.Pairs) != 2 || got.Pairs[1].Key != "b" {
		t.Fatalf("got %+v", got)
	}
}

func FuzzDecodeCommand(f *testing.F) {
	f.Add([]byte{})
	f.Add([]byte{1, 2, 3})
	f.Add(Command{Client: 1, Seq: 2, Kind: KindPut, Key: "k", Value: "v"}.Encode())
	f.Fuzz(func(t *testing.T, data []byte) {
		c, err := DecodeCommand(data)
		if err != nil {
			return
		}
		// Re-encoding a successfully decoded command must not panic.
		_ = c.Encode()
	})
}

func FuzzDecodeResult(f *testing.F) {
	f.Add([]byte{})
	f.Add([]byte{1, 2, 3})
	f.Add(Result{OK: true, Value: "v", Pairs: []Pair{{Key: "a", Value: "b"}}}.Encode())
	f.Fuzz(func(t *testing.T, data []byte) {
		r, err := DecodeResult(data)
		if err != nil {
			return
		}
		_ = r.Encode()
	})
}

func randString(rng *rand.Rand, n int) string {
	const alphabet = "abcdefghijklmnopqrstuvwxyz0123456789-_ "
	b := make([]byte, n)
	for i := range b {
		b[i] = alphabet[rng.Intn(len(alphabet))]
	}
	return string(b)
}
