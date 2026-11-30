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
	cmd := Command{Client: 7, Seq: 1, Kind: KindCAS, Key: "k", Old: "0", Value: "1"}
	_ = cmd
	s.Apply(Command{Client: 7, Seq: 1, Kind: KindPut, Key: "k", Value: "1"})
	// Retry the same request: it must not overwrite a later value.
	s.Apply(Command{Client: 7, Seq: 2, Kind: KindPut, Key: "k", Value: "2"})
	r := s.Apply(Command{Client: 7, Seq: 1, Kind: KindPut, Key: "k", Value: "1"})
	if !r.OK {
		t.Fatal("deduped result should replay cached OK")
	}
	if v, _ := s.Get("k"); v != "2" {
		t.Fatalf("dedupe failed, value = %q", v)
	}

	// A different client with the same seq is a different session.
	s.Apply(Command{Client: 8, Seq: 1, Kind: KindPut, Key: "k", Value: "8"})
	if v, _ := s.Get("k"); v != "8" {
		t.Fatalf("other client blocked, value = %q", v)
	}
}

func TestSnapshotRestorePreservesSessions(t *testing.T) {
	s := New()
	s.Apply(Command{Client: 1, Seq: 10, Kind: KindPut, Key: "x", Value: "v10"})
	img := s.Snapshot()

	s2 := New()
	if err := s2.Restore(img); err != nil {
		t.Fatal(err)
	}
	if v, ok := s2.Get("x"); !ok || v != "v10" {
		t.Fatalf("restored value = %q,%v", v, ok)
	}
	// Replaying seq 10 must be deduped, not reapplied.
	s2.Apply(Command{Client: 1, Seq: 10, Kind: KindPut, Key: "x", Value: "old"})
	if v, _ := s2.Get("x"); v != "v10" {
		t.Fatalf("session not restored: %q", v)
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
