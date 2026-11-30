package checker

import (
	"math/rand"
	"testing"
)

func TestKnownLinearizable(t *testing.T) {
	h := History{Ops: []Op{
		{Client: 1, Kind: Put, Key: "x", Value: "1", Invoke: 1, Response: 3},
		{Client: 2, Kind: Get, Key: "x", Invoke: 2, Response: 4, Found: true, Result: "1"},
		{Client: 1, Kind: Put, Key: "x", Value: "2", Invoke: 5, Response: 7},
		{Client: 2, Kind: Get, Key: "x", Invoke: 6, Response: 8, Found: true, Result: "2"},
	}}
	if err := Check(h); err != nil {
		t.Fatalf("expected linearizable: %v", err)
	}
}

func TestKnownNonLinearizable(t *testing.T) {
	h := History{Ops: []Op{
		{Client: 1, Kind: Put, Key: "x", Value: "1", Invoke: 1, Response: 3},
		{Client: 2, Kind: Get, Key: "x", Invoke: 4, Response: 6, Found: true, Result: "2"},
	}}
	if err := Check(h); err == nil {
		t.Fatal("expected stale read to be rejected")
	}
}

func TestOverlappingIntervals(t *testing.T) {
	// Sequential order put(1), put(2), get=2 is a witness even though the
	// intervals all overlap.
	h := History{Ops: []Op{
		{Client: 1, Kind: Put, Key: "x", Value: "1", Invoke: 0, Response: 10},
		{Client: 2, Kind: Put, Key: "x", Value: "2", Invoke: 1, Response: 11},
		{Client: 3, Kind: Get, Key: "x", Invoke: 2, Response: 12, Found: true, Result: "2"},
	}}
	if err := Check(h); err != nil {
		t.Fatalf("expected linearizable: %v", err)
	}
}

func TestPerKeyIndependence(t *testing.T) {
	h := History{Ops: []Op{
		{Client: 1, Kind: Put, Key: "a", Value: "1", Invoke: 1, Response: 3},
		{Client: 2, Kind: Put, Key: "b", Value: "9", Invoke: 2, Response: 4},
		{Client: 1, Kind: Get, Key: "a", Invoke: 5, Response: 6, Found: true, Result: "1"},
		{Client: 2, Kind: Get, Key: "b", Invoke: 5, Response: 6, Found: true, Result: "9"},
	}}
	if err := Check(h); err != nil {
		t.Fatal(err)
	}
}

func TestCAS(t *testing.T) {
	h := History{Ops: []Op{
		{Client: 1, Kind: Put, Key: "x", Value: "1", Invoke: 1, Response: 2},
		{Client: 2, Kind: CAS, Key: "x", Old: "1", Value: "2", Invoke: 3, Response: 4, OK: true},
		{Client: 3, Kind: CAS, Key: "x", Old: "1", Value: "3", Invoke: 5, Response: 6, OK: false},
		{Client: 1, Kind: Get, Key: "x", Invoke: 7, Response: 8, Found: true, Result: "2"},
	}}
	if err := Check(h); err != nil {
		t.Fatal(err)
	}
	// Claim a failing CAS succeeded after another CAS already changed the value.
	bad := h
	bad.Ops = append([]Op(nil), h.Ops...)
	bad.Ops[2].OK = true
	if err := Check(bad); err == nil {
		t.Fatal("impossible CAS history accepted")
	}
}

func TestPendingOperationsMayBeDropped(t *testing.T) {
	h := History{Ops: []Op{
		{Client: 1, Kind: Put, Key: "x", Value: "1", Invoke: 1, Response: -1},
		{Client: 2, Kind: Get, Key: "x", Invoke: 2, Response: 3, Found: false},
	}}
	if err := Check(h); err != nil {
		t.Fatalf("pending write should be droppable: %v", err)
	}
}

// TestCheckerAgainstBruteForce compares the memoised checker with the naive
// reference implementation on many small random histories.
func TestCheckerAgainstBruteForce(t *testing.T) {
	rng := rand.New(rand.NewSource(42))
	for iter := 0; iter < 3000; iter++ {
		h := randomHistory(rng, 1+rng.Intn(6))
		memoErr := Check(h)
		bruteErr := BruteForce(h)
		if (memoErr == nil) != (bruteErr == nil) {
			t.Fatalf("disagreement on iteration %d:\nmemo=%v\nbrute=%v\n%+v", iter, memoErr, bruteErr, h.Ops)
		}
	}
}

func TestValidGeneratedHistories(t *testing.T) {
	rng := rand.New(rand.NewSource(7))
	for iter := 0; iter < 2000; iter++ {
		h := validHistory(rng, 1+rng.Intn(8))
		if err := Check(h); err != nil {
			t.Fatalf("valid history rejected: %v\n%+v", err, h.Ops)
		}
	}
}

func randomHistory(rng *rand.Rand, n int) History {
	var ops []Op
	state := map[string]string{}
	present := map[string]bool{}
	t := int64(0)
	for i := 0; i < n; i++ {
		key := []string{"a", "b"}[rng.Intn(2)]
		invoke := t
		t += int64(1 + rng.Intn(3))
		resp := t
		t += int64(rng.Intn(2))
		op := Op{Client: rng.Intn(3), Key: key, Invoke: invoke, Response: resp}
		switch rng.Intn(4) {
		case 0:
			op.Kind = Get
			if rng.Intn(2) == 0 {
				op.Found = present[key]
				op.Result = state[key]
			} else {
				op.Found = rng.Intn(2) == 0
				op.Result = []string{"", "x", "y"}[rng.Intn(3)]
			}
		case 1:
			op.Kind = Put
			op.Value = []string{"x", "y"}[rng.Intn(2)]
			state[key] = op.Value
			present[key] = true
		case 2:
			op.Kind = CAS
			op.Old = []string{"", "x", "y"}[rng.Intn(3)]
			op.Value = []string{"x", "y"}[rng.Intn(2)]
			op.OK = rng.Intn(2) == 0
		case 3:
			op.Kind = Delete
			delete(state, key)
			delete(present, key)
		}
		ops = append(ops, op)
	}
	return History{Ops: ops}
}

func validHistory(rng *rand.Rand, n int) History {
	var ops []Op
	state := map[string]string{}
	present := map[string]bool{}
	for i := 0; i < n; i++ {
		key := []string{"a", "b"}[rng.Intn(2)]
		invoke := int64(i * 2)
		resp := invoke + 5
		op := Op{Client: i % 3, Key: key, Invoke: invoke, Response: resp}
		switch rng.Intn(4) {
		case 0:
			op.Kind = Get
			op.Found = present[key]
			op.Result = state[key]
		case 1:
			op.Kind = Put
			op.Value = []string{"x", "y"}[rng.Intn(2)]
			state[key] = op.Value
			present[key] = true
		case 2:
			op.Kind = CAS
			op.Old = state[key]
			op.Value = []string{"x", "y"}[rng.Intn(2)]
			op.OK = present[key] && state[key] == op.Old
			if op.OK {
				state[key] = op.Value
			}
		case 3:
			op.Kind = Delete
			delete(state, key)
			delete(present, key)
		}
		ops = append(ops, op)
	}
	return History{Ops: ops}
}
