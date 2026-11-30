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

// A lost reply says nothing about whether or when the write ran, not even
// relative to the same client's later operations.
func TestLostReplyDoesNotOrderTheClient(t *testing.T) {
	legal := []History{
		{Ops: []Op{ // the put never ran
			{Client: 1, Kind: Put, Key: "x", Value: "1", Invoke: 1, Response: -1},
			{Client: 1, Kind: Get, Key: "x", Invoke: 5, Response: 6},
		}},
		{Ops: []Op{ // the put ran between the two reads
			{Client: 1, Kind: Put, Key: "x", Value: "1", Invoke: 1, Response: -1},
			{Client: 1, Kind: Get, Key: "x", Invoke: 5, Response: 6},
			{Client: 1, Kind: Get, Key: "x", Invoke: 7, Response: 8, Found: true, Result: "1"},
		}},
		{Ops: []Op{ // a cas whose outcome is unknown succeeded
			{Client: 1, Kind: Put, Key: "x", Value: "1", Invoke: 1, Response: 2, OK: true},
			{Client: 2, Kind: CAS, Key: "x", Old: "1", Value: "2", Invoke: 3, Response: -1},
			{Client: 1, Kind: Get, Key: "x", Invoke: 7, Response: 8, Found: true, Result: "2"},
		}},
	}
	for i, h := range legal {
		if err := Check(h); err != nil {
			t.Errorf("legal history %d rejected: %v", i, err)
		}
	}
}

// Histories that are not linearizable, each with the anomaly it contains.
func TestNamedAnomaliesAreRejected(t *testing.T) {
	put := func(c int, v string, inv, res int64) Op {
		return Op{Client: c, Kind: Put, Key: "x", Value: v, Invoke: inv, Response: res, OK: true}
	}
	get := func(c int, v string, inv, res int64) Op {
		return Op{Client: c, Kind: Get, Key: "x", Result: v, Found: v != "", Invoke: inv, Response: res}
	}
	del := func(c int, inv, res int64) Op {
		return Op{Client: c, Kind: Delete, Key: "x", Invoke: inv, Response: res, OK: true}
	}
	cas := func(c int, old, v string, ok bool, inv, res int64) Op {
		return Op{Client: c, Kind: CAS, Key: "x", Old: old, Value: v, OK: ok, Invoke: inv, Response: res}
	}
	cases := map[string][]Op{
		"stale read":                         {put(1, "a", 1, 2), put(1, "b", 3, 4), get(2, "a", 5, 6)},
		"lost write":                         {put(1, "a", 1, 2), get(2, "", 3, 4)},
		"read from the future":               {get(2, "a", 1, 2), put(1, "a", 3, 4)},
		"value never written":                {put(1, "a", 1, 2), get(2, "z", 3, 4)},
		"new then old (non-monotonic)":       {put(1, "a", 1, 2), put(1, "b", 3, 20), get(2, "b", 5, 6), get(2, "a", 7, 8)},
		"two readers disagree on the order":  {put(1, "a", 1, 10), put(2, "b", 1, 10), get(3, "a", 11, 12), get(4, "b", 13, 14)},
		"deleted value comes back":           {put(1, "a", 1, 2), del(1, 3, 4), get(2, "a", 5, 6)},
		"cas ran twice":                      {put(1, "a", 1, 2), cas(1, "a", "b", true, 3, 4), put(2, "a", 5, 6), get(3, "b", 7, 8)},
		"two cas from one value":             {put(1, "a", 1, 2), cas(1, "a", "b", true, 3, 9), cas(2, "a", "c", true, 3, 9)},
		"cas failed on the matching value":   {put(1, "a", 1, 2), cas(2, "a", "b", false, 3, 4)},
		"cas succeeded on a missing key":     {cas(1, "a", "b", true, 1, 2)},
		"failed cas took effect":             {put(1, "a", 1, 2), cas(2, "q", "b", false, 3, 4), get(3, "b", 5, 6)},
		"failed cas reports a stale value":   {put(1, "a", 1, 2), put(1, "b", 3, 4), {Client: 2, Kind: CAS, Key: "x", Old: "q", Value: "z", Observed: true, Found: true, Result: "a", Invoke: 5, Response: 6}},
		"pending write seen, then forgotten": {put(1, "a", 1, 2), put(2, "b", 3, -1), get(3, "b", 5, 6), get(3, "a", 7, 8)},
		"pending write seen before it began": {get(3, "b", 1, 2), put(2, "b", 3, -1)},
	}
	for name, ops := range cases {
		if Check(History{Ops: ops}) == nil {
			t.Errorf("%s: accepted", name)
		}
		if BruteForce(History{Ops: ops}) == nil {
			t.Errorf("%s: accepted by the reference", name)
		}
	}
}

// TestCheckerAgainstBruteForce compares the memoised checker with the naive
// reference implementation on many small random histories.
func TestCheckerAgainstBruteForce(t *testing.T) {
	rng := rand.New(rand.NewSource(42))
	accepted, rejected := 0, 0
	for iter := 0; iter < 20000; iter++ {
		h := randomHistory(rng, 2+rng.Intn(6))
		memoErr := Check(h)
		bruteErr := BruteForce(h)
		if (memoErr == nil) != (bruteErr == nil) {
			t.Fatalf("disagreement on iteration %d:\nmemo=%v\nbrute=%v\n%+v", iter, memoErr, bruteErr, h.Ops)
		}
		if memoErr == nil {
			accepted++
		} else {
			rejected++
		}
	}
	// A comparison where one answer dominates would prove little.
	if accepted < 4000 || rejected < 4000 {
		t.Fatalf("unbalanced sample: %d accepted, %d rejected", accepted, rejected)
	}
	t.Logf("%d accepted, %d rejected", accepted, rejected)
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

// randomHistory draws overlapping operations on one key, some without a reply.
func randomHistory(rng *rand.Rand, n int) History {
	vals := []string{"x", "y"}
	var ops []Op
	for i := 0; i < n; i++ {
		op := Op{Client: i, Key: "a", Invoke: int64(rng.Intn(12)), Kind: Kind(rng.Intn(4))}
		op.Response = op.Invoke + int64(rng.Intn(5))
		if rng.Intn(6) == 0 {
			op.Response = -1
		}
		switch op.Kind {
		case Get:
			if op.Found = rng.Intn(3) > 0; op.Found {
				op.Result = vals[rng.Intn(2)]
			}
		case Put:
			op.Value = vals[rng.Intn(2)]
		case CAS:
			op.Old, op.Value = vals[rng.Intn(2)], vals[rng.Intn(2)]
			op.OK = rng.Intn(2) == 0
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
