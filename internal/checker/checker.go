// Package checker decides whether a recorded client history is linearizable
// with respect to a small key-value specification.
//
// The implementation follows the Wing & Gong / Lowe approach: build the
// real-time happens-before relation, then search for a total order that
// respects it while every operation's observed result matches the sequential
// specification. The search is partitioned by key (operations on distinct keys
// commute) and memoised on (remaining operations, current value), which is what
// makes it practical for the histories produced by the simulator.
package checker

import (
	"encoding/binary"
	"fmt"
	"sort"
	"strings"
)

// Kind is a key-value operation type.
type Kind uint8

const (
	Get Kind = iota
	Put
	CAS
	Delete
)

// Op is one client operation. Response < 0 marks an operation that never
// received a reply (a pending operation).
type Op struct {
	Client   int
	Kind     Kind
	Key      string
	Value    string // written value (Put/CAS)
	Old      string // expected value (CAS)
	Invoke   int64
	Response int64
	Result   string // value observed by Get
	Found    bool   // whether Get found the key
	Observed bool   // a failed CAS also reported the current value in Result and Found
	OK       bool   // CAS success / operation success
}

// History is a set of operations.
type History struct {
	Ops []Op
}

func (o Op) String() string {
	name := [...]string{"get", "put", "cas", "delete"}[o.Kind]
	switch o.Kind {
	case Get:
		return fmt.Sprintf("c%d %s(%q)=%q(%v) [%d,%d]", o.Client, name, o.Key, o.Result, o.Found, o.Invoke, o.Response)
	case Put:
		return fmt.Sprintf("c%d %s(%q,%q) [%d,%d]", o.Client, name, o.Key, o.Value, o.Invoke, o.Response)
	case CAS:
		return fmt.Sprintf("c%d %s(%q,%q,%q)=%v [%d,%d]", o.Client, name, o.Key, o.Old, o.Value, o.OK, o.Invoke, o.Response)
	default:
		return fmt.Sprintf("c%d %s(%q) [%d,%d]", o.Client, name, o.Key, o.Invoke, o.Response)
	}
}

// Violation describes a non-linearizable history.
type Violation struct {
	Key string
	Ops []Op
	Msg string
}

func (v *Violation) Error() string {
	var b strings.Builder
	fmt.Fprintf(&b, "key %q: %s\n", v.Key, v.Msg)
	for _, op := range v.Ops {
		fmt.Fprintf(&b, "  %s\n", op)
	}
	return b.String()
}

// CheckLinearizable returns nil if the history is linearizable.
func CheckLinearizable(h History) error {
	return Check(h)
}

// Check is the memoised checker.
func Check(h History) error {
	byKey := map[string][]Op{}
	for _, op := range h.Ops {
		byKey[op.Key] = append(byKey[op.Key], op)
	}
	keys := make([]string, 0, len(byKey))
	for k := range byKey {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		ops := byKey[k]
		sort.SliceStable(ops, func(i, j int) bool {
			if ops[i].Invoke != ops[j].Invoke {
				return ops[i].Invoke < ops[j].Invoke
			}
			return ops[i].Response < ops[j].Response
		})
		if !checkKey(ops) {
			return &Violation{Key: k, Ops: ops, Msg: "no sequential order matches the observed results"}
		}
	}
	return nil
}

func checkKey(ops []Op) bool {
	n := len(ops)
	if n == 0 {
		return true
	}
	words := (n + 63) / 64
	// mustPrecede[i] is the set of ops that must be linearized before i.
	must := make([]bitset, n)
	for i := range must {
		must[i] = make(bitset, words)
	}
	for i := 0; i < n; i++ {
		for j := 0; j < n; j++ {
			if i == j {
				continue
			}
			// Real-time order.
			if ops[i].Response >= 0 && ops[i].Response < ops[j].Invoke {
				must[j].set(i)
			}
			// Per-client order adds nothing: a client's completed operations do
			// not overlap, and one whose reply was lost may take effect at any
			// later time, or never.
		}
	}

	all := make([]uint64, words)
	for i := 0; i < n; i++ {
		all[i/64] |= 1 << uint(i%64)
	}
	memo := map[string]bool{}
	var state value
	return search(ops, must, all, state, memo)
}

type value struct {
	present bool
	val     string
}

type bitset []uint64

func (b bitset) set(i int)      { b[i/64] |= 1 << uint(i%64) }
func (b bitset) has(i int) bool { return b[i/64]&(1<<uint(i%64)) != 0 }

func search(ops []Op, must []bitset, remaining []uint64, cur value, memo map[string]bool) bool {
	if allZero(remaining) {
		return true
	}
	key := memoKey(remaining, cur)
	if v, ok := memo[key]; ok {
		return v
	}

	// If every remaining operation is pending, we may drop them all.
	onlyPending := true
	for i, op := range ops {
		if bitSet(remaining, i) && op.Response >= 0 {
			onlyPending = false
			break
		}
	}
	if onlyPending {
		memo[key] = true
		return true
	}

	for i, op := range ops {
		if !bitSet(remaining, i) {
			continue
		}
		// Only operations whose predecessors are all already linearized may be
		// chosen next.
		blocked := false
		for j := 0; j < len(ops); j++ {
			if j == i || !bitSet(remaining, j) {
				continue
			}
			if must[i].has(j) {
				blocked = true
				break
			}
		}
		if blocked {
			continue
		}
		next, ok := apply(op, cur)
		if !ok {
			continue
		}
		rem := clearBit(remaining, i)
		if search(ops, must, rem, next, memo) {
			memo[key] = true
			return true
		}
	}
	memo[key] = false
	return false
}

func apply(op Op, cur value) (value, bool) {
	if op.Response < 0 {
		// The reply was never seen, so it constrains nothing.
		switch {
		case op.Kind == Put, op.Kind == CAS && cur.present && cur.val == op.Old:
			return value{present: true, val: op.Value}, true
		case op.Kind == Delete:
			return value{}, true
		}
		return cur, true
	}
	switch op.Kind {
	case Get:
		if op.Found != cur.present {
			return cur, false
		}
		if op.Found && op.Result != cur.val {
			return cur, false
		}
		return cur, true
	case Put:
		return value{present: true, val: op.Value}, true
	case CAS:
		matches := cur.present && cur.val == op.Old
		if matches != op.OK {
			return cur, false
		}
		if op.OK {
			return value{present: true, val: op.Value}, true
		}
		if op.Observed && (op.Found != cur.present || (op.Found && op.Result != cur.val)) {
			return cur, false
		}
		return cur, true
	case Delete:
		return value{}, true
	}
	return cur, false
}

func allZero(b []uint64) bool {
	for _, w := range b {
		if w != 0 {
			return false
		}
	}
	return true
}

func bitSet(b []uint64, i int) bool { return b[i/64]&(1<<uint(i%64)) != 0 }

func clearBit(b []uint64, i int) []uint64 {
	out := make([]uint64, len(b))
	copy(out, b)
	out[i/64] &^= 1 << uint(i%64)
	return out
}

func memoKey(rem []uint64, cur value) string {
	buf := make([]byte, len(rem)*8+2+len(cur.val))
	for i, w := range rem {
		binary.LittleEndian.PutUint64(buf[i*8:], w)
	}
	off := len(rem) * 8
	if cur.present {
		buf[off] = 1
	}
	off++
	copy(buf[off:], cur.val)
	return string(buf)
}

// BruteForce is a deliberately simple exponential reference checker used by the
// tests to validate the memoised implementation on small histories.
func BruteForce(h History) error {
	byKey := map[string][]Op{}
	for _, op := range h.Ops {
		byKey[op.Key] = append(byKey[op.Key], op)
	}
	for key, ops := range byKey {
		if !bruteKey(ops) {
			return fmt.Errorf("key %q: no linearization", key)
		}
	}
	return nil
}

func bruteKey(ops []Op) bool {
	n := len(ops)
	used := make([]bool, n)
	var rec func(state value) bool
	rec = func(state value) bool {
		done := true
		for i, op := range ops {
			if !used[i] && op.Response >= 0 {
				done = false
				break
			}
		}
		if done {
			return true
		}
		for i := 0; i < n; i++ {
			if used[i] {
				continue
			}
			// check predecessor
			blocked := false
			for j := 0; j < n; j++ {
				if j == i || used[j] {
					continue
				}
				if ops[j].Response >= 0 && ops[j].Response < ops[i].Invoke {
					blocked = true
					break
				}
			}
			if blocked {
				continue
			}
			next, ok := apply(ops[i], state)
			if !ok {
				continue
			}
			used[i] = true
			if rec(next) {
				return true
			}
			used[i] = false
		}
		return false
	}
	return rec(value{})
}
