// Package kv implements the replicated key-value state machine that sits on top
// of Raft: get, put, cas, delete and prefix scan, plus client sessions that make
// retried writes exactly-once.
package kv

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"sync"
)

// Kind identifies a command.
type Kind uint8

const (
	KindGet Kind = iota + 1
	KindPut
	KindCAS
	KindDelete
	KindScan
	KindWatch
)

func (k Kind) String() string {
	switch k {
	case KindGet:
		return "get"
	case KindPut:
		return "put"
	case KindCAS:
		return "cas"
	case KindDelete:
		return "delete"
	case KindScan:
		return "scan"
	case KindWatch:
		return "watch"
	}
	return "unknown"
}

// Command is a replicated client operation. Client and Seq implement the
// session, so replaying the same seq is a no-op.
type Command struct {
	Client uint64
	Seq    uint64
	Kind   Kind
	Key    string
	Value  string
	Old    string
	Limit  int
}

// Pair is one scanned key.
type Pair struct {
	Key   string
	Value string
}

// Result is the deterministic response to a Command.
type Result struct {
	OK        bool
	Found     bool
	Duplicate bool // true when a repeated session command was answered from cache
	Value     string
	Pairs     []Pair
	Err       string
}

type session struct {
	LastSeq uint64
	LastRes Result
}

// Store is the state machine. It is safe for concurrent readers.
type Store struct {
	mu       sync.RWMutex
	data     map[string]string
	sessions map[uint64]*session
	watchers map[uint64]*Watcher
	nextID   uint64
	dedupe   bool
}

// New returns an empty store with session de-duplication enabled.
func New() *Store {
	return &Store{
		data:     map[string]string{},
		sessions: map[uint64]*session{},
		watchers: map[uint64]*Watcher{},
		dedupe:   true,
	}
}

// DisableDedupe plants the "skip session de-duplication" bug for mutation
// testing.
func (s *Store) DisableDedupe() { s.dedupe = false }

// Get reads a key outside Raft. Callers must first establish a linearizable
// read index; the daemon only calls it once reads have caught up.
func (s *Store) Get(key string) (string, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	v, ok := s.data[key]
	return v, ok
}

// Scan returns up to limit pairs whose key has the given prefix.
func (s *Store) Scan(prefix string, limit int) []Pair {
	s.mu.RLock()
	defer s.mu.RUnlock()
	keys := make([]string, 0, len(s.data))
	for k := range s.data {
		if len(k) >= len(prefix) && k[:len(prefix)] == prefix {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	if limit > 0 && len(keys) > limit {
		keys = keys[:limit]
	}
	out := make([]Pair, len(keys))
	for i, k := range keys {
		out[i] = Pair{Key: k, Value: s.data[k]}
	}
	return out
}

// Apply runs a mutating command deterministically.
func (s *Store) Apply(cmd Command) Result {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.dedupe && cmd.Seq != 0 {
		if sess := s.sessions[cmd.Client]; sess != nil && cmd.Seq <= sess.LastSeq {
			res := sess.LastRes
			res.Duplicate = true
			return res
		}
	}

	res := s.applyLocked(cmd)

	if s.dedupe && cmd.Seq != 0 {
		sess := s.sessions[cmd.Client]
		if sess == nil {
			sess = &session{}
			s.sessions[cmd.Client] = sess
		}
		sess.LastSeq = cmd.Seq
		sess.LastRes = res
	}

	if res.OK && (cmd.Kind == KindPut || cmd.Kind == KindCAS || cmd.Kind == KindDelete) {
		s.notifyLocked(cmd.Key)
	}
	return res
}

func (s *Store) applyLocked(cmd Command) Result {
	switch cmd.Kind {
	case KindGet:
		v, ok := s.data[cmd.Key]
		return Result{OK: true, Found: ok, Value: v}
	case KindPut:
		s.data[cmd.Key] = cmd.Value
		return Result{OK: true}
	case KindCAS:
		cur, ok := s.data[cmd.Key]
		if !ok || cur != cmd.Old {
			return Result{OK: false, Found: ok, Value: cur}
		}
		s.data[cmd.Key] = cmd.Value
		return Result{OK: true}
	case KindDelete:
		delete(s.data, cmd.Key)
		return Result{OK: true}
	case KindScan:
		keys := make([]string, 0, len(s.data))
		for k := range s.data {
			if len(k) >= len(cmd.Key) && k[:len(cmd.Key)] == cmd.Key {
				keys = append(keys, k)
			}
		}
		sort.Strings(keys)
		if cmd.Limit > 0 && len(keys) > cmd.Limit {
			keys = keys[:cmd.Limit]
		}
		pairs := make([]Pair, len(keys))
		for i, k := range keys {
			pairs[i] = Pair{Key: k, Value: s.data[k]}
		}
		return Result{OK: true, Pairs: pairs}
	}
	return Result{Err: "unknown command"}
}

// Watch is a change notification stream for one key prefix.
type Watch struct {
	ID     uint64
	Prefix string
	C      chan struct{}
}

// Watcher registers a watcher and returns it.
func (s *Store) Watcher(prefix string) *Watcher {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.nextID++
	w := &Watcher{ID: s.nextID, Prefix: prefix, C: make(chan struct{}, 1)}
	s.watchers[w.ID] = w
	return w
}

// Remove stops a watcher.
func (s *Store) Remove(id uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.watchers, id)
}

// Watcher is a registered watch.
type Watcher struct {
	ID     uint64
	Prefix string
	C      chan struct{}
}

func (s *Store) notifyLocked(key string) {
	for _, w := range s.watchers {
		if len(key) >= len(w.Prefix) && key[:len(w.Prefix)] == w.Prefix {
			select {
			case w.C <- struct{}{}:
			default:
			}
		}
	}
}

// Snapshot serialises data and sessions.
func (s *Store) Snapshot() []byte {
	s.mu.RLock()
	defer s.mu.RUnlock()
	img := image{Data: s.data, Sessions: map[uint64]session{}}
	for id, sess := range s.sessions {
		img.Sessions[id] = *sess
	}
	b, _ := json.Marshal(img)
	return b
}

type image struct {
	Data     map[string]string  `json:"data"`
	Sessions map[uint64]session `json:"sessions"`
}

// Restore replaces all state from a snapshot.
func (s *Store) Restore(b []byte) error {
	var img image
	if err := json.Unmarshal(b, &img); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.data = img.Data
	if s.data == nil {
		s.data = map[string]string{}
	}
	s.sessions = map[uint64]*session{}
	for id, sess := range img.Sessions {
		cp := sess
		s.sessions[id] = &cp
	}
	return nil
}

// Encode serialises a command compactly.
func (c Command) Encode() []byte {
	b := make([]byte, 0, 16+len(c.Key)+len(c.Value)+len(c.Old))
	b = binary.AppendUvarint(b, uint64(c.Client))
	b = binary.AppendUvarint(b, c.Seq)
	b = append(b, byte(c.Kind))
	b = appendString(b, c.Key)
	b = appendString(b, c.Value)
	b = appendString(b, c.Old)
	b = binary.AppendVarint(b, int64(c.Limit))
	return b
}

// DecodeCommand parses a command produced by Encode.
func DecodeCommand(b []byte) (Command, error) {
	var c Command
	var err error
	if c.Client, b, err = readUvarint(b); err != nil {
		return c, err
	}
	if c.Seq, b, err = readUvarint(b); err != nil {
		return c, err
	}
	if len(b) < 1 {
		return c, errors.New("short command")
	}
	c.Kind = Kind(b[0])
	b = b[1:]
	if c.Key, b, err = readString(b); err != nil {
		return c, err
	}
	if c.Value, b, err = readString(b); err != nil {
		return c, err
	}
	if c.Old, b, err = readString(b); err != nil {
		return c, err
	}
	if len(b) > 0 {
		lim, n := binary.Varint(b)
		if n <= 0 {
			return c, errors.New("bad limit")
		}
		c.Limit = int(lim)
	}
	return c, nil
}

// Encode serialises a result compactly.
func (r Result) Encode() []byte {
	b := make([]byte, 0, 8+len(r.Value))
	var flags byte
	if r.OK {
		flags |= 1
	}
	if r.Found {
		flags |= 2
	}
	if r.Duplicate {
		flags |= 4
	}
	b = append(b, flags)
	b = appendString(b, r.Value)
	b = appendString(b, r.Err)
	b = binary.AppendUvarint(b, uint64(len(r.Pairs)))
	for _, p := range r.Pairs {
		b = appendString(b, p.Key)
		b = appendString(b, p.Value)
	}
	return b
}

// DecodeResult parses a result produced by Encode.
func DecodeResult(b []byte) (Result, error) {
	var r Result
	if len(b) < 1 {
		return r, errors.New("short result")
	}
	flags := b[0]
	b = b[1:]
	r.OK = flags&1 != 0
	r.Found = flags&2 != 0
	r.Duplicate = flags&4 != 0
	var err error
	if r.Value, b, err = readString(b); err != nil {
		return r, err
	}
	if r.Err, b, err = readString(b); err != nil {
		return r, err
	}
	n, b, err := readUvarint(b)
	if err != nil {
		return r, err
	}
	if n > 1<<20 {
		return r, fmt.Errorf("too many pairs: %d", n)
	}
	for i := uint64(0); i < n; i++ {
		var p Pair
		if p.Key, b, err = readString(b); err != nil {
			return r, err
		}
		if p.Value, b, err = readString(b); err != nil {
			return r, err
		}
		r.Pairs = append(r.Pairs, p)
	}
	return r, nil
}

func appendString(b []byte, s string) []byte {
	b = binary.AppendUvarint(b, uint64(len(s)))
	return append(b, s...)
}

func readString(b []byte) (string, []byte, error) {
	n, rest, err := readUvarint(b)
	if err != nil {
		return "", b, err
	}
	if uint64(len(rest)) < n {
		return "", b, errors.New("short string")
	}
	return string(rest[:n]), rest[n:], nil
}

func readUvarint(b []byte) (uint64, []byte, error) {
	v, n := binary.Uvarint(b)
	if n <= 0 {
		return 0, b, errors.New("bad varint")
	}
	return v, b[n:], nil
}
