// Package kv implements the replicated key-value state machine that sits on top
// of Raft: get, put, cas, delete and prefix scan, plus client sessions that make
// retried writes exactly-once.
package kv

import (
	"encoding/binary"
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
	Used    uint64 // value of the store's write counter at the last use
}

// MaxSessions bounds the session table. When a new client would exceed it, the
// session that has been idle longest is expired. Expiry depends only on the
// applied commands, so every replica expires the same session at the same index.
const MaxSessions = 4096

// Errors reported in Result.Err for a session command that was not executed.
const (
	ErrSessionExpired = "session expired"
	ErrStaleSequence  = "stale session sequence"
)

// Store is the state machine. It is safe for concurrent readers.
type Store struct {
	mu           sync.RWMutex
	data         map[string]string
	sessions     map[uint64]*session
	watchers     map[uint64]*Watcher
	nextID       uint64
	writes       uint64 // session commands applied; orders sessions by last use
	max          int
	dedupe       bool
	dropSessions bool
}

// New returns an empty store with session de-duplication enabled.
func New() *Store {
	return &Store{
		data:     map[string]string{},
		sessions: map[uint64]*session{},
		watchers: map[uint64]*Watcher{},
		dedupe:   true,
		max:      MaxSessions,
	}
}

// SetMaxSessions changes the session bound. Every replica must use one value.
func (s *Store) SetMaxSessions(n int) {
	if n > 0 {
		s.max = n
	}
}

// DisableDedupe plants the "skip session de-duplication" bug for mutation
// testing.
func (s *Store) DisableDedupe() { s.dedupe = false }

// DropSessions plants the "snapshot without the session table" bug.
func (s *Store) DropSessions() { s.dropSessions = true }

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
		sess := s.sessions[cmd.Client]
		switch {
		case sess == nil && cmd.Seq > 1:
			// The client has written before, so its session was expired and an
			// earlier copy of this command may already have run. Executing it
			// could run it twice.
			return Result{Err: ErrSessionExpired}
		case sess != nil && cmd.Seq == sess.LastSeq:
			res := sess.LastRes
			res.Duplicate = true
			return res
		case sess != nil && cmd.Seq < sess.LastSeq:
			// Only the latest result is kept. Answering with it would hand the
			// caller the result of a different command.
			return Result{Duplicate: true, Err: ErrStaleSequence}
		}
	}

	res := s.applyLocked(cmd)

	if s.dedupe && cmd.Seq != 0 {
		if s.sessions[cmd.Client] == nil && len(s.sessions) >= s.max {
			s.expireLocked()
		}
		s.writes++
		s.sessions[cmd.Client] = &session{LastSeq: cmd.Seq, LastRes: res, Used: s.writes}
	}

	if res.OK && (cmd.Kind == KindPut || cmd.Kind == KindCAS || cmd.Kind == KindDelete) {
		s.notifyLocked(cmd.Key)
	}
	return res
}

// expireLocked drops the least recently used session. Used values are unique, so
// the choice does not depend on map order.
func (s *Store) expireLocked() {
	var victim uint64
	oldest := ^uint64(0)
	for id, sess := range s.sessions {
		if sess.Used < oldest {
			oldest, victim = sess.Used, id
		}
	}
	delete(s.sessions, victim)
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

// Snapshot serialises data and sessions. The encoding is binary because keys and
// values are arbitrary bytes, and sorted so that equal states give equal images.
func (s *Store) Snapshot() []byte { return s.encode(!s.dropSessions) }

// Fingerprint is the full state, for comparing replicas.
func (s *Store) Fingerprint() []byte { return s.encode(true) }

func (s *Store) encode(withSessions bool) []byte {
	s.mu.RLock()
	defer s.mu.RUnlock()
	b := binary.AppendUvarint(nil, s.writes)
	keys := make([]string, 0, len(s.data))
	for k := range s.data {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	b = binary.AppendUvarint(b, uint64(len(keys)))
	for _, k := range keys {
		b = appendString(b, k)
		b = appendString(b, s.data[k])
	}
	ids := make([]uint64, 0, len(s.sessions))
	for id := range s.sessions {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	if !withSessions {
		ids = nil
	}
	b = binary.AppendUvarint(b, uint64(len(ids)))
	for _, id := range ids {
		sess := s.sessions[id]
		b = binary.AppendUvarint(b, id)
		b = binary.AppendUvarint(b, sess.LastSeq)
		b = binary.AppendUvarint(b, sess.Used)
		b = appendString(b, string(sess.LastRes.Encode()))
	}
	return b
}

// Restore replaces all state from a snapshot. The store is unchanged on error.
func (s *Store) Restore(b []byte) error {
	writes, b, err := readUvarint(b)
	if err != nil {
		return err
	}
	n, b, err := readUvarint(b)
	if err != nil {
		return err
	}
	data := map[string]string{}
	for ; n > 0; n-- {
		var k, v string
		if k, b, err = readString(b); err != nil {
			return err
		}
		if v, b, err = readString(b); err != nil {
			return err
		}
		data[k] = v
	}
	if n, b, err = readUvarint(b); err != nil {
		return err
	}
	sessions := map[uint64]*session{}
	for ; n > 0; n-- {
		var id uint64
		var raw string
		sess := &session{}
		if id, b, err = readUvarint(b); err != nil {
			return err
		}
		if sess.LastSeq, b, err = readUvarint(b); err != nil {
			return err
		}
		if sess.Used, b, err = readUvarint(b); err != nil {
			return err
		}
		if raw, b, err = readString(b); err != nil {
			return err
		}
		if sess.LastRes, err = DecodeResult([]byte(raw)); err != nil {
			return err
		}
		sessions[id] = sess
	}
	if len(b) != 0 {
		return errors.New("trailing bytes in snapshot")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.writes, s.data, s.sessions = writes, data, sessions
	for _, w := range s.watchers {
		select {
		case w.C <- struct{}{}:
		default:
		}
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
