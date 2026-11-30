// Package server runs a Raft node over real TCP: peer replication, a small
// key-value client protocol, a checksummed WAL with fsync, a metrics endpoint
// and graceful shutdown.
package server

import (
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"math/rand"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/VideoGameOutlaw/quorumcraft/internal/kv"
	"github.com/VideoGameOutlaw/quorumcraft/internal/raft"
	"github.com/VideoGameOutlaw/quorumcraft/internal/wal"
)

// Config describes one daemon.
type Config struct {
	ID            raft.NodeID
	Addr          string
	Peers         map[raft.NodeID]string
	Voters        []raft.NodeID
	Learners      []raft.NodeID
	DataDir       string
	MetricsAddr   string
	SnapThreshold raft.Index
	ElectionTick  int
	HeartbeatTick int
	Logger        *slog.Logger
}

// pendingWrite waits for the log entry proposed for it. A different term at that
// index means another leader replaced the entry.
type pendingWrite struct {
	term raft.Term
	req  request
}

type readReq struct {
	index raft.Index
	req   request
}

// ErrOutcomeUnknown is returned when leadership was lost while a write was in
// flight: it may or may not take effect. Retrying with the same session and
// sequence is safe.
var ErrOutcomeUnknown = errors.New("leadership lost, outcome unknown")

// Node is a running server.
type Node struct {
	cfg       Config
	logger    *slog.Logger
	raft      *raft.Raft
	store     *kv.Store
	wal       *wal.WAL
	transport *Transport

	inbox    chan raft.Message
	requests chan request
	stopCh   chan struct{}
	runDone  chan struct{}

	stopped  atomic.Bool
	stopOnce sync.Once
	ticker   *time.Ticker
	httpSrv  *http.Server

	pending      map[raft.Index]pendingWrite
	pendingReads map[uint64]readReq
	waitingReads []request
	waitingApply []readReq
	nextReadID   uint64
	applied      raft.Index // what the store reflects; the raft core counts a batch ahead
	leadTerm     raft.Term  // term in which the waiting requests were accepted
	failed       error      // first durability error; the node is fail-stop

	leaderID atomic.Uint64
	isLeader atomic.Bool
	metrics  metrics
}

type metrics struct {
	term        atomic.Int64
	commit      atomic.Int64
	applied     atomic.Int64
	leader      atomic.Int64
	leaderChan  atomic.Int64
	proposals   atomic.Int64
	applies     atomic.Int64
	requests    atomic.Int64
	snapshots   atomic.Int64
	persistErrs atomic.Int64
}

// New creates a node; call Start to run it.
func New(cfg Config) (*Node, error) {
	if cfg.Logger == nil {
		cfg.Logger = slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))
	}
	if cfg.DataDir == "" {
		cfg.DataDir = "./data"
	}
	if cfg.SnapThreshold == 0 {
		cfg.SnapThreshold = 512
	}
	if cfg.ElectionTick == 0 {
		cfg.ElectionTick = 20
	}
	if cfg.HeartbeatTick == 0 {
		cfg.HeartbeatTick = 5
	}
	if len(cfg.Voters) == 0 {
		for id := range cfg.Peers {
			cfg.Voters = append(cfg.Voters, id)
		}
		sort.Slice(cfg.Voters, func(i, j int) bool { return cfg.Voters[i] < cfg.Voters[j] })
	}
	mem := raft.Membership{Voters: cfg.Voters, Learners: cfg.Learners}
	n := &Node{
		cfg:          cfg,
		logger:       cfg.Logger,
		store:        kv.New(),
		inbox:        make(chan raft.Message, 1024),
		requests:     make(chan request, 256),
		stopCh:       make(chan struct{}),
		runDone:      make(chan struct{}),
		pending:      map[raft.Index]pendingWrite{},
		pendingReads: map[uint64]readReq{},
	}
	if err := os.MkdirAll(cfg.DataDir, 0o755); err != nil {
		return nil, err
	}
	w, err := wal.Open(filepath.Join(cfg.DataDir, "wal"))
	if err != nil {
		return nil, fmt.Errorf("open wal: %w", err)
	}
	n.wal = w

	hard, hasHard, err := readHardState(cfg.DataDir)
	if err != nil {
		return nil, fmt.Errorf("read hardstate: %w", err)
	}
	snap, hasSnap, err := readSnapshot(cfg.DataDir)
	if err != nil {
		// A corrupt snapshot cannot be ignored: the WAL may already have been
		// compacted below it, so continuing would lose committed state.
		return nil, fmt.Errorf("read snapshot: %w", err)
	}
	if hasSnap {
		if err := n.store.Restore(snap.Data); err != nil {
			return nil, fmt.Errorf("restore snapshot: %w", err)
		}
	}
	entries, err := w.ReadAll()
	if err != nil {
		return nil, fmt.Errorf("read wal: %w", err)
	}
	if !hasHard && len(entries) > 0 {
		// Every entry was written after a term was recorded. Starting from term
		// zero would let this server vote twice.
		return nil, errors.New("hard state is missing but the wal has entries")
	}
	var logEntries []raft.Entry
	prev := uint64(snap.Index)
	for _, e := range entries {
		if e.Index <= uint64(snap.Index) {
			continue
		}
		if e.Index != prev+1 {
			return nil, fmt.Errorf("wal gap: expected index %d, found %d (snapshot index %d)", prev+1, e.Index, snap.Index)
		}
		var ent raft.Entry
		ent.Term = raft.Term(binaryTerm(e.Data))
		ent.Type = raft.EntryType(binaryType(e.Data))
		ent.Data = entryPayload(e.Data)
		if ent.Term < snap.Term || (len(logEntries) > 0 && ent.Term < logEntries[len(logEntries)-1].Term) {
			return nil, fmt.Errorf("wal term goes back to %d at index %d", ent.Term, e.Index)
		}
		logEntries = append(logEntries, ent)
		prev = e.Index
	}
	opts := raft.Options{ElectionTick: cfg.ElectionTick, HeartbeatTick: cfg.HeartbeatTick, MaxBatch: 64, SnapshotChunk: 32 * 1024}
	rng := rand.New(rand.NewSource(time.Now().UnixNano() ^ int64(cfg.ID)*7919))
	n.raft = raft.Restore(cfg.ID, mem, opts, rng, hard, snap, logEntries)
	n.transport = newTransport(cfg.ID, cfg.Addr, cfg.Peers, n, n.logger)

	n.applied = snap.Index
	n.metrics.term.Store(int64(hard.Term))
	n.metrics.commit.Store(int64(snap.Index))
	n.metrics.applied.Store(int64(snap.Index))
	return n, nil
}

// Start binds the socket, starts the driver and the metrics endpoint.
func (n *Node) Start() error {
	if err := n.transport.Start(); err != nil {
		return err
	}
	n.cfg.Addr = n.transport.Addr()
	if n.cfg.MetricsAddr != "" {
		mux := http.NewServeMux()
		mux.HandleFunc("/metrics", n.handleMetrics)
		mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
			if n.stopped.Load() {
				http.Error(w, "stopping", http.StatusServiceUnavailable)
				return
			}
			fmt.Fprintln(w, "ok")
		})
		n.httpSrv = &http.Server{Addr: n.cfg.MetricsAddr, Handler: mux, ReadHeaderTimeout: 3 * time.Second}
		go func() {
			if err := n.httpSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
				n.logger.Warn("metrics server", "err", err)
			}
		}()
	}
	n.ticker = time.NewTicker(15 * time.Millisecond)
	go n.run()
	n.logger.Info("node started", "id", n.cfg.ID, "addr", n.cfg.Addr, "metrics", n.cfg.MetricsAddr)
	return nil
}

// Addr returns the bound TCP address.
func (n *Node) Addr() string { return n.transport.Addr() }

func (n *Node) run() {
	defer close(n.runDone)
	for {
		select {
		case <-n.stopCh:
			return
		case m := <-n.inbox:
			n.process(n.raft.Step(m))
		case req := <-n.requests:
			n.handleRequest(req)
		case <-n.ticker.C:
			n.process(n.raft.Tick())
			n.retryReads()
			n.maybeSnapshot()
		}
		if n.failed != nil {
			n.failStop()
			return
		}
		n.refreshState()
	}
}

// failStop ends the node after a durability error. Once a write to disk has
// failed, nothing this server says about its state can be trusted, so it goes
// silent, as a crashed server would. A restart recovers from what did reach disk.
func (n *Node) failStop() {
	n.logger.Error("stopping after a durability error", "err", n.failed)
	n.metrics.persistErrs.Add(1)
	n.stopped.Store(true)
	n.isLeader.Store(false)
	n.leaderID.Store(0)
	n.dropWaiting()
	go n.Stop()
}

func (n *Node) refreshState() {
	if n.raft.State() != raft.StateLeader || n.raft.Term() != n.leadTerm {
		n.dropWaiting()
		n.leadTerm = n.raft.Term()
	}
	n.metrics.term.Store(int64(n.raft.Term()))
	n.metrics.commit.Store(int64(n.raft.CommitIndex()))
	n.metrics.applied.Store(int64(n.raft.AppliedIndex()))
	n.metrics.leader.Store(int64(n.raft.Leader()))
	n.leaderID.Store(uint64(n.raft.Leader()))
	leader := n.raft.State() == raft.StateLeader
	if leader != n.isLeader.Load() {
		if leader {
			n.metrics.leaderChan.Add(1)
		}
		n.isLeader.Store(leader)
	}
}

// dropWaiting answers every request that only the old leadership could finish.
func (n *Node) dropWaiting() {
	for idx, w := range n.pending {
		delete(n.pending, idx)
		w.req.reply <- kv.Result{Err: ErrOutcomeUnknown.Error()}
	}
	for id, rr := range n.pendingReads {
		delete(n.pendingReads, id)
		rr.req.reply <- kv.Result{Err: ErrNotLeader.Error()}
	}
	for _, req := range n.waitingReads {
		req.reply <- kv.Result{Err: ErrNotLeader.Error()}
	}
	n.waitingReads = nil
	// waitingApply is left alone: those reads were confirmed and only need the
	// local state machine to catch up.
}

func (n *Node) leaderAddr() string {
	id := raft.NodeID(n.leaderID.Load())
	if id == 0 || id == n.cfg.ID {
		return ""
	}
	return n.cfg.Peers[id]
}

// process carries out effects in order. A failed write stops it at once, so no
// message that depends on that write leaves the server.
func (n *Node) process(effects []raft.Effect) {
	for _, e := range effects {
		if n.failed != nil {
			return
		}
		switch e.Kind {
		case raft.EffectPersistHardState:
			n.must("hard state", writeHardState(n.cfg.DataDir, e.HardState))
		case raft.EffectPersistEntries:
			records := make([]wal.Entry, 0, len(e.Entries))
			for i, ent := range e.Entries {
				records = append(records, wal.Entry{Index: uint64(e.From) + uint64(i), Data: encodeEntry(ent)})
			}
			n.must("wal append", n.wal.AppendBatch(records))
			n.must("wal sync", n.wal.Sync())
		case raft.EffectPersistTruncate:
			n.must("wal truncate", n.wal.Truncate(uint64(e.Index)))
		case raft.EffectPersistSnapshot:
			n.must("snapshot", writeSnapshot(n.cfg.DataDir, e.Snapshot))
			if n.failed == nil {
				if err := n.wal.Compact(uint64(e.Snapshot.Index)); err != nil {
					n.logger.Warn("wal compact", "err", err)
				}
			}
		case raft.EffectInstallSnapshot:
			if len(e.Snapshot.Data) > 0 {
				n.must("restore snapshot", n.store.Restore(e.Snapshot.Data))
			}
			n.applied = e.Snapshot.Index
			n.metrics.snapshots.Add(1)
			n.serveApplied()
		case raft.EffectSend:
			n.transport.Send(e.Target, e.Message)
		case raft.EffectApply:
			n.apply(e)
		case raft.EffectReadReady:
			n.readReady(e)
		}
	}
}

func (n *Node) must(what string, err error) {
	if err != nil && n.failed == nil {
		n.failed = fmt.Errorf("%s: %w", what, err)
	}
}

func (n *Node) apply(e raft.Effect) {
	n.metrics.applies.Add(1)
	n.applied = e.Index
	var res kv.Result
	if e.Entry.Type == raft.EntryNormal {
		cmd, err := kv.DecodeCommand(e.Entry.Data)
		if err != nil {
			// Every replica decodes the same bytes the same way, so skipping is
			// consistent.
			n.logger.Warn("bad command entry", "index", e.Index, "err", err)
			res.Err = "undecodable command"
		} else {
			res = n.store.Apply(cmd)
		}
	}
	if w, ok := n.pending[e.Index]; ok {
		delete(n.pending, e.Index)
		if w.term != e.Entry.Term {
			res = kv.Result{Err: ErrOutcomeUnknown.Error()}
		}
		w.req.reply <- res
	}
	n.serveApplied()
}

// serveApplied answers reads whose read index has now been applied.
func (n *Node) serveApplied() {
	remaining := n.waitingApply[:0]
	for _, rr := range n.waitingApply {
		if n.applied >= rr.index {
			n.answerRead(rr.req)
		} else {
			remaining = append(remaining, rr)
		}
	}
	n.waitingApply = remaining
}

func (n *Node) answerRead(req request) {
	if req.cmd.Kind == kv.KindScan {
		req.reply <- kv.Result{OK: true, Pairs: n.store.Scan(req.cmd.Key, req.cmd.Limit)}
		return
	}
	val, found := n.store.Get(req.cmd.Key)
	req.reply <- kv.Result{OK: true, Found: found, Value: val}
}

func (n *Node) readReady(e raft.Effect) {
	rr, ok := n.pendingReads[e.ReadID]
	if !ok {
		return
	}
	delete(n.pendingReads, e.ReadID)
	rr.index = e.Index
	n.waitingApply = append(n.waitingApply, rr)
	n.serveApplied()
}

// startRead opens a ReadIndex round. It reports false if the leader has not yet
// committed an entry of its own term.
func (n *Node) startRead(req request) bool {
	n.nextReadID++
	// Register first: a lone voter confirms the read in the same call.
	n.pendingReads[n.nextReadID] = readReq{req: req}
	eff := n.raft.ReadIndex(n.nextReadID)
	if len(eff) == 0 {
		delete(n.pendingReads, n.nextReadID)
		return false
	}
	n.process(eff)
	return true
}

func (n *Node) retryReads() {
	waiting := n.waitingReads
	n.waitingReads = nil
	for _, req := range waiting {
		if !n.startRead(req) {
			n.waitingReads = append(n.waitingReads, req)
		}
	}
}

func (n *Node) handleRequest(req request) {
	n.metrics.requests.Add(1)
	if n.raft.State() != raft.StateLeader {
		req.reply <- kv.Result{Err: ErrNotLeader.Error()}
		return
	}
	n.leadTerm = n.raft.Term()
	if req.cmd.Kind == kv.KindGet || req.cmd.Kind == kv.KindScan {
		if !n.startRead(req) {
			// A new leader must commit its no-op first; retry on the next tick.
			n.waitingReads = append(n.waitingReads, req)
		}
		return
	}
	index := n.raft.Log().LastIndex() + 1
	term := n.raft.Term()
	eff := n.raft.Propose(req.cmd.Encode())
	if len(eff) == 0 {
		req.reply <- kv.Result{Err: ErrNotLeader.Error()}
		return
	}
	// Keyed by log position, not by session: requests without a session, or a
	// retry of a request whose first entry was lost, are entries of their own,
	// and the state machine removes duplicates.
	n.pending[index] = pendingWrite{term: term, req: req}
	n.metrics.proposals.Add(1)
	n.process(eff)
}

func (n *Node) maybeSnapshot() {
	applied := n.raft.AppliedIndex()
	base := n.raft.Log().BaseIndex()
	if applied <= 0 || applied-base < n.cfg.SnapThreshold {
		return
	}
	if !n.isLeader.Load() && applied-base < n.cfg.SnapThreshold*2 {
		return
	}
	eff := n.raft.CreateSnapshot(applied, n.store.Snapshot())
	n.process(eff)
}

func (n *Node) handleMetrics(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	lines := []struct {
		name string
		val  int64
		help string
	}{
		{"quorumcraft_term", n.metrics.term.Load(), "current Raft term"},
		{"quorumcraft_commit_index", n.metrics.commit.Load(), "highest committed log index"},
		{"quorumcraft_applied_index", n.metrics.applied.Load(), "highest applied log index"},
		{"quorumcraft_is_leader", boolInt(n.isLeader.Load()), "1 if this node is the leader"},
		{"quorumcraft_leader_id", n.metrics.leader.Load(), "believed leader id"},
		{"quorumcraft_leader_changes_total", n.metrics.leaderChan.Load(), "leadership transitions"},
		{"quorumcraft_proposals_total", n.metrics.proposals.Load(), "client writes proposed"},
		{"quorumcraft_applies_total", n.metrics.applies.Load(), "log entries applied"},
		{"quorumcraft_snapshots_total", n.metrics.snapshots.Load(), "snapshots installed"},
		{"quorumcraft_persist_errors_total", n.metrics.persistErrs.Load(), "durability errors"},
	}
	for _, l := range lines {
		fmt.Fprintf(w, "# HELP %s %s\n# TYPE %s gauge\n%s %d\n", l.name, l.help, l.name, l.name, l.val)
	}
}

func boolInt(b bool) int64 {
	if b {
		return 1
	}
	return 0
}

// Stop shuts down the node gracefully.
func (n *Node) Stop() {
	n.stopOnce.Do(func() {
		n.stopped.Store(true)
		close(n.stopCh)
		if n.ticker != nil {
			n.ticker.Stop()
		}
		<-n.runDone
		n.transport.Stop()
		if n.httpSrv != nil {
			n.httpSrv.Close()
		}
		if err := n.wal.Sync(); err != nil {
			n.logger.Warn("final sync", "err", err)
		}
		n.wal.Close()
		n.logger.Info("node stopped", "id", n.cfg.ID)
	})
}

// WAL record layout for a Raft entry: type(1) term(8) data.
func encodeEntry(e raft.Entry) []byte {
	b := make([]byte, 9+len(e.Data))
	b[0] = byte(e.Type)
	binary.LittleEndian.PutUint64(b[1:9], uint64(e.Term))
	copy(b[9:], e.Data)
	return b
}

func binaryTerm(b []byte) uint64 {
	if len(b) < 9 {
		return 0
	}
	return binary.LittleEndian.Uint64(b[1:9])
}

func binaryType(b []byte) byte {
	if len(b) < 1 {
		return 0
	}
	return b[0]
}

func entryPayload(b []byte) []byte {
	if len(b) < 9 {
		return nil
	}
	return b[9:]
}

// PeerMap builds a peer map from "id=host:port" entries.
func PeerMap(entries []string) (map[raft.NodeID]string, error) {
	out := map[raft.NodeID]string{}
	for _, e := range entries {
		var id uint64
		var addr string
		if _, err := fmt.Sscanf(e, "%d=%s", &id, &addr); err != nil || id == 0 || addr == "" {
			return nil, fmt.Errorf("bad peer %q (want id=host:port)", e)
		}
		out[raft.NodeID(id)] = addr
	}
	return out, nil
}

// ListenAddr is exposed for tests that need an ephemeral port.
func ListenAddr(host string) (string, net.Listener, error) {
	ln, err := net.Listen("tcp", host)
	if err != nil {
		return "", nil, err
	}
	return ln.Addr().String(), ln, nil
}
