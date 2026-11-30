// Package sim runs the Raft state machine under a deterministic scheduler that
// controls time, the network, disks and crashes, and checks what happens.
package sim

import (
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"sort"

	"github.com/VideoGameOutlaw/quorumcraft/internal/checker"
	"github.com/VideoGameOutlaw/quorumcraft/internal/kv"
	"github.com/VideoGameOutlaw/quorumcraft/internal/raft"
	"github.com/VideoGameOutlaw/quorumcraft/internal/wal"
)

// Config describes a deterministic simulation run.
type Config struct {
	Nodes     int
	Spare     int // extra empty nodes that membership changes can add
	Ticks     int64
	Calm      int64 // fault-free ticks after Ticks; the run must then converge
	Seed      int64
	Options   raft.Options
	Nemesis   []NemesisAction
	Clients   int
	Retry     int64
	MinDelay  int
	MaxDelay  int
	DropRate  int // percent
	DupRate   int // percent
	LateRate  int // percent of messages that arrive again much later
	LossyAcks bool
	SnapEvery raft.Index
	LeaseRead bool
	LeaseSkew int
	Trace     bool
	Name      string
	Desc      string
	Bug       string
}

func (c Config) withDefaults() Config {
	def := func(v *int, d int) {
		if *v <= 0 {
			*v = d
		}
	}
	def(&c.Nodes, 3)
	def(&c.Clients, 3)
	def(&c.MinDelay, 1)
	def(&c.Options.ElectionTick, 10)
	def(&c.Options.HeartbeatTick, 3)
	def(&c.Options.MaxBatch, 8)
	def(&c.Options.SnapshotChunk, 48)
	if c.Ticks <= 0 {
		c.Ticks = 300
	}
	if c.Retry <= 0 {
		c.Retry = 20
	}
	if c.MaxDelay < c.MinDelay {
		c.MaxDelay = c.MinDelay + 2
	}
	if c.MaxDelay > 6 {
		c.MaxDelay = 6
	}
	if c.SnapEvery <= 0 {
		c.SnapEvery = 60
	}
	c.Options.Bug = ""
	for _, b := range raft.Bugs {
		if b == c.Bug {
			c.Options.Bug = b
		}
	}
	// The nemesis list is consumed and extended while running.
	c.Nemesis = append([]NemesisAction(nil), c.Nemesis...)
	return c
}

type node struct {
	id        raft.NodeID
	r         *raft.Raft
	alive     bool
	spare     bool
	bootstrap raft.Membership
	store     *kv.Store
	dur       durable
	applied   raft.Index // what the store reflects
	restarts  int
	rate      int64 // clock speed, in thousandths of the simulated clock
	phase     int64
	stalling  bool
	crashIn   int  // crash after this many more effects (0: not armed)
	receiving bool // part-way through a snapshot transfer

	preGranted bool // received a pre-vote since its last campaign
	campaigned raft.Term
}

// Simulator runs a deterministic Raft simulation.
type Simulator struct {
	cfg     Config
	rng     *rand.Rand
	clock   int64
	ids     []raft.NodeID
	nodes   map[raft.NodeID]*node
	net     []inflight
	seq     int64
	part    partitionState
	clients []*clientState
	history []checker.Op
	trace   *Trace
	inv     invariants
	errs    []error
	calm    bool
	armed   map[string]int
	probes  map[uint64]raft.Index // read id to the commit index it must reach
	cov     Coverage
}

// New constructs a simulator. It does not run it.
func New(cfg Config) *Simulator {
	cfg = cfg.withDefaults()
	s := &Simulator{
		cfg:    cfg,
		rng:    rand.New(rand.NewSource(cfg.Seed)),
		nodes:  map[raft.NodeID]*node{},
		inv:    newInvariants(),
		armed:  map[string]int{},
		probes: map[uint64]raft.Index{},
		cov:    Coverage{},
	}
	s.trace = &Trace{Name: cfg.Name, Description: cfg.Desc, Seed: cfg.Seed}
	var voters []raft.NodeID
	for i := 0; i < cfg.Nodes; i++ {
		voters = append(voters, raft.NodeID(i+1))
	}
	for i := 0; i < cfg.Nodes+cfg.Spare; i++ {
		id := raft.NodeID(i + 1)
		n := &node{id: id, alive: true, spare: i >= cfg.Nodes, rate: 1000}
		if !n.spare {
			// A server that joins later starts with an empty configuration and
			// learns the real one from its leader (thesis 4.4).
			n.bootstrap = raft.Membership{Voters: voters}
		}
		n.store = s.newStore()
		if err := n.dur.open(cfg.Bug); err != nil {
			s.addErr(err)
		}
		n.r = raft.New(id, n.bootstrap, cfg.Options, rand.New(rand.NewSource(cfg.Seed*7919+int64(id)*104729)))
		s.nodes[id] = n
		s.ids = append(s.ids, id)
		s.trace.Nodes = append(s.trace.Nodes, NodeInfo{ID: int(id), Learner: n.spare})
	}
	for i := 0; i < cfg.Clients; i++ {
		s.clients = append(s.clients, &clientState{id: i, keyVal: map[string]string{}, nextAt: int64(5 + i*3)})
	}
	return s
}

// newStore returns an empty state machine, with the state-machine bugs planted.
func (s *Simulator) newStore() *kv.Store {
	st := kv.New()
	switch s.cfg.Bug {
	case "skip-session-dedupe":
		st.DisableDedupe()
	case "snapshot-drops-sessions":
		st.DropSessions()
	}
	return st
}

// NewSeeded is a convenience constructor.
func NewSeeded(seed int64, nodes int) *Simulator {
	return New(Config{Seed: seed, Nodes: nodes})
}

// Time returns the current logical tick.
func (s *Simulator) Time() int64 { return s.clock }

// Trace returns the recorded trace.
func (s *Simulator) Trace() *Trace { return s.trace }

// Coverage returns how often the run reached each of the counted states.
func (s *Simulator) Coverage() Coverage { return s.cov }

// History returns the client history observed so far, including operations whose
// reply never arrived.
func (s *Simulator) History() checker.History {
	ops := append([]checker.Op(nil), s.history...)
	for _, c := range s.clients {
		if c.out != nil {
			ops = append(ops, c.out.record(-1))
		}
	}
	return checker.History{Ops: ops}
}

// Errors returns invariant violations found so far.
func (s *Simulator) Errors() []error { return s.errs }

func (s *Simulator) addErr(err error) {
	if err == nil {
		return
	}
	s.errs = append(s.errs, err)
	if len(s.trace.Violations) < 20 {
		s.trace.Violations = append(s.trace.Violations, err.Error())
	}
}

// Run executes the whole simulation and returns the trace. It stops early once
// an invariant has failed, unless the run is being traced.
func (s *Simulator) Run() *Trace {
	for s.clock < s.cfg.Ticks && (s.cfg.Trace || len(s.errs) == 0) {
		s.Step()
	}
	if s.cfg.Calm > 0 && len(s.errs) == 0 {
		s.becalm()
		end := s.clock + s.cfg.Calm
		for s.clock < end && len(s.errs) == 0 {
			s.Step()
		}
		if len(s.errs) == 0 {
			s.inv.checkConverged(s)
		}
	}
	return s.trace
}

// becalm removes every fault. What remains must be able to make progress.
func (s *Simulator) becalm() {
	s.calm = true
	s.cfg.Nemesis = nil
	s.armed = map[string]int{}
	s.part = partitionState{}
	for _, id := range s.ids {
		n := s.nodes[id]
		n.rate, n.crashIn, n.stalling = 1000, 0, false
		n.dur.fs.KillAfter(-1)
		if !n.alive {
			s.restart(n)
		}
	}
}

// Step advances the simulation by one tick.
func (s *Simulator) Step() {
	s.clock++
	s.processNemesis()
	s.deliver()
	s.tickNodes()
	s.triggerArmed()
	s.advanceClients()
	s.probeDeposed()
	s.maybeSnapshots()
	s.recordFrame()
	s.inv.checkStep(s)
}

// maybeSnapshots compacts logs once they grow past SnapEvery entries. This is
// what forces the leader to fall back to chunked InstallSnapshot for a follower
// that has been down for a long time.
func (s *Simulator) maybeSnapshots() {
	for _, id := range s.ids {
		n := s.nodes[id]
		if !n.alive || n.applied == 0 || n.applied-n.r.Log().BaseIndex() < s.cfg.SnapEvery {
			continue
		}
		s.process(n, n.r.CreateSnapshot(n.applied, n.store.Snapshot()))
	}
}

// tickNodes advances each clock at its own rate.
func (s *Simulator) tickNodes() {
	for _, id := range s.ids {
		n := s.nodes[id]
		for n.phase += n.rate; n.phase >= 1000; n.phase -= 1000 {
			if n.alive {
				s.process(n, n.r.Tick())
			}
		}
	}
}

// process carries out effects in order. An armed node crashes part-way through,
// which is what makes the order of persistence and sending observable.
func (s *Simulator) process(n *node, effects []raft.Effect) {
	for i, e := range effects {
		if !n.alive {
			return
		}
		if n.crashIn > 0 && len(effects) > 1 {
			if n.crashIn--; n.crashIn == 0 {
				if i > 0 {
					s.cov["crash between effects"]++
				}
				s.crash(n)
				s.restartLater(n)
				return
			}
		}
		switch e.Kind {
		case raft.EffectPersistHardState, raft.EffectPersistEntries, raft.EffectPersistTruncate, raft.EffectPersistSnapshot:
			if n.stalling {
				s.crash(n) // the disk does not answer: the server is fail-stop
				return
			}
			if !s.persist(n, e) {
				return
			}
		case raft.EffectInstallSnapshot:
			s.cov["snapshot installed"]++
			n.receiving = false
			if err := n.store.Restore(e.Snapshot.Data); err != nil {
				s.addErr(fmt.Errorf("node %d: bad snapshot: %w", n.id, err))
			}
			n.applied = e.Snapshot.Index
			s.inv.installed(s, n)
		case raft.EffectApply:
			s.apply(n, e)
		case raft.EffectSend:
			s.inv.checkPromise(s, n, e.Message)
			s.enqueue(n.id, e.Target, e.Message)
		case raft.EffectReadReady:
			s.readReady(n, e)
		}
	}
}

// persist reports whether the node may go on. A storage error stops it: the
// daemon is fail-stop too.
func (s *Simulator) persist(n *node, e raft.Effect) bool {
	if e.Kind == raft.EffectPersistTruncate {
		s.cov["log suffix truncated"]++
	}
	if e.Kind == raft.EffectPersistTruncate && s.armed["disk_error_truncate"] > 0 {
		s.armed["disk_error_truncate"]--
		n.dur.fs.KillAfter(s.rng.Intn(3))
	}
	err := n.dur.write(e)
	if err == nil {
		return true
	}
	if !errors.Is(err, wal.ErrInjected) {
		s.inv.report(s, "node %d: storage refused a write: %v", n.id, err)
		return false
	}
	s.cov["storage error"]++
	if n.dur.cutting != 0 {
		s.cov["storage error while truncating"]++
	}
	if s.cfg.Bug == "ignore-storage-errors" {
		return true
	}
	s.crash(n)
	s.restartLater(n)
	return false
}

func (s *Simulator) apply(n *node, e raft.Effect) {
	n.applied = e.Index
	if e.Entry.Type != raft.EntryNormal {
		s.inv.recordApply(s, n, e.Index, e.Entry)
		return
	}
	cmd, err := kv.DecodeCommand(e.Entry.Data)
	if err != nil {
		s.addErr(fmt.Errorf("node %d: undecodable entry at %d: %w", n.id, e.Index, err))
		return
	}
	res := n.store.Apply(cmd)
	if res.Duplicate {
		s.cov["duplicate answered from the session"]++
	}
	s.inv.recordExecuted(s, n.id, cmd, res)
	s.inv.recordApply(s, n, e.Index, e.Entry)
	s.completeWrite(n, cmd, res)
}

// Check returns every violation, including linearizability.
func (s *Simulator) Check() []error {
	errs := append([]error(nil), s.errs...)
	if err := checker.Check(s.History()); err != nil {
		errs = append(errs, fmt.Errorf("linearizability: %w", err))
	}
	return errs
}

// BugNames lists every planted bug understood by the simulator.
var BugNames = append(append([]string(nil), raft.Bugs...),
	"skip-session-dedupe", "snapshot-drops-sessions", "wal-truncate-rewrites", "ignore-storage-errors")

// MarshalHistory serialises the history for debugging.
func (s *Simulator) MarshalHistory() []byte {
	b, _ := json.Marshal(s.history)
	return b
}

func (s *Simulator) findLeader() *node {
	if l := s.leaders(); len(l) > 0 {
		return l[0]
	}
	return nil
}

func (s *Simulator) leaders() []*node {
	var out []*node
	for _, id := range s.ids {
		if n := s.nodes[id]; n.alive && n.r.State() == raft.StateLeader {
			out = append(out, n)
		}
	}
	return out
}

// newestLeader returns the live leader with the highest term.
func (s *Simulator) newestLeader() *node {
	l := s.leaders()
	if len(l) == 0 {
		return nil
	}
	sort.SliceStable(l, func(i, j int) bool { return l[i].r.Term() > l[j].r.Term() })
	return l[0]
}
